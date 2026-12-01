"""Real private sealed candidate through the original source/work/output owners.

The ordinary planner stays closed until C5 recovery is complete. This seam
runs actual prepare/load/assign/services/peers, then stops at partial delivery.
"""
import time

import pytest
from demiflow import data
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_checkpoint_work_window import prepared
from test_chunk_physical_candidate import LIMITS


def candidate_compile(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    original = dataflow.compile_physical_dataflow
    def compile(*args, **kwargs):
        whole = original(*args, **kwargs)
        value = (whole if whole.chunk_policies else _compile_chunk_candidate(args[0], whole,
            hosts=kwargs['hosts'], source_domains=kwargs['source_domains']))
        assert value.chunk_policies
        return value
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile)


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_real_private_memory_chunk_reads_through_original_work_and_terminal(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(3).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.handoff_mode == 'memory_incremental'
        ex.start()
        rows = ()
        deadline = time.monotonic() + 12
        while not rows and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
        assert len(rows) == 1 and dict(rows[0].inline) == {'id': 0}
        ex._terminal.mark_consumed(1)
        rows = ()
        ex.pump(deadline_ms=1)
        state = ex._chunk_domains[cp.domain_id]
        assert state['next_delivery'] == state['released_position'] == (0, 0)
        assert state['head_output_rows'] == 1
        assert state['completed'] and not state['finished']
        assert ex._terminal.poll_drained_work() is None
        assert len(ex._scheduler.leases) == 3


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_two_chunks_reuse_original_workers_without_returning_domain_W(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.handoff_mode == 'memory_incremental' and cp.max_pending_chunks == 2
        assert cp.max_rows > 1
        ex.start()
        values, first_work = [], None
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            progress = ex._terminal.publication_progress()
            if progress is None:
                continue
            if first_work is None:
                first_work = progress[0]
            elif progress[0] != first_work:
                break
            records = ex._terminal.read(max_records=1, deadline_ms=1)
            if records:
                values.append(dict(records[0].inline)['id'])
                ex._terminal.mark_consumed(1)
                records = ()
        state = ex._chunk_domains[cp.domain_id]
        assert state['next_delivery'] == (0, 1) and state['head_output_rows'] == 0
        first = state['retained'][(0, 0)]['chunk']
        second = state['completed'][(0, 1)]['chunk']
        assert values == list(range(first.row_count))
        assert state['released_position'] == (0, 0)
        assert len(state['retained']) == 1 and not state['finished']
        assert next(iter(state['source_cursors'].values())).next_sequence == first.row_count + second.row_count
        assert not state['source_closed']
        assert len(ex._scheduler.leases) == 3
        works = [work for work in ex._works.values() if work.chunk is not None]
        assert {work.chunk.chunk_ordinal for work in works} == {0, 1}
        for position in ((0, 0), (0, 1)):
            assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=position)
        # Both stages' work-local exit is independent of original body/domain
        # custody. These live roots remain readable by a future C5 capture.
        deliveries = [entry for entry in ex._exchange._inflight.values()
                      if entry.chunk_position == (cp.domain_id, 0, 0)]
        assert len(deliveries) == 2
        assert all(entry.admitted and entry.domain_retained and not entry.pending_release
                   for entry in deliveries)


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_private_source_saver_retains_accepted_body_under_real_capture_p(tmp_path, monkeypatch, mode):
    """Actual source/capture/P path; this is not a complete global C5 commit."""
    from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_saved
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        state = ex._chunk_domains[cp.domain_id]
        deadline = time.monotonic() + 12
        while len(state['completed']) < cp.max_pending_chunks and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert len(state['completed']) == cp.max_pending_chunks
        source = next(work for work in ex._works.values() if work.source_split_ids)
        owner = ex._phase_work_assignments[source.work_id]
        works = {key: ex._works[key] for key in ex._phase_work_assignments}
        request = ex._checkpoint.begin(final=False, work_specs=works,
            work_assignments=dict(ex._phase_work_assignments), completed_work={}, chunk_frontiers={},
            handoff_completions={}, logical_units=((source.stage_id, source.partition_id),),
            checkpoint_storage_bytes=ex._physical.checkpoint_storage_bytes)
        registration = ex._checkpoint.register_capture(request.cut_id,
            logical_unit=(source.stage_id, source.partition_id), works={source.work_id: source},
            assignments={source.work_id: owner}, completed={})
        events = []
        original = ex._handle_event
        def observe(event):
            if event.kind.startswith('checkpoint_') and event.work_id == source.work_id:
                events.append(event)
                if event.kind == 'checkpoint_captured':
                    ex._checkpoint.observe_captured(event)
                elif event.kind == 'checkpoint_saved':
                    value = decode_checkpoint_saved(event, bounds=ex._bounds)
                    ex._checkpoint.contribute_saved(registration.capture_id, value, event=event)
                return
            return original(event)
        monkeypatch.setattr(ex, '_handle_event', observe)
        ex._endpoints[owner[0]].request_capture(checkpoint_capture_command(request,
            capture_id=registration.capture_id, role='business', work_id=source.work_id,
            assignment_epoch=owner[2], deadline_ms=5000, gap_binding=None, bounds=ex._bounds))
        deadline = time.monotonic() + 8
        while not any(event.kind == 'checkpoint_saved' for event in events) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        saved, = [decode_checkpoint_saved(event, bounds=ex._bounds) for event in events if event.kind == 'checkpoint_saved']
        raw = b''.join(ex._store.read(saved.local_boundary_ref, max_bytes=ex._bounds.max_control_bytes))
        local = decode_local_boundary(raw, bounds=ex._bounds)
        assert len(local['chunk_state']['retained_chunks']) == cp.max_pending_chunks
        assert not local['chunk_state']['ready_chunks'] and not local['chunk_state']['building_chunks']
        assert state['released_position'] == (0, 0) and not state['finished']
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        assert saved.sources[0].next_sequence > 0
        ex._checkpoint.abort_pending(request, reason='component saved under original P; no global commit')


@pytest.mark.parametrize('completed_prefix', [False, True])
def test_private_active_compute_saves_its_own_nonzero_input_and_partial_output(tmp_path, monkeypatch, completed_prefix):
    from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_saved
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    candidate_compile(monkeypatch)
    from demiflow.execution.worker.chunk_input import ChunkInput
    original_step = ChunkInput.step
    paused = []
    def one_real_member(reader, *, max_records, deadline_ms):
        if (reader.work.stage_id != terminal_stage[0] and reader.position
                and reader.work.chunk.chunk_ordinal == int(completed_prefix)):
            # Pace the real reader between steps so the original capture can
            # acquire its own step lock. This neither executes nor consumes data.
            if not paused:
                paused.append(reader.work.work_id)
            return 0
        return original_step(reader, max_records=min(1, max_records), deadline_ms=deadline_ms)
    monkeypatch.setattr(ChunkInput, 'step', one_real_member)
    terminal_stage = [None]
    dataset = data.range(256).select_columns(['id'])
    with prepared(tmp_path, dataset,
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        terminal_stage[0] = ex._chunk_domains[cp.domain_id]['stages'][-1]
        deadline = time.monotonic() + 12
        target = None
        while target is None and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            target = ex._works.get(paused[0]) if paused else None
        assert target is not None
        owner = ex._phase_work_assignments[target.work_id]
        works = {key: ex._works[key] for key in ex._phase_work_assignments}
        done = {key: item['completion'] for key, item in ex._pending_completions.items()
                if item['released'] and item['completion'].stage_id == target.stage_id}
        unit_ids = {target.work_id, *done}
        request = ex._checkpoint.begin(final=False, work_specs=works,
            work_assignments=dict(ex._phase_work_assignments), completed_work={}, chunk_frontiers={},
            handoff_completions=done, logical_units=((target.stage_id, target.partition_id),),
            checkpoint_storage_bytes=ex._physical.checkpoint_storage_bytes)
        registration = ex._checkpoint.register_capture(request.cut_id,
            logical_unit=(target.stage_id, target.partition_id), works={key: works[key] for key in unit_ids},
            assignments={key: ex._phase_work_assignments[key] for key in unit_ids}, completed=done)
        events = []
        original = ex._handle_event
        def observe(event):
            if event.kind.startswith('checkpoint_') and event.work_id in unit_ids:
                events.append(event)
                if event.kind == 'checkpoint_captured':
                    ex._checkpoint.observe_captured(event)
                elif event.kind == 'checkpoint_saved':
                    value = decode_checkpoint_saved(event, bounds=ex._bounds)
                    ex._checkpoint.contribute_saved(registration.capture_id, value, event=event)
                return
            return original(event)
        monkeypatch.setattr(ex, '_handle_event', observe)
        ex._endpoints[owner[0]].request_capture(checkpoint_capture_command(request,
            capture_id=registration.capture_id, role='business', work_id=target.work_id,
            assignment_epoch=owner[2], deadline_ms=5000, gap_binding=None, bounds=ex._bounds))
        deadline = time.monotonic() + 8
        while sum(event.kind == 'checkpoint_saved' for event in events) < len(unit_ids) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert {event.work_id for event in events if event.kind == 'checkpoint_saved'} == unit_ids
        saved, = [decode_checkpoint_saved(event, bounds=ex._bounds) for event in events
                  if event.kind == 'checkpoint_saved' and event.work_id == target.work_id]
        local = decode_local_boundary(b''.join(ex._store.read(saved.local_boundary_ref,
            max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds)
        progress = local['chunk_state']['processed_input']['frame_position']
        assert 0 < progress < target.chunk.row_count
        assert local['chunk_state']['input_cursor']['frame_position'] == progress
        assert local['chunk_state']['output']['rows'] == progress
        assert not local['chunk_state']['retained_chunks']
        assert ex._chunk_domains[cp.domain_id]['released_position'] == (0, 0)
        ex._checkpoint.abort_pending(request, reason='active component saved; no global commit')


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_reused_worker_saves_two_original_completed_outputs_in_one_capture(tmp_path, monkeypatch, mode):
    from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_saved
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        state = ex._chunk_domains[cp.domain_id]
        stage_id = state['stages'][1]
        deadline = time.monotonic() + 12
        done = {}
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            done = {key: value['completion'] for key, value in ex._pending_completions.items()
                    if value['released'] and value['completion'].stage_id == stage_id}
            if len(done) == cp.max_pending_chunks and len(state['completed']) == cp.max_pending_chunks:
                break
        assert len(done) == cp.max_pending_chunks
        target = min((ex._works[key] for key in done), key=lambda work: work.chunk.chunk_ordinal)
        owner = ex._phase_work_assignments[target.work_id]
        works = {key: ex._works[key] for key in ex._phase_work_assignments}
        request = ex._checkpoint.begin(final=False, work_specs=works,
            work_assignments=dict(ex._phase_work_assignments), completed_work={}, chunk_frontiers={},
            handoff_completions=done, logical_units=((target.stage_id, target.partition_id),),
            checkpoint_storage_bytes=ex._physical.checkpoint_storage_bytes)
        registration = ex._checkpoint.register_capture(request.cut_id,
            logical_unit=(target.stage_id, target.partition_id), works={key: works[key] for key in done},
            assignments={key: ex._phase_work_assignments[key] for key in done}, completed=done)
        if mode == 'thread':
            from dataclasses import replace
            from demiflow.execution.worker.chunk_completed_capture import capture_completed
            from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_capture_command
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            endpoint = ex._endpoints[owner[0]]
            executor = endpoint._connector._host(owner[0])._runtime._v3_executor
            channel, output = next(iter(done[target.work_id].channels.items()))
            invalid = replace(done[target.work_id], channels={channel: dict(output,
                root_ref=replace(output['root_ref'], block_id='f' * 64))})
            changed = replace(request, handoff_completions={**done, target.work_id: invalid})
            command = checkpoint_capture_command(changed, capture_id=registration.capture_id, role='business',
                work_id=target.work_id, assignment_epoch=owner[2], deadline_ms=5000, gap_binding=None, bounds=ex._bounds)
            with pytest.raises(DataflowError, match='FENCED'):
                capture_completed(executor, decode_checkpoint_capture_command(command, bounds=ex._bounds),
                                  deadline=time.monotonic() + 5)
            assert not executor._frame_workspace.save_occupied
        events = []
        original = ex._handle_event
        def observe(event):
            if event.kind.startswith('checkpoint_') and event.work_id in done:
                events.append(event)
                if event.kind == 'checkpoint_captured':
                    ex._checkpoint.observe_captured(event)
                elif event.kind == 'checkpoint_saved':
                    value = decode_checkpoint_saved(event, bounds=ex._bounds)
                    ex._checkpoint.contribute_saved(registration.capture_id, value, event=event)
                return
            return original(event)
        monkeypatch.setattr(ex, '_handle_event', observe)
        ex._endpoints[owner[0]].request_capture(checkpoint_capture_command(request,
            capture_id=registration.capture_id, role='business', work_id=target.work_id,
            assignment_epoch=owner[2], deadline_ms=5000, gap_binding=None, bounds=ex._bounds))
        deadline = time.monotonic() + 8
        while sum(event.kind == 'checkpoint_saved' for event in events) < len(done) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        saved = [decode_checkpoint_saved(event, bounds=ex._bounds) for event in events if event.kind == 'checkpoint_saved']
        assert {value.work_id for value in saved} == set(done)
        for value in saved:
            local = decode_local_boundary(b''.join(ex._store.read(value.local_boundary_ref,
                max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds)
            material = local['chunk_state']
            assert material['completed_digest'] == wire_digest(done[value.work_id], 'WorkCompletion', ex._bounds)
            assert material['input_cursor'] is material['processed_input'] is None
            assert not local['state_ids'] and not value.operator_states
            output, = done[value.work_id].channels.values()
            assert material['output']['rows'] == output['rows']
            if mode == 'thread':
                from demiflow.execution.exchange.local_capture import read_saved_boundary
                with pytest.raises(DataflowError, match='completion digest'):
                    read_saved_boundary(value, work=works[value.work_id], graph=ex._graph,
                        physical=ex._physical, store=ex._store, bounds=ex._bounds,
                        completion=replace(done[value.work_id], completion_reason='terminal_satisfied'))
        assert len(ex._checkpoint._pending[request.cut_id].saved_captures[registration.capture_id]) == len(done)
        assert state['released_position'] == (0, 0) and not state['finished']
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        ex._checkpoint.abort_pending(request, reason='completed-only real material component; not global commit')
