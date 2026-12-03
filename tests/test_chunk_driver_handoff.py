"""Original source/work/output owners under the sealed chunk contract.

The public planner selects proved durable plans that need phase parking. This
seam additionally selects co-resident memory candidates for capability tests.
"""
import time

import pytest
from demiflow import data
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_runtime_v3_action_driver_m03 import prepared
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


def capture_component(execution, monkeypatch, work_ids):
    """Exercise real driver registration/savers, stopping before publication."""
    # These component tests inspect actual native P/local material. They make
    # no global boundary/receipt claim and do not fabricate worker save events.
    monkeypatch.setattr(execution, '_start_publication', lambda: None)
    execution.request_checkpoint()
    deadline = time.monotonic() + 12
    saved = {}
    while time.monotonic() < deadline:
        execution.pump(deadline_ms=10)
        saved = {value.work_id: value for value in execution._contributions.values()
                 if value.work_id in work_ids}
        if set(saved) == set(work_ids) and execution._completed_save is None:
            break
    assert set(saved) == set(work_ids)
    capture = execution._capture_round
    assert capture is not None and all(key in capture.saved for key in work_ids)
    assert all(value.cut_id == capture.cut.cut_id for value in saved.values())
    assert execution._publication_future is None
    return capture, saved


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_private_source_saver_retains_accepted_body_under_real_capture_p(tmp_path, monkeypatch, mode):
    """Actual source/capture/P path; this is not a complete global C5 commit."""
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
        capture, contributions = capture_component(ex, monkeypatch, {source.work_id})
        saved = contributions[source.work_id]
        raw = b''.join(ex._store.read(saved.local_boundary_ref, max_bytes=ex._bounds.max_control_bytes))
        local = decode_local_boundary(raw, bounds=ex._bounds)
        assert len(local['chunk_state']['retained_chunks']) == cp.max_pending_chunks
        assert not local['chunk_state']['ready_chunks'] and not local['chunk_state']['building_chunks']
        assert state['released_position'] == (0, 0) and not state['finished']
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        assert saved.sources[0].next_sequence > 0


@pytest.mark.parametrize('completed_prefix', [False, True])
def test_private_active_compute_saves_its_own_nonzero_input_and_partial_output(tmp_path, monkeypatch, completed_prefix):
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
        done = {key: item['completion'] for key, item in ex._pending_completions.items()
                if item['released'] and item['completion'].stage_id == target.stage_id}
        unit_ids = {target.work_id, *done}
        capture, contributions = capture_component(ex, monkeypatch, unit_ids)
        saved = contributions[target.work_id]
        assert set(capture.registrations[target.work_id].work_ids) == unit_ids
        local = decode_local_boundary(b''.join(ex._store.read(saved.local_boundary_ref,
            max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds)
        progress = local['chunk_state']['processed_input']['frame_position']
        assert 0 < progress < target.chunk.row_count
        assert local['chunk_state']['input_cursor']['frame_position'] == progress
        assert local['chunk_state']['output']['rows'] == progress
        assert not local['chunk_state']['retained_chunks']
        assert ex._chunk_domains[cp.domain_id]['released_position'] == (0, 0)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_driver_saves_two_original_completed_outputs_after_worker_reuse(tmp_path, monkeypatch, mode):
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
        works = {key: ex._works[key] for key in done}
        capture, contributions = capture_component(ex, monkeypatch, set(done))
        registration = capture.registrations[target.work_id]
        request = capture.cut
        if mode == 'thread':
            from dataclasses import replace
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            channel, output = next(iter(done[target.work_id].channels.items()))
            invalid = replace(done[target.work_id], channels={channel: dict(output,
                root_ref=replace(output['root_ref'], block_id='f' * 64))})
            with pytest.raises(DataflowError, match='FENCED'):
                ex._start_completed_save(registration, invalid)
            assert ex._completed_save is None
        saved = tuple(contributions.values())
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
