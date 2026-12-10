"""Original source/work/output owners under the sealed chunk contract.

The public planner selects proved durable plans that need phase parking. This
seam additionally selects co-resident memory candidates for capability tests.
"""
import time

import pytest
from demiflow import data
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_module_04_runtime_fixtures import prepared
from test_chunk_physical_candidate import LIMITS


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # These cases exercise the historical coordinator/chunk custody contract.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def candidate_compile(monkeypatch):
    # Exercise the complete public compiler's proved memory chunk candidate.
    # Only the tie preference changes; floor rebuilding, all owner budgets and
    # the final physical/control seal remain the production path.
    from demiflow.planning import dataflow_chunks
    monkeypatch.setattr(dataflow_chunks, 'prefer_chunk_candidate',
                        lambda graph, whole, candidate: bool(candidate.chunk_policies))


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
def test_two_chunks_reuse_original_workers_and_retire_W_with_original_custody(tmp_path, monkeypatch, mode):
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
        # R4 returns execution W after actual releases, retaining the original
        # unACKed source/output custody in its bounded retirement table.
        deadline = time.monotonic() + 12
        while (0, 0) not in state.get('memory_retirements', {}) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        retired = state['memory_retirements'][(0, 0)]
        first = retired['chunk']
        second = state['completed'][(0, 1)]['chunk']
        assert values == list(range(first.row_count))
        assert state['released_position'] == (0, 1)
        assert (0, 0) not in state['retained'] and not state['finished']
        assert next(iter(state['source_cursors'].values())).next_sequence >= first.row_count + second.row_count
        assert not state['source_closed']
        assert len(ex._scheduler.leases) == 3
        works = [work for work in ex._works.values() if work.chunk is not None]
        assert 0 not in {work.chunk.chunk_ordinal for work in works}
        assert 1 in {work.chunk.chunk_ordinal for work in works}
        assert ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 1))
        assert retired['scheduler_retired'] and not retired['source_hold_released']
        assert retired['fact'].terminal_completion == retired['completion']
        assert ex._restore_image is None  # Local release did not manufacture a global ACK.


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


def test_first_source_partial_cut_commits_actual_material_before_any_terminal_work(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    allow, read_one = Event(), Event()
    original = SourceChunkReader.next_chunk
    def paced(reader, *args, **kwargs):
        if not allow.is_set() or read_one.is_set():
            return 'pending', None, 0
        result = original(reader, *args, **dict(kwargs, max_records=1))
        if reader.reader._next_sequence:
            read_one.set()
        return result
    monkeypatch.setattr(SourceChunkReader, 'next_chunk', paced)
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        source = next(work for work in ex._works.values() if work.source_split_ids)
        endpoint = ex._endpoints[ex._phase_work_assignments[source.work_id][0]]
        send, waiting = endpoint.request_capture, []
        def delayed(command):
            waiting.append(command)
            allow.set()
        monkeypatch.setattr(endpoint, 'request_capture', delayed)
        ex.request_checkpoint()
        deadline = time.monotonic() + 12
        while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            if waiting and read_one.is_set():
                try:
                    send(waiting[0])
                except DataflowError as exc:
                    if exc.code != 'CAPACITY_PENDING' or not exc.retryable:
                        raise
                else:
                    waiting.pop(0)
        image = ex._restore_image
        assert image is not None and read_one.is_set()
        frontier = image.chunk_frontiers[cp.domain_id]
        building, = frontier.building_chunks
        assert building.row_count == image.source_vector[0].next_sequence == 1
        assert building.row_count < cp.max_rows and not building.last_in_split
        assert type(building.input_ref) is ArtifactRef and not frontier.ready_work
        assert not image.confirmed_sinks and set(image.resume_work_ids) == {source.work_id}
        assert ex._checkpoint.recover(sinks=ex._sinks) == image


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
        # Source custody follows accepted ranges, including a downstream work
        # still queued by the original completion/control budget.
        def accepted():
            return sum(len(state[name]) for name in ('ready', 'active', 'completed', 'retained'))
        while (accepted() < cp.max_pending_chunks or not state['completed']) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert accepted() == cp.max_pending_chunks and state['completed']
        source = next(work for work in ex._works.values() if work.source_split_ids)
        capture, contributions = capture_component(ex, monkeypatch, {source.work_id})
        saved = contributions[source.work_id]
        raw = b''.join(ex._store.read(saved.local_boundary_ref, max_bytes=ex._bounds.max_control_bytes))
        local = decode_local_boundary(raw, bounds=ex._bounds)
        material = local['chunk_state']
        assert material['retained_chunks'] and not material['building_chunks']
        # A capture can precede the second source-accept command. Its original
        # ready body then remains saved in that role, not an invented ACK.
        ranges = (*material['retained_chunks'], *material['ready_chunks'])
        assert len(ranges) == cp.max_pending_chunks
        assert {(value['payload']['split_ordinal'], value['payload']['chunk_ordinal'])
                for value in ranges} == {(0, index) for index in range(cp.max_pending_chunks)}
        assert state['released_position'] == (0, 0) and not state['finished']
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        assert saved.sources[0].next_sequence > 0


@pytest.mark.parametrize('completed_prefix', [False, True])
def test_private_active_compute_saves_its_own_nonzero_input_and_partial_output(tmp_path, monkeypatch, completed_prefix):
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    candidate_compile(monkeypatch)
    original_next_chunk = SourceChunkReader.next_chunk
    def multirow_source(reader, **kwargs):
        # This capture case needs an unfinished multirow chunk. The normal
        # 10 ms latency flush may legitimately seal one row on a busy host.
        # Disable only that age trigger here; keep real source reads, row/byte
        # caps, custody and explicit capture flushes unchanged.
        reader._building_started_ms = None
        return original_next_chunk(reader, **kwargs)
    monkeypatch.setattr(SourceChunkReader, 'next_chunk', multirow_source)
    from demiflow.execution.worker.chunk_input import ChunkInput
    original_step = ChunkInput.step
    paused = []
    def one_real_member(reader, *, max_records, deadline_ms, _deadline=None):
        target_reader = (reader.work.stage_id != terminal_stage[0]
                         and reader.work.chunk.chunk_ordinal == int(completed_prefix))
        if target_reader and reader.position:
            # Pace the real reader between steps so the original capture can
            # acquire its own step lock. This neither executes nor consumes data.
            if not paused:
                paused.append(reader.work.work_id)
            return 0
        return original_step(reader, max_records=min(1, max_records) if target_reader else max_records, deadline_ms=deadline_ms,
                             _deadline=_deadline)
    monkeypatch.setattr(ChunkInput, 'step', one_real_member)
    terminal_stage = [None]
    dataset = data.range(256).select_columns(['id'])
    with prepared(tmp_path, dataset,
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.max_pending_chunks == 2
        assert cp.max_rows > 1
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
        if not completed_prefix:
            from dataclasses import replace
            from demiflow.execution.action_driver.chunk_domains import capture_frontiers
            frontier = capture_frontiers(ex)[cp.domain_id]
            pending = ex._checkpoint._pending[capture.cut.cut_id]
            initial = ex._checkpoint._initial_chunk_delivery
            assert initial(pending, cp.domain_id, frontier, {target.work_id: target}, {})
            assert not initial(pending, cp.domain_id, frontier, {}, {})
            assert not initial(pending, cp.domain_id, frontier, {target.work_id: target}, {target.work_id: True})
            assert not initial(pending, cp.domain_id,
                replace(frontier, next_chunk_ordinal=1), {target.work_id: target}, {})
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
    pending_publications = []
    if mode == 'thread':
        from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        original_completion = WorkerGraphRunner.capture_work_completion
        def transient_native_close(runner, *, reason):
            if runner._work_binding[0].chunk is not None and not pending_publications:
                pending_publications.append(runner._work_binding)
                raise DataflowError('CAPACITY_PENDING', 'Original native cleanup must finish before publication',
                    context={'transport_publication_pending': True}, retryable=True)
            return original_completion(runner, reason=reason)
        monkeypatch.setattr(WorkerGraphRunner, 'capture_work_completion', transient_native_close)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.max_pending_chunks == 2
        ex.start()
        state = ex._chunk_domains[cp.domain_id]
        stage_id = state['stages'][1]
        deadline = time.monotonic() + 12
        done = {}
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            done = {key: value['completion'] for key, value in ex._pending_completions.items()
                    if value['released'] and value['completion'].stage_id == stage_id}
            if len(done) == cp.max_pending_chunks and state['completed']:
                break
        assert len(done) == cp.max_pending_chunks
        assert len(done) == 2 and ex._restore_image is None
        for key in done:
            original = ex._control_residency._completion_reservations[key]
            assert not ex._pending_completions[key]['committed']
            assert original['hold'].size == original['retained_peak'] < original['peak']
        if mode == 'thread':
            assert len(pending_publications) == 1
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
                channel, original_output = next(iter(done[value.work_id].channels.items()))
                altered = replace(done[value.work_id], channels={channel: dict(original_output,
                    root_ref=replace(original_output['root_ref'], block_id='f' * 64))})
                with pytest.raises(DataflowError, match='completion digest'):
                    read_saved_boundary(value, work=works[value.work_id], graph=ex._graph,
                        physical=ex._physical, store=ex._store, bounds=ex._bounds,
                        completion=altered)
        assert len(ex._checkpoint._pending[request.cut_id].saved_captures[registration.capture_id]) == len(done)
        assert state['released_position'] == (0, 0) and not state['finished']
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
