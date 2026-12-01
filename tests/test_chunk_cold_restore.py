"""Fresh original worker births consume only the exact ACKed reliable window."""
from contextlib import contextmanager
import time

import pytest
from demiflow import data
from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS


@contextmanager
def resumed(reference, dataset, mode):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.resume(reference) as run:
            request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                kind='take_all', arguments={'max_rows': 100, 'max_bytes': 1048576})
            policy, bounds = resolve_runtime_policy(dict(fusion=False, max_active_workers=3,
                default_partitions=1, worker_mode=mode), run.limits, provider='local')
            ex = DataflowExecution(request, services=make_driver_services(request.action, policy=policy, bounds=bounds))
            try:
                ex.prepare()
                yield ex
            finally:
                ex.close()
            raise PreparationOnly()


def capture(ex):
    ex.request_checkpoint()
    deadline = time.monotonic() + 12
    while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
        ex.pump(deadline_ms=10)
    assert ex._restore_image is not None and ex._capture_round is None
    return ex._restore_image


def collect_window(ex, count):
    values = []
    deadline = time.monotonic() + 12
    while len(values) < count and time.monotonic() < deadline:
        ex.pump(deadline_ms=10)
        rows = ex._terminal.read(max_records=1, deadline_ms=1)
        if rows:
            values.extend(dict(row.inline)['id'] for row in rows)
            ex._terminal.mark_consumed(len(rows))
            rows = ()
    assert values == list(range(count))


def test_partial_building_resumes_with_its_original_first_member(tmp_path, monkeypatch):
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    original = SourceChunkReader.next_chunk
    from threading import Event
    observed = Event()
    def one(reader, *, max_records, deadline_ms, **kwargs):
        if reader.reader._next_sequence >= 1:
            return 'blocked', None, None
        result = original(reader, max_records=1, deadline_ms=deadline_ms, **kwargs)
        if reader.reader._next_sequence == 1:
            observed.set()
        return result
    candidate_compile(monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(SourceChunkReader, 'next_chunk', one)
        with prepared(tmp_path, data.range(256).select_columns(['id']),
                limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
                options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
            reference = ex._action.context.ref
            ex.start()
            deadline = time.monotonic() + 5
            while not observed.is_set() and time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
            image = capture(ex)
            frontier, = image.chunk_frontiers.values()
            assert frontier.building_chunks[0].row_count == 1 and not frontier.ready_work
            births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    original_restore = DataflowWorkerExecutor._restore_work
    checks = []
    def checked(executor, ref, *, work):
        binding = executor._work_binding
        try:
            executor._work_binding = (work, binding[1] - 1)
            with pytest.raises(DataflowError, match='current registered work'):
                original_restore(executor, ref, work=work)
            checks.append(work.work_id)
        finally:
            executor._work_binding = binding
        return original_restore(executor, ref, work=work)
    monkeypatch.setattr(DataflowWorkerExecutor, '_restore_work', checked)
    with resumed(reference, data.range(256).select_columns(['id']), 'thread') as ex:
        ex.start()
        assert checks
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        collect_window(ex, 3)
        state, = ex._chunk_domains.values()
        assert state['released_position'] == (0, 0)
        assert len({work.work_id for work in ex._works.values() if work.chunk is not None}) == 4


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_full_source_window_cold_opens_without_pulling_an_extra_row(tmp_path, monkeypatch, mode):
    from demiflow.execution.action_driver import chunk_domains
    candidate_compile(monkeypatch)
    advance = chunk_domains.advance
    with monkeypatch.context() as patch:
        # Keep the original source/ready/ACK path, but do not start a consumer
        # before freezing this source-only checkpoint.
        patch.setattr(chunk_domains, 'advance', lambda ex, domain: None)
        with prepared(tmp_path, data.range(256).select_columns(['id']),
                limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
                options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
            reference = ex._action.context.ref
            ex.start()
            state, = ex._chunk_domains.values()
            policy, = ex._physical.chunk_policies.values()
            deadline = time.monotonic() + 10
            while len(state['ready']) < policy.max_pending_chunks and time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
            assert len(state['ready']) == policy.max_pending_chunks
            image = capture(ex)
            count = image.source_vector[0].next_sequence
            births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
            _source_restore_guards(ex, image)
    with resumed(reference, data.range(256).select_columns(['id']), mode) as ex:
        ex.start()
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        state, = ex._chunk_domains.values()
        assert state['source_cursors'][image.source_vector[0].split_id].next_sequence == count
        # Real data crosses new workers from reliable material, not old peers.
        collect_window(ex, count)
        assert state['source_cursors'][image.source_vector[0].split_id].next_sequence == count
        assert state['released_position'] == (0, 0)
        assert not ex._exchange._inflight or all(
            entry.producer._boot_id not in births for entry in ex._exchange._inflight.values())


def test_active_compute_restores_original_input_position_and_partial_output(tmp_path, monkeypatch):
    from demiflow.execution.worker.chunk_input import ChunkInput
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    original, paused = ChunkInput.step, []
    def one(reader, *, max_records, deadline_ms):
        if reader.drain.runner.e._output_specs and reader.position and reader.work.chunk.chunk_ordinal == 0:
            if not paused:
                paused.append(reader.work.work_id)
            return 0
        return original(reader, max_records=min(1, max_records), deadline_ms=deadline_ms)
    candidate_compile(monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(ChunkInput, 'step', one)
        with prepared(tmp_path, data.range(256).select_columns(['id']),
                limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
                options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
            reference = ex._action.context.ref
            ex.start()
            deadline = time.monotonic() + 10
            while not paused and time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
            assert paused
            image = capture(ex)
            contribution, = [item for item in image.contributions if item.work_id == paused[0]]
            boundary = decode_local_boundary(b''.join(ex._store.read(contribution.local_boundary_ref,
                max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds)
            assert boundary['chunk_state']['input_cursor']['frame_position'] == 1
            assert boundary['chunk_state']['output']['rows'] == 1
            assert paused[0] in image.resume_work_ids
            _compute_restore_guards(ex, image, contribution)
            count = image.source_vector[0].next_sequence
            assert count >= 2
    with resumed(reference, data.range(256).select_columns(['id']), 'thread') as ex:
        ex.start()
        collect_window(ex, count)
        assert ex._works[paused[0]].input_refs == image.cut.work_specs[paused[0]].input_refs
        work = image.cut.work_specs[paused[0]]
        stage = next(stage for stage in ex._physical.stages if stage.stage_id == work.stage_id)
        assert ex._node_metrics[(stage.occurrences[0], work.partition_id)]['rows_output'] == count
        state, = ex._chunk_domains.values()
        assert state['released_position'] == (0, 0)


def _source_restore_guards(ex, image):
    from dataclasses import replace
    import json
    from demiflow.execution.contracts.chunk_restore import encode_chunk_restore, decode_chunk_restore
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.sources.chunk_reader import _validate_restored_window
    contribution, = image.contributions
    source = image.cut.work_specs[contribution.work_id]
    frontier, = image.chunk_frontiers.values()
    policy = ex._physical.chunk_policies[frontier.domain_id]
    raw = encode_chunk_restore(contribution, frontier, work=source, bounds=ex._bounds)
    assert decode_chunk_restore(raw, work=source, bounds=ex._bounds) == (contribution, frontier)
    from demiflow.execution.contracts.chunk_restore import chunk_restore_format_bound
    from demiflow.execution.contracts.record_codec import metadata_bytes
    encoded, decoded = chunk_restore_format_bound(contribution, frontier, work=source, bounds=ex._bounds)
    assert len(raw) <= encoded and metadata_bytes(json.loads(raw)) <= decoded
    with pytest.raises(DataflowError, match='original active work'):
        decode_chunk_restore(raw, work=replace(source, work_id='f' * 64), bounds=ex._bounds)
    extra = dict(json.loads(raw), acked=True)
    with pytest.raises(DataflowError, match='Unknown chunk restore'):
        decode_chunk_restore(json.dumps(extra).encode(), work=source, bounds=ex._bounds)
    closed = tuple(work.chunk for work in frontier.ready_work)
    split, = ex._physical.splits
    snapshot, = ex._physical.sources
    def validate(value=frontier, chunks=closed, consumed=-1):
        return _validate_restored_window(snapshot, split, policy, frontier=value, chunks=chunks,
            building=None, cursor=contribution.sources[0], next_ordinal=len(closed), consumed=consumed,
            store=ex._store, bounds=ex._bounds)
    validate()
    with pytest.raises(DataflowError, match='original domain|occupied window'):
        validate(replace(frontier, domain_id='f' * 64))
    with pytest.raises(DataflowError, match='occupied window'):
        validate(replace(frontier, next_chunk_ordinal=1, released_position=(0, 1)), consumed=0)
    with pytest.raises(DataflowError, match='confirmed frontier role'):
        validate(chunks=(replace(closed[0], input_ref=closed[1].input_ref), *closed[1:]))


def _compute_restore_guards(ex, image, contribution):
    from dataclasses import replace
    from demiflow.execution.contracts.chunk_restore import encode_chunk_restore, decode_chunk_restore
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.exchange.local_capture import read_dispatched_chunk_boundary
    work = image.cut.work_specs[contribution.work_id]
    frontier, = image.chunk_frontiers.values()
    raw = encode_chunk_restore(contribution, None, work=work, bounds=ex._bounds)
    assert decode_chunk_restore(raw, work=work, bounds=ex._bounds) == (contribution, None)
    with pytest.raises(DataflowError, match='cannot acquire a source window'):
        encode_chunk_restore(contribution, frontier, work=work, bounds=ex._bounds)
    foreign = next(item for item in frontier.ready_work if item.chunk.chunk_ordinal != work.chunk.chunk_ordinal)
    with pytest.raises(DataflowError, match='original saved material'):
        read_dispatched_chunk_boundary(contribution, work=replace(work, input_refs=foreign.input_refs),
            graph=ex._graph, physical=ex._physical, store=ex._store, bounds=ex._bounds)
    with pytest.raises(DataflowError, match='original active work|cannot carry resumable operator state'):
        encode_chunk_restore(replace(contribution, completion_ref=contribution.local_boundary_ref), None,
                             work=work, bounds=ex._bounds)
