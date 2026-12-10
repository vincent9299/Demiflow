"""Original finite/material cursors commit only after the whole row handoff."""
from contextvars import ContextVar
from copy import deepcopy
from types import SimpleNamespace as NS
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import retained_records_bytes, encode_frame
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker import snapshot
from test_runtime_v3_artifact_accounting import store_fixture


def bind_original_handoff(runner):
    """Supply the original work/step owners missing from old reader fixtures."""
    runner._work_binding = getattr(runner, '_work_binding', (NS(work_id='original'), 3))
    runner.e._work_binding = runner._work_binding
    runner._source_readers = dict(getattr(runner.e, '_readers', {}))
    runner._active_input_handoff = runner._active_graph = None
    runner._busy_owner = None
    runner._checkpoint_window = getattr(runner, '_checkpoint_window', None)
    runner.services.check_stop = lambda: None
    if getattr(runner, '_peer', None) is None:
        runner._peer = NS(pending_record_bytes=lambda rows: retained_records_bytes(rows, runner.bounds))
    for name in ('_start_input_handoff', '_advance_input_handoff', '_enter_node', '_leave_node',
                 '_refresh_kernel_held', '_reserve_checkpoint_entry'):
        setattr(runner, name, getattr(WorkerGraphRunner, name).__get__(runner))


def resume(runner):
    return runner._advance_input_handoff(max_records=1, deadline=time.monotonic()+1)


def test_replay_retains_original_context_ranges_and_record_until_handoff_returns(tmp_path):
    from test_worker_checkpoint_replay import _case
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, _, _, _ = _case(store)
        bind_original_handoff(runner)
        ctx = ContextVar('saved-input-context', default='outside')
        seen = []
        def push(occurrence, port, record):
            seen.append((ctx.get(), record.inline['value']))
            yield 1
            seen.append((ctx.get(), record.inline['value']))
            yield 1
        runner._push_steps = push
        before = deepcopy(replay.remaining())
        token = ctx.set('original')
        try:
            assert replay.step(runner) == 1
        finally:
            ctx.reset(token)
        owner = runner._active_input_handoff
        assert owner.reader is replay and owner.record is replay._yielded_record
        assert owner.extra_record_bytes == 0
        assert owner.retained_bytes == 4096 + owner.held_record_bytes and owner.held_record_bytes > 0
        assert replay.remaining() == before and not runner._memory_frontiers
        with pytest.raises(DataflowError, match='input row handoff'):
            snapshot.capture_snapshot(runner, None, deadline=time.monotonic()+1)
        assert replay.step(runner) == 1 and replay.remaining() == before
        assert seen == [('original', 'second'), ('original', 'second')]
        assert resume(runner) == 1 and owner.closed
        assert replay.remaining()[1][0]['coverage']['blocks'][0]['rows'] == [[2, 3]]
        assert runner._active_input_handoff is None
        replay.close()


def test_replay_failed_push_keeps_original_unconsumed_ranges_and_reservation(tmp_path):
    from test_worker_checkpoint_replay import _case
    with store_fixture(tmp_path) as (_, store, _):
        runner, replay, _, _, _ = _case(store)
        bind_original_handoff(runner)
        reservation = NS(release=lambda: released.append(True))
        released, allowed = [], [False]
        runner._reserve_checkpoint_entry = lambda *args: reservation
        primary = ValueError('original row failed')
        def push(*args):
            yield 1
            raise primary
        runner._push_steps = push
        replay.step(runner)
        owner, before = runner._active_input_handoff, deepcopy(replay.remaining())
        original = owner.iterator
        class PendingExit:
            def __next__(self):
                return next(original)
            def close(self):
                if not allowed[0]:
                    raise RuntimeError('original row iterator has not exited')
                original.close()
        owner.iterator = PendingExit()
        with pytest.raises(ValueError) as caught:
            resume(runner)
        assert caught.value is primary and primary.__notes__
        assert replay.remaining() == before and not released
        assert owner.record is not None and owner.reservation is reservation and not owner.closed
        allowed[0] = True
        owner.close()
        assert released == [True] and owner.closed
        replay.close()


def test_finite_consumed_cursor_and_eoi_wait_for_original_recursive_handoff(tmp_path):
    from test_runtime_v3_finite_input_progress import reader
    from test_runtime_v3_finite_borrow import fixture, make_seal
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        seal, _, expected = make_seal(services, spec)
        drain, runner, rows = reader(services, spec)
        bind_original_handoff(runner)
        def push(occurrence, port, record):
            rows.append(dict(record.inline))
            yield 1
            yield 1
        runner._push_steps = push
        try:
            drain.adopt(spec.edge_id, seal)
            before = deepcopy(drain.snapshot())
            assert drain.step(max_records=1, deadline_ms=1000) == 1
            owner = runner._active_input_handoff
            assert owner.reader is drain and owner.record is not None
            assert owner.retained_bytes > 4096
            assert drain.snapshot() == before and not runner._finished_inputs
            assert drain.step(max_records=1, deadline_ms=1000) == 1 and drain.snapshot() == before
            assert resume(runner) == 1 and owner.closed
            assert sum(drain.snapshot()[spec.edge_id]['positions'].values()) == 1
            assert rows == expected[:1]
        finally:
            drain.close()
            runner._peer.close()


@pytest.mark.parametrize('count,restored', [(0, 0), (1, 0), (4, 2)])
def test_chunk_original_validation_and_restored_prefix_remain_bounded(tmp_path, count, restored):
    from test_chunk_input import setup_input
    from test_module_09_record_fixture import record
    from demiflow.execution.contracts.dataflow_codec import RECORDS_MEDIA
    from demiflow.execution.storage.segments import SegmentForest
    with store_fixture(tmp_path) as (_, store, _):
        from test_runtime_v3_x import make_bounds
        bounds = make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
        forest = SegmentForest(store, bounds)
        for value in range(count):
            raw = encode_frame(record({'id': value}, bounds), bounds)
            leaf = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORDS_MEDIA)
            forest.append(leaf, rows=1)
        runner = setup_input((forest.seal(),), store=store, bounds=bounds, mode='durable_incremental')
        bind_original_handoff(runner)
        def push(occurrence, port, record):
            runner.records.append(record)
            yield 1
            yield 1
        runner._push_steps = push
        drain = runner._finite_input
        drain.adopt_chunk(runner.services.work, restored_position=restored)
        try:
            for _ in range(60):
                owner = runner._active_input_handoff
                if owner is not None:
                    before = deepcopy(drain.chunk_snapshot())
                    assert resume(runner) == 1
                    if not owner.closed:
                        assert drain.chunk_snapshot() == before
                    continue
                if drain.chunk_eof:
                    break
                before = deepcopy(drain.chunk_snapshot())
                assert drain.step(max_records=1, deadline_ms=1000) in (0, 1)
                if runner._active_input_handoff is not None:
                    assert drain.chunk_snapshot() == before
            assert drain.chunk_eof
            assert [r.inline['id'] for r in runner.records] == list(range(restored, count))
            assert not runner._finished_inputs
        finally:
            drain.close()
