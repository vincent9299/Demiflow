"""Public union preserves declaration order with original bounded input owners."""
from demiflow.execution import ExecutionConfig
import pytest

from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import UnionSource
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS as ORIGINAL_LIMITS
# These cases require four simultaneous capture/save owners and many actual
# two-row commits. Fund the sealed full-format proof, keep its small windows,
# and use a finite end-to-end budget shared by every recovery attempt.
LIMITS = {**ORIGINAL_LIMITS, 'max_control_bytes': 64 << 20, 'max_state_bytes': 8 << 20,
          'memory_bytes': 1 << 30, 'max_scratch_bytes': 1 << 30,
          'timeout_s': 600, 'checkpoint_timeout_s': 60}
from _source_access_fixture import local_source_access


def identity(row):
    return row


def test_union_declaration_keeps_all_owners_scope_and_only_compatible_flattening():
    left = data.from_items([{'id': 1}])
    right = Dataset(data.from_items([{'id': 2}])._source, LogicalPlan(), left._executor)
    a, b = object(), object()
    left._stages, right._stages = (a,), (b, a)
    value = left.union(right, ordered=True)
    assert value._stages == (a, b)
    assert all(item.executor is left._executor for item in value._source.inputs)
    assert len(value.union(left, ordered=True)._source.inputs) == 3
    mixed = value.union(left, ordered=False)
    assert len(mixed._source.inputs) == 2
    assert isinstance(mixed._source.inputs[0].source, UnionSource)
    foreign = Dataset(right._source, LogicalPlan(), object())
    with pytest.raises(ValueError, match='scope'):
        left.union(foreign)
    with pytest.raises(TypeError, match='bool'):
        left.union(right, ordered=1)


@pytest.mark.parametrize('ordered', [False, True])
@pytest.mark.parametrize('complete_budget', [False, True])
def test_public_union_reads_each_input_and_keeps_duplicates(tmp_path, ordered, complete_budget):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    def execute():
        with RunContext.start(tmp_path / 'run', limits=LIMITS if complete_budget else {**ORIGINAL_LIMITS, 'max_control_bytes': 4 << 20},
                execution=ExecutionConfig(workers=4, partitions=1, worker_mode='thread')):
            return data.from_items([{'id': 1}, {'id': 1}]).union(
                data.from_items([{'id': 2}, {'id': 3}]), ordered=ordered).take_all(max_rows=4, max_bytes=65536)
    if not complete_budget:
        with pytest.raises(DataflowError) as failure:
            execute()
        assert failure.value.code == 'RESOURCE_INFEASIBLE'
        return
    rows = execute()
    assert (rows if ordered else sorted(rows, key=lambda row: row['id'])) == [
        {'id': 1}, {'id': 1}, {'id': 2}, {'id': 3}]


def test_default_small_mapped_inputs_use_independent_saved_progress(tmp_path, monkeypatch):
    prepared = []
    prepare = DataflowExecution.prepare
    def observed(execution, *args, **kwargs):
        result = prepare(execution, *args, **kwargs)
        prepared.append(execution._physical)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', observed)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(
            workers=4, partitions=1, worker_mode='thread')):
        rows = data.range(3).map(identity).union(
            data.from_items([{'id': 7}, {'id': 8}]).map(identity), ordered=True).take_all(max_rows=5, max_bytes=65536)
    assert rows == [{'id': i} for i in (0, 1, 2, 7, 8)]
    assert prepared and all(physical.operator_checkpoint is not None for physical in prepared)
    assert not any('ordered_port_requires_finite_material' in edge.reason
                   for physical in prepared for edge in physical.exchanges)


def _ordered_ranges():
    return data.range(24).union(data.range(13), ordered=True)


def test_original_multiport_budget_does_not_grant_unfunded_async_capture(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from test_runtime_v3_real_seams import PreparationOnly
    def inspect(execution):
        assert execution._physical.bounds.max_resident_bytes == 256 << 20
        assert execution._physical.bounds.max_spill_bytes == 64 << 20
        assert execution._physical.checkpoint_storage_bytes is None
        assert any(edge.mode == 'finite_sealed' for edge in execution._physical.exchanges)
        raise PreparationOnly()
    monkeypatch.setattr(DataflowExecution, 'start', inspect)
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits={**ORIGINAL_LIMITS,
                'max_control_bytes': 64 << 20, 'max_state_bytes': 32 << 20},
                execution=ExecutionConfig(workers=4, partitions=1, worker_mode='thread')):
            _ordered_ranges().take_all(max_rows=37, max_bytes=65536)


@pytest.mark.parametrize('prefix_rows', [2, 17])
def test_finite_prefix_reaches_downstream_before_live_tail_can_produce(tmp_path, monkeypatch, prefix_rows):
    import time
    ready, reads = tmp_path / 'prefix-observed', tmp_path / 'tail-reads'
    prepared = []
    prepare = DataflowExecution.prepare
    def observed_plan(execution, *args, **kwargs):
        result = prepare(execution, *args, **kwargs)
        prepared.append(execution._physical)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', observed_plan)
    def tail():
        until = time.monotonic() + 10
        while not ready.exists():
            if time.monotonic() > until:
                raise RuntimeError('prefix did not reach downstream')
            time.sleep(.01)
        for index in range(10000):
            if index >= 500:
                raise RuntimeError('live tail was materialized instead of backpressured')
            with reads.open('a') as stream:
                stream.write(str(index) + '\n')
            yield {'id': index + prefix_rows + 1}
    def observed(row):
        if row['id'] == 1:
            ready.write_text('seen')
        return row
    with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2, 'timeout_s': 60,
            'memory_bytes': 512 << 20}, execution=ExecutionConfig(memory_bytes=512 << 20)):
        dataset = data.from_items([{'id': i} for i in range(1, prefix_rows + 1)]).union(
            data.from_iter(tail), ordered=True).map(observed)
        with local_source_access(dataset, tmp_path / 'source-capacity'):
            rows = dataset.take(prefix_rows + 1)
    assert rows == [{'id': i} for i in range(1, prefix_rows + 2)]
    assert 1 <= len(reads.read_text().splitlines()) < 500
    assert any(edge.mode == 'finite_sealed' for edge in prepared[0].exchanges)
    assert any(edge.mode == 'memory_incremental' for edge in prepared[0].exchanges)


def test_ordered_live_tail_cancellation_keeps_original_run_completion(tmp_path):
    import threading
    import time
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    ready = tmp_path / 'prefix-seen'
    def tail():
        index = 3
        while True:
            yield {'id': index}
            index += 1
            time.sleep(.005)
    def observed(row):
        if row['id'] == 1:
            ready.write_text('seen')
        return row
    with pytest.raises(RecoveryContractError, match='[Cc]ancel'):
        with RunContext.start(tmp_path / 'run', limits={'timeout_s': 60, 'memory_bytes': 512 << 20},
                execution=ExecutionConfig(memory_bytes=512 << 20)) as run:
            def cancel():
                until = time.monotonic() + 10
                while not ready.exists() and time.monotonic() < until:
                    time.sleep(.01)
                RunContext.cancel(run.ref)
            thread = threading.Thread(target=cancel)
            thread.start()
            try:
                with pytest.raises(Exception, match='[Cc]ancel'):
                    dataset = data.from_items([{'id': 1}, {'id': 2}]).union(
                        data.from_iter(tail), ordered=True).map(observed)
                    with local_source_access(dataset, tmp_path / 'source-capacity'):
                        dataset.take_all(max_rows=1000000, max_bytes=1024**3)
            finally:
                thread.join(12)
            assert ready.exists() and not thread.is_alive()
            assert not run.journal.execution_action('action-1')['result']


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_multiport_original_capture_and_cold_resume_keep_order_and_exact_rows(tmp_path, monkeypatch, worker_mode):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from test_checkpoint_window_sdk import separated
    from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement
    separated(monkeypatch, 'ephemeral')
    finish, observed = DataflowExecution._finish_publication, []
    def interrupt(execution, image):
        if any(value.local_boundary_ref is not None for value in image.contributions):
            assert execution._physical.checkpoint_storage_bytes is not None
            assert all(edge.mode == 'memory_incremental' for edge in execution._physical.exchanges)
            if not image.cut.final:
                observed.append(image)
                if len(observed) == 2:
                    raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=4, partitions=1, worker_mode=worker_mode)) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                _ordered_ranges().take_all(max_rows=37, max_bytes=65536)
    assert len(observed) == 2
    with RunContext.resume(ref, execution=ExecutionConfig(workers=4, partitions=1, worker_mode=worker_mode)) as run:
        before = run.journal.execution_commits('action-1')
        assert _ordered_ranges().take_all(max_rows=37, max_bytes=65536) == [
            {'id': i} for i in (*range(24), *range(13))]
        assert run.journal.execution_commits('action-1')[:len(before)] == before


def test_original_multiport_window_advances_during_slow_save_without_growing_future_port(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    import threading
    from test_checkpoint_window_sdk import separated
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    separated(monkeypatch, 'ephemeral')
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    import time
    from demiflow.execution.sources.source_readers import RangeReader
    advance = RangeReader._advance
    def delayed_first_source(reader):
        if reader._end == 24:
            time.sleep(.02)
        return advance(reader)
    monkeypatch.setattr(RangeReader, '_advance', delayed_first_source)
    put, handle, init = RunArtifactStore.put, DataflowExecution._handle_event, WorkerGraphRunner.__init__
    runners, after, pressures, events = [], [], [], []
    def initialize(runner, *args, **kwargs):
        init(runner, *args, **kwargs)
        assert runner._checkpoint_window is not None
        runners.append(runner)
    def slow_save(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert unblock.wait(4), 'Current union input did not progress beside its original saver'
            value = put(store, chunks, **kwargs)
            returned.set()
            return value
        return put(store, chunks, **kwargs)
    def observe(execution, event):
        value = handle(execution, event)
        events.append(event.kind)
        if event.kind == 'terminal' and entered.is_set() and not returned.is_set():
            after.append(event.payload['block']['row_count'])
        if event.kind == 'checkpoint_pressure':
            pressures.append(event)
        if entered.is_set() and sum(after) >= 2:
            for runner in runners:
                window = runner._checkpoint_window
                with window._lock:
                    assert window._next - window._confirmed <= window.spec.admission_units
                    assert all(all(held[i] <= window._output_limits[edge][i] for i in range(3))
                               for edge, held in window._output_held.items())
            unblock.set()
        return value
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialize)
    monkeypatch.setattr(RunArtifactStore, 'put', slow_save)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    try:
        with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
                workers=4, partitions=1, worker_mode='thread')):
            assert _ordered_ranges().take_all(max_rows=37, max_bytes=65536) == [
                {'id': i} for i in (*range(24), *range(13))]
        assert entered.is_set() and returned.is_set() and sum(after) >= 2
    except BaseException as error:
        error.add_note('Union capture events: ' + repr(events))
        error.add_note('Post-capture terminal rows: ' + repr(after))
        raise
    finally:
        unblock.set()


def test_shared_source_is_not_reexecuted_and_empty_inputs_do_not_block_order(tmp_path, monkeypatch):
    prepared = []
    prepare = DataflowExecution.prepare
    def observe(execution, *args, **kwargs):
        result = prepare(execution, *args, **kwargs)
        prepared.append(execution._physical)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', observe)
    seen = tmp_path / 'source-calls.txt'
    def note(row):
        with open(seen, 'a') as output:
            output.write(str(row['id']) + '\n')
        return row
    # Each independently retained finite edge needs its declared material
    # extent, including empty routes; this case tests shared computation.
    with RunContext.start(tmp_path / 'run', limits={**LIMITS, 'max_scratch_bytes': 4 << 30}, execution=ExecutionConfig(
            workers=4, partitions=1, worker_mode='thread')):
        shared = data.range(5).map(note)
        empty = data.range(0)
        rows = empty.union(shared, empty, shared, ordered=True).take_all(max_rows=10, max_bytes=65536)
    assert rows == [{'id': i} for i in (*range(5), *range(5))]
    assert seen.read_text().splitlines() == [str(i) for i in range(5)]
    durable = [edge for edge in prepared[0].exchanges
               if edge.mode in ('finite_sealed', 'durable_incremental')]
    assert len(durable) >= 2
    assert sum(edge.storage_bytes for edge in durable) <= prepared[0].bounds.max_spill_bytes


@pytest.mark.parametrize('ordered', [False, True])
def test_single_input_union_and_early_close_use_actual_input_lifecycle(tmp_path, ordered):
    with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
            workers=4, partitions=1, worker_mode='thread')):
        assert data.range(9).union(ordered=ordered).take(3) == [{'id': i} for i in range(3)]


def test_early_take_closes_unread_ordered_input_without_reordering_it(tmp_path, monkeypatch):
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'ephemeral')
    with RunContext.start(tmp_path / 'run', limits=LIMITS, execution=ExecutionConfig(
            workers=4, partitions=1, worker_mode='thread')):
        assert data.range(100).union(data.range(75), ordered=True).take(3) == [{'id': i} for i in range(3)]


def test_original_source_cursor_metadata_counts_actual_owner_and_rejects_foreign_objects():
    import sys
    from dataclasses import dataclass
    from demiflow.execution.contracts.dataflow import SourceCursor
    from demiflow.execution.contracts.record_codec import metadata_bytes
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    cursor = SourceCursor('a' * 64, {'next': 3}, 3, False, None, ())
    actual = sys.getsizeof(cursor) + metadata_bytes(vars(cursor))
    assert metadata_bytes(cursor) == actual
    pair = [cursor, cursor]
    assert metadata_bytes(pair) == sys.getsizeof(pair) + actual
    @dataclass
    class Foreign:
        next: int = 3
    class CursorSubclass(SourceCursor):
        pass
    for value in (Foreign(), CursorSubclass('a' * 64, {'next': 3}, 3, False, None, ())):
        with pytest.raises(DataflowError, match='closed platform data'):
            metadata_bytes(value)


def test_unbound_public_readers_compose_lazily_but_bound_runs_do_not_mix(tmp_path):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    left, right = data.range(2), data.range(3)
    assert left._executor is not right._executor
    combined = left.union(right, ordered=True)
    assert [item.executor for item in combined._source.inputs] == [left._executor, right._executor]
    assert combined.take_all(max_rows=5, max_bytes=65536) == [{'id': i} for i in (0, 1, 0, 1, 2)]
    # Last result metadata must not silently turn an unbound declaration into
    # a binding to that auto-created action's run.
    assert combined.union(data.range(0), ordered=True)._source.inputs
    for options in ({}, {'execution': ExecutionConfig(resource_root=str(tmp_path / 'resources'))}):
        first = tmp_path / ('first-explicit' if options else 'first')
        second = tmp_path / ('second-explicit' if options else 'second')
        with RunContext.start(first, **options):
            a, same = data.range(1), data.range(2)
            assert a.union(same)._source.inputs
        with RunContext.start(second, **options):
            b = data.range(1)
            with pytest.raises(ValueError, match='scope'):
                a.union(b)


def test_repeated_cold_restore_does_not_grow_unread_future_port(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from test_checkpoint_window_sdk import separated
    from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement
    from demiflow.execution.contracts.local_boundary import decode_local_boundary
    from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows
    separated(monkeypatch, 'ephemeral')
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runners = []
    initialize = WorkerGraphRunner.__init__
    def remember(runner, executor):
        initialize(runner, executor)
        runners.append(runner)
    monkeypatch.setattr(WorkerGraphRunner, '__init__', remember)
    close_failures = []
    close = DataflowExecution.close
    def closed(execution):
        try:
            return close(execution)
        except BaseException as error:
            close_failures.append((type(error).__name__, str(error),
                                   tuple(getattr(error, '__notes__', ()))))
            raise
    monkeypatch.setattr(DataflowExecution, 'close', closed)
    seen = []
    def interrupt(execution, image):
        assert not image.cut.final
        assert all(edge.mode == 'memory_incremental' for edge in execution._physical.exchanges)
        windows = checkpoint_work_windows(execution._graph, execution._physical.stages,
            exchanges=execution._physical.exchanges, splits=execution._physical.splits,
            sources=execution._physical.sources, chunk_policies=execution._physical.chunk_policies,
            policy=execution._physical.policy, bounds=execution._physical.bounds)
        assert windows is not None
        gap_rows = {}
        for contribution in image.contributions:
            if contribution.local_boundary_ref is None:
                continue
            boundary = decode_local_boundary(b''.join(execution._store.read(
                contribution.local_boundary_ref, max_bytes=execution._bounds.max_control_bytes)),
                bounds=execution._bounds)
            for gap in boundary['gaps']:
                stream, coverage = gap['stream'], gap['coverage']
                if coverage['kind'] != 'edge':
                    continue
                edge_id = stream['edge_id']
                gap_rows[edge_id] = gap_rows.get(edge_id, 0) + sum(
                    end-start for block in coverage['blocks'] for start,end in block['rows'])
        seen.append(gap_rows)
        limits = {edge_id: ingress.rows for window in windows.values()
                  for edge_id, ingress in window.ingress.items()}
        assert all(count <= limits[edge_id] for edge_id,count in gap_rows.items()), repr(seen)
        raise InterruptedAfterAcknowledgement()
    # Six physical starts and their real closure inspections share one birth
    # deadline. Resume cannot replenish either the run or checkpoint allowance.
    ref = original_deadline = None
    for generation in range(5):
        with pytest.raises(InterruptedAfterAcknowledgement):
            configuration = ExecutionConfig(workers=4, partitions=1, worker_mode='thread')
            context = RunContext.start(tmp_path / 'run', limits=LIMITS, execution=configuration) if ref is None else RunContext.resume(ref, execution=configuration)
            with context as run:
                ref = run.ref
                if original_deadline is None:
                    original_deadline = run.deadline
                assert run.deadline == original_deadline
                with monkeypatch.context() as patch:
                    patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                    _ordered_ranges().take_all(max_rows=37, max_bytes=65536)
        # An expected interruption must not hide a saturated cleanup response
        # in exception notes and rely on a racing background lease release.
        assert not close_failures
        assert context._lease is None and not context._draining
    assert len(seen) == 5
    try:
        with RunContext.resume(ref, execution=ExecutionConfig(workers=4, partitions=1, worker_mode='thread')) as run:
            assert run.deadline == original_deadline
            assert _ordered_ranges().take_all(max_rows=37, max_bytes=65536) == [
                {'id': i} for i in (*range(24), *range(13))]
    except BaseException as error:
        states = []
        for runner in runners[-4:]:
            window = runner._checkpoint_window
            states.append(dict(nodes=[n.kernel.kind for n in runner.e._node_specs.values()],
                metrics=runner._metrics, paused=runner._paused, source=runner._unconfirmed_rows,
                window=(window._next, window._confirmed, window._active), held=window._output_held,
                restored=window._restored_outputs,
                queue=[(item['kind'], item.get('edge_id'), item.get('first_route_sequence'))
                       for item in runner._queue],
                ports=runner._finished_ports, finished=runner._finished,
                replay=runner._checkpoint_replay.remaining() if runner._checkpoint_replay else None))
        error.add_note('Final union owner states: ' + repr(states))
        raise


def test_cold_resume_does_not_extend_original_run_deadline(tmp_path, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.pipeline import run_context
    from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=LIMITS) as run:
            ref, deadline = run.ref, run.deadline
            raise InterruptedAfterAcknowledgement()
    with RunContext.resume(ref) as run:
        assert run.deadline == deadline
        with monkeypatch.context() as patch:
            patch.setattr(run_context.time, 'time', lambda: deadline + 1)
            with pytest.raises(RecoveryContractError, match='time budget exhausted'):
                run.check_stop()
