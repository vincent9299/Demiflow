"""Real semantic state and progress at independent save/restore boundaries."""
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from operator_checkpoint_state_fixture import (RunningTotal, WideTotal, HookTotal, TypedHookTotal,
    ConcurrentHookTotal, total_function, BatchTotal, SilentFirstBatchTotal, ConcurrentBatchTotal, WorkerTotal, BoundTotal)


def hold_source_after(monkeypatch, rows, *, max_grant_rows=None):
    """Keep a real prefix nonfinal until the original async save is observed.

    Use ordinary source backpressure, not a shorter flush delay or a sleep in
    the business function. Only original grants permit reading; duplicate
    operations still receive the exact original reply.
    """
    from demiflow.execution.scheduler.execution_shares import ExecutionShareState
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, ShareWait
    original = ExecutionShareState.lease_source_window
    granted, issued = [0], set()
    def limited(owner, source_binding, *, operation_id, desired_rows, desired_bytes):
        with owner._lock:
            key = (owner._source_key(source_binding), operation_id)
            if key not in issued and granted[0] >= rows:
                return ShareWait('capacity')
            result = original(owner, source_binding, operation_id=operation_id,
                desired_rows=desired_rows if max_grant_rows is None else min(desired_rows, max_grant_rows),
                desired_bytes=desired_bytes)
            if isinstance(result, SourceWindowGrant) and key not in issued:
                issued.add(key)
                granted[0] += result.rows
            return result
    monkeypatch.setattr(ExecutionShareState, 'lease_source_window', limited)
    return lambda: monkeypatch.setattr(ExecutionShareState, 'lease_source_window', original)


@pytest.mark.parametrize(('mode', 'phases', 'actor', 'default_resources'), [
    ('thread', False, RunningTotal, False), ('process', True, RunningTotal, False),
    ('thread', False, WideTotal, False),
    ('process', False, HookTotal, False), ('thread', False, TypedHookTotal, False),
    ('thread', False, ConcurrentHookTotal, False), ('process', False, total_function, False),
    ('process', False, WorkerTotal, False), ('process', False, WorkerTotal, True),
    ('thread', False, BoundTotal, True), ('process', False, BoundTotal, True),
])
def test_plain_state_and_consumed_prefix_restore_together(
        tmp_path, monkeypatch, operator_store_capability, mode, phases, actor, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_operator_checkpoint_remote import independent_unfused
    from test_checkpoint_window_sdk import separated
    if phases:
        separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        independent_unfused if phases else compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent semantic state requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            found = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if found:
            selected.append(json.loads(found[0]))
            if actor is WorkerTotal and default_resources:
                from demiflow.execution.contracts import state_codec
                from demiflow.execution.contracts.dataflow import ArtifactRef
                from demiflow.execution.storage.streams import read_kernel_image
                head = selected[-1]
                raw = read_kernel_image(owner._store, ArtifactRef(**head['state_refs']['kernel']),
                    owner._bounds, occurrence=head['candidate']['unit']['occurrence_id'],
                    partition=head['candidate']['unit']['partition_id'])
                saved = state_codec.loads(raw, max_bytes=owner._bounds.max_state_bytes)
                assert saved['state'] is None
                assert len(saved['worker_states']) == 2 and any(saved['worker_states'])
            raise RuntimeError('interrupt after independent semantic state')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    release_source = (hold_source_after(monkeypatch, 2,
        max_grant_rows=2 if default_resources else None) if not phases else lambda: None)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    # A small, already sealed phase can finish within the local coalescing
    # delay. Exceed the maximum original output window to force a real
    # non-final state boundary without relying on per-row saves or sleeps.
    count = 65 if phases else 11
    def pipeline():
        if actor is BoundTotal:
            return data.range(count).map(actor, inputs={'value': 'id'},
                outputs={'total': 'total', 'count': 'count'})
        concurrency = 10 if actor is ConcurrentHookTotal else 2 if actor is WorkerTotal else 1
        return data.range(count).map(actor() if actor is total_function else actor,
            concurrency=concurrency, node_concurrency=concurrency,
            callable_scope='worker' if actor is WorkerTotal else 'stage')
    with pytest.raises(RuntimeError, match='interrupt after independent semantic state'):
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else {
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=config) as run:
            reference = run.ref
            pipeline().take_all(max_rows=count + 1, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config) as resumed:
        rows = pipeline().take_all(max_rows=count + 1, max_bytes=1048576)
        if actor is WorkerTotal:
            assert sorted(row['id'] for row in rows) == list(range(11))
            owners = {row['owner'] for row in rows}
            assert 1 <= len(owners) <= 2
            for owner in owners:
                sequence = sorted((row for row in rows if row['owner'] == owner), key=lambda row: row['count'])
                assert [row['count'] for row in sequence] == list(range(1, len(sequence)+1))
                total = 0
                for row in sequence:
                    total += row['id']
                    assert row['total'] == total
        elif actor is ConcurrentHookTotal:
            assert sorted(row['id'] for row in rows) == list(range(11))
            assert 1 < max(row['peak'] for row in rows) <= 10
            ordered = sorted(rows, key=lambda row: row['count'])
            assert [row['count'] for row in ordered] == list(range(1, 12))
            total = 0
            for row in ordered:
                total += row['id']
                assert row['total'] == total
        else:
            assert rows == [dict(id=i, total=i*(i+1)//2, count=i+1) for i in range(count)]
        with resumed.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_plain_image_budget_covers_original_codec_and_detached_copy():
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.record_codec import raw_workspace, json_copy_workspace
    from demiflow.execution.kernels.operator_state import snapshot_auto_state
    from demiflow.execution.kernels.operator import _fixed_batch_image_template
    limit = 1 << 20
    for fields in ({'values': [None]*16000}, {'values': [{} for _ in range(4000)]},
            {'text': '\U0010ffff'*20000}, {str(i): i for i in range(4000)}):
        owner = RunningTotal()
        vars(owner).clear()
        vars(owner).update(fields)
        image = _fixed_batch_image_template()
        image['state'] = dict(mode='plain_json', value=snapshot_auto_state(owner, max_bytes=limit))
        bound = state_codec.plain_image_workspace_bound(limit)
        state_codec.measure(image, max_bytes=limit, workspace_bytes=bound)
        raw = state_codec.dumps(image, max_bytes=limit)
        assert raw_workspace(raw) + json_copy_workspace(fields) < bound
        assert state_codec.loads(raw, max_bytes=limit)['state']['value']['fields'] == fields


@pytest.mark.parametrize(('mode', 'cut', 'actor', 'flush', 'default_resources'), [
    ('thread', 'pending', BatchTotal, None, False), ('process', 'completed', BatchTotal, None, False),
    ('thread', 'completed', SilentFirstBatchTotal, None, False), ('thread', 'completed', ConcurrentBatchTotal, None, False),
    ('thread', 'pending', BatchTotal, 60, False), ('thread', 'pending', BatchTotal, None, True),
    ('process', 'completed', BatchTotal, None, True)])
def test_stateful_fixed_batch_restores_state_membership_and_original_tail(
        tmp_path, monkeypatch, operator_store_capability, mode, cut, actor, flush, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Stateful fixed batch requested a global checkpoint')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            found = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0]." + cut + "[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if found:
            selected.append(json.loads(found[0]))
            raise RuntimeError('interrupt original stateful batch')
        return result
    def pipeline():
        concurrency = 3 if actor is ConcurrentBatchTotal else 1
        return data.range(count).map_batches(actor, batch_size=3, batch_format='rows',
            concurrency=concurrency, node_concurrency=concurrency, flush_interval=flush)
    count = 35 if actor is ConcurrentBatchTotal else 11
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    release_source = (hold_source_after(monkeypatch, 2 if cut == 'pending' else 6,
        max_grant_rows=2 if default_resources else None)
        if actor is not ConcurrentBatchTotal else lambda: None)
    with pytest.raises(RuntimeError, match='interrupt original stateful batch'):
        with RunContext.start(tmp_path / 'run', execution=config, limits={} if default_resources else {
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096,
                'max_batch_bytes': 49152 if actor is ConcurrentBatchTotal else 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 12 if actor is ConcurrentBatchTotal else 2,
                'checkpoint_unconfirmed_bytes': 49152 if actor is ConcurrentBatchTotal else 8192}) as run:
            reference = run.ref
            pipeline().take_all(max_rows=20, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    expected = [dict(members=[0, 1, 2], total=3, calls=1),
        dict(members=[3, 4, 5], total=15, calls=2),
        dict(members=[6, 7, 8], total=36, calls=3),
        dict(members=[9, 10], total=55, calls=4)]
    with RunContext.resume(reference, execution=config):
        actual = pipeline().take_all(max_rows=20, max_bytes=1048576)
        if actor is ConcurrentBatchTotal:
            batches = [list(range(i, min(i+3, count))) for i in range(0, count, 3)]
            assert sorted(row['members'] for row in actual) == batches
            ordered = sorted(actual, key=lambda row: row['calls'])
            assert [row['calls'] for row in ordered] == list(range(1, len(batches)+1))
            total = 0
            for row in ordered:
                total += sum(row['members'])
                assert row['total'] == total
            assert 1 < max(row['peak'] for row in actual) <= 3
        else:
            assert actual == (expected[1:] if actor is SilentFirstBatchTotal else expected)


def test_oversized_semantic_image_fails_without_retry_or_publication(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    class TooWide:
        def __call__(self, row):
            # The plain fields fit their limit, but the complete original
            # kernel image (identity and progress included) does not.
            self.padding = 'x' * ((1 << 20) - 1024)
            return row
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    snapshot, failures = OperatorKernel.snapshot, []
    def observed(kernel, **kwargs):
        try:
            return snapshot(kernel, **kwargs)
        except DataflowError as error:
            failures.append(error.code)
            raise
    monkeypatch.setattr(OperatorKernel, 'snapshot', observed)
    with pytest.raises(DataflowError, match='state byte budget'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
            data.range(3).map(TooWide, concurrency=1, node_concurrency=1).take_all(max_rows=10, max_bytes=1048576)
    assert failures == ['BUDGET_EXCEEDED']
    with run.journal._connection() as db:
        assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (0,)


def test_independent_capture_rejects_unpaired_and_reserved_hooks_before_call():
    from demiflow.execution.operator_bindings.state import freeze_state
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    class HalfHook:
        def snapshot_state(self):
            pytest.fail('A missing restore hook must be rejected before capture')
    class ReservedHook:
        def __demiflow_snapshot__(self):
            pytest.fail('A user owner cannot replace the original state adapter')
        def __demiflow_restore__(self, value):
            pass
    for owner in (HalfHook(), ReservedHook()):
        with pytest.raises(DataflowError, match='original semantic adapter'):
            freeze_state(owner, max_bytes=1 << 20, occurrence='actor', resolve=lambda value: value,
                function_slots=pytest.fail, mark_restriction=pytest.fail, require_recoverable=True)


@pytest.mark.parametrize('measured', [False, True])
def test_measured_hook_image_rejects_large_native_parent_before_packing(monkeypatch, measured):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.kernels.operator import OperatorKernel
    from types import SimpleNamespace
    import numpy as np
    owner = SimpleNamespace(_operator_inputs=True, _occurrence='actor',
        _operator_state_workspace=65536 if measured else None)
    image = {'state': {'mode': 'hooks', 'value': np.zeros(1 << 20, dtype='uint8')[:1]}}
    def forbidden(*args, **kwargs):
        pytest.fail('An unadmitted native parent reached the packing allocation')
    monkeypatch.setattr(state_codec, '_encode_value', forbidden)
    with pytest.raises(DataflowError, match='budget|window|workspace'):
        OperatorKernel._encode_snapshot(owner, image, maximum=4096,
            capture_bytes=4096, capture_workspace=65536, capture_admit=None)
