"""Real semantic state and progress at independent save/restore boundaries."""
import json

import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from operator_checkpoint_state_fixture import RunningTotal, WideTotal


@pytest.mark.parametrize(('mode', 'phases', 'actor'), [
    ('thread', False, RunningTotal), ('process', True, RunningTotal),
    ('thread', False, WideTotal),
])
def test_plain_state_and_consumed_prefix_restore_together(
        tmp_path, monkeypatch, operator_store_capability, mode, phases, actor):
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
                "json_extract(head,'$.state_refs.kernel') IS NOT NULL "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if found:
            selected.append(json.loads(found[0]))
            raise RuntimeError('interrupt after independent semantic state')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    def pipeline():
        return data.range(11).map(actor, concurrency=1, node_concurrency=1)
    with pytest.raises(RuntimeError, match='interrupt after independent semantic state'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=config) as run:
            reference = run.ref
            pipeline().take_all(max_rows=20, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config) as resumed:
        assert pipeline().take_all(max_rows=20, max_bytes=1048576) == [
            dict(id=i, total=i*(i+1)//2, count=i+1) for i in range(11)]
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


def test_plain_state_declaration_cannot_invoke_a_dynamic_business_hook():
    from demiflow.execution.operator_bindings.state import freeze_state
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    class Hooks:
        def snapshot_state(self):
            pytest.fail('A plain-state declaration invoked an unproved hook')
        def restore_state(self, value):
            pytest.fail('A plain-state declaration invoked an unproved hook')
    with pytest.raises(DataflowError, match='original plain-data owner'):
        freeze_state(Hooks(), max_bytes=1 << 20, occurrence='actor', resolve=lambda value: value,
            function_slots=pytest.fail, mark_restriction=pytest.fail, plain_only=True)
