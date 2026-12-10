"""Independent checkpoints retain original private task state and reset points."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from operator_checkpoint_state_fixture import RunningTotal, HookTotal, total_function
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_state import hold_source_after


def task_map(dataset, callback):
    """Select the existing serial task kernel without public map's stage scope."""
    from demiflow.data.dataset import Dataset
    from demiflow.data.plan import CallableSpec, MapOp
    operation = MapOp(CallableSpec.create(callback))
    return Dataset(dataset._source, dataset._plan.append(operation), dataset._executor, dataset._stages)


def test_private_task_proof_rejects_overlapping_calls_and_allows_shared_image_sizing(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.kernels.operator_image_budget import measured_operator_state
    from test_checkpoint_plan_storage import prepared
    with prepared(tmp_path, task_map(data.range(7), RunningTotal)) as (execution, _):
        spec = next(node.kernel for node in execution._graph.nodes if node.kind == 'transform')
        assert measured_operator_state(spec)
        # Image sizing applies to the shared semantic owner too. Placement and
        # capture enforce its atomic group; this predicate does not authorize it.
        shared = replace(spec, configuration={**thaw_json(spec.configuration), 'shared_binding': 'other'})
        assert measured_operator_state(shared)
        for change in ({'concurrency': 2}, {'concurrency': True}, {'streaming_map': True},
                       {'callable_scope': 'worker'},
                       {'task_batch_rows': True}, {'task_batch_rows': 0}, {'task_batch_rows': 2**63}):
            changed = replace(spec, configuration={**thaw_json(spec.configuration), **change})
            assert not measured_operator_state(changed)


@pytest.mark.parametrize('form', ['class', 'closure', 'method', 'hook'])
@pytest.mark.parametrize('prefix', [2, 3])
def test_private_task_resumes_partial_owner_or_completed_boundary(
        tmp_path, monkeypatch, operator_store_capability, form, prefix, execution=None):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.streams import read_kernel_image
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Private task requested a global cut or recompiled its history')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            heads = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.state_refs.kernel') IS NOT NULL AND "
                "json_extract(head,'$.completion') IS NULL").fetchall()
        for head, in heads:
            head = json.loads(head)
            raw = read_kernel_image(owner._store, ArtifactRef(**head['state_refs']['kernel']),
                owner._bounds, occurrence=head['candidate']['unit']['occurrence_id'],
                partition=head['candidate']['unit']['partition_id'])
            saved = state_codec.loads(raw, max_bytes=owner._bounds.max_state_bytes)
            if saved.get('task', {}).get('input_frontier') == prefix:
                assert saved['task']['batch_rows'] == 3
                assert (saved['state'] is None) == (prefix == 3)
                assert saved['call_ordinal'] == prefix
                selected.append(saved['task'])
                raise RuntimeError('interrupt after private task confirmation')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    release = hold_source_after(monkeypatch, prefix, max_grant_rows=prefix)
    config = execution or ExecutionConfig(workers=1, partitions=1, worker_mode='process', batch_rows=3)
    def pipeline():
        callback = {'class': RunningTotal, 'closure': total_function(),
                    'method': RunningTotal().__call__, 'hook': HookTotal}[form]
        return task_map(data.range(7), callback)
    with pytest.raises(RuntimeError, match='interrupt after private task confirmation'):
        with RunContext.start(tmp_path / 'run', execution=config, limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}) as run:
            reference = run.ref
            pipeline().take_all(max_rows=10, max_bytes=1 << 20)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    release()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config) as resumed:
        actual = pipeline().take_all(max_rows=10, max_bytes=1 << 20)
        assert actual == [dict(id=i, total=sum(range(i // 3 * 3, i + 1)), count=i % 3 + 1)
                          for i in range(7)]
        with resumed.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
