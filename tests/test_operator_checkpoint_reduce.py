"""User folds drain their original iterator before independent confirmation."""
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_finite_kernels import declared, forbid_cuts
from test_operator_checkpoint_finite_sealed import independent_finite


def test_reducer_full_and_measured_requests_cover_the_actual_execution_subwindow():
    from dataclasses import replace
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
    from demiflow.execution.contracts.relational_region import relational_full_bytes, relational_floor_bytes
    from demiflow.execution.kernels.operator import finite_spool_windows
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_codec_profile_groups import request
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    # Keep the row/state declarations fixed and supply room for both the
    # full algorithm and its spool. Default small runs may select the floor.
    bounds = replace(bounds, max_resident_bytes=1 << 30)
    def count(state, row):
        return {'id': row['id'], 'count': (state or {}).get('count', 0) + 1}
    graph = lower_action(request(data.range(3).reduce_by_key('id', count)), bounds=bounds,
        inputs=CompileInputs(explicit_limits=frozenset())).graph
    spec, = [node.kernel for node in graph.nodes if node.kernel.kind == 'reduce']
    for total, required in ((spec.profile.requests['memory_bytes'], relational_full_bytes(spec, bounds)),
                           (spec.configuration['codec_min_bytes'], relational_floor_bytes(spec, bounds))):
        windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=total)
        assert windows['execution_bytes'] >= required
        assert total <= bounds.max_resident_bytes


def test_original_finite_reducer_keeps_its_declared_spool_and_computation_budget(
        tmp_path, monkeypatch, operator_store_capability):
    from dataclasses import replace
    from demiflow.execution.action_driver import dataflow
    original = dataflow.compile_physical_dataflow
    def finite(*args, **kwargs):
        kwargs['policy'] = replace(kwargs['policy'], durability='durable', fusion=False)
        plan = original(*args, **kwargs, _operator_checkpoints=False)
        assert plan.operator_checkpoint is None
        return plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', finite)
    def fold(state, row):
        return {'key': row['key'], 'count': (state or {}).get('count', 0) + 1}
    with RunContext.start(tmp_path / 'run', limits=declared(),
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        result = data.from_items([{'key': i % 3} for i in range(9)]).reduce_by_key(
            'key', fold).take_all(max_rows=3, max_bytes=65536)
    assert sorted(result, key=lambda row: row['key']) == [{'key': i, 'count': 3} for i in range(3)]


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_confirmed_user_fold_keeps_original_answers_and_never_captures_active_iterator(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.worker import operator_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbidden = forbid_cuts(monkeypatch)
    query = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return query(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    audit = str(tmp_path / 'fold-calls.jsonl')
    def fold(acc, row):
        import uuid
        result = dict(key=row['key'], count=(acc or {}).get('count', 0) + 1,
            total=(acc or {}).get('total', 0) + row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as stream:
            stream.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.from_items([dict(key=i % 9, id=i) for i in range(18)]).reduce_by_key(
            'key', fold).take_all(max_rows=9, max_bytes=1 << 20)
    snapshot, captures = OperatorKernel.snapshot, []
    def checked(kernel, *args, **kwargs):
        if kernel._spec.kind == 'reduce':
            assert kernel._finish_cursor is None
            captures.append(kernel._emitted)
        return snapshot(kernel, *args, **kwargs)
    monkeypatch.setattr(OperatorKernel, 'snapshot', checked)
    def interrupted(owner, heads, capacity):
        raise RuntimeError('interrupt after confirmed original fold')
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed original fold') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared(), execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupted)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    before = Path(audit).read_bytes()
    calls = [json.loads(line) for line in before.splitlines()]
    assert len(calls) == 18
    expected = sorted((row for row in calls if row['count'] == 2), key=lambda row: row['key'])
    assert [row['total'] for row in expected] == [2*i + 9 for i in range(9)]
    if mode == 'thread':
        assert captures and set(captures) <= {0, 9}
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert sorted(pipeline(), key=lambda row: row['key']) == expected
    assert Path(audit).read_bytes() == before
