"""Unknown fold extents retain original answers with bounded spool metadata."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_finite_kernels import declared, forbid_cuts
from test_operator_checkpoint_finite_sealed import independent_finite


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_unknown_file_extent_fold_completes_without_a_common_cut(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.worker import operator_plan
    query = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return query(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbid_cuts(monkeypatch)
    source = tmp_path/'input.jsonl'
    source.write_text(''.join(json.dumps(dict(key=i % 9, id=i))+'\n' for i in range(18)))
    def fold(acc, row):
        return dict(key=row['key'], total=(acc or {}).get('total', 0) + row['id'])
    with RunContext.start(tmp_path/'run', limits=declared(),
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)) as run:
        result = data.read_json(str(source)).reduce_by_key('key', fold).take_all(
            max_rows=9, max_bytes=1 << 20)
        assert sorted(result, key=lambda row: row['key']) == [dict(key=i, total=2*i+9) for i in range(9)]
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        assert sealed['physical'].operator_checkpoint['schema'] == 'demiflow.operator_checkpoint_spec.v13'


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_indexed_fold_restores_original_random_answers_before_downstream_completion(
        tmp_path, monkeypatch, operator_store_capability, mode, *, execution=None):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.contracts.operator_checkpoint import INDEXED_DESCRIPTOR_SCHEMA
    query = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return query(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbidden = forbid_cuts(monkeypatch)
    source, audit = tmp_path/'input.jsonl', str(tmp_path/'answers.jsonl')
    groups = 65
    source.write_text(''.join(json.dumps(dict(key=i % groups, id=i))+'\n' for i in range(2*groups)))
    def fold(acc, row):
        import uuid
        result = dict(key=row['key'], count=(acc or {}).get('count', 0) + 1,
            total=(acc or {}).get('total', 0) + row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as stream:
            stream.write(json.dumps(result)+'\n')
        return result
    def pipeline():
        return data.read_json(str(source)).reduce_by_key('key', fold).take_all(
            max_rows=groups, max_bytes=1 << 20)
    snapshot, captures = OperatorKernel.snapshot, []
    def checked(kernel, *args, **kwargs):
        if kernel._spec.kind == 'reduce':
            assert kernel._finish_cursor is None
            captures.append(kernel._emitted)
        return snapshot(kernel, *args, **kwargs)
    monkeypatch.setattr(OperatorKernel, 'snapshot', checked)
    pump, saved = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [n.occurrence_id for n in owner._graph.nodes if n.kernel.kind == 'reduce']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        head = next((h for h in heads if h['candidate']['unit']['occurrence_id'] == occurrence
            and h['completion']), None)
        if head is not None:
            saved.append(head)
            assert not any(h['completion'] for h in heads
                if h['candidate']['unit']['occurrence_id'] != occurrence
                and h['candidate']['unit']['scope_kind'] != 'source')
            raise RuntimeError('interrupt after confirmed indexed fold')
        return result
    execution = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed indexed fold') as failure:
        with RunContext.start(tmp_path/'run', limits=declared(), execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    descriptors = [part for output in saved[-1]['outputs'] for part in output['segments']]
    roots = [part for part in descriptors if part.get('schema') == INDEXED_DESCRIPTOR_SCHEMA]
    assert roots and sum(root['index']['count'] for root in roots) >= 64
    assert len(descriptors) < groups
    before = Path(audit).read_bytes()
    calls = [json.loads(line) for line in before.splitlines()]
    assert len(calls) == 2*groups
    expected = sorted((row for row in calls if row['count'] == 2), key=lambda row: row['key'])
    assert [row['total'] for row in expected] == [2*i+groups for i in range(groups)]
    if mode == 'thread':
        assert captures and set(captures) <= {0, groups}
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert sorted(pipeline(), key=lambda row: row['key']) == expected
    assert Path(audit).read_bytes() == before


@pytest.mark.parametrize('space', ['available', 'exhausted', 'legacy'])
def test_indexed_candidate_refills_only_real_free_storage_inside_original_writer(
        tmp_path, monkeypatch, operator_store_capability, space):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    from test_operator_checkpoint_storage import worker_store
    from test_checkpoint_capture_registration import _amounts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    source = tmp_path/'source.jsonl'
    source.write_text('{"key":0,"id":1}\n')
    def fold(acc, row):
        return row
    dataset = data.read_json(str(source)).reduce_by_key('key', fold)
    kind = 'relational'
    if space == 'legacy':
        dataset, kind = data.range(1).map(lambda row: row), 'transform'
    preparation = dict(memory_bytes=4 << 30, scratch_bytes=2 << 30, control_bytes=32 << 20)
    with worker_store(tmp_path, kind=kind, dataset=dataset, preparation=preparation, register_peers=False) as values:
        execution, ledger, candidate, _, _, store, _ = values
        try:
            assert (execution._physical.operator_checkpoint['schema'] == 'demiflow.operator_checkpoint_spec.v13') == (space != 'legacy')
            assert json.loads(ledger.plan)['schema'] == ('demiflow.operator_checkpoints.v1' if space == 'legacy' else 'demiflow.operator_checkpoints.v2')
            key = identity(['checkpoint-plan-reservation-v1', ledger.run['run_id'], ledger.action_id,
                            execution._physical.plan_id])
            consumed, reservations = _amounts(ledger.journal)
            original = reservations[key]
            # Keep an earlier append's entire byte reservation owned. This is a
            # ledger-level pressure fixture; no physical deletion or fake refund.
            with ledger.journal.execution_guard(ledger.fence) as db:
                ledger.journal._borrow_checkpoint_storage(db, key, 'earlier-output-windows', original)
                if space == 'exhausted':
                    ceiling = execution._bounds.max_spill_bytes
                    ledger.journal.reserve_budgets_in_transaction(db, 'other-live-writer',
                        {'artifact_staging_bytes': (ceiling - consumed, ceiling)})
            before, owners = _amounts(ledger.journal)
            assert owners[key] == 0 and owners['earlier-output-windows'] == original
            if space == 'available':
                reference = store.put(iter((b'new original window',)), max_bytes=4096, media_type='application/octet-stream')
                assert b''.join(store.read(reference, max_bytes=4096)) == b'new original window'
                after, owners = _amounts(ledger.journal)
                assert before < after <= execution._bounds.max_spill_bytes
                assert owners['earlier-output-windows'] == original and owners[key] <= original
            else:
                with pytest.raises(ExecutionBudgetExceeded):
                    store.put(iter((b'no capacity',)), max_bytes=4096, media_type='application/octet-stream')
                after, owners = _amounts(ledger.journal)
                assert after == before and owners[key] == 0
            assert ledger.head(operator_unit_id(candidate['unit'], bounds=execution._bounds)) is None
        finally:
            # This storage fixture is synchronous WireLoopback, with no
            # native Worker. Supply its exact exit fact only after closing
            # that physical writer, so preparation teardown can abandon the
            # unconfirmed candidate. Real worker exit is exercised above.
            store.close()
            from demiflow.execution.hosts.run_state import RunResourceState
            original_exit = RunResourceState.confirmed_work_exit
            origin = candidate['origin']
            def exited(owner, **kwargs):
                if (kwargs['run_id'], kwargs['fence'], kwargs['allocation_id'], kwargs['boot_id']) == (
                        ledger.run['run_id'], origin['fence'], origin['allocation_id'], origin['boot_id']):
                    return True
                return original_exit(owner, **kwargs)
            monkeypatch.setattr(RunResourceState, 'confirmed_work_exit', exited)

