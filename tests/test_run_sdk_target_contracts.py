"""Actual SDK declarations and run ownership retain the target contract."""
import threading

import pytest

from demiflow import data
from demiflow.data.api import DataAPI
from demiflow.data.dataset import Dataset, MaterializedDataset
from demiflow.data.plan import LogicalPlan, normalize_bound_inputs, normalize_outputs
from demiflow.data.sources import MaterializedSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunAction, RunContext, current_run


def test_action_identity_cannot_be_mutated_through_either_alias():
    declaration = {'kind': 'take', 'arguments': {'limit': 2}, 'members': ['original']}
    action = RunAction(None, 'action', declaration)
    digest = identity(declaration)
    declaration['arguments']['limit'] = 20
    action.declaration['members'].append('injected')
    assert action.declaration == {'kind': 'take', 'arguments': {'limit': 2}, 'members': ['original']}
    assert action.semantic_id == digest == identity(action.declaration)


def test_same_run_new_attempt_does_not_revive_old_lazy_dataset(tmp_path):
    with pytest.raises(ValueError, match='interrupt'):
        with RunContext.start(tmp_path / 'run') as first:
            old = data.range(3)
            original_binding = first.execution_binding
            raise ValueError('interrupt')
    with RunContext.resume(first.ref) as second:
        current = data.range(3)
        assert second.execution_binding != original_binding
        for combine in (lambda: current.union(old), lambda: current.join(old, on='id'),
                        lambda: current.exclude_keys(old, on='id')):
            with pytest.raises(ValueError, match='scope'):
                combine()
        with pytest.raises(DataflowError, match='run attempt'):
            old.take(1)
        assert second.position == 0  # rejected before admitting an action


def test_direct_data_api_uses_original_bound_executor(tmp_path):
    with RunContext.start(tmp_path/'run',execution=ExecutionConfig(worker_mode='thread')) as run:
        assert DataAPI()._executor is run.default_executor


def test_all_derived_declarations_keep_original_owners():
    actor = object()
    original = data.range(2)
    ds = Dataset(original._source, original._plan, original._executor, (actor,))
    right_actor = object()
    right = Dataset(original._source, original._plan, original._executor, (right_actor,))
    for derived in (ds.limit(1), ds.random_sample(.5), ds.sort('id'), ds.repartition(2),
                    ds.random_shuffle(), ds.randomize_block_order(), ds.group_batches('id'),
                    ds.reduce_by_key('id', lambda state, row: row)):
        assert derived._stages == (actor,)
    for derived in (ds.join(right, on='id'), ds.exclude_keys(right, on='id'), ds.union(right)):
        assert derived._stages == (actor, right_actor)


@pytest.mark.parametrize('value', [True, 1.5, '2'])
def test_declaration_integer_arguments_never_coerce(value):
    ds = data.range(3)
    for declare in (lambda: ds.limit(value), lambda: ds.repartition(value),
                    lambda: ds.random_shuffle(num_blocks=value),
                    lambda: ds.iter_batches(batch_size=value),
                    lambda: ds.iter_batches(prefetch_batches=value)):
        with pytest.raises((TypeError, ValueError)):
            declare()


def test_field_declarations_reject_ambiguous_names_and_known_collisions():
    for values in ({1: 'id'}, {'id': 1}, ['id', 'id']):
        with pytest.raises((TypeError, ValueError)):
            normalize_bound_inputs(values)
    with pytest.raises(ValueError, match='unique'):
        normalize_outputs({'a': 'id', 'b': 'id'})
    import pyarrow as pa
    ds = data.from_arrow(pa.table({'a': [1], 'b': [2]}))
    with pytest.raises(ValueError, match='collides'):
        ds.rename_columns({'a': 'b'})
    with pytest.raises(ValueError, match='one name'):
        ds.rename_columns(['x'])
    assert [agg.get_target_column() for agg in ds.sum()._plan.operations[-1].aggregates] == ['a', 'b']


def test_generic_exclusion_preserves_duplicate_left_rows_and_nulls(tmp_path):
    with RunContext.start(tmp_path / 'run',execution=ExecutionConfig(worker_mode='thread')):
        left = data.from_items([{'k': 1, 'v': 'a'}, {'k': 2, 'v': 'b'},
                                {'k': 2, 'v': 'c'}, {'k': None, 'v': 'n'}]).map(lambda row: row)
        right = data.from_items([{'k': 1}, {'k': 1}, {'k': None}])
        result = left.exclude_keys(right, on='k').take_all(max_rows=10, max_bytes=65536)
    assert sorted(row['v'] for row in result) == ['b', 'c', 'n']


def test_materialized_context_checks_open_and_preserves_body_error():
    class Handle:
        def check_open(self):
            raise RuntimeError('released')
        def release(self):
            raise RuntimeError('release failed')
    ds = MaterializedDataset(MaterializedSource(Handle()), LogicalPlan(), None)
    with pytest.raises(RuntimeError, match='released'):
        ds.__enter__()
    original = ValueError('business failed')
    ds.__exit__(ValueError, original, None)
    assert any('release failed' in note for note in original.__notes__)


def test_run_gc_error_keeps_original_failure_and_unconfirmed_owner(tmp_path, monkeypatch):
    from demiflow.execution.storage import gc
    closed = []
    def fail_gc(journal,fence,*,bounds,deadline):
        raise RuntimeError('GC failed')
    monkeypatch.setattr(gc, 'finish_run_gc', fail_gc)
    with pytest.raises(ValueError, match='business failed') as error:
        with RunContext.start(tmp_path / 'run') as run:
            run._finish_worker_hosts = lambda: closed.append('hosts')
            run.request_material_gc(run._run_control_bounds)
            raise ValueError('business failed')
    assert closed == ['hosts'] and run._lease is None and current_run() is None
    # A failed GC has not authorized terminal confirmation. The inactive
    # controller releases its entry lock but retains the durable original owner.
    from demiflow.execution.journal.run_reader import read_maintenance_owner
    assert run.journal.execution_status()['status'] == 'running'
    assert read_maintenance_owner(run.journal,run.fence)
    assert run._material_gc_pending is run._run_control_bounds
    assert run._material_gc_result['blocked']=='GC failed'
    assert any('GC failed' in note for note in error.value.__notes__)


def test_quarantined_worker_retains_lease_and_restores_context_once(tmp_path):
    release = threading.Event()
    worker = threading.Thread(target=release.wait)
    worker.start()
    try:
        with pytest.raises(ValueError, match='original failure'):
            with RunContext.start(tmp_path / 'run') as run:
                run.quarantine_worker(worker)
                raise ValueError('original failure')
        assert current_run() is None and run._lease is not None
    finally:
        release.set()
        worker.join(5)
        run._drain_finalizer.join(5)
    assert not run._drain_finalizer.is_alive() and run._lease is None
    assert run.journal.execution_status()['status'] == 'failed'
