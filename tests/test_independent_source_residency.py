"""A finite source completes independently only with its original reader proof."""
from demiflow.execution import ExecutionConfig
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.data.datasource import Datasource, ReadTask
from demiflow.data.sources import DatasourceSource, ItemsSource, MaterializedSource, RangeSource
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.sources.materialized_input import InputMaterializedHandle
from demiflow.execution.sources.snapshots import snapshot_source
from test_runtime_v3_x import make_bounds


def _unopened():
    raise AssertionError('Unproved reader executed before resource admission')


class FiniteConnector(Datasource):
    def snapshot_identity(self):
        return {'fixed_version': 1}

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        return [ReadTask(_unopened)]


class CustomMaterializedHandle(InputMaterializedHandle):
    def rows(self):
        return _unopened()


def _snapshot(source):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    return snapshot_source(source, action=SimpleNamespace(action_id='test-source'),
                           store=None, bounds=make_bounds(), policy=policy)


@pytest.mark.parametrize('kind', ['items', 'range', 'materialized'])
def test_exact_sealed_input_has_passive_independent_completion_proof(kind):
    source = (ItemsSource([{'id': 1}]) if kind == 'items' else RangeSource(1) if kind == 'range'
              else data.from_items([{'id': 1}])._source)
    snapshot = _snapshot(source)
    assert snapshot.finite and snapshot.replay == 'seek'
    assert snapshot.immutable_identity['independent_completion'] is True


@pytest.mark.parametrize('kind', ['connector', 'custom_handle'])
def test_finite_seek_does_not_prove_absence_of_a_downstream_dependency(kind):
    source = (DatasourceSource(FiniteConnector()) if kind == 'connector' else
              MaterializedSource(CustomMaterializedHandle([{'id': 1}], format='items', max_bytes=65536),
                                 row_count=1))
    snapshot = _snapshot(source)
    assert snapshot.finite and snapshot.replay == 'seek'
    assert snapshot.immutable_identity.get('independent_completion') is not True


def _identity(row):
    return row


@pytest.mark.parametrize('workers', [1, 4])
def test_finite_candidate_releases_only_source_before_nonrecoverable_work(tmp_path, monkeypatch, workers):
    plans = []
    original = DataflowExecution.prepare
    def prepare(execution, *args, **kwargs):
        result = original(execution, *args, **kwargs)
        plans.append((execution._graph, execution._physical))
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', prepare)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=workers, worker_mode='thread')):
        rows = (data.from_items([{'id': 'first'}])
            .admit_rows(path=tmp_path / 'admission', key='id', quotas=[{'on': [], 'limit': 1}])
            .map(_identity).take_all(max_rows=1, max_bytes=65536))
    assert [row['admission']['status'] for row in rows] == ['admitted']
    graph, physical = plans[0]
    assert any(node.kernel.state == 'nonrecoverable' for node in graph.nodes)
    sources = {snapshot.source_id for snapshot in physical.sources}
    source_parts = {part for stage in physical.stages if set(stage.occurrences) <= sources
                    for part in stage.partitions}
    material = [edge for edge in physical.exchanges if edge.mode == 'finite_sealed']
    assert physical.policy.max_active_workers == workers
    if workers == 1 and not material:
        assert physical.physical_compositions  # Original shared instance makes the streaming group feasible.
    assert all(set(edge.producer_partitions) <= source_parts for edge in material)
    assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges if edge not in material)


def test_unproved_finite_connector_is_not_completed_to_make_an_actor_fit(tmp_path):
    from _source_access_fixture import local_source_access
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode='thread')):
            dataset = (data.read_datasource(FiniteConnector())
                .admit_rows(path=tmp_path / 'admission', key='id', quotas=[{'on': [], 'limit': 1}])
                .map(_identity))
            with local_source_access(dataset, tmp_path):
                dataset.take_all(max_rows=1, max_bytes=65536)
    assert not (tmp_path / 'admission').exists()
