"""Finite aggregation as a normal Dataset transform and normal action input."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest

from demiflow import data
from demiflow.data.aggregate import AggregateFnV2, Count, Mean, Min, Sum
from demiflow.data.dataset import Dataset
from demiflow.execution.pipeline.run_context import RunContext


class Ordered(AggregateFnV2):
    def __init__(self):
        super().__init__('visited', tuple, on='id', ignore_nulls=False)

    def initial_state(self):
        return ('initial',)

    def aggregate_block(self, block):
        assert len(block) == 1
        return (block[0]['id'],)

    def combine(self, current, new):
        return current + new

    def finalize(self, state):
        return (*state, 'final')


def test_aggregate_emits_to_downstream_only_after_real_eoi(tmp_path):
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=3, partitions=3, worker_mode='thread', temp_directory=str(tmp_path)):
        source = data.range(97).filter(lambda row: row['id'] % 3 == 0)
        aggregate = source.aggregate(Sum('id', alias_name='total'), Count(alias_name='count'), Ordered())
        assert run.journal.execution_action('action-1') is None
        result = aggregate.map(lambda row: {'payload': row}).take(1)
        ids = tuple(range(0, 97, 3))
        assert result == [{'payload': {'total': sum(ids), 'count': len(ids),
                                      'visited': ('initial', *ids, 'final')}}]
        assert run.position == 1


def test_empty_input_produces_a_normal_row_with_builtin_and_custom_values(tmp_path):
    with RunContext.start(tmp_path / 'run'), _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        aggregate = data.range(0).aggregate(Count('id', ignore_nulls=True), Sum('id', ignore_nulls=False),
                                            Mean('id', ignore_nulls=False), Ordered(),
                                            Min('id', ignore_nulls=False, zero_factory=lambda: 17))
        assert list(aggregate.iter_rows()) == [
            {'count(id)': 0, 'sum(id)': None, 'mean(id)': None,
             'visited': ('initial', 'final'), 'min(id)': 17}]


def test_completed_aggregate_result_replays_through_ordinary_action(tmp_path, monkeypatch):
    class Interrupted(RuntimeError):
        pass

    def pipeline():
        return data.range(7).aggregate(Sum('id', alias_name='total')).take_all(max_rows=1_000_000, max_bytes=1024**3)

    expected = [{'total': 21}]
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            reference = run.ref
            assert pipeline() == expected
            commits = run.journal.execution_commits('action-1')
            assert commits and all(commit['status'] == 'acked' for commit in commits)
            raise Interrupted('stop after the committed action')
    from demiflow.execution.kernels import aggregate
    monkeypatch.setattr(aggregate, 'finish_aggregate', lambda *a, **k: pytest.fail('finished node was folded again'))
    with RunContext.resume(reference) as resumed, _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        assert pipeline() == expected
        assert resumed.journal.execution_commits('action-1') == commits


def test_recovery_after_first_input_cut_yields_one_aggregate_row(tmp_path, monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator

    class Interrupted(RuntimeError):
        pass

    original = DataflowCheckpointCoordinator.commit
    boundary = []

    def commit(coordinator, *args, **kwargs):
        image = original(coordinator, *args, **kwargs)
        if not image.cut.final:
            boundary.append(image.commit_id)
            raise Interrupted('first finite input checkpoint')
        return image

    def consume():
        return data.range(193).aggregate(Sum('id', alias_name='total'), Count(alias_name='count')).take_all(max_rows=1_000_000, max_bytes=1024**3)

    with monkeypatch.context() as patched:
        patched.setattr(DataflowCheckpointCoordinator, 'commit', commit)
        with pytest.raises(Interrupted, match='finite input checkpoint'):
            with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 16,
                    'checkpoint_interval_ms': 60000}) as run, _local_execution(
                        workers=2, worker_mode='thread', temp_directory=str(tmp_path)):
                reference = run.ref
                consume()
    assert len(boundary) == 1
    with RunContext.resume(reference) as resumed, _local_execution(
            workers=2, worker_mode='thread', temp_directory=str(tmp_path)):
        assert consume() == [{'total': sum(range(193)), 'count': 193}]
        assert any(fact['commit_id'] == boundary[0] and fact['status'] == 'acked'
                   for fact in resumed.journal.execution_commits('action-1'))


@pytest.mark.parametrize(('method', 'args', 'expected'), [
    ('count', (), {'count': 3}),
    ('sum', (), {'sum(id)': 3}),
    ('min', ('id',), {'min(id)': 0}),
    ('max', (['id'],), {'max(id)': 2}),
    ('mean', ('id',), {'mean(id)': 1.0}),
    ('std', ('id',), {'std(id)': 1.0}),
])
def test_public_helpers_remain_lazy_until_take(tmp_path, method, args, expected):
    with RunContext.start(tmp_path / 'run') as run, _local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        source = data.range(3)
        result = getattr(source, method)(*args)
        assert isinstance(result, Dataset)
        assert source._plan.is_empty
        assert run.journal.execution_action('action-1') is None
        assert result.take(1) == [expected]


def test_column_omission_only_uses_static_declarations(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail('aggregate declaration read its upstream')

    source = data.range(3).map(fail)
    monkeypatch.setattr(source._executor, 'execute', fail)
    with pytest.raises(ValueError, match='explicit column names'):
        source.sum()
    assert source.select_columns(['total']).sum()._plan.operations[-1].names == ('sum(total)',)
    assert source.count().sum()._plan.operations[-1].names == ('sum(count)',)
    with pytest.raises(ValueError, match='non-negative integer'):
        source.std('total', ddof=-1)
    with pytest.raises(ValueError, match='unique'):
        source.mean(['total', 'total'])
