"""Finite aggregation as a normal Dataset transform and normal action input."""
import pytest

from demiflow import data
from demiflow.data.aggregate import AggregateFnV2, Count, Mean, Min, Sum
from demiflow.data.dataset import Dataset
from demiflow.data.plan import AggregateOp
from demiflow.execution.pipeline.run_context import RunContext


def _node(dataset, *aggregates):
    return Dataset(dataset._source, dataset._plan.append(AggregateOp(aggregates)),
                   dataset._executor, dataset._stages)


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
    with RunContext.start(tmp_path / 'run') as run, data.local_execution(
            workers=3, partitions=3, worker_mode='thread', temp_directory=str(tmp_path)):
        source = data.range(97).filter(lambda row: row['id'] % 3 == 0)
        aggregate = _node(source, Sum('id', alias_name='total'), Count(alias_name='count'), Ordered())
        assert run.journal.execution_action('action-1') is None
        result = aggregate.map(lambda row: {'payload': row}).take(1)
        ids = tuple(range(0, 97, 3))
        assert result == [{'payload': {'total': sum(ids), 'count': len(ids),
                                      'visited': ('initial', *ids, 'final')}}]
        assert run.position == 1


def test_empty_input_produces_a_normal_row_with_builtin_and_custom_values(tmp_path):
    with RunContext.start(tmp_path / 'run'), data.local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        aggregate = _node(data.range(0), Count('id', ignore_nulls=True), Sum('id', ignore_nulls=False),
                          Mean('id', ignore_nulls=False), Ordered(),
                          Min('id', ignore_nulls=False, zero_factory=lambda: 17))
        assert list(aggregate.iter_rows()) == [
            {'count(id)': 0, 'sum(id)': None, 'mean(id)': None,
             'visited': ('initial', 'final'), 'min(id)': 17}]


def test_completed_aggregate_result_replays_through_ordinary_action(tmp_path, monkeypatch):
    class Interrupted(RuntimeError):
        pass

    def pipeline():
        return _node(data.range(7), Sum('id', alias_name='total')).take_all()

    expected = [{'total': 21}]
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run') as run, data.local_execution(
                workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
            reference = run.ref
            assert pipeline() == expected
            commits = run.journal.execution_commits('action-1')
            assert commits and all(commit['status'] == 'acked' for commit in commits)
            raise Interrupted('stop after the committed action')
    from demiflow.execution.kernels import aggregate
    monkeypatch.setattr(aggregate, 'finish_aggregate', lambda *a, **k: pytest.fail('finished node was folded again'))
    with RunContext.resume(reference) as resumed, data.local_execution(
            workers=1, worker_mode='thread', temp_directory=str(tmp_path)):
        assert pipeline() == expected
        assert resumed.journal.execution_commits('action-1') == commits
