"""Actual dispatch and sealed residency validation share the original scheduler."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.execution.scheduler.residency import finite_phases, pack_finite_phases
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_public_action_calls_original_fair_choice_before_physical_placement(tmp_path, monkeypatch):
    chosen, placed = [], []
    choose, place = DataflowScheduler.choose, DataflowScheduler.place
    def observe_choice(self, **kwargs):
        choice = choose(self, **kwargs)
        if choice.work is not None:
            chosen.append(choice.work.operation_id)
        return choice
    def observe_place(self, work, **kwargs):
        assert work.operation_id in chosen
        placed.append(work.operation_id)
        return place(self, work, **kwargs)
    monkeypatch.setattr(DataflowScheduler, 'choose', observe_choice)
    monkeypatch.setattr(DataflowScheduler, 'place', observe_place)
    with RunContext.start(tmp_path/'run'), local_execution(workers=2):
        result = data.from_items([{'n': x} for x in range(4)]).map(lambda row: {'n': row['n'] + 1}).take_all(
            max_rows=100, max_bytes=1 << 20)
    assert result == [{'n': x} for x in range(1, 5)]
    assert chosen and placed and set(placed) <= set(chosen)


@pytest.mark.parametrize('members', [('b0', 'a1'), ('b0', 'unknown'), ('b0', 'b0')])
@pytest.mark.parametrize('packed', [False, True])
def test_residency_checks_every_endpoint(members, packed):
    stages = (NS(stage_id='a', partitions=('a0', 'a1')), NS(stage_id='b', partitions=('b0',)))
    edge = NS(producer_partitions=('a0',), consumer_partitions=members,
              mode='finite_sealed', chunk_domain_id=None)
    physical = NS(stages=stages, exchanges=(edge,), jobs=(), value_edges=())
    with pytest.raises(DataflowError) as error:
        (pack_finite_phases(physical, fits=lambda group: True) if packed else finite_phases(physical))
    assert error.value.code == 'INVALID_CONTRACT'
