"""A Limit or a take that is satisfied closes the demand on a kernel that finishes from a whole finite input."""
from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability  # noqa: F401
import pytest

LIMITS = {'timeout_s': 45, 'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}
TOP = [{'id': 29 - i} for i in range(3)]
CASES = {
    'limit': lambda: data.range(30).sort('id', descending=True).limit(3).take_all(max_rows=50, max_bytes=1 << 20),
    'take': lambda: data.range(30).sort('id', descending=True).take(3),
    'map_limit': lambda: data.range(30).sort('id', descending=True).map(lambda row: row).limit(3).take_all(
        max_rows=50, max_bytes=1 << 20),
    'limit_all': lambda: data.range(3).sort('id', descending=True).limit(3).take_all(max_rows=50, max_bytes=1 << 20),
    'limit_none': lambda: data.range(30).sort('id', descending=True).limit(0).take_all(max_rows=50, max_bytes=1 << 20),
}
EXPECTED = {'limit_all': [{'id': 2}, {'id': 1}, {'id': 0}], 'limit_none': []}


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('case', sorted(CASES))
def test_satisfied_demand_after_a_sort_with_operator_checkpoints(tmp_path, monkeypatch, operator_store_capability, case, mode):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with RunContext.start(tmp_path / 'run', limits=LIMITS,
                          execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)):
        rows = CASES[case]()
    assert rows == EXPECTED.get(case, TOP)


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('case', sorted(CASES))
def test_satisfied_demand_after_a_sort(tmp_path, case, mode):
    with RunContext.start(tmp_path / 'run', limits=LIMITS,
                          execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)):
        rows = CASES[case]()
    assert rows == EXPECTED.get(case, TOP)


@pytest.mark.parametrize('case', sorted(CASES))
def test_satisfied_demand_after_a_sort_with_default_settings(case):
    assert CASES[case]() == EXPECTED.get(case, TOP)
