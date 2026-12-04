"""The six consumers are the complete execution admission boundary."""
import inspect

import pytest

from demiflow import data
from demiflow.data import execution_contract
from demiflow.execution.contracts.dataflow import ActionProgram, ActionRequest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_registry import terminal_registry


CONSUMERS = {'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'}
RETIRED = {'count', 'aggregate', 'schema', 'columns', 'size_bytes',
           'write_datasink', 'write_lance', 'write_file', 'run_stream'}


def test_only_six_request_types_and_terminal_adapters_remain():
    from demiflow.execution.executors.dataflow_api import _ACTION_KINDS
    requests = {name for name, value in vars(execution_contract).items()
                if inspect.isclass(value) and value is not execution_contract._DatasetAction
                and issubclass(value, execution_contract._DatasetAction)}
    assert requests == {'Take', 'TakeAll', 'IterRows', 'IterBatches', 'Materialize', 'Run'}
    assert _ACTION_KINDS == set(terminal_registry()) == CONSUMERS


@pytest.mark.parametrize('kind', sorted(RETIRED))
def test_hidden_legacy_action_cannot_be_constructed(kind):
    with pytest.raises(DataflowError, match='ActionRequest.kind'):
        ActionRequest(kind, None, None, {}, None, (), 'local', None)


def test_new_consumer_cannot_smuggle_a_terminal_program():
    from demiflow.data.aggregate import Count
    with pytest.raises(DataflowError, match='cannot carry'):
        ActionRequest('run', None, None, {}, None,
            (ActionProgram('old-count', 'aggregate', Count()),), 'local', None)


@pytest.mark.parametrize('name', [
    'run_stream', 'write_datasink', 'write_lance', 'write_parquet', 'write_json', 'write_csv',
    'require_columns', 'columns', 'size_bytes', 'stats', 'execution_metadata',
    'checkpoint', 'checkpoint_async', 'checkpoint_lance', 'checkpoint_lance_async',
])
def test_retired_dataset_action_methods_are_absent(name):
    assert not hasattr(data.Dataset, name)


def test_aggregate_is_a_declaration_until_one_of_the_six_consumes(tmp_path):
    calls = []
    def rows():
        calls.append('opened')
        yield {'v': 2}
        yield {'v': 3}
    with RunContext.start(tmp_path / 'run') as run:
        declared = data.from_iter(rows).sum('v')
        assert isinstance(declared, data.Dataset) and run.position == 0 and calls == []
        assert declared.take_all(max_rows=1, max_bytes=4096) == [{'sum(v)': 5}]
        assert run.position == 1


def test_map_none_is_rejected_and_filter_owns_zero_output(tmp_path):
    with pytest.raises(DataflowError, match='Mapping|mapping|map output'), RunContext.start(tmp_path / 'invalid'):
        data.range(1).map(lambda row: None).run()
    with RunContext.start(tmp_path / 'filter'):
        result = data.range(3).filter(lambda row: False).run()
        assert result.committed_output_rows == 0
