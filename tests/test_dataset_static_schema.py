"""Static schema has no run, source read, callback, target or worker authority."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from pathlib import Path

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import MaterializedSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.executors.ray import RayDatasetExecutor
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.sources.materialized_input import InputMaterializedHandle
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS


def forbidden(*args, **kwargs):
    raise AssertionError('static schema attempted execution or source I/O')


def known(executor):
    table = pa.table({'id': [1, 2], 'name': ['a', 'b']})
    handle = InputMaterializedHandle(table, format='arrow', max_bytes=65536)
    return Dataset(MaterializedSource(handle, 2), LogicalPlan(), executor)


@pytest.mark.parametrize('provider', [LocalDatasetExecutor, RayDatasetExecutor])
def test_known_schema_uses_shared_pure_path_without_directory_or_worker(tmp_path, monkeypatch, provider):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.sources import snapshots
    from demiflow.execution.compiler_support import dataflow_compile_inputs
    executor = provider(resource_root=tmp_path/'absent')
    dataset = known(executor).select_columns(['id']).rename_columns({'id': 'key'})
    monkeypatch.setattr(dataflow, 'execute_action', forbidden)
    monkeypatch.setattr(snapshots, 'snapshot_source', forbidden)
    monkeypatch.setattr(dataflow_compile_inputs, 'compile_inputs', forbidden)
    monkeypatch.setattr(Path, 'mkdir', forbidden)
    assert dataset.schema() == pa.schema([('key', pa.int64())])
    assert not (tmp_path/'absent').exists()
    with pytest.raises(TypeError):
        dataset.schema(fetch_if_missing=True)


def test_unknown_file_and_callable_do_not_open_source_or_construct_business(tmp_path, monkeypatch):
    from demiflow.execution.sources import snapshots
    class Business:
        def __init__(self):
            forbidden()
        def __call__(self, row):
            forbidden()
    file = data.read_json(str(tmp_path/'never-opened.jsonl'))
    opaque = data.range(2).map(Business)
    monkeypatch.setattr(snapshots, 'file_source_contents', forbidden)
    monkeypatch.setattr(snapshots, 'snapshot_source', forbidden)
    monkeypatch.setattr(Path, 'mkdir', forbidden)
    assert file.schema() is None
    assert opaque.schema() is None


def test_schema_does_not_bind_or_read_active_run(tmp_path, monkeypatch):
    from demiflow.execution.pipeline import checked
    with RunContext.start(tmp_path/'run') as run:
        dataset = known(LocalDatasetExecutor())
        monkeypatch.setattr(checked, 'current', forbidden)
        assert dataset.schema().names == ['id', 'name']
        assert run.position == 0
        assert run.journal.execution_action('action-1') is None


def test_schema_graph_has_explicit_query_node_and_cannot_be_placed():
    from demiflow.execution.compiler_support.dataflow_schema import node_schemas
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    dataset = known(LocalDatasetExecutor())
    compiled = lower_action(None, source=dataset._source, plan=dataset._plan,
        inputs=CompileInputs(), bounds=PREFLIGHT_BOUNDS, _configuration_purpose=_SCHEMA_ONLY)
    assert compiled.graph.terminals == ()
    assert node_schemas(compiled.graph, None, bounds=PREFLIGHT_BOUNDS)[compiled.schema_result_occurrence].names == ['id', 'name']
    with pytest.raises(DataflowError, match='no executable terminal'):
        compile_physical_dataflow(compiled.graph, (), (), policy=None, hosts=(),
                                  bounds=PREFLIGHT_BOUNDS, constants_ref=None)
    with pytest.raises(DataflowError, match='Static capture'):
        lower_action(None, source=dataset._source, plan=dataset._plan,
                     inputs=CompileInputs(), bounds=PREFLIGHT_BOUNDS)


def test_invalid_projection_is_not_hidden_as_unknown():
    dataset = known(LocalDatasetExecutor()).select_columns(['absent'])
    with pytest.raises(KeyError):
        dataset.schema()


def test_file_declaration_identity_is_pure_but_real_resume_still_checks_bytes(tmp_path, monkeypatch):
    from demiflow.execution.seal.program_identity import source_identity
    from demiflow.execution.sources import snapshots
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    class Interrupted(Exception):
        pass
    original = DataflowCheckpointCoordinator.commit
    def interrupt(coordinator, *args, **kwargs):
        image = original(coordinator, *args, **kwargs)
        if not image.cut.final:
            raise Interrupted()
        return image
    path = tmp_path/'rows.jsonl'
    path.write_text(''.join('{"id":%d}\n' % i for i in range(8)))
    declaration = data.read_json(str(path))
    with monkeypatch.context() as patch:
        patch.setattr(snapshots, 'file_source_contents', forbidden)
        before = source_identity(declaration._source)
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits={'checkpoint_rows': 2}) as run, _local_execution(worker_mode='thread'):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'commit', interrupt)
                data.read_json(str(path)).take_all(max_rows=8, max_bytes=65536)
    path.write_text('{"id":8}\n{"id":9}\n')
    assert source_identity(declaration._source) == before
    with pytest.raises(DataflowError) as failure:
        with RunContext.resume(ref), _local_execution(worker_mode='thread'):
            data.read_json(str(path)).take_all(max_rows=8, max_bytes=65536)
    assert failure.value.code == 'SOURCE_CHANGED'
