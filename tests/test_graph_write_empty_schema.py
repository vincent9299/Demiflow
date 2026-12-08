"""Known write inputs survive true EOI without sampling or target inference."""
import csv

import lance
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from demiflow import data
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.record_schema import KEY, decode
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_configuration import _SCHEMA_ONLY, configuration_findings
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS


SCHEMA = pa.schema([
    pa.field('id', pa.int32(), nullable=False, metadata={b'role': b'key'}),
    pa.field('text', pa.large_string()),
    pa.field('unused', pa.int16()),
], metadata={b'origin': b'write-input'})
PROJECTED = pa.schema([SCHEMA.field('text').with_name('body'), SCHEMA.field('id')],
                      metadata=SCHEMA.metadata)


def never(row):
    return False


def projected(*, empty):
    rows = [] if empty else [{'id': 3, 'text': 'value', 'unused': 9}]
    return data.from_arrow(pa.Table.from_pylist(rows, schema=SCHEMA)).drop_columns(
        ['unused']).rename_columns({'text': 'body'}).select_columns(['body', 'id'])


def static_graph(dataset):
    return lower_action(None, source=dataset._source, plan=dataset._plan,
        inputs=CompileInputs(), bounds=PREFLIGHT_BOUNDS,
        _configuration_purpose=_SCHEMA_ONLY).graph


def forbidden(*args, **kwargs):
    # Keep the worker callback independent of pytest's mutable module state.
    raise AssertionError('passive schema or confirmed recovery attempted new work')


def test_write_seals_input_before_reference_projection_without_execution(tmp_path, monkeypatch):
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.sources import snapshots
    target = LanceWriteSpec(str(tmp_path / 'not-opened.lance'), mode='create',
                            schema=pa.schema([SCHEMA.field('id')]))
    selected = projected(empty=True).write(target, mode='create', when=forbidden, output_ref='published')
    unknown = data.range(0).map(forbidden).write(
        data.FileWriteTarget('parquet', str(tmp_path / 'not-opened.parquet')), mode='create')
    unknown_file = data.read_json(str(tmp_path / 'absent.jsonl')).write(
        data.FileWriteTarget('csv', str(tmp_path / 'not-opened.csv')), mode='create')
    monkeypatch.setattr(snapshots, 'snapshot_source', forbidden)
    monkeypatch.setattr(FileSink, '__init__', forbidden)
    monkeypatch.setattr(lance, 'dataset', forbidden)
    graph = static_graph(selected)
    assert configuration_findings(graph) == ()
    decoded = decode_wire(encode_wire(graph, type_name='DataflowGraph', bounds=PREFLIGHT_BOUNDS),
                          type_name='DataflowGraph', bounds=PREFLIGHT_BOUNDS)
    node, = [node for node in decoded.nodes if node.kernel.kind == 'WriteOp']
    assert decode(node.kernel.configuration[KEY], bounds=PREFLIGHT_BOUNDS).equals(
        PROJECTED, check_metadata=True)
    assert selected.schema().names == ['body', 'id', 'published']
    for dataset in (unknown, unknown_file):
        node, = [node for node in static_graph(dataset).nodes if node.kernel.kind == 'WriteOp']
        assert KEY not in node.kernel.configuration
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('format', ['csv', 'parquet'])
@pytest.mark.parametrize('zero', ['source', 'filter', 'selection'])
def test_public_zero_row_file_write_preserves_projected_input(tmp_path, format, zero):
    target = tmp_path / ('empty.' + format)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        source = projected(empty=zero == 'source')
        if zero == 'filter':
            source = source.filter(never)
        written = source.write(data.FileWriteTarget(format, str(target)), mode='create',
                               when=never if zero == 'selection' else None)
        rows = written.take_all(max_rows=2, max_bytes=65536)
    assert rows == ([{'body': 'value', 'id': 3}] if zero == 'selection' else [])
    if format == 'parquet':
        result = pq.read_table(target)
        assert result.num_rows == 0
        assert result.schema.equals(PROJECTED, check_metadata=True)
    else:
        with target.open(newline='') as stream:
            assert list(csv.reader(stream)) == [['body', 'id']]


@pytest.mark.parametrize('format', ['csv', 'parquet'])
def test_unknown_empty_write_does_not_invent_a_schema(tmp_path, format):
    target = tmp_path / ('unknown.' + format)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        written = data.range(0).map(forbidden).write(data.FileWriteTarget(format, str(target)), mode='create')
        assert written.schema() is None
        written.run()
    if format == 'parquet':
        assert pq.read_table(target).schema == pa.schema([])
    else:
        assert target.read_bytes() == b'\r\n'


@pytest.mark.parametrize('format', ['csv', 'parquet'])
def test_known_empty_overwrite_checks_and_extends_the_original_structure(tmp_path, format):
    target = tmp_path / ('existing.' + format)
    original = pa.schema([pa.field('id', pa.int32(), metadata={b'old': b'field'}),
                          pa.field('old', pa.string())], metadata={b'old': b'table'})
    incoming = pa.schema([pa.field('id', pa.int32()), pa.field('new', pa.int16())])
    if format == 'parquet':
        pq.write_table(pa.Table.from_pylist([{'id': 1, 'old': 'old'}], schema=original), target)
    else:
        target.write_bytes(b'id,old\r\n1,old\r\n')
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        data.from_arrow(incoming.empty_table()).write(
            data.FileWriteTarget(format, str(target)), mode='overwrite').run()
    if format == 'parquet':
        expected = original.append(incoming.field('new'))
        result = pq.read_table(target)
        assert result.num_rows == 0 and result.schema.equals(expected, check_metadata=True)
    else:
        assert target.read_bytes() == b'id,old,new\r\n'


@pytest.mark.parametrize('empty', [True, False])
def test_original_source_snapshot_schema_survives_zero_rows_without_passive_io(tmp_path, empty):
    source, target = tmp_path / 'source.lance', tmp_path / 'snapshot.parquet'
    rows = [] if empty else [{'id': 3, 'text': 'value', 'unused': 9}]
    lance.write_dataset(pa.Table.from_pylist(rows, schema=SCHEMA), str(source))
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        dataset = data.read_lance(str(source), version=1).select_columns(['text', 'id'])
        assert dataset.schema() is None
        dataset.filter(never).write(data.FileWriteTarget('parquet', str(target)), mode='create').run()
    expected = pa.schema([SCHEMA.field('text'), SCHEMA.field('id')], metadata=SCHEMA.metadata)
    result = pq.read_table(target)
    assert result.num_rows == 0 and result.schema.equals(expected, check_metadata=True)


def test_conflicting_sealed_write_input_is_rejected_before_publication(tmp_path, monkeypatch):
    from dataclasses import replace
    from demiflow.execution.compiler_support import dataflow_native
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_schema import encode
    bind = dataflow_native.bind_graph_write_schemas
    def conflicting(graph, *, bounds):
        graph = bind(graph, bounds=bounds)
        nodes = []
        for node in graph.nodes:
            if node.kernel.kind == 'WriteOp':
                config = thaw_json(node.kernel.configuration)
                config[KEY] = encode(pa.schema([('unrelated', pa.string())]), bounds=bounds)
                node = replace(node, kernel=replace(node.kernel, configuration=config))
            nodes.append(node)
        return replace(graph, nodes=tuple(nodes))
    monkeypatch.setattr(dataflow_native, 'bind_graph_write_schemas', conflicting)
    target = tmp_path / 'not-published.parquet'
    with pytest.raises(DataflowError, match='Write input schema differs'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
            projected(empty=True).write(data.FileWriteTarget('parquet', str(target)), mode='create').run()
    assert not target.exists()


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_empty_selected_target_uses_its_column_projection_not_output_reference(tmp_path, monkeypatch, scope):
    from demiflow.execution.outputs.lance_sink import LanceSink
    prepare = LanceSink.prepare
    schemas = []
    def observe(sink, blocks, context):
        window = blocks.publication_window
        result = prepare(sink, blocks, context)
        schemas.append(window.schema)
        return result
    monkeypatch.setattr(LanceSink, 'prepare', observe)
    target = LanceWriteSpec(str(tmp_path / 'selected.lance'), mode='create',
                            schema=pa.schema([SCHEMA.field('id')], metadata=PROJECTED.metadata), commit_scope=scope)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread', batch_rows=1)):
        result = projected(empty=False).write(target, mode='create',
            when=never, output_ref='published').take_all(max_rows=2, max_bytes=65536)
    assert result == [{'body': 'value', 'id': 3}]
    assert lance.dataset(target.uri).count_rows() == 0
    assert schemas and all(schema.equals(target.schema, check_metadata=True) for schema in schemas)


def test_confirmed_empty_file_resume_keeps_original_seal_and_never_republishes(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.seal import plan
    prepare = DataflowExecution.prepare
    seen = []
    def prepared(execution):
        result = prepare(execution)
        seen.append(execution._sealed)
        return result
    monkeypatch.setattr(DataflowExecution, 'prepare', prepared)
    target = tmp_path / 'restored.parquet'
    def execute():
        return projected(empty=True).write(data.FileWriteTarget('parquet', str(target)), mode='create').run()
    with pytest.raises(RuntimeError, match='later interruption'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')) as run:
            reference = run.ref
            execute()
            original_bytes = target.read_bytes()
            raise RuntimeError('later interruption')
    facts = run.journal.execution_commits('action-1')
    monkeypatch.setattr(FileSink, 'prepare', forbidden)
    monkeypatch.setattr(FileSink, 'commit', forbidden)
    monkeypatch.setattr(plan, 'seal_dataflow', forbidden)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=2, worker_mode='thread')) as resumed:
        execute()
        assert resumed.journal.execution_commits('action-1') == facts
    assert len(seen) == 2 and seen[0] == seen[1]
    assert target.read_bytes() == original_bytes
    assert pq.read_schema(target).equals(PROJECTED, check_metadata=True)
