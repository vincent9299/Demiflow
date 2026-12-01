"""Professional row/batch declarations use the same ordinary callback shape."""
import importlib.util
import sys
from dataclasses import replace

from demiflow import data
from demiflow.data.plan import MapBatchesOp, EmbeddingMapOp
from demiflow.embeddings import EmbeddingModel
from demiflow.execution.pipeline.checked import CheckedExecution
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.program_identity import operation_identity
from test_embeddings import server


def test_embedding_uses_original_common_batch_controls_and_identity(server):
    dataset = data.from_items([{'text': 'one'}]).map_embeddings(
        model=server['model'], inputs={'text': 'text'}, batch_size=2,
        concurrency=2, prefetch_batches=1, node_concurrency=3, flush_interval=.1)
    operation = dataset._plan.operations[-1]
    assert type(operation) is EmbeddingMapOp and isinstance(operation, MapBatchesOp)
    assert operation.batch_size == 2 and operation.batch_format == 'rows'
    assert operation.batch_semantics == 'batch_dependent' and operation.flush_interval == .1
    assert operation.concurrency == operation.node_concurrency == 3
    assert dataset._stages[-1].concurrency == 2  # Actual HTTP gate retains its own limit.
    assert operation_identity(operation) != operation_identity(replace(operation, batch_size=3))
    assert not server['bodies']


def test_checked_embedding_keeps_batch_members_and_validates_real_results(server, tmp_path, monkeypatch):
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    path = tmp_path / 'embedding_program.py'
    path.write_text('from demiflow import data\nfrom demiflow.embeddings import EmbeddingModel\n'
        'def run():\n'
        f"    model = EmbeddingModel('fixture','fixed-revision',3,{server['model'].base_url!r})\n"
        "    return data.from_items([{'text':'a'},{'text':'b'},{'text':'c'}]).map_embeddings("
        "model=model,inputs={'text':'text'},batch_size=2,max_requests=2,"
        "options={'max_request_bytes':65536,'max_response_bytes':65536,'timeout_s':5,'trust_env':False})"
        ".take_all(max_rows=3,max_bytes=65536)\n")
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data', 'demiflow.embeddings']), {}, []).inspect(
        path.name + ':run', {})
    assert report['status'] == 'checked', report['diagnostics']
    node = next(item for item in report['nodes'] if item['kind'] == 'embeddings')
    assert node['capability_fact']['kind'] == 'map_batches'
    spec = importlib.util.spec_from_file_location('embedding_program', path)
    program = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, program)
    spec.loader.exec_module(program)
    checked = CheckedExecution(**{key: report[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    with RunContext.start(tmp_path / 'run', limits={'max_row_bytes': 8192, 'max_batch_bytes': 65536},
            execution=ExecutionConfig(worker_mode='thread', resource_root=tmp_path)), checked.bind_context():
        rows = program.run()
    assert [row['text'] for row in rows] == ['a', 'b', 'c']
    assert all(len(row['embedding']) == 3 for row in rows)
    assert [body['input'] for body in server['bodies']] == [['a', 'b'], ['c']]


def test_domain_rows_share_mapping_contract_without_starting_resources(tmp_path):
    from demiflow.data.plan import MapOp, SearchWebOp, DeduplicateOp
    from demiflow.execution.seal.plan_facts import operation_facts
    from test_raw_fetch import policy
    from test_search_ordinary_kernel import session
    engines = [{'name': 'alpha', 'module': 'tests.native_search_fixtures.adapter',
                'revision': 'fixture-v1', 'base_url': 'http://unused.invalid', 'enable_http': True}]
    source = data.from_items([{'id': 'a', 'request': {'uri': 'http://unused.invalid/a'}, 'queries': []}])
    plans = [source.map_fetch(policy=policy(), concurrency=1),
             source.map_search_web(requests='queries', output='found', session=session(tmp_path, engines), concurrency=1),
             source.deduplicate('id', path=tmp_path / 'admission.sqlite', key='id', keep_duplicates=True)]
    assert [type(plan._plan.operations[-1]) for plan in plans] == [MapOp, SearchWebOp, DeduplicateOp]
    for plan in plans:
        operation = plan._plan.operations[-1]
        assert isinstance(operation, MapOp) and operation.stream_options.row_result == 'mapping'
        fact = operation_facts(operation)
        assert fact['kind'] == 'map' and fact['arguments']['row_result'] == 'mapping'
    assert not (tmp_path / 'admission.sqlite').exists()
    assert not (tmp_path / 'search.sqlite').exists()


def test_group_and_document_batch_use_common_format_without_opening_library(tmp_path):
    from demiflow.collect import DocumentLibraryTarget
    from demiflow.collect.document_library import DocumentLibrary
    from demiflow.data.plan import StreamGroupBatchesOp, WriteOp
    from demiflow.execution.seal.plan_facts import operation_facts
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    source = data.from_items([{'key': 'a', 'request': {'text': 'one'}}])
    library = DocumentLibrary(index_path=tmp_path / 'index.sqlite', object_directory=tmp_path / 'objects')
    group = source.group_batches('key', max_rows=3, flush_interval=.1)._plan.operations[-1]
    assert type(group) is StreamGroupBatchesOp and isinstance(group, MapBatchesOp)
    assert group.batch_size == 3 and group.batch_format == 'rows' and group.batch_semantics == 'batch_dependent'
    assert operation_facts(group)['kind'] == 'map_batches'
    written = source.write(DocumentLibraryTarget(library, 'request', batch_rows=3),
                           mode='write', commit_scope='batch')._plan.operations[-1]
    assert type(written) is WriteOp
    assert graph_write_configuration(written)['fixed_input_batch_rows'] == 3
    assert not (tmp_path / 'index.sqlite').exists() and not (tmp_path / 'objects').exists()


def test_checked_grouping_preserves_original_shape_and_common_batch_contract(tmp_path, monkeypatch):
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    path = tmp_path / 'grouping_program.py'
    path.write_text('from demiflow import data\ndef run():\n'
        "    return data.from_items([{'key':'a','id':1},{'key':'a','id':2}]).group_batches("
        "'key',max_rows=2,flush_interval=.1,chunk_bytes=4096,buffer_bytes=8192)"
        ".take_all(max_rows=2,max_bytes=65536)\n")
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data']), {}, []).inspect(path.name + ':run', {})
    assert report['status'] == 'checked', report['diagnostics']
    node = next(item for item in report['nodes'] if item['kind'] == 'group_batches')
    assert node['capability_fact']['kind'] == 'map_batches'
    spec = importlib.util.spec_from_file_location('grouping_program', path)
    program = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, program)
    spec.loader.exec_module(program)
    checked = CheckedExecution(**{key: report[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    with RunContext.start(tmp_path / 'run', limits={'max_row_bytes': 8192, 'max_batch_bytes': 65536},
            execution=ExecutionConfig(worker_mode='thread', resource_root=tmp_path)), checked.bind_context():
        groups = program.run()
    assert groups == [{'key': 'a', 'items': [{'key': 'a', 'id': 1}, {'key': 'a', 'id': 2}]}]
