"""Lane U unit gate (G-U): Dataset public entry migration to the unified v3 facade.

Each test calls the real production symbol in this worktree. The cross-lane E
facade (dataflow_api) and C action DTO (contracts.dataflow) are spec-bound
recording doubles injected in-process by ``_runtime_v3_u_fakes``; every other
module (checked.action, the local executor, local_kernel, model/document/Lance
actors) is the real baseline implementation. In-process tree binding is asserted
in every test. The recording facade enforces the frozen provider/action-kind/Json
admission contract, so a wiring regression fails the test rather than silently
falling back to an old executor path.
"""
from __future__ import annotations
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.collect.documents import DecodeDocument
from demiflow.collect.image_resize import EncodeImage
from demiflow.collect.wiki_syntax import ParseWikitext

import sys
from pathlib import Path

import pytest

_TREE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_TREE / "tests"))
from _runtime_v3_u_fakes import (  # noqa: E402
    RECORD,
    ActionProgram,
    assert_tree_binding,
    install_fakes,
)

install_fakes()

import pyarrow as pa  # noqa: E402
import lance  # noqa: E402

from demiflow import data  # noqa: E402
from demiflow.data.dataset import Dataset, MaterializedDataset  # noqa: E402
from demiflow.data.plan import LogicalPlan  # noqa: E402
from demiflow.data.sources import MaterializedSource, LanceSource  # noqa: E402
from demiflow.data.sources import KeyedSource, UnionSource  # noqa: E402
from demiflow.execution.contracts.recovery_contract import RecoveryContractError  # noqa: E402
from demiflow.errors import LanceWriteError  # noqa: E402
from demiflow.lance.model import LanceWriteReceipt  # noqa: E402
from demiflow._compat.error_transport import make_error  # noqa: E402
from demiflow.operator_llm.parser import parse_prompt_pack  # noqa: E402
from demiflow.operator_llm.tokens import CharacterBudget  # noqa: E402
from demiflow.embeddings import EmbeddingModel  # noqa: E402
from demiflow.agent import AgentConfig  # noqa: E402
from demiflow.environment import OperatorEnvironment  # noqa: E402
from demiflow.objects import LocalObjectStore  # noqa: E402
from demiflow.collect.document_library import DocumentLibrary  # noqa: E402
from demiflow.collect.reading import PromptContext, ReadDocuments  # noqa: E402

PACK = '''
schema_version: demiflow_prompt_pack_v2
prompts:
  enrich:
    version: v1
    model:
      name: mock-model
      transport: openai_compatible
      base_url_env: TEST_PROMPT_URL
      api_key_env: TEST_PROMPT_KEY
    schema_retries: 0
    response_schema:
      type: object
      additionalProperties: false
      required: [result]
      properties:
        result: {type: string}
    template: |
      {{ payload | json }}
'''


def _bind():
    return assert_tree_binding()


@pytest.fixture(autouse=True)
def _reset_record(monkeypatch):
    # This gate proves public delegation only. Scope recording call boundaries
    # to each test, keeping real DTOs and modules installed for other gates.
    import _runtime_v3_u_fakes as recording
    from demiflow.execution.executors import dataflow_api
    real_make = dataflow_api.make_action_request
    def request(*args, **kwargs):
        recorded = recording.make_action_request(*args, **kwargs)
        return real_make(*args, **kwargs) if kwargs.get("kind") == "run" else recorded
    monkeypatch.setattr(dataflow_api, "make_action_request", request)
    for name in ("make_native_operation", "run_dataset_action"):
        monkeypatch.setattr(dataflow_api, name, getattr(recording, name))
    # An SDK entry now preflights its declaration through the pure validator and
    # discards the result; record the declaration at that boundary as well.
    from demiflow.planning import dataflow_declaration
    def preflight(kind, configuration, *, bindings):
        recording.make_native_operation(kind, configuration, bindings=bindings)
    monkeypatch.setattr(dataflow_declaration, "validate_native_operation", preflight)
    RECORD.reset()
    yield
    RECORD.reset()


@pytest.fixture(scope="module")
def pack():
    return parse_prompt_pack(PACK)


@pytest.fixture(scope="module")
def model():
    # Config-only fixture model: construction performs no network I/O.
    return EmbeddingModel("fixture", "fixed-revision", 3, "http://127.0.0.1:1/v1")


@pytest.fixture(scope="module")
def lance_uri(tmp_path_factory):
    uri = str(tmp_path_factory.mktemp("lance") / "t.lance")
    lance.write_dataset(pa.table({"k": ["a", "b"], "vec": [[1.0, 2.0], [3.0, 4.0]], "x": [1, 2]}), uri)
    return uri


def _ds(rows=None):
    return data.from_items(rows if rows is not None else [{"x": 1, "k": "a", "item": {"x": 1}, "text": "hi"}])


def _op_names(ds):
    return [type(op).__name__ for op in ds._plan.operations]


class _RayExecutor:
    """Test-domain non-local executor: proves removed public-entry backend guards.

    It carries no live kernel, client or model; only the attributes the migrated
    public entries read while constructing a pure declaration.
    """
    NAME = "ray_core"
    _local_kernel = None
    resource_root = Path.cwd()


def _ray_ds(rows=None):
    ex = _RayExecutor()
    handle = ex_handle(rows if rows is not None else [{"x": 1, "k": "a"}])
    return MaterializedDataset(MaterializedSource(handle, 1), LogicalPlan(), ex)


class _Handle:
    def __init__(self, rows):
        self._rows = list(rows)
        self.row_count = len(self._rows)
        self.blocks = ()
        self.released = False

    def num_blocks(self):
        return 7

    def rows(self):
        return list(self._rows)

    def release(self):
        self.released = True


def ex_handle(rows):
    return _Handle(rows)


# ---------------------------------------------------------------------------
# U001 join
# ---------------------------------------------------------------------------
def test_u001():
    _bind()
    left = _ds([{"k": "a", "x": 1}])
    right = _ds([{"k": "a", "y": 2}])
    result = left.join(right, on="k")
    assert isinstance(result, Dataset)
    assert isinstance(result._source, KeyedSource)
    assert result._source.kind == "join"
    assert RECORD.native == []  # relational source compiled by G, no driver I/O


# ---------------------------------------------------------------------------
# U002 union
# ---------------------------------------------------------------------------
def test_u002(monkeypatch, tmp_path):
    _bind()
    with RunContext.start(tmp_path / "scope", execution=ExecutionConfig(worker_mode="thread")):
        a = data.from_items([{"x": 1}])
        b = data.from_items([{"x": 2}])
        result = a.union(b)
        assert isinstance(result._source, UnionSource)
        assert len(result._source.inputs) == 2
        # Provider selection does not erase an explicitly bound execution scope.
        ra = _ray_ds([{"x": 1}])
        rb = Dataset(ra._source, ra._plan, ra._executor)
        assert isinstance(ra.union(rb)._source, UnionSource)
        other = _ray_ds([{"x": 3}])
        with pytest.raises(ValueError, match='same execution scope'):
            a.union(other)
        # Two port objects may prove the same original scope; not Python identity.
        other._executor.declaration_scope = a._executor.declaration_scope
        mixed = a.union(other)
        assert mixed._source.inputs[1].source is other._source
        assert mixed._source.inputs[1].executor is other._executor
        assert mixed._executor is a._executor
        monkeypatch.undo()
        assert sorted(result.take_all(max_rows=2, max_bytes=65536), key=lambda row: row["x"]) == [{"x": 1}, {"x": 2}]
        with pytest.raises(TypeError):
            a.union(object())



# ---------------------------------------------------------------------------
# U003 reduce_by_key
# ---------------------------------------------------------------------------
def test_u003():
    _bind()
    result = _ds([{"k": "a", "x": 1}]).reduce_by_key("k", lambda acc, row: acc)
    assert isinstance(result._source, KeyedSource)
    assert result._source.kind == "reduce"
    with pytest.raises(TypeError, match="reducer must be callable"):
        _ds().reduce_by_key("k", None)


# ---------------------------------------------------------------------------
# U004 group_batches
# ---------------------------------------------------------------------------
def test_u004():
    _bind()
    result = _ds([{"k": "a", "x": 1}]).group_batches("k", max_rows=2)
    assert isinstance(result._source, KeyedSource)
    assert result._source.kind == "groups"
    with pytest.raises(ValueError, match="invalid grouping"):
        _ds().group_batches("k", max_rows=0)


# ---------------------------------------------------------------------------
# U005 exclude_keys
# ---------------------------------------------------------------------------
def test_u005(lance_uri):
    _bind()
    scan = data.read_lance(lance_uri)
    result = scan.exclude_keys(data.read_lance(lance_uri), on="k")
    isinstance(result, Dataset)
    # Kept business guard: a transformed scan is rejected (not a backend guard).
    with pytest.raises(ValueError, match="untransformed read_lance scan"):
        scan.map(lambda r: r).exclude_keys(data.read_lance(lance_uri), on="k")


# ---------------------------------------------------------------------------
# U006 sort
# ---------------------------------------------------------------------------
def test_u006():
    _bind()
    result = _ds().sort("x")
    assert _op_names(result) == ["SortOp"]
    assert "either host" in Dataset.sort.__doc__


# ---------------------------------------------------------------------------
# U007 repartition
# ---------------------------------------------------------------------------
def test_u007():
    _bind()
    result = _ds().repartition(num_blocks=2)
    assert _op_names(result) == ["RepartitionOp"]
    with pytest.raises(ValueError, match="exactly one"):
        _ds().repartition()
    with pytest.raises(ValueError, match="exactly one"):
        _ds().repartition(num_blocks=2, target_num_rows_per_block=10)


# ---------------------------------------------------------------------------
# U008 random_shuffle
# ---------------------------------------------------------------------------
def test_u008():
    _bind()
    result = _ds().random_shuffle(seed=1)
    assert _op_names(result) == ["RandomShuffleOp"]
    with pytest.raises(ValueError, match="num_blocks must be positive"):
        _ds().random_shuffle(num_blocks=0)


# ---------------------------------------------------------------------------
# U009 randomize_block_order
# ---------------------------------------------------------------------------
def test_u009():
    _bind()
    result = _ds().randomize_block_order(seed=1)
    assert _op_names(result) == ["RandomizeBlockOrderOp"]


# ---------------------------------------------------------------------------
# U010 map_prompt
# ---------------------------------------------------------------------------
def test_u010(pack):
    _bind()
    result = _ds().map_prompt("enrich", config=pack, inputs={"payload": "item"}, output="answer")
    assert _op_names(result) == ["MapOp"]
    assert RECORD.native_kinds() == ["prompt", "prompt"]
    decl = RECORD.native[0]
    assert decl.configuration["prompt_name"] == "enrich"
    assert decl.bindings == {"payload": "item"}


def test_prompt_call_spec_is_a_passive_value_not_an_alternate_logical_node(pack):
    from dataclasses import fields
    from demiflow.data import plan
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.operator_llm.declaration import PromptCallSpec
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    value = PromptCallSpec('enrich', pack, {'payload': 'item'}, output='answer')
    assert not isinstance(value, plan.LogicalOp)
    assert not hasattr(plan, 'OperatorLLMMapOp')
    assert not {'concurrency', 'node_concurrency', 'concurrency_group', '_execution_token'} & {
        field.name for field in fields(value)}
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    with pytest.raises(DataflowError, match='not registered'):
        compile_kernel_spec(value, program_ref=None, bounds=bounds)


# ---------------------------------------------------------------------------
# U011 map_prompt_async
# ---------------------------------------------------------------------------
def test_u011(pack):
    _bind()
    result = _ds().map_prompt("enrich", config=pack, inputs={"payload": "item"}, output="answer")
    assert _op_names(result)[-1] == "MapOp"
    assert "prompt" in RECORD.native_kinds()
    assert result._stages  # config-only prompt actor staged, no driver request


# ---------------------------------------------------------------------------
# U012 agentmap_async
# ---------------------------------------------------------------------------
def test_u012(pack):
    _bind()
    env = OperatorEnvironment(resources="resources")
    config = AgentConfig(pack, env, {}, 1000)
    result = _ds().map_agent("enrich", config=config, inputs={"payload": "item"}, output="answer")
    assert _op_names(result)[-1] == "AgentMapOp"
    assert RECORD.native_kinds()[-1] == "agent"
    assert RECORD.native[-1].bindings == {"prompt": "enrich"}


# ---------------------------------------------------------------------------
# U013 map_embeddings
# ---------------------------------------------------------------------------
def test_u013(model):
    _bind()
    result = _ds().map_embeddings(model=model, inputs={"text": "text"})
    assert _op_names(result) == ["EmbeddingMapOp"]
    assert RECORD.native_kinds() == ["embeddings"]
    # Removed backend guard: a non-local executor without prompt_actor constructs.
    ray = _ray_ds([{"text": "hi"}])
    ray_result = ray.map_embeddings(model=model, inputs={"text": "text"})
    assert _op_names(ray_result) == ["EmbeddingMapOp"]


# ---------------------------------------------------------------------------
# U014 document_embeddings
# ---------------------------------------------------------------------------
def test_u014(model):
    _bind()
    result = _ds([{"document_input": "hi"}]).map_embeddings(inputs={'document': 'document_input'}, model=model)
    assert _op_names(result) == ["EmbeddingMapOp"]
    assert RECORD.native_kinds() == ["embeddings"]


# ---------------------------------------------------------------------------
# U015 search_vectors
# ---------------------------------------------------------------------------
def test_u015(lance_uri):
    from demiflow.lance import LanceVectorSource
    _bind()
    result = _ds([{"vec": [1.0, 2.0]}]).map_search_vectors(
        LanceVectorSource(lance_uri, "vec", ["x"]), query="vec", output="hits")
    assert _op_names(result) == ["VectorSearchOp"]
    assert RECORD.native_kinds() == ["search_vectors"]
    # Removed backend guard: non-local executor without materialize_stream constructs.
    ray = _ray_ds([{"vec": [1.0, 2.0]}])
    ray_result = ray.map_search_vectors(LanceVectorSource(lance_uri, "vec", ["x"]),
                                        query="vec", output="hits")
    assert _op_names(ray_result) == ["VectorSearchOp"]


# ---------------------------------------------------------------------------
# U016 unified map result cache
# ---------------------------------------------------------------------------
def test_u016(tmp_path):
    _bind()
    result = _ds().map(lambda r: r, cache={'cache_dir': str(tmp_path / "cache"), 'version': "v1"})
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == []
    assert result._plan.operations[-1].cache['version'] == 'v1'
    assert not (tmp_path / 'cache').exists()


# ---------------------------------------------------------------------------
# U017 lookup
# ---------------------------------------------------------------------------
def test_u017(tmp_path):
    _bind()
    from demiflow.kv import SQLiteKV
    store = SQLiteKV(tmp_path / 'values.sqlite', 'fixture')
    result = _ds().map_lookup(store, on='k')
    assert isinstance(result, Dataset) and _op_names(result) == ['MapOp']
    assert RECORD.native_kinds() == ['lookup']
    assert RECORD.native[0].configuration['on'] == ['k']
    assert RECORD.native[0].bindings == {'output': 'matches'}
    assert not (tmp_path / 'values.sqlite').exists()
    assert not hasattr(Dataset, 'lookup')



# ---------------------------------------------------------------------------
# U018 lookup_lance
# ---------------------------------------------------------------------------
def test_u018(lance_uri):
    _bind()
    result = _ds().map_lookup({"uri": lance_uri, "version": 1}, on="k")
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == ["lookup"]
    assert RECORD.native[0].configuration["on"] == ["k"]


# ---------------------------------------------------------------------------
# U019 admit_rows
# ---------------------------------------------------------------------------
def test_u019(tmp_path):
    _bind()
    result = _ds().admit_rows(path=str(tmp_path / "admit"), key="k")
    assert isinstance(result, Dataset)
    assert "admit" in RECORD.native_kinds()
    admit = [op for op in RECORD.native if op.kind == "admit"][0]
    assert admit.bindings == {"key": "k"}


# ---------------------------------------------------------------------------
# U020 deduplicate
# ---------------------------------------------------------------------------
def test_u020(tmp_path):
    _bind()
    result = _ds().deduplicate("k", path=str(tmp_path / "dedup"), key="k")
    assert isinstance(result, Dataset)
    assert "deduplicate" in RECORD.native_kinds()
    dedup = [op for op in RECORD.native if op.kind == "deduplicate"][0]
    assert dedup.configuration["on"] == ["k"]


# ---------------------------------------------------------------------------
# U021 search_web
# ---------------------------------------------------------------------------
def test_u021(tmp_path):
    _bind()
    from demiflow.collect import SearchConfig
    from demiflow.collect.session import WebSession
    engine = {'name': 'alpha', 'module': 'tests.native_search_fixtures.adapter',
              'revision': 'fixture-v1', 'base_url': 'http://127.0.0.1:1/alpha',
              'enable_http': True, 'weight': 1}
    session = WebSession(cache_path=tmp_path / 'web-cache.sqlite',
                         object_directory=tmp_path / 'web-objects',
                         search=SearchConfig(engines=(engine,), language='en',
                             host_interval_s=0, workers=1, max_bytes=65536, max_results=8))
    result=_ds().map_search_web(requests='request',output='o',session=session)
    assert not (tmp_path / 'web-cache.sqlite').exists()
    assert isinstance(result,Dataset)
    assert RECORD.native_kinds()==['map_search_web']
    assert RECORD.native[0].bindings=={'requests':'request'}



# ---------------------------------------------------------------------------
# U022 read_object
# ---------------------------------------------------------------------------
def test_u022(tmp_path):
    _bind()
    from demiflow.collect import FetchPolicy, LocalSource
    result = _ds().map_fetch(request="ref", output="o", policy=FetchPolicy(local=LocalSource(str(tmp_path))), layout="bytes", concurrency=1)
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == []
    assert type(result._plan.operations[-1]).__name__ == "MapOp"
    assert not hasattr(Dataset, "read_object")


# ---------------------------------------------------------------------------
# U023 decode_document
# ---------------------------------------------------------------------------
def test_u023():
    _bind()
    result = _ds().map(DecodeDocument(column='x', output='o'), execution='thread')
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == []
    assert _op_names(result) == ["MapOp"]


# ---------------------------------------------------------------------------
# U024 encode_image
# ---------------------------------------------------------------------------
def test_u024():
    _bind()
    result = _ds().map(EncodeImage(column='x', output='o', profile='thumbnail_lanczos_v1'), execution='thread')
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == []
    assert _op_names(result) == ["MapOp"]
    assert result._plan.operations[-1].callable.target.arguments["max_side"] == 1536


# ---------------------------------------------------------------------------
# U025 parse_wikitext
# ---------------------------------------------------------------------------
def test_u025():
    _bind()
    result = _ds().map(ParseWikitext(column='x', output='o'), execution='thread')
    assert isinstance(result, Dataset)
    assert RECORD.native_kinds() == []
    assert _op_names(result) == ["MapOp"]


# ---------------------------------------------------------------------------
# U026 fetch
# ---------------------------------------------------------------------------
def test_u026(tmp_path):
    _bind()
    from demiflow.collect.fetch_declaration import FetchFactory
    result=_ds().map_fetch()
    operation=result._plan.operations[-1]
    assert operation.callable.target is FetchFactory
    assert operation.callable.constructor_args[0].request_field=='request'
    assert RECORD.native_kinds()==[]



# ---------------------------------------------------------------------------
# U027 register_documents
# ---------------------------------------------------------------------------
def test_u027(tmp_path):
    _bind()
    from demiflow.collect import DocumentLibraryTarget
    from demiflow.data.plan import WriteOp
    lib = DocumentLibrary(index_path=str(tmp_path / "idx"), object_directory=str(tmp_path / "objs"))
    result = _ds([{"request": "r"}]).write(DocumentLibraryTarget(lib, 'request'),
        mode='write', commit_scope='batch', output_ref='o')
    assert isinstance(result, Dataset) and type(result._plan.operations[-1]) is WriteOp
    assert RECORD.native_kinds() == []
    with pytest.raises(TypeError, match="DocumentLibrary"):
        DocumentLibraryTarget(object(), 'request')
    assert not hasattr(Dataset, 'register_documents')


# ---------------------------------------------------------------------------
# U028 read_documents
# ---------------------------------------------------------------------------
def test_u028(pack):
    _bind()
    ctx = PromptContext(prompt=pack.prompt_definitions["enrich"],
                        budget=CharacterBudget(6000), build_inputs=lambda row, reading: {})
    result = _ds([{"request": "r"}]).map(ReadDocuments(request="request", output="o", context=ctx))
    assert isinstance(result, Dataset)
    assert type(result._plan.operations[-1]).__name__ == "MapOp"
    assert RECORD.native_kinds() == []


# ---------------------------------------------------------------------------
# U029 ordered union
# ---------------------------------------------------------------------------
def test_u029():
    _bind()
    result = (_ds([{"x": 0}])).union(_ds(), ordered=True)
    assert result._source.ordered is True
    assert len(result._source.inputs) == 2
    assert _op_names(result) == [] and RECORD.native_kinds() == []


# ---------------------------------------------------------------------------
# U030 save_lance
# ---------------------------------------------------------------------------
def test_u030(lance_uri):
    _bind()
    from demiflow.lance.model import LanceWriteSpec
    schema=pa.schema([('k',pa.string()),('x',pa.int64())])
    result=_ds().write(LanceWriteSpec(lance_uri,mode='append',schema=schema,expected_version=1),
                       mode='append',commit_scope='batch')
    assert _op_names(result)[-1]=='WriteOp'
    assert RECORD.native_kinds()==[] and RECORD.request_kinds()==[]



# ---------------------------------------------------------------------------
# U031 run_stream
# ---------------------------------------------------------------------------
def test_u031(tmp_path):
    _bind()
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.dataflow import RunResult
    with pytest.raises(AttributeError):
        _ds().run_stream
    with pytest.raises(TypeError, match='checkpoint'):
        _ds().run(checkpoint='x')
    assert RECORD.native == [] and RECORD.requests == []
    with RunContext.start(tmp_path / 'run') as run:
        result = _ds([{'x': 1}, {'x': 2}]).map(lambda row: row).run()
        assert isinstance(result, RunResult) and result.run_ref == run.ref
        assert result.completion == 'source_exhausted' and result.committed_output_rows == 2
    assert RECORD.request_kinds() == ['run'] and RECORD.native_kinds() == []



# ---------------------------------------------------------------------------
# U032 enqueue
# ---------------------------------------------------------------------------
def test_u032():
    _bind()
    assert not hasattr(_ds(),'enqueue')
    assert RECORD.native_kinds()==[]



# ---------------------------------------------------------------------------
# U033 ack_queue
# ---------------------------------------------------------------------------
def test_u033():
    _bind()
    assert not hasattr(_ds(),'ack_queue')
    assert RECORD.native_kinds()==[]



# ---------------------------------------------------------------------------
# U034 materialize
# ---------------------------------------------------------------------------
def test_u034():
    _bind()
    handle = _Handle([{"x": 1}])
    RECORD.results["materialize"] = handle
    result = _ds().materialize()
    assert isinstance(result, MaterializedDataset)
    assert RECORD.request_kinds() == ["materialize"]
    assert RECORD.last_request().arguments == {}
    assert result._source.handle is handle


# ---------------------------------------------------------------------------
# U035 take
# ---------------------------------------------------------------------------
def test_u035():
    _bind()
    RECORD.results["take"] = [{"x": 1}, {"x": 2}]
    assert _ds([{"x": 1}, {"x": 2}, {"x": 3}]).take(2) == [{"x": 1}, {"x": 2}]
    assert RECORD.request_kinds() == ["take"]
    assert RECORD.last_request().arguments == {"limit": 2}
    # take(0) is a zero-read bounded collection, not a truncation of a full read.
    RECORD.reset()
    RECORD.results["take"] = []
    assert _ds([{"x": 1}]).take(0) == []
    assert RECORD.last_request().arguments == {"limit": 0}
    with pytest.raises(ValueError, match="must be a non-negative integer"):
        _ds().take(-1)


# ---------------------------------------------------------------------------
# U036 take_all
# ---------------------------------------------------------------------------
def test_u036(monkeypatch):
    _bind()
    RECORD.results["take_all"] = [{"x": 1}, {"x": 2}]
    assert _ds([{"x": 1}, {"x": 2}]).take_all(max_rows=1_000_000, max_bytes=1024**3) == [{"x": 1}, {"x": 2}]
    assert RECORD.request_kinds() == ["take_all"]
    assert RECORD.last_request().arguments == {"max_rows": 1_000_000, "max_bytes": 1024**3}
    # The unified terminal owns bounded collection and the overflow probe.
    # This gate proves forwarding; real overflow and exact-limit capacity are
    # exercised by test_runtime_v3_terminal_collection with actual workers.
    RECORD.reset()
    RECORD.results["take_all"] = [{"x": 1}, {"x": 2}]
    assert _ds([{"x": 1}, {"x": 2}]).take_all(max_rows=2, max_bytes=1024**3) == [{"x": 1}, {"x": 2}]
    assert RECORD.request_kinds() == ["take_all"]
    assert RECORD.last_request().arguments == {"max_rows": 2, "max_bytes": 1024**3}
    from demiflow.execution.executors import dataflow_api
    overflow = ValueError("Dataset contains more than the take_all limit of 2 rows")
    def reject(request):
        assert request.kind == "take_all"
        assert request.arguments == {"max_rows": 2, "max_bytes": 1024**3}
        raise overflow
    monkeypatch.setattr(dataflow_api, "run_dataset_action", reject)
    with pytest.raises(ValueError, match="more than the take_all limit"):
        _ds([{"x": 1}, {"x": 2}, {"x": 3}]).take_all(max_rows=2, max_bytes=1024**3)
    assert RECORD.last_request().arguments == {"max_rows": 2, "max_bytes": 1024**3}
    with pytest.raises(ValueError, match="take_all max_rows must be a non-negative integer"):
        _ds().take_all(max_rows=-1, max_bytes=1024**3)


# ---------------------------------------------------------------------------
# U037 formatted take
# ---------------------------------------------------------------------------
def test_u037():
    _bind()
    RECORD.results["take"] = [{"x": 1}]
    _ds().take(1, format="pandas")
    assert RECORD.request_kinds() == ["take"]
    assert RECORD.last_request().arguments["limit"] == 1
    assert RECORD.last_request().arguments["format"] == "pandas"
    with pytest.raises(ValueError):
        _ds().take(-1, format="pandas")


# ---------------------------------------------------------------------------
# U038 iter_rows
# ---------------------------------------------------------------------------
def test_u038():
    _bind()
    RECORD.results["iter_rows"] = [{"x": 1}, {"x": 2}]
    assert list(_ds().iter_rows()) == [{"x": 1}, {"x": 2}]
    assert RECORD.request_kinds() == ["iter_rows"]


# ---------------------------------------------------------------------------
# U039 iter_batches
# ---------------------------------------------------------------------------
def test_u039():
    _bind()
    RECORD.results["iter_batches"] = [[{"x": 1}]]
    assert list(_ds().iter_batches(batch_size=1)) == [[{"x": 1}]]
    assert RECORD.request_kinds() == ["iter_batches"]
    assert RECORD.last_request().arguments["batch_size"] == 1
    with pytest.raises(ValueError):
        _ds().iter_batches(batch_size=0)


# ---------------------------------------------------------------------------
# U040 count
# ---------------------------------------------------------------------------
def test_u040():
    _bind()
    result=_ds().count()
    assert isinstance(result,Dataset) and _op_names(result)[-1]=='AggregateOp'
    assert RECORD.request_kinds()==[]



# ---------------------------------------------------------------------------
# U041 aggregate
# ---------------------------------------------------------------------------
def test_u041():
    _bind()
    from demiflow.data import Count
    agg=Count('x')
    result=_ds().aggregate(agg)
    assert isinstance(result,Dataset) and _op_names(result)[-1]=='AggregateOp'
    assert RECORD.request_kinds()==[]
    with pytest.raises(ValueError,match='at least one aggregation'):
        _ds().aggregate()



# ---------------------------------------------------------------------------
# U042 schema
# ---------------------------------------------------------------------------
def test_u042():
    _bind()
    schema = data.from_arrow(pa.table({'x': [1]})).schema()
    assert schema.equals(pa.schema([('x', pa.int64())]))
    assert RECORD.request_kinds() == []
    with pytest.raises(TypeError):
        _ds().schema(fetch_if_missing=True)



# ---------------------------------------------------------------------------
# U043 columns
# ---------------------------------------------------------------------------
def test_u043():
    _bind()
    dataset = data.from_arrow(pa.table({'x': [1]}))
    assert dataset.schema().names == ['x']
    assert not hasattr(dataset, 'columns') and RECORD.requests == []



# ---------------------------------------------------------------------------
# U044 require_columns
# ---------------------------------------------------------------------------
def test_u044():
    _bind()
    dataset = data.from_arrow(pa.table({'x': [1]}))
    if not ('x' in dataset.schema().names):
        raise ValueError('Missing x')
    with pytest.raises(ValueError, match='Missing field'):
        if not ('missing' in dataset.schema().names):
            raise ValueError('Missing field')
    assert not hasattr(dataset, 'require_columns') and RECORD.requests == []



# ---------------------------------------------------------------------------
# U045 size_bytes
# ---------------------------------------------------------------------------
def test_u045():
    _bind()
    assert not hasattr(_ds(), 'size_bytes')
    assert RECORD.requests == []  # No implicit scan/count hidden in metadata lookup.



# ---------------------------------------------------------------------------
# U046 stats (executor diagnostic, not a registered terminal)
# ---------------------------------------------------------------------------
def test_u046(tmp_path):
    _bind()
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / 'run') as run:
        pass
    value = run.report(detail='summary')
    assert value['native_facts']['actions'] == {}
    assert not hasattr(_ds(), 'stats') and RECORD.requests == []



# ---------------------------------------------------------------------------
# U047 execution_metadata (executor diagnostic, not a registered terminal)
# ---------------------------------------------------------------------------
def test_u047(tmp_path, monkeypatch):
    _bind()
    from demiflow.execution.pipeline.run_context import RunContext
    with RunContext.start(tmp_path / 'run') as run:
        pass
    before = (run.directory / 'run.sqlite').read_bytes()
    monkeypatch.setattr(run.journal, '_connection', lambda *a, **kw: pytest.fail('Report opened writer'))
    value = run.report(detail='full')
    assert value['observations'] == []
    assert (run.directory / 'run.sqlite').read_bytes() == before
    assert not hasattr(_ds(), 'execution_metadata') and RECORD.requests == []



# ---------------------------------------------------------------------------
# U048 bounded result forwarding
# ---------------------------------------------------------------------------
def test_u048():
    _bind()
    RECORD.results["take_all"] = [{"x": 1}]
    assert _ds().take_all(max_rows=10, max_bytes=65536) == [{"x": 1}]
    assert RECORD.request_kinds() == ["take_all"]
    assert RECORD.last_request().arguments == {"max_rows": 10, "max_bytes": 65536}


# ---------------------------------------------------------------------------
# U049 write_datasink
# ---------------------------------------------------------------------------
def test_u049():
    _bind()
    from demiflow.data.datasink import Datasink
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    class Sink(Datasink):
        sink_id = 'fixture'
        def recovery_identity(self):
            return {'target': 'fixture'}
        def write(self, blocks, context):
            raise AssertionError('Declaration started external write')
    target = Sink()
    declared = _ds().write(target, mode='write')
    assert _op_names(declared)[-1] == 'WriteOp'
    assert declared._plan.operations[-1].target is target
    assert RECORD.request_kinds() == [] and not hasattr(Dataset, 'write_datasink')
    with pytest.raises((DataflowError, RecoveryContractError), match='identity|Datasink|target'):
        _ds().write(object(), mode='write')



# ---------------------------------------------------------------------------
# U050 write_lance
# ---------------------------------------------------------------------------
def test_u050(tmp_path, monkeypatch):
    _bind()
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    from demiflow.execution.outputs.lance_sink import LanceSink
    # Leave the recording facade for an actual original ACK/native receipt.
    monkeypatch.undo()
    target = str(tmp_path / 'written.lance')
    with RunContext.start(tmp_path / 'confirmed') as run:
        declared = _ds([{'x': 1}]).write(LanceWriteSpec(target, mode='create'), mode='create')
        assert not Path(target).exists()
        result = declared.run()
    receipt, = result.write_receipts.values()
    from demiflow.execution.contracts.dataflow import thaw_json
    fact = run.journal.execution_commit(receipt['commit_id'])
    assert fact['status'] == 'acked'
    assert thaw_json(receipt) == fact['receipts'][receipt['sink_id']]
    assert receipt['data']['status'] == 'committed'
    assert receipt['data']['committed_version'] == 1
    assert lance.dataset(target, version=1).to_table().to_pylist() == [{'x': 1}]
    calls = []
    def unknown(self, prepared, context, **kwargs):
        calls.append(context.commit_id)
        raise UnresolvedCommit('publication outcome unknown')
    monkeypatch.setattr(LanceSink, 'commit', unknown)
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='UNKNOWN_EFFECT') as failed:
        with RunContext.start(tmp_path / 'unknown') as unresolved:
            _ds([{'x': 1}]).write(LanceWriteSpec(str(tmp_path / 'unknown.lance'), mode='create'),
                                  mode='create').run()
    assert failed.value.code == 'UNKNOWN_EFFECT' and not failed.value.retryable
    assert len(calls) == 1 and not Path(tmp_path / 'unknown.lance').exists()
    # Other earlier source/cut ACKs are legal; only this write scope is unknown.
    assert unresolved.journal.execution_commit(calls[0])['status'] != 'acked'
    assert Dataset.write_lance.__demiflow_flow__['execution'] == 'lazy'



# ---------------------------------------------------------------------------
# U051 write_parquet
# ---------------------------------------------------------------------------
def test_u051(tmp_path):
    _assert_file_write_declaration(tmp_path, 'parquet')



# ---------------------------------------------------------------------------
# U052 write_json
# ---------------------------------------------------------------------------
def test_u052(tmp_path):
    _assert_file_write_declaration(tmp_path, 'json')



# ---------------------------------------------------------------------------
# U053 write_csv
# ---------------------------------------------------------------------------
def test_u053(tmp_path):
    _assert_file_write_declaration(tmp_path, 'csv')



# ---------------------------------------------------------------------------
# U054 MaterializedDataset.release
# ---------------------------------------------------------------------------
def test_u054():
    _bind()
    handle = _Handle([{"x": 1}])
    md = MaterializedDataset(MaterializedSource(handle, 1), LogicalPlan(), _ds()._executor)
    md.release()
    assert handle.released is True
    # A handle without release fails closed (kept guard).
    md2 = MaterializedDataset(MaterializedSource(object(), 1), LogicalPlan(), _ds()._executor)
    with pytest.raises(NotImplementedError, match="explicit release"):
        md2.release()


# ---------------------------------------------------------------------------
# U055 MaterializedDataset.num_blocks
# ---------------------------------------------------------------------------
def test_u055():
    _bind()
    handle = _Handle([{'x': 1}])
    md = MaterializedDataset(MaterializedSource(handle, 1), LogicalPlan(), _ds()._executor)
    assert not hasattr(md, 'num_blocks')
    assert not handle.released and RECORD.requests == []



def _assert_file_write_declaration(tmp_path, kind):
    _bind()
    from demiflow.data import FileWriteTarget
    target = FileWriteTarget(kind, str(tmp_path / ('output.' + kind)))
    declared = _ds().write(target, mode='create')
    assert _op_names(declared)[-1] == 'WriteOp'
    assert declared._plan.operations[-1].target is target
    assert RECORD.request_kinds() == [] and not Path(target.path).exists()
    professional = getattr(_ds(), 'write_' + kind)(target.path, mode='create')
    assert professional._plan.operations[-1].target == target
    assert RECORD.request_kinds() == []
