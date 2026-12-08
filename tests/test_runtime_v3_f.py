"""Lane F regression gate against the integrated v3 contracts.

DTO construction uses the delivered closed contracts. Adapter tests patch only
explicit cross-module call boundaries for their unit assertions. Source and
native queue tests retain their real readers, journal/HTTP/SQLite paths where
originally exercised. Carrier doubles are unit evidence, not Local/Ray or
end-to-end acceptance evidence.
"""
from __future__ import annotations

import importlib
import sys
import types
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

TREE = Path(__file__).resolve().parents[1]
TEST_DOUBLES: list[str] = []


# ---------------------------------------------------------------------------
# Spec-bound fakes (test domain only)
# ---------------------------------------------------------------------------
_ERROR_CODES = frozenset({
    "INVALID_CONTRACT", "BUDGET_EXCEEDED", "FENCED", "CANCELLED",
    "UNKNOWN_EFFECT", "INCOMPATIBLE_HISTORY",
})


class _FakeDataflowError(Exception):
    def __init__(self, code, message, *, retryable=False, context=None):
        if code not in _ERROR_CODES:
            raise ValueError("unknown dataflow error code: " + repr(code))
        if code == "UNKNOWN_EFFECT" and retryable:
            raise ValueError("UNKNOWN_EFFECT must not be retryable")
        self.code = code
        self.retryable = retryable
        self.context = dict(context or {})
        super().__init__(code + ": " + message)


@dataclass(frozen=True)
class _FakeBounds:
    max_nodes: int = 4096
    max_edges: int = 8192
    max_partitions: int = 256
    max_depth: int = 64
    max_control_bytes: int = 1 << 20
    max_row_bytes: int = 1 << 20
    max_batch_bytes: int = 8 << 20
    max_resident_bytes: int = 256 << 20
    max_spill_bytes: int = 1 << 30
    max_state_bytes: int = 64 << 20
    max_pending_events: int = 4096
    max_open_files: int = 256
    max_output_rows: int = 1 << 20
    timeout_ms: int = 120000


@dataclass(frozen=True)
class _FakeRuntimePolicy:
    provider: str = "local"
    control_timeout_ms: int = 120000


@dataclass(frozen=True)
class _FakePlanInputBinding:
    port: str
    source: Any
    plan: Any
    path: tuple = ()


@dataclass(frozen=True)
class _FakeActionRequest:
    kind: str
    source: Any
    plan: Any
    arguments: Any
    sink: Any
    programs: tuple
    provider: str
    action: Any


@dataclass(frozen=True)
class _FakeTerminalResult:
    kind: str = "materialize"
    rows: Any = None
    scalar: Any = None
    result_ref: Any = None
    write_result: Any = None
    complete: bool = True
    completion: str = "source_exhausted"


class _FakeActionHandle:
    def __init__(self, result_value=None, rows=None):
        self._result = result_value
        self._rows = list(rows or [])
        self.closed = False

    def result(self):
        return self._result

    def rows(self):
        return iter(self._rows)

    def close(self):
        self.closed = True


class _FakeState:
    """Controllable fake behaviour shared across the wiring tests."""
    def __init__(self):
        self.execute_calls = []
        self.request_calls = []
        self.run_calls = []
        self.policy_calls = []
        self.relational_calls = []
        self.operation_calls = []
        self.handle = _FakeActionHandle(result_value={"target_rows": {}})
        self.run_result = iter([{"id": 0}])
        self.relational_bindings = None

    def reset(self):
        self.__init__()


STATE = _FakeState()


def _fake_execute_action(request, *, policy, bounds):
    STATE.execute_calls.append({"request": request, "policy": policy, "bounds": bounds})
    return STATE.handle


def _fake_make_action_request(executor, source, plan, *, kind, arguments, sink=None, programs=()):
    provider = {"local": "local", "ray": "ray_core"}.get(getattr(executor, "NAME", ""), "local")
    request = _FakeActionRequest(kind, source, plan, dict(arguments), sink, tuple(programs),
                                 provider, getattr(executor, "_fake_action", None))
    STATE.request_calls.append(request)
    return request


def _fake_run_dataset_action(request):
    STATE.run_calls.append(request)
    return STATE.run_result


def _fake_resolve_runtime_policy(options, limits, *, provider):
    STATE.policy_calls.append({"options": dict(options), "limits": dict(limits), "provider": provider})
    return _FakeRuntimePolicy(provider=provider), _FakeBounds()


def _fake_expand_relational_inputs(source, *, path, bounds):
    from demiflow.data.sources import KeyedSource, UnionSource
    STATE.relational_calls.append({"source": source, "path": path, "bounds": bounds})
    if STATE.relational_bindings is not None:
        return STATE.relational_bindings
    if isinstance(source, KeyedSource):
        if source.kind == "join":
            return (_FakePlanInputBinding("left", source.left.source, source.left.plan, path + ("left",)),
                    _FakePlanInputBinding("right", source.right.source, source.right.plan, path + ("right",)))
        return (_FakePlanInputBinding("left", source.left.source, source.left.plan, path + ("left",)),)
    if isinstance(source, UnionSource):
        return tuple(_FakePlanInputBinding(str(i), item.source, item.plan, path + (str(i),))
                     for i, item in enumerate(source.inputs))
    return ()


def _real_module_available(name):
    try:
        importlib.import_module(name)
    except ImportError:
        return False
    return True


def _make_module(name):
    mod = types.ModuleType(name)
    mod.__spec__ = importlib.machinery.ModuleSpec(name, loader=None)
    if not _real_module_available(name):
        sys.modules[name] = mod
        TEST_DOUBLES.append(name)
    return mod


def _install_fakes():
    err = _make_module("demiflow.execution.contracts.dataflow_errors")
    err.DataflowError = _FakeDataflowError
    err.DATAFLOW_ERROR_CODES = _ERROR_CODES

    dto = _make_module("demiflow.execution.contracts.dataflow")
    dto.Bounds = _FakeBounds
    dto.RuntimePolicy = _FakeRuntimePolicy
    dto.ActionRequest = _FakeActionRequest
    dto.PlanInputBinding = _FakePlanInputBinding
    dto.TerminalResult = _FakeTerminalResult
    dto.MaterializedHandle = object
    dto.ActionProgram = object

    df = _make_module("demiflow.execution.action_driver.dataflow")
    df.execute_action = _fake_execute_action

    api = _make_module('demiflow.execution.executors.dataflow_api')
    api.make_action_request = _fake_make_action_request
    api.run_dataset_action = _fake_run_dataset_action

    pol = _make_module("demiflow.planning.dataflow_policy")
    pol.resolve_runtime_policy = _fake_resolve_runtime_policy

    comp = _make_module("demiflow.planning.dataflow_compile")
    comp.expand_relational_inputs = _fake_expand_relational_inputs


from demiflow.execution.contracts.dataflow_errors import DataflowError as _FakeDataflowError

# Production modules under test (real, in-tree).
from demiflow.execution.sources import materialized_input as dataflow_inputs  # noqa: E402
from demiflow.execution.sources.materialized_input import build_input_handle, InputMaterializedHandle  # noqa: E402


@pytest.fixture(autouse=True)
def _reset_state(monkeypatch):
    """These are adapter unit tests; fake only the called cross-module seam."""
    import demiflow.execution.action_driver.dataflow as engine
    import demiflow.execution.executors.dataflow_api as api
    import demiflow.planning.dataflow_policy as policy
    import demiflow.planning.dataflow_compile as compiler
    import demiflow.execution.pipeline.driver as driver
    monkeypatch.setattr(engine, "execute_action", _fake_execute_action)
    monkeypatch.setattr(api, "make_action_request", _fake_make_action_request)
    monkeypatch.setattr(api, "run_dataset_action", _fake_run_dataset_action)
    monkeypatch.setattr(policy, "resolve_runtime_policy", _fake_resolve_runtime_policy)
    if hasattr(driver, "resolve_runtime_policy"):
        monkeypatch.setattr(driver, "resolve_runtime_policy", _fake_resolve_runtime_policy)
    monkeypatch.setattr(compiler, "expand_relational_inputs", _fake_expand_relational_inputs)
    STATE.reset()
    yield


@pytest.fixture(scope="session", autouse=True)
def _record_doubles(request):
    request.config._f_test_doubles = TEST_DOUBLES
    yield


@pytest.fixture
def fake_action(monkeypatch):
    """Provide a non-None current_action() for the wiring entries."""
    import demiflow.execution.pipeline.run_context as rc

    class _Action:
        action_id = "fake-action"
        semantic_id = "fake-semantic"
        context = types.SimpleNamespace(ref=types.SimpleNamespace(run_id="fake-run"))

    monkeypatch.setattr(rc, "current_action", lambda: _Action())
    return _Action()


from demiflow.execution.executors.base import DatasetExecutor


class _FakeExecutor(DatasetExecutor):
    NAME = "local"

    def __init__(self, name="local", **kwargs):
        self.NAME = name
        self._fake_action = None


def _binding_assertion():
    import demiflow
    assert Path(demiflow.__file__).resolve().is_relative_to(TREE), demiflow.__file__
    for name, mod in list(sys.modules.items()):
        if name == "demiflow" or name.startswith("demiflow."):
            f = getattr(mod, "__file__", None)
            if f and name not in TEST_DOUBLES:
                assert Path(f).resolve().is_relative_to(TREE), (name, f)


# ---------------------------------------------------------------------------
# F001-F005 input handles
# ---------------------------------------------------------------------------
def test_f001():
    _binding_assertion()
    handle = build_input_handle([{"id": 1}, {"id": 2}], format="items")
    assert handle.num_blocks() == 1
    assert list(handle.rows()) == [{"id": 1}, {"id": 2}]
    with pytest.raises(_FakeDataflowError) as exc:
        build_input_handle([{"id": 1}], format="bogus")
    assert exc.value.code == "INVALID_CONTRACT"
    with pytest.raises(_FakeDataflowError):
        build_input_handle((x for x in []), format="items")


def test_f002():
    _binding_assertion()
    rows = [{"id": 1, "payload": b"\x00", "neg": -0.0, "t": (1, 2)}]
    handle = InputMaterializedHandle(rows, format="items", max_bytes=1 << 20)
    rows[0]["id"] = 999  # external mutation must not change sealed content
    out = list(handle.rows())
    assert out[0]["id"] == 1
    assert out[0]["payload"] == b"\x00"
    assert out[0]["t"] == (1, 2)
    import math
    assert math.copysign(1.0, out[0]["neg"]) == -1.0
    with pytest.raises(_FakeDataflowError) as exc:
        InputMaterializedHandle([{"id": 1}], format="items", max_bytes=1)
    assert exc.value.code == "BUDGET_EXCEEDED"


def test_f003():
    _binding_assertion()
    handle = build_input_handle([{"id": i} for i in range(3)], format="items")
    assert list(handle.rows()) == [{"id": 0}, {"id": 1}, {"id": 2}]
    empty = build_input_handle([], format="items")
    assert list(empty.rows()) == []


def test_f004():
    _binding_assertion()
    assert build_input_handle([], format="items").num_blocks() == 0
    assert build_input_handle([{"id": 1}], format="items").num_blocks() == 1


def test_f005():
    _binding_assertion()
    handle = build_input_handle([{"id": 1}], format="items")
    handle.release()
    handle.release()  # idempotent
    with pytest.raises(_FakeDataflowError) as exc:
        list(handle.rows())
    assert exc.value.code == "FENCED"


# ---------------------------------------------------------------------------
# F006 relational Dataset assembly
# ---------------------------------------------------------------------------
def test_f006(fake_action):
    _binding_assertion()
    from demiflow.data.api import DataAPI
    from demiflow.data.plan import LogicalPlan

    api = DataAPI(_FakeExecutor())
    left = api.from_items([{"k": 1, "v": "a"}])
    right = api.from_items([{"k": 1, "w": "b"}])
    ds = left.join(right, on=["k"], right_on=["k"])
    assert ds is not None
    assert len(STATE.relational_calls) == 1
    # executor-specific rejection removed: a non-local right executor is accepted
    right_ray = DataAPI(_FakeExecutor("ray")).from_items([{"k": 1, "w": "b"}])
    ds2 = left.join(right_ray, on=["k"], right_on=["k"])
    assert ds2 is not None


# ---------------------------------------------------------------------------
# F007-F011 DataAPI
# ---------------------------------------------------------------------------
def test_f007():
    _binding_assertion()
    from demiflow.data.api import DataAPI
    api = DataAPI(_FakeExecutor())
    ds = api.from_items([{"id": 1}])
    handle = ds._source.handle
    assert isinstance(handle, InputMaterializedHandle)
    assert ds._source.row_count == 1
    with pytest.raises(TypeError):
        api.from_items((x for x in [{"id": 1}]))


def test_f008():
    _binding_assertion()
    pa = pytest.importorskip("pyarrow")
    from demiflow.data.api import DataAPI
    api = DataAPI(_FakeExecutor())
    table = pa.table({"id": [1, 2]})
    ds = api.from_arrow(table)
    assert isinstance(ds._source.handle, InputMaterializedHandle)
    assert list(ds._source.handle.rows()) == [{"id": 1}, {"id": 2}]


def test_f009():
    _binding_assertion()
    np = pytest.importorskip("numpy")
    from demiflow.data.api import DataAPI
    api = DataAPI(_FakeExecutor())
    ds = api.from_numpy(np.array([1, 2, 3]))
    assert isinstance(ds._source.handle, InputMaterializedHandle)
    assert list(ds._source.handle.rows()) == [{"data": 1}, {"data": 2}, {"data": 3}]


def test_f010():
    _binding_assertion()
    pd = pytest.importorskip("pandas")
    from demiflow.data.api import DataAPI
    api = DataAPI(_FakeExecutor())
    ds = api.from_pandas(pd.DataFrame({"id": [1, 2]}))
    assert isinstance(ds._source.handle, InputMaterializedHandle)
    assert list(ds._source.handle.rows()) == [{"id": 1}, {"id": 2}]


def test_f011(tmp_path):
    _binding_assertion()
    from demiflow.data.api import DataAPI
    p = tmp_path / "rows.jsonl"
    p.write_text('{"value": 1}\n{"value": 2}\n')
    # non-local executor: the old class-name guard must no longer reject
    api = DataAPI(_FakeExecutor("ray"))
    ds = api.read_records(str(p))
    assert ds is not None


# ---------------------------------------------------------------------------
# F012 driver
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("submission,provider", [("local", "local"), ("ray", "local"),
                                                   ("local", "ray_core"), ("ray", "ray_core")])
def test_f012(monkeypatch, tmp_path, submission, provider):
    _binding_assertion()
    import contextlib
    from demiflow.execution.pipeline import driver, run_context as rc
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.hosts import ray_connection
    from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment, pipeline_worker_binding
    from demiflow.planning.policy import parse_platform_planning_policy, BUILT_IN_RULE_VERSION
    captured = {}
    binding = PipelineWorkerDeployment('selected-v1', 'v1', provider,
                                      namespace='worker-space' if provider == 'ray_core' else '')

    @contextlib.contextmanager
    def connect(*, namespace):
        captured['connection'] = namespace
        try:
            yield
        finally:
            assert captured['closed']
            captured['connection_closed'] = True
    monkeypatch.setattr(ray_connection, 'connect_ray_core', connect)

    executor = types.SimpleNamespace(_candidate_execution=None)
    @contextlib.contextmanager
    def start(directory=None, *, entry_identity, execution):
        captured.update(identity=entry_identity, execution=execution)
        try:
            yield types.SimpleNamespace(default_executor=executor)
        finally:
            captured['closed'] = True
    monkeypatch.setattr(rc, 'RunContext', types.SimpleNamespace(start=start))
    definition = types.SimpleNamespace(execution=types.SimpleNamespace(backend_affinity=''), entrypoint='program:Main')
    monkeypatch.setattr(driver, 'discover_pipeline_definition', lambda root: definition)
    monkeypatch.setattr(driver.PipelineBundleRef, 'verify', lambda self: captured.update(verified=True))
    monkeypatch.setattr(driver, 'load_bundle_packages', lambda root, namespace=None: types.SimpleNamespace(pipeline_package='pkg'))
    monkeypatch.setattr(driver, 'bundle_environment_names', lambda root: ())
    monkeypatch.setattr(driver, 'select_pipeline_environment', lambda names, *, required_names: {})
    class Program:
        def _execute_program(self, *, dataset_executor):
            assert dataset_executor is executor
            captured['ran'] = True
    monkeypatch.setattr(driver, 'Pipeline', types.SimpleNamespace(load=lambda *a: Program()))
    policy = parse_platform_planning_policy(None)
    value = driver.PipelineDriverRequest(run_id='launch',
        bundle=driver.PipelineBundleRef(str(tmp_path), 'sha256:'+'a'*64), bundle_root=str(tmp_path),
        submission_backend=submission, namespace='job-space' if submission=='ray' else '',
        platform_preflight_imports=('os',), planning_policy=policy.to_dict(),
        planning_policy_digest=policy.digest, planning_rule_version=BUILT_IN_RULE_VERSION,
        worker_host_ref=binding.reference, execution=ExecutionConfig(workers=1, partitions=2))
    with pipeline_worker_binding(binding):
        driver.execute_driver(value)
    assert captured['verified'] and captured['ran'] and captured['closed']
    assert captured['execution'].workers == 1 and captured['execution'].partitions == 2
    assert captured['execution'].worker_host_ref == binding.reference
    assert captured['identity']['submission_backend'] == submission
    assert captured['identity']['worker_deployment_digest'] == binding.digest
    assert STATE.policy_calls == []  # 03 intersects the real run ceiling, never empty driver bounds.
    # The real RunContext owns the admitted connection through physical drain.
    # Driver only passes the binding; its mocked scope must not be accompanied
    # by a second connection or early disconnect in the submission wrapper.
    assert 'connection' not in captured and 'connection_closed' not in captured


# ---------------------------------------------------------------------------
# F013-F017 chain/graph/queue wiring
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('name,provider', [('local','local'),('ray','ray_core')])
def test_p1_materialize_uses_one_action_on_the_original_provider(monkeypatch, name, provider):
    from contextlib import nullcontext
    from demiflow.data.execution_contract import Materialize
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import ItemsSource
    from demiflow.execution.pipeline import checked
    from demiflow.execution.executors import dataset_runtime

    source, plan = ItemsSource([{'id': 1}]), LogicalPlan()
    completed = []
    monkeypatch.setattr(checked, 'action', lambda *a: nullcontext(types.SimpleNamespace(
        source=source, plan=plan, materialized=completed.append)))
    monkeypatch.setattr(dataset_runtime, 'observe_action', lambda *a: nullcontext(
        types.SimpleNamespace(complete=lambda **_: None)))
    expected = STATE.run_result = types.SimpleNamespace(row_count=1)
    assert _FakeExecutor(name).execute(Materialize(source, plan)) is expected
    assert completed == [expected]
    assert [r.kind for r in STATE.run_calls] == ['materialize']
    assert STATE.run_calls[0].provider == provider


def _graph_spec():
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import ItemsSource
    return {
        "source": ItemsSource([{"id": 1}]),
        "source_id": "src",
        "ancestor": {"plan": LogicalPlan(), "logical_node_id": "a", "occurrence_id": "ao"},
        "targets": [{"plan": LogicalPlan(), "logical_node_id": "t", "occurrence_id": "to", "reader_id": "r0"}],
    }


@pytest.mark.parametrize('provider', ['local', 'ray'])
def test_graph_request_uses_its_configured_executor_once(fake_action, monkeypatch, provider):
    _binding_assertion()
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.executors import graph

    executor = _FakeExecutor(provider)
    declaration = _graph_spec()
    requests = []
    result = {'native_graph_result': True}

    def execute(request, *, control_timeout_s):
        requests.append((request, control_timeout_s))
        return result

    monkeypatch.setattr(dataflow, 'run_graph_action', execute)
    assert graph.materialize_graph(executor, declaration) is result
    assert len(requests) == 1
    request, timeout = requests[0]
    assert request.provider == {'local': 'local', 'ray': 'ray_core'}[provider] and timeout == 120
    assert request.source.declaration['routing'] == 'broadcast'


# ---------------------------------------------------------------------------
# F020-F021 retire implicit prefix path
# ---------------------------------------------------------------------------
def test_f020():
    _binding_assertion()
    source = (TREE / 'demiflow/execution/journal/stream.py').read_text()
    assert "prefix_rows" not in source
    assert "stage.prefix is not None" not in source
    assert "_apply_plan" not in source
