"""Compiler callers of the December contracts; provider tests stay separate."""
from dataclasses import replace
from types import MappingProxyType

import pytest

from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import RangeSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning import dataflow_place as place
from demiflow.planning.dataflow_budget import _finite_input_kernel_proof
from test_module_04_contract_fixtures import edge, host, stage
from test_runtime_v3_x import make_bounds


def test_action_passes_original_container_before_any_traversal(monkeypatch):
    from demiflow.execution.contracts import dataflow
    class Untouched(dict):
        def items(self):
            pytest.fail('Compiler traversed arguments before the owner gate')
        def __iter__(self):
            pytest.fail('Compiler iterated arguments before the owner gate')
    raw = Untouched()
    frozen = MappingProxyType({'take': 3})
    def validate(**kwargs):
        assert kwargs == dict(kind='run', action_id='passive', arguments=raw)
        assert kwargs['arguments'] is raw
        return frozen
    monkeypatch.setattr(dataflow, 'validate_compile_action_fields', validate)
    action = CompileAction(kind='run', action_id='passive', source=RangeSource(3),
                           plan=LogicalPlan(), arguments=raw)
    assert action.arguments is frozen
    with pytest.raises(DataflowError, match='SourcePlan and LogicalPlan'):
        CompileAction(kind='run', action_id='passive', source=object(),
                      plan=LogicalPlan(), arguments=raw)


def test_actual_action_gate_rejects_cycle_and_copies_original_mapping():
    raw = {'nested': [1]}
    action = CompileAction(kind='run', action_id='passive', source=RangeSource(3),
                           plan=LogicalPlan(), arguments=raw)
    raw['nested'].append(2)
    assert tuple(action.arguments['nested']) == (1,)
    raw['cycle'] = raw
    with pytest.raises(DataflowError):
        CompileAction(kind='run', action_id='passive', source=RangeSource(3),
                      plan=LogicalPlan(), arguments=raw)


@pytest.mark.parametrize('isolation', [('process', 'process'), ['process']])
def test_compiler_uses_original_isolation_projection(isolation):
    from demiflow.resources.contracts import required_isolation
    worker = stage('one', 'a' * 64, isolation={'isolation': isolation})
    assert place._isolation_tokens(worker.profile) == required_isolation(worker.profile) == ('process',)
    with pytest.raises(DataflowError, match='isolation'):
        place.solve_residency((worker,), (), hosts=(host(),), bounds=make_bounds())
    assert place.solve_residency((worker,), (), hosts=(host(isolation=('process',)),),
                                 bounds=make_bounds()).checkpoint_workspace_bytes == 0


def test_isolation_never_stringifies_invalid_members():
    from demiflow.resources.contracts import ResourceError
    worker = stage('one', 'a' * 64, isolation={'isolation': ['process', 3]})
    with pytest.raises(ResourceError) as error:
        place.solve_residency((worker,), (), hosts=(host(),), bounds=make_bounds())
    assert error.value.code == 'INVALID_SPEC'


def test_solver_counts_finite_work_peaks_once_beside_exchange_and_cut():
    a, b = stage('a', 'a' * 64, replicas=3), stage('b', 'b' * 64, replicas=2)
    a = replace(a, kernel_spill_bytes={'a' * 64: 100})
    b = replace(b, kernel_spill_bytes={'b' * 64: 70})
    channel = edge(a, b, mode='durable_incremental', storage_bytes=50)
    args = dict(hosts=(host(),), bounds=make_bounds(), progress_spill_bytes=17,
                checkpoint_workspace_bytes=113)
    result = place.solve_residency((a, b), (channel,), **args)
    assert result.required_spill_bytes == 3 * 100 + 2 * 70 + 50 + 17
    assert result.checkpoint_workspace_bytes == 113
    base = place.solve_residency((a, b), (channel,), **dict(args, checkpoint_workspace_bytes=0))
    assert result.control_reserved_bytes == base.control_reserved_bytes + 113
    assert result.required_spill_bytes == base.required_spill_bytes
    with pytest.raises(DataflowError, match='spill budget'):
        place.solve_residency((a, b), (channel,), **dict(args,
            bounds=replace(args['bounds'], max_spill_bytes=result.required_spill_bytes - 1)))


def test_finite_positive_storage_requires_exact_original_working_grant(monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from types import SimpleNamespace
    original_bounds = make_bounds()
    sealed = SimpleNamespace(configuration={'task_load_bytes': 11, 'instance_resident_bytes': 7})
    def with_memory(value, *, sealed_bounds):
        assert value == 100 and sealed_bounds is original_bounds
        return sealed
    kernel = SimpleNamespace(with_memory_bytes=with_memory)
    inputs = {'left': {'rows': 10}, 'right': {'rows': 15}}
    def query(spec, **kwargs):
        assert spec is sealed and kwargs['memory_bytes'] == 82
        assert kwargs['input_bounds'] is inputs
        return {'resident_bytes': 82, 'storage_bytes': 129}
    monkeypatch.setattr(capabilities, 'finite_input_residency', query)
    assert _finite_input_kernel_proof(kernel, inputs, 100, bounds=original_bounds,
                                      policy=None) == {'resident_bytes': 82, 'storage_bytes': 129}
    monkeypatch.setattr(capabilities, 'finite_input_residency', lambda *a, **kw:
                        {'resident_bytes': 83, 'storage_bytes': 129})
    with pytest.raises(DataflowError, match='invalid residency proof'):
        _finite_input_kernel_proof(kernel, inputs, 100, bounds=original_bounds, policy=None)


def test_publication_range_uses_owner_contract():
    from demiflow.planning.dataflow_configuration import _publication
    assert _publication({'schema': 'demiflow.native_publication_workspace.v2', 'resident_bytes': 1})
    for size in (True, 0, -1, 2**63):
        assert not _publication({'schema': 'demiflow.native_publication_workspace.v2', 'resident_bytes': size})


def test_finite_share_is_removed_when_original_input_is_adopted(monkeypatch):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.planning.dataflow_budget import bind_finite_spill
    from test_module_04_complete_input_bounds import inputs
    from types import SimpleNamespace
    graph, occurrence, sources, splits, bounds, policy = inputs()
    stages = place.partition_stages(graph, policy=policy, bounds=bounds)
    exchanges = tuple(SimpleNamespace(edge_id=edge.edge_id, mode='memory_incremental') for edge in graph.edges)
    calls = []
    def proof(spec, **kwargs):
        calls.append(kwargs)
        return dict(resident_bytes=kwargs['memory_bytes'], storage_bytes=129)
    monkeypatch.setattr(capabilities, 'finite_input_residency', proof)
    bound = bind_finite_spill(graph, stages, exchanges, sources, splits, bounds=bounds, policy=policy)
    shares = {occ: size for st in bound for occ, size in (st.kernel_spill_bytes or {}).items()}
    assert shares == {occurrence: 129} and len(calls) == 1
    adopted = tuple(SimpleNamespace(edge_id=e.edge_id, mode='finite_sealed') for e in graph.edges)
    rebound = bind_finite_spill(graph, bound, adopted, sources, splits, bounds=bounds, policy=policy)
    assert all(st.kernel_spill_bytes is None for st in rebound) and len(calls) == 1


def test_durable_quotas_leave_original_finite_spool_peak_available():
    a = stage('a', 'a' * 64, replicas=3)
    b = replace(stage('b', 'b' * 64, replicas=2), kernel_spill_bytes={'b' * 64: 70})
    bounds = replace(make_bounds(), max_spill_bytes=1000)
    channel = edge(a, b, mode='durable_incremental', storage_bytes=1000)
    adjusted, = place._share_exchange_storage((channel,), bounds, stages=(a, b))
    assert adjusted.storage_bytes == 860
    result = place.solve_residency((a, b), (adjusted,), hosts=(host(),), bounds=bounds)
    assert result.required_spill_bytes == 1000


def test_plural_proof_keeps_complete_graph_and_asks_for_one_cut(monkeypatch):
    from demiflow.execution.compiler_support.capabilities import chunk_requirements
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.checkpoint import coordinator
    from demiflow.execution.outputs import sinks
    from test_module_04_domain_discovery import _sealed_domains
    graph, physical, _ = _sealed_domains()
    calls, terminals = [], []
    answers = (object(), object(), 123)
    def reader(name, answer):
        def read(original, stages, **kwargs):
            assert original is graph and stages is physical.stages
            assert kwargs['sources'] is physical.sources and kwargs['splits'] is physical.splits
            assert kwargs['exchanges'] is physical.exchanges
            assert kwargs['chunk_policies'] is physical.chunk_policies
            calls.append(name)
            return answer
        return read
    def terminal(original, *, occurrences):
        assert original is graph
        terminals.append(occurrences)
        return True
    monkeypatch.setattr(sinks, 'chunk_terminal_supported', terminal)
    monkeypatch.setattr(checkpoint_budget, 'work_snapshot_bounds', reader('work', answers[0]))
    monkeypatch.setattr(checkpoint_budget, 'chunk_snapshot_overhead', reader('capture', answers[1]))
    monkeypatch.setattr(coordinator, 'checkpoint_storage_bound', reader('P', answers[2]))
    result = chunk_requirements(graph, physical.stages, exchanges=physical.exchanges,
        snapshots=physical.sources, splits=physical.splits, policy=None, bounds=make_bounds(),
        chunk_policies=physical.chunk_policies)
    assert result == answers and calls == ['work', 'capture', 'P']
    assert terminals == [chunk.occurrences for chunk in physical.chunk_policies.values()]
    monkeypatch.setattr(checkpoint_budget, 'chunk_snapshot_overhead', reader('unknown', None))
    assert chunk_requirements(graph, physical.stages, exchanges=physical.exchanges,
        snapshots=physical.sources, splits=physical.splits, policy=None, bounds=make_bounds(),
        chunk_policies=physical.chunk_policies) is None


def test_operator_identity_and_declaration_facade_use_public_ports(monkeypatch):
    from demiflow.execution.compiler_support import dataflow_native
    from demiflow.execution.operator_bindings import passive_facts
    from types import SimpleNamespace
    operation = SimpleNamespace(stream_options=SimpleNamespace(concurrency=3))
    expected, bounds, calls = object(), make_bounds(), []
    def declaration(value, **kwargs):
        assert value is operation and kwargs == dict(bounds=bounds, concurrency=3)
        calls.append('execution')
        return expected
    def identity(value, **kwargs):
        assert value is operation and kwargs == dict(projection='capability', describe_value=None)
        calls.append('capability')
        return expected
    monkeypatch.setattr(passive_facts, 'operator_declaration_facts', declaration)
    monkeypatch.setattr(passive_facts, 'operator_identity_facts', identity)
    assert dataflow_native.describe_operator(operation, bounds=bounds) is expected
    assert dataflow_native.describe_operator(operation, projection='capability') is expected
    assert calls == ['execution', 'capability']


def test_lifecycle_is_carried_without_constructing_or_reclassifying_operator():
    from demiflow.data.plan import CallableSpec, MapOp
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    class Actor:
        def __init__(self):
            pytest.fail('Declaration constructed an operator')
        def start(self):
            pytest.fail('Declaration started an operator')
        def __call__(self, row):
            return row
        def close(self):
            pytest.fail('Declaration closed an operator')
    operation = MapOp(CallableSpec(Actor))
    spec = compile_kernel_spec(operation, program_ref=None, bounds=make_bounds())
    contract = spec.configuration['execution_contract']
    assert contract['lifecycle']['schema'] == 'demiflow.operator_lifecycle.v1'
    assert contract['lifecycle']['resolution'] in ('static', 'after_construct')
    assert not contract['row_local'] and contract['replay_equivalence'] == 'unproven'
