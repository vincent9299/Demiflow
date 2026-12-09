"""Closure ruling: 04 code under the frozen loading/format/control contracts.

Only explicitly named upstream proof values are replaced. Real16 DTOs and
the compiler and scheduler formula run normally. These tests are NOT real loader or prefix cold-recovery
acceptance; those retain their original integration cases and budgets.
"""
from dataclasses import replace
from types import MappingProxyType
import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, HostDescriptor, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.planning.dataflow_compile import validate_graph
from demiflow.planning.dataflow_place import compile_physical_dataflow, validate_physical_dataflow
from test_module_04_finite_residency import whole


def graph_v5(value):
    """Real16 DTOs; the test supplies06 authenticated-fact values, not an analyzer."""
    from demiflow.execution.contracts.dataflow import ProgramLoadFacts
    def ref(key):
        from hashlib import sha256
        return ArtifactRef(sha256(key.encode()).hexdigest(), 128, 'local', key, 'application/x-demiflow-program-v4')
    def fact(occ):
        return ProgramLoadFacts(schema='demiflow.program_load_facts.v1', manifest_ref=ref(occ),
            mode='pickle', payload_ref=replace(ref('payload-'+occ), media_type='application/octet-stream'),
            source_refs=MappingProxyType({}), shared_owner=None, decoder_profile='test-bounded-v1',
            retained_bytes=1024, decode_peak_bytes=4096)
    nodes = tuple(replace(n, program_ref=ref(n.occurrence_id)) for n in value.nodes)
    jobs = tuple(replace(j, configuration=thaw_json(j.configuration), program_ref=ref(j.occurrence_id)) for j in value.jobs)
    facts = MappingProxyType({**{n.occurrence_id: fact(n.occurrence_id) for n in nodes},
                              **{j.occurrence_id: fact(j.occurrence_id) for j in jobs}})
    graph = replace(value, schema='demiflow.dataflow_graph.v5', nodes=nodes, jobs=jobs, program_loads=facts)
    assert compute_graph_digest(graph) == value.dag_id
    cost_changed = replace(graph, program_loads={key: replace(fact, decode_peak_bytes=fact.decode_peak_bytes + 1)
        for key, fact in graph.program_loads.items()})
    assert compute_graph_digest(cost_changed) == graph.dag_id
    return graph


@pytest.fixture
def loading_owner(monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    calls = []
    original_query = checkpoint_budget.physical_instance_overhead
    def query(graph, stages, *, bounds, constants_ref):
        if not any(f.decoder_profile == 'test-bounded-v1' for f in graph.program_loads.values()):
            return original_query(graph, stages, bounds=bounds, constants_ref=constants_ref)
        assert graph.schema == 'demiflow.dataflow_graph.v5'
        assert set(graph.program_loads) == {n.occurrence_id for n in graph.nodes} | {j.occurrence_id for j in graph.jobs}
        for node in (*graph.nodes, *graph.jobs):
            key = node.occurrence_id
            assert graph.program_loads[key].manifest_ref == node.program_ref
        calls.append(graph)
        return MappingProxyType(dict(control_bytes=65536, loading_bytes=65536))
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', query)
    return calls


def test_graph_v5_loading_facts_survive_real_selection_and_revalidation(loading_owner):
    before, _, original, hosts, domains = whole()
    graph = graph_v5(before)
    validate_graph(graph, bounds=original.bounds)
    result = compile_physical_dataflow(graph, original.sources, original.splits,
        hosts=hosts, source_domains=domains, bounds=original.bounds, policy=original.policy,
        constants_ref=original.constants_ref, execution=ExecutionConfig())
    validate_physical_dataflow(graph, result)
    assert result.bounds == original.bounds and result.splits == original.splits
    assert loading_owner and all(g.program_loads == graph.program_loads and all(
        fact is graph.program_loads[key] for key, fact in g.program_loads.items()) for g in loading_owner)
    assert result.dag_id == before.dag_id and result.physical_compositions
    with pytest.raises(TypeError):
        graph.program_loads['invented'] = None


def test_graph_v5_keeps_training_jobs_and_value_dependencies(loading_owner, monkeypatch):
    import test_module_04_model_delivery as caller
    from demiflow.execution.action_driver import control_residency
    # The existing training case still exceeds the current03 retained proof.
    # Isolate04 graph preservation under the frozen03 total, without changing C.
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: 1 << 20)
    from demiflow.planning import dataflow_place
    original_compile = dataflow_place.compile_physical_dataflow
    def capture(graph, *args, **kwargs):
        ready = graph_v5(graph)
        assert ready.value_edges == graph.value_edges and len(ready.jobs) == len(graph.jobs) > 0
        validate_graph(ready, bounds=kwargs['bounds'])
        return original_compile(ready, *args, **kwargs)
    monkeypatch.setattr(dataflow_place, 'compile_physical_dataflow', capture)
    caller.test_independent_prediction_rows_can_stream_after_exact_model_dependency()
    assert any(graph.jobs for graph in loading_owner)


def test_real09_combines_frozen06_and08_mapping_facts(monkeypatch):
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    from demiflow.execution.worker.checkpoint_budget import physical_instance_overhead
    from demiflow.planning.dataflow_compositions import composition_for_stages
    graph, _, original, _, _ = whole()
    calls = []
    def loading(g, stages, *, constants_ref, bounds):
        assert g is graph and constants_ref is original.constants_ref and bounds is original.bounds
        calls.append(('06', stages))
        return MappingProxyType({'loading_bytes': 8192})
    def control(g, stages, *, bounds):
        assert g is graph and bounds is original.bounds
        calls.append(('08', stages))
        return MappingProxyType({'control_bytes': 4096})
    monkeypatch.setattr(plan, 'program_loading_bound', loading, raising=False)
    monkeypatch.setattr(configuration, 'instance_control_requirements', control)
    stages = original.stages[:2]
    costs = physical_instance_overhead(graph, stages, bounds=original.bounds, constants_ref=original.constants_ref)
    proof = composition_for_stages(graph, stages, bounds=original.bounds, constants_ref=original.constants_ref)
    assert proof['fixed_bytes'] == sum(costs.values()) > 8192 + 4096
    assert calls == [('06', stages), ('08', stages)] * 2
    monkeypatch.setattr(plan, 'program_loading_bound', lambda *a, **k: None)
    with pytest.raises(DataflowError, match='complete control/loading'):
        composition_for_stages(graph, stages, bounds=original.bounds, constants_ref=original.constants_ref)
    monkeypatch.setattr(plan, 'program_loading_bound', lambda *a, **k: MappingProxyType({'loading_bytes': -1}))
    with pytest.raises(DataflowError):
        composition_for_stages(graph, stages, bounds=original.bounds, constants_ref=original.constants_ref)


@pytest.mark.parametrize('control_bytes', [1 << 20, 2 << 20])
def test_original_control_keeps_prepaid_completion_and_independent_reply_room(monkeypatch, control_bytes):
    from demiflow.execution.contracts import completion_bounds
    from demiflow.execution.action_driver import control_residency
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.scheduler.driver_control import prepare_control_budget
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import RangeSource
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from test_module_04_contract_fixtures import lower_staged_action as lower_action
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({'worker_mode': 'thread', 'fusion': False},
        {'memory_bytes': 64 << 20, 'max_control_bytes': control_bytes, 'max_state_bytes': 1 << 20,
         'max_row_bytes': 128, 'max_batch_bytes': 4096}, provider='local')
    source = RangeSource(6)
    action = CompileAction(kind='take', source=source, plan=LogicalPlan(), action_id='prefix-control',
                           arguments={'limit': 5})
    graph = lower_action(action, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=action, store=None, bounds=bounds,
                               source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds, required_domain='local')
    hosts = (HostDescriptor('host', 'local', 'test', ('local',),
        {'cpu': 64, 'memory_bytes': bounds.max_resident_bytes}, ('process',), source_domains=('local',)),)
    # Isolate04 consumption of the frozen16 format total. This allocation
    # test is not a claim about the actual13 mixed-prefix cold decoder.
    proof = completion_bounds.CompletionFormatBound(131072, 196608, 262144, 262144)
    monkeypatch.setattr(completion_bounds, 'work_completion_format_bound', lambda *a, **k: proof)
    # 03's frozen contract already includes retained objects + one necessary
    # control/reply handler.04 passes that total ONCE; it does not copy costs.
    retained, progress = 131072, 32768
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: retained + progress)
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', lambda *a, **k:
        MappingProxyType(dict(control_bytes=4096, loading_bytes=4096)))
    def compile():
        # The supplied frozen completion proof predates local-head requests.
        # Check its original allocation boundary, with no new protocol costs.
        return compile_physical_dataflow(graph, (snapshot,), splits, policy=policy, bounds=bounds,
            constants_ref=constants(graph), hosts=hosts,
            source_domains={graph.sources[0]: 'local'}, execution=ExecutionConfig(worker_mode='thread'),
            _operator_checkpoints=False)
    if control_bytes == 1 << 20:
        # Two 256 KiB completion peaks plus independent 64 KiB replies,
        # ingress, retained control and optional tail exceed this original C.
        with pytest.raises(DataflowError, match='independent reply workspaces'):
            compile()
        return
    physical = compile()
    layout = physical.control_layout
    assert physical.bounds is bounds and layout['capacity_bytes'] == control_bytes
    assert layout['control_retained_bytes'] == retained + progress
    assert physical.sources == (snapshot,) and physical.splits == splits
    account = prepare_control_budget(None, **{key: layout[key] for key in (
        'capacity_bytes', 'raw_window_bytes', 'operation_bytes', 'completion_peak_bytes', 'control_retained_bytes')})
    completed = account.acquire(('all-completion',), layout['completion_bytes'], lane='completion')
    state = account.acquire(('original-retained',), retained, lane='control')
    message = account.acquire(('required-share-return',), progress, lane='control')
    assert completed is not None and state is not None and message is not None
    assert account.acquire(('extra-completion',), 1, lane='completion') is None
    message.release()
    # Reusing the reserved progress room neither retires nor duplicates the
    # completion. Actual03 return processing is validated separately.
    again = account.acquire(('same-progress',), progress, lane='control')
    assert again is not None and not completed.released
    again.release()
    state.release()
    completed.release()
    assert not any(account.usage().values())
    monkeypatch.setattr(completion_bounds, 'work_completion_format_bound', lambda *a, **k: None)
    with pytest.raises(DataflowError, match='complete completion'):
        validate_physical_dataflow(graph, physical)


@pytest.mark.parametrize('bad', [True, 0, -1, 2**63])
def test_whole_and_chunk_reject_the_same_invalid_format_peak(bad, monkeypatch):
    from demiflow.execution.contracts import completion_bounds
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.worker import checkpoint_budget
    from test_module_04_completion_admission import source_work
    graph, _, physical, _, _ = whole()
    stage, work = source_work(graph, physical)
    proof = completion_bounds.CompletionFormatBound(1, 1, bad, bad)
    monkeypatch.setattr(completion_bounds, 'work_completion_format_bound', lambda *a, **k: proof)
    monkeypatch.setattr(checkpoint_budget, 'chunk_completion_bound', lambda *a, **k: proof, raising=False)
    for invoke in (lambda: capabilities.whole_completion_bound(graph, physical, stage=stage, work=work),
                   lambda: capabilities.chunk_completion_bound(graph, physical, stage=stage)):
        with pytest.raises(DataflowError, match='complete int63'):
            invoke()


@pytest.mark.parametrize('memory', [37000, 38000])
def test_original_d11_small_budget_full_public_compile_refuses(memory, tmp_path, monkeypatch):
    from d11_scenario import compile_limit
    from demiflow.execution.worker import checkpoint_budget
    def forbidden(*a, **k):
        pytest.fail('Impossible universal control floor must refuse before loading query')
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', forbidden)
    with pytest.raises(DataflowError) as refused:
        compile_limit(tmp_path, memory, shared=True, complete=True)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'


@pytest.mark.parametrize('kind,memory', [('file', 38000), ('file', 37000), ('prompt', 29000000)])
def test_original_d11_real_component_keeps_budget_and_is_not_executable(kind, memory, tmp_path):
    from d11_scenario import compile_limit, compile_limit_private_prompt, validate_candidate
    compile_case = compile_limit if kind == 'file' else compile_limit_private_prompt
    graph, physical = compile_case(tmp_path, memory, shared=True)
    assert physical.bounds.max_resident_bytes == memory
    validate_candidate(graph, physical)
    if kind == 'prompt':
        # Limit forwards the original Record without another business batch.
        # Its corrected floor lets the universal candidate fit this budget.
        assert [(e.mode, e.transport_requirement) for e in physical.exchanges] == [
            ('memory_incremental', 'any')] * 3
    else:
        expected = 'durable_incremental' if memory == 37000 else 'memory_incremental'
        assert [(e.mode, e.transport_requirement) for e in physical.exchanges] == [(expected, 'any')] * 2
    with pytest.raises(DataflowError, match='requires sealed v9'):
        validate_physical_dataflow(graph, physical)


def test_independent_adequate_full_compile_uses_real09_and08_with06_contract_fact(monkeypatch):
    from demiflow.execution.seal import plan
    calls = []
    def loading(graph, stages, *, constants_ref, bounds):
        calls.append((graph, stages, bounds))
        return MappingProxyType({'loading_bytes': 8192})
    # Missing06 analyzer only: actual09 aggregation,08 control,03 retained,
    # 16 completion/DTO,07 layout and all04 selection/revalidation are real.
    monkeypatch.setattr(plan, 'program_loading_bound', loading, raising=False)
    graph, _, original, hosts, domains = whole()
    physical = compile_physical_dataflow(graph, original.sources, original.splits, hosts=hosts,
        source_domains=domains, bounds=original.bounds, policy=original.policy,
        constants_ref=original.constants_ref, execution=ExecutionConfig())
    validate_physical_dataflow(graph, physical)
    assert calls and physical.schema == 'demiflow.physical_dataflow.v9'
    assert physical.bounds is original.bounds and physical.splits == original.splits
    assert physical.control_layout and physical.physical_compositions

from test_module_04_contract_fixtures import constants
