"""Closure control-floor ruling: tentative candidates never enter a scheduler.

These helpers exercise actual 04 candidate selection and the same 07 host
packing component used by runtime admission, without implying execution proof.
"""
from demiflow.execution.contracts.transport_requirements import transport_stage_groups
from demiflow.execution.scheduler.host_packing import pack_host_demands
from demiflow.execution.scheduler.residency import exchange_stage_owners
from demiflow.planning.dataflow_place import _select_physical_dataflow
from demiflow.resources.contracts import required_isolation
import pytest


def candidate_plan(graph, snapshots, splits, **kwargs):
    candidate = _select_physical_dataflow(graph, snapshots, splits, **kwargs)
    assert candidate.control_layout is None
    return candidate


def place_candidate_groups(candidate, *, hosts, domains=None):
    stages = {stage.stage_id: stage for stage in candidate.stages}
    domains = domains or {}
    def allowed(stage_id, profile, host, operation):
        stage = stages[stage_id]
        required = {domains[occ] for occ in stage.occurrences if occ in domains}
        required.update(split.required_domain for split in candidate.splits
                        if split.source_id in stage.occurrences)
        stores = {candidate.policy.store_id, candidate.constants_ref.store_id,
                  *(ref.store_id for ref in stage.kernel_refs)}
        return (required <= set(host.source_domains) and stores <= set(host.store_domains)
                and set(required_isolation(profile)) <= set(host.isolation_capabilities))
    def producer_hosts(stage_ids):
        return {producer for _, producer, consumer in exchange_stage_owners(candidate)
                if consumer in stage_ids}, set()
    placements = {}
    for group in candidate.residency.simultaneous_groups:
        pending = tuple((key, stages[key].profile, key, stages[key].resident_bytes) for key in group)
        placements.update(pack_host_demands(pending, hosts=hosts, live=(),
            members={key: (key,) for key in group},
            transport_groups=transport_stage_groups(candidate.stages, candidate.exchanges),
            requested_hosts={}, allowed=allowed, producer_hosts=producer_hosts))
    return placements


def finite_port_phases(declaration, *, policy, bounds):
    """Test the original source/Limit/two-Sort port topology at its codec boundary.

    These are codec working-window facts, not Sort algorithm or loading grants.
    The real lowerer independently rejects Sort execution in this original 80KiB
    envelope. Port grouping must still charge only simultaneously live windows.
    """
    from types import SimpleNamespace as NS
    from demiflow.planning.dataflow_compile import _input_port
    from demiflow.planning.dataflow_budget import default_profile
    from demiflow.execution.scheduler.residency import pack_finite_phases
    operations = declaration.plan.operations
    assert [type(op).__name__ for op in operations] == ['LimitOp', 'SortOp', 'SortOp']
    nodes = (NS(kernel=NS(inputs=())), *(NS(kernel=NS(inputs=(
        _input_port('main', type(op).__name__),))) for op in operations))
    graph = NS(nodes=nodes, source=declaration.source, operations=operations)
    # Source->Limit is one streaming cohort; each finite Sort input separates
    # the next codec window. Use the actual codec default at the ORIGINAL bounds.
    profile = default_profile(None, bounds=bounds)
    stages = tuple(NS(stage_id=f'port-{i}', partitions=(f'p{i}',),
        profile=profile, resident_bytes=profile.requests['memory_bytes']) for i in range(3))
    edges = tuple(NS(mode='finite_sealed', producer_partitions=(f'p{i}',),
        consumer_partitions=(f'p{i+1}',), chunk_domain_id=None) for i in range(2))
    physical = NS(stages=stages, exchanges=edges, jobs=(), value_edges=(), bounds=bounds,
                  policy=policy, chunk_policies={})
    available = bounds.max_resident_bytes - min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    by_id = {stage.stage_id: stage for stage in stages}
    groups = pack_finite_phases(physical, fits=lambda ids:
        sum(by_id[key].resident_bytes for key in ids) <= available)
    physical.residency = NS(simultaneous_groups=groups)
    return graph, physical


@pytest.mark.parametrize('memory,row,batch', [(192, 8, 32), (256, 16, 32), (80, 8, 20), (1024, 8, 24)])
def test_original_small_component_budget_cannot_authorize_public_execution(monkeypatch, memory, row, batch):
    """Contract-only missing cost providers; no reduced production fee or gate."""
    from types import MappingProxyType
    from demiflow import data
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_runtime_v3_codec_profile_groups import request, source_facts, _driver_splits
    from test_runtime_v3_p import _host, _constants
    # These finite positive declarations only stand in for unavailable owner
    # implementations. 09's real metadata and 07's actual floors still apply.
    monkeypatch.setattr(plan, 'program_loading_bound', lambda *a, **k:
        MappingProxyType({'loading_bytes': 8192}), raising=False)
    monkeypatch.setattr(configuration, 'instance_control_requirements', lambda *a, **k:
        MappingProxyType({'control_bytes': 8192}))
    policy, bounds = resolve_runtime_policy({}, {'memory_bytes': memory * 1024,
        'max_row_bytes': row * 1024, 'max_batch_bytes': batch * 1024}, provider='local')
    declaration = request(data.from_items([{'value': 1}]))
    compiled = lower_action(declaration, bounds=bounds, inputs=CompileInputs())
    snapshots = source_facts(compiled, declaration, policy, bounds)
    with pytest.raises(DataflowError) as failure:
        compile_physical_dataflow(compiled.graph, snapshots, _driver_splits(snapshots, bounds),
            policy=policy, bounds=bounds, hosts=(_host(),), constants_ref=_constants(),
            execution=ExecutionConfig())
    assert failure.value.code == 'RESOURCE_INFEASIBLE'


def test_same_prepaid_completion_owner_is_not_charged_again_during_control_processing():
    from demiflow.execution.scheduler.driver_control import prepare_control_budget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    args = dict(capacity_bytes=32 << 20, raw_window_bytes=65540,
                completion_peak_bytes=18 << 20, control_retained_bytes=10 << 20)
    budget = prepare_control_budget(None, **args)
    key = ('completion', 'original-work', 1)
    hold = budget.acquire(key, 18 << 20, lane='completion')
    # Correct 03 contract: original processing uses its already prepaid owner.
    # Same identity/retry/transfer must not debit an additional reservation.
    assert budget.acquire(key, 18 << 20, lane='completion') is hold
    assert budget.transfer(hold, lane='completion', size=hold.size)
    assert budget.usage()['completion'] == 18 << 20
    reply = budget.acquire(('final-replies',), 2*(64<<10), lane='completion')
    assert reply is not None
    assert budget.acquire(('next-work',), 1, lane='completion') is None
    reply.release()
    usage = budget.usage()
    assert prepare_control_budget(budget, **args) is budget
    assert budget.usage() == usage and not hold.released
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        prepare_control_budget(budget, **dict(args, capacity_bytes=args['capacity_bytes'] + 1))
    hold.release()
    assert prepare_control_budget(budget, **args) is budget


@pytest.mark.parametrize('amount', [4096, 4097, None])
def test_reader_fixture_consumes_only_original_selected_loading_window(monkeypatch, amount):
    from types import SimpleNamespace as NS, MappingProxyType
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_real_seams import reader_loading_window
    graph, bounds, constants = object(), object(), object()
    stages = (object(),)
    calls = []
    def query(actual_graph, actual_stages, *, constants_ref, bounds):
        calls.append((actual_graph, actual_stages, constants_ref, bounds))
        return None if amount is None else MappingProxyType({'loading_bytes': amount})
    monkeypatch.setattr(plan, 'program_loading_bound', query, raising=False)
    ex = NS(_graph=graph, _physical=NS(physical_compositions={'selected': {'fixed_bytes': 4096}}))
    assignment = NS(stages=stages, sealed=NS(constants_ref=constants),
                    physical_binding={'composition_id': 'selected'})
    if amount == 4096:
        assert reader_loading_window(ex, assignment, NS(bounds=bounds)) == amount
    else:
        with pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY' if amount is None else 'RESOURCE_INFEASIBLE'):
            reader_loading_window(ex, assignment, NS(bounds=bounds))
    assert calls == [(graph, stages, constants, bounds)]


def test_reader_fixture_builds_real_selected_assignment_without_inventing_a_lease(monkeypatch):
    from dataclasses import replace
    from hashlib import sha256
    from types import SimpleNamespace as NS
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.request_shares import RequestBindings
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    from test_module_07_contract_providers import compile_with_contract_costs
    from test_module_07_physical_compositions import ObservedResources
    from test_module_04_completion_admission import source_work
    from test_runtime_v3_e import make_sealed
    from test_runtime_v3_real_seams import reader_assignment
    graph, physical, hosts, domains = compile_with_contract_costs(monkeypatch)
    sealed = make_sealed(physical)
    sealed = replace(sealed, **{name: replace(getattr(sealed, name), store_id='local') for name in
        ('logical_ref', 'physical_ref', 'code_pin_ref', 'identity_bridge_ref')})
    stored = []
    def put(chunks, *, max_bytes, media_type):
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        stored.append(raw)
        digest = sha256(raw).hexdigest()
        return ArtifactRef(digest, len(raw), 'local', digest, media_type)
    original_resources = ObservedResources()
    original_resources.state.runtime_revision = lambda: hosts[0].runtime_revision
    services = NS(resources=original_resources, hosts=hosts, bounds=physical.bounds,
        store=NS(put=put), journal_service=NS(request_bindings=lambda refs: RequestBindings({}, {}, {})),
        diagnostics=(), diagnostic_buffer_bytes=0, exchange_shared_min_bytes=1 << 20)
    class DriverFixture:
        _assignment = DataflowExecution._assignment
        _run_id = lambda self: 'run-1'
        _attempt = lambda self: 1
        _fence = lambda self: 'fence-1'
        _physical_restore_binding = lambda self: None
        _initial_work = lambda self, stage, partition: source_work(graph, physical)[1]
    ex = DriverFixture()
    ex._physical, ex._graph, ex._sealed, ex._bounds = physical, graph, sealed, physical.bounds
    ex._action, ex._policy = NS(action_id=graph.action_id), physical.policy
    ex.services = ex._services = services
    scope = runtime_scope_id(physical.plan_id, 1)
    ex._scheduler = NS(scope_id=scope)
    ex._source_access_domains = domains
    ex._phase_capture_cohort, ex._track_input_progress = (), False
    ex._fit = ex._native_limits = None
    stage, _ = source_work(graph, physical)
    try:
        assignment = reader_assignment(ex, services, stage)
        assert len(stored) == 1
        selected = physical.physical_compositions[assignment.physical_binding['composition_id']]
        assert tuple(s.stage_id for s in assignment.stages) == selected['stage_ids']
        owned = {occ for s in assignment.stages for occ in s.occurrences}
        assert all(split.source_id in owned for split in assignment.source_splits)
        assert assignment.physical_binding['grant_ref']['digest'] == sha256(stored[0]).hexdigest()
        assert ex._scheduler.scope_id == scope  # original driver was not mutated.
    finally:
        for scheduler in getattr(ex, '_reader_component_schedulers', ()):
            for lease in tuple(scheduler.leases.values()):
                scheduler.retire_worker(lease, deadline_ms=1000)
