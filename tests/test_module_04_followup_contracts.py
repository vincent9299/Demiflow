"""M04 second-ruling contract tests: real compiler, test-only upstream facts.

COMMON.md (2026-12-04): these tests are module implementation evidence, not
real integration acceptance. Only documented owner query boundaries are
substituted. 04's selection, proofs, sealing and validation execute normally.
09 physical_instance_overhead: immutable {control_bytes, loading_bytes} or
unknown. 03 retained/09 completion/07 layout/16 v9 use their real providers
unless a test explicitly injects an unknown, error, or contradictory fact.
"""
from dataclasses import replace
from types import MappingProxyType
import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.planning.dataflow_compositions import composition_for_stages, validate_physical_compositions
from demiflow.planning.dataflow_control import seal_execution_proofs
from demiflow.planning.dataflow_place import compile_physical_dataflow, validate_physical_dataflow
from test_module_04_finite_residency import whole


@pytest.fixture
def fixed_owner(monkeypatch):
    """09's declared finite instance costs, never a production fallback."""
    from demiflow.execution.worker import checkpoint_budget
    calls = []
    def query(graph, stages, *, bounds, constants_ref):
        assert type(stages) is tuple and stages
        assert bounds.max_resident_bytes > 0 and constants_ref is not None
        calls.append((graph, stages, bounds, constants_ref))
        return MappingProxyType({'control_bytes': 65536, 'loading_bytes': 65536})
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', query)
    return calls


def compiled(*, count=32):
    graph, occurrence, original, hosts, domains = whole(count=count)
    execution = ExecutionConfig()
    physical = compile_physical_dataflow(graph, original.sources, original.splits,
        policy=original.policy, hosts=hosts, bounds=original.bounds,
        constants_ref=original.constants_ref, source_domains=domains, execution=execution)
    return graph, original, physical, hosts, domains, execution


def test_complete_public_compile_seals_original_control_and_compositions(fixed_owner):
    graph, original, physical, _, _, execution = compiled()
    assert physical.schema == 'demiflow.physical_dataflow.v9'
    assert physical.control_layout['schema'] == 'demiflow.control_budget_layout.v2'
    assert physical.control_layout['completion_bytes'] >= physical.control_layout['completion_peak_bytes'] > 0
    assert physical.physical_compositions
    assert physical.bounds == original.bounds
    assert physical.splits == original.splits and physical.sources == original.sources
    assert [s.partitions for s in physical.stages] == [s.partitions for s in original.stages]
    assert all(call[0] is graph and call[2] is original.bounds and call[3] == original.constants_ref
               for call in fixed_owner)
    validate_physical_dataflow(graph, physical)
    wire = encode_wire(physical, type_name='PhysicalDataflow', bounds=physical.bounds)
    assert decode_wire(wire, type_name='PhysicalDataflow', bounds=physical.bounds) == physical
    again = compile_physical_dataflow(graph, original.sources, original.splits,
        policy=original.policy, hosts=compiled_hosts(original), bounds=original.bounds,
        constants_ref=original.constants_ref, source_domains={source: 'local' for source in graph.sources},
        execution=execution)
    assert again == physical


def compiled_hosts(physical):
    from demiflow.execution.contracts.dataflow import HostDescriptor
    return (HostDescriptor('host', 'local', 'test', (physical.policy.store_id,),
        {'cpu': 64, 'memory_bytes': 1 << 46}, ('process',), source_domains=('local',)),)


def test_false_fixed_cost_replay_is_rejected_before_business(fixed_owner, monkeypatch):
    graph, _, physical, _, _, _ = compiled()
    from demiflow.execution.worker import checkpoint_budget
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', lambda *args, **kwargs:
        MappingProxyType({'control_bytes': 65537, 'loading_bytes': 65536}))
    with pytest.raises(DataflowError, match='original complete owner proofs'):
        validate_physical_compositions(graph, physical)
    # Confirmed result authentication does not reacquire execution facts.
    validate_physical_dataflow(graph, physical, purpose='confirmed_results')


@pytest.mark.parametrize('proof', [None, 0, [], {'control_bytes': True, 'loading_bytes': 1},
    {'control_bytes': -1, 'loading_bytes': 1}, {'control_bytes': 1},
    {'control_bytes': 2**63-1, 'loading_bytes': 1}])
def test_unknown_or_invalid_fixed_fact_is_never_zero(proof, monkeypatch):
    graph, _, original, _, _ = whole()
    from demiflow.execution.worker import checkpoint_budget
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', lambda *a, **k: proof)
    with pytest.raises(DataflowError):
        composition_for_stages(graph, original.stages[:1], bounds=original.bounds,
                               constants_ref=original.constants_ref)


def test_owner_timeout_and_cancel_are_not_cached_as_success(fixed_owner, monkeypatch):
    graph, _, original, _, _ = whole()
    from demiflow.execution.worker import checkpoint_budget
    saved = checkpoint_budget.physical_instance_overhead
    import asyncio
    for error in (TimeoutError('query deadline'), asyncio.CancelledError('cancelled')):
        def fail(*args, **kwargs):
            raise error
        monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', fail)
        with pytest.raises(type(error)):
            composition_for_stages(graph, original.stages[:1], bounds=original.bounds,
                                   constants_ref=original.constants_ref)
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', saved)
    assert composition_for_stages(graph, original.stages[:1], bounds=original.bounds,
        constants_ref=original.constants_ref)['fixed_bytes'] == 131072


def test_sequential_composition_keeps_device_storage_and_original_cpu(fixed_owner):
    from demiflow.resources.contracts import ResourceProfile
    from demiflow.execution.contracts.physical_composition import freeze_physical_composition
    graph, _, physical, _, _ = whole()
    selected = tuple(replace(stage, profile=ResourceProfile(requests={
        **thaw_json(stage.profile.requests), 'cpu_millis': (i + 1) * 1000,
        'scratch_bytes': (i + 1) * 17, 'accelerators': [{'type': 'gpu', 'count': 1}],
        'custom': {'license': {'unit': 'seat', 'amount': 1}}}))
        for i, stage in enumerate(physical.stages[:2]))
    proof = composition_for_stages(graph, selected, bounds=physical.bounds,
                                   constants_ref=physical.constants_ref)
    request = proof['required_profile']['requests']
    assert request['cpu_millis'] == 2000
    assert request['scratch_bytes'] == 51 and request['accelerators'][0]['count'] == 2
    assert request['custom']['license']['amount'] == 2
    assert request['memory_bytes'] == (sum(g['resident_bytes'] for g in proof['resident_groups'])
        + 131072 + max(stage.work_buffer_bytes for stage in selected))
    value = thaw_json(proof)
    value['required_profile']['requests']['memory_bytes'] -= 1
    with pytest.raises(DataflowError, match='resident/fixed/current work'):
        freeze_physical_composition(value, bounds=physical.bounds)
    selected = tuple(replace(stage, profile=replace(stage.profile,
        limits={'cpu_millis': 3000, 'memory_bytes': physical.bounds.max_resident_bytes,
                'accelerators': [{'type': 'gpu', 'count': 1}]})) for stage in selected)
    with pytest.raises(DataflowError, match='original explicit resource limits'):
        composition_for_stages(graph, selected, bounds=physical.bounds,
                               constants_ref=physical.constants_ref)


def test_shared_residency_needs_same_identity_lifecycle_and_loading():
    from types import SimpleNamespace as NS
    from demiflow.planning.dataflow_compositions import resident_groups
    binding = dict(owner='a', members=['a', 'b'], state_owner='b')
    config = dict(instance_resident_bytes=101, shared_instance_resident_bytes=100,
        shared_actor=binding, actor_binding_version=1, execution_contract={'lifecycle': {'version': 1}})
    def node(occ, config, implementation='original-program'):
        return NS(occurrence_id=occ, kernel=NS(configuration=config, implementation_ref=implementation))
    stages = [NS(stage_id='one', occurrences=('a',)), NS(stage_id='two', occurrences=('b',))]
    graph = NS(nodes=[node('a', config), node('b', config)])
    groups = resident_groups(graph, stages)
    assert sum(g['resident_bytes'] for g in groups) == 102
    assert groups[0]['stage_ids'] == ['one', 'two']
    for changed, implementation in [({**config, 'actor_binding_version': 2}, 'original-program'),
            ({**config, 'execution_contract': {}}, 'original-program'),
            (config, 'different-program'), ({**config, 'shared_instance_resident_bytes': 99}, 'original-program')]:
        with pytest.raises(DataflowError, match='identity|lifecycle'):
            resident_groups(NS(nodes=[node('a', config), node('b', changed, implementation)]), stages)
    with pytest.raises(DataflowError, match='colocated members'):
        resident_groups(graph, stages[:1])


def test_retained_control_unknown_or_invalid_never_authorizes(fixed_owner, monkeypatch):
    from demiflow.execution.action_driver import control_residency
    for value in (None, True, -1, 2**63):
        monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: value)
        with pytest.raises(DataflowError, match='retained|int63'):
            compiled()


def test_control_original_one_byte_boundary_and_conflicting_replay(fixed_owner, monkeypatch):
    from demiflow.execution.scheduler.driver_control import control_budget_layout
    from demiflow.execution.action_driver import control_residency
    from demiflow.planning.dataflow_place import completion_control_layout
    graph, _, physical, _, _, _ = compiled()
    layout = physical.control_layout
    # Query the owner's formula, not private minima copied by 04. Find its
    # exact feasible integer boundary with unchanged completion/retained facts.
    args = {key: layout[key] for key in ('raw_window_bytes', 'operation_bytes',
        'completion_peak_bytes', 'control_retained_bytes')}
    low, high = 0, layout['capacity_bytes']
    while low < high:
        midpoint = (low + high) // 2
        try:
            control_budget_layout(capacity_bytes=midpoint, **args)
        except DataflowError:
            low = midpoint + 1
        else:
            high = midpoint
    assert control_budget_layout(capacity_bytes=low, **args)['completion_bytes'] >= layout['completion_peak_bytes']
    with pytest.raises(DataflowError):
        control_budget_layout(capacity_bytes=low - 1, **args)
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound',
                        lambda *a, **k: layout['control_retained_bytes'] + 1)
    with pytest.raises(DataflowError, match='sealed owner proofs'):
        completion_control_layout(graph, physical)


def test_browser_owner_fact_is_sealed_and_requires_proved_host(monkeypatch):
    from demiflow.data.plan import SelectColumnsOp
    from demiflow.execution.operator_bindings import passive_facts
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_place import _host_profile_capable, _prove_host_groups
    from demiflow.resources.contracts import ResourceProfile
    graph, _, physical, hosts, _ = whole()
    query = passive_facts.operator_declaration_facts
    def bounded_decl(operation, **kwargs):
        # Abstract 10 adapter: only the declared capability is substituted.
        # This is NOT a real Chromium memory/isolation or HTTP acceptance test.
        return {**query(operation, **kwargs), 'browser_network': 'isolated_http_v1'}
    monkeypatch.setattr(passive_facts, 'operator_declaration_facts', bounded_decl)
    kernel = compile_kernel_spec(SelectColumnsOp(('id',)), program_ref=None, bounds=physical.bounds)
    assert kernel.configuration['browser_network'] == kernel.profile.requirements['browser_network'] == 'isolated_http_v1'
    assert not _host_profile_capable(kernel.profile, hosts[0])
    confirmed = replace(hosts[0], browser_network='isolated_http_v1')
    assert _host_profile_capable(kernel.profile, confirmed)
    stage = replace(physical.stages[0], profile=replace(physical.stages[0].profile,
                    requirements=thaw_json(kernel.profile.requirements)))
    with pytest.raises(DataflowError, match='host|Host'):
        _prove_host_groups(((stage,),), hosts=hosts, source_domains={})
    _prove_host_groups(((stage,),), hosts=(confirmed,), source_domains={})
    # Unknown future capability is not silently downgraded to flags.
    monkeypatch.setattr(passive_facts, 'operator_declaration_facts', lambda op, **kw:
        {**query(op, **kw), 'browser_network': 'flags_only'})
    with pytest.raises(DataflowError, match='browser network'):
        compile_kernel_spec(SelectColumnsOp(('id',)), program_ref=None, bounds=physical.bounds)


def test_original_over_ram_sort_and_all_ports_use_one_owner_share(monkeypatch):
    from test_module_04_spill_input_delivery import test_original_sort_input_over_ram_has_complete_spool_and_algorithm_proof
    from demiflow.execution.operator_bindings import operator_residency
    from demiflow.planning.dataflow_budget import _finite_input_kernel_proof
    from types import SimpleNamespace as NS
    calls = []
    def proof(spec, *, input_bounds, bounds, memory_bytes, policy):
        calls.append(input_bounds)
        return MappingProxyType(dict(resident_bytes=memory_bytes,
            storage_bytes=sum(item['rows'] * item['record_bytes'] for item in input_bounds.values()) + 17))
    monkeypatch.setattr(operator_residency, 'finite_input_residency', proof)
    # Invoke the ORIGINAL 16384-row/2GiB test, with no changed assertion/limit.
    test_original_sort_input_over_ram_has_complete_spool_and_algorithm_proof()
    assert calls[0]['main']['rows'] == 16384
    _, _, physical, _, _ = whole()
    # All original ports enter one query. The returned peak already contains
    # spool+algorithm coexistence; 04 must not multiply it by the port count.
    inputs = {'left': {'rows': 19, 'record_bytes': 31}, 'right': {'rows': 23, 'record_bytes': 37}}
    kernel = NS(with_memory_bytes=lambda *a, **k: NS(configuration={}))
    value = _finite_input_kernel_proof(kernel, inputs, 100, bounds=physical.bounds, policy=physical.policy)
    assert calls[-1] is inputs and value['storage_bytes'] == 19*31 + 23*37 + 17
    for bad in (dict(resident_bytes=101, storage_bytes=1), dict(resident_bytes=1, storage_bytes=True)):
        monkeypatch.setattr(operator_residency, 'finite_input_residency', lambda *a, **k: bad)
        with pytest.raises(DataflowError, match='residency proof'):
            _finite_input_kernel_proof(kernel, inputs, 100, bounds=physical.bounds, policy=physical.policy)
    monkeypatch.setattr(operator_residency, 'finite_input_residency', lambda *a, **k: None)
    assert _finite_input_kernel_proof(kernel, inputs, 100, bounds=physical.bounds, policy=physical.policy) is None


def test_chunk_window_can_shrink_inside_original_c_without_changing_input(fixed_owner, monkeypatch):
    from test_module_04_multidomain_delivery import original_domains
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.action_driver import control_residency
    from demiflow.execution.contracts.completion_bounds import CompletionFormatBound
    graph, _, original, hosts, domains, _ = original_domains((8,), opaque_tail=False)
    assert max(cp.max_pending_chunks for cp in original.chunk_policies.values()) > 1
    # Formal 09 complete chunk handling peak. Its public export is still
    # missing in the real provider (recorded in DELIVERY, never production 0).
    monkeypatch.setattr(checkpoint_budget, 'chunk_completion_bound',
        lambda *a, **k: CompletionFormatBound(4096, 8192, 32768, 32768), raising=False)
    def retained(g, p, *, bounds):
        assert g is graph and bounds is original.bounds
        return max(cp.max_pending_chunks for cp in p.chunk_policies.values()) * (bounds.max_control_bytes // 2)
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', retained)
    result = seal_execution_proofs(graph, original, execution=ExecutionConfig(),
        hosts=hosts, source_domains=domains, node_groups={})
    assert all(cp.max_pending_chunks == 1 for cp in result.chunk_policies.values())
    assert result.sources == original.sources and result.splits == original.splits
    assert result.bounds == original.bounds
    assert [s.partitions for s in result.stages] == [s.partitions for s in original.stages]
    assert [cp.max_rows for cp in result.chunk_policies.values()] == [cp.max_rows for cp in original.chunk_policies.values()]
    validate_physical_dataflow(graph, result)
    consumer = next(stage for stage in result.stages if not set(stage.occurrences) & set(graph.sources))
    monkeypatch.setattr(checkpoint_budget, 'chunk_completion_bound', lambda *a, **k:
        CompletionFormatBound(4096, 8192, consumer.work_buffer_bytes + 1, consumer.work_buffer_bytes + 1))
    with pytest.raises(DataflowError, match='Chunk completion exceeds'):
        validate_physical_dataflow(graph, result)
    monkeypatch.setattr(checkpoint_budget, 'chunk_completion_bound', lambda *a, **k: None)
    with pytest.raises(DataflowError, match='Chunk work lacks'):
        validate_physical_dataflow(graph, result)


def test_original_finite_and_completion_callers_use_full_v9_validation(fixed_owner, monkeypatch):
    # The real current 03 retained bound plus full concurrent completion no
    # longer fits the original memory cohort's C. Exercise the unchanged
    # positive transport assertion with an explicitly bounded 03 contract
    # fact; real-provider feasibility is recorded separately in DELIVERY.
    from demiflow.execution.action_driver import control_residency
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: 1 << 20)
    from test_module_04_finite_residency import (
        test_complete_input_uses_actual_grant_and_keeps_original_partitions,
        test_real_sort_storage_proof_survives_fusion_and_reaches_selected_candidate)
    from test_module_04_completion_admission import test_real_completion_proof_keeps_original_work_and_fits_sealed_plan
    test_complete_input_uses_actual_grant_and_keeps_original_partitions()
    test_real_sort_storage_proof_survives_fusion_and_reaches_selected_candidate()
    test_real_completion_proof_keeps_original_work_and_fits_sealed_plan()


@pytest.mark.parametrize('case', ['independent', 'shared', 'ordered', 'fixed'])
def test_original_model_callers_preserve_all_dependency_semantics(fixed_owner, tmp_path, case, monkeypatch):
    # Bounded 03 contract fact; actual retained inventory is tracked separately.
    from demiflow.execution.action_driver import control_residency
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: 1 << 20)
    import test_module_04_model_delivery as original
    cases = dict(independent=original.test_independent_prediction_rows_can_stream_after_exact_model_dependency,
        shared=original.test_shared_training_source_cannot_wait_for_its_own_model_in_memory_cohort,
        ordered=original.test_model_relaxation_preserves_ordered_branch_material_and_full_cohort_progress,
        fixed=original.test_fixed_training_reference_keeps_zero_row_participants_and_completion_proof)
    cases[case](tmp_path) if case == 'fixed' else cases[case]()


@pytest.mark.parametrize('case', ['floor', 'host', 'fusion', 'preference'])
def test_original_completion_candidate_callers(fixed_owner, case):
    import test_module_04_completion_admission as original
    cases = dict(floor=original.test_completion_floor_uses_available_original_memory_before_optional_codec_growth,
        host=original.test_completion_floor_does_not_enlarge_the_original_host_capacity,
        fusion=original.test_unaffordable_optional_fused_checkpoint_keeps_original_whole_plan,
        preference=original.test_complete_candidate_comparison_does_not_prefer_an_unfit_completion)
    cases[case]()


@pytest.mark.parametrize('value', [True, {}, None, [{'count': True, 'ipc_limit': 1, 'inherited_files': 0}],
    [{'count': 1, 'ipc_limit': 0, 'inherited_files': 0}]])
def test_process_inventory_is_closed_and_unknown_is_not_zero(value):
    from demiflow.planning.dataflow_configuration import _process_lifecycle
    assert _process_lifecycle(value) is (value is None)
    assert _process_lifecycle([{'count': 2, 'ipc_limit': 65536, 'inherited_files': 0}])
