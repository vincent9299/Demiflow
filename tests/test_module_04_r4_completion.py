"""R4 / completion sealing, CONTRACT-DECISIONS-POST-REVIEW-20261204#r4.

Only the named09/16/03 cost providers are contract doubles. Actual04 lowering,
selection, workspace fitting, concurrent peaks, sealing and revalidation run.
The v5 member envelope includes the bounded origins/demand_edges table inside
work_satisfactions. These tests prove consumption, not authentic R4 execution,
16's encoding algorithm, source authority, or save/ACK/cold recovery.
"""
from dataclasses import replace
from types import MappingProxyType, SimpleNamespace
import asyncio

import pytest

from demiflow.execution.contracts.completion_bounds import CompletionFormatBound, CompletionMemberLimit
from demiflow.execution.contracts.dataflow import ArtifactRef, HostDescriptor
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.planning.dataflow_place import (
    compile_physical_dataflow, validate_physical_dataflow, validate_whole_completion_bounds,
    completion_peak_bytes,
)

V5 = 'demiflow.work_completion.v5'
MiB = 1 << 20


@pytest.fixture
def owners(monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.contracts import completion_bounds
    from demiflow.execution.action_driver import control_residency
    # Complete test member envelope: R4 origins/demand edges are part of this
    # same work_satisfactions member, not a new top-level fee or private table.
    fields = ('sources', 'operator_states', 'channels', 'buffers', 'effects',
              'sinks', 'boundary_ref', 'source_window_usage')
    limits = MappingProxyType({**{key: CompletionMemberLimit(1 if key == 'boundary_ref' else 8, 1024, 16) for key in fields},
                              'work_satisfactions': CompletionMemberLimit(2, 4096, 64)})
    state = SimpleNamespace(limits=limits, whole=CompletionFormatBound(96<<10, MiB, 3*MiB//2, 2*MiB),
        chunk=CompletionFormatBound(128<<10, MiB, 2*MiB, 3*MiB), retained=MiB,
        queries=[], formats=[], chunks=[], error=None)

    def members(graph, physical, *, stage, work):
        assert stage in physical.stages and work.stage_id == stage.stage_id
        assert work.partition_id in stage.partitions and work.chunk is None
        assert graph.dag_id == physical.dag_id
        state.queries.append((graph, physical, stage, work, state.limits))
        return state.limits

    def format_bound(limits, *, schema):
        # A v4 request must fail, never quietly receive the new v5 test proof.
        assert schema == V5
        assert limits is state.limits  # No member dropping/copying in04.
        state.formats.append((limits, schema))
        if state.error is not None:
            raise state.error
        if limits is None or any(value is None for value in limits.values()):
            return None
        if state.whole is not None:
            assert sum(value.count * value.encoded_bytes for value in limits.values()) < state.whole.encoded_bytes
        return state.whole

    def chunk_bound(graph, physical, *, stage):
        assert stage in physical.stages and graph.dag_id == physical.dag_id
        assert any(set(stage.occurrences) & set(cp.occurrences) for cp in physical.chunk_policies.values())
        state.chunks.append((graph, physical, stage))
        if state.error is not None:
            raise state.error
        return state.chunk

    monkeypatch.setattr(checkpoint_budget, 'work_completion_member_limits', members)
    monkeypatch.setattr(completion_bounds, 'work_completion_format_bound', format_bound)
    monkeypatch.setattr(checkpoint_budget, 'chunk_completion_bound', chunk_bound, raising=False)
    monkeypatch.setattr(checkpoint_budget, 'physical_instance_overhead', lambda *a, **k:
        MappingProxyType({'control_bytes': 65536, 'loading_bytes': 65536}))
    monkeypatch.setattr(control_residency, 'driver_control_retained_bound', lambda *a, **k: state.retained)
    return state


def original_whole():
    from demiflow.data.plan import LogicalPlan, LimitOp
    from demiflow.data.sources import RangeSource
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
    from test_module_04_contract_fixtures import lower_staged_action as lower_action
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    policy, bounds = resolve_runtime_policy({'worker_mode': 'thread', 'fusion': False,
        'max_active_workers': 4, 'max_replicas': 1}, {'memory_bytes': 128*MiB,
        'max_control_bytes': 16*MiB, 'max_state_bytes': MiB,
        'max_row_bytes': 128, 'max_batch_bytes': 4096}, provider='local')
    source = RangeSource(8)
    action = CompileAction(kind='run', source=source, plan=LogicalPlan((LimitOp(4), LimitOp(3))),
                           action_id='r4-two-hop', arguments={})
    graph = lower_action(action, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=action, store=None, bounds=bounds,
                               source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, source, target_partitions=1, bounds=bounds, required_domain='local')
    hosts = (HostDescriptor('host', 'local', 'test', ('local',),
        {'cpu': 64, 'memory_bytes': bounds.max_resident_bytes}, ('process',), source_domains=('local',)),)
    args = dict(hosts=hosts, source_domains={graph.sources[0]: 'local'}, bounds=bounds, policy=policy,
        constants_ref=constants(graph),
        execution=ExecutionConfig(worker_mode='thread'), _operator_checkpoints=False)
    return graph, (snapshot,), splits, args


def compile_whole():
    graph, snapshots, splits, args = original_whole()
    return graph, compile_physical_dataflow(graph, snapshots, splits, **args), (snapshots, splits, args)


def test_public_compile_seals_v5_full_peaks_and_original_members(owners):
    graph, physical, (sources, splits, args) = compile_whole()
    assert len(physical.stages) == 4  # source -> Limit -> Limit -> run; no forced fusion.
    assert physical.bounds is args['bounds'] and physical.sources == sources and physical.splits == splits
    assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges)
    # Independent encode/decode coexistence, not final wire or decoded size.
    assert physical.control_layout['completion_peak_bytes'] == 4 * owners.whole.decode_peak_bytes
    assert physical.control_layout['control_retained_bytes'] == owners.retained
    assert owners.formats and {schema for _, schema in owners.formats} == {V5}
    assert all(value is owners.limits for value, _ in owners.formats)
    validate_physical_dataflow(graph, physical)
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    cold = decode_wire(encode_wire(physical, type_name='PhysicalDataflow', bounds=physical.bounds),
                       type_name='PhysicalDataflow', bounds=physical.bounds)
    validate_physical_dataflow(graph, cold)
    assert cold == physical
    assert compile_physical_dataflow(graph, sources, splits, **args) == physical


@pytest.mark.parametrize('missing', ['all', 'work_satisfactions', 'format'])
def test_unknown_r4_members_or_format_never_authorize_whole(missing, owners):
    if missing == 'all':
        owners.limits = None
    elif missing == 'format':
        owners.whole = None
    else:
        owners.limits = MappingProxyType({**owners.limits, missing: None})
    with pytest.raises(DataflowError, match='complete completion format proof') as error:
        compile_whole()
    assert error.value.code == 'UNSUPPORTED_CAPABILITY'


@pytest.mark.parametrize('boundary', ['encoded', 'workspace'])
def test_v5_original_member_and_work_windows_are_exact(boundary, owners):
    graph, physical, _ = compile_whole()
    validate_whole_completion_bounds(graph, physical, execution=ExecutionConfig(worker_mode='thread'))
    if boundary == 'encoded':
        physical = replace(physical, bounds=replace(physical.bounds,
            max_state_bytes=owners.whole.encoded_bytes))
    else:
        # Inspect the original completion guard on a tentative window, not a
        # forged executable plan carrying stale composition witnesses.
        physical = replace(physical, schema='demiflow.physical_dataflow.v8',
            physical_compositions=None, control_layout=None, stages=tuple(replace(stage,
            work_buffer_bytes=owners.whole.peak_bytes,
            resident_bytes=stage.instance_resident_bytes + owners.whole.peak_bytes) for stage in physical.stages))
    validate_whole_completion_bounds(graph, physical, execution=ExecutionConfig(worker_mode='thread'))
    if boundary == 'encoded':
        too_small = replace(physical, bounds=replace(physical.bounds,
            max_state_bytes=owners.whole.encoded_bytes - 1))
    else:
        too_small = replace(physical, stages=tuple(replace(stage,
            work_buffer_bytes=owners.whole.peak_bytes - 1,
            resident_bytes=stage.instance_resident_bytes + owners.whole.peak_bytes - 1) for stage in physical.stages))
    with pytest.raises(DataflowError, match='original control or work workspace'):
        validate_whole_completion_bounds(graph, too_small, execution=ExecutionConfig(worker_mode='thread'))


def test_replay_recomputes_new_proof_and_confirmed_results_remain_read_only(owners):
    graph, physical, _ = compile_whole()
    owners.whole = replace(owners.whole, decode_peak_bytes=owners.whole.decode_peak_bytes + 1)
    with pytest.raises(DataflowError, match='sealed owner proofs'):
        validate_physical_dataflow(graph, physical)
    owners.error = AssertionError('Confirmed result read queried execution proof')
    validate_physical_dataflow(graph, physical, purpose='confirmed_results')


@pytest.mark.parametrize('error_type', [TimeoutError, asyncio.CancelledError])
def test_owner_failure_is_not_retried_as_v4_or_cached(error_type, owners):
    owners.error = error_type('proof interrupted')
    with pytest.raises(error_type):
        compile_whole()
    assert {schema for _, schema in owners.formats} == {V5}
    owners.error = None
    graph, physical, _ = compile_whole()
    validate_physical_dataflow(graph, physical)


def test_chunk_and_original_whole_reader_are_both_sealed(owners):
    from test_module_04_multidomain_delivery import original_domains
    from demiflow.planning.dataflow_control import seal_execution_proofs
    graph, _, original, hosts, domains, _ = original_domains((8,), opaque_tail=False)
    physical = seal_execution_proofs(graph, original, execution=ExecutionConfig(worker_mode='thread'),
        hosts=hosts, source_domains=domains, node_groups={})
    assert physical.bounds == original.bounds and physical.splits == original.splits
    assert set(physical.chunk_policies) == set(original.chunk_policies)
    for domain, actual in physical.chunk_policies.items():
        prior = original.chunk_policies[domain]
        # Composition fitting may reduce the original finite pending window;
        # it must preserve every domain, source, row and byte-bound field.
        assert 0 < actual.max_pending_chunks <= prior.max_pending_chunks
        assert replace(actual, max_pending_chunks=prior.max_pending_chunks) == prior
    assert owners.chunks and any(set(stage.occurrences) & set(graph.sources)
        for _, _, stage, _, _ in owners.queries)
    assert physical.control_layout['completion_peak_bytes'] == completion_peak_bytes(graph, physical)
    assert physical.control_layout['completion_peak_bytes'] > owners.chunk.peak_bytes
    validate_physical_dataflow(graph, physical)
    #09's full chunk proof is the original complete format, not capture H.
    owners.chunk = None
    with pytest.raises(DataflowError, match='Chunk work lacks'):
        validate_physical_dataflow(graph, physical)


@pytest.mark.parametrize('peak', ['encode_peak_bytes', 'decode_peak_bytes'])
def test_chunk_checks_both_processing_peaks_at_exact_work_boundary(peak, owners):
    from test_module_04_multidomain_delivery import original_domains
    graph, _, physical, _, _, _ = original_domains((8,), opaque_tail=False)
    window = min(stage.work_buffer_bytes for stage in physical.stages
                 if not set(stage.occurrences) & set(graph.sources))
    owners.chunk = replace(owners.chunk, **{peak: window})
    assert completion_peak_bytes(graph, physical) >= window
    owners.chunk = replace(owners.chunk, **{peak: window + 1})
    with pytest.raises(DataflowError, match='Chunk completion exceeds'):
        completion_peak_bytes(graph, physical)


def test_v5_total_control_boundary_includes_original_retained_cost(owners):
    from demiflow.execution.scheduler.driver_control import control_budget_layout
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    graph, original, _ = compile_whole()
    layout = original.control_layout
    args = {key: layout[key] for key in ('raw_window_bytes', 'operation_bytes',
        'completion_peak_bytes', 'control_retained_bytes')}
    low, high = 1, layout['capacity_bytes']
    while low < high:
        mid = (low + high) // 2
        try:
            control_budget_layout(capacity_bytes=mid, **args)
            high = mid
        except DataflowError as error:
            assert error.code == 'RESOURCE_INFEASIBLE'
            low = mid + 1

    def candidate(control):
        bounds = replace(original.bounds, max_control_bytes=control)
        reserved = PublicationReservation(graph, original.stages, bounds)
        return replace(original, schema='demiflow.physical_dataflow.v8',
            control_layout=None, physical_compositions=None, bounds=bounds,
            residency=replace(original.residency, control_reserved_bytes=reserved.maximum))

    validate_whole_completion_bounds(graph, candidate(low), execution=ExecutionConfig(worker_mode='thread'))
    with pytest.raises(DataflowError, match='Original control reservation'):
        validate_whole_completion_bounds(graph, candidate(low - 1), execution=ExecutionConfig(worker_mode='thread'))
    assert original.bounds.max_control_bytes == 16*MiB

from test_module_04_contract_fixtures import constants
