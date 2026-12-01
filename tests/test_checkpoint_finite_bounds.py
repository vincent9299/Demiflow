"""Passive finite suffix bounds preserve the original material and phase boundary."""
from contextlib import contextmanager
from dataclasses import asdict, replace
import hashlib

import pytest

from demiflow.data.plan import CallableSpec, MapOp, RepartitionOp
from demiflow.execution.contracts import dataflow as d
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.worker.checkpoint_budget import (
    checkpoint_work_windows, work_snapshot_bounds, _closed_row_sizes,
)
from demiflow.execution.compiler_support.capabilities import checkpoint_capture_memory
from demiflow.execution.checkpoint.coordinator import checkpoint_storage_bound
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.resources.contracts import ResourceProfile


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def shape():
    """Real frozen DTOs with original compiler-generated operator facts."""
    policy, bounds = resolve_runtime_policy({}, dict(checkpoint_rows=2,
        max_row_bytes=4096, max_batch_bytes=4096, max_state_bytes=1024**2,
        max_control_bytes=1024**2, max_scratch_bytes=64 * 1024**2), provider='local')
    profile = ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 1024**2})
    ids = [digest(name) for name in ('source', 'repartition', 'map', 'terminal')]
    source = d.KernelSpec('range', None, {}, (), 'none', 'pure', 'cpu', profile, 4096, True)
    finite = compile_kernel_spec(RepartitionOp(num_blocks=1), program_ref=None, bounds=bounds)
    scalar = compile_kernel_spec(MapOp(callable=CallableSpec.create(lambda row: row)),
                                 program_ref=None, bounds=bounds)
    terminal = d.KernelSpec('take_all', None, {}, (d.InputPort('main', 'incremental', 'none', None),),
                           'none', 'pure', 'cpu', profile, 4096, False)
    nodes = tuple(d.GraphNode(occ, occ, kind, kernel, None, str(index))
        for index, (occ, kind, kernel) in enumerate(zip(ids,
            ('source', 'transform', 'transform', 'terminal'), (source, finite, scalar, terminal))))
    edges = tuple(d.GraphEdge(digest('edge'+str(i)), ids[i], 'main', ids[i+1], 'main') for i in range(3))
    graph = d.DataflowGraph('demiflow.dataflow_graph.v3', 'action', digest('graph'),
                           nodes, edges, (ids[-1],), (ids[0],))
    stages = tuple(d.StageSpec('stage'+str(i), (node.occurrence_id,), ('p0',), profile,
        1, 1, 1, 1024**2, 4096, 0, ()) for i, node in enumerate(nodes))
    exchanges = tuple(d.ExchangeSpec('channel'+str(i), edge.edge_id, ('p0',), ('p0',),
        'finite_sealed' if i < 2 else 'memory_incremental', 'forward', (),
        'scope'+str(i) if i < 2 else None, 0, 2, 8192, 1024**2 if i < 2 else 0,
        'run', 'original finite handoff') for i, edge in enumerate(edges))
    return graph, stages, dict(exchanges=exchanges, splits=(), policy=policy, bounds=bounds)


def test_only_material_consumer_suffix_owns_local_capture_and_new_memory():
    graph, stages, args = shape()
    windows = checkpoint_work_windows(graph, stages, **args)
    assert set(windows) == {'stage2', 'stage3'}
    assert windows['stage2'].ingress == {}  # No TransferBlock queue for a sealed input.
    assert windows['stage2'].admission_units == 4
    assert windows['stage3'].ingress[graph.edges[-1].edge_id].rows == 8
    proof = work_snapshot_bounds(graph, stages, **args)
    assert set(proof) == set(windows)
    assert proof['stage2'].gap_bytes == 0  # Retain original finite manifest, never copy it.
    assert proof['stage3'].gap_bytes > 0
    for stage in stages[:2]:
        memory = checkpoint_capture_memory(graph, stage, stages=stages, **args)
        assert memory.additional_bytes == 0
    assert checkpoint_storage_bound(graph, stages, **args) > 0


def test_unsealed_incremental_exit_of_whole_algorithm_is_not_an_implicit_material_boundary():
    graph, stages, args = shape()
    edge = args['exchanges'][1]
    args['exchanges'] = (args['exchanges'][0],
        replace(edge, mode='memory_incremental', scope_id=None, storage_bytes=0), args['exchanges'][2])
    assert checkpoint_work_windows(graph, stages, **args) is None
    assert checkpoint_storage_bound(graph, stages, **args) is None


def test_unproven_layout_and_algorithm_are_not_accepted_by_finite_mode_alone():
    graph, stages, args = shape()
    node = graph.nodes[1]
    for changes in ({'num_blocks': 2}, {'target_num_rows_per_block': 3}, {'keys': ['x'], 'shuffle': True}):
        kernel = replace(node.kernel, configuration={**d.thaw_json(node.kernel.configuration), **changes})
        changed = replace(graph, nodes=(graph.nodes[0], replace(node, kernel=kernel), *graph.nodes[2:]))
        assert checkpoint_work_windows(changed, stages, **args) is None


def test_original_material_size_and_credit_do_not_create_a_larger_consumer_window_or_copy():
    graph, stages, args = shape()
    windows = checkpoint_work_windows(graph, stages, **args)
    original = work_snapshot_bounds(graph, stages, **args)
    bigger = tuple(replace(spec, storage_bytes=32 * 1024**2, credit_rows=2048, credit_bytes=1024**2)
                   if spec.mode == 'finite_sealed' else spec for spec in args['exchanges'])
    assert checkpoint_work_windows(graph, stages, **{**args, 'exchanges': bigger}) == windows
    assert work_snapshot_bounds(graph, stages, **{**args, 'exchanges': bigger}) == original


def test_repartition_record_sidecar_and_finite_target_fit_the_actual_frame_bound():
    from demiflow.execution.contracts.record_codec import encode_frame, _encode_payload
    graph, stages, args = shape()
    bounds = args['bounds']
    payload = {'value': 'x' * 3000}
    size = len(_encode_payload(payload, max_bytes=bounds.max_row_bytes))
    record = d.Record(digest('record'), {'index': 2**63-1}, None, payload, size, 2**63-1,
                      block_partition=d.BlockPartition(graph.nodes[1].occurrence_id, 0, 1))
    limit, *_ = _closed_row_sizes(bounds=bounds, policy=args['policy'], block_partition=True,
                                 finite_target='p0')
    assert len(encode_frame(record, bounds, target='p0')) <= limit


def test_channel_snapshot_keeps_seal_identity_without_buffer_or_lease_copy():
    from demiflow.execution.exchange.dataflow_state import ChannelSetState, checkpoint_channel_template
    graph, stages, args = shape()
    spec = args['exchanges'][1]
    state = ChannelSetState((spec,), bounds=args['bounds'])
    ref = d.ArtifactRef(digest('seal'), 4096, 'run', digest('seal'), 'application/vnd.demiflow.seal.v3')
    state.set_seal(spec.channel_id, ref)
    raw = state.snapshot_document(spec.channel_id)
    raw.update(seal_ref=asdict(ref), buffer_segment=None,
               cut_id=digest('cut'), plan_revision=0)
    template = checkpoint_channel_template(spec, leases=0, finite_seal=raw['seal_ref'])
    assert len(document(raw)) <= len(document(template))
    assert template['buffer_segment'] is None and template['leases'] == []
    assert template['seal_ref'] == raw['seal_ref']


def test_finite_suffix_without_a_resident_incremental_peer_is_not_enabled():
    graph, stages, args = shape()
    last = args['exchanges'][-1]
    args['exchanges'] = (*args['exchanges'][:-1], replace(last, mode='durable_incremental', storage_bytes=1024**2))
    assert checkpoint_work_windows(graph, stages, **args) is None


@contextmanager
def prepared_finite(tmp_path, *, scratch=64 * 1024**2):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.action_driver.services import make_driver_services
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'run', limits=dict(checkpoint_rows=2,
                max_row_bytes=4096, max_batch_bytes=4096, max_state_bytes=1024**2,
                max_control_bytes=1024**2, max_scratch_bytes=scratch)) as run:
            dataset = data.range(16).repartition(1)
            request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                kind='take_all', arguments={'max_rows': 16, 'max_bytes': 65536})
            policy, bounds = resolve_runtime_policy({'fusion': False, 'max_active_workers': 1},
                                                    run.limits, provider='local')
            services = make_driver_services(request.action, policy=policy, bounds=bounds)
            execution = DataflowExecution(request, services=services)
            try:
                execution.prepare()
                yield execution._graph, execution._physical
            finally:
                execution.close()
            raise PreparationOnly()


def test_public_preparation_selects_existing_finite_handoff_without_changing_edge_modes(tmp_path):
    from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with prepared_finite(tmp_path) as (graph, plan):
        assert len(plan.stages) == 3
        assert all(spec.mode == 'finite_sealed' for spec in plan.exchanges)
        windows = checkpoint_work_windows(graph, plan.stages, exchanges=plan.exchanges,
            splits=plan.splits, policy=plan.policy, bounds=plan.bounds)
        terminal = next(stage for stage in plan.stages if set(stage.occurrences) & set(graph.terminals))
        assert set(windows) == {terminal.stage_id}
        assert windows[terminal.stage_id].admission_units == 4
        assert plan.checkpoint_storage_bytes is not None
        spools = sum(spec.storage_bytes for spec in plan.exchanges)
        assert plan.residency.required_spill_bytes == spools + plan.checkpoint_storage_bytes
        assert spools + plan.checkpoint_storage_bytes + checkpoint_business_minimum(bounds=plan.bounds) <= plan.bounds.max_spill_bytes
        # Forging the old full-spool quotas alongside the new P must fail the
        # original sealed-plan gate; both cannot claim the same run bytes.
        old = tuple(replace(spec, storage_bytes=plan.bounds.max_spill_bytes // 2) for spec in plan.exchanges)
        with pytest.raises(DataflowError, match='spill decomposition'):
            validate_physical_dataflow(graph, replace(plan, exchanges=old))


def test_too_small_remaining_finite_frame_rolls_back_all_optional_spill_configuration(tmp_path):
    from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
    from demiflow.execution.storage.segments import record_tail_storage_bound
    with prepared_finite(tmp_path / 'reference') as (_, plan):
        scratch = (plan.checkpoint_storage_bytes + checkpoint_business_minimum(bounds=plan.bounds)
                   + record_tail_storage_bound(bounds=plan.bounds))
    with prepared_finite(tmp_path / 'narrow', scratch=scratch) as (graph, plan):
        candidate = checkpoint_storage_bound(graph, plan.stages, exchanges=plan.exchanges,
            splits=plan.splits, policy=plan.policy, bounds=plan.bounds)
        assert candidate is not None
        ordinary = scratch - candidate - checkpoint_business_minimum(bounds=plan.bounds)
        assert 0 < ordinary // len(plan.exchanges) < record_tail_storage_bound(bounds=plan.bounds)
        assert plan.checkpoint_storage_bytes is None
        assert sum(spec.storage_bytes for spec in plan.exchanges) > ordinary
        assert plan.residency.required_spill_bytes == sum(spec.storage_bytes for spec in plan.exchanges)


def test_multiple_repartition_blocks_do_not_receive_a_single_forest_publication_bound():
    from demiflow.execution.outputs.sinks import publication_storage_bound
    graph, stages, args = shape()
    one = publication_storage_bound(graph, stages, bounds=args['bounds'])
    original = graph.nodes[1]
    many = replace(original, kernel=replace(original.kernel,
        configuration={**d.thaw_json(original.kernel.configuration), 'num_blocks': 2}))
    changed = replace(graph, nodes=(graph.nodes[0], many, *graph.nodes[2:]))
    assert publication_storage_bound(changed, stages, bounds=args['bounds']) > one
