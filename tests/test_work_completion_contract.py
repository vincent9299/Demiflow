"""Finished work evidence is immutable and cannot impersonate another work/cut."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, SourceCursor, WorkCompletion, CutRequest, CutContribution, PartitionWork
from demiflow.execution.contracts.dataflow_codec import (
    compute_participant_id, compute_whole_work_id, decode_wire, encode_wire,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_x import make_bounds


def make_graph(action_id):
    """A builtins-only structural fixture, sealed by the real module 06 writer."""
    from test_runtime_v3_d import make_graph as original
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
    from demiflow.execution.contracts.dataflow import InputPort
    graph = original(action_id)
    kinds = (('source', 'items'), ('transform', 'RepartitionOp'), ('terminal', 'take_all'))
    graph = replace(graph, nodes=tuple(replace(node, kind=kind, kernel=replace(node.kernel, kind=kernel, inputs=(() if kind=='source' else (InputPort('in','incremental','none',None),))))
                                     for node, (kind, kernel) in zip(graph.nodes, kinds)))
    return replace(graph, dag_id=compute_graph_digest(graph))


def fixture_exchanges(graph, stages, policy):
    from demiflow.execution.contracts.dataflow import ExchangeSpec
    from demiflow.execution.contracts.recovery_contract import identity
    owners={occ:stage for stage in stages for occ in stage.occurrences}
    return tuple(ExchangeSpec(identity(['fixture-edge',edge.edge_id]),edge.edge_id,
        owners[edge.producer].partitions,owners[edge.consumer].partitions,
        'memory_incremental','forward',(),None,0,1,1024,0,policy.store_id,'original fixture input')
        for edge in graph.edges)


def make_physical(action_id, graph, store, **kwargs):
    """Preserve the original limits while completing the sealed source/edge table."""
    from test_runtime_v3_d import make_physical as fixture
    from demiflow.execution.contracts.dataflow import SourceSnapshot
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    value = fixture(action_id, graph, store, **kwargs)
    sources = tuple(SourceSnapshot(key,'items',{'count':int(bool(kwargs.get('with_sources')))},True,'seek',None)
                    for key in graph.sources)
    splits = tuple(replace(split,source_id=graph.sources[0]) for split in value.splits)
    value=replace(value,schema='demiflow.physical_dataflow.v5',sources=sources,splits=splits,
        exchanges=fixture_exchanges(graph,value.stages,value.policy),
        residency=replace(value.residency,simultaneous_groups=tuple((s.stage_id,) for s in value.stages)))
    return replace(value, plan_id=compute_physical_digest(value))


def stage_fixture_graph(action, graph, physical, store):
    """Use real program staging for original empty/finite structural sources."""
    from demiflow.data.sources import ItemsSource
    from demiflow.execution.contracts.dataflow import CompiledDataflow, ProgramDeclaration
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
    from demiflow.execution.seal.plan import stage_dataflow_programs
    nodes,loads=[],{}
    snapshots={s.source_id:s for s in physical.sources}
    for node in graph.nodes:
        if node.kind=='source' and node.program_ref is None:
            source=ItemsSource(tuple({} for _ in range(snapshots[node.occurrence_id].immutable_identity['count'])))
            single=replace(graph,nodes=(node,),edges=(),sources=(node.occurrence_id,),terminals=())
            single=replace(single,dag_id=compute_graph_digest(single))
            staged=stage_dataflow_programs(CompiledDataflow(single,(ProgramDeclaration(node.occurrence_id,
                None,source,None,{}),)),action=action,store=store,bounds=physical.bounds)
            node=staged.nodes[0];loads.update(staged.program_loads)
        nodes.append(node)
    if not loads:return graph
    return replace(graph,schema='demiflow.dataflow_graph.v5',nodes=tuple(nodes),program_loads=loads)


def _sealed_coordinator(env, physical, graph=None, *, driver_service=None):
    from demiflow.execution.seal.plan import seal_dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    if env.ctx.journal.source_binding(env.action.action_id + '-dataflow-sealed') is None:
        selected = make_graph(env.action.action_id) if graph is None else graph
        selected = stage_fixture_graph(env.action,selected,physical,env.store)
        seal_dataflow(env.action,selected,physical,store=env.store)
    return DataflowCheckpointCoordinator(env.action, physical, store=env.store, driver_service=driver_service)


def completion(**changes):
    values = dict(schema='demiflow.work_completion.v1', run_id='run', action_id='action-1',
                  attempt=1, fence='fence', plan_id='a' * 64, plan_revision=0,
                  stage_id='stage-1', partition_id='partition-1', allocation_id='allocation',
                  boot_id='boot', assignment_epoch=3, sources=(), operator_states={},
                  channels={}, buffers=(), effects=(), sinks={}, completion_reason='source_exhausted',
                  work_id=compute_whole_work_id('action-1', 0, 'stage-1', 'partition-1'),
                  participant_id=compute_participant_id('stage-1', 'partition-1'))
    values.update(changes)
    return WorkCompletion(**values)


def test_finished_work_has_its_own_wire_and_no_commit_or_cut_identity():
    value = completion()
    raw = encode_wire(value, type_name='WorkCompletion', bounds=make_bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v5'
    assert decode_wire(raw, type_name='WorkCompletion', bounds=make_bounds()) == value
    assert 'cut_id' not in json.loads(raw)['payload']
    assert 'commit_id' not in json.loads(raw)['payload']
    with pytest.raises(DataflowError):
        encode_wire(value, type_name='WorkCompletion', bounds=make_bounds(max_control_bytes=16))


@pytest.mark.parametrize('changes', [
    {'work_id': 'b' * 64}, {'participant_id': 'someone-else'}, {'assignment_epoch': 0},
    {'assignment_epoch': 2**63}, {'attempt': True}, {'completion_reason': 'cancelled'},
    {'chunk': {}},
])
def test_completion_requires_actual_supported_work_identity(changes):
    with pytest.raises(DataflowError):
        completion(**changes)


def test_completion_never_uses_operator_state_as_fake_finished_evidence():
    ref = ArtifactRef('b' * 64, 1, 'store', 'b' * 64, 'application/json')
    with pytest.raises(DataflowError, match='resumable operator state'):
        completion(operator_states={'operator': ref})
    source = SourceCursor('c' * 64, {'ordinal': 3}, 3, False, None, ())
    with pytest.raises(DataflowError, match='EOF'):
        completion(sources=(source,))
    # Early stop remains a distinct fact which still needs driver authorization.
    assert completion(sources=(source,), completion_reason='terminal_satisfied').sources == (source,)


def test_whole_channel_descriptor_is_closed_and_detached_from_mutable_input():
    ref = dict(digest='b' * 64, size_bytes=1, store_id='store', key='b' * 64,
               media_type='application/vnd.demiflow.channel_completion.v1')
    channels = {'channel-1': {'kind': 'whole_frontier', 'state_ref': ref}}
    value = completion(channels=channels)
    ref['size_bytes'] = 2
    assert value.channels['channel-1']['state_ref']['size_bytes'] == 1
    assert decode_wire(encode_wire(value, type_name='WorkCompletion', bounds=make_bounds()),
                       type_name='WorkCompletion', bounds=make_bounds()) == value
    channels['channel-1']['cut_id'] = 'c' * 64
    with pytest.raises(DataflowError, match='closed whole_frontier'):
        completion(channels=channels)


def test_finished_and_released_events_require_the_same_closed_work_evidence():
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import WorkerEvent, WORK_COMPLETION_MEDIA
    value = completion()
    ref = ArtifactRef('b' * 64, 1, 'store', 'b' * 64, WORK_COMPLETION_MEDIA)
    event = WorkerEvent('demiflow.dataflow_event.v4', 'work_finished', 'd' * 64,
        value.run_id, value.attempt, value.fence, value.allocation_id, value.boot_id,
        value.plan_revision, 'scope', 1, ref, None, value.work_id, value.assignment_epoch)
    released = replace(event, kind='work_released', payload_ref=None,
                       payload={'completion_ref': asdict(ref)})
    for item in (event, released):
        raw = encode_wire(item, type_name='WorkerEvent', bounds=make_bounds())
        assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v5'
        assert decode_wire(raw, type_name='WorkerEvent', bounds=make_bounds()) == item
        with pytest.raises(DataflowError):
            replace(item, schema='demiflow.dataflow_event.v3', work_id=None, assignment_epoch=None)
    with pytest.raises(DataflowError):
        replace(released, payload={'completion_ref': asdict(ref), 'success': True})
    with pytest.raises(DataflowError):
        replace(event, payload_ref=replace(ref, media_type='application/json'))


def cut_for(value):
    work = PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                         value.partition_id, (), ())
    return CutRequest('d' * 64, 1, 0, 0, (value.participant_id,), True,
        schema='demiflow.dataflow_cut_request.v4', work_specs={work.work_id: work},
        work_assignments={work.work_id: (value.allocation_id, value.boot_id, value.assignment_epoch)},
        chunk_frontiers={}, handoff_completions={})


def test_cut_freezes_logical_work_and_owner_for_wire_and_original_checkpoint():
    from demiflow.execution.contracts.checkpoint import cut_json, cut_from_json
    value = completion()
    cut = cut_for(value)
    raw = encode_wire(cut, type_name='CutRequest', bounds=make_bounds())
    assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v5'
    assert decode_wire(raw, type_name='CutRequest', bounds=make_bounds()) == cut
    assert cut_from_json(cut_json(cut, bounds=make_bounds())) == cut
    with pytest.raises(DataflowError, match='participants differ'):
        replace(cut, participants=('other-participant',))
    with pytest.raises(DataflowError, match='work specs and owner'):
        replace(cut, work_assignments={})
    with pytest.raises(DataflowError, match='Legacy cut'):
        replace(cut, schema='demiflow.dataflow_cut_request.v3')


def test_completion_contribution_binds_original_evidence_to_one_cut():
    from demiflow.execution.contracts.checkpoint import contribution_json, contribution_from_json
    value = completion()
    cut = cut_for(value)
    ref = ArtifactRef('b' * 64, 1, 'store', 'b' * 64, 'application/x-demiflow-work-completion-v1')
    contribution = CutContribution(cut.cut_id, value.participant_id, value.boot_id, (), {}, {}, (), (), {}, True,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=value.work_id,
        allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch, completion_ref=ref)
    assert contribution_from_json(contribution_json(contribution, bounds=make_bounds())) == contribution
    assert decode_wire(encode_wire(contribution, type_name='CutContribution', bounds=make_bounds()),
                       type_name='CutContribution', bounds=make_bounds()) == contribution
    with pytest.raises(DataflowError, match='resumable operator state'):
        replace(contribution, operator_states={'operator': ref})


def test_coordinator_fences_live_contributions_by_frozen_work_and_original_owner():
    from test_runtime_v3_h import driver_env
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator

    with driver_env('work-cut-ownership') as env:
        physical = make_physical(env.action.action_id, make_graph(env.action.action_id), env.store)
        works = {partition: PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(env.action.action_id, physical.plan_revision, 'stage-0', partition),
            'stage-0', partition, (), ()) for partition in ('p0', 'p1')}
        specs = {work.work_id: work for work in works.values()}
        owners = {work.work_id: ('alloc-' + partition, 'boot-' + partition, 3)
                  for partition, work in works.items()}
        coord = _sealed_coordinator(env, physical)
        try:
            cut = coord.begin(final=False, work_specs=specs, work_assignments=owners,
                              completed_work={}, chunk_frontiers={}, handoff_completions={})
            work = works['p0']
            value = CutContribution(cut.cut_id, compute_participant_id('stage-0', 'p0'),
                'boot-p0', (), {}, {}, (), (), {}, False,
                schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id,
                allocation_id='alloc-p0', assignment_epoch=3)
            # An original physical boot alone cannot replace logical ownership.
            for fields in ({'allocation_id': 'other'}, {'boot_id': 'other'},
                           {'assignment_epoch': 4}, {'work_id': works['p1'].work_id}):
                with pytest.raises(DataflowError) as error:
                    coord.contribute(replace(value, **fields))
                assert error.value.code == 'FENCED'
            with pytest.raises(DataflowError, match='finality'):
                coord.contribute(replace(value, final=True))
            coord.contribute(value)
            coord.contribute(value)
            assert tuple(coord._pending[cut.cut_id].contributions.values()) == (value,)
        finally:
            coord.close()


def test_completed_work_enters_cut_by_verified_immutable_material_and_never_overwrites_snapshot():
    from test_runtime_v3_h import driver_env
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA

    with driver_env('work-completion-adoption') as env:
        physical = make_physical(env.action.action_id, make_graph(env.action.action_id), env.store,
                                 partitions=('p0',))
        work_id = compute_whole_work_id(env.action.action_id, physical.plan_revision, 'stage-0', 'p0')
        work = PartitionWork('demiflow.partition_work.v1', work_id, 'stage-0', 'p0', (), ())
        leaf = env.store.put(iter((b'required-output',)), max_bytes=15, media_type='application/octet-stream')
        value = completion(run_id=env.ctx.ref.run_id, action_id=env.action.action_id,
            attempt=env.ctx.attempt, fence=env.ctx.fence, plan_id=physical.plan_id,
            plan_revision=physical.plan_revision, stage_id='stage-0', partition_id='p0',
            participant_id=compute_participant_id('stage-0', 'p0'), work_id=work_id, buffers=(leaf,))
        raw = encode_wire(value, type_name='WorkCompletion', bounds=physical.bounds)
        ref = env.store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        assert env.store.retain_closure(ref, owner='original-producer').present is True
        coord = _sealed_coordinator(env, physical)
        try:
            fields = dict(work_specs={work_id: work}, work_assignments={work_id: ('allocation', 'boot', 3)},
                          completed_work={}, chunk_frontiers={}, handoff_completions={})
            cut = coord.begin(final=False, **fields)
            forged = CutContribution(cut.cut_id, value.participant_id, value.boot_id, (), {}, {}, (), (), {},
                False, schema='demiflow.dataflow_cut_contribution.v4', work_id=work_id,
                allocation_id=value.allocation_id, assignment_epoch=3, completion_ref=ref)
            with pytest.raises(DataflowError, match='contribute_completion'):
                coord.contribute(forged)
            accepted = coord.contribute_completion(cut.cut_id, ref)
            assert accepted.completion_ref == ref and accepted.operator_states == {}
            assert coord.contribute_completion(cut.cut_id, ref) is accepted
            assert b''.join(env.store.read(ref, max_bytes=len(raw))) == raw
            with env.ctx.journal._connection() as db:
                held = db.execute('SELECT count(*) FROM runtime_artifact_closures WHERE owner=? AND status=?',
                                  (cut.cut_id, 'complete')).fetchone()[0]
            assert held >= 1
            coord.abort(cut.cut_id, reason='next actual candidate')
            next_cut = coord.begin(final=False, **fields)
            earlier = replace(forged, cut_id=next_cut.cut_id, completion_ref=None)
            coord.contribute(earlier)
            assert coord.contribute_completion(next_cut.cut_id, ref) is earlier
            assert earlier.completion_ref is None
            assert b''.join(env.store.read(ref, max_bytes=len(raw))) == raw
        finally:
            coord.close()
            env.store.release_closure(ref, owner='original-producer')


def _work_for(action, physical, stage):
    partition = stage.partitions[0]
    work_id = compute_whole_work_id(action.action_id, physical.plan_revision, stage.stage_id, partition)
    return PartitionWork('demiflow.partition_work.v1', work_id, stage.stage_id, partition, (), ())


def _whole_cut(coordinator, work, *, residency=None, finished=None, final=False):
    work_id = work.work_id
    return coordinator.begin(final=final, participants=(compute_participant_id(work.stage_id, work.partition_id),),
        residency=residency, work_specs={work_id: work}, work_assignments={work_id: ('allocation', 'boot', 3)},
        completed_work={} if finished is None else {work_id: finished}, chunk_frontiers={}, handoff_completions={})


def _actual_outputs(env, physical, work, sinks):
    from dataclasses import asdict
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.outputs.manifests import validate_work_manifest
    from demiflow.execution.storage.reading import read_json_artifact
    stage = next(stage for stage in physical.stages if stage.stage_id == work.stage_id)
    outputs = []
    for sink_id, ref in (sinks or {}).items():
        manifest = validate_work_manifest(read_json_artifact(env.store, ref,
            max_bytes=physical.bounds.max_control_bytes, bounds=physical.bounds),
            action_id=env.action.action_id, sink_id=sink_id, expected_work=work, bounds=physical.bounds)
        rows = sum(part['rows'] for part in manifest['partitions'])
        output = dict(output_id='0' * 64, occurrence_id=stage.occurrences[-1], partition_id=work.partition_id,
            output_port='main', start_output=0, end_output=rows, rows=rows,
            data_ref=asdict(ref) if rows else None, input_slices=[], blocks=[])
        output['output_id'] = local.checkpoint_output_id(output, work_id=work.work_id, bounds=physical.bounds)
        outputs.append(output)
    return outputs


def _actual_completion(env, physical, work, *, buffers=(), sinks=None, boot='boot'):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    outputs = _actual_outputs(env, physical, work, sinks)
    boundary = persist_completion_boundary(work=work, inputs=[], outputs=outputs, pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=env.store, bounds=physical.bounds)
    value = completion(schema='demiflow.work_completion.v2', boundary_ref=boundary,
        run_id=env.ctx.ref.run_id, action_id=env.action.action_id, attempt=env.ctx.attempt,
        fence=env.ctx.fence, plan_id=physical.plan_id, plan_revision=physical.plan_revision,
        stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id, boot_id=boot,
        participant_id=compute_participant_id(work.stage_id, work.partition_id), buffers=buffers, sinks=sinks or {})
    raw = encode_wire(value, type_name='WorkCompletion', bounds=physical.bounds)
    return env.store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)


def _saved_active(env, coordinator, cut, work, sinks):
    """A structural worker captures and saves through its original registered view."""
    from dataclasses import fields
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.worker.runtime import WorkerJournalClient
    from test_module_13_native_fixture import _Loopback
    from test_runtime_v3_h import mklease

    physical = coordinator._physical
    bounds = physical.bounds
    stage = next(stage for stage in physical.stages if stage.stage_id == work.stage_id)
    lease = replace(mklease(), allocation_id='allocation', boot_id='boot',
                    stage_id=work.stage_id, partition_ids=(work.partition_id,))
    env.svc.register_worker(lease, stage.occurrences, work=work, assignment_epoch=3)
    registration = coordinator.register_capture(cut.cut_id,
        logical_unit=(work.stage_id, work.partition_id), works={work.work_id: work},
        assignments={work.work_id: ('allocation', 'boot', 3)}, completed={})
    from demiflow.execution.contracts.dataflow import WorkerAssignment
    from demiflow.execution.seal.plan import load_dataflow
    _,_,sealed=load_dataflow(env.ctx.directory,env.action.action_id,store=env.store,bounds=bounds)
    assignment=WorkerAssignment('demiflow.dataflow_assignment.v3',env.ctx.ref.run_id,env.action.action_id,
        env.ctx.attempt,env.ctx.fence,physical.plan_id,physical.plan_revision,lease,sealed,
        (replace(stage,partitions=(work.partition_id,)),),(),(),physical.splits,(),bounds)
    client = WorkerJournalClient(transport=_Loopback(env.store, env.svc), lease=lease,
                                 bounds=bounds, action_id=env.action.action_id,assignment=assignment)
    client._grant_doc = dict(run_id=env.ctx.ref.run_id, attempt=env.ctx.attempt,
        fence=env.ctx.fence, scope_id='scope-1', controller_epoch=env.ctx.attempt)
    view = client.bind_work(work, assignment_epoch=3)
    prefix = dict(inputs=[], outputs=[], output_positions=[])
    if coordinator._last_image is not None and work.work_id in coordinator._last_image.resume_work_ids:
        prefix = thaw_json(coordinator.confirmed_prefix(coordinator._last_image, work.work_id))
    outputs = _actual_outputs(env, physical, work, sinks)
    boundary = dict(schema=local.LOCAL_BOUNDARY_SCHEMA_V2, cut_id=cut.cut_id,
        work_id=work.work_id, plan_revision=physical.plan_revision, inputs=[], outputs=outputs,
        pending_inputs=[], gaps=[], state_ids=[], prefix=prefix)
    raw = local.encode_local_boundary(boundary, bounds=bounds)
    worker_store = env.store.with_journal(view)
    saver_bounds = replace(bounds, **{field.name: min(getattr(bounds, field.name),
        getattr(env.store._bounds, field.name)) for field in fields(bounds)})
    saver_store = worker_store.scoped(None, bounds=saver_bounds, checkpoint_id=cut.cut_id,
                                      checkpoint_capture_id=registration.capture_id)
    try:
        ref = saver_store.put(iter((raw,)), max_bytes=len(raw), media_type=local.LOCAL_BOUNDARY_MEDIA_V2)
    finally:
        saver_store.close()
        worker_store.close()
    contribution = CutContribution(cut.cut_id, compute_participant_id(work.stage_id, work.partition_id),
        'boot', (), {}, {}, (), (), sinks, cut.final, schema='demiflow.dataflow_cut_contribution.v5',
        work_id=work.work_id, allocation_id='allocation', assignment_epoch=3, local_boundary_ref=ref)
    digest = local.local_boundary_digest(**{key: boundary[key] for key in
        ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs', 'prefix')},
        state_digests={}, bounds=bounds)
    frontier = dict(schema=local.LOGICAL_FRONTIER_SCHEMA_V2, work_id=work.work_id, prefix=prefix,
                    outputs=[{key: value for key, value in output.items() if key != 'data_ref'}
                             for output in outputs])
    captured = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_captured',
        identity(['captured', cut.cut_id, work.work_id]), env.ctx.ref.run_id, env.ctx.attempt,
        env.ctx.fence, lease.allocation_id, lease.boot_id, physical.plan_revision,
        'scope-1', env.ctx.attempt, None, dict(cut_id=cut.cut_id, capture_id=registration.capture_id,
            boundary_digest=digest, output_frontier=frontier), work.work_id, 3)
    saved = replace(captured, kind='checkpoint_saved', operation_id=identity(['saved', cut.cut_id, work.work_id]),
        payload=dict(cut_id=cut.cut_id, capture_id=registration.capture_id, boundary_digest=digest,
            contribution_wire=encode_wire(contribution, type_name='CutContribution', bounds=bounds).decode()))
    coordinator.observe_captured(captured)
    coordinator.contribute_saved(registration.capture_id, contribution, event=saved)
    from test_module_13_native_fixture import receipt_driver
    return receipt_driver(coordinator, registration, contribution)._preflight_publication_receipts


def _terminal_graph(action_id):
    """Keep the membership fixture free of unrelated resumable kernel state."""
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
    graph = make_graph(action_id)
    from demiflow.execution.contracts.dataflow import GraphEdge
    from demiflow.execution.contracts.recovery_contract import identity
    source,terminal=graph.nodes[0],graph.nodes[-1]
    graph = replace(graph,nodes=(source,terminal),edges=(GraphEdge(identity(['terminal-edge',action_id]),
        source.occurrence_id,'out',terminal.occurrence_id,'in'),),sources=(source.occurrence_id,))
    return replace(graph, dag_id=compute_graph_digest(graph))


def _two_terminal_graph(action_id):
    # Both residency phases really own a terminal; a source/transform stage
    # cannot attach a fabricated output to its completion.
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
    graph = make_graph(action_id)
    from demiflow.execution.contracts.dataflow import GraphEdge
    from demiflow.execution.contracts.recovery_contract import identity
    source,terminal=graph.nodes[0],graph.nodes[-1]
    source2=replace(source,occurrence_id=identity(['second-source',action_id]))
    terminal2=replace(terminal,occurrence_id=identity(['second-terminal',action_id]))
    graph=replace(graph,nodes=(source,terminal,source2,terminal2),
        edges=tuple(GraphEdge(identity(['branch-edge',action_id,i]),s.occurrence_id,'out',t.occurrence_id,'in')
            for i,(s,t) in enumerate(((source,terminal),(source2,terminal2)))),
        sources=(source.occurrence_id,source2.occurrence_id),terminals=(terminal.occurrence_id,terminal2.occurrence_id))
    return replace(graph,dag_id=compute_graph_digest(graph))


def test_whole_checkpoint_inherits_only_acked_completion_and_reads_only_current_carrier(monkeypatch):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.checkpoint.residency import finite_metadata
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, recovery_image_roots
    from test_runtime_v3_d import SINK_ID, make_adapter, prepare_partition
    from test_runtime_v3_h import driver_env

    with driver_env('whole-recovery-projection') as env:
        graph = _two_terminal_graph(env.action.action_id)
        physical = make_physical(env.action.action_id, graph, env.store)
        base = physical.stages[0]
        stages = (replace(base, partitions=('p0',), occurrences=base.occurrences[:2]),
                  replace(base, stage_id='stage-1', partitions=('p1',), occurrences=base.occurrences[2:]))
        physical = replace(physical,stages=stages,exchanges=fixture_exchanges(graph,stages,physical.policy),
            residency=replace(physical.residency,simultaneous_groups=tuple((s.stage_id,) for s in stages)))
        physical = replace(physical,plan_id=compute_physical_digest(physical))
        finished, active = (_work_for(env.action, physical, stage) for stage in stages)
        leaf = env.store.put(iter((b'first-output',)), max_bytes=12, media_type='application/octet-stream')
        original_output = prepare_partition(env.action, physical, env.store, 'p0', [{'x': 1}])
        ref = _actual_completion(env, physical, finished, buffers=(leaf,), sinks={SINK_ID: original_output})
        sink = make_adapter(env.action, physical, env.store)
        sinks = {SINK_ID: sink}
        coord = _sealed_coordinator(env, physical, graph)
        try:
            first = finite_metadata(active_stages=('stage-0',), completed_stages=(), phase_done=True,
                                    satisfied_splits=(), finite_seals={})
            cut = _whole_cut(coord, finished, residency=first)
            wrong = _actual_completion(env, physical, finished, boot='wrong-boot')
            with pytest.raises(DataflowError) as bad_owner:
                coord.contribute_completion(cut.cut_id, wrong)
            assert bad_owner.value.code == 'FENCED'
            coord.contribute_completion(cut.cut_id, ref)
            previous = coord.commit(cut.cut_id, sinks=sinks)
            assert tuple(previous.completed_work) == (finished.work_id,)
            assert previous.resume_work_ids == ()
            second = finite_metadata(active_stages=('stage-1',), completed_stages=('stage-0',), phase_done=False,
                                     satisfied_splits=(), finite_seals={})
            cut = _whole_cut(coord, active, residency=second)
            output = prepare_partition(env.action, physical, env.store, 'p1', [{'x': 2}])
            preflight = _saved_active(env, coord, cut, active, {SINK_ID: output})
            current = coord.commit(cut.cut_id, sinks=sinks, preflight_receipts=preflight)
            assert dict(current.completed_work) == {finished.work_id: ref}
            assert current.resume_work_ids == (active.work_id,)
            assert current.chunk_frontiers == {} and current.drained_outputs == ()
            prepared = env.ctx.journal.execution_commit(current.commit_id)['prepared']
            assert set(prepared['state']) == {'dataflow-cut-v3'}
            carrier = coord._artifacts.read(prepared['state']['dataflow-cut-v3'])
            assert decode_wire(json.dumps(carrier['image']).encode(), type_name='RecoveryImage',
                               bounds=physical.bounds) == current
            assert carrier['image']['payload']['confirmed_sinks'][SINK_ID] == prepared['sinks'][SINK_ID]['ref']
            assert prepared['sinks'][SINK_ID]['rows'] == 2
            material, evidence = recovery_image_roots(carrier['image']['payload'], bounds=physical.bounds)
            assert {ref, leaf, original_output, output, current.confirmed_sinks[SINK_ID]} <= set(material)
            assert evidence == ()
            invalid = carrier['image']['payload']
            invalid['material_roots'].append(invalid['material_roots'][0])
            with pytest.raises(DataflowError, match='already be canonical'):
                recovery_image_roots(invalid, bounds=physical.bounds)
        finally:
            coord.close()

        def no_recompute(*args, **kwargs):
            pytest.fail('Confirmed work cannot prepare or publish a second time')

        monkeypatch.setattr(type(sink), 'prepare', no_recompute)
        monkeypatch.setattr(type(sink), 'commit', no_recompute)
        older = env.ctx.journal.execution_commit(previous.commit_id)['prepared']['state']['dataflow-cut-v3']
        (env.ctx.directory / older['path']).unlink()
        reopened = _sealed_coordinator(env, physical, graph)
        try:
            assert reopened.recover(sinks=sinks) == current
            # The current carrier still owns this descendant of WorkCompletion.
            env.store._object_path(leaf).unlink()
            with pytest.raises(DataflowError) as missing:
                reopened.recover(sinks=sinks)
            assert missing.value.code == 'CORRUPT_ARTIFACT'
        finally:
            reopened.close()


def test_whole_final_requires_authenticated_work_completion_and_prepared_fault_reconciles(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.checkpoint import commit as native
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_runtime_v3_d import SINK_ID, make_adapter, prepare_partition
    from test_runtime_v3_h import driver_env

    with driver_env('whole-final-resumable') as env:
        graph = _terminal_graph(env.action.action_id)
        physical = make_physical(env.action.action_id, graph, env.store, partitions=('p0',))
        work = _work_for(env.action, physical, physical.stages[0])
        sink = make_adapter(env.action, physical, env.store)
        sinks = {SINK_ID: sink}
        coord = _sealed_coordinator(env, physical, graph)
        try:
            cut = _whole_cut(coord, work, final=True)
            output = prepare_partition(env.action, physical, env.store, 'p0', [{'x': 1}])
            _saved_active(env, coord, cut, work, {SINK_ID: output})
            with pytest.raises(DataflowError, match='completion evidence'):
                coord.commit(cut.cut_id, sinks=sinks)
            assert env.ctx.journal.execution_commits(env.action.action_id) == []
        finally:
            coord.close()

        coord = _sealed_coordinator(env, physical, driver_service=env.svc)
        prepared_output = prepare_partition(env.action, physical, env.store, 'p0', [{'x': 2}])
        ref = _actual_completion(env, physical, work, sinks={SINK_ID: prepared_output})
        cut = _whole_cut(coord, work, finished=ref, final=True)
        assert env.store.retain_closure(ref, owner='driver-completion-owner').present is True

        def after_prepare(name, commit_id):
            if name == 'after_prepared':
                raise RuntimeError('after original prepare')

        monkeypatch.setattr(native, 'fault_point', after_prepare)
        try:
            with pytest.raises(RuntimeError, match='after original prepare'):
                coord.commit(cut.cut_id, sinks=sinks)
            with pytest.raises(DataflowError, match='Prepared cut material'):
                coord.abort(cut.cut_id, reason='unsafe retry after prepare')
            # Test the original negative before03 actually closes the service.
            # Its current cleanup supplies a real handoff, so expecting another
            # refusal after that completed handoff would assert stale behavior.
            assert not coord.close()
            early = _sealed_coordinator(env,physical)
            try:
                fact=env.ctx.journal.execution_commits(env.action.action_id)[0]
                carrier=coord._read_carrier(fact)
                from demiflow.execution.contracts.dataflow_codec import decode_wire_document
                candidate=decode_wire_document(carrier['image'],type_name='RecoveryImage',bounds=physical.bounds)
                with pytest.raises(DataflowError,match='exact physical handoff'):
                    early._reconcile_closed_candidate(candidate,carrier)
            finally:
                early.close()
            driver = DataflowExecution.__new__(DataflowExecution)
            driver._action = env.action
            driver._request = SimpleNamespace(action=env.action)
            driver._services = SimpleNamespace(journal_service=env.svc)
            driver._bounds, driver._physical, driver._state = physical.bounds, physical, 'failed'
            driver._store, driver._checkpoint = env.store, coord
            driver._channels = driver._acquisition = driver._publication_future = None
            driver._terminal = None
            driver._cleanup_registered = False
            driver._completed_save = None
            driver._graph_write = None
            driver._chunk_domains = {}
            driver._source_windows = {}
            driver._source_done = set()
            driver._source_credit_needs_rotation = False
            driver._endpoints, driver._current_worker_observations = {}, {}
            driver._active_worker_allocations = set()
            driver._control_observations_delivered = False
            driver._control_physically_closed = False
            driver._control_residency = None
            held = dict(ref=ref, owner='driver-completion-owner', released=True, committed=False,
                        hold_released=False)
            driver._pending_completions = {work.work_id: held}
            driver._close_owned_handles(physical_closed=True, deadline_ms=1000)
            assert not held['hold_released'] and not coord.close()
            with env.ctx.journal._connection() as db:
                rows = dict(db.execute('SELECT owner,status FROM runtime_artifact_closures WHERE digest=?',
                                       (ref.digest,)).fetchall())
            assert rows[cut.cut_id] == rows['driver-completion-owner'] == 'complete'
        finally:
            coord.close()
        assert [fact['status'] for fact in env.ctx.journal.execution_commits(env.action.action_id)] == ['prepared']

        def no_prepare(*args, **kwargs):
            pytest.fail('Recovery must read the original prepared image')

        monkeypatch.setattr(native, 'fault_point', lambda *args: None)
        monkeypatch.setattr(type(sink), 'prepare', no_prepare)
        reopened = _sealed_coordinator(env, physical)
        try:
            assert coord._closed_service is env.svc and env.svc.physically_stopped()
            # Driver.close must supply the actual original service after it
            # physically stops; its local boolean above is not that proof.
            env.svc.close(deadline_ms=physical.bounds.timeout_ms)
            assert env.svc.physically_stopped()
            assert not coord.close(driver_service=env.svc)
            image = reopened.recover(sinks=sinks)
            assert image.cut.final and image.resume_work_ids == ()
            assert dict(image.completed_work) == {work.work_id: ref}
            assert [fact['status'] for fact in env.ctx.journal.execution_commits(env.action.action_id)] == ['acked']
        finally:
            reopened.close()
            env.store.release_closure(ref, owner='driver-completion-owner')


@pytest.mark.parametrize('proof_available', [True, False])
def test_live_resume_releases_prepared_candidate_holds_only_after_original_exit(tmp_path, monkeypatch,
                                                                           proof_available):
    from demiflow import data
    from demiflow.execution.checkpoint import commit as native
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.storage.state_artifacts import StateArtifacts

    def collect():
        return data.from_items([{'x': 1}, {'x': 2}]).take_all(max_rows=10, max_bytes=65536)

    def lose_publication_response(point, commit_id):
        if point == 'after_prepared':
            raise RuntimeError('lost prepared publication response')

    with pytest.raises(RuntimeError, match='lost prepared publication response'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig()) as initial:
            ref = initial.ref
            with monkeypatch.context() as fault:
                fault.setattr(native, 'fault_point', lose_publication_response)
                collect()

    with RunContext.resume(ref) as resumed:
        prior, = resumed.journal.execution_commits('action-1')
        assert prior['status'] == 'prepared'
        carrier = StateArtifacts(resumed).read(prior['prepared']['state']['dataflow-cut-v3'])
        image = carrier['image']['payload']
        cut_owner = image['cut']['cut_id']
        completion_owners = {
            identity(['driver-work-completion-v1', carrier['run_id'], carrier['action_id'],
                      item['allocation_id'], item['boot_id'], item['work_id'], item['assignment_epoch']])
            for item in image['contributions'] if item.get('completion_ref') is not None
        }
        assert completion_owners
        owners = {cut_owner, *completion_owners}

        def live_members():
            with resumed.journal._connection() as db:
                return {owner: db.execute(
                    'SELECT count(*) FROM runtime_artifact_closure_members WHERE owner=?', (owner,)
                ).fetchone()[0] for owner in owners}

        before = live_members()
        assert all(before.values())
        if not proof_available:
            monkeypatch.setattr(RunResourceState, 'confirmed_work_exit', lambda self, **facts: False)
        assert collect() == [{'x': 1}, {'x': 2}]
        recovered, = resumed.journal.execution_commits('action-1')
        assert recovered['status'] == 'acked' and recovered['commit_id'] == prior['commit_id']
        after = live_members()
        assert after[cut_owner] == 0  # Original recovery-generation CAS owns the material now.
        assert {owner: after[owner] for owner in completion_owners} == {
            owner: 0 if proof_available else before[owner] for owner in completion_owners}


@pytest.mark.parametrize('phase_kind', [None, 'finite', 'durable'])
def test_current_whole_cut_omits_only_work_completed_by_previous_ack(phase_kind):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.checkpoint.residency import DURABLE_SCHEMA, durable_metadata, finite_metadata
    from test_runtime_v3_d import SINK_ID, make_adapter, prepare_partition
    from test_runtime_v3_h import driver_env

    with driver_env('whole-current-membership') as env:
        graph = _terminal_graph(env.action.action_id)
        physical = make_physical(env.action.action_id, graph, env.store)
        stage = physical.stages[0]
        works = [_work_for(env.action, physical, replace(stage, partitions=(part,)))
                 for part in stage.partitions]
        residency = None
        if phase_kind == 'finite':
            residency = finite_metadata(active_stages=(stage.stage_id,), completed_stages=(),
                phase_done=False, satisfied_splits=(), finite_seals={})
        elif phase_kind == 'durable':
            residency = durable_metadata(physical, schema=DURABLE_SCHEMA, epoch=0,
                active_stages=(stage.stage_id,), active_partitions=stage.partitions,
                visited=set(), completed=set(), phase_done=False, finite_seals={},
                satisfied_splits=(), deliveries={}, edge_eoi=(), satisfied_inputs=(), bounds=physical.bounds)
        coord = _sealed_coordinator(env, physical, graph)
        sinks = {SINK_ID: make_adapter(env.action, physical, env.store)}
        finished, running = works
        finished_output = prepare_partition(env.action, physical, env.store, finished.partition_id, [])
        running_output = prepare_partition(env.action, physical, env.store, running.partition_id, [])
        ref = _actual_completion(env, physical, finished, sinks={SINK_ID: finished_output})

        def begin(selected, *, complete=None):
            ids = tuple(compute_participant_id(work.stage_id, work.partition_id) for work in selected)
            return coord.begin(final=False, participants=ids, residency=residency,
                work_specs={work.work_id: work for work in selected},
                work_assignments={work.work_id: ('allocation', 'boot', 3) for work in selected},
                completed_work=complete or {}, chunk_frontiers={}, handoff_completions={})

        try:
            with pytest.raises(DataflowError, match='omitted .*work'):
                begin([running])
            first = begin(works, complete={finished.work_id: ref})
            preflight = _saved_active(env, coord, first, running, {SINK_ID: running_output})
            previous = coord.commit(first.cut_id, sinks=sinks, preflight_receipts=preflight)
            assert dict(previous.completed_work) == {finished.work_id: ref}

            with pytest.raises(DataflowError, match='cannot join'):
                begin(works)
            with pytest.raises(DataflowError, match='all work previously confirmed'):
                coord.begin(final=True, participants=(), work_specs={}, work_assignments={},
                    completed_work={}, chunk_frontiers={}, handoff_completions={})

            second = begin([running])
            preflight = _saved_active(env, coord, second, running, {SINK_ID: running_output})
            current = coord.commit(second.cut_id, sinks=sinks, preflight_receipts=preflight)
            assert tuple(current.cut.work_specs) == current.resume_work_ids == (running.work_id,)
            assert dict(current.completed_work) == {finished.work_id: ref}
            carried = next(value for value in current.contributions if value.work_id == finished.work_id)
            original = next(value for value in previous.contributions if value.work_id == finished.work_id)
            assert carried == original and carried.cut_id == first.cut_id
            assert coord.recover(sinks=sinks) == current
        finally:
            coord.close()


def test_zero_active_final_recut_uses_original_work_after_attempt_changes(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.pipeline.run_context import RunAction, RunContext
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import DriverArtifactPort
    from test_runtime_v3_d import SINK_ID, make_adapter, prepare_partition

    declaration = {'kind': 'test'}

    def active(ctx):
        action = RunAction(ctx, 'action-1', declaration)
        bounds = make_bounds()
        store = RunArtifactStore(root=ctx.directory / '.dataflow-store', store_id='store-1',
            journal=DriverArtifactPort(action, bounds=bounds), bounds=bounds)
        return SimpleNamespace(ctx=ctx, action=action, store=store)

    with pytest.raises(KeyboardInterrupt), RunContext.start(tmp_path / 'run') as run:
        ref = run.ref
        env = active(run)
        run.journal.bind_execution_action(run.fence, env.action.action_id, declaration)
        physical = make_physical(env.action.action_id, make_graph(env.action.action_id), env.store, partitions=('p0',))
        work = _work_for(env.action, physical, physical.stages[0])
        output = prepare_partition(env.action, physical, env.store, 'p0', [{'x': 7}])
        done = _actual_completion(env, physical, work, sinks={SINK_ID: output})
        coordinator = _sealed_coordinator(env, physical)
        try:
            cut = _whole_cut(coordinator, work, finished=done)
            previous = coordinator.commit(cut.cut_id, sinks={SINK_ID: make_adapter(env.action, physical, env.store)})
        finally:
            coordinator.close()
        original_attempt = run.attempt
        raise KeyboardInterrupt

    with RunContext.resume(ref) as run:
        assert run.attempt > original_attempt
        env = active(run)
        sinks = {SINK_ID: make_adapter(env.action, physical, env.store)}
        coordinator = _sealed_coordinator(env, physical)
        try:
            assert coordinator.recover(sinks=sinks) == previous

            def no_new_owner(*args, **kwargs):
                pytest.fail('Previously ACKed completion must not enter a new owner contribution')

            monkeypatch.setattr(DataflowCheckpointCoordinator, '_read_completion', no_new_owner)
            empty = coordinator.begin(final=True, participants=(), work_specs={}, work_assignments={},
                completed_work={}, chunk_frontiers={}, handoff_completions={})
            assert not empty.participants and not empty.work_assignments
            assert decode_wire(encode_wire(empty, type_name='CutRequest', bounds=physical.bounds),
                               type_name='CutRequest', bounds=physical.bounds) == empty
            with pytest.raises(DataflowError, match='must be final'):
                replace(empty, final=False)
            image = coordinator.commit(empty.cut_id, sinks=sinks)
            assert image.cut.final and not image.resume_work_ids
            assert dict(image.completed_work) == {work.work_id: done}
            assert image.contributions == previous.contributions
            fact = run.journal.execution_commit(image.commit_id)
            assert fact['status'] == 'acked' and fact['prepared']['sinks'][SINK_ID]['rows'] == 1
            assert coordinator.recover(sinks=sinks) == image
        finally:
            coordinator.close()
        run.journal.complete_execution_action(run.fence, env.action.action_id, {'done': True})
