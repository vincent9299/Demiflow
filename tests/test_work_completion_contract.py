"""Finished work evidence is immutable and cannot impersonate another work/cut."""
import json
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, SourceCursor, WorkCompletion, CutRequest, CutContribution, PartitionWork
from demiflow.execution.contracts.dataflow_codec import (
    compute_participant_id, compute_whole_work_id, decode_wire, encode_wire,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_x import make_bounds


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
    assert cut_from_json(cut_json(cut)) == cut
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
    assert contribution_from_json(contribution_json(contribution)) == contribution
    assert decode_wire(encode_wire(contribution, type_name='CutContribution', bounds=make_bounds()),
                       type_name='CutContribution', bounds=make_bounds()) == contribution
    with pytest.raises(DataflowError, match='resumable operator state'):
        replace(contribution, operator_states={'operator': ref})


def test_coordinator_fences_live_contributions_by_frozen_work_and_original_owner():
    from test_runtime_v3_h import driver_env
    from test_runtime_v3_d import make_graph, make_physical
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator

    with driver_env('work-cut-ownership') as env:
        physical = make_physical(env.action.action_id, make_graph(env.action.action_id), env.store)
        works = {partition: PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(env.action.action_id, physical.plan_revision, 'stage-0', partition),
            'stage-0', partition, (), ()) for partition in ('p0', 'p1')}
        specs = {work.work_id: work for work in works.values()}
        owners = {work.work_id: ('alloc-' + partition, 'boot-' + partition, 3)
                  for partition, work in works.items()}
        coord = DataflowCheckpointCoordinator(env.action, physical, store=env.store)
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
    from test_runtime_v3_d import make_graph, make_physical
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
        coord = DataflowCheckpointCoordinator(env.action, physical, store=env.store)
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
