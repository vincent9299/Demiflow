"""Source EOF is explicit domain evidence, never fictitious ordinary output."""
from dataclasses import asdict, replace
import json

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts import local_boundary as local
from demiflow.execution.contracts.checkpoint import cursor_json
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
from test_runtime_v3_c import bounds, make
def completion(**changes):
    values = dict(schema='demiflow.work_completion.v1',run_id='run',action_id='action-1',attempt=1,
        fence='fence',plan_id='a'*64,plan_revision=0,stage_id='stage-1',partition_id='partition-1',
        allocation_id='allocation',boot_id='boot',assignment_epoch=3,sources=(),operator_states={},
        channels={},buffers=(),effects=(),sinks={},completion_reason='source_exhausted',
        work_id=wire.compute_whole_work_id('action-1',0,'stage-1','partition-1'),
        participant_id=wire.compute_participant_id('stage-1','partition-1'))
    return d.WorkCompletion(**dict(values, **changes))


def source_completion():
    cursor = make('SourceCursor', next_sequence=3, end_of_input=True)
    return replace(completion(), schema=d.WORK_COMPLETION_SCHEMA_V3,
        sources=(cursor,), source_window_usage=(SourceWindowUsage(SourceWindowGrant('1', 4, 4096), 3, 64),),
        boundary_ref=make('ArtifactRef', media_type=local.COMPLETED_SOURCE_BOUNDARY_MEDIA))


def source_boundary(value=None):
    value = source_completion() if value is None else value
    return dict(schema=local.COMPLETED_SOURCE_BOUNDARY_SCHEMA, work_id=value.work_id,
                domain_id='c' * 64, source_cursor=cursor_json(value.sources[0]))


def test_actual_source_eof_keeps_exact_original_usage_and_wire_without_whole_output(monkeypatch):
    value = source_completion()
    raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=bounds())
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v9'
    assert wire.decode_wire(raw, type_name='WorkCompletion', bounds=bounds()) == value
    assert value.sources[0].next_sequence == 3
    assert value.source_window_usage[0].consumed_rows == 3
    frozen = local.decode_completed_source_boundary(source_boundary(value), bounds=bounds())
    assert frozen['source_cursor']['next_sequence'] == 3
    assert frozen['work_id'] == value.work_id
    assert not {'inputs', 'outputs', 'state_ids', 'cut_id'} & set(frozen)
    def forbidden(*args, **kwargs):
        raise AssertionError('validation must not construct a completion or grant')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(d.WorkCompletion, '__init__', forbidden)
    monkeypatch.setattr(SourceWindowGrant, '__init__', forbidden)
    wire.validate_dataflow_record(frame['payload'], type_name='WorkCompletion', bounds=bounds())


@pytest.mark.parametrize('kind', ['missing_source', 'two_sources', 'not_eof', 'early_stop',
                                  'state', 'channels', 'buffers', 'effects', 'sinks'])
def test_source_media_cannot_disguise_ordinary_or_unfinished_work(kind):
    value = source_completion()
    ref = make('ArtifactRef')
    changes = {
        'missing_source': dict(sources=()),
        'two_sources': dict(sources=(value.sources[0], replace(value.sources[0], split_id='e' * 64))),
        'not_eof': dict(sources=(replace(value.sources[0], end_of_input=False),)),
        'early_stop': dict(completion_reason='terminal_satisfied'),
        'state': dict(operator_states={'op': ref}),
        'channels': dict(channels={'channel': {'kind': 'whole_frontier', 'state_ref': asdict(ref)}}),
        'buffers': dict(buffers=(ref,)), 'effects': dict(effects=(ref,)), 'sinks': dict(sinks={'sink': ref}),
    }[kind]
    with pytest.raises(d.DataflowError):
        replace(value, **changes)
    payload = json.loads(wire.encode_wire(value, type_name='WorkCompletion', bounds=bounds()))['payload']
    # Construct malformed wire independently, avoiding constructor-only coverage.
    for key, changed in changes.items():
        if key == 'sources': changed = [cursor_json(cursor) for cursor in changed]
        elif key in ('buffers', 'effects'): changed = [asdict(item) for item in changed]
        elif key in ('operator_states', 'sinks'): changed = {name: asdict(item) for name, item in changed.items()}
        payload[key] = changed
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(payload, type_name='WorkCompletion', bounds=bounds())


@pytest.mark.parametrize('version', ['demiflow.work_completion.v1', d.WORK_COMPLETION_SCHEMA_V2])
def test_old_completion_versions_cannot_infer_new_source_role(version):
    value = source_completion()
    with pytest.raises(d.DataflowError):
        replace(value, schema=version, source_window_usage=None)


def test_source_boundary_is_closed_bounded_and_projects_exact_cursor_materials():
    lease, pending = make('ArtifactRef', key='lease'), make('ArtifactRef', key='pending')
    value = source_completion()
    value = replace(value, sources=(replace(value.sources[0], lease_ref=lease, pending_refs=(pending, lease)),))
    document = source_boundary(value)
    frozen = local.decode_completed_source_boundary(json.dumps(document).encode(), bounds=bounds())
    assert set(local.completed_source_boundary_roots(frozen, bounds=bounds())) == {lease, pending}
    for changes in ({'cut_id': 'd' * 64}, {'schema': local.COMPLETED_BOUNDARY_SCHEMA},
                    {'domain_id': 'not-a-domain'}, {'work_id': True},
                    {'source_cursor': dict(document['source_cursor'], end_of_input=False)}):
        with pytest.raises(d.DataflowError):
            local.decode_completed_source_boundary(dict(document, **changes), bounds=bounds())
    with pytest.raises(d.DataflowError, match='BUDGET_EXCEEDED'):
        local.decode_completed_source_boundary(document, bounds=bounds(max_state_bytes=2))
    with pytest.raises(d.DataflowError):
        local.decode_completed_boundary(document, bounds=bounds())
    with pytest.raises(d.DataflowError):
        local.decode_local_boundary(document, bounds=bounds())


def test_new_source_media_does_not_weaken_compute_completed_identity():
    from demiflow.execution.contracts.chunk_boundary import completed_identity
    value = source_completion()
    work = d.PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                          value.partition_id, (value.sources[0].split_id,), ())
    with pytest.raises(d.DataflowError, match='independent work'):
        completed_identity(work, value, bounds=bounds())


def source_contribution():
    value = source_completion()
    return d.CutContribution(cut_id='d' * 64, participant_id=value.participant_id,
        boot_id=value.boot_id, sources=value.sources, operator_states={}, channels={},
        buffers=(), effects=(), sinks={}, final=False, schema='demiflow.dataflow_cut_contribution.v6',
        work_id=value.work_id, allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch,
        chunk=None, completion_ref=make('ArtifactRef', key='completion', media_type=d.WORK_COMPLETION_MEDIA),
        local_boundary_ref=make('ArtifactRef', key='local', media_type=local.LOCAL_BOUNDARY_MEDIA_V3))


def test_source_completion_crosses_original_cut_contribution_and_recovery_entries(monkeypatch):
    from demiflow.execution.contracts.chunk_checkpoint import participant
    def cut(work, **changes):
        return d.CutRequest(**dict(dict(schema='demiflow.dataflow_cut_request.v5', cut_id='d'*64,
            sequence=1,plan_revision=0,route_epoch=0,final=False,participants=(participant(work),),
            work_specs={work.work_id:work},work_assignments={work.work_id:('allocation','boot',1)},
            chunk_frontiers={},handoff_completions={}),**changes))
    value, contribution = source_completion(), source_contribution()
    work = d.PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                          value.partition_id, (value.sources[0].split_id,), ())
    request = cut(work, work_assignments={work.work_id: (value.allocation_id, value.boot_id, value.assignment_epoch)},
                  handoff_completions={value.work_id: contribution.completion_ref})
    inline = replace(request, handoff_completions={value.work_id: value})
    inline_raw = wire.encode_wire(inline, type_name='CutRequest', bounds=bounds())
    assert json.loads(inline_raw)['schema'] == 'demiflow.runtime_wire.v9'
    assert wire.decode_wire(inline_raw, type_name='CutRequest', bounds=bounds()) == inline
    roots = {contribution.completion_ref, contribution.local_boundary_ref}
    roots.update(value.sources[0].pending_refs)
    if value.sources[0].lease_ref is not None:
        roots.add(value.sources[0].lease_ref)
    image = d.RecoveryImage(commit_id='f' * 64, cut=request, contributions=(contribution,),
        confirmed_sinks={}, source_vector=value.sources, schema='demiflow.dataflow_recovery_image.v6',
        completed_work={value.work_id: contribution.completion_ref}, chunk_frontiers={},
        resume_work_ids=(), material_roots=tuple(roots), evidence_refs=(), drained_outputs=())
    frames = [('CutRequest', json.loads(inline_raw)['payload'])]
    for item in (contribution, request, image):
        name = type(item).__name__
        raw = wire.encode_wire(item, type_name=name, bounds=bounds())
        frame = json.loads(raw)
        assert frame['schema'] == 'demiflow.runtime_wire.v6'
        assert wire.decode_wire(raw, type_name=name, bounds=bounds()) == item
        frames.append((name, frame['payload']))
    assert wire.recovery_image_roots(image, bounds=bounds())[0] == image.material_roots
    with pytest.raises(d.DataflowError, match='resumable'):
        replace(image, resume_work_ids=(work.work_id,))
    def forbidden(*args, **kwargs):
        raise AssertionError('pure source contribution validation constructed DTO')
    monkeypatch.setattr(wire, '_construct_payload', forbidden)
    monkeypatch.setattr(d.CutContribution, '__init__', forbidden)
    for name, payload in frames:
        wire.validate_dataflow_record(payload, type_name=name, bounds=bounds())


def test_source_contribution_saved_event_uses_original_owner_decoder():
    from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_saved
    value, contribution = source_completion(), source_contribution()
    event = d.WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_saved', 'e' * 64,
        value.run_id, value.attempt, value.fence, value.allocation_id, value.boot_id,
        value.plan_revision, 'scope', 1, None,
        dict(cut_id=contribution.cut_id, capture_id='a' * 64, boundary_digest='b' * 64,
             contribution_wire=wire.encode_wire(contribution, type_name='CutContribution', bounds=bounds()).decode()),
        value.work_id, value.assignment_epoch)
    raw = wire.encode_wire(event, type_name='WorkerEvent', bounds=bounds())
    restored = wire.decode_wire(raw, type_name='WorkerEvent', bounds=bounds())
    assert decode_checkpoint_saved(restored, bounds=bounds()) == contribution
    with pytest.raises(d.DataflowError, match='original event owner'):
        decode_checkpoint_saved(replace(restored, boot_id='other-boot'), bounds=bounds())


@pytest.mark.parametrize('kind', ['missing_source', 'two_sources', 'state', 'channels',
                                  'buffers', 'effects', 'sinks', 'missing_boundary', 'whole_boundary',
                                  'wrong_completion_media', 'old_schema'])
def test_source_completed_contribution_refuses_incomplete_or_mixed_roles_at_both_entries(kind):
    value = source_contribution()
    ref = make('ArtifactRef')
    changes = {
        'missing_source': dict(sources=()),
        'two_sources': dict(sources=(value.sources[0], replace(value.sources[0], split_id='e' * 64))),
        'not_eof': dict(sources=(replace(value.sources[0], end_of_input=False),)),
        'state': dict(operator_states={'op': ref}), 'channels': dict(channels={'channel': asdict(ref)}),
        'buffers': dict(buffers=(ref,)), 'effects': dict(effects=(ref,)), 'sinks': dict(sinks={'sink': ref}),
        'missing_boundary': dict(local_boundary_ref=None),
        'whole_boundary': dict(local_boundary_ref=replace(value.local_boundary_ref, media_type=local.LOCAL_BOUNDARY_MEDIA_V4)),
        'wrong_completion_media': dict(completion_ref=ref),
        'old_schema': dict(schema='demiflow.dataflow_cut_contribution.v5'),
    }[kind]
    with pytest.raises(d.DataflowError):
        replace(value, **changes)
    payload = json.loads(wire.encode_wire(value, type_name='CutContribution', bounds=bounds()))['payload']
    for key, changed in changes.items():
        if key == 'sources': changed = [cursor_json(cursor) for cursor in changed]
        elif key in ('buffers', 'effects'): changed = [asdict(item) for item in changed]
        elif key in ('operator_states', 'sinks'): changed = {name: asdict(item) for name, item in changed.items()}
        elif key in ('local_boundary_ref', 'completion_ref') and changed is not None: changed = asdict(changed)
        payload[key] = changed
    with pytest.raises(d.DataflowError):
        wire.validate_dataflow_record(payload, type_name='CutContribution', bounds=bounds())


def test_current_source_stop_roundtrip_keeps_non_eof_and_original_authorization():
    from test_module_13_downstream_satisfaction import scenario, r4_provider
    owner, cut, value, graph, fact, entry = scenario(r4_provider.__wrapped__())
    value = replace(value, boundary_ref=replace(value.boundary_ref,
        media_type=local.COMPLETED_SOURCE_BOUNDARY_MEDIA_V2))
    raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=owner._physical.bounds)
    restored = wire.decode_wire(raw, type_name='WorkCompletion', bounds=owner._physical.bounds)
    assert restored == value and not restored.sources[0].end_of_input
    assert local.source_completion_satisfaction_ids(restored) == (fact['satisfaction_id'],)
    for change in (dict(boundary_ref=replace(value.boundary_ref,media_type=local.COMPLETED_SOURCE_BOUNDARY_MEDIA)),
                   dict(schema=d.WORK_COMPLETION_SCHEMA_V4), dict(work_satisfactions=()),
                   dict(sources=(replace(value.sources[0], next_sequence=0),))):
        with pytest.raises(d.DataflowError): replace(value, **change)
    # v6 is a reference-bearing cut envelope; 11/13 authenticate its completion
    # and source boundary together, including the unchanged historical EOF rule.
    envelope = source_contribution()
    envelope = replace(envelope,sources=(replace(envelope.sources[0],end_of_input=False),))
    assert wire.decode_wire(wire.encode_wire(envelope,type_name='CutContribution',bounds=bounds()),
        type_name='CutContribution',bounds=bounds()) == envelope
