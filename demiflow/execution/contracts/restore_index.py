"""13-authenticated metadata projection of one original recovery image.

The index is not business state or a second recovery authority. Physical startup
may load only this reference after 15 authenticates its narrow loading purpose;
business restore remains gated by the current work and assignment epoch.
"""
import hashlib

from .dataflow_errors import DataflowError
from .local_boundary import _fields, _digest, _uint, _freeze
from .terminal_prefix import _copy
from .bounded_values import copied_metadata

LEGACY_SCHEMA = 'demiflow.participant_restore_index.v1'
SCHEMA_V2 = 'demiflow.participant_restore_index.v2'
SCHEMA = 'demiflow.participant_restore_index.v3'
LEGACY_BINDING_SCHEMA = 'demiflow.participant_restore_binding.v1'
BINDING_SCHEMA_V2 = 'demiflow.participant_restore_binding.v2'
BINDING_SCHEMA = 'demiflow.participant_restore_binding.v3'
LEGACY_MEDIA = 'application/x-demiflow-participant-restore-index-v1'
MEDIA_V2 = 'application/x-demiflow-participant-restore-index-v2'
MEDIA = 'application/x-demiflow-participant-restore-index-v3'
_VERSIONS = {LEGACY_SCHEMA: (LEGACY_BINDING_SCHEMA, LEGACY_MEDIA),
             SCHEMA_V2: (BINDING_SCHEMA_V2, MEDIA_V2), SCHEMA: (BINDING_SCHEMA, MEDIA)}
_IDENTITY = {'run_id', 'action_id', 'plan_id', 'plan_revision', 'commit_id', 'image_ref'}
_MEMBER = {'participant_id', 'work_id', 'stage_id', 'partition_id', 'work_digest', 'restore_ref'}


def _id(value):
    from .dataflow import _ident
    return _ident(value, 'Original recovery identity')


def _identity(value):
    from .dataflow_codec import _validate_payload
    for name in ('run_id', 'action_id'):
        _id(value[name])
    for name in ('plan_id', 'commit_id'):
        _digest(value[name])
    _uint(value['plan_revision'])
    _validate_payload(value['image_ref'], 'ArtifactRef')
    if value['image_ref']['media_type'] != 'application/x-demiflow-recovery-image-v3':
        raise DataflowError('INVALID_CONTRACT', 'Restore index requires its original recovery image root')


def validate_restore_index_shape(value):
    from .dataflow_codec import _validate_payload
    _fields(value, {'schema', 'members'} | _IDENTITY)
    if value['schema'] not in _VERSIONS:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown participant restore index version')
    _identity(value)
    if type(value['members']) is not list or len(value['members']) > 16384:
        raise DataflowError('INVALID_CONTRACT', 'Restore index requires a bounded original member array')
    keys, works = [], set()
    for member in value['members']:
        _fields(member, _MEMBER | ({'phase','origin_commit_id','origin_image_ref','prior_assignment_epoch'} if value['schema'] != LEGACY_SCHEMA else set()))
        if value['schema'] != LEGACY_SCHEMA:
            if member['phase'] not in ('resume','parked'):
                raise DataflowError('INVALID_CONTRACT','Unknown recovery member phase')
            _digest(member['origin_commit_id']);_uint(member['prior_assignment_epoch'],positive=True)
            _validate_payload(member['origin_image_ref'],'ArtifactRef')
            expected_media = ('application/x-demiflow-recovery-member-origin-v1'
                if value['schema'] == SCHEMA and member['phase'] == 'parked'
                else 'application/x-demiflow-recovery-image-v3')
            if member['origin_image_ref']['media_type'] != expected_media:
                raise DataflowError('INVALID_CONTRACT','Recovery origin requires its original image')
            if value['schema'] == SCHEMA and member['phase'] == 'resume' and (
                    member['origin_image_ref'] != value['image_ref'] or member['origin_commit_id'] != value['commit_id']):
                raise DataflowError('FENCED', 'Resumed member must name the current original image and commit')
            if member['origin_commit_id']==value['commit_id'] and member['origin_image_ref']!=value['image_ref']:
                raise DataflowError('FENCED','Same original commit changed its recovery image')
        for name in ('participant_id', 'stage_id', 'partition_id'):
            _id(member[name])
        for name in ('work_id', 'work_digest'):
            _digest(member[name])
        _validate_payload(member['restore_ref'], 'ArtifactRef')
        if member['work_id'] in works:
            raise DataflowError('FENCED', 'Restore index duplicates an original work')
        works.add(member['work_id']); keys.append((member['participant_id'], member['work_id']))
    if keys != sorted(set(keys)):
        raise DataflowError('INVALID_CONTRACT', 'Restore index members must be canonical and unique')
    return value


def freeze_restore_index(value, *, bounds):
    value = copied_metadata(value, bounds=bounds)
    validate_restore_index_shape(value)
    if len(value['members']) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Restore index exceeds its original participant window')
    return _freeze(value)


def restore_index_format_bound(value, *, bounds):
    """Size this bounded metadata projection before encoding; no state reads."""
    from .dataflow_codec import _Projection
    value = freeze_restore_index(value, bounds=bounds)
    if value['schema'] == SCHEMA:
        from .control_json import control_document_format_bound
        return dict(member_count=len(value['members']), **control_document_format_bound(value, bounds=bounds))
    projection = _Projection(bounds, emit=False, exact_only=True)
    projection.json(value, 1)
    resident = 2048 * projection.nodes + 8 * projection.size
    return dict(member_count=len(value['members']), encoded_bytes=projection.size,
                decoded_upper_bytes=resident, load_peak_bytes=6 * resident + 4 * projection.size)


def encode_restore_index(value, *, bounds):
    from .recovery_contract import document
    value = freeze_restore_index(value, bounds=bounds)
    proof = restore_index_format_bound(value, bounds=bounds)
    if proof['load_peak_bytes'] > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Restore index has no original loading workspace')
    return document(_copy(value, bounds), maximum=bounds.max_control_bytes)


def validate_restore_index_binding_shape(value):
    from .dataflow_codec import _validate_payload
    _fields(value, {'schema', 'index_ref', 'member_count', 'encoded_bytes', 'decoded_upper_bytes', 'load_peak_bytes'} | _IDENTITY)
    if value['schema'] not in {v[0] for v in _VERSIONS.values()}:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown physical restore binding version')
    _identity(value)
    _validate_payload(value['index_ref'], 'ArtifactRef')
    for name in ('member_count', 'encoded_bytes', 'decoded_upper_bytes', 'load_peak_bytes'):
        _uint(value[name], positive=name != 'member_count')
    if (value['index_ref']['media_type'] != next(media for schema, media in _VERSIONS.values() if schema == value['schema']) or value['index_ref']['size_bytes'] != value['encoded_bytes']
            or (value['schema'] != BINDING_SCHEMA and (
                value['decoded_upper_bytes'] < 8 * value['encoded_bytes']
                or value['load_peak_bytes'] < 6 * value['decoded_upper_bytes'] + 4 * value['encoded_bytes']))
            or value['load_peak_bytes'] < value['decoded_upper_bytes'] + value['encoded_bytes']):
        raise DataflowError('INVALID_CONTRACT', 'Physical restore binding lacks its complete original loading proof')
    return value


def freeze_restore_index_binding(value, *, bounds):
    value = copied_metadata(value, bounds=bounds)
    validate_restore_index_binding_shape(value)
    if (value['member_count'] > bounds.max_pending_events or value['encoded_bytes'] > bounds.max_control_bytes
            or value['load_peak_bytes'] > bounds.max_resident_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Physical restore binding exceeds its original loading window')
    return _freeze(value)


def restore_index_binding(value, *, index_ref, bounds):
    """13 binds the saved index to the same authenticated image and plan."""
    from dataclasses import asdict
    value = freeze_restore_index(value, bounds=bounds)
    proof = restore_index_format_bound(value, bounds=bounds)
    return freeze_restore_index_binding(dict(schema=_VERSIONS[value['schema']][0],
        **{name: value[name] for name in _IDENTITY}, index_ref=asdict(index_ref), **proof), bounds=bounds)


def decode_restore_index(raw, *, binding, bounds):
    """Decode the authorized index, verifying its exact bytes and loading proof."""
    from .dataflow_codec import _decode_control_document
    binding = freeze_restore_index_binding(binding, bounds=bounds)
    if (type(raw) is not bytes or len(raw) != binding['encoded_bytes']
            or hashlib.sha256(raw).hexdigest() != binding['index_ref']['digest']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Restore index differs from its authenticated original reference')
    value = _decode_control_document(raw, bounds=bounds, resident_bytes=binding['load_peak_bytes'])
    value = freeze_restore_index(value, bounds=bounds)
    if (_VERSIONS[value['schema']][0] != binding['schema']
            or any(value[name] != binding[name] for name in _IDENTITY)):
        raise DataflowError('FENCED', 'Restore index changed its original recovery identity')
    actual = restore_index_format_bound(value, bounds=bounds)
    if any(actual[name] != binding[name] for name in actual):
        raise DataflowError('FENCED', 'Restore index changed its authenticated member or loading bound')
    return value


def validate_indexed_work_restore(index, *, work, restore_ref, action_id, plan_id, plan_revision, bounds):
    """Check only the current original work mapping; physical install grants no read."""
    from dataclasses import asdict
    from .dataflow_codec import wire_digest, compute_participant_id
    index = freeze_restore_index(index, bounds=bounds)
    if (index['action_id'], index['plan_id'], index['plan_revision']) != (action_id, plan_id, plan_revision):
        raise DataflowError('FENCED', 'Current work belongs to another restored plan')
    participant = compute_participant_id(work.stage_id, work.partition_id,
        work_id=work.work_id if work.chunk is not None else None)
    expected = dict(participant_id=participant, work_id=work.work_id, stage_id=work.stage_id,
        partition_id=work.partition_id, work_digest=wire_digest(work, 'PartitionWork', bounds), restore_ref=asdict(restore_ref))
    match = next((member for member in index['members'] if member['work_id'] == work.work_id), None)
    if match is None or any(match[k]!=v for k,v in expected.items()):
        raise DataflowError('FENCED', 'Current work restore is absent or differs from its authenticated index')
    return match


def restore_index_roots(value, *, bounds):
    """Enumerate the original typed image/work refs from an authenticated index.

    14 authenticates the complete index artifact before using this projection.
    Returning these refs grants neither a checkpoint ACK nor work-state reads;
    those still require 13's original image and current 15 work authority.
    """
    from .dataflow import ArtifactRef, canonical_recovery_roots
    value = freeze_restore_index(value, bounds=bounds)
    refs = [ArtifactRef(**dict(value['image_ref']))]
    for member in value['members']:
        refs.append(ArtifactRef(**dict(member['restore_ref'])))
        if value['schema'] != LEGACY_SCHEMA: refs.append(ArtifactRef(**dict(member['origin_image_ref'])))
    return canonical_recovery_roots(refs, ())[0]

# Public storage projections share the original carrier grammar.
from .chunk_restore import cut_contribution_roots, chunk_work_restore_roots


def freeze_recovery_members(values, *, bounds):
    """Validate 13's bounded authenticated selection without finding new members.

    Work/contribution stay the original immutable DTOs. Origin image references
    grant no permission to scan history; 13 authenticates the ACK dependency.
    """
    from types import MappingProxyType
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import PartitionWork,CutContribution,ArtifactRef
    from .dataflow_codec import compute_participant_id
    from .control_memory import owned_control_memory
    if type(values) not in (tuple,list) or len(values)>bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED','Recovery member selection exceeds the original window')
    if 3*owned_control_memory(values,maximum=bounds.max_resident_bytes)>bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED','Recovery member handoff exceeds original workspace')
    result=[];keys=[]
    for member in values:
        if _plain_mapping(member) is None or set(member)!={'work','participant_id','phase','origin_commit_id','origin_image_ref','assignment_epoch','contribution'}:
            raise DataflowError('INVALID_CONTRACT','Recovery member fields are not closed')
        work,contribution=member['work'],member['contribution']
        if type(work) is not PartitionWork or type(contribution) is not CutContribution or type(member['origin_image_ref']) is not ArtifactRef:
            raise DataflowError('INVALID_CONTRACT','Recovery member requires original typed values')
        participant=compute_participant_id(work.stage_id,work.partition_id,work_id=work.work_id if work.chunk is not None else None)
        _digest(member['origin_commit_id']);_uint(member['assignment_epoch'],positive=True)
        if (member['phase'] not in ('resume','parked') or member['participant_id']!=participant
                or contribution.participant_id!=participant or contribution.work_id!=work.work_id
                or contribution.assignment_epoch!=member['assignment_epoch'] or contribution.chunk!=work.chunk
                or contribution.completion_ref is not None
                or member['origin_image_ref'].media_type not in (
                    ('application/x-demiflow-recovery-image-v3', 'application/x-demiflow-recovery-member-origin-v1')
                    if member['phase'] == 'parked' else ('application/x-demiflow-recovery-image-v3',))):
            raise DataflowError('FENCED','Recovery member changed original work, phase, epoch or origin')
        keys.append((participant,work.work_id));result.append(MappingProxyType(dict(member)))
    if keys!=sorted(set(keys)) or len({k[1] for k in keys})!=len(keys):
        raise DataflowError('FENCED','Recovery selection duplicates or reorders an original work')
    return tuple(result)
