"""Minimal original member evidence, authenticated only by the current ACK.

The old image digest is provenance, never a retained image reference. This
codec performs no IO and cannot grant restore, publication or GC authority.
"""
from types import MappingProxyType

from .dataflow_errors import DataflowError
from .local_boundary import _digest, _uint

SCHEMA = 'demiflow.recovery_member_origin.v1'
MEDIA = 'application/x-demiflow-recovery-member-origin-v1'
_FIELDS = frozenset({'schema', 'run_id', 'action_id', 'plan_id', 'plan_revision',
    'origin_commit_id', 'origin_sequence', 'origin_cut_id', 'origin_image_digest',
    'participant_id', 'work', 'assignment_epoch', 'contribution'})
_ANCESTOR_MEDIA = ('application/x-demiflow-recovery-image-',
    'application/x-demiflow-recovery-member-origin-',
    'application/x-demiflow-participant-restore-index-')


def _frame(value, name, bounds):
    from .dataflow_codec import _project_payload, _frame_schema
    payload = _project_payload(value, name, bounds=bounds)
    return dict(schema=_frame_schema(name, payload), type=name, payload=payload)


def _validate(value, bounds):
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import PartitionWork, CutContribution, _ident
    from .dataflow_codec import (compute_participant_id, compute_chunk_work_id,
        compute_whole_work_id, validate_dataflow_record)
    from .control_memory import owned_control_memory
    if _plain_mapping(value) is None or set(value) != _FIELDS or value['schema'] != SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Unknown or open recovery member origin')
    owned_control_memory(value, maximum=bounds.max_resident_bytes)
    for name in ('run_id', 'action_id', 'participant_id'):
        _ident(value[name], name)
    for name in ('plan_id', 'origin_commit_id', 'origin_cut_id', 'origin_image_digest'):
        _digest(value[name])
    _uint(value['plan_revision']); _uint(value['origin_sequence'])
    _uint(value['assignment_epoch'], positive=True)
    work, contribution = value['work'], value['contribution']
    if type(work) is not PartitionWork or type(contribution) is not CutContribution:
        raise DataflowError('INVALID_CONTRACT', 'Origin requires the original work and contribution DTOs')
    validate_dataflow_record(work, type_name='PartitionWork', bounds=bounds)
    validate_dataflow_record(contribution, type_name='CutContribution', bounds=bounds)
    participant = compute_participant_id(work.stage_id, work.partition_id,
        work_id=work.work_id if work.chunk is not None else None)
    coordinates = (value['action_id'], value['plan_revision'], work.stage_id, work.partition_id)
    expected = (compute_whole_work_id(*coordinates) if work.chunk is None else
        compute_chunk_work_id(*coordinates, work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal))
    if (work.work_id != expected or value['participant_id'] != participant
            or contribution.participant_id != participant or contribution.work_id != work.work_id
            or contribution.cut_id != value['origin_cut_id']
            or contribution.assignment_epoch != value['assignment_epoch']
            or contribution.chunk != work.chunk or contribution.completion_ref is not None
            or tuple(c.split_id for c in contribution.sources) != work.source_split_ids):
        raise DataflowError('FENCED', 'Origin changed its active work, cut, epoch or original input range')
    if work.chunk is not None and (work.chunk.input_ref not in work.input_refs or any(
            c.next_sequence < work.chunk.start_cursor.next_sequence
            or c.next_sequence > work.chunk.end_cursor.next_sequence
            or c.end_of_input and not work.chunk.last_in_split for c in contribution.sources)):
        raise DataflowError('FENCED', 'Origin source position lies outside its original work chunk')
    return value


def _roots(value, bounds):
    from .dataflow import canonical_recovery_roots
    from .dataflow_codec import wire_artifact_roots
    roots = []
    for key, name in (('work', 'PartitionWork'), ('contribution', 'CutContribution')):
        roots.extend(wire_artifact_roots(_frame(value[key], name, bounds), type_name=name, bounds=bounds))
    if any(ref.media_type.startswith(_ANCESTOR_MEDIA) for ref in roots):
        raise DataflowError('INVALID_CONTRACT', 'Minimal origin cannot retain an ancestor image or projection')
    return canonical_recovery_roots(roots, ())[0]


def encode_recovery_member_origin(value, *, bounds):
    """Encode one original active member with no whole-image/ancestor roots."""
    from .recovery_contract import document
    from .bounded_values import copied_metadata
    _validate(value, bounds); _roots(value, bounds)
    projected = dict(value)
    projected['work'] = _frame(value['work'], 'PartitionWork', bounds)
    projected['contribution'] = _frame(value['contribution'], 'CutContribution', bounds)
    projected = copied_metadata(projected, bounds=bounds)
    return document(projected, maximum=bounds.max_control_bytes)


def decode_recovery_member_origin(raw, *, bounds):
    """Decode strict bytes to immutable original work/contribution DTOs."""
    from .dataflow_codec import _decode_control_document, decode_wire_document
    value = _decode_control_document(raw, bounds=bounds, resident_bytes=bounds.max_resident_bytes)
    if type(value) is not dict or set(value) != _FIELDS:
        raise DataflowError('INVALID_CONTRACT', 'Recovery origin fields are not closed')
    for key, name in (('work', 'PartitionWork'), ('contribution', 'CutContribution')):
        value[key] = decode_wire_document(value[key], type_name=name, bounds=bounds)
    _validate(value, bounds); _roots(value, bounds)
    return MappingProxyType(value)


def recovery_member_origin_roots(value, *, bounds):
    """Return only actual typed work/contribution materials, without IO or ACK."""
    from demiflow.resources.contracts import _plain_mapping
    if type(value) is bytes:
        value = decode_recovery_member_origin(value, bounds=bounds)
    elif _plain_mapping(value) is not None and type(value.get('work')) in (dict, MappingProxyType):
        # 14 passes the authenticated document it already decoded; reuse the
        # original wire frames instead of encoding and parsing them again.
        from .bounded_values import copied_metadata
        from .dataflow_codec import decode_wire_document
        value = copied_metadata(value, bounds=bounds)
        if set(value) != _FIELDS:
            raise DataflowError('INVALID_CONTRACT', 'Recovery origin fields are not closed')
        for key, name in (('work', 'PartitionWork'), ('contribution', 'CutContribution')):
            value[key] = decode_wire_document(value[key], type_name=name, bounds=bounds)
    _validate(value, bounds)
    return _roots(value, bounds)
