"""Closed original-work restore carrier; no execution or ACK authority."""

from .dataflow import CutContribution, ChunkFrontier, PartitionWork
from .dataflow_codec import (
    encode_wire, decode_wire_document, compute_participant_id,
    _decode_control_document, _measure_document,
)
from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.chunk_work_restore.v1'
MEDIA = 'application/x-demiflow-cut-contribution-v6'


def _validate(contribution, frontier, work):
    if (type(contribution) is not CutContribution or type(work) is not PartitionWork
            or contribution.schema != 'demiflow.dataflow_cut_contribution.v6'
            or contribution.work_id != work.work_id or contribution.chunk != work.chunk
            or contribution.completion_ref is not None or contribution.local_boundary_ref is None
            or contribution.participant_id != compute_participant_id(work.stage_id, work.partition_id,
                **({'work_id': work.work_id} if work.chunk is not None else {}))
            or tuple(cursor.split_id for cursor in contribution.sources) != work.source_split_ids):
        raise DataflowError('FENCED', 'Chunk restore differs from its original active work')
    if work.chunk is not None:
        if frontier is not None:
            raise DataflowError('FENCED', 'Compute restore cannot acquire a source window')
    elif (not work.source_split_ids or type(frontier) is not ChunkFrontier
            or not set(work.source_split_ids) <= {cursor.split_id for cursor in frontier.source_cursors}
            or tuple(cursor for cursor in frontier.source_cursors if cursor.split_id in work.source_split_ids)
               != contribution.sources):
        raise DataflowError('FENCED', 'Source restore lacks its exact confirmed cursor window')


def chunk_restore_format_bound(contribution, source_frontier, *, work, bounds):
    """Pure encoded/decoded ceilings for the exact closed original-work carrier."""
    from .dataflow_codec import _project_payload, _frame_schema
    from .record_codec import _json_shape, metadata_structure_bound
    _validate(contribution, source_frontier, work)
    def frame(value, kind):
        payload = _project_payload(value, kind, bounds=bounds)
        return dict(schema=_frame_schema(kind, payload), type=kind, payload=payload)
    value = dict(schema=SCHEMA, contribution=frame(contribution, 'CutContribution'),
        source_frontier=None if source_frontier is None else frame(source_frontier, 'ChunkFrontier'))
    _measure_document(value, bounds)
    return _json_shape(value, bounds.max_control_bytes)[0], metadata_structure_bound(value)


def encode_chunk_restore(contribution, source_frontier, *, work, bounds):
    """Encode one original contribution and, for a source only, its bounded domain."""
    maximum, _ = chunk_restore_format_bound(contribution, source_frontier, work=work, bounds=bounds)
    contribution_raw = encode_wire(contribution, type_name='CutContribution', bounds=bounds)
    frontier_raw = (b'null' if source_frontier is None else
                    encode_wire(source_frontier, type_name='ChunkFrontier', bounds=bounds))
    head = b'{"schema":"' + SCHEMA.encode() + b'","contribution":'
    middle = b',"source_frontier":'
    size = len(head) + len(contribution_raw) + len(middle) + len(frontier_raw) + 1
    if size > maximum or maximum > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk restore exceeds its original control bound')
    # Admit the complete envelope before allocating its contiguous bytes.
    return b''.join((head, contribution_raw, middle, frontier_raw, b'}'))


def decode_chunk_restore(raw, *, work, bounds):
    """Decode a registered reference; callers independently own current-work authorization."""
    if type(raw) is not bytes or len(raw) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk restore exceeds its original control bound')
    value = _decode_control_document(raw, bounds=bounds, resident_bytes=bounds.max_resident_bytes)
    _measure_document(value, bounds)
    if (type(value) is not dict or set(value) != {'schema', 'contribution', 'source_frontier'}
            or value['schema'] != SCHEMA):
        raise DataflowError('INVALID_CONTRACT', 'Unknown chunk restore carrier')
    def typed(item, name):
        return decode_wire_document(item, type_name=name, bounds=bounds)
    contribution = typed(value['contribution'], 'CutContribution')
    frontier = None if value['source_frontier'] is None else typed(value['source_frontier'], 'ChunkFrontier')
    _validate(contribution, frontier, work)
    return contribution, frontier


def cut_contribution_roots(value, *, bounds):
    """All typed v4/v5/v6/v7 contribution refs, with no business JSON root guessing."""
    from .dataflow_codec import wire_artifact_roots, _project_payload, _frame_schema
    from .bounded_values import copied, decoded
    if type(value) is CutContribution:
        payload=_project_payload(value,'CutContribution',bounds=bounds)
        frame=dict(schema=_frame_schema('CutContribution',payload),type='CutContribution',payload=payload)
    else:
        frame=decoded(value,bounds=bounds) if type(value) is bytes else copied(value,bounds=bounds)
    return wire_artifact_roots(frame,type_name='CutContribution',bounds=bounds)


def chunk_work_restore_roots(value, *, bounds):
    """Root the real chunk carrier, including its independently frozen source window."""
    from .bounded_values import copied, decoded
    from .dataflow_codec import wire_artifact_roots
    from .dataflow import canonical_recovery_roots
    value=decoded(value,bounds=bounds) if type(value) is bytes else copied(value,bounds=bounds)
    if type(value) is not dict or set(value)!={'schema','contribution','source_frontier'} or value['schema']!=SCHEMA:
        raise DataflowError('INVALID_CONTRACT','Unknown original chunk restore carrier')
    contribution=decode_wire_document(value['contribution'],type_name='CutContribution',bounds=bounds)
    if contribution.schema!='demiflow.dataflow_cut_contribution.v6':
        raise DataflowError('INVALID_CONTRACT','Chunk restore requires the original v6 contribution')
    if contribution.completion_ref is not None or contribution.local_boundary_ref is None or contribution.chunk is None and value['source_frontier'] is None:
        raise DataflowError('FENCED','Restore carrier lacks its original active boundary or source window')
    roots=list(cut_contribution_roots(value['contribution'],bounds=bounds))
    if value['source_frontier'] is not None:
        frontier=decode_wire_document(value['source_frontier'],type_name='ChunkFrontier',bounds=bounds)
        if contribution.chunk is not None or tuple(cursor for cursor in frontier.source_cursors
            if cursor.split_id in {c.split_id for c in contribution.sources})!=contribution.sources:
            raise DataflowError('FENCED','Source frontier changed the original contribution cursor window')
        roots.extend(wire_artifact_roots(value['source_frontier'],type_name='ChunkFrontier',bounds=bounds))
    return canonical_recovery_roots(roots,())[0]
