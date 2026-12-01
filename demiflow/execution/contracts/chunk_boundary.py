"""Reliable chunk-local fields inside the versioned original LocalBoundary.

The codec owns value shape only. Original 11/13 authenticate the work, source
ranges, actual material counts, captured progress and required coverage.
"""
from dataclasses import asdict

from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.local_boundary.v3'
MEDIA = 'application/x-demiflow-local-boundary-v3'
INPUT_SCHEMA = 'demiflow.chunk-input-cursor.v1'
_FIELDS = {'work_wire', 'input_cursor', 'processed_input', 'output',
           'building_chunks', 'ready_chunks', 'retained_chunks'}


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', 'Chunk boundary: ' + message)


def _typed(value, name, budget):
    from .dataflow_codec import decode_wire_document
    expected = ('demiflow.runtime_wire.v5' if name == 'PartitionWork'
                and type(value) is dict and type(value.get('payload')) is dict
                and value['payload'].get('chunk') is None else 'demiflow.runtime_wire.v6')
    if type(value) is not dict or value.get('schema') != expected:
        _fail('nested work values require their explicit original wire table')
    return decode_wire_document(value, type_name=name, bounds=budget.bounds)


def _reliable_work(work):
    from .dataflow import ArtifactRef
    if any(type(ref) is not ArtifactRef for ref in work.input_refs):
        _fail('recovery inputs require reliable ArtifactRef values')
    if work.chunk is not None and type(work.chunk.input_ref) is not ArtifactRef:
        _fail('recovery source lineage requires reliable material')


def parse(value, budget, *, work_id):
    """Validate explicit reliable values; never turn a peer into material."""
    from .dataflow import ArtifactRef
    from .local_boundary import _fields, _uint, _digest, _ref
    _fields(value, _FIELDS)
    work = _typed(value['work_wire'], 'PartitionWork', budget)
    if work.work_id != work_id:
        _fail('local work differs from its original boundary identity')
    _reliable_work(work)
    cursor, processed = value['input_cursor'], value['processed_input']
    if work.chunk is None:
        if not work.source_split_ids or cursor is not None or processed is not None:
            _fail('a whole source cannot claim a chunk input cursor')
    else:
        _fields(cursor, {'schema', 'work_id', 'input_refs', 'member_index', 'frame_position'})
        _fields(processed, {'member_index', 'frame_position'})
        if cursor['schema'] != INPUT_SCHEMA or _digest(cursor['work_id']) != work_id:
            _fail('input cursor differs from its original work')
        refs = tuple(ArtifactRef(**_ref(ref)) for ref in budget.items(cursor['input_refs']))
        if refs != work.input_refs or not refs:
            _fail('input cursor differs from the reliable recovery work roots')
        member, position = _uint(cursor['member_index']), _uint(cursor['frame_position'])
        consumed_member, consumed = _uint(processed['member_index']), _uint(processed['frame_position'])
        if (member > len(refs) or consumed_member != member or consumed > position
                or member == len(refs) and (position or consumed)):
            _fail('read and processed positions differ from the same fixed member')
    output = value['output']
    if output is not None:
        _fields(output, {'root_ref', 'rows', 'encoded_bytes'})
        _ref(output['root_ref'])
        _uint(output['rows'])
        _uint(output['encoded_bytes'])
    positions, total = set(), 0
    for name in ('building_chunks', 'ready_chunks', 'retained_chunks'):
        previous = None
        for wire in budget.items(value[name]):
            chunk = _typed(wire, 'WorkChunk', budget)
            total += 1
            key = chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal
            if (type(chunk.input_ref) is not ArtifactRef or work.chunk is not None
                    or chunk.start_cursor.split_id not in work.source_split_ids
                    or key in positions or previous is not None and key <= previous):
                _fail('source material repeats, reorders or leaves its original source work')
            previous = key
            positions.add(key)
        if name == 'building_chunks' and (len(value[name]) > 1 or
                value[name] and _typed(value[name][0], 'WorkChunk', budget).last_in_split):
            _fail('building material must be a single unfinished original tail')
    if total > budget.bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Source material exceeds the original pending window')
    return value


def roots(value, *, bounds):
    """Return declared typed material edges of an already checked v3 boundary."""
    from .dataflow import ArtifactRef
    from .dataflow_codec import decode_wire_document
    work = decode_wire_document(value['work_wire'], type_name='PartitionWork', bounds=bounds)
    result = list(work.input_refs)
    chunks = [] if work.chunk is None else [work.chunk]
    for name in ('building_chunks', 'ready_chunks', 'retained_chunks'):
        chunks.extend(decode_wire_document(wire, type_name='WorkChunk', bounds=bounds) for wire in value[name])
    for chunk in chunks:
        result.append(chunk.input_ref)
        for cursor in (chunk.start_cursor, chunk.end_cursor):
            result.extend(cursor.pending_refs)
            if cursor.lease_ref is not None:
                result.append(cursor.lease_ref)
    if value['output'] is not None:
        result.append(ArtifactRef(**value['output']['root_ref']))
    return tuple(asdict(ref) for ref in result)
