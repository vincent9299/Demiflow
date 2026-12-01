"""Reliable chunk-local fields inside the versioned original LocalBoundary.

The codec owns value shape only. Original 11/13 authenticate the work, source
ranges, actual material counts, captured progress and required coverage.
"""
from dataclasses import asdict

from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.local_boundary.v3'
MEDIA = 'application/x-demiflow-local-boundary-v3'
INPUT_SCHEMA = 'demiflow.chunk-input-cursor.v1'
_FIELDS = {'work_identity', 'input_cursor', 'input_origins', 'processed_input', 'output',
           'building_chunks', 'ready_chunks', 'retained_chunks'}


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', 'Chunk boundary: ' + message)


def _typed(value, name, budget):
    from .dataflow_codec import decode_wire_document
    if type(value) is not dict or value.get('schema') != 'demiflow.runtime_wire.v6':
        _fail('nested work values require their explicit original wire table')
    return decode_wire_document(value, type_name=name, bounds=budget.bounds)


def work_identity(work):
    """Project original immutable coordinates without a live/material body claim."""
    from .dataflow import PartitionWork
    from .checkpoint import cursor_json
    if type(work) is not PartitionWork:
        _fail('identity requires an original typed work')
    chunk = work.chunk
    return dict(work_id=work.work_id, stage_id=work.stage_id, partition_id=work.partition_id,
        source_split_ids=list(work.source_split_ids), input_count=len(work.input_refs),
        chunk=None if chunk is None else dict(domain_id=chunk.domain_id,
            split_ordinal=chunk.split_ordinal, chunk_ordinal=chunk.chunk_ordinal,
            start_cursor=cursor_json(chunk.start_cursor), end_cursor=cursor_json(chunk.end_cursor),
            row_count=chunk.row_count, last_in_split=chunk.last_in_split))


def _work_identity(value, budget, work_id):
    from .local_boundary import _fields, _id, _digest, _uint, _cursor
    _fields(value, {'work_id', 'stage_id', 'partition_id', 'source_split_ids', 'input_count', 'chunk'})
    if _digest(value['work_id']) != work_id:
        _fail('local work differs from its original boundary identity')
    _id(value['stage_id']); _id(value['partition_id'])
    splits = [_digest(item) for item in budget.items(value['source_split_ids'])]
    count = _uint(value['input_count'])
    if len(splits) != len(set(splits)) or count > budget.bounds.max_pending_events:
        _fail('work members exceed or repeat their original finite window')
    part = value['chunk']
    if part is None:
        if not splits or count:
            _fail('whole source requires original splits and no chunk input')
    else:
        _fields(part, {'domain_id', 'split_ordinal', 'chunk_ordinal', 'start_cursor',
                      'end_cursor', 'row_count', 'last_in_split'})
        _digest(part['domain_id'])
        for name in ('split_ordinal', 'chunk_ordinal', 'row_count'):
            _uint(part[name])
        start, end = _cursor(part['start_cursor'], budget), _cursor(part['end_cursor'], budget)
        if (type(part['last_in_split']) is not bool or start['end_of_input']
                or part['last_in_split'] != end['end_of_input']
                or start['split_id'] != end['split_id']
                or end['next_sequence'] - start['next_sequence'] != part['row_count']
                or part['row_count'] == 0 and not part['last_in_split'] or not count):
            _fail('chunk identity changed original source range or input membership')
    return value


def parse(value, budget, *, work_id):
    """Validate explicit reliable values; never turn a peer into material."""
    from .dataflow import ArtifactRef
    from .local_boundary import _fields, _uint, _digest, _ref
    _fields(value, _FIELDS)
    work = _work_identity(value['work_identity'], budget, work_id)
    cursor, processed = value['input_cursor'], value['processed_input']
    origins = [_digest(item) for item in budget.items(value['input_origins'])]
    if work['chunk'] is None:
        if cursor is not None or processed is not None or origins:
            _fail('a whole source cannot claim a chunk input cursor')
    else:
        _fields(cursor, {'schema', 'work_id', 'input_refs', 'member_index', 'frame_position'})
        _fields(processed, {'member_index', 'frame_position'})
        if cursor['schema'] != INPUT_SCHEMA or _digest(cursor['work_id']) != work_id:
            _fail('input cursor differs from its original work')
        refs = tuple(ArtifactRef(**_ref(ref)) for ref in budget.items(cursor['input_refs']))
        if len(refs) != work['input_count'] or len(origins) != len(refs):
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
            if (type(chunk.input_ref) is not ArtifactRef or work['chunk'] is not None
                    or chunk.start_cursor.split_id not in work['source_split_ids']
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
    cursor = value['input_cursor']
    result = [] if cursor is None else [ArtifactRef(**ref) for ref in cursor['input_refs']]
    chunks = []
    identity = value['work_identity']['chunk']
    if identity is not None:
        for position in (identity['start_cursor'], identity['end_cursor']):
            result.extend(ArtifactRef(**ref) for ref in position['pending_refs'])
            if position['lease_ref'] is not None:
                result.append(ArtifactRef(**position['lease_ref']))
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
