"""Reliable chunk-local fields inside the versioned original LocalBoundary.

The codec owns value shape only. Original 11/13 authenticate the work, source
ranges, actual material counts, captured progress and required coverage.
"""
from dataclasses import asdict

from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.local_boundary.v3'
MEDIA = 'application/x-demiflow-local-boundary-v3'
INPUT_SCHEMA = 'demiflow.chunk-input-cursor.v1'
_FIELDS = {'completed_digest', 'work_identity', 'input_cursor', 'input_origins', 'processed_input', 'output',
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
    completed = value['completed_digest']
    if completed is not None:
        _digest(completed)
        if work['chunk'] is None or cursor is not None or processed is not None or origins:
            _fail('completed material cannot claim active input progress')
    elif work['chunk'] is None:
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


def source_range_identity(chunk, *, role):
    """Original progress only; saving a live body may change its representation."""
    from .checkpoint import cursor_json
    return dict(role=role, domain_id=chunk.domain_id, split_ordinal=chunk.split_ordinal,
        chunk_ordinal=chunk.chunk_ordinal, start_cursor=cursor_json(chunk.start_cursor),
        end_cursor=cursor_json(chunk.end_cursor), row_count=chunk.row_count,
        last_in_split=chunk.last_in_split)


def validate_progress(value, *, bounds):
    """Closed logical capture identity, with no claim that material is saved."""
    from .local_boundary import _Budget, _fields, _digest, _uint, _cursor
    budget = _Budget(bounds)
    value = budget.copy(value)
    _fields(value, {'completed_digest', 'work_identity', 'read_position', 'processed_position', 'input_origins',
                    'output_rows', 'source_ranges'})
    work = _work_identity(value['work_identity'], budget, value['work_identity']['work_id'])
    origins = [_digest(item) for item in budget.items(value['input_origins'])]
    completed = value['completed_digest']
    if len(origins) != (0 if completed is not None else work['input_count']):
        _fail('logical original input membership differs')
    read, processed = value['read_position'], value['processed_position']
    if completed is not None:
        _digest(completed)
        if work['chunk'] is None or read is not None or processed is not None:
            _fail('completed material cannot claim active input progress')
    elif work['chunk'] is None:
        if read is not None or processed is not None:
            _fail('whole source cannot invent chunk input progress')
    else:
        for position in (read, processed):
            _fields(position, {'member_index', 'frame_position'})
            _uint(position['member_index']); _uint(position['frame_position'])
            if position['member_index'] > work['input_count'] or (
                    position['member_index'] == work['input_count'] and position['frame_position']):
                _fail('logical input cursor exceeds original membership')
        if read['member_index'] != processed['member_index'] or read['frame_position'] < processed['frame_position']:
            _fail('logical read position precedes processed progress')
    if value['output_rows'] is not None:
        _uint(value['output_rows'])
    def cursor(item):
        if type(item) is dict and set(item) == {'split_id', 'offset', 'next_sequence', 'end_of_input'}:
            item = dict(item, lease_ref=None, pending_refs=[])
        item = _cursor(item, budget)
        return {key: item[key] for key in ('split_id', 'offset', 'next_sequence', 'end_of_input')}
    # Material refs can appear in actual source cursors but do not define row progress.
    ranges, seen = [], set()
    for item in budget.items(value['source_ranges']):
        _fields(item, {'role', 'domain_id', 'split_ordinal', 'chunk_ordinal',
                       'start_cursor', 'end_cursor', 'row_count', 'last_in_split'})
        if item['role'] not in ('building', 'ready', 'retained') or work['chunk'] is not None:
            _fail('source range belongs only to its original whole source')
        _digest(item['domain_id'])
        for name in ('split_ordinal', 'chunk_ordinal', 'row_count'):
            _uint(item[name])
        item['start_cursor'], item['end_cursor'] = cursor(item['start_cursor']), cursor(item['end_cursor'])
        start, end = item['start_cursor'], item['end_cursor']
        key = item['domain_id'], item['split_ordinal'], item['chunk_ordinal']
        if (key in seen or start['split_id'] not in work['source_split_ids']
                or start['split_id'] != end['split_id'] or start['end_of_input']
                or type(item['last_in_split']) is not bool or item['last_in_split'] != end['end_of_input']
                or item['role'] == 'building' and item['last_in_split']
                or not item['row_count'] and not item['last_in_split']
                or end['next_sequence'] - start['next_sequence'] != item['row_count']):
            _fail('logical source range changed original identity or progress')
        seen.add(key)
        ranges.append(item)
    if len(ranges) > bounds.max_pending_events or sum(item['role'] == 'building' for item in ranges) > 1:
        _fail('logical source ranges exceed the original finite window')
    value['source_ranges'] = sorted(ranges, key=lambda item: (item['domain_id'], item['split_ordinal'], item['chunk_ordinal']))
    return value


def saved_progress(state, *, bounds):
    """Recover the same logical digest from explicit reliable saved fields."""
    from .dataflow import thaw_json
    from .local_boundary import _Budget
    state = thaw_json(state)
    budget = _Budget(bounds)
    parse(state, budget, work_id=state['work_identity']['work_id'])
    ranges = [source_range_identity(_typed(value, 'WorkChunk', budget), role=role)
              for role, field in (('building', 'building_chunks'), ('ready', 'ready_chunks'),
                                  ('retained', 'retained_chunks')) for value in state[field]]
    read = state['input_cursor']
    return validate_progress(dict(completed_digest=state['completed_digest'], work_identity=state['work_identity'],
        read_position=None if read is None else {key: read[key] for key in ('member_index', 'frame_position')},
        processed_position=state['processed_input'], input_origins=state['input_origins'],
        output_rows=None if state['output'] is None else state['output']['rows'], source_ranges=ranges), bounds=bounds)


def completed_identity(work, completion, *, bounds):
    """Verify original typed completion coordinates before binding its digest.

    13/15 separately authenticate current attempt/birth and capture membership.
    This closed value query grants no execution or storage permission.
    """
    from .dataflow import WorkCompletion
    from .dataflow_codec import wire_digest
    if (type(completion) is not WorkCompletion or work.chunk is None or completion.chunk != work.chunk
            or (completion.work_id, completion.stage_id, completion.partition_id) !=
               (work.work_id, work.stage_id, work.partition_id)
            or completion.sources or completion.operator_states or completion.effects):
        _fail('completed material differs from its original independent work')
    return wire_digest(completion, 'WorkCompletion', bounds)
