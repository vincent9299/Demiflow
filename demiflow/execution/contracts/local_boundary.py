"""D14 local capture descriptions and immutable registration identities.

This module validates bounded values, never a processing frontier, permission,
physical holder or recoverability claim. The original 03/11 delivery ledger and
13 material checks must prove each compressed prefix. Live peer locators belong
only to attempt-bound completion registration, never a durable LocalBoundary.
"""
from __future__ import annotations

from collections.abc import Mapping
import hashlib
import json
import re
from types import MappingProxyType

from .dataflow_errors import DataflowError
from .recovery_contract import MAX_DOCUMENT_BYTES, RecoveryContractError, _document_size, document, identifier, identity

LOCAL_BOUNDARY_SCHEMA = 'demiflow.local_boundary.v1'
LOCAL_BOUNDARY_MEDIA = 'application/x-demiflow-local-boundary-v1'
LOCAL_BOUNDARY_SCHEMA_V2 = 'demiflow.local_boundary.v2'
LOCAL_BOUNDARY_MEDIA_V2 = 'application/x-demiflow-local-boundary-v2'
LOCAL_BOUNDARY_SCHEMA_V3 = 'demiflow.local_boundary.v3'
LOCAL_BOUNDARY_MEDIA_V3 = 'application/x-demiflow-local-boundary-v3'
LOCAL_BOUNDARY_SCHEMA_V4 = 'demiflow.local_boundary.v4'
LOCAL_BOUNDARY_MEDIA_V4 = 'application/x-demiflow-local-boundary-v4'
COMPLETED_BOUNDARY_SCHEMA = 'demiflow.completed_boundary.v1'
COMPLETED_BOUNDARY_MEDIA = 'application/vnd.demiflow.completed_boundary.v1'
COMPLETED_SOURCE_BOUNDARY_SCHEMA = 'demiflow.completed_source_boundary.v1'
COMPLETED_SOURCE_BOUNDARY_MEDIA = 'application/vnd.demiflow.completed_source_boundary.v1'
COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2 = 'demiflow.completed_source_boundary.v2'
COMPLETED_SOURCE_BOUNDARY_MEDIA_V2 = 'application/vnd.demiflow.completed_source_boundary.v2'
COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES = (COMPLETED_SOURCE_BOUNDARY_MEDIA, COMPLETED_SOURCE_BOUNDARY_MEDIA_V2)
LOGICAL_FRONTIER_SCHEMA_V2 = 'demiflow.logical_output_frontier.v2'
_MAX_INT = 2**63 - 1
_REF_KEYS = {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}
_CURSOR_KEYS = {'split_id', 'offset', 'next_sequence', 'end_of_input', 'lease_ref', 'pending_refs'}
_BLOCK_KEYS = {'delivery_id', 'block_id', 'first_route_sequence', 'last_route_sequence', 'row_count', 'rows'}
_BOUNDARY_KEYS = {'schema', 'cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs', 'gaps', 'state_ids'}


def _fail(message, code='INVALID_CONTRACT'):
    raise DataflowError(code, 'Local boundary: ' + message)


def _uint(value, *, positive=False):
    if type(value) is not int or not int(positive) <= value <= _MAX_INT:
        _fail('integer is outside its finite range')
    return value


def _id(value):
    try:
        return identifier(value)
    except RecoveryContractError:
        _fail('invalid original identifier')


def _digest(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{64}', value) is None:
        _fail('invalid digest')
    return value


def _fields(value, names):
    if type(value) is not dict or set(value) != set(names):
        _fail('unexpected or missing fields')
    return value


def _freeze(value):
    if type(value) is dict:
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if type(value) is list:
        return tuple(_freeze(item) for item in value)
    return value


class _Budget:
    def __init__(self, bounds, *, durable=True):
        from .dataflow import Bounds
        if type(bounds) is not Bounds:
            _fail('explicit Bounds are required')
        self.bounds, self.durable = bounds, durable
        self.limit = min(bounds.max_control_bytes, bounds.max_state_bytes, MAX_DOCUMENT_BYTES)
        self.entries = 0

    def copy(self, value):
        """Bound the original graph before copying or parsing its containers."""
        from .dataflow_codec import _scan_depth, _no_duplicate_keys, _reject_constant
        if type(value) is bytes:
            if len(value) > self.limit:
                _fail('document exceeds byte budget', 'BUDGET_EXCEEDED')
            try:
                _scan_depth(value, min(self.bounds.max_depth, 32))
                value = json.loads(value.decode('utf-8'), object_pairs_hook=_no_duplicate_keys,
                                   parse_constant=_reject_constant)
            except (ValueError, UnicodeError, RecursionError) as error:
                _fail('invalid JSON: ' + str(error))
        # Admit the entire original graph before allocating its copied tree.
        # Exact encoded size preserves the original local-document ceiling;
        # the wire DTO's separate conservative estimate is not this format.
        from dataclasses import replace
        from .dataflow_codec import _Projection
        projection = _Projection(replace(self.bounds, max_control_bytes=self.limit),
                                 emit=False, exact_only=True)
        measuring = set()

        def measure(item, depth):
            if type(item) not in (dict, MappingProxyType, list, tuple):
                return projection.json(item, depth)
            if id(item) in measuring:
                _fail('cyclic document')
            measuring.add(id(item))
            try:
                if type(item) in (dict, MappingProxyType):
                    return projection.plain_map(item, measure, depth)
                return projection.sequence(item, measure, depth)
            finally:
                measuring.remove(id(item))

        try:
            measure(value, 0)
        finally:
            measuring.clear()
            measure = None
        nodes, active = 0, set()

        def visit(item, depth):
            nonlocal nodes
            nodes += 1
            if depth > min(self.bounds.max_depth, 32) or nodes > 65536:
                _fail('document exceeds structural budget', 'BUDGET_EXCEEDED')
            if type(item) in (dict, MappingProxyType, list, tuple):
                if id(item) in active:
                    _fail('cyclic document')
                if len(item) > 16384:
                    _fail('collection exceeds structural budget', 'BUDGET_EXCEEDED')
                active.add(id(item))
                try:
                    if type(item) in (dict, MappingProxyType):
                        if any(type(key) is not str for key in item):
                            _fail('document keys must be strings')
                        if self.durable and item.get('schema') in ('demiflow.peer.v1', 'demiflow.peer.v2'):
                            _fail('durable boundary cannot contain a live peer')
                        return {key: visit(child, depth + 1) for key, child in item.items()}
                    return [visit(child, depth + 1) for child in item]
                finally:
                    active.remove(id(item))
            if type(item) is int and item.bit_length() > self.limit * 4:
                _fail('integer encoding exceeds byte budget', 'BUDGET_EXCEEDED')
            if type(item) is str and len(item) > self.limit:
                _fail('text exceeds byte budget', 'BUDGET_EXCEEDED')
            if type(item) not in (str, int, bool, float, type(None)):
                _fail('only immutable JSON descriptions are accepted')
            return item

        try:
            result = visit(value, 0)
        finally:
            active.clear()
            visit = None
        # The detached tree is private and contains only closed JSON values.
        # Check its final exact size without allocating a serialized copy that
        # no caller consumes. Actual encoding remains in raw()/document().
        try:
            _document_size(result, self.limit)
        except (RecoveryContractError, ValueError) as error:
            code = 'BUDGET_EXCEEDED' if 'budget' in str(error) else 'INVALID_CONTRACT'
            _fail(str(error), code)
        return result

    def raw(self, value):
        try:
            return document(value, self.limit)
        except (RecoveryContractError, ValueError) as error:
            code = 'BUDGET_EXCEEDED' if 'budget' in str(error) else 'INVALID_CONTRACT'
            _fail(str(error), code)

    def items(self, value, *, states=False):
        if type(value) is not list:
            _fail('collection must be an array')
        if states:
            if len(value) > self.bounds.max_nodes:
                _fail('state members exceed node budget', 'BUDGET_EXCEEDED')
        else:
            self.entries += len(value)
            if self.entries > self.bounds.max_pending_events:
                _fail('combined range metadata exceeds pending budget', 'BUDGET_EXCEEDED')
        return value


def _sorted_unique(values, key=lambda value: value):
    result = sorted(values, key=key)
    keys = [key(value) for value in result]
    if any(left == right for left, right in zip(keys, keys[1:])):
        _fail('duplicate member identity')
    return result


def _ids(value, budget):
    return _sorted_unique([_id(item) for item in budget.items(value, states=True)])


def _ref(value):
    from .dataflow_codec import artifact_reference_from_fields, artifact_reference_fields
    _fields(value, _REF_KEYS)
    return artifact_reference_fields(artifact_reference_from_fields(value))


def _ref_key(value):
    return tuple(value[name] for name in ('store_id', 'key', 'digest', 'size_bytes', 'media_type'))


def _cursor(value, budget):
    from .dataflow import SourceCursor
    from .dataflow_codec import artifact_reference_from_fields
    _fields(value, _CURSOR_KEYS)
    _digest(value['split_id'])
    _uint(value['next_sequence'])
    lease = None if value['lease_ref'] is None else _ref(value['lease_ref'])
    refs = [_ref(item) for item in budget.items(value['pending_refs'])]
    # Preserve original cursor order and offset semantics, including opaque ints.
    SourceCursor(value['split_id'], value['offset'], value['next_sequence'], value['end_of_input'],
                 artifact_reference_from_fields(lease) if lease is not None else None,
                 tuple(artifact_reference_from_fields(item) for item in refs))
    return {**value, 'lease_ref': lease, 'pending_refs': refs}


def _port(value):
    _fields(value, ('occurrence_id', 'input_port'))
    _id(value['occurrence_id'])
    if value['input_port'] is not None:
        _id(value['input_port'])
    return value


def _stream(value):
    if type(value) is not dict:
        _fail('stream must be a closed object')
    if value.get('kind') == 'source':
        _fields(value, ('kind', 'source_id', 'split_id', 'source_version'))
        for name in ('source_id', 'split_id', 'source_version'):
            _digest(value[name])
    elif value.get('kind') == 'edge':
        _fields(value, ('kind', 'edge_id', 'producer_partition', 'target_partition', 'route_epoch'))
        for name in ('edge_id', 'producer_partition', 'target_partition'):
            _id(value[name])
        _uint(value['route_epoch'])
    else:
        _fail('unsupported stream kind')
    return value


def checkpoint_stream_id(stream):
    """Derive a stream description key, without changing source or route IDs."""
    value = dict(stream) if isinstance(stream, Mapping) else stream
    return identity(['checkpoint-stream-v1', _stream(value)])


def checkpoint_input_id(work_id, port, stream):
    """Identify an actual work input port and original source/directed edge."""
    return identity(['checkpoint-input-v1', _digest(work_id), _port(dict(port)), checkpoint_stream_id(stream)])


def checkpoint_source_version(snapshot):
    """Hash the original sealed source facts; this does not read the source."""
    from .dataflow import SourceSnapshot, thaw_json
    from .dataflow_codec import artifact_reference_fields
    if type(snapshot) is not SourceSnapshot:
        _fail('source version requires the original SourceSnapshot')
    return identity(['checkpoint-source-version-v1', snapshot.source_id, snapshot.kind,
                     thaw_json(snapshot.immutable_identity),
                     artifact_reference_fields(snapshot.manifest_ref) if snapshot.manifest_ref is not None else None])


def _intervals(values, budget, *, maximum=_MAX_INT, floor=0):
    pairs = []
    for pair in budget.items(values):
        if type(pair) is not list or len(pair) != 2:
            _fail('range must have exactly two endpoints')
        start, end = map(_uint, pair)
        if not floor <= start < end <= maximum:
            _fail('range is empty, reversed or outside its original bound')
        pairs.append([start, end])
    merged = []
    for start, end in sorted(pairs):
        if merged and start < merged[-1][1]:
            _fail('ranges overlap')
        if merged and start == merged[-1][1]:
            merged[-1][1] = end
        else:
            merged.append([start, end])
    return merged


def _block_key(value):
    return (value['first_route_sequence'], value['last_route_sequence'], value['delivery_id'], value['block_id'])


def _block(value, budget, *, end_only=False):
    _fields(value, _BLOCK_KEYS - ({'rows'} if end_only else set()))
    _digest(value['delivery_id'])
    _digest(value['block_id'])
    first, last, count = (_uint(value['first_route_sequence']), _uint(value['last_route_sequence']),
                          _uint(value['row_count'], positive=True))
    if first > last or count > last - first + 1:
        _fail('block count differs from its permitted original route span')
    if not end_only:
        rows = _intervals(value['rows'], budget, maximum=count)
        if not rows:
            _fail('block coverage must be nonempty')
        return {**value, 'rows': rows}
    return value


def _coverage(value, budget):
    if type(value) is not dict:
        _fail('coverage must be a closed object')
    if value.get('kind') == 'source':
        _fields(value, ('kind', 'through', 'complete'))
        through = _uint(value['through'])
        complete = _intervals(value['complete'], budget, floor=through)
        while complete and complete[0][0] == through:
            through = complete.pop(0)[1]
        return dict(kind='source', through=through, complete=complete)
    if value.get('kind') == 'finite':
        _fields(value, ('kind', 'manifest_ref', 'ranges'))
        return dict(kind='finite', manifest_ref=_ref(value['manifest_ref']), ranges=_intervals(value['ranges'], budget))
    if value.get('kind') != 'edge':
        _fail('unsupported coverage kind')
    _fields(value, ('kind', 'through_route', 'blocks'))
    through = _uint(value['through_route'])
    blocks = _sorted_unique([_block(item, budget) for item in budget.items(value['blocks'])], _block_key)
    _block_chain(blocks, through)
    # Deliberately do not promote this prefix from first/last or block counts.
    return dict(kind='edge', through_route=through, blocks=blocks)


def _block_chain(blocks, through=0):
    seen = set()
    last = through - 1
    for block in blocks:
        if block['delivery_id'] in seen or block['first_route_sequence'] <= last:
            _fail('block chain repeats, overlaps or crosses its claimed prefix')
        seen.add(block['delivery_id'])
        last = block['last_route_sequence']


def _source_ranges(value):
    return ([[0, value['through']]] if value['through'] else []) + value['complete']


def _contains_ranges(container, selected):
    return all(any(a <= start and end <= b for a, b in container) for start, end in selected)


def _intersect_ranges(left, right):
    return any(a < d and c < b for a, b in left for c, d in right)


def _same_block(left, right):
    return all(left[key] == right[key] for key in _BLOCK_KEYS - {'rows'})


def _contains(container, selected):
    if container['kind'] != selected['kind']:
        return False
    if container['kind'] == 'source':
        return _contains_ranges(_source_ranges(container), _source_ranges(selected))
    if container['kind'] == 'finite':
        return (not selected['ranges'] and container['manifest_ref'] is None
                or container['manifest_ref'] == selected['manifest_ref']
                and _contains_ranges(container['ranges'], selected['ranges']))
    if selected['through_route'] > container['through_route']:
        return False
    by_id = {item['delivery_id']: item for item in container['blocks']}
    for block in selected['blocks']:
        if block['last_route_sequence'] < container['through_route']:
            continue  # Domain owner must first prove this declared prefix.
        original = by_id.get(block['delivery_id'])
        if original is None or not _same_block(original, block) or not _contains_ranges(original['rows'], block['rows']):
            return False
    return True


def _intersects(left, right):
    if left['kind'] != right['kind']:
        _fail('coverage kinds differ for the same input')
    if left['kind'] == 'source':
        return _intersect_ranges(_source_ranges(left), _source_ranges(right))
    if left['kind'] == 'finite':
        if left['manifest_ref'] != right['manifest_ref']:
            _fail('finite ranges change their original manifest')
        return _intersect_ranges(left['ranges'], right['ranges'])
    if left['through_route'] and right['through_route']:
        return True
    by_id = {item['delivery_id']: item for item in left['blocks']}
    for block in right['blocks']:
        if block['first_route_sequence'] < left['through_route']:
            return True
        old = by_id.get(block['delivery_id'])
        if old is not None:
            if not _same_block(old, block):
                _fail('the same delivery changes its original block')
            if _intersect_ranges(old['rows'], block['rows']):
                return True
    return any(item['first_route_sequence'] < right['through_route'] for item in left['blocks'])


def _union_ranges(ranges):
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(end, merged[-1][1])
        else:
            merged.append([start, end])
    return merged


def _union_coverages(values, kind):
    if kind == 'source':
        ranges = _union_ranges([pair for value in values for pair in _source_ranges(value)])
        through = ranges.pop(0)[1] if ranges and ranges[0][0] == 0 else 0
        return dict(kind=kind, through=through, complete=ranges)
    if kind == 'finite':
        ref = values[0]['manifest_ref'] if values else None
        if any(value['manifest_ref'] != ref for value in values):
            _fail('finite input slices change their original manifest')
        return dict(kind='finite', manifest_ref=ref, ranges=_union_ranges([pair for value in values for pair in value['ranges']]))
    through = max((value['through_route'] for value in values), default=0)
    blocks = {}
    for value in values:
        for block in value['blocks']:
            if block['last_route_sequence'] < through:
                continue
            if block['first_route_sequence'] < through:
                _fail('a compressed prefix splits an original block')
            key = block['delivery_id']
            previous = blocks.get(key)
            if previous is not None and not _same_block(previous, block):
                _fail('input slices change the same original delivery')
            blocks[key] = {**block, 'rows': _union_ranges(block['rows'] + (previous['rows'] if previous else []))}
    return dict(kind=kind, through_route=through, blocks=sorted(blocks.values(), key=_block_key))


def _material_key(value):
    return (_ref_key(value['data_ref']), value['frame_start'], value['frame_end'], value['kind'],
            value.get('sequence_start', -1), value.get('delivery_id', ''),
            value.get('block_id', ''), value.get('block_row_start', -1))


def _material(value):
    if type(value) is not dict:
        _fail('material must be a closed object')
    common = {'kind', 'data_ref', 'frame_start', 'frame_end'}
    if value.get('kind') == 'source':
        _fields(value, common | {'sequence_start'})
        _uint(value['sequence_start'])
    elif value.get('kind') == 'finite':
        _fields(value, common)
    elif value.get('kind') == 'block':
        _fields(value, common | {'delivery_id', 'block_id', 'block_row_start'})
        _digest(value['delivery_id'])
        _digest(value['block_id'])
        _uint(value['block_row_start'])
    else:
        _fail('unsupported material kind')
    start, end = _uint(value['frame_start']), _uint(value['frame_end'])
    offset = value.get('sequence_start', value.get('block_row_start', 0))
    if start >= end or offset + end - start > _MAX_INT:
        _fail('material range is empty, reversed or overflows')
    return {**value, 'data_ref': _ref(value['data_ref'])}


def _materials(value, budget):
    result = _sorted_unique([_material(item) for item in budget.items(value)], _material_key)
    # A physical root can be read once for each original stream. Within one
    # material set it cannot masquerade as multiple overlapping frame slices.
    last = {}
    for item in result:
        key = _ref_key(item['data_ref'])
        if item['frame_start'] < last.get(key, 0):
            _fail('material frame ranges overlap')
        last[key] = item['frame_end']
    return result


def _material_coverage(coverage, materials):
    """Check exact declared coordinates, not contents or real store readability."""
    if coverage['kind'] == 'source':
        if any(item['kind'] != 'source' for item in materials):
            _fail('source pending material has another kind')
        actual = sorted([item['sequence_start'], item['sequence_start'] + item['frame_end'] - item['frame_start']]
                        for item in materials)
        expected = _source_ranges(coverage)
        return _equal_ranges(expected, actual)
    if coverage['kind'] == 'finite':
        if any(item['kind'] != 'finite' or item['data_ref'] != coverage['manifest_ref'] for item in materials):
            _fail('finite material differs from its original manifest')
        return _equal_ranges(coverage['ranges'], sorted([item['frame_start'], item['frame_end']] for item in materials))
    if coverage['through_route']:
        _fail('pending and gap material must name explicit original blocks')
    expected = {item['delivery_id']: item for item in coverage['blocks']}
    actual = {}
    for item in materials:
        block = expected.get(item.get('delivery_id'))
        if item['kind'] != 'block' or block is None or item['block_id'] != block['block_id']:
            _fail('material does not name its original covered block')
        start = item['block_row_start']
        end = start + item['frame_end'] - item['frame_start']
        if end > block['row_count']:
            _fail('material exceeds its original block row bound')
        actual.setdefault(item['delivery_id'], []).append([start, end])
    if set(actual) != set(expected):
        _fail('material does not cover every original block')
    for key, block in expected.items():
        _equal_ranges(block['rows'], sorted(actual[key]))


def _equal_ranges(expected, actual):
    merged = []
    for start, end in actual:
        if merged and start < merged[-1][1]:
            _fail('material maps two frames to the same logical input')
        if merged and start == merged[-1][1]:
            merged[-1][1] = end
        else:
            merged.append([start, end])
    if expected != merged:
        _fail('material coverage is incomplete or contains extra input')


def _input(value, budget, work_id, *, pending=False):
    names = {'input_id', 'port', 'stream', 'coverage'} | ({'materials'} if pending else {'cursor', 'state_ids'})
    _fields(value, names)
    port, stream = _port(value['port']), _stream(value['stream'])
    if port['input_port'] is None and stream['kind'] != 'source':
        _fail('an edge requires its actual input port')
    if value['input_id'] != checkpoint_input_id(work_id, port, stream):
        _fail('input identity differs from its original work/port/stream')
    coverage = _coverage(value['coverage'], budget)
    if (coverage['kind'] != stream['kind'] and not (stream['kind'] == 'edge' and coverage['kind'] == 'finite')):
        _fail('coverage kind differs from its stream')
    result = {**value, 'coverage': coverage}
    if pending:
        result['materials'] = _materials(value['materials'], budget)
        _material_coverage(coverage, result['materials'])
    else:
        result['state_ids'] = _ids(value['state_ids'], budget)
        cursor = value['cursor']
        if stream['kind'] == 'source':
            cursor = _cursor(cursor, budget)
            if (cursor['split_id'] != stream['split_id'] or any(end > cursor['next_sequence']
                    for _, end in _source_ranges(coverage))):
                _fail('processed source input exceeds its original cursor')
        elif cursor is not None:
            _fail('edge input cannot carry a source cursor')
        result['cursor'] = cursor
    return result


def _output_identity(value, work_id):
    blocks = [dict(stream=item['stream'], block=item['block']) for item in value['blocks']]
    return identity(['checkpoint-output-v1', work_id, value['occurrence_id'], value['partition_id'],
                     value['output_port'], value['start_output'], value['end_output'], value['input_slices'], blocks])


def checkpoint_output_id(value, *, work_id, bounds):
    """Compute an output descriptor key from its validated logical fields."""
    budget = _Budget(bounds)
    candidate = budget.copy(value)
    candidate['output_id'] = '0' * 64
    parsed = _output(candidate, budget, _digest(work_id), check_id=False, logical='data_ref' not in candidate)
    return _output_identity(parsed, work_id)


def _output(value, budget, work_id, *, check_id=True, logical=False):
    names = {'output_id', 'occurrence_id', 'partition_id', 'output_port', 'start_output',
             'end_output', 'rows', 'input_slices', 'blocks'}
    _fields(value, names if logical else names | {'data_ref'})
    for key in ('occurrence_id', 'partition_id', 'output_port'):
        _id(value[key])
    start, end, rows = (_uint(value[key]) for key in ('start_output', 'end_output', 'rows'))
    if end < start or end - start != rows:
        _fail('output rows differ from their original logical range')
    ref = value.get('data_ref')
    if not rows and ref is not None:
        _fail('zero output has no data file')
    if ref is not None:
        ref = _ref(ref)
    slices = []
    for item in budget.items(value['input_slices']):
        _fields(item, ('input_id', 'coverage'))
        slices.append(dict(input_id=_digest(item['input_id']), coverage=_coverage(item['coverage'], budget)))
    slices = _sorted_unique(slices, lambda item: item['input_id'])
    blocks = []
    for item in budget.items(value['blocks']):
        _fields(item, ('stream', 'block') if logical else ('stream', 'block', 'material'))
        stream, block = _stream(item['stream']), _block(item['block'], budget)
        if stream['kind'] != 'edge' or stream['producer_partition'] != value['partition_id']:
            _fail('output block names another producer or a non-edge stream')
        entry = dict(stream=stream, block=block)
        if not logical:
            material = None if item['material'] is None else _material(item['material'])
            if material is not None:
                _material_coverage(dict(kind='edge', through_route=0, blocks=[block]), [material])
            entry['material'] = material
        blocks.append(entry)
    blocks = _sorted_unique(blocks, lambda item: (checkpoint_stream_id(item['stream']), _block_key(item['block'])))
    by_stream = {}
    for entry in blocks:
        by_stream.setdefault(checkpoint_stream_id(entry['stream']), []).append(entry['block'])
    for chain in by_stream.values():
        _block_chain(chain)
    if not rows and blocks:
        _fail('zero output cannot contain delivery blocks')
    result = {**value, 'input_slices': slices, 'blocks': blocks}
    if not logical:
        result['data_ref'] = ref
    if check_id and value['output_id'] != _output_identity(result, work_id):
        _fail('output identity differs from its original logical contents')
    return result


def _prefix(value, budget):
    _fields(value, ('inputs', 'outputs', 'output_positions'))
    result = {}
    for name in ('inputs', 'outputs'):
        items = []
        for item in budget.items(value[name]):
            _fields(item, ('stream', 'through_route', 'rows'))
            stream = _stream(item['stream'])
            through, rows = _uint(item['through_route']), _uint(item['rows'])
            if stream['kind'] != 'edge' or rows > through or bool(rows) != bool(through):
                _fail('prefix must name actual previously confirmed routed members')
            items.append(dict(stream=stream, through_route=through, rows=rows))
        result[name] = _sorted_unique(items, lambda item: checkpoint_stream_id(item['stream']))
    positions = []
    for item in budget.items(value['output_positions']):
        _fields(item, ('occurrence_id', 'partition_id', 'output_port', 'end_output'))
        for name in ('occurrence_id', 'partition_id', 'output_port'):
            _id(item[name])
        _uint(item['end_output'])
        positions.append(item)
    result['output_positions'] = _sorted_unique(positions,
        lambda item: tuple(item[name] for name in ('occurrence_id', 'partition_id', 'output_port')))
    return result


def decode_checkpoint_prefix(value, *, bounds):
    """Decode a rolling certificate; only 11/13 can prove its original ACK source.

    ``rows`` is the actual target member count. ``through_route`` is an
    exclusive route coordinate and never implies a contiguous row count.
    """
    budget = _Budget(bounds)
    original = budget.copy(value)
    parsed = _prefix(original, budget)
    if parsed != original:
        _fail('prefix is not in canonical original-stream order')
    return _freeze(parsed)


def _prefix_outputs(prefix, outputs):
    positions = {tuple(item[name] for name in ('occurrence_id', 'partition_id', 'output_port')):
                 item['end_output'] for item in prefix['output_positions']}
    streams = {checkpoint_stream_id(item['stream']): item for item in prefix['outputs']}
    grouped = {}
    for output in outputs:
        key = tuple(output[name] for name in ('occurrence_id', 'partition_id', 'output_port'))
        grouped.setdefault(key, []).append(output)
        for entry in output['blocks']:
            old = streams.get(checkpoint_stream_id(entry['stream']))
            if old is not None and entry['block']['first_route_sequence'] < old['through_route']:
                _fail('new output block overlaps its confirmed prefix')
    if not positions.keys() <= grouped.keys():
        _fail('prefix output position has no current logical output')
    for key, values in grouped.items():
        end = positions.get(key, 0)
        for output in sorted(values, key=lambda item: (item['start_output'], item['end_output'])):
            if output['start_output'] != end:
                _fail('logical output does not continue its confirmed original position')
            end = output['end_output']


def _logical_output_frontier(original, budget):
    versioned = original.get('schema') == LOGICAL_FRONTIER_SCHEMA_V2
    _fields(original, ('schema', 'work_id', 'outputs', 'prefix') if versioned else ('work_id', 'outputs'))
    prefix = _prefix(original['prefix'], budget) if versioned else None
    work_id = _digest(original['work_id'])
    outputs = _sorted_unique([
        _output(item, budget, work_id, logical=True)
        for item in budget.items(original['outputs'])
    ], lambda item: item['output_id'])
    result = dict(work_id=work_id, outputs=outputs)
    if versioned:
        _prefix_outputs(prefix, outputs)
        result.update(schema=LOGICAL_FRONTIER_SCHEMA_V2, prefix=prefix)
    return result


def normalize_logical_output_frontier(value, *, bounds):
    """Canonicalize a producer-constructed frontier using its original identities.

    This does not repair wire/history input or re-key an output. The producer
    must already carry the descriptor ID computed from these same logical
    members; duplicates, changed IDs and invalid ranges remain errors.
    """
    budget = _Budget(bounds)
    return _freeze(_logical_output_frontier(budget.copy(value), budget))


def decode_logical_output_frontier(value, *, bounds):
    """Read only canonical producer frontiers, preserving exact member identity."""
    budget = _Budget(bounds)
    original = budget.copy(value)
    result = _logical_output_frontier(original, budget)
    if result != original:
        _fail('output frontier is not in its unique canonical order/range form')
    return _freeze(result)


def validate_gap_capture_identity(*, cut_id, capture_id, work_id, assignment_epoch, downstream_boundary):
    """Check value identities only; the existing capture owner authorizes them."""
    for value in (cut_id, capture_id, work_id, downstream_boundary):
        _digest(value)
    _uint(assignment_epoch, positive=True)


def decode_checkpoint_boundary_digests(value, *, bounds):
    """Read a bounded work→digest map; the state/ACK owner proves its values."""
    original = _Budget(bounds).copy(value)
    if type(original) is not dict or len(original) > bounds.max_partitions:
        _fail('boundary digests require a bounded original-work mapping')
    for key, digest in original.items():
        _digest(key)
        _digest(digest)
    return _freeze(original)


def _decode_checkpoint_value(value, bounds, parser):
    budget = _Budget(bounds)
    original = budget.copy(value)
    result = parser(original, budget)
    if result != original:
        _fail('checkpoint value is not in its unique canonical range/order form')
    return _freeze(result)


def decode_checkpoint_stream(value, *, bounds):
    """Return a closed, bounded immutable source/edge stream identity."""
    return _decode_checkpoint_value(value, bounds, lambda item, budget: _stream(item))


def decode_checkpoint_coverage(value, *, bounds):
    """Read exact canonical ranges; a declared prefix remains unproved here."""
    return _decode_checkpoint_value(value, bounds, _coverage)


def decode_checkpoint_material(value, *, bounds):
    """Read a closed source/block/finite material range, without verifying bytes."""
    return _decode_checkpoint_value(value, bounds, lambda item, budget: _material(item))


def decode_checkpoint_block(value, *, bounds):
    """Read original delivery identity and within-block selected row indices."""
    return _decode_checkpoint_value(value, bounds, _block)


def normalize_checkpoint_gap(value, *, bounds):
    """Construct a canonical immutable Gap using the durable boundary contract."""
    budget = _Budget(bounds)
    return _freeze(_gap(budget.copy(value), budget))


def _public_ranges(value):
    if type(value) not in (tuple, list) or len(value) > 16384:
        _fail('range operation exceeds its bounded value domain')
    result = []
    for pair in value:
        if type(pair) not in (tuple, list) or len(pair) != 2:
            _fail('range operation requires half-open integer intervals')
        start, end = (_uint(item) for item in pair)
        if start >= end:
            _fail('range operation requires nonempty intervals')
        result.append([start, end])
    return result


def merge_checkpoint_ranges(value):
    """Union finite integer intervals; never infer a route-prefix proof."""
    return _union_ranges(_public_ranges(value))


def checkpoint_ranges_contain(container, selected):
    """Compare selected row/source intervals without assigning delivery meaning."""
    return _contains_ranges(_union_ranges(_public_ranges(container)), _public_ranges(selected))


def checkpoint_ranges_intersect(left, right):
    """Test interval overlap without claiming processed or durable membership."""
    return _intersect_ranges(_public_ranges(left), _public_ranges(right))


def checkpoint_block_matches(left, right):
    """Compare the complete original block identity, excluding selected rows."""
    for item in (left, right):
        if not isinstance(item, Mapping) or set(item) != _BLOCK_KEYS:
            _fail('block comparison requires complete original descriptors')
        _digest(item['delivery_id'])
        _digest(item['block_id'])
        first, last = _uint(item['first_route_sequence']), _uint(item['last_route_sequence'])
        count = _uint(item['row_count'], positive=True)
        if last < first or count > last - first + 1:
            _fail('block comparison contains invalid original coordinates')
        if any(end > count for _, end in _public_ranges(item['rows'])):
            _fail('block comparison rows exceed its original body')
    return _same_block(left, right)


def checkpoint_coverages_intersect(left, right, *, bounds):
    """Compare normalized coverage values; the caller owns prefix verification."""
    return _intersects(decode_checkpoint_coverage(left, bounds=bounds),
                       decode_checkpoint_coverage(right, bounds=bounds))


def _replay(value, budget):
    _fields(value, ('kind', 'sealed_ref', 'occurrences', 'sources', 'initial_states'))
    if value['kind'] != 'replay':
        _fail('unsupported recovery kind')
    occurrences = _ids(value['occurrences'], budget)
    if not occurrences:
        _fail('exact replay must name its sealed occurrences')
    sources = []
    for item in budget.items(value['sources']):
        _fields(item, ('source_id', 'split_id', 'source_version', 'start_cursor', 'end_cursor'))
        for key in ('source_id', 'split_id', 'source_version'):
            _digest(item[key])
        start, end = (_cursor(item[key], budget) for key in ('start_cursor', 'end_cursor'))
        if start['split_id'] != item['split_id'] or end['split_id'] != item['split_id'] or start['next_sequence'] > end['next_sequence']:
            _fail('replay cursors differ from their original split or order')
        sources.append({**item, 'start_cursor': start, 'end_cursor': end})
    if not sources:
        _fail('exact replay requires its original source positions')
    states = value['initial_states']
    if type(states) is not dict or len(states) > budget.bounds.max_nodes:
        _fail('initial replay states exceed their bounded mapping')
    states = {_id(key): _ref(item) for key, item in sorted(states.items())}
    return dict(kind='replay', sealed_ref=_ref(value['sealed_ref']), occurrences=occurrences,
                sources=_sorted_unique(sources, lambda item: (item['source_id'], item['split_id'])), initial_states=states)


def _gap(value, budget):
    _fields(value, ('stream', 'downstream_boundary', 'coverage', 'recovery'))
    stream = _stream(value['stream'])
    _digest(value['downstream_boundary'])
    coverage = _coverage(value['coverage'], budget)
    if (stream['kind'] != 'edge' or coverage['kind'] not in ('edge', 'finite')
            or (not coverage['ranges'] if coverage['kind'] == 'finite' else coverage['through_route'] or not coverage['blocks'])):
        _fail('a gap requires explicit nonempty original material ranges')
    recovery = value['recovery']
    if type(recovery) is dict and recovery.get('kind') == 'material':
        _fields(recovery, ('kind', 'materials'))
        materials = _materials(recovery['materials'], budget)
        _material_coverage(coverage, materials)
        recovery = dict(kind='material', materials=materials)
    else:
        if coverage['kind'] == 'finite':
            _fail('finite gap requires its original manifest material')
        recovery = _replay(recovery, budget)
    return {**value, 'coverage': coverage, 'recovery': recovery}


def _boundary(value, budget):
    if value.get('schema') == LOCAL_BOUNDARY_SCHEMA_V4:
        _fields(value, _BOUNDARY_KEYS | {'prefix', 'completed_digest'})
        _digest(value['cut_id'])
        _digest(value['completed_digest'])
        _uint(value['plan_revision'])
        parsed = _boundary_facts(value, budget, versioned=True)
        if parsed['pending_inputs'] or parsed['gaps']:
            _fail('completed whole boundary still has pending input or gaps')
        return parsed
    if value.get('schema') == LOCAL_BOUNDARY_SCHEMA_V3:
        from .chunk_boundary import parse
        _fields(value, _BOUNDARY_KEYS | {'prefix', 'chunk_state'})
        chunk_state = parse(value['chunk_state'], budget, work_id=value['work_id'])
        # The common input/output/state grammar stays exactly v2. Only this
        # explicit new version admits the reliable chunk-local projection.
        ordinary = {key: item for key, item in value.items() if key != 'chunk_state'}
        ordinary['schema'] = LOCAL_BOUNDARY_SCHEMA_V2
        parsed = _boundary(ordinary, budget)
        if chunk_state['completed_digest'] is not None and (any(parsed[key] for key in
                ('inputs', 'outputs', 'pending_inputs', 'gaps', 'state_ids'))
                or any(parsed['prefix'].values())):
            _fail('completed material cannot fabricate active state or input/output progress')
        return {**parsed, 'schema': LOCAL_BOUNDARY_SCHEMA_V3, 'chunk_state': chunk_state}
    versioned = value.get('schema') == LOCAL_BOUNDARY_SCHEMA_V2
    _fields(value, _BOUNDARY_KEYS | ({'prefix'} if versioned else set()))
    if value['schema'] not in (LOCAL_BOUNDARY_SCHEMA, LOCAL_BOUNDARY_SCHEMA_V2):
        _fail('unsupported boundary schema')
    _digest(value['cut_id'])
    _uint(value['plan_revision'])
    return _boundary_facts(value, budget, versioned=versioned)


def _boundary_facts(value, budget, *, versioned):
    """Original input/output grammar, independent of a capture's cut identity."""
    prefix = _prefix(value['prefix'], budget) if versioned else None
    if not versioned:
        def has_finite(item):
            if type(item) is dict:
                return item.get('kind') == 'finite' or any(has_finite(child) for child in item.values())
            return type(item) is list and any(has_finite(child) for child in item)
        if has_finite(value):
            _fail('finite manifest ranges require explicit local boundary v2')
    work_id = _digest(value['work_id'])
    states = _ids(value['state_ids'], budget)
    inputs = _sorted_unique([_input(item, budget, work_id) for item in budget.items(value['inputs'])], lambda item: item['input_id'])
    pending = _sorted_unique([_input(item, budget, work_id, pending=True) for item in budget.items(value['pending_inputs'])], lambda item: item['input_id'])
    outputs = _sorted_unique([_output(item, budget, work_id) for item in budget.items(value['outputs'])], lambda item: item['output_id'])
    gaps = _sorted_unique([_gap(item, budget) for item in budget.items(value['gaps'])],
                          lambda item: (checkpoint_stream_id(item['stream']), item['downstream_boundary'], document(item['coverage'])))
    if versioned:
        _prefix_outputs(prefix, outputs)
        prefix_inputs = {checkpoint_stream_id(item['stream']): item for item in prefix['inputs']}
        actual_inputs = {checkpoint_stream_id(item['stream']): item for item in inputs if item['coverage']['kind'] == 'edge'}
        if not prefix_inputs.keys() <= actual_inputs.keys():
            _fail('prefix input has no original current stream')
        for key, item in actual_inputs.items():
            if item['coverage']['through_route'] != prefix_inputs.get(key, {}).get('through_route', 0):
                _fail('input compressed range differs from its explicit confirmed prefix')
    by_input = {item['input_id']: item for item in inputs}
    for item in inputs:
        if not set(item['state_ids']) <= set(states):
            _fail('input names a state outside its fixed boundary')
    for item in pending:
        old = by_input.get(item['input_id'])
        if old is not None and _intersects(old['coverage'], item['coverage']):
            _fail('pending input overlaps processed input')
    spans, zero, effects = {}, set(), {}
    for item in outputs:
        for selection in item['input_slices']:
            original = by_input.get(selection['input_id'])
            if original is None or not _contains(original['coverage'], selection['coverage']):
                _fail('output refers to input outside the fixed processed set')
            effects.setdefault(selection['input_id'], []).append(selection['coverage'])
        key = tuple(item[name] for name in ('occurrence_id', 'partition_id', 'output_port'))
        if item['rows']:
            spans.setdefault(key, []).append([item['start_output'], item['end_output']])
        else:
            key = (*key, item['start_output'])
            if key in zero:
                _fail('zero-output ranges must be coalesced inside the cut')
            zero.add(key)
    for item in inputs:
        covered = _union_coverages(effects.get(item['input_id'], []), item['coverage']['kind'])
        if not item['state_ids'] and not _contains(covered, item['coverage']):
            _fail('processed input has neither corresponding output nor fixed state')
    for ranges in spans.values():
        previous = None
        for start, end in sorted(ranges):
            if previous is not None and start < previous:
                _fail('output ranges overlap')
            previous = end
    for index, item in enumerate(gaps):
        stream_id = checkpoint_stream_id(item['stream'])
        for old in inputs + pending:
            if checkpoint_stream_id(old['stream']) == stream_id and _intersects(old['coverage'], item['coverage']):
                _fail('gap overlaps processed or pending input')
        for old in gaps[:index]:
            if (checkpoint_stream_id(old['stream']) == stream_id
                    and old['downstream_boundary'] == item['downstream_boundary']
                    and _intersects(old['coverage'], item['coverage'])):
                _fail('gap ranges overlap; coalesce identical material before encoding')
    return {**value, 'inputs': inputs, 'outputs': outputs, 'pending_inputs': pending, 'gaps': gaps, 'state_ids': states,
            **({'prefix': prefix} if versioned else {})}


def decode_local_boundary(value, *, bounds):
    """Read a canonical durable boundary as detached, deeply immutable values.

    Closed fields and declared ranges are checked here; original delivery-chain,
    source, program, state-owner and artifact-content proofs remain with 11/13.
    A nonzero output without material is only a logical fact: an aggregate
    candidate proof must cover it through downstream boundaries or publication.
    """
    budget = _Budget(bounds)
    original = budget.copy(value)
    result = _boundary(original, budget)
    if result != original:
        _fail('boundary is not in its unique canonical order/range form')
    return _freeze(result)


def decode_completed_boundary(value, *, bounds):
    """Read natural whole-work facts without inventing a cut or plan revision."""
    budget = _Budget(bounds)
    original = budget.copy(value)
    _fields(original, {'schema', 'work_id', 'inputs', 'outputs', 'pending_inputs',
                       'gaps', 'prefix', 'state_ids'})
    if original['schema'] != COMPLETED_BOUNDARY_SCHEMA:
        _fail('unsupported completed boundary schema')
    result = _boundary_facts(original, budget, versioned=True)
    if result['pending_inputs'] or result['gaps']:
        _fail('natural completion still has pending input or gaps')
    if result != original:
        _fail('completed boundary is not in its unique canonical order/range form')
    return _freeze(result)


def completed_boundary_roots(value, *, bounds):
    """Project only declared container field roles; this grants no authenticity."""
    return _boundary_material_roots(decode_completed_boundary(value, bounds=bounds), bounds=bounds)


def decode_completed_source_boundary(value, *, bounds):
    """Freeze independently emitted source progress, not ordinary input coverage.

    The original 09/11/13 owners must authenticate the sealed source-only stage,
    domain, split and complete chunk custody. Neither EOF nor this value proves
    that its already emitted chunks were saved, consumed or released.
    """
    budget = _Budget(bounds)
    original = budget.copy(value)
    stopped = original.get('schema') == COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2
    _fields(original, {'schema', 'work_id', 'domain_id', 'source_cursor'} |
            ({'completion_reason', 'satisfaction_ids'} if stopped else set()))
    if original['schema'] not in (COMPLETED_SOURCE_BOUNDARY_SCHEMA, COMPLETED_SOURCE_BOUNDARY_SCHEMA_V2):
        _fail('unsupported completed source boundary schema')
    if stopped:
        if original['completion_reason'] != 'terminal_satisfied':
            _fail('source stop boundary requires its explicit completion reason')
        ids = budget.items(original['satisfaction_ids'])
        if not ids or list(ids) != sorted(set(ids)):
            _fail('source stop boundary requires canonical original satisfaction IDs')
        for value in ids: _digest(value)
    _digest(original['work_id'])
    _digest(original['domain_id'])
    cursor = _cursor(original['source_cursor'], budget)
    if not stopped and not cursor['end_of_input']:
        _fail('completed source boundary requires its actual EOF cursor')
    result = dict(original, source_cursor=cursor)
    if result != original:
        _fail('completed source boundary is not in its unique canonical form')
    return _freeze(result)


def source_completion_satisfaction_ids(completion):
    """Require v5 directed-stop proof for a real non-EOF source completion.

    This is a closed-format check. 11 authenticates the sealed source/domain;
    13 still proves original authority, complete demand and current-cut drain.
    """
    from .dataflow import SourceCursor, thaw_json
    from .checkpoint import cursor_json
    get = (lambda key: completion[key]) if isinstance(completion, Mapping) else (lambda key: getattr(completion, key))
    if get('schema') != 'demiflow.work_completion.v5' or get('completion_reason') != 'terminal_satisfied':
        _fail('source stop requires its original v5 completion')
    sources = get('sources')
    if len(sources) != 1:
        _fail('source stop requires its original single source cursor')
    cursor = cursor_json(sources[0]) if type(sources[0]) is SourceCursor else thaw_json(sources[0])
    facts = get('work_satisfactions')
    ids = []
    for fact in facts or ():
        if fact['schema'] != 'demiflow.work_satisfaction.v3' or fact['kind'] != 'downstream_satisfied':
            _fail('source stop requires original directed downstream authorization')
        matched = [entry for entry in fact['boundary_frontier']['inputs']
            if entry['stream']['kind'] == 'source' and entry['stream']['split_id'] == cursor['split_id']
            and entry['port'] in fact['affected_inputs']]
        if len(matched) != 1:
            _fail('source stop authorization omits its original source input')
        before = matched[0]['cursor']
        if (before['next_sequence'] > cursor['next_sequence'] or
                before['next_sequence'] == cursor['next_sequence'] and thaw_json(before) != cursor):
            _fail('source stop authorization exceeds its actual source cursor')
        ids.append(fact['satisfaction_id'])
    if not ids or ids != sorted(set(ids)):
        _fail('source stop requires canonical original authorization identities')
    return tuple(ids)


def completed_source_boundary_roots(value, *, bounds):
    """Project only the original source cursor's declared material roots."""
    from .dataflow import ArtifactRef
    cursor = decode_completed_source_boundary(value, bounds=bounds)['source_cursor']
    roots = {ArtifactRef(**ref) for ref in cursor['pending_refs']}
    if cursor['lease_ref'] is not None:
        roots.add(ArtifactRef(**cursor['lease_ref']))
    return tuple(sorted(roots, key=lambda ref: (ref.store_id, ref.key, ref.digest,
                                             ref.size_bytes, ref.media_type)))


def encode_local_boundary(value, *, bounds) -> bytes:
    """Encode a bounded constructed boundary, sorting and merging adjacent ranges.

    Callers must coalesce output/processing descriptions before this function;
    no codec can join separate data roots or prove that an unknown hole closed.
    """
    budget = _Budget(bounds)
    return budget.raw(_boundary(budget.copy(value), budget))


def local_boundary_roots(value, *, bounds):
    """Return only declared durable material edges; never inspect a store or JSON-looking business value."""
    return _boundary_material_roots(decode_local_boundary(value, bounds=bounds), bounds=bounds)


def _boundary_material_roots(boundary, *, bounds):
    from .dataflow_codec import artifact_reference_from_fields
    found, physical = {}, {}

    def add(ref):
        if ref is None:
            return
        ref = dict(ref)
        key = (ref['store_id'], ref['key'])
        content = (ref['digest'], ref['size_bytes'])
        if key in physical and physical[key] != content:
            _fail('the same physical reference has conflicting content')
        physical[key] = content
        found[_ref_key(ref)] = artifact_reference_from_fields(ref)

    def cursor(item):
        if item is not None:
            add(item['lease_ref'])
            for ref in item['pending_refs']:
                add(ref)

    for item in boundary['inputs']:
        cursor(item['cursor'])
        if item['coverage']['kind'] == 'finite':
            add(item['coverage']['manifest_ref'])
    for item in boundary['outputs']:
        add(item['data_ref'])
        for block in item['blocks']:
            if block['material'] is not None:
                add(block['material']['data_ref'])
    for item in boundary['pending_inputs']:
        if item['coverage']['kind'] == 'finite':
            add(item['coverage']['manifest_ref'])
        for material in item['materials']:
            add(material['data_ref'])
    for item in boundary['gaps']:
        if item['coverage']['kind'] == 'finite':
            add(item['coverage']['manifest_ref'])
        recovery = item['recovery']
        if recovery['kind'] == 'material':
            for material in recovery['materials']:
                add(material['data_ref'])
        else:
            add(recovery['sealed_ref'])
            for ref in recovery['initial_states'].values():
                add(ref)
            for source in recovery['sources']:
                cursor(source['start_cursor'])
                cursor(source['end_cursor'])
    if boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3:
        from .dataflow import thaw_json
        from .chunk_boundary import roots
        for ref in roots(thaw_json(boundary['chunk_state']), bounds=bounds):
            add(ref)
    return tuple(found[key] for key in sorted(found))


def local_boundary_digest(*, cut_id, work_id, plan_revision, inputs, outputs, pending_inputs, state_digests, bounds, prefix=None, chunk_progress=None, completed_digest=None):
    """Correlate the fixed logical input/output/state triple, excluding saved locations and later gaps.

    State digests name original member bytes, not a whole pack. The digest is
    neither a content-readability proof nor permission to process the ranges.
    """
    budget = _Budget(bounds)
    _digest(cut_id)
    _digest(work_id)
    _uint(plan_revision)
    state_digests = budget.copy(state_digests)
    if type(state_digests) is not dict or len(state_digests) > bounds.max_nodes:
        _fail('state digests require a bounded mapping')
    states = [[_id(key), _digest(value)] for key, value in sorted(state_digests.items())]
    fixed_inputs, fixed_outputs, fixed_pending = [], [], []
    for item in budget.items(budget.copy(inputs)):
        item = _input(item, budget, work_id)
        if not set(item['state_ids']) <= set(state_digests):
            _fail('input state has no frozen state digest')
        cursor = item['cursor']
        if cursor is not None:
            item['cursor'] = {key: cursor[key] for key in ('split_id', 'offset', 'next_sequence', 'end_of_input')}
        fixed_inputs.append(item)
    for item in budget.items(budget.copy(outputs)):
        item = _output(item, budget, work_id, logical='data_ref' not in item)
        item.pop('data_ref', None)
        item['blocks'] = [dict(stream=block['stream'], block=block['block']) for block in item['blocks']]
        fixed_outputs.append(item)
    for item in budget.items(budget.copy(pending_inputs)):
        # A capture can omit not-yet-written material via this logical input.
        if type(item) is dict and set(item) == {'input_id', 'port', 'stream', 'coverage'}:
            _port(item['port'])
            _stream(item['stream'])
            if item['input_id'] != checkpoint_input_id(work_id, item['port'], item['stream']):
                _fail('pending identity differs from its original input')
            item['coverage'] = _coverage(item['coverage'], budget)
            if (item['coverage']['kind'] != item['stream']['kind']
                    and not (item['stream']['kind'] == 'edge' and item['coverage']['kind'] == 'finite')):
                _fail('pending coverage differs from its stream')
        else:
            item = _input(item, budget, work_id, pending=True)
            item.pop('materials')
        fixed_pending.append(item)
    value = ['checkpoint-local-boundary-v1', cut_id, work_id, plan_revision,
             _sorted_unique(fixed_inputs, lambda item: item['input_id']),
             _sorted_unique(fixed_outputs, lambda item: item['output_id']),
             _sorted_unique(fixed_pending, lambda item: item['input_id']), states]
    if prefix is not None:
        value[0] = 'checkpoint-local-boundary-v2'
        value.append(_prefix(budget.copy(prefix), budget))
    if chunk_progress is not None:
        from .chunk_boundary import validate_progress
        progress = validate_progress(chunk_progress, bounds=bounds)
        if progress['work_identity']['work_id'] != work_id or prefix is None:
            _fail('chunk digest requires its original work and explicit prefix')
        value[0] = 'checkpoint-local-boundary-v3'
        value.append(progress)
    if completed_digest is not None:
        if prefix is None or chunk_progress is not None or fixed_pending:
            _fail('completed whole digest requires explicit prefix and no pending/chunk state')
        value[0] = 'checkpoint-local-boundary-v4'
        value.append(_digest(completed_digest))
    budget.raw(value)
    return identity(value)


def checkpoint_storage_key(action_id, cut_id):
    """Locate the original cut-purpose root in runtime_sources, not a new authority."""
    return identity(['checkpoint-storage-v1', _id(action_id), _digest(cut_id)])


def checkpoint_logical_unit_id(*, plan_revision, stage_id, partition_id):
    """Identify one sealed stage/partition at its original plan revision."""
    return identity(['checkpoint-logical-unit-v1', _uint(plan_revision), _id(stage_id), _id(partition_id)])


def checkpoint_capture_key(cut_key, *, plan_revision, stage_id, partition_id):
    """Derive the immutable business capture key for a cut and logical unit."""
    unit = checkpoint_logical_unit_id(plan_revision=plan_revision, stage_id=stage_id, partition_id=partition_id)
    return identity(['checkpoint-capture-v1', _digest(cut_key), unit])


def checkpoint_gap_capture_key(cut_key, *, plan_revision, stage_id, partition_id, edge_id,
        producer_partition, target_partition, route_epoch, downstream_boundary,
        work_id, allocation_id, boot_id, assignment_epoch, start_range=None):
    """Identify an exact material segment; None only recomputes historical v1 keys."""
    unit = checkpoint_logical_unit_id(plan_revision=plan_revision, stage_id=stage_id, partition_id=partition_id)
    value = ['checkpoint-gap-capture-v1', _digest(cut_key), unit, _id(edge_id),
                     _id(producer_partition), _id(target_partition), _uint(route_epoch),
                     _digest(downstream_boundary), _digest(work_id), _id(allocation_id), _id(boot_id),
                     _uint(assignment_epoch, positive=True)]
    if start_range is not None:
        from .bounded_values import limits
        budget = _Budget(limits())
        original = budget.copy(start_range)
        coverage = _coverage(original, budget)
        if coverage['kind'] != 'edge' or coverage['through_route'] or not coverage['blocks'] or coverage != original:
            _fail('gap identity requires nonempty canonical original block coverage')
        value[0] = 'checkpoint-gap-capture-v2'
        value.append(coverage)
    return identity(value)


def checkpoint_closed_key(action_id, cut_id):
    """Locate the existing immutable cut-closed marker; absence is not permission."""
    return identity(['checkpoint-storage-closed-v1', _id(action_id), _digest(cut_id)])


def decode_checkpoint_storage_binding(value, *, bounds):
    """Freeze a cut-purpose declaration; callers must authenticate its fence and original budget."""
    budget = _Budget(bounds)
    original = budget.copy(value)
    _fields(original, ('schema', 'run_id', 'action_id', 'attempt', 'fence', 'cut_id', 'plan_id',
                       'plan_revision', 'physical_digest', 'reserved_bytes', 'logical_units'))
    if original['schema'] not in ('demiflow.checkpoint_storage.v1', 'demiflow.checkpoint_storage.v2'):
        _fail('unsupported cut storage binding schema')
    for key in ('run_id', 'action_id', 'fence'):
        _id(original[key])
    for key in ('cut_id', 'plan_id', 'physical_digest'):
        _digest(original[key])
    _uint(original['attempt'], positive=True)
    _uint(original['plan_revision'])
    if original['schema'] == 'demiflow.checkpoint_storage.v1':
        _uint(original['reserved_bytes'])
    elif original['reserved_bytes'] is not None:
        _fail('ordinary cut storage requires an explicit absent planned reservation')
    units = []
    for item in budget.items(original['logical_units']):
        _fields(item, ('unit_id', 'stage_id', 'partition_id'))
        if item['unit_id'] != checkpoint_logical_unit_id(plan_revision=original['plan_revision'],
                stage_id=item['stage_id'], partition_id=item['partition_id']):
            _fail('logical unit differs from the original plan coordinates')
        units.append(item)
    units = _sorted_unique(units, lambda item: item['unit_id'])
    if not units or units != original['logical_units']:
        _fail('logical units must be nonempty, unique and canonical')
    return _freeze(original)


def checkpoint_completion_digest(completion, *, bounds):
    """Fingerprint an original WorkCompletion using its existing strict wire codec, without I/O."""
    from .dataflow_codec import wire_digest
    return wire_digest(completion, 'WorkCompletion', bounds)


def decode_checkpoint_capture_binding(value, *, bounds):
    """Freeze exact capture facts, including authenticated inline completion descriptions.

    Inline values are attempt-purpose facts, not durable recovery evidence. This
    decoder cannot authenticate a root, grant storage, or revive old business work.
    """
    from .dataflow_codec import decode_wire_document
    budget = _Budget(bounds, durable=False)
    original = budget.copy(value)
    _fields(original, ('schema', 'cut_key', 'cut_id', 'unit_id', 'plan_revision', 'role',
                       'request_digest', 'works', 'completed', 'gap'))
    if original['schema'] not in ('demiflow.checkpoint_capture.v1', 'demiflow.checkpoint_capture.v2'):
        _fail('unsupported capture binding schema')
    for key in ('cut_key', 'cut_id', 'unit_id', 'request_digest'):
        _digest(original[key])
    _uint(original['plan_revision'])
    if original['role'] not in ('business', 'material_only'):
        _fail('unsupported capture role')
    works = []
    for item in budget.items(original['works']):
        _fields(item, ('work_id', 'work_digest', 'allocation_id', 'boot_id', 'assignment_epoch', 'allocation_scope_id'))
        _digest(item['work_id'])
        _digest(item['work_digest'])
        _id(item['allocation_id'])
        _id(item['boot_id'])
        _uint(item['assignment_epoch'], positive=True)
        if item['allocation_scope_id'] is not None:
            _id(item['allocation_scope_id'])
        works.append(item)
    completed = []
    for item in budget.items(original['completed']):
        _fields(item, ('work_id', 'completion'))
        _digest(item['work_id'])
        proof = item['completion']
        if type(proof) is dict and proof.get('kind') == 'artifact':
            _fields(proof, ('kind', 'ref'))
            from .dataflow import WORK_COMPLETION_MEDIA
            if _ref(proof['ref'])['media_type'] != WORK_COMPLETION_MEDIA:
                _fail('completed material must use the original WorkCompletion media')
        else:
            _fields(proof, ('kind', 'digest', 'value'))
            if proof['kind'] != 'inline':
                _fail('unsupported completed member kind')
            completion = decode_wire_document(proof['value'], type_name='WorkCompletion', bounds=bounds)
            if (completion.work_id != item['work_id'] or completion.plan_revision != original['plan_revision']
                    or proof['digest'] != checkpoint_completion_digest(completion, bounds=bounds)):
                _fail('inline completion changes its original work or wire digest')
            expected_unit = checkpoint_logical_unit_id(plan_revision=completion.plan_revision,
                stage_id=completion.stage_id, partition_id=completion.partition_id)
            if original['unit_id'] != expected_unit:
                _fail('inline completion belongs to another logical unit')
        completed.append(item)
    if _sorted_unique(works, lambda item: item['work_id']) != works or _sorted_unique(completed, lambda item: item['work_id']) != completed:
        _fail('capture members must be canonical')
    if set(item['work_id'] for item in works) & set(item['work_id'] for item in completed):
        _fail('capture repeats a work as active and completed')
    gap = original['gap']
    if original['role'] == 'business':
        if gap is not None:
            _fail('business capture cannot carry material-only authority')
    else:
        if len(works) != 1 or completed:
            _fail('material-only capture requires exactly one original receiver work')
        _fields(gap, ('edge_id', 'producer_partition', 'target_partition', 'route_epoch', 'downstream_boundary', 'start_range'))
        for key in ('edge_id', 'producer_partition', 'target_partition'):
            _id(gap[key])
        _uint(gap['route_epoch'])
        _digest(gap['downstream_boundary'])
        coverage = _coverage(gap['start_range'], budget)
        if coverage['kind'] != 'edge' or coverage != gap['start_range']:
            _fail('gap registration requires canonical original block coverage')
        if original['schema'] == 'demiflow.checkpoint_capture.v2' and (coverage['through_route'] or not coverage['blocks']):
            _fail('v2 gap registration requires a nonempty exact original range')
    return _freeze(original)
