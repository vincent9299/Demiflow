"""Bounded operator checkpoint values, independent of a capture round.

Coordinates are original producer output ordinals, not received row counts or
physical Worker sequence numbers. A stream includes its original edge, route
epoch and target partition. These values describe progress; only the journal's
fenced confirmation transaction can establish a recoverable version.
"""
from collections.abc import Mapping
import hashlib
import json

from .dataflow import thaw_json
from .local_boundary import _Budget, _digest, _fields, _freeze, _id, _ref, _uint
from .recovery_contract import identity
from .dataflow_errors import DataflowError


# Optional reuse proofs per terminal candidate; all other roots still receive
# the ordinary complete trace. This is not a new output or format limit.
TERMINAL_PROOF_ROOTS = 32


UNIT_SCHEMA = 'demiflow.operator_checkpoint_unit.v1'
CANDIDATE_SCHEMA = 'demiflow.operator_checkpoint_candidate.v1'
MANIFEST_SCHEMA = 'demiflow.operator_checkpoint_manifest.v1'
MANIFEST_MEDIA = 'application/vnd.demiflow.operator_checkpoint_manifest.v1'
INLINE_MANIFEST_SCHEMA = 'demiflow.operator_checkpoint_manifest.v2'
INLINE_MANIFEST_MEDIA = 'application/vnd.demiflow.operator_checkpoint_manifest.v2'
KERNEL_MANIFEST_SCHEMA = 'demiflow.operator_checkpoint_manifest.v3'
KERNEL_MANIFEST_MEDIA = 'application/vnd.demiflow.operator_checkpoint_manifest.v3'
MANIFEST_MEDIA_TYPES = (MANIFEST_MEDIA, INLINE_MANIFEST_MEDIA, KERNEL_MANIFEST_MEDIA)
SEGMENT_MEDIA = 'application/vnd.demiflow.operator_output_segment.v1'
SEGMENT_SCHEMA = 'demiflow.operator_output_segment.v1'
DIRECT_SEGMENT_MEDIA = 'application/vnd.demiflow.operator_output_segment.v2'
DIRECT_SEGMENT_SCHEMA = 'demiflow.operator_output_segment.v2'
SEGMENT_MEDIA_TYPES = (SEGMENT_MEDIA, DIRECT_SEGMENT_MEDIA)
INLINE_SEGMENT_SCHEMA = 'demiflow.operator_output_segment.v3'
INLINE_DESCRIPTOR_SCHEMA = 'demiflow.operator_output_descriptor.v2'
INDEXED_DESCRIPTOR_SCHEMA = 'demiflow.operator_output_descriptor.v3'


def _record_media():
    from .record_codec import RECORD_FRAMES_MEDIA_TYPE
    return ('application/x-demiflow-records-v3', 'application/x-demiflow-material-records.v1',
            RECORD_FRAMES_MEDIA_TYPE, 'application/x-demiflow-terminal-segments.v1')


def _fail(message, code='INVALID_CONTRACT'):
    raise DataflowError(code, 'Operator checkpoint: ' + message)


def _unit(value):
    _fields(value, ('schema', 'run_id', 'action_id', 'plan_revision',
                    'occurrence_id', 'partition_id', 'scope_kind', 'scope_id'))
    if value['schema'] != UNIT_SCHEMA:
        _fail('unsupported unit version', 'INCOMPATIBLE_HISTORY')
    for name in ('run_id', 'action_id', 'occurrence_id', 'partition_id', 'scope_id'):
        _id(value[name])
    _uint(value['plan_revision'])
    if value['scope_kind'] not in ('source', 'partition', 'chunk'):
        _fail('unit requires a source split, state partition or original chunk')
    return value


def decode_operator_unit(value, *, bounds):
    """Validate and detach a logical key without creating execution authority."""
    budget = _Budget(bounds)
    return _freeze(_unit(budget.copy(value)))


def operator_unit_id(value, *, bounds):
    """Identify the same logical unit across Worker births and run attempts."""
    return identity(_unit(_Budget(bounds).copy(value)))


def _stream(value):
    _fields(value, ('producer_unit_id', 'edge_id', 'output_port',
                    'target_partition', 'route_epoch'))
    _digest(value['producer_unit_id'])
    for name in ('edge_id', 'output_port', 'target_partition'):
        _id(value[name])
    _uint(value['route_epoch'])
    return value


def operator_stream_id(value):
    """Identify a directed logical output stream; grant no route or storage."""
    if not isinstance(value, Mapping):
        _fail('stream must be a closed mapping')
    value = _stream(dict(value))
    if any(type(key) is not str for key in value):
        return identity(['operator-output-stream-v1', value])
    # Closed five-field descriptor: exact ASCII strings (64/128 chars) and
    # one uint63. The detached scalar tree is <1 KiB; no generic walk needed.
    raw = json.dumps(['operator-output-stream-v1', value], sort_keys=True,
                     ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def _ranges(value, budget):
    result, previous = [], -1
    for pair in budget.items(value):
        if type(pair) is not list or len(pair) != 2:
            _fail('range requires exactly two endpoints')
        start, end = pair
        _uint(start); _uint(end)
        if start >= end or start <= previous:
            _fail('ranges must be nonempty, ordered, disjoint and coalesced')
        result.append([start, end])
        previous = end
    return result


def decode_operator_ranges(value, *, bounds):
    """Return canonical half-open ranges, rejecting gaps disguised as maxima."""
    budget = _Budget(bounds)
    return _freeze(_ranges(budget.copy(value), budget))


def decode_operator_input_tokens(value, *, bounds, count=None):
    """Validate ordered original input positions, without inspecting Records.

    Each token is ``(stream_id, output_ordinal)``. Distinct deliveries of the
    same business Record retain distinct tokens. The caller keeps this order
    alongside the original pending batch or invocation, never in user data.
    Token shells cost a conservative 256 bytes each in the owner's workspace.
    """
    if (not isinstance(value, (list, tuple))
            or len(value) > min(bounds.max_pending_events, bounds.max_control_bytes // 256)
            or count is not None and len(value) != count):
        _fail('Pending input tokens exceed their original bounded membership')
    result, seen = [], set()
    for token in value:
        if (not isinstance(token, (list, tuple)) or len(token) != 2
                or type(token[0]) is not str or len(token[0]) != 64
                or any(char not in '0123456789abcdef' for char in token[0])
                or type(token[1]) is not int or not 0 <= token[1] < 2**63 - 1):
            _fail('Invalid original operator input position')
        token = (token[0], token[1])
        if token in seen:
            _fail('Original input position occurs twice in pending state')
        seen.add(token)
        result.append(token)
    return tuple(result)


def _difference(left, right):
    """Linear interval subtraction over already validated canonical ranges."""
    result, index = [], 0
    for start, end in left:
        while index < len(right) and right[index][1] <= start:
            index += 1
        cursor, selected = start, index
        while selected < len(right) and right[selected][0] < end:
            low, high = right[selected]
            if cursor < low:
                result.append([cursor, min(low, end)])
            cursor = max(cursor, high)
            if cursor >= end:
                break
            selected += 1
        if cursor < end:
            result.append([cursor, end])
        index = selected
    return result


def operator_ranges_difference(left, right, *, bounds):
    """Subtract represented inputs from an output selection within one budget.

    The result excludes both completed and saved pending inputs when ``right``
    is a consumer's represented range. It never enumerates individual rows.
    """
    budget = _Budget(bounds)
    values = budget.copy([left, right])
    left, right = (_ranges(value, budget) for value in values)
    result = _difference(left, right)
    if len(result) > bounds.max_pending_events:
        _fail('range difference exceeds the metadata budget', 'BUDGET_EXCEEDED')
    budget.raw(result)
    return _freeze(result)


def operator_ranges_contain(container, selected, *, bounds):
    """Check exact range containment without treating missing ordinals as done."""
    return not operator_ranges_difference(selected, container, bounds=bounds)


def merge_operator_ranges(values, *, bounds):
    """Coalesce bounded range descriptions without enumerating their rows."""
    budget = _Budget(bounds)
    values = budget.copy(values)
    pairs = []
    for pair in budget.items(values):
        if type(pair) is not list or len(pair) != 2:
            _fail('range requires exactly two endpoints')
        start, end = pair
        _uint(start); _uint(end)
        if start >= end:
            _fail('range must be nonempty')
        pairs.append((start, end))
    result = []
    for start, end in sorted(pairs):
        if result and start <= result[-1][1]:
            result[-1][1] = max(result[-1][1], end)
        else:
            result.append([start, end])
    budget.raw(result)
    return _freeze(result)


def _origin(value):
    _fields(value, ('attempt', 'fence', 'work_id', 'allocation_id', 'boot_id',
                    'assignment_epoch'))
    _uint(value['attempt'], positive=True)
    _uint(value['assignment_epoch'], positive=True)
    for name in ('fence', 'allocation_id', 'boot_id'):
        _id(value[name])
    _digest(value['work_id'])
    return value


def decode_operator_origin(value, *, bounds):
    """Detach an original work/birth binding without creating a save version."""
    budget = _Budget(bounds)
    return _freeze(_origin(budget.copy(value)))


def _candidate(value):
    _fields(value, ('schema', 'unit', 'version', 'expected_version', 'origin'))
    if value['schema'] != CANDIDATE_SCHEMA:
        _fail('unsupported candidate version', 'INCOMPATIBLE_HISTORY')
    _unit(value['unit']); _origin(value['origin'])
    _uint(value['version'], positive=True)
    _uint(value['expected_version'])
    if value['version'] <= value['expected_version']:
        _fail('candidate must advance its exact predecessor')
    return value


def decode_operator_candidate(value, *, bounds):
    """Detach a candidate binding; no allocation, confirmation or I/O occurs."""
    return _freeze(_candidate(_Budget(bounds).copy(value)))


def operator_candidate_id(value, *, bounds):
    """Bind a save to one unit, version, predecessor and original execution."""
    return identity(_candidate(_Budget(bounds).copy(value)))


def _ordered(values, key):
    keys = [key(value) for value in values]
    if keys != sorted(set(keys)):
        _fail('members must have unique canonical identities')
    return values


def _input(value, budget, unit):
    _fields(value, ('stream', 'input_port', 'represented', 'completed', 'pending'))
    stream = _stream(value['stream'])
    _id(value['input_port'])
    if stream['target_partition'] != unit['partition_id']:
        _fail('input belongs to another logical partition', 'FENCED')
    represented, completed, pending = (
        _ranges(value[name], budget) for name in ('represented', 'completed', 'pending'))
    if (_difference(completed, represented) or _difference(pending, represented)
            or _difference(represented, completed) != pending):
        _fail('represented input must be exactly completed plus pending')
    value.update(represented=represented, completed=completed, pending=pending)
    return value


def _segment(value, budget):
    dense = ('route_start',) if 'route_start' in value else ()
    indexed = value.get('schema') == INDEXED_DESCRIPTOR_SCHEMA
    inline = ('schema', 'index') if indexed else ('schema', 'position_range') if 'schema' in value else ()
    _fields(value, ('segment_id', 'coverage', 'selection', 'material', *dense, *inline))
    _digest(value['segment_id'])
    coverage = _ranges(value['coverage'], budget)
    selection = _ranges(value['selection'], budget)
    if (not coverage or sum(end-start for start, end in coverage)
            != sum(end-start for start, end in selection)):
        _fail('segment selection must represent its exact output row count')
    if dense:
        start = _uint(value['route_start'])
        count = sum(end-start for start, end in selection)
        if coverage != [[start, start + count]] or start + count >= 2**63:
            _fail('dense route must retain its exact consecutive selected rows')
    value['material'] = _ref(value['material'])
    if indexed:
        from .operator_replay_index import replay_branch
        _fields(value['index'], ('start', 'end', 'count', 'height'))
        branch = replay_branch(dict(reference=value['material'], **value['index']), bounds=budget.bounds)
        if (not dense or coverage != [[branch['start'], branch['end']]]
                or selection != [[0, branch['end'] - branch['start']]]
                or value['segment_id'] != value['material']['digest']):
            _fail('indexed output lost its exact original range or material identity', 'FENCED')
        return value
    if inline:
        if value['schema'] != INLINE_DESCRIPTOR_SCHEMA or not dense:
            _fail('unsupported inline output descriptor', 'INCOMPATIBLE_HISTORY')
        start, end = _position_range(value['position_range'], budget.bounds)
        if any(high > end - start for _, high in selection):
            _fail('output selection exceeds its original inline position count')
    if value['material']['media_type'] not in (_record_media() if inline else SEGMENT_MEDIA_TYPES):
        _fail('output requires an original typed segment')
    return value


def operator_output_index(descriptor):
    """Return the root summary of an already decoded paged output, if any."""
    if descriptor.get('schema') == INDEXED_DESCRIPTOR_SCHEMA:
        return dict(reference=dict(descriptor['material']), **descriptor['index'])
    return None


def decode_operator_inputs(value, *, unit, bounds):
    """Validate one unit's exact completed/pending partition without state I/O."""
    unit = decode_operator_unit(unit, bounds=bounds)
    budget = _Budget(bounds)
    value = budget.copy(value)
    if unit['scope_kind'] == 'source' and value:
        _fail('source unit has no operator input positions')
    return _freeze(_ordered([_input(item, budget, unit) for item in budget.items(value)],
        lambda item: (operator_stream_id(item['stream']), item['input_port'])))


def operator_input_progress_bound(*, streams, ranges, pending, bounds, revision=0):
    """Prove the complete live/captured input-position metadata grammar.

    Counts are sealed maxima, not observations. One stream has five bounded
    identifiers/integers, one input port and three range arrays. Completed
    ranges can split each represented range once per pending position. Six
    copies cover live/proposed ranges, grouping, subtraction, JSON and frozen
    capture; one extra range covers the pre-admitted input continuation.
    Business Records and kernel images have separate original owners.
    """
    from .completion_bounds import control_value_format_bound, CompletionFormatBound
    if type(revision) is not int or revision not in (0, 1, 2, 3, 4, 5):
        _fail('unknown input progress memory proof')
    if (any(type(v) is not int or v < 0 for v in (streams, ranges, pending))
            or streams > bounds.max_pending_events or ranges > bounds.max_pending_events
            or pending > bounds.max_pending_events or streams == 0 and (ranges or pending)
            or streams + 2 * ranges + 2 * pending > bounds.max_pending_events):
        _fail('input progress maxima exceed the original range envelope', 'RESOURCE_INFEASIBLE')
    pairs = 2 * ranges + 2 * pending + 1
    # A directed stop retains the original pending tokens after callbacks
    # exit, beside range conversion. It neither completes nor replays them.
    proof = control_value_format_bound(encoded_bytes=4096 * (streams + 1) + 64 * pairs + 128 * pending,
                                      nodes=32 * (streams + 1) + 3 * pairs + 3 * pending)
    if (proof is None or proof.encoded_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes)
            or proof.peak_bytes > bounds.max_resident_bytes):
        _fail('input progress has no complete original metadata workspace', 'RESOURCE_INFEASIBLE')
    if revision in (1, 2, 3, 4):
        # This closed grammar has only ASCII identifiers and uint63 pairs.
        # A stream/port descriptor fits 1024 encoded bytes; a pair plus its
        # separator fits 48, and a pending digest/ordinal token fits 128.
        # 1536 resident bytes cover each pair, both ints and the parent slot
        # even under json_memory's conservative scalar/container accounting.
        # Include separate stream/index shells, pending-token owners and all
        # six simultaneous trees/four raw copies. Never discount aliases.
        encoded = 1024 * (streams + 1) + 48 * pairs + 128 * pending
        resident = min(proof.decoded_resident_bytes,
            16384 * (streams + 1) + 1536 * pairs + 2048 * pending + 4 * encoded)
        peak = 6 * resident + 4 * encoded
        return CompletionFormatBound(encoded, resident, peak, peak)
    # Absent revision in a sealed plan keeps its original exact arithmetic.
    return proof


def dense_operator_output_bound(*, streams, segments, ranges, copies=6):
    """Bound the existing dense output grammar without arbitrary JSON nodes.

    Each stream has five scalar route fields, a cumulative prefix and a
    segment array. 8192 resident bytes cover its keys, proxies and containers;
    4096 encoded bytes cover its bounded ASCII identities and one int63 pair.
    A segment adds at most nine fields and the five-field ArtifactRef:
    16384 resident / 8192 encoded bytes include a 1024-character store key
    (including six-byte JSON escapes), fixed media/schema, position range,
    route start, four scalar index summaries, table/proxy shells and traversal scratch. Its coverage and
    selection arrays each have at most ``ranges`` pairs over the whole set.
    3072 resident / 128 encoded bytes cover both copies of each int63 pair.

    The producer must prove dense cumulative prefixes before using this
    narrower format bound. This neither validates arbitrary output metadata
    nor discounts aliasing. Old sealed owner proofs remain unchanged.
    """
    from .completion_bounds import CompletionFormatBound
    if any(type(value) is not int or not 0 <= value < 2**63
           for value in (streams, segments, ranges, copies)):
        _fail('dense output proof requires finite original counts')
    encoded = 4096 + 4096 * streams + 8192 * segments + 128 * ranges
    resident = 4096 + 8192 * streams + 16384 * segments + 3072 * ranges
    peak = copies * resident + 4 * encoded
    return CompletionFormatBound(encoded, resident, peak, peak)


def _output(value, budget, unit_id):
    _fields(value, ('stream', 'coverage', 'segments'))
    stream = _stream(value['stream'])
    if stream['producer_unit_id'] != unit_id:
        _fail('output belongs to another producer unit', 'FENCED')
    coverage = _ranges(value['coverage'], budget)
    segments = [_segment(item, budget) for item in budget.items(value['segments'])]
    _ordered(segments, lambda item: item['segment_id'])
    occupied = []
    for segment in segments:
        if _difference(segment['coverage'], coverage):
            _fail('segment lies outside the declared output coverage')
        occupied.extend(segment['coverage'])
    occupied.sort()
    if any(a[1] > b[0] for a, b in zip(occupied, occupied[1:])):
        _fail('two segments claim the same output ordinal')
    value.update(coverage=coverage, segments=segments)
    return value


def _completion(value, budget):
    if value is not None:
        _fields(value, ('reason', 'evidence_refs'))
        if value['reason'] not in ('input_exhausted', 'demand_satisfied'):
            _fail('unknown local completion reason')
        value['evidence_refs'] = [_ref(ref) for ref in budget.items(value['evidence_refs'])]
    return value


def decode_operator_completion(value, *, bounds):
    """Detach bounded local completion evidence before handing it to a Saver."""
    budget = _Budget(bounds)
    value = _completion(budget.copy(value), budget)
    return _freeze(value)


def decode_operator_manifest(value, *, bounds):
    """Validate one immutable local boundary, not its domain or durability proof.

    ``outputs.coverage`` is cumulative. Its segment list carries newly saved
    material; confirmation checks that it covers exactly the extension from the
    previous head. Old output bodies live under the active replay index rather
    than becoming permanent strong roots of every subsequent manifest.
    """
    budget = _Budget(bounds)
    value = budget.copy(value)
    _fields(value, ('schema', 'candidate', 'inputs', 'outputs', 'state_refs',
                    'source_cursor', 'completion',
                    *(('runtime',) if value.get('schema') in (INLINE_MANIFEST_SCHEMA, KERNEL_MANIFEST_SCHEMA) else ()),
                    *(('kernel',) if value.get('schema') == KERNEL_MANIFEST_SCHEMA else ())))
    if value['schema'] not in (MANIFEST_SCHEMA, INLINE_MANIFEST_SCHEMA, KERNEL_MANIFEST_SCHEMA):
        _fail('unsupported manifest version', 'INCOMPATIBLE_HISTORY')
    candidate = _candidate(value['candidate'])
    unit = candidate['unit']
    unit_id = identity(unit)
    value['inputs'] = _ordered([_input(item, budget, unit) for item in budget.items(value['inputs'])],
        lambda item: (operator_stream_id(item['stream']), item['input_port']))
    value['outputs'] = _ordered([_output(item, budget, unit_id) for item in budget.items(value['outputs'])],
        lambda item: operator_stream_id(item['stream']))
    states = value['state_refs']
    if type(states) is not dict or len(states) > bounds.max_nodes:
        _fail('state reference set exceeds the node bound', 'BUDGET_EXCEEDED')
    for key, ref in states.items():
        _id(key); states[key] = _ref(ref)
    if unit['scope_kind'] == 'source':
        from .local_boundary import _cursor
        if value['inputs'] or value['source_cursor'] is None:
            _fail('source unit requires its cursor and has no operator inputs')
        cursor = _cursor(value['source_cursor'], budget)
        if cursor['split_id'] != unit['scope_id']:
            _fail('source cursor belongs to another split', 'FENCED')
        value['source_cursor'] = cursor
    elif value['source_cursor'] is not None:
        _fail('only a source unit may supply a source cursor')
    completion = _completion(value['completion'], budget)
    if value['schema'] in (INLINE_MANIFEST_SCHEMA, KERNEL_MANIFEST_SCHEMA):
        if 'runtime' in states:
            _fail('runtime cannot be both inline and separately referenced')
        inline_operator_runtime(value, bounds=bounds)
    if value['schema'] == KERNEL_MANIFEST_SCHEMA:
        from .operator_kernel_image import validate_compact_kernel
        if 'kernel' in states or any(item['pending'] for item in value['inputs']):
            _fail('inline kernel cannot replace separate state or pending inputs')
        validate_compact_kernel(value['kernel'], candidate=candidate)
    if completion is not None and completion['reason'] == 'input_exhausted':
        if any(item['pending'] for item in value['inputs']):
            _fail('completed unit cannot retain an unfinished input')
    # copy() already admitted the exact encoded size. The validators above
    # only reorder or coalesce existing fields; no serialized copy is needed
    # until the caller actually encodes a manifest for persistence.
    return _freeze(value)


def operator_manifest_media(value):
    """Return the exact storage type for a checked local manifest version."""
    if value['schema'] == MANIFEST_SCHEMA:
        return MANIFEST_MEDIA
    if value['schema'] == INLINE_MANIFEST_SCHEMA:
        return INLINE_MANIFEST_MEDIA
    if value['schema'] == KERNEL_MANIFEST_SCHEMA:
        return KERNEL_MANIFEST_MEDIA
    _fail('unsupported manifest version', 'INCOMPATIBLE_HISTORY')


def inline_operator_runtime(value, *, bounds):
    """Expand same-version runtime facts, or return None for an old reference.

    The caller has validated the containing manifest and owns its temporary
    workspace. This pure projection performs no storage read or retention.
    """
    if value['schema'] == MANIFEST_SCHEMA:
        return None
    if value['schema'] not in (INLINE_MANIFEST_SCHEMA, KERNEL_MANIFEST_SCHEMA):
        _fail('unsupported manifest version', 'INCOMPATIBLE_HISTORY')
    from .operator_runtime import expand_operator_runtime
    return expand_operator_runtime(value['runtime'], finished=value['completion'] is not None, bounds=bounds)


def decode_operator_output(value, *, bounds):
    """Detach one stream's exact output coverage and bounded material selection."""
    budget = _Budget(bounds)
    value = budget.copy(value)
    if type(value) is not dict or type(value.get('stream')) is not dict:
        _fail('output requires its original stream')
    _stream(value['stream'])
    return _freeze(_output(value, budget, value['stream']['producer_unit_id']))


def decode_operator_outputs(value, *, unit_id, bounds):
    """Validate a complete bounded delta set, including shared fanout bodies."""
    _digest(unit_id)
    budget = _Budget(bounds)
    value = budget.copy(value)
    return _freeze(_ordered([_output(item, budget, unit_id) for item in budget.items(value)],
                           lambda item: operator_stream_id(item['stream'])))


def encode_operator_manifest(value, *, bounds):
    """Encode canonical local state after checking the complete value budget."""
    return _Budget(bounds).raw(thaw_json(decode_operator_manifest(value, bounds=bounds)))


def operator_manifest_roots(value, *, bounds, media_type=None):
    """Project strong state roots; replay output roots belong to the live index.

    A manifest authenticates output descriptors, but must not pin all previously
    consumed output bodies forever. Candidates explicitly retain new segments
    before confirmation; the journal's output index then assumes that custody.
    """
    from .dataflow_codec import artifact_reference_from_fields
    value = decode_operator_manifest(value, bounds=bounds)
    if media_type is not None and operator_manifest_media(value) != media_type:
        _fail('manifest schema differs from its storage type', 'CORRUPT_ARTIFACT')
    refs = list(value['state_refs'].values())
    if value['source_cursor'] is not None:
        cursor = value['source_cursor']
        if cursor['lease_ref'] is not None:
            refs.append(cursor['lease_ref'])
        refs.extend(cursor['pending_refs'])
    if value['completion'] is not None:
        refs.extend(value['completion']['evidence_refs'])
    return tuple(artifact_reference_from_fields(dict(ref)) for ref in refs)


def _operator_segment(value, *, bounds):
    """Detach and validate one private segment tree before its final use."""
    budget = _Budget(bounds)
    value = budget.copy(value)
    if type(value) is not dict:
        _fail('output segment requires a closed mapping')
    inline = value.get('schema') == INLINE_SEGMENT_SCHEMA
    _fields(value, ('schema', 'producer_unit_id', 'output_port',
                    'position_range' if inline else 'positions', 'records_ref'))
    if value['schema'] not in (SEGMENT_SCHEMA, DIRECT_SEGMENT_SCHEMA, INLINE_SEGMENT_SCHEMA):
        _fail('unsupported output segment version', 'INCOMPATIBLE_HISTORY')
    _digest(value['producer_unit_id']); _id(value['output_port'])
    if inline:
        _position_range(value['position_range'], bounds)
    else:
        previous = -1
        for position in budget.items(value['positions']):
            _uint(position)
            if position <= previous or position >= 2**63 - 1:
                _fail('segment positions must retain original increasing ordinals')
            previous = position
        if not value['positions']:
            _fail('output segment cannot be empty')
    value['records_ref'] = _ref(value['records_ref'])
    # Records, their nested payloads and sidecars are validated by 14's
    # original typed traversal; arbitrary JSON is not a RecordBlocks body.
    from .record_codec import RECORD_FRAMES_MEDIA_TYPE
    allowed = (_record_media() if inline else ('application/x-demiflow-records-v3', 'application/x-demiflow-material-records.v1',
                RECORD_FRAMES_MEDIA_TYPE) if value['schema'] == DIRECT_SEGMENT_SCHEMA else
               ('application/x-demiflow-terminal-segments.v1',))
    if value['records_ref']['media_type'] not in allowed:
        _fail('segment requires its original RecordBlocks index')
    return value


def _position_range(value, bounds):
    if type(value) is not list or len(value) != 2:
        _fail('inline output positions require one exact interval')
    start, end = value
    _uint(start); _uint(end)
    if not 0 <= start < end <= 2**63 - 1:
        _fail('inline output positions require a nonempty int63 interval')
    if end - start > bounds.max_pending_events:
        _fail('inline output positions exceed their original bounded window', 'BUDGET_EXCEEDED')
    return start, end


def operator_segment_positions(value):
    """Read validated original ordinals without expanding a dense interval."""
    return range(*value['position_range']) if value['schema'] == INLINE_SEGMENT_SCHEMA else value['positions']


def inline_operator_segment(descriptor, stream, *, bounds):
    """Authenticate an in-head position interval against its original data.

    The segment identity binds producer, port, exact positions and body ref.
    This is metadata validation only; callers still verify the actual Record
    count and typed material before confirming or replaying original output.
    """
    if descriptor.get('schema') != INLINE_DESCRIPTOR_SCHEMA:
        return None
    _stream(dict(stream))
    value = dict(schema=INLINE_SEGMENT_SCHEMA, producer_unit_id=stream['producer_unit_id'],
        output_port=stream['output_port'], position_range=descriptor['position_range'],
        records_ref=descriptor['material'])
    return validate_operator_segment_selection(value, descriptor, bounds=bounds)


def decode_operator_segment(value, *, bounds):
    """Validate a bounded position map over an original RecordBlocks body."""
    return _freeze(_operator_segment(value, bounds=bounds))


def operator_segment_id(value, *, bounds):
    """Bind original producer ordinals to the exact immutable record body."""
    return identity(_operator_segment(value, bounds=bounds))


def operator_segment_roots(value, *, bounds, media_type=None):
    """Return the original index or single leaf; nested payloads remain typed."""
    from .dataflow_codec import artifact_reference_from_fields
    value = decode_operator_segment(value, bounds=bounds)
    if media_type is not None and media_type != operator_segment_media(value):
        _fail('segment storage type differs from its format')
    return (artifact_reference_from_fields(dict(value['records_ref'])),)


def operator_segment_media(value):
    """Return the exact storage type for a decoded output segment version."""
    if value['schema'] == SEGMENT_SCHEMA:
        return SEGMENT_MEDIA
    if value['schema'] == DIRECT_SEGMENT_SCHEMA:
        return DIRECT_SEGMENT_MEDIA
    _fail('unsupported output segment version', 'INCOMPATIBLE_HISTORY')


def validate_operator_segment_selection(segment, descriptor, *, bounds):
    """Bind exact original body rows to their authenticated stream ordinals.

    A dense descriptor numbers only the selected rows, starting at its saved
    ``route_start``. The body's independent producer positions remain intact;
    sparse hash routes never claim that their unselected rows were consumed.
    Descriptors without that tag retain their original producer coordinates.
    """
    segment = _operator_segment(segment, bounds=bounds)
    budget = _Budget(bounds)
    descriptor = _segment(budget.copy(descriptor), budget)
    positions = operator_segment_positions(segment)
    inline = descriptor.get('schema') == INLINE_DESCRIPTOR_SCHEMA
    if inline != (segment['schema'] == INLINE_SEGMENT_SCHEMA) or inline and (
            segment['position_range'] != descriptor['position_range']
            or segment['records_ref'] != descriptor['material']):
        _fail('inline segment differs from its original descriptor', 'CORRUPT_ARTIFACT')
    # This exact private tree has already passed the complete segment grammar.
    # Hash it before freezing; another detach/freeze/thaw adds no validation.
    if identity(segment) != descriptor['segment_id']:
        _fail('segment identity differs from its original positions', 'CORRUPT_ARTIFACT')
    if any(end > len(positions) for _, end in descriptor['selection']):
        _fail('output selection exceeds its saved position map', 'CORRUPT_ARTIFACT')
    if 'route_start' in descriptor:
        return _freeze(segment)  # _segment already proves the exact dense row mapping.
    pairs = []
    for start, end in descriptor['selection']:
        for index in range(start, end):
            position = positions[index]
            if pairs and pairs[-1][1] == position:
                pairs[-1][1] += 1
            else:
                pairs.append([position, position + 1])
    if pairs != descriptor['coverage']:
        _fail('output selection differs from original producer ordinals', 'CORRUPT_ARTIFACT')
    return _freeze(segment)


def _transition_error(message):
    _fail('transition: ' + message)


def validate_operator_transition(previous, current, *, bounds, shared_group=False):
    """Check exact monotonic local progress and newly materialized output ranges.

    A missing previous version is valid only for an explicit first candidate.
    Every previously represented input remains represented, including pending
    calls. A confirmed completed unit is immutable. Return the detached current
    manifest; do not read another operator, write storage or grant authority.
    """
    current = decode_operator_manifest(current, bounds=bounds)
    candidate = current['candidate']
    unit = candidate['unit']
    if previous is None:
        if candidate['expected_version'] != 0:
            _transition_error('missing declared predecessor')
        old_inputs, old_outputs = {}, {}
    else:
        previous = decode_operator_manifest(previous, bounds=bounds)
        if (previous['candidate']['unit'] != unit
                or previous['candidate']['version'] != candidate['expected_version']):
            _transition_error('unit or predecessor changed')
        if previous['completion'] is not None:
            if not shared_group:
                _transition_error('a completed unit cannot advance again')
            # New candidate-bound demand material may authenticate the same
            # finished member; its original business facts remain immutable.
            if (current['completion'] is None
                    or previous['completion']['reason'] != current['completion']['reason']
                    or previous['inputs'] != current['inputs']
                    or previous['source_cursor'] != current['source_cursor']
                    or tuple((item['stream'], item['coverage']) for item in previous['outputs'])
                        != tuple((item['stream'], item['coverage']) for item in current['outputs'])):
                _transition_error('a finished shared member cannot change its business progress')

        old_inputs = {(operator_stream_id(item['stream']), item['input_port']): item
                      for item in previous['inputs']}
        old_outputs = {operator_stream_id(item['stream']): item for item in previous['outputs']}
        old_source, source = previous['source_cursor'], current['source_cursor']
        if old_source is not None and (source['next_sequence'] < old_source['next_sequence']
                or old_source['end_of_input'] and not source['end_of_input']):
            _transition_error('source progress regressed')
    inputs = {(operator_stream_id(item['stream']), item['input_port']): item
              for item in current['inputs']}
    outputs = {operator_stream_id(item['stream']): item for item in current['outputs']}
    if not old_inputs.keys() <= inputs.keys() or not old_outputs.keys() <= outputs.keys():
        _transition_error('previous stream disappeared without a retirement proof')
    for key, old in old_inputs.items():
        new = inputs[key]
        for field in ('represented', 'completed'):
            if not operator_ranges_contain(new[field], old[field], bounds=bounds):
                _transition_error('confirmed input progress regressed')
    own_id = operator_unit_id(unit, bounds=bounds)
    if any(item['stream']['producer_unit_id'] == own_id for item in current['inputs']):
        _transition_error('an operator cannot depend on its own future output')
    for stream_id, output in outputs.items():
        old = old_outputs.get(stream_id)
        coverage = () if old is None else old['coverage']
        if not operator_ranges_contain(output['coverage'], coverage, bounds=bounds):
            _transition_error('confirmed output progress regressed')
        needed = operator_ranges_difference(output['coverage'], coverage, bounds=bounds)
        supplied = merge_operator_ranges([pair for item in output['segments']
                                          for pair in item['coverage']], bounds=bounds)
        if needed != supplied:
            _transition_error('new output lacks its exact material coverage')
    completion = current['completion']
    if completion is not None:
        if completion['reason'] == 'demand_satisfied' and not completion['evidence_refs']:
            _transition_error('early completion requires original demand evidence')
        if (unit['scope_kind'] == 'source' and completion['reason'] == 'input_exhausted'
                and not current['source_cursor']['end_of_input']):
            _transition_error('source exhaustion requires its original EOF')
    return current
