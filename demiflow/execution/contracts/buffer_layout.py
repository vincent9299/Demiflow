"""Closed native-buffer layout and owner-preserving, read-only row views.

This module describes existing immutable data. It never allocates shared
memory, opens a descriptor, sends a message, or grants storage. Native arrays
created here retain the caller's owner through Arrow's foreign-buffer base.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
import base64
import json
import math
import struct
from types import MappingProxyType

from .dataflow_errors import DataflowError


_SCHEMA = 'demiflow.buffer_layout.v1'
_EXTERNAL_SCHEMA = 'demiflow.buffer_layout.v2'
_RECORD_FIELDS = frozenset({'record_id', 'source_position', 'sequence',
    'encoded_bytes', 'schema_ref', 'block_partition', 'material_refs', 'value_index'})
_NODE_FIELDS = {
    'scalar': {'kind', 'value'}, 'mapping': {'kind', 'fields'},
    'list': {'kind', 'items'}, 'tuple': {'kind', 'items'},
    'bytes': {'kind', 'buffer_index', 'offset', 'length'},
    'ndarray': {'kind', 'dtype', 'shape', 'strides', 'buffer_index', 'offset'},
    'arrow_array': {'kind', 'type_schema', 'length', 'offset', 'null_count', 'buffer_indices', 'children'},
    'arrow_element': {'kind', 'array_index', 'row_index'},
}


def _fail(message, *, budget=False):
    raise DataflowError('BUDGET_EXCEEDED' if budget else 'INVALID_CONTRACT', message)


def _int(value, label, *, maximum=2**63 - 1):
    if type(value) is not int or not 0 <= value <= maximum:
        _fail(label + ' must be a bounded nonnegative integer')
    return value


def _array(value, label):
    if type(value) not in (tuple, list):
        _fail(label + ' must be an array')
    return value


def _closed(value, fields, label):
    if not isinstance(value, Mapping) or set(value) != fields:
        _fail(label + ' has unexpected fields')


def layout_bytes(layout):
    """Canonical bounded metadata bytes; no native body is encoded here."""
    from .dataflow import thaw_json
    return json.dumps(thaw_json(layout), sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode('utf8')


@dataclass(frozen=True)
class BufferTransportResidency:
    """Bytes charged to the original producer and one receiving instance.

    ``preparation_bytes`` includes a private-to-shared copy when required.
    The body remains owned by the producer even when receiver_bytes omits it;
    these pure facts never release that owner or authorize a shared mapping.
    """
    producer_bytes: int
    receiver_bytes: int
    preparation_bytes: int
    metadata_bytes: int


def buffer_transport_residency(*, backing_bytes, layout_encoded_bytes,
                               layout_resident_bytes, buffer_count,
                               shared_backing, direct_output, source_backing_bytes=None):
    """Project bounded native transport costs without allocating a body.

    The compiler supplies proven ceilings; the transport supplies the same
    facts for its validated layout and complete packed backing. Metadata
    includes both descriptor forms and bounded mapping/view/pin shells.
    ``shared_backing`` is a resource premise, not proof of pair permission.
    Only the original transport may apply it after validating the sealed
    same-host requirement and actual immutable descriptor. An ordinary socket
    receiver owns a new body. A private producer copying to shared memory
    needs both original and new bodies until the copy actually completes.
    ``source_backing_bytes`` includes a retained private parent, if larger
    than the packed output; omission means a full source of backing_bytes.
    """
    for value, name in ((backing_bytes, 'backing_bytes'),
                        (layout_encoded_bytes, 'layout_encoded_bytes'),
                        (layout_resident_bytes, 'layout_resident_bytes'),
                        (buffer_count, 'buffer_count')):
        _int(value, name)
    if type(shared_backing) is not bool or type(direct_output) is not bool:
        _fail('native transport premises must be booleans')
    source = backing_bytes if source_backing_bytes is None else _int(source_backing_bytes, 'source_backing_bytes')
    if buffer_count > 65536:
        _fail('native transport buffer count exceeds layout bound', budget=True)
    metadata = 2 * layout_resident_bytes + 2 * layout_encoded_bytes + 1024 + 256 * buffer_count
    producer = backing_bytes + metadata
    receiver = metadata + (0 if shared_backing else backing_bytes)
    peak = producer + (source if shared_backing and not direct_output else 0)
    for value in (metadata, producer, receiver, peak):
        _int(value, 'native transport residency')
    return BufferTransportResidency(producer, receiver, peak, metadata)


@dataclass(frozen=True, slots=True)
class _SharedBackingOwner:
    """Private local pin of a validated transport borrow, never a wire value.

    The original borrow owner still controls physical close and ACK. This
    wrapper only carries its accounting projection through trusted row views.
    """
    owner: object
    backing_bytes: int
    spans: tuple

    def __post_init__(self):
        _int(self.backing_bytes, 'shared backing')


def _shared_backing_owner(owner, *, backing_bytes, buffers):
    return _SharedBackingOwner(owner, backing_bytes, _retained_buffer_spans(buffers))


def buffer_block_resident_charge(block):
    """Return this instance's body charge while preserving the physical pin.

    A BufferBlock always retains and describes its complete physical body.
    Only the private owner installed by the validated transport may refer its
    charge to the original producer. Unknown/public owners remain full cost.
    """
    return block._transport_resident_charge


@dataclass(frozen=True, slots=True)
class BufferHoldingFacts:
    """Pinned immutable backing facts for incremental local add/remove accounting.

    Spans identify complete trusted parents, including overlapping views. The
    layout is charged once per block identity. A zero body charge represents an
    original validated producer hold, never permission to drop the owner pin.
    This is process-local evidence and has no wire or resource-grant meaning.
    """
    block: object
    identity: int
    parent_spans: tuple[tuple[int, int], ...]
    backing_bytes: int
    layout_bytes: int
    body_charge: int


# Physical accounts intentionally keep facts without pinning provider bodies.
# Python may reuse id(obj) before the provider's next removal projection. These
# process-local tokens therefore outlive addresses, but never retain the body.
from itertools import count as _identity_count
from threading import RLock as _IdentityLock
import weakref as _identity_weakref

_holding_identities = {}
_holding_sequence = _identity_count(1)
_holding_identity_lock = _IdentityLock()


def _next_holding_identity():
    token = next(_holding_sequence)
    if token >= 2**63:
        _fail('Native holding identity window is exhausted', budget=True)
    return token


def _holding_identity(value):
    key = id(value)
    with _holding_identity_lock:
        entry = _holding_identities.get(key)
        if entry is not None and entry[0]() is value:
            return entry[1]
        token = _next_holding_identity()
        def exited(ref):
            with _holding_identity_lock:
                current = _holding_identities.get(key)
                if current is not None and current[0] is ref:
                    del _holding_identities[key]
        _holding_identities[key] = _identity_weakref.ref(value, exited), token
        return token


def buffer_block_holding_facts(block):
    """Borrow this block's proven parents and layout while pinning its owner."""
    if type(block) is not BufferBlock:
        _fail('Holding facts require an original validated BufferBlock')
    return BufferHoldingFacts(block, block._holding_identity, block._retained_spans,
        block.resident_bytes, block._layout_resident_bytes, block._transport_resident_charge)


def _owns_shared_backing(owner, buffers, physical=None):
    return (type(owner) is _SharedBackingOwner and buffers is not None
            and (physical is None or physical <= owner.backing_bytes)
            and all(any(start >= low and stop <= high for low, high in owner.spans)
                    for start, stop in _retained_buffer_spans(buffers)))


def _buffer_block_resident_charge(block):
    return 0 if _owns_shared_backing(block.owner, block.buffers, block.resident_bytes) else block.resident_bytes


@dataclass(frozen=True)
class FrozenRowLayoutBound:
    """Native wire metadata, resident metadata and complete backing ceilings.

    encoded_bytes excludes the native body; metadata_bytes counts its closed
    descriptor tree; backing_bytes retains the entire original owner.
    """
    encoded_bytes: int
    metadata_bytes: int
    backing_bytes: int


def frozen_row_layout_bound(payload_bytes, *, record_metadata, backing_bytes, bounds, record_count=1):
    """Bound the native format of one independently frozen ordinary row.

    ``record_metadata`` is the caller's maximal closed record descriptor (all
    fields except value_index). ``backing_bytes`` must bound the complete
    original owner, including a projected-away parent, not the visible slice.
    Arrow source layouts and arbitrary BufferRowRef parents need a different
    proof. No buffer, array, Record or runtime owner is constructed here.

    Each typed value costs at least the original codec's 12-byte null node.
    The widest native descriptor is a 32-dimensional primitive ndarray. One
    child edge and one buffer span per value also cover all mapping/list edges
    and distinct frozen backing owners. Payload text is counted separately:
    scalar encodings and mapping keys are retained from the original payload.
    """
    from .record_codec import metadata_structure_bound as metadata_bytes, _MAX_NODES
    if type(record_count) is not int or record_count <= 0:
        _fail('frozen layout requires a positive row count')
    for value in (payload_bytes, backing_bytes):
        if type(value) is not int or value < 0:
            _fail('frozen row layout bound requires nonnegative byte limits')
    if set(record_metadata) != _RECORD_FIELDS - {'value_index'}:
        _fail('frozen row layout bound requires complete record metadata')
    maximum = 2**63 - 1
    nodes = min(record_count * _MAX_NODES, payload_bytes // 12 + record_count)
    array = dict(kind='ndarray', dtype='|c256', shape=[maximum] * 32,
        strides=[maximum] * 32, buffer_index=65535, offset=maximum)
    # Exact built-in temporal scalar is the widest supported scalar shell;
    # variable strings and integers are already in payload_bytes.
    scalar = dict(kind='scalar', value=dict(t='datetime', v=[maximum] * 7,
        fold=1, tz=dict(kind='fixed', microseconds=maximum, name=''), offset_us=maximum))
    span = dict(length=maximum, alignment=1)
    edge = ['', 65535]
    root = dict(schema=_SCHEMA, records=[{**record_metadata, 'value_index': 65535}],
                values=[], buffers=[])
    shell_wire = max(len(layout_bytes(array)), len(layout_bytes(scalar)))
    shell_memory = max(metadata_bytes(array), metadata_bytes(scalar))
    encoded = (record_count * len(layout_bytes(root)) + payload_bytes
               + nodes * (shell_wire + len(layout_bytes(span)) + len(layout_bytes(edge)) + 3))
    resident = (record_count * metadata_bytes(root) + 4 * payload_bytes
                + nodes * (shell_memory + metadata_bytes(span) + metadata_bytes(edge) + 32))
    # The actual layout owner independently enforces this wire ceiling. The
    # structural resident proof is not obtained by multiplying that ceiling.
    return FrozenRowLayoutBound(min(encoded, record_count * bounds.max_control_bytes), resident, backing_bytes)


def _layout_budget(layout, bounds):
    """Measure exact canonical metadata before copies, encoders or DTOs."""
    from types import SimpleNamespace, MappingProxyType
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow_codec import _Projection
    maximum = bounds.max_control_bytes if bounds is not None else 1024 * 1024
    depth = min(32, bounds.max_depth) if bounds is not None else 32
    mapping_types, sequence_types = (dict, MappingProxyType), (tuple, list)
    count = 0
    def check(item, level):
        nonlocal count
        count += 1
        if count > 65536 or level > depth:
            _fail('buffer layout exceeds structural budget', budget=True)
        if type(item) in mapping_types:
            mapping = _plain_mapping(item)
            if mapping is None:
                _fail('buffer layout requires a builtin mapping backing')
            if count + 2 * len(mapping) > 65536:
                _fail('buffer layout exceeds structural budget', budget=True)
            for key, value in mapping.items():
                check(key, level + 1)
                check(value, level + 1)
        elif type(item) in sequence_types:
            if count + len(item) > 65536:
                _fail('buffer layout exceeds structural budget', budget=True)
            for value in item:
                check(value, level + 1)
    try:
        check(layout, 0)
    finally:
        # The recursive validator has no future consumer. Release its closure
        # immediately on success or refusal, rather than awaiting cyclic GC.
        check = None
    projection = _Projection(SimpleNamespace(max_control_bytes=maximum, max_depth=depth + 1), emit=False)
    try:
        projection.json(layout, 0)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            _fail('buffer layout exceeds metadata byte budget', budget=True)
        raise
    return projection.size


def _arrow_type(node, bounds):
    import pyarrow as pa
    from .record_schema import decode
    if bounds is None:
        from types import SimpleNamespace
        bounds = SimpleNamespace(max_control_bytes=65536, max_batch_bytes=65536,
                                 max_depth=32, max_nodes=65536)
    schema = decode(node['type_schema'], bounds=bounds)
    if len(schema) != 1 or schema.field(0).name != 'value':
        _fail('native Arrow schema must describe one value field')
    kind = schema.field(0).type
    allowed = (pa.types.is_boolean(kind) or pa.types.is_integer(kind) or pa.types.is_floating(kind)
        or pa.types.is_decimal(kind) or pa.types.is_temporal(kind) or pa.types.is_fixed_size_binary(kind)
        or pa.types.is_binary(kind) or pa.types.is_string(kind) or pa.types.is_large_binary(kind)
        or pa.types.is_large_string(kind) or pa.types.is_list(kind) or pa.types.is_large_list(kind)
        or pa.types.is_struct(kind))
    if not allowed:
        _fail('unregistered native Arrow physical type')
    return kind


def validate_buffer_layout(layout, buffers=None, *, bounds=None, row_count=None, allow_unbound=False, owner=None):
    """Validate the complete closed tree and every byte/index range before use.

With buffers present, offsets/null maps and Arrow children are validated too.
Unbound source layouts are allowed only inside a process, before publication.
"""
    _validated_layout_bytes(layout, buffers, bounds=bounds, row_count=row_count,
                            allow_unbound=allow_unbound, owner=owner)


def _validated_layout_bytes(layout, buffers=None, *, bounds=None, row_count=None, allow_unbound=False, owner=None):
    """Return the size measured by this same complete layout validation."""
    encoded_bytes = _layout_budget(layout, bounds)
    _closed(layout, {'schema', 'records', 'values', 'buffers'}, 'buffer layout')
    if layout['schema'] not in (_SCHEMA, _EXTERNAL_SCHEMA):
        _fail('unsupported native buffer schema')
    records, values, spans = (_array(layout[name], 'buffer layout.' + name)
                              for name in ('records', 'values', 'buffers'))
    if row_count is not None and len(records) != row_count:
        _fail('native record count differs from transfer block')
    if buffers is not None and (type(buffers) is not tuple or len(buffers) != len(spans)):
        _fail('native buffer count differs from layout')
    lengths = []
    for index, span in enumerate(spans):
        _closed(span, {'length', 'alignment'}, 'buffer span')
        length, alignment = _int(span['length'], 'buffer length'), _int(span['alignment'], 'buffer alignment')
        if not alignment or alignment & (alignment - 1) or alignment > 4096:
            _fail('buffer alignment must be a supported power of two')
        lengths.append(length)
        if buffers is not None:
            view = buffers[index]
            if (type(view) is not memoryview or not view.contiguous or not view.readonly
                    or view.nbytes != length):
                _fail('native buffer must be a complete contiguous readonly byte span')
            if length:
                import pyarrow as pa
                if pa.py_buffer(view).address % alignment:
                    _fail('native buffer address violates declared alignment')
    if (bounds is not None and sum(lengths) > bounds.max_resident_bytes
            and not _owns_shared_backing(owner, buffers)):
        _fail('native buffers exceed the receiver resident bound', budget=True)
    depths = []
    def child(index, before):
        _int(index, 'native child index')
        if index >= before:
            _fail('native nodes must only refer to completed nodes')
        return index
    def span(index, offset, length):
        _int(index, 'native buffer index')
        _int(offset, 'native offset')
        _int(length, 'native length')
        if index >= len(lengths) or offset > lengths[index] or length > lengths[index] - offset:
            _fail('native view lies outside its backing buffer')
    for index, node in enumerate(values):
        if not isinstance(node, Mapping) or type(node.get('kind')) is not str or node['kind'] not in _NODE_FIELDS:
            _fail('unsupported native value node')
        kind = node['kind']
        _closed(node, _NODE_FIELDS[kind], 'native ' + kind)
        children = []
        if kind == 'scalar':
            from .record_codec import _decode_value, _encode_value
            from .dataflow import thaw_json
            raw = thaw_json(node['value'])
            if (not isinstance(raw, dict) or raw.get('t') in {'map', 'list', 'tuple', 'set', 'frozenset', 'bytes', 'numpy_array'}
                    or _encode_value(_decode_value(raw)) != raw):
                _fail('native scalar must use the exact original scalar codec')
        elif kind == 'mapping':
            names = set()
            for pair in _array(node['fields'], 'native mapping fields'):
                if (type(pair) not in (tuple, list) or len(pair) != 2
                        or type(pair[0]) is not str or pair[0] in names):
                    _fail('native mapping field is malformed or duplicated')
                names.add(pair[0])
                children.append(child(pair[1], index))
        elif kind in ('list', 'tuple'):
            children = [child(item, index) for item in _array(node['items'], 'native items')]
        elif kind == 'bytes':
            span(node['buffer_index'], node['offset'], node['length'])
        elif kind == 'ndarray':
            import numpy as np
            try:
                dtype = np.dtype(node['dtype'])
            except (TypeError, ValueError) as exc:
                raise DataflowError('INVALID_CONTRACT', 'invalid native dtype') from exc
            if (type(node['dtype']) is not str or dtype.str != node['dtype'] or dtype.hasobject
                    or dtype.fields is not None or dtype.kind not in 'biufc' or dtype.itemsize <= 0):
                _fail('unsupported native dtype')
            shape, strides = _array(node['shape'], 'native shape'), _array(node['strides'], 'native strides')
            if len(shape) != len(strides) or len(shape) > 32:
                _fail('native shape/stride rank is invalid')
            for amount in (*shape, *strides):
                _int(amount, 'native shape/stride')
            size = 0 if 0 in shape else dtype.itemsize + sum((n - 1) * stride for n, stride in zip(shape, strides))
            if math.prod(shape) > 2**63 - 1 or size > 2**63 - 1:
                _fail('native shape address arithmetic overflow')
            span(node['buffer_index'], node['offset'], size)
        elif kind == 'arrow_array':
            kind_type = _arrow_type(node, bounds)
            for name in ('length', 'offset', 'null_count'):
                _int(node[name], 'Arrow ' + name)
            if node['null_count'] > node['length'] or node['offset'] + node['length'] > 2**63 - 1:
                _fail('Arrow length/null count is invalid')
            indices = _array(node['buffer_indices'], 'Arrow buffers')
            if len(indices) != kind_type.num_buffers:
                _fail('Arrow buffer count differs from physical type')
            for buf in indices:
                if buf is not None:
                    span(buf, 0, 0)
            children = [child(item, index) for item in _array(node['children'], 'Arrow children')]
            if len(children) != kind_type.num_fields:
                _fail('Arrow child count differs from physical type')
            for number, at in enumerate(children):
                if values[at]['kind'] != 'arrow_array' or _arrow_type(values[at], bounds) != kind_type.field(number).type:
                    _fail('Arrow child type differs from its field')
            _validate_arrow_ranges(node, kind_type, values, lengths, buffers)
        else:
            at = child(node['array_index'], index)
            if values[at]['kind'] != 'arrow_array':
                _fail('Arrow element must name an Arrow array')
            if _int(node['row_index'], 'Arrow row index') >= values[at]['length']:
                _fail('Arrow element is outside its array')
            children = [at]
        depths.append(1 + max((depths[item] for item in children), default=0))
        if depths[-1] > (min(32, bounds.max_depth) if bounds is not None else 32):
            _fail('native value graph exceeds depth budget', budget=True)
    for record in records:
        unbound = allow_unbound and isinstance(record, Mapping) and set(record) == {'value_index'}
        _closed(record, {'value_index'} if unbound else _RECORD_FIELDS, 'native record')
        at = _int(record['value_index'], 'native row index')
        if at >= len(values) or values[at]['kind'] != 'mapping':
            _fail('native row must identify a mapping')
        if not unbound:
            _validate_record_metadata(record)
            if layout['schema'] == _SCHEMA:
                if any(ref.get('kind') == 'external_content' for ref in record['material_refs']):
                    _fail('External content requires buffer_layout.v2')
    return encoded_bytes


def _validate_arrow_ranges(node, kind, values, lengths, buffers):
    import pyarrow as pa
    indices = node['buffer_indices']
    total = node['offset'] + node['length']
    def require(number, size):
        at = indices[number]
        if at is None:
            if size:
                _fail('Arrow buffer is missing')
        elif lengths[at] < size:
            _fail('Arrow buffer is shorter than its logical range')
    if node['null_count'] or indices[0] is not None:
        require(0, (total + 7) // 8)
        if buffers is not None and indices[0] is not None:
            bitmap = buffers[indices[0]].cast('B')
            actual_nulls = sum(not (bitmap[position // 8] & (1 << (position % 8)))
                               for position in range(node['offset'], total))
            if actual_nulls != node['null_count']:
                _fail('Arrow null count differs from its validity bitmap')
    variable = (pa.types.is_binary(kind) or pa.types.is_string(kind) or pa.types.is_large_binary(kind)
                or pa.types.is_large_string(kind) or pa.types.is_list(kind) or pa.types.is_large_list(kind))
    if variable:
        width = 8 if pa.types.is_large_binary(kind) or pa.types.is_large_string(kind) or pa.types.is_large_list(kind) else 4
        require(1, (total + 1) * width)
        if buffers is not None:
            offsets = buffers[indices[1]].cast('B')
            code, previous = '<q' if width == 8 else '<i', -1
            capacity = (values[node['children'][0]]['length'] if node['children'] else
                        (lengths[indices[2]] if indices[2] is not None else 0))
            for position in range(node['offset'], total + 1):
                value = struct.unpack_from(code, offsets, position * width)[0]
                if not previous <= value <= capacity or value < 0:
                    _fail('Arrow offsets are not a bounded monotone range')
                previous = value
    elif pa.types.is_struct(kind):
        if any(values[at]['length'] < total for at in node['children']):
            _fail('Arrow struct child is shorter than its parent')
    elif pa.types.is_boolean(kind):
        require(1, (total + 7) // 8)
    else:
        require(1, total * (kind.byte_width if pa.types.is_fixed_size_binary(kind) else kind.bit_width // 8))


def _validate_record_metadata(item):
    from .dataflow import thaw_json, MAX_RECORD_MATERIAL_REFS
    from .dataflow_codec import _WIRE_TYPES, _validate_field, _validate_record_material_reference
    specs = dict(_WIRE_TYPES['Record'][1])
    for name in ('record_id', 'source_position', 'encoded_bytes', 'sequence', 'schema_ref', 'block_partition'):
        _validate_field(thaw_json(item[name]), specs[name], 'Native record.' + name)
    refs = _array(item['material_refs'], 'native material refs')
    if len(refs) > MAX_RECORD_MATERIAL_REFS:
        _fail('native material reference budget exceeded', budget=True)
    seen, values = {}, []
    for raw in refs:
        ref = thaw_json(raw)
        _validate_record_material_reference(ref)
        if ref.get('kind') == 'external_content':
            domain = ref['domain']
            key = ('external', ref['provider'], ref['store_id'], ref['object_ref']['uri'], ref['object_ref']['sha256'],
                   domain['host_id'], domain['namespace_digest'], domain['challenge_digest'], ref['retention'])
        else:
            if ref['key'] != ref['digest']:
                _fail('Native material requires a content-addressed artifact')
            key = ('artifact', ref['store_id'], ref['digest'])
        if seen.setdefault(key, ref['size_bytes']) != ref['size_bytes']:
            _fail('Native material has conflicting sizes')
        if ref in values:
            _fail('Native material contains duplicate references')
        values.append(ref)


def _record_metadata(item):
    from .dataflow import Record, BlockPartition, thaw_json
    from .dataflow_codec import decode_artifact_reference, decode_record_material_reference
    block = item['block_partition']
    if block is not None:
        from dataclasses import fields
        _closed(block, {field.name for field in fields(BlockPartition)}, 'native block partition')
        block = BlockPartition(**thaw_json(block))
    return Record(record_id=item['record_id'], source_position=thaw_json(item['source_position']),
        inline=False, payload_ref=None, encoded_bytes=item['encoded_bytes'], sequence=item['sequence'],
        schema_ref=decode_artifact_reference(thaw_json(item['schema_ref'])), block_partition=block,
        material_refs=tuple(decode_record_material_reference(thaw_json(ref))
                            for ref in _array(item['material_refs'], 'native material refs')))


def _retained_buffer_spans(buffers):
    """Observe exact backing ranges without retaining additional buffer roots."""
    import numpy as np
    import pyarrow as pa
    spans = set()
    for view in buffers:
        parent = view
        while True:
            if type(parent) is memoryview:
                parent = parent.obj
            elif type(parent) is np.ndarray and parent.base is not None:
                parent = parent.base
            elif isinstance(parent, pa.Buffer) and parent.parent is not None:
                parent = parent.parent
            else:
                break
        try:
            raw = pa.py_buffer(parent)
        except (TypeError, ValueError, BufferError):
            _fail('native backing must expose a complete contiguous buffer')
        spans.add((raw.address, raw.address + raw.size))
    return _merge_buffer_spans(spans)


def _merge_buffer_spans(spans):
    merged = []
    for start, stop in sorted(spans):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(stop, merged[-1][1]))
        else:
            merged.append((start, stop))
    return tuple(merged)


def retained_buffer_bytes(buffers):
    """Measure distinct complete backing spans, including retained parents."""
    return sum(stop - start for start, stop in _retained_buffer_spans(buffers))


@dataclass(frozen=True)
class BufferBlock:
    """In-process read-only buffers retaining their original backing owner."""

    layout: Mapping
    buffers: tuple[memoryview, ...]
    owner: object
    resident_bytes: int

    def __post_init__(self):
        from .dataflow import _freeze_json, thaw_json
        _int(self.resident_bytes, 'BufferBlock.resident_bytes')
        if self.owner is None:
            _fail('native block requires its backing owner')
        # Admit detachment first, then validate the actual immutable snapshot.
        # Caller mutation between those steps cannot lend the old tree's
        # validation or measured size to a different frozen descriptor.
        _layout_budget(self.layout, None)
        layout = _freeze_json(thaw_json(self.layout), 'BufferBlock.layout')
        encoded_bytes = _validated_layout_bytes(layout, self.buffers, allow_unbound=True)
        spans = _retained_buffer_spans(self.buffers)
        if self.resident_bytes < sum(stop - start for start, stop in spans):
            _fail('native resident bytes omit retained buffers')
        object.__setattr__(self, '_holding_identity', _next_holding_identity())
        object.__setattr__(self, '_retained_spans', spans)
        object.__setattr__(self, 'layout', layout)
        # This immutable validated descriptor already has its bounded encoding.
        # Native row measurement must not re-encode it for every row/clone.
        object.__setattr__(self, '_layout_resident_bytes', 3 * encoded_bytes)
        # Immutable backing identity is proved once, not rescanned per row.
        object.__setattr__(self, '_transport_resident_charge', _buffer_block_resident_charge(self))


def _foreign(view, owner):
    import pyarrow as pa
    raw = pa.py_buffer(view)
    return pa.foreign_buffer(raw.address, raw.size, base=owner)


@lru_cache(maxsize=1)
def _primitive_arrow_types():
    # Fixed engine constants only: no caller schema or backing owner enters.
    import pyarrow as pa
    kinds = (pa.bool_(), pa.int8(), pa.int16(), pa.int32(), pa.int64(),
             pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
             pa.float16(), pa.float32(), pa.float64(), pa.binary(),
             pa.large_binary(), pa.string(), pa.large_string(), pa.date32(), pa.date64())
    return MappingProxyType({base64.b64encode(pa.schema([pa.field('value', kind)])
        .serialize()).decode('ascii'): kind for kind in kinds})


def _value_arrow_type(node):
    """Decode a type from the original block's admitted, frozen descriptor.

    BufferBlock construction already checked this exact schema, including its
    structure and canonical encoded size. Reconstructing a value need not
    serialize that same schema again. Wire admission still uses _arrow_type;
    the resulting array's physical buffers are still fully validated below.
    """
    kind = _primitive_arrow_types().get(node['type_schema'])
    if kind is not None:
        return kind
    import pyarrow as pa
    return pa.ipc.read_schema(pa.BufferReader(
        base64.b64decode(node['type_schema'], validate=True))).field(0).type


def _value(block, index):
    node = block.layout['values'][index]
    kind = node['kind']
    if kind == 'scalar':
        from .record_codec import _decode_value
        from .dataflow import thaw_json
        return _decode_value(thaw_json(node['value']))
    if kind == 'mapping':
        return MappingProxyType({key: _value(block, child) for key, child in node['fields']})
    if kind in ('tuple', 'list'):
        from .dataflow import _FrozenRowList
        values = tuple(_value(block, child) for child in node['items'])
        return _FrozenRowList(values) if kind == 'list' else values
    if kind == 'bytes':
        return bytes(block.buffers[node['buffer_index']][node['offset']:node['offset'] + node['length']])
    if kind == 'ndarray':
        import numpy as np
        return np.ndarray(tuple(node['shape']), dtype=node['dtype'],
            buffer=_foreign(block.buffers[node['buffer_index']], block.owner),
            offset=node['offset'], strides=tuple(node['strides']))
    if kind == 'arrow_array':
        import pyarrow as pa
        result = pa.Array.from_buffers(_value_arrow_type(node), node['length'],
            [None if at is None else _foreign(block.buffers[at], block.owner) for at in node['buffer_indices']],
            null_count=node['null_count'], offset=node['offset'],
            children=[_value(block, child) for child in node['children']])
        result.validate(full=True)
        return result
    return _value(block, node['array_index'])[node['row_index']].as_py()


@dataclass(frozen=True)
class BufferRowRef(Mapping):
    """A mapping row whose projections keep the same native buffer owner."""

    block: BufferBlock
    row_index: int
    field_map: tuple[tuple[str, str], ...] | None = None

    def __post_init__(self):
        if type(self.block) is not BufferBlock:
            _fail('native row requires an exact validated BufferBlock')
        if _int(self.row_index, 'BufferRowRef.row_index') >= len(self.block.layout['records']):
            _fail('native row is outside its block')
        original = {key for key, _ in self._fields()}
        if self.field_map is not None:
            if (type(self.field_map) is not tuple or len(self.field_map) > 65536
                    or any(type(pair) is not tuple or len(pair) != 2 or any(type(v) is not str for v in pair)
                           or pair[1] not in original for pair in self.field_map)
                    or len({pair[0] for pair in self.field_map}) != len(self.field_map)):
                _fail('native field projection must be unique and refer to original fields')
            _layout_budget({'fields': self.field_map}, None)

    def _fields(self):
        row = self.block.layout['records'][self.row_index]['value_index']
        return self.block.layout['values'][row]['fields']

    def __iter__(self):
        return (key for key, _ in (self.field_map if self.field_map is not None else self._fields()))

    def __len__(self):
        return len(self.field_map if self.field_map is not None else self._fields())

    def __getitem__(self, key):
        source = dict(self.field_map)[key] if self.field_map is not None else key
        return _value(self.block, dict(self._fields())[source])

    def project(self, fields):
        """Compose current-name/new-name pairs directly onto original fields."""
        if type(fields) is not tuple:
            _fail('native projection must be a tuple')
        current = dict(self.field_map) if self.field_map is not None else {key: key for key, _ in self._fields()}
        output = []
        for pair in fields:
            if type(pair) is not tuple or len(pair) != 2 or any(type(value) is not str for value in pair):
                _fail('native projection must contain name pairs')
            source, target = pair
            if source not in current:
                raise KeyError(source)
            output.append((target, current[source]))
        projected = tuple(output)
        # Same ordered names and original coordinates need no new view.
        # All requested pairs and source names were checked above.
        if projected == tuple(current.items()):
            return self
        return BufferRowRef(self.block, self.row_index, projected)


def restore_buffer_block(layout, buffers, *, owner, bounds):
    """Restore validated rows without copying native bodies or losing owners."""
    from .dataflow import clone_record
    # The actual receiver retains a mapped view, not another body. The
    # private transport owner must prove these exact original addresses;
    # all layout/metadata/range checks retain the consumer's actual bounds.
    validate_buffer_layout(layout, buffers, bounds=bounds, owner=owner)
    block = BufferBlock(layout, buffers, owner, retained_buffer_bytes(buffers))
    return tuple(clone_record(_record_metadata(item), inline=BufferRowRef(block, index),
                              _transport_hold=owner)
                 for index, item in enumerate(block.layout['records']))


def borrow_record(record, *, owner):
    """Make a reader shell whose extracted native arrays also retain owner."""
    return borrow_records((record,), owner=owner)[0]


def _borrow_buffer_block(original, owner):
    """Share only this exact block's immutable proof with a new reader pin."""
    if type(original) is not BufferBlock or owner is None:
        _fail('native borrow requires an original block and its backing owner')
    # Layout, parent spans and byte bounds were frozen at construction. Only
    # the owner changes; re-walking/copying the whole tree proves nothing new.
    # A released memoryview is not a live original backing, even though its
    # descriptor was valid when constructed.
    for view in original.buffers:
        view.nbytes
    result = object.__new__(BufferBlock)
    for name in ('layout', 'buffers', 'resident_bytes', '_retained_spans', '_layout_resident_bytes'):
        object.__setattr__(result, name, getattr(original, name))
    object.__setattr__(result, 'owner', owner)
    object.__setattr__(result, '_holding_identity', _next_holding_identity())
    # A new owner does not inherit the old owner's shared-body discount.
    object.__setattr__(result, '_transport_resident_charge', _buffer_block_resident_charge(result))
    return result


def borrow_records(records, *, owner):
    """Rebind each original native block once within this bounded borrow.

    Separate calls never share rebound blocks: every extracted view must keep
    the actual reader's owner alive, including independently borrowed copies
    of the same producer body. The memo lives only during this construction.
    """
    from .dataflow import Record, clone_record, _FrozenRowList
    # The transport already admitted this original block and its row window.
    if (type(records) not in (tuple, list)
            or any(type(record) is not Record for record in records)):
        _fail('borrowed rows require a sequence of original Records')
    blocks, results = {}, []
    def attach(value):
        if type(value) is BufferRowRef:
            block = blocks.get(id(value.block))
            if block is None:
                block = _borrow_buffer_block(value.block, owner)
                blocks[id(value.block)] = block
            # The private block rebind shares this exact frozen layout. Its
            # row coordinates and immutable field map were already admitted;
            # only the actual reader owner changes, with its new charge above.
            result = object.__new__(BufferRowRef)
            object.__setattr__(result, 'block', block)
            object.__setattr__(result, 'row_index', value.row_index)
            object.__setattr__(result, 'field_map', value.field_map)
            return result
        if isinstance(value, Mapping):
            return MappingProxyType({key: attach(child) for key, child in value.items()})
        if type(value) in (tuple, _FrozenRowList):
            items = tuple(attach(child) for child in value)
            return _FrozenRowList(items) if type(value) is _FrozenRowList else items
        from .array_values import numpy_value
        if numpy_value(value) is not None:
            import numpy as np
            import pyarrow as pa
            if type(value) is np.ndarray:
                parent = value
                while getattr(parent, 'base', None) is not None:
                    parent = parent.base
                while type(parent) is memoryview:
                    parent = parent.obj
                raw = pa.py_buffer(parent)
                return np.ndarray(value.shape, dtype=value.dtype,
                    buffer=pa.foreign_buffer(raw.address, raw.size, base=owner),
                    offset=value.__array_interface__['data'][0] - raw.address, strides=value.strides)
        return value
    try:
        for record in records:
            result = clone_record(record, _transport_hold=owner)
            if record.inline is not None:
                # Only the exact already-frozen Record body reaches this shell.
                object.__setattr__(result, 'inline', attach(record.inline))
            results.append(result)
        return tuple(results)
    finally:
        # Recursive closure cells must not defer the borrow owner's exit until
        # an unrelated cyclic-GC pass while the dataflow waits for release.
        attach = None
        blocks.clear()
        results.clear()


def native_row_shape(row, maximum, *, depth=0, count=None, need="all"):
    """Measure validated layout facts without materializing native payload leaves."""
    import sys
    from .record_codec import _typed_shape, _json_shape, _string_size, _decode_value, _mapped_value_size
    from .dataflow import thaw_json
    if type(row) is not BufferRowRef or need not in ('native', 'encoded', 'typed', 'all'):
        _fail('native measurement requires a validated row view and measurement need')
    native = (sys.getsizeof(row) + row.block.resident_bytes + row.block._layout_resident_bytes
              if need in ('native', 'all') else None)
    if need == 'native':
        # A standalone trusted row already passed the complete layout proof.
        # When embedded in a caller's walk, retain that walk's depth/node budget
        # without visiting buffer bytes or computing a tagged representation.
        if depth > 32 or (count is not None and count[0] > 65536):
            _fail('native measurement exceeds structural bounds', budget=True)
        if depth or count is not None:
            count = [0] if count is None else count
            pending = [(index, depth + 1) for _, index in row._fields()]
            while pending:
                if len(pending) + count[0] > 65536:
                    _fail('native measurement exceeds structural bounds', budget=True)
                index, level = pending.pop()
                count[0] += 1
                if count[0] > 65536 or level > 32:
                    _fail('native measurement exceeds structural bounds', budget=True)
                node = row.block.layout['values'][index]
                if node['kind'] == 'mapping':
                    pending.extend((child, level + 1) for _, child in node['fields'])
                elif node['kind'] in ('list', 'tuple'):
                    pending.extend((child, level + 1) for child in node['items'])
        return None, native, None
    temporary = need in ('typed', 'all')
    count = [0] if count is None else count
    def measure(index, level):
        count[0] += 1
        if count[0] > 65536 or level > 32:
            _fail('native measurement exceeds structural bounds', budget=True)
        node = row.block.layout['values'][index]
        kind = node['kind']
        tree = None
        if kind == 'scalar':
            size, _, tree = _typed_shape(_decode_value(thaw_json(node['value'])), maximum,
                depth=level, count=count, need='typed' if temporary else 'encoded')
        elif kind == 'bytes':
            encoded = 4 * ((node['length'] + 2) // 3)
            size = 20 + encoded
            if temporary: tree = 320 + encoded
        elif kind == 'ndarray':
            import numpy as np
            length = math.prod(node['shape']) * np.dtype(node['dtype']).itemsize
            size = _json_shape(dict(t='numpy_array', dtype=node['dtype'], shape=node['shape'], v=''), maximum)[0]
            size += 4 * ((length + 2) // 3)
            if temporary: tree = 256 + size + length
        elif kind == 'mapping':
            size, tree = mapping(node['fields'], level)
        elif kind in ('list', 'tuple'):
            size = 15 + len(kind) + max(0, len(node['items']) - 1)
            if temporary: tree = 320 + 16 * len(node['items'])
            for item in node['items']:
                child_size, child_tree = measure(item, level + 1)
                size += child_size
                if temporary: tree += child_tree
        elif kind == 'arrow_element':
            array = _value(row.block, node['array_index'])
            size = _mapped_value_size(array[node['row_index']], maximum)
            if temporary: tree = 256 + 2 * size
        else:
            _fail('an Arrow array must be addressed through its row element')
        if size > maximum:
            _fail('encoded native row exceeds original byte budget', budget=True)
        return size, tree
    def mapping(fields, level):
        size, tree = 18 + max(0, len(fields) - 1), 320 + 16 * len(fields) if temporary else None
        for key, index in fields:
            child_size, child_tree = measure(index, level + 1)
            size += 3 + _string_size(key) + child_size
            if temporary: tree += 80 + child_tree
            if size > maximum:
                _fail('encoded native row exceeds original byte budget', budget=True)
        return size, tree
    original = dict(row._fields())
    fields = (tuple((name, original[source]) for name, source in row.field_map)
              if row.field_map is not None else row._fields())
    try:
        size, tree = mapping(fields, depth)
        return size, native, tree
    finally:
        measure = mapping = None


class _Unsupported(Exception):
    pass


def describe_buffer_block(records: Sequence, *, bounds):
    """Describe immutable record arrays/bytes, retaining complete parent spans.

    Unsupported business types return None for the original record codec. Bad
    native layouts and exceeded bounds remain errors, never silent fallbacks.
    """
    from .dataflow import Record, BufferRowRef as _Row, _FrozenRowList, thaw_json
    from .dataflow_codec import encode_artifact_reference, encode_record_material_reference
    from .record_codec import _encode_value
    if type(records) not in (tuple, list) or any(type(record) is not Record for record in records):
        _fail('native description requires a bounded sequence of Records')
    values, buffers, spans, rows, owners = [], [], [], [], []
    backing, inherited_backings, inherited_blocks = {}, set(), {}
    node_memos = {}
    def add_buffer(value):
        import pyarrow as pa
        view = value if type(value) is memoryview else memoryview(value)
        if not view.readonly or not view.contiguous:
            raise _Unsupported()
        view = view.cast('B')
        raw = pa.py_buffer(view)
        key = raw.address, raw.size
        if key not in backing:
            backing[key] = len(buffers)
            buffers.append(view)
            spans.append({'length': view.nbytes, 'alignment': 1})
        return backing[key]
    def add(node):
        if len(values) >= 65536:
            _fail('native value count exceeds structural budget', budget=True)
        values.append(node)
        return len(values) - 1
    def copy_node(block, index, memo):
        if index in memo:
            return memo[index]
        node = thaw_json(block.layout['values'][index])
        if node['kind'] == 'mapping':
            node['fields'] = [[key, copy_node(block, at, memo)] for key, at in node['fields']]
        elif node['kind'] in ('tuple', 'list'):
            node['items'] = [copy_node(block, at, memo) for at in node['items']]
        elif node['kind'] in ('bytes', 'ndarray'):
            node['buffer_index'] = add_buffer(block.buffers[node['buffer_index']])
            inherited_backings.add(node['buffer_index'])
        elif node['kind'] == 'arrow_array':
            node['buffer_indices'] = [None if at is None else add_buffer(block.buffers[at]) for at in node['buffer_indices']]
            inherited_backings.update(at for at in node['buffer_indices'] if at is not None)
            node['children'] = [copy_node(block, at, memo) for at in node['children']]
        elif node['kind'] == 'arrow_element':
            node['array_index'] = copy_node(block, node['array_index'], memo)
        memo[index] = add(node)
        return memo[index]
    def describe(value, depth=0):
        if depth > min(32, bounds.max_depth):
            _fail('native description exceeds depth budget', budget=True)
        if type(value) is _Row:
            owners.append(value.block)
            inherited_blocks[id(value.block)] = value.block
            # Immutable nodes belong to the exact original block, not its
            # opaque owner. Rows of one Arrow parent share its array nodes;
            # distinct blocks with the same indices remain independent.
            memo = node_memos.setdefault(id(value.block), {})
            source = dict(value._fields())
            fields = value.field_map if value.field_map is not None else tuple((name, name) for name in source)
            return add({'kind': 'mapping', 'fields': [[name, copy_node(value.block, source[original], memo)]
                                                     for name, original in fields]})
        if isinstance(value, Mapping):
            return add({'kind': 'mapping', 'fields': [[key, describe(item, depth + 1)] for key, item in value.items()]})
        if type(value) in (list, tuple, _FrozenRowList):
            return add({'kind': 'tuple' if type(value) is tuple else 'list',
                        'items': [describe(item, depth + 1) for item in value]})
        if type(value) is bytes:
            return add({'kind': 'bytes', 'buffer_index': add_buffer(value), 'offset': 0, 'length': len(value)})
        from .array_values import numpy_value
        if numpy_value(value) is not None:
            import numpy as np
            import pyarrow as pa
            if type(value) is np.ndarray:
                if value.dtype.kind not in 'biufc' or any(stride < 0 for stride in value.strides):
                    raise _Unsupported()
                parent = value
                while getattr(parent, 'base', None) is not None:
                    parent = parent.base
                while type(parent) is memoryview:
                    parent = parent.obj
                at = add_buffer(parent)
                offset = value.__array_interface__['data'][0] - pa.py_buffer(buffers[at]).address
                return add({'kind': 'ndarray', 'dtype': value.dtype.str, 'shape': list(value.shape),
                    'strides': list(value.strides), 'buffer_index': at, 'offset': offset})
        if type(value) in (set, frozenset):
            raise _Unsupported()
        if type(value) is float and not math.isfinite(value):
            raise _Unsupported()
        node = _encode_value(value)
        if node['t'] in ('set', 'frozenset'):
            raise _Unsupported()
        return add({'kind': 'scalar', 'value': node})
    try:
        for record in records:
            if not isinstance(record.inline, Mapping):
                return None
            at = describe(record.inline)
            partition = record.block_partition
            rows.append({'record_id': record.record_id, 'source_position': thaw_json(record.source_position),
                'sequence': record.sequence, 'encoded_bytes': record.encoded_bytes,
                'schema_ref': encode_artifact_reference(record.schema_ref),
                'block_partition': None if partition is None else dict(vars(partition)),
                'material_refs': [encode_record_material_reference(ref) for ref in record.material_refs], 'value_index': at})
    except _Unsupported:
        return None
    finally:
        copy_node = describe = None
        node_memos.clear()
    if not buffers:
        return None
    from .dataflow import ExternalContent
    schema = (_EXTERNAL_SCHEMA if any(type(ref) is ExternalContent for record in records
                                      for ref in record.material_refs) else _SCHEMA)
    layout = {'schema': schema, 'records': rows, 'values': values, 'buffers': spans}
    validate_buffer_layout(layout, tuple(buffers), bounds=bounds)
    # One reader/transport owner can retain several distinct allocations.
    # Owner identity is therefore not an alias proof. Merge actual complete
    # parents, including omitted columns still held by the original blocks.
    # Opaque extra backing keeps its full charge for each distinct block.
    from itertools import chain
    parents = _merge_buffer_spans(chain(_retained_buffer_spans(
        view for index, view in enumerate(buffers) if index not in inherited_backings),
        *(block._retained_spans for block in inherited_blocks.values())))
    resident = sum(stop - start for start, stop in parents)
    resident += sum(block.resident_bytes - sum(stop - start for start, stop in block._retained_spans)
                    for block in inherited_blocks.values())
    return BufferBlock(layout, tuple(buffers), (tuple(records), tuple(owners)), resident)


class _SnapshotPin:
    # Python 3.10 compatible weak-reference slot. Owners account for query
    # shells until their last real pin exits, using weakref.finalize.
    __slots__ = ('__weakref__',)


@dataclass(frozen=True, slots=True)
class NativeHoldingSnapshot(_SnapshotPin):
    """One owner's complete monotonic local resident projection.

    holdings pins original bodies; non_native_retained_bytes is the required
    same-instant ordinary body/index/holder/pin cost not represented by those
    facts. Either component changing requires a new revision. This immutable
    process-local snapshot creates neither persistent state nor a resource grant.
    """
    revision: int
    holdings: tuple[tuple[str, BufferHoldingFacts], ...]
    non_native_retained_bytes: int

    def __post_init__(self):
        from .dataflow import _ident
        _int(self.revision, 'native holdings revision')
        _int(self.non_native_retained_bytes, 'non-native retained bytes')
        if type(self.holdings) not in (tuple,list) or len(self.holdings)>65536:
            _fail('Native holdings must be a bounded snapshot')
        seen=set()
        for pair in self.holdings:
            if type(pair) not in (tuple,list) or len(pair)!=2 or type(pair[1]) is not BufferHoldingFacts:
                _fail('Native holdings require original hold_id and pinned facts')
            key,facts=pair;_ident(key,'native hold_id')
            if key in seen: _fail('Native snapshot repeats a hold_id')
            seen.add(key)
            # Only producers of actual native/transport facts establish zero charge.
            actual=(buffer_block_holding_facts(facts.block) if type(facts.block) is BufferBlock
                    else native_buffer_holding_facts(facts.block, bounds=_native_default_bounds(facts)))
            if facts != actual: _fail('Native snapshot changed original backing facts')
        object.__setattr__(self,'holdings',tuple(tuple(p) for p in self.holdings))


def _native_default_bounds(facts=None):
    from dataclasses import replace
    from .bounded_values import limits
    b=limits()
    if facts is None:return b
    for key in ('backing_bytes','layout_bytes','body_charge'):_int(getattr(facts,key),key)
    # Constructor verifies an already admitted local fact, not a new quota.
    # The actual owner/frame continues to use its explicit original Bounds.
    return replace(b,max_nodes=65536,max_control_bytes=max(b.max_control_bytes,facts.layout_bytes),
        max_resident_bytes=max(b.max_resident_bytes,min(2**63-1,4*(facts.backing_bytes+facts.layout_bytes))))


def _native_arrays(value, *, bounds):
    """Walk Arrow structure only, retaining field paths including dictionary IDs."""
    import pyarrow as pa
    if type(value) is pa.RecordBatch:
        if value.num_columns>bounds.max_nodes: _fail('Too many native columns',budget=True)
        pending=[(value.column(i),0) for i in reversed(range(value.num_columns))]
    elif isinstance(value,pa.Array):
        pending=[(value,0)]
    else:
        _fail('Native facts require an original Arrow RecordBatch or Array')
    count=0
    while pending:
        array,depth=pending.pop();count+=1
        if depth>bounds.max_depth or count>bounds.max_nodes:
            _fail('Native layout exceeds original structural limits',budget=True)
        yield array
        kind=array.type
        if pa.types.is_dictionary(kind): children=(array.indices,array.dictionary)
        elif pa.types.is_struct(kind) or pa.types.is_union(kind):
            children=tuple(array.field(i) for i in range(kind.num_fields))
        elif pa.types.is_map(kind): children=(array.keys,array.items)
        elif (pa.types.is_list(kind) or pa.types.is_large_list(kind) or pa.types.is_fixed_size_list(kind)
              or pa.types.is_list_view(kind) or pa.types.is_large_list_view(kind)): children=(array.values,)
        elif pa.types.is_run_end_encoded(kind): children=(array.run_ends,array.values)
        elif isinstance(kind,pa.BaseExtensionType): children=(array.storage,)
        else: children=()
        if len(pending)+len(children)>bounds.max_nodes: _fail('Native layout frontier exceeds bounds',budget=True)
        pending.extend((child,depth+1) for child in reversed(children))


def native_buffer_holding_facts(value, *, bounds):
    """Pure parent/layout query with a pin; unknown owners always pay the full body.

    No row hydration, native copy, IPC encoding, consumer quota or ACK occurs.
    The full parent ranges, including dictionaries and slice parents, are used.
    """
    import pyarrow as pa
    arrays=list(_native_arrays(value,bounds=bounds))
    # The structure frontier is bounded before Arrow creates flattened descriptors.
    buffers=[]
    for array in arrays:
        for buf in array.buffers():
            if buf is not None: buffers.append(buf)
            if len(buffers)>bounds.max_nodes*8: _fail('Native buffers exceed structural bounds',budget=True)
    spans=_retained_buffer_spans(buffers)
    backing=sum(stop-start for start,stop in spans)
    # An Arrow object cannot carry a private field. Its weak token entry
    # (reference/callback/key/token/table slot) is ordinary metadata too.
    metadata=2048+2048*len(arrays)+256*len(buffers)+128*len(spans)
    if type(value) is pa.RecordBatch:
        # Schema metadata stays pinned by the batch, even with an empty body.
        metadata+=_native_schema_size_bound(value.schema,bounds=bounds)
    peak=backing+2*metadata
    if peak>=2**63 or peak>bounds.max_resident_bytes:
        _fail('Native holding/query exceeds original resident window',budget=True)
    return BufferHoldingFacts(value,_holding_identity(value),spans,backing,metadata,backing)


def _native_schema_size_bound(schema, *, bounds):
    """Conservative metadata allocation bound before schema.serialize."""
    import pyarrow as pa
    pending=[(f,0) for f in schema];nodes=0;size=1024
    def meta(values):
        if values is None:return 0
        if len(values)>bounds.max_nodes:_fail('Too many Arrow metadata keys',budget=True)
        return sum(64+4*(len(k)+len(v)) for k,v in values.items())
    size+=meta(schema.metadata)
    while pending:
        field,depth=pending.pop();nodes+=1
        if nodes>bounds.max_nodes or depth>bounds.max_depth:_fail('Arrow schema exceeds structural bounds',budget=True)
        size+=1024+4*len(field.name)+meta(field.metadata)
        kind=field.type
        if pa.types.is_timestamp(kind) and kind.tz is not None:size+=4*len(kind.tz)
        # Dictionary value types are part of the serialized schema as well.
        if pa.types.is_dictionary(kind):
            pending.extend(((pa.field('dictionary',kind.value_type),depth+1),(pa.field('index',kind.index_type),depth+1)))
        elif isinstance(kind,pa.BaseExtensionType):
            _fail('Extension schema has no closed native serialization proof')
        else:
            pending.extend((kind.field(i),depth+1) for i in range(kind.num_fields))
        if size>bounds.max_control_bytes or 4*size>bounds.max_resident_bytes:
            _fail('Arrow schema serialization exceeds original metadata workspace',budget=True)
    if size>bounds.max_control_bytes or 4*size>bounds.max_resident_bytes:
        _fail('Arrow schema serialization exceeds original metadata workspace',budget=True)
    return size


def native_ipc_storage_bound(batch, *, bounds, resident_bytes=None, retained=0):
    """Return the original fixed-writer proof; see native_ipc for its options."""
    from .native_ipc import native_ipc_storage_bound as query
    return query(batch, bounds=bounds, resident_bytes=resident_bytes, retained=retained)


def freeze_forest_metadata_facts(value, *, bounds):
    """Pure original forest counters; no root copy or mutation capability."""
    from .bounded_values import copied
    from .local_boundary import _fields,_uint,_freeze
    value=copied(value,bounds=bounds)
    _fields(value,{'revision','root_count','metadata_bytes'})
    for item in value.values():_uint(item)
    if value['root_count']>bounds.max_pending_events or value['metadata_bytes']>bounds.max_resident_bytes:
        _fail('Forest metadata exceeds the original bounded owner',budget=True)
    return _freeze(value)
