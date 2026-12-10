"""Data-only snapshots for kernel buffers (no pickle of mappingproxy/actors)."""

import hashlib
import json
from dataclasses import asdict
from collections.abc import Mapping

from demiflow.execution.contracts.record_codec import raw_workspace
from demiflow.execution.contracts.dataflow import Record, ArtifactRef, AggregateState
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import _encode_value, _decode_value, _encode_record_document, _decode_record_document

RECORD_LIST_PREFIX = b'["demiflow.kernel-state.v3",["list",['
RECORD_LIST_SUFFIX = b']]]'

# The measured encoder owns its original tree plus this complete text/wire
# peak. The same constants bound immutable bytes retained after encoding.
_MEASURED_WIRE_COPIES = 10
_MEASURED_FIXED_BYTES = 1024


def measured_image_byte_bound(workspace_bytes):
    """Largest image the original complete measured workspace can admit."""
    if type(workspace_bytes) is not int or workspace_bytes <= _MEASURED_FIXED_BYTES:
        raise DataflowError('INVALID_CONTRACT', 'Measured image needs its original encoding workspace')
    return (workspace_bytes - _MEASURED_FIXED_BYTES) // _MEASURED_WIRE_COPIES


def size_error(message, limit, *, actual=None, occurrence=None):
    context = {'limit_bytes': limit}
    if actual is not None:
        context['actual_bytes'] = actual
    if occurrence is not None:
        context['occurrence_id'] = occurrence
    detail = ', '.join(f'{name}={value}' for name, value in context.items())
    return DataflowError('BUDGET_EXCEEDED', f'{message} ({detail})', context=context)


def record_fragment(record, *, max_bytes, bounds=None, resident_bytes=None, retained=0):
    """One original list element, reusable for byte admission and publication."""
    if bounds is None:
        raw = json.dumps(['record', record.record_id, record.sequence,
            _encode_record_document(record, max_bytes=max_bytes).decode()],
            separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode()
    else:
        from demiflow.execution.contracts.record_codec import admit_workspace, encode_document, retained_record_bytes
        document = encode_document(record, bounds, resident_bytes=resident_bytes, retained=retained)
        # The document is already valid compact JSON, so embedding its UTF-8
        # in a JSON string escapes only quotes and backslashes. Check the
        # complete encoded fragment and its copy peak before building either.
        prefix = json.dumps(['record', record.record_id, record.sequence],
                            separators=(',', ':'), ensure_ascii=False).encode()[:-1] + b',"'
        escaped = len(document) + document.count(b'\\') + document.count(b'"')
        size = len(prefix) + escaped + 2
        total = size + len(RECORD_LIST_PREFIX) + len(RECORD_LIST_SUFFIX)
        if total > max_bytes:
            raise size_error('kernel image exceeds state byte budget', max_bytes, actual=total)
        live = retained + retained_record_bytes(record, bounds) + len(prefix) + len(document)
        admit_workspace(live + 2 * size, bounds, resident_bytes=resident_bytes)
        raw = b''.join((prefix, document.replace(b'\\', b'\\\\').replace(b'"', b'\\"'), b'"]'))
    size = len(raw) + len(RECORD_LIST_PREFIX) + len(RECORD_LIST_SUFFIX)
    if size > max_bytes:
        raise size_error('kernel image exceeds state byte budget', max_bytes, actual=size)
    return raw


def spool_fragment_workspace(raw, maximum):
    """Decode projection for one unchanged state-codec record fragment."""
    item, parse_peak, retained = _spool_outer(raw, maximum)
    size = max(parse_peak, _spool_record_workspace(item, retained, maximum)) + 256
    if size + 4096 > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'decoded ordering input record exceeds its reader subwindow')
    return size


def admit_spool_image(raw, maximum):
    """Pre-admit an existing bounded segment before decoding its record list."""
    envelope, _, held = _spool_outer(raw, maximum)
    for item in envelope[1][1]:
        # Keep previous decoded records charged while the next one is rebuilt.
        # Their complete decode windows are conservative retained upper bounds.
        held = _spool_record_workspace(item, held, maximum)


def _spool_outer(raw, maximum):
    from demiflow.execution.contracts.record_codec import _json_shape

    parse_peak = raw_workspace(raw, typed=False)
    if parse_peak > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'ordering input segment exceeds its reader subwindow')
    value = json.loads(raw)
    # json.loads has finished: its temporary Unicode input is gone. Only the
    # original bytes and the parsed envelope coexist with inner record decode.
    # Do not add two complete outer parse peaks to that later phase.
    retained = len(raw) + 64 + _json_shape(value, maximum)[1]
    if retained > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'ordering input envelope exceeds its reader subwindow')
    return value, parse_peak, retained


def _spool_record_workspace(item, retained, maximum):
    from demiflow.execution.contracts.record_codec import _string_size

    if type(item) is not list or len(item) != 4 or item[0] != 'record' or type(item[3]) is not str:
        raise DataflowError('CORRUPT_ARTIFACT', 'ordering input fragment is not a record')
    # JSON string width bounds UTF-8 bytes without constructing them. Admit the
    # actual temporary encoding before asking the typed scanner for its peak.
    if retained + _string_size(item[3]) + 512 > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'ordering input encoding exceeds its reader subwindow')
    document = item[3].encode('utf-8')
    size = retained + raw_workspace(document)
    if size > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'decoded ordering input record exceeds its reader subwindow')
    return size


def record_list_chunks(fragments):
    yield RECORD_LIST_PREFIX
    for index, raw in enumerate(fragments):
        if index:
            yield b','
        yield raw
    yield RECORD_LIST_SUFFIX


def measure(value, *, max_bytes, workspace_bytes, _record_documents=None):
    """Preflight the existing kernel encoding before constructing a packed tree.

    Count occurrences, including aliased children which JSON will expand again.
    Return retained bytes and the peak workspace charged to this encoding.
    """
    import sys
    from demiflow.execution.contracts.record_codec import _admit, _json_shape, _typed_shape, _record_metadata, _native_basis
    wire = len(b'["demiflow.kernel-state.v3",]')
    native = 0
    tree = 0
    basis = {}

    def peak():
        # JSON may hold encoder chunks plus a four-byte Unicode result.
        # The UTF-8 encoding and later base64 scalar fit this same window.
        return native + tree + _MEASURED_WIRE_COPIES * wire + _MEASURED_FIXED_BYTES

    def add(size, held, temporary):
        nonlocal wire, native, tree
        wire += size
        native += held
        tree += temporary
        if wire > max_bytes:
            raise size_error('kernel image exceeds state byte budget', max_bytes, actual=wire,
                occurrence=value.get('occurrence_id') if isinstance(value, Mapping) else None)
        _admit(peak(), workspace_bytes, native_basis=tuple(basis.values()))

    def visit(item, depth):
        if depth > 64:
            raise DataflowError('BUDGET_EXCEEDED', 'kernel state exceeds bounded nesting depth')
        if isinstance(item, Mapping):
            count = len(item)
            add(len(b'["dict",[]]') + max(0, count - 1) + 3 * count,
                sys.getsizeof(item), 256 + 112 * count)
            for key, child in item.items():
                visit(key, depth + 1)
                visit(child, depth + 1)
        elif isinstance(item, (list, tuple)):
            count = len(item)
            tag = b'["tuple",[]]' if isinstance(item, tuple) else b'["list",[]]'
            add(len(tag) + max(0, count - 1), sys.getsizeof(item), 256 + 16 * count)
            for child in item:
                visit(child, depth + 1)
        elif isinstance(item, Record):
            # An embedded Record carries an escaped document. Admit the old
            # document encoder before computing its exact JSON string length.
            from demiflow.execution.contracts.record_codec import _string_size
            n, held, temporary = _typed_shape(item.inline, max_bytes)
            metadata, meta_held = _json_shape(_record_metadata(item), max_bytes)
            for part in _native_basis(item.inline, None, maximum=workspace_bytes):
                basis.setdefault(part['facts'].identity, part)
            _admit(native + tree + 10 * wire + held + temporary
                                  + meta_held + 10 * (metadata + n) + 2048, workspace_bytes,
                   native_basis=tuple(basis.values()))
            raw = _encode_record_document(item, max_bytes=max_bytes).decode()
            add(len(b'["record",,,]') + _string_size(item.record_id)
                + len(str(item.sequence)) + _string_size(raw), held + meta_held,
                len(raw) * 4 + 256)
            if _record_documents is not None:
                # Keep the already admitted document for this occurrence.
                # The existing 256-byte Record descriptor allowance covers
                # its packed list, string header and collection pointers;
                # the shared list/iterator fit the fixed 1024-byte allowance.
                # Aliases still have one entry and one charge per occurrence.
                _record_documents.append(raw)
        elif isinstance(item, ArtifactRef):
            n, held = _json_shape(asdict(item), max_bytes)
            add(len(b'["ref",]') + n, held, held + 256)
        elif isinstance(item, AggregateState):
            add(len(b'["aggregate",]'), 64, 128)
            visit(asdict(item), depth + 1)
        else:
            # These are the original encode_value leaves (including arrays,
            # typed sets, binary and temporal scalars).
            n, held, temporary = _typed_shape(item, min(max_bytes, workspace_bytes))
            from .array_values import numpy_value
            if numpy_value(item) is not None:
                from .buffer_layout import retained_buffer_bytes
                # A hook may return a tiny view into its large live state.
                # Encoding copies only the view, but the original parent
                # remains alive beside that copy until capture completes.
                held += max(0, retained_buffer_bytes((item,)) - int(item.nbytes))
            add(len(b'["value",]') + n, held, temporary + 96)

    visit(value, 0)
    return native, _admit(peak(), workspace_bytes, native_basis=tuple(basis.values()))


def embedded_records_workspace_bound(template, *, max_bytes, record_count,
                                     record_bytes, record_memory_bytes):
    """Passive peak for an empty original list plus bounded Record fragments.

    The caller proves each complete escaped fragment and its native/codec
    memory. The encoding is unchanged: measure counts the original native
    list slot (8), packed list slot (16), escaped document (4*fragment+256),
    and JSON chunks/text/UTF-8 (10*wire). Its Record preflight can additionally
    hold 1024 bytes beyond the final peak. No sampled payload is inspected.
    """
    if (type(record_count) is not int or record_count < 0
            or type(record_bytes) is not int or record_bytes <= 0
            or type(record_memory_bytes) is not int or record_memory_bytes <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Embedded records need complete positive format bounds')
    _, fixed = measure(template, max_bytes=max_bytes, workspace_bytes=2**63 - 1)
    return fixed + record_count * (record_memory_bytes + 14 * record_bytes + 8 + 16 + 256 + 10 + 1024)


def plain_image_workspace_bound(max_bytes):
    """Peak for a drained v3 image containing only bounded plain-JSON state.

    The original auto-state adapter checks visited Python bytes before its
    detached copy (including repeated aliases). Each visited value costs at
    least 16 bytes and the adapter permits at most 100000 visits. Reserve 512
    bytes per visit for native/copy descriptors, packed tags and JSON parsing;
    16 encoded-byte copies cover strings, encoder buffers and raw restore.
    Fixed kernel identity/counter wrappers receive another 256 value slots.
    Records, native arrays and arbitrary hooks are outside this proof.
    """
    if type(max_bytes) is not int or not 0 < max_bytes <= 2**63 - 1:
        raise DataflowError('INVALID_CONTRACT', 'Plain image needs its original positive state limit')
    return 65536 + 16 * max_bytes + 512 * (min(100000, max_bytes // 16) + 256)


def image_decode_workspace(raw, *, unpack=True):
    """Preflight the existing typed kernel image before allocating JSON trees.

    Its tags can exceed the Record codec's token count for a valid bounded
    semantic state. The original image byte limit, enforced by its reader,
    bounds these tokens instead: every token consumes at least one raw byte.
    Parsing and optional unpacking use the same original JSON memory scanner.
    """
    from .record_codec import _raw_workspace
    return _raw_workspace(raw, typed=unpack, max_depth=128, max_structure=len(raw))


def dumps(value, *, max_bytes, occurrence=None, admit=None, workspace_bytes=None):
    """Encode once after admitting either the exact packed tree or full image.

    A measured caller supplies its original workspace, so ``measure`` proves
    native parents, packed descriptors and encoded bytes together. It replaces
    the second shape traversal; it never bypasses pre-allocation admission.
    """
    from .record_codec import _typed_shape, json_encoding_shape
    record_documents = None
    def document(array, literal):
        def pair(tag, item):
            return array(2, (literal(tag), item))

        def pack(v, depth=0):
            if depth > 64:
                raise DataflowError('BUDGET_EXCEEDED', 'kernel state exceeds bounded nesting depth')
            if isinstance(v, Record):
                return array(4, (literal('record'), literal(v.record_id), literal(v.sequence),
                    literal(next(record_documents) if record_documents is not None else
                        _encode_record_document(v, max_bytes=max_bytes).decode())))
            if isinstance(v, ArtifactRef):
                return pair('ref', literal(asdict(v)))
            if isinstance(v, AggregateState):
                return pair('aggregate', pack(asdict(v), depth + 1))
            if isinstance(v, Mapping):
                entries = (array(2, (pack(k, depth + 1), pack(x, depth + 1))) for k, x in v.items())
                return pair('dict', array(len(v), entries))
            if isinstance(v, (tuple, list)):
                return pair('tuple' if isinstance(v, tuple) else 'list',
                            array(len(v), (pack(x, depth + 1) for x in v)))
            if workspace_bytes is None:
                try:
                    _typed_shape(v, max_bytes, need='encoded')
                except DataflowError as exc:
                    if exc.code != 'BUDGET_EXCEEDED':
                        raise
                    raise size_error('kernel value exceeds state byte budget or structural limit',
                                     max_bytes, occurrence=occurrence) from exc
            return pair('value', literal(_encode_value(v)))

        return pair('demiflow.kernel-state.v3', pack(value))

    import sys
    header = sys.getsizeof([])
    pointer = sys.getsizeof([None]) - header
    def array_shape(count, parts):
        resident = header + pointer * count
        encoded, width = 2 + max(0, count - 1), 1
        for child_bytes, child_encoded, child_width in parts:
            resident += child_bytes
            encoded += child_encoded
            width = max(width, child_width)
            if encoded > max_bytes:
                raise size_error('kernel image exceeds state byte budget', max_bytes,
                                 actual=encoded, occurrence=occurrence)
        return resident, encoded, width

    # Byte admission is mandatory even when the caller has no resident hook.
    # Fold the SAME format one child at a time before allocating its packed tree.
    if workspace_bytes is None:
        resident, encoded, width = document(array_shape, json_encoding_shape)
        if encoded > max_bytes:
            raise size_error('kernel image exceeds state byte budget', max_bytes, actual=encoded,
                             occurrence=occurrence)
        if admit is not None:
            # C JSON encoding builds text chunks, then their joined string,
            # then UTF-8 bytes. Encoded length bounds the character count.
            admit(resident + max(2 * width, width + 1) * encoded)
    else:
        if type(workspace_bytes) is not int or workspace_bytes <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Kernel encoding requires a positive workspace')
        documents = []
        _, peak = measure(value, max_bytes=max_bytes, workspace_bytes=workspace_bytes,
            _record_documents=documents)
        if admit is not None:
            admit(peak)
        record_documents = iter(documents)

    def array(count, parts):
        result = [None] * count
        for index, item in enumerate(parts):
            result[index] = item
        return result

    envelope = document(array, lambda item: item)
    if record_documents is not None:
        # The packed tree now owns the same strings; discard only pointers.
        documents.clear()
        record_documents = None
    raw = json.dumps(envelope, separators=(',', ':'),
                     ensure_ascii=False, allow_nan=False).encode()
    if len(raw) > max_bytes:
        raise size_error('kernel image exceeds state byte budget', max_bytes, actual=len(raw), occurrence=occurrence)
    return raw


def loads(raw, *, max_bytes, occurrence=None):
    if len(raw) > max_bytes:
        raise size_error('kernel image exceeds state byte budget', max_bytes, actual=len(raw), occurrence=occurrence)
    def corrupt():
        return DataflowError('CORRUPT_ARTIFACT', 'Malformed original kernel state carrier')
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise corrupt()
            result[key] = value
        return result
    def unpack(v, depth=0):
        if depth > 64:
            raise DataflowError('BUDGET_EXCEEDED', 'kernel state exceeds bounded nesting depth')
        if type(v) is not list or not v or type(v[0]) is not str:
            raise corrupt()
        kind = v[0]
        if len(v) != (4 if kind == 'record' else 2):
            raise corrupt()
        if kind == 'record':
            if type(v[3]) is not str:
                raise corrupt()
            return _decode_record_document(v[3].encode(), record_id=v[1], sequence=v[2], max_bytes=max_bytes)
        if kind == 'ref':
            return ArtifactRef(**v[1])
        if kind == 'aggregate':
            fields = unpack(v[1], depth + 1)
            if (type(fields) is not dict or set(fields) != {'kind', 'schema_version', 'state_ref', 'count'}
                    or type(fields['state_ref']) is not dict):
                raise corrupt()
            # Original dumps uses asdict(), including the nested ArtifactRef.
            # Recover its pure value without granting an old aggregate execution.
            fields['state_ref'] = ArtifactRef(**fields['state_ref'])
            return AggregateState(**fields)
        if kind == 'dict':
            if type(v[1]) is not list:
                raise corrupt()
            result = {}
            for item in v[1]:
                if type(item) is not list or len(item) != 2:
                    raise corrupt()
                key = unpack(item[0], depth + 1)
                if key in result:
                    raise corrupt()
                result[key] = unpack(item[1], depth + 1)
            return result
        if kind in ('tuple', 'list'):
            if type(v[1]) is not list:
                raise corrupt()
            result = [unpack(x, depth + 1) for x in v[1]]
            return tuple(result) if kind == 'tuple' else result
        if kind == 'value':
            return _decode_value(v[1])
        raise DataflowError('CORRUPT_ARTIFACT', 'unknown kernel state value')
    try:
        from .dataflow_codec import _scan_depth
        # A state mapping level contributes three JSON containers. This also
        # bounds parsing before the logical state/record decoders run.
        _scan_depth(raw, 3 * 64 + 4)
        envelope = json.loads(raw, object_pairs_hook=pairs)
        if (type(envelope) is not list or len(envelope) != 2
                or envelope[0] != 'demiflow.kernel-state.v3'):
            raise corrupt()
        return unpack(envelope[1])
    except DataflowError as exc:
        if exc.code in {'BUDGET_EXCEEDED', 'CORRUPT_ARTIFACT'}:
            raise
        raise corrupt() from exc
    except (ValueError, TypeError, KeyError, IndexError, OverflowError, RecursionError) as exc:
        raise corrupt() from exc


PACK_MEDIA = 'application/x-demiflow-kernel-pack-v1'

_MAGIC = b'demiflow.kernel-pack.v1\n'

_MAX_MEMBERS = 8

_HEADER_BYTES = 512

def pack_limit(bounds):
    return min(bounds.max_state_bytes // 4, bounds.max_control_bytes // 4,
               bounds.max_resident_bytes // 64, bounds.max_batch_bytes // 4, 65536)

def packed_member_storage_bound(payload_bytes):
    """Bound one original packed member or its individual-image fallback."""
    if type(payload_bytes) is not int or not 0 <= payload_bytes <= 2**63 - 1:
        raise DataflowError('INVALID_CONTRACT', 'Kernel payload bytes must be a nonnegative int63')
    return payload_bytes + len(_MAGIC) + 2 + _HEADER_BYTES + 1

def iter_kernel_pack_members(chunks, *, bounds, max_bytes, resident_bytes=None,
                             retained=0, frame_call=None):
    """Parse the original pack incrementally; only exhaustion proves the pack.

    Returned bytes own their storage. The caller charges retained members on
    later advances. Every pull reserves a possibly body-sized source chunk;
    early close closes that same iterator and grants no complete-pack proof.
    """
    from .record_codec import admit_workspace
    if (type(max_bytes) is not int or not 0 <= max_bytes <= pack_limit(bounds)
            or type(retained) is not int or retained < 0):
        raise DataflowError('BUDGET_EXCEEDED', 'Kernel pack exceeds its original bounded workspace')
    iterator = iter(chunks)
    chunk = b''
    offset = total = 0
    seen = set()

    def admit(size):
        admit_workspace(size, bounds, resident_bytes=resident_bytes, retained=retained)

    def pull():
        nonlocal chunk, offset, total
        # Charge a full incoming chunk together with the previous chunk and
        # the currently assembled member; the stream promises no chunk size.
        admit(retained + 4 * max_bytes + 8192)
        try:
            chunk = next(iterator)
        except StopIteration:
            chunk, offset = b'', 0
            return False
        if type(chunk) is not bytes or total + len(chunk) > max_bytes:
            raise DataflowError('CORRUPT_ARTIFACT', 'Kernel pack stream exceeds its declared byte bound')
        offset = 0
        total += len(chunk)
        return True

    def read(size, *, line=False):
        nonlocal offset
        admit(retained + 4 * max_bytes + 8192)
        value = bytearray()
        while len(value) < size:
            if offset == len(chunk):
                if not pull():
                    break
                if not chunk:
                    # Storage iterators may yield empty pieces. Authentication
                    # still requires reaching the original iterator's EOF.
                    continue
            end = min(len(chunk), offset + size - len(value))
            if line:
                newline = chunk.find(b'\n', offset, end)
                if newline >= 0:
                    end = newline + 1
            value.extend(memoryview(chunk)[offset:end])
            offset = end
            if line and value[-1:] == b'\n':
                break
        return bytes(value)

    def member():
        value = json.loads(read(_HEADER_BYTES, line=True))
        if (type(value) is not list or len(value) != 4
                or type(value[0]) is not str or not 1 <= len(value[0]) <= 64
                or type(value[1]) is not str or not 1 <= len(value[1]) <= 128
                or type(value[2]) is not int or not 1 <= value[2] <= max_bytes
                or type(value[3]) is not str or len(value[3]) != 64
                or any(c not in '0123456789abcdef' for c in value[3])):
            raise ValueError('kernel pack member header')
        key = (value[0], value[1])
        if key in seen:
            raise ValueError('duplicate kernel pack member')
        seen.add(key)
        raw = read(value[2])
        if (len(raw) != value[2] or hashlib.sha256(raw).hexdigest() != value[3]
                or read(1) != b'\n'):
            raise ValueError('kernel pack member digest/length')
        return key, raw

    try:
        if read(len(_MAGIC), line=True) != _MAGIC:
            raise ValueError('kernel pack version')
        count = read(2, line=True)
        if count not in tuple(str(n).encode() + b'\n' for n in range(2, _MAX_MEMBERS + 1)):
            raise ValueError('kernel pack member count')
        for _ in range(int(count)):
            if frame_call is None:
                yield member()
            else:
                yield frame_call(member, retained=retained)
        if read(1):
            raise ValueError('kernel pack trailing bytes')
    except (ValueError, TypeError, UnicodeError, RecursionError) as error:
        raise DataflowError('CORRUPT_ARTIFACT', str(error)) from error
    finally:
        chunk = b''
        close = getattr(iterator, 'close', None)
        if close is not None:
            close()

def _header(occurrence, partition, raw):
    if (type(occurrence) is not str or type(partition) is not str
            or not 1 <= len(occurrence) <= 64 or not 1 <= len(partition) <= 128):
        return None
    value = [occurrence, partition, len(raw), hashlib.sha256(raw).hexdigest()]
    encoded = json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode() + b'\n'
    return (value, encoded) if len(encoded) <= _HEADER_BYTES else None
