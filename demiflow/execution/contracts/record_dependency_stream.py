"""Streaming projection of original Record JSON envelopes, not business values.

Only the bounded envelope fields survive. The original record JSON grammar,
including its non-finite business numbers, and string escapes pass validation.
Small contiguous JSON containers can use a pre-admitted native parser; no
business/native value is reconstructed and no payload tree survives the scan.
"""
import codecs
import json
import re

from .dataflow_errors import DataflowError

_SPECIAL = re.compile(rb'["\\\x00-\x1f]')
_STRING_END = re.compile(rb'[^"\\\x00-\x1f]*(?:\\.[^"\\\x00-\x1f]*)*"')
_DIGITS = re.compile(rb'[0-9]+')
_SIMPLE = {34:b'"', 92:b'\\', 47:b'/', 98:b'\b', 102:b'\f', 110:b'\n', 114:b'\r', 116:b'\t'}
_HEX = frozenset(b'0123456789abcdefABCDEF')
_VALUE_TOKEN = re.compile(rb'["{}\[\],:]')
# Values are deliberately opaque. In particular, validating a very wide JSON
# integer must not construct it or apply Python's integer conversion limit.
_OPAQUE_JSON = json.JSONDecoder(parse_int=lambda value: 0, parse_float=lambda value: 0,
                               parse_constant=lambda value: 0)
_DOCUMENT_FIELDS = frozenset(('v', 'sp', 'eb', 'p', 'r', 's', 'bp', 'mr'))
_FRAME_FIELDS = frozenset(('document', 'record_id', 'sequence'))
_TARGET_FRAME_FIELDS = _FRAME_FIELDS | {'target'}
# Only these closed ASCII keys can pass _object. Values retain their original
# raw bytes; neither user keys nor business payloads enter this fixed table.
_FIELD_PREFIXES = {key: b'"' + key.encode('ascii') + b'":'
                   for key in _DOCUMENT_FIELDS | _TARGET_FRAME_FIELDS}


def _bad(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)


def _budget(message):
    raise DataflowError('BUDGET_EXCEEDED', message)


class _Reader:
    def __init__(self, chunks, *, maximum, resident, depth, line=None, reserve=4096):
        self.source = iter(chunks)
        self.maximum, self.resident, self.depth, self.line = maximum, resident, depth, line
        self.reserve = reserve
        self.chunk, self.offset = b'', 0
        self.total = self.position = self.start = self.tokens = 0
        self.capture = None
        self.capture_limit = 0
        self.ended = False

    def peek(self):
        while self.offset == len(self.chunk):
            if self.ended:
                return None
            self.chunk, self.offset = b'', 0
            try:
                chunk = next(self.source)
            except StopIteration:
                self.ended = True
                return None
            if type(chunk) is not bytes or self.total + len(chunk) > self.maximum:
                _budget('record stream exceeds byte ceiling')
            # Source owns its chunk; count that live carrier before any copy.
            if len(chunk)*4 + self.reserve > self.resident:
                _budget('record dependency chunk exceeds workspace')
            self.total += len(chunk)
            self.chunk, self.offset = chunk, 0
        return self.chunk[self.offset]

    def take(self, count=1):
        if self.offset == len(self.chunk) and self.peek() is None:
            _bad('record stream has an incomplete trailing frame')
        count = min(count, len(self.chunk)-self.offset)
        if self.line is not None and self.position + count - self.start > self.line:
            _budget('record stream frame exceeds line bound')
        if self.capture is not None and len(self.capture)+count > self.capture_limit:
            _budget('record dependency metadata exceeds workspace')
        part = self.chunk[self.offset:self.offset+count]
        self.offset += count
        self.position += count
        if self.capture is not None:
            self.capture.extend(part)
        return part

    def require(self, expected):
        # Most punctuation is already inside this admitted chunk. Do not
        # revisit the input iterator for each byte of a compact envelope.
        actual = self.chunk[self.offset] if self.offset < len(self.chunk) else self.peek()
        if actual != expected:
            _bad('invalid record dependency JSON punctuation')
        if expected in (34, 58, 44, 123, 91):
            self.tokens += 1
            if self.tokens > 262144:
                _budget('record frame structure exceeds codec workspace bound')
        # The checked punctuation is already in this admitted chunk. Advance
        # it without allocating a one-byte slice; keep take's exact bounds and
        # failure order, including the original token charge before refusal.
        if self.line is not None and self.position + 1 - self.start > self.line:
            _budget('record stream frame exceeds line bound')
        if self.capture is not None and len(self.capture) + 1 > self.capture_limit:
            _budget('record dependency metadata exceeds workspace')
        self.offset += 1
        self.position += 1
        if self.capture is not None:
            self.capture.append(actual)

    def whitespace(self):
        allowed = b' \t\r' if self.line is not None else b' \t\r\n'
        byte = self.chunk[self.offset] if self.offset < len(self.chunk) else self.peek()
        while byte is not None and byte in allowed:
            self.take()
            byte = self.peek()

    def close(self):
        self.chunk, self.offset = b'', 0
        close = getattr(self.source, 'close', None)
        if close is not None:
            close()


def _small_string(reader):
    """Decode a complete small string in the existing spare workspace.

    Inner JSON still uses the streaming grammar, so this creates no business
    value tree. Wide strings and split strings keep the original streaming
    path. Twelve bytes per input byte cover raw, UTF-32 decoded and re-encoded
    strings; the fixed allowance covers their shells and scan result.
    """
    if reader.peek() is None:
        return None
    room = reader.resident - reader.reserve - 4 * len(reader.chunk) - 1024
    # Match the existing streaming decoder's maximum emitted chunk. A smaller
    # arbitrary cutoff fragments ordinary escaped Record documents into one
    # piece per quote, forcing the nested scanner back to bytewise parsing.
    limit = min(4096, room // 12, len(reader.chunk) - reader.offset)
    if limit <= 0:
        return None
    start = reader.offset
    end = start + limit
    match = _SPECIAL.search(reader.chunk, start, end)
    if match is None:
        return None
    byte = reader.chunk[match.start()]
    if byte not in (34, 92):
        _bad('invalid control character in record JSON string')
    escaped = byte == 92
    if escaped:
        # Locate the bounded closing quote in C. The original JSON string
        # scanner below still validates every escape and Unicode sequence.
        match = _STRING_END.match(reader.chunk, start, end)
        if match is None:
            return None
        stop = match.end()
    else:
        stop = match.start() + 1
    raw = reader.take(stop - start)
    try:
        if not escaped:
            result = raw[:-1]
            if not result.isascii():
                result.decode('utf-8')
            return result
        text = '"' + raw.decode('utf-8')
        value, consumed = json.decoder.scanstring(text, 1, True)
        if consumed != len(text):
            _bad('invalid record JSON string boundary')
        return value.encode('utf-8')
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record JSON string') from exc


def _string(reader):
    """Unescape one JSON string in bounded UTF-8 chunks, including split escapes."""
    reader.require(34)
    small = _small_string(reader)
    if small is not None:
        if small:
            yield small
        return
    decoder = codecs.getincrementaldecoder('utf-8')('strict')
    try:
        while True:
            if reader.peek() is None:
                _bad('record stream has an incomplete trailing frame')
            match = _SPECIAL.search(reader.chunk, reader.offset)
            end = match.start() if match else len(reader.chunk)
            if end > reader.offset:
                part = reader.take(min(4096, end-reader.offset))
                text = decoder.decode(part, final=False)
                if text:
                    yield text.encode('utf-8')
                continue
            byte = reader.take()[0]
            tail = decoder.decode(b'', final=True)
            if tail:
                yield tail.encode('utf-8')
            decoder.reset()
            if byte == 34:
                return
            if byte != 92:
                _bad('invalid control character in record JSON string')
            escape = reader.take()[0]
            if escape in _SIMPLE:
                yield _SIMPLE[escape]
                continue
            if escape != 117:
                _bad('invalid record JSON escape')
            digits = b''.join(reader.take() for _ in range(4))
            if any(n not in _HEX for n in digits):
                _bad('invalid record JSON unicode escape')
            point = int(digits, 16)
            if 0xD800 <= point <= 0xDBFF:
                reader.require(92)
                reader.require(117)
                low = b''.join(reader.take() for _ in range(4))
                if any(n not in _HEX for n in low):
                    _bad('invalid record JSON surrogate pair')
                second = int(low, 16)
                if not 0xDC00 <= second <= 0xDFFF:
                    _bad('invalid record JSON surrogate pair')
                point = 0x10000 + ((point-0xD800)<<10) + second-0xDC00
            if 0xDC00 <= point <= 0xDFFF:
                _bad('invalid record JSON surrogate pair')
            yield chr(point).encode('utf-8')
    except UnicodeError as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'invalid record JSON UTF-8') from exc


def _key(reader, maximum):
    # Closed envelope keys are usually short, contiguous ASCII. Their bytes
    # need no unescape generator or intermediate bytearray.
    # Keep the same spare-workspace proof as _small_string; escaped, split,
    # wide and non-ASCII keys still use the complete streaming decoder below.
    if reader.peek() == 34:
        start = reader.offset + 1
        room = reader.resident - reader.reserve - 4 * len(reader.chunk) - 1024
        limit = min(128, maximum + 1, room // 12)
        if limit > 0:
            match = _SPECIAL.search(reader.chunk, start, min(len(reader.chunk), start + limit))
            if match is not None and reader.chunk[match.start()] == 34:
                raw = reader.chunk[start:match.start()]
                if raw.isascii():
                    reader.require(34)
                    reader.take(len(raw) + 1)
                    return raw.decode('ascii')
    value = bytearray()
    for part in _string(reader):
        if len(value)+len(part) > maximum:
            _budget('record dependency field exceeds workspace')
        value.extend(part)
    return value.decode('utf-8')


def _literal(reader, literal):
    # Contiguous tokens use one bounded read; split tokens retain the same
    # incremental grammar and EOF checks without joining source chunks.
    if len(reader.chunk) - reader.offset >= len(literal):
        if not reader.chunk.startswith(literal, reader.offset):
            _bad('invalid record dependency JSON punctuation')
        reader.take(len(literal))
    else:
        for expected in literal:
            reader.require(expected)


def _digits(reader):
    while reader.peek() is not None:
        match = _DIGITS.match(reader.chunk, reader.offset)
        if match is None:
            return
        reader.take(match.end() - reader.offset)
        if reader.offset < len(reader.chunk):
            return


def _skip_contiguous_container(reader, depth):
    """Consume one fully buffered container only when its parse fits here.

    The lexical pass bounds depth/tokens and finds its exact extent without a
    copy. Its byte/token counts admit the complete temporary tree before the
    native parser allocates it. All split/large/escaped-Unicode
    containers retain the streaming path and its exact surrogate validation.
    """
    raw, start = reader.chunk, reader.offset
    held = reader.reserve + 4 * len(raw)
    room = reader.resident - held - 4096
    if room <= 0:
        return False
    stop = min(len(raw), start + room // 16)
    cursor, level, tokens = start, 0, 0
    while True:
        match = _VALUE_TOKEN.search(raw, cursor, stop)
        if match is None:
            return False
        byte, cursor = raw[match.start()], match.end()
        if byte == 34:
            end = _STRING_END.match(raw, cursor, stop)
            if end is None:
                return False
            cursor = end.end()
            tokens += 1
        elif byte in (123, 91):
            if depth + level >= reader.depth:
                return False
            level += 1
            tokens += 1
        elif byte in (125, 93):
            level -= 1
            if level == 0:
                break
        else:
            tokens += 1
    length = cursor - start
    # One token covers a dict/list header, key/string shell and table/memo
    # slot, or one scalar slot. 256 exceeds their combined per-token charge;
    # numbers use the constant parser above. Sixteen bytes per input byte
    # cover the slice, UTF-32 input/leaf strings and parser conversion copies.
    # This deliberately exceeds the ordinary raw JSON proof, without another
    # traversal of the same value merely to tighten a tiny transient window.
    required = 4096 + 256 * tokens + 16 * length
    if (reader.line is not None and reader.position + length - reader.start > reader.line
            or reader.tokens + tokens > 262144
            or held + required > reader.resident
            or reader.capture is not None and len(reader.capture) + length > reader.capture_limit
            or reader.line is not None and raw.find(b'\n', start, cursor) >= 0
            or raw.find(b'\\u', start, cursor) >= 0):
        return False
    value = raw[start:cursor]
    try:
        decoded = _OPAQUE_JSON.decode(value.decode('utf-8'))
    except (ValueError, UnicodeError, RecursionError):
        return False
    del decoded, value
    # The reserve includes retained metadata. A capture uses the same admitted
    # copy allowance, after the temporary parsed tree has been released.
    if reader.capture is not None:
        reader.capture.extend(raw[start:cursor])
    # The complete extent, capture and line limits were proved above.
    reader.offset += length
    reader.position += length
    reader.tokens += tokens
    return True


def _skip(reader, depth=0):
    """Validate one record JSON value, returning only whether it was null."""
    reader.whitespace()
    byte = reader.peek()
    if byte == 34:
        for _ in _string(reader):
            pass
        return False
    if byte in (123, 91):
        if _skip_contiguous_container(reader, depth):
            return False
        if depth >= reader.depth:
            _budget('record frame exceeds codec depth bound')
        reader.require(byte)
        close = 125 if byte == 123 else 93
        reader.whitespace()
        if reader.peek() == close:
            reader.take()
            return False
        while True:
            if byte == 123:
                for _ in _string(reader):
                    pass
                reader.whitespace()
                reader.require(58)
            _skip(reader, depth+1)
            reader.whitespace()
            if reader.peek() == close:
                reader.take()
                return False
            reader.require(44)
            reader.whitespace()
    # The original record encoder uses allow_nan=True. These exact tokens are
    # business leaves, not control JSON; projected metadata is still checked
    # by its original closed decoder after this streaming grammar pass.
    for literal in (b'null', b'true', b'false', b'NaN', b'Infinity'):
        if byte == literal[0]:
            _literal(reader, literal)
            return literal == b'null'
    if byte == 45:
        reader.take()
        byte = reader.peek()
        if byte == 73:
            _literal(reader, b'Infinity')
            return False
    if byte == 48:
        reader.take()
    elif byte is not None and 49 <= byte <= 57:
        _digits(reader)
    else:
        _bad('invalid record dependency JSON value')
    if reader.peek() == 46:
        reader.take()
        if reader.peek() is None or not 48 <= reader.peek() <= 57:
            _bad('invalid record JSON number')
        _digits(reader)
    if reader.peek() in (69, 101):
        reader.take()
        if reader.peek() in (43, 45):
            reader.take()
        if reader.peek() is None or not 48 <= reader.peek() <= 57:
            _bad('invalid record JSON exponent')
        _digits(reader)
    return False


def _object(reader, *, allowed, metadata_limit, special):
    reader.whitespace()
    reader.require(123)
    fields, used = {}, 0
    reader.whitespace()
    if reader.peek() == 125:
        reader.take()
        return fields
    while True:
        key = _key(reader, metadata_limit)
        if key in fields or key not in allowed:
            _bad('invalid record frame fields or duplicate dependency field')
        reader.whitespace()
        reader.require(58)
        reader.whitespace()
        if key in special:
            value = special[key](reader)
        else:
            capture = bytearray()
            reader.capture, reader.capture_limit = capture, metadata_limit-used
            try:
                _skip(reader, 1)
            finally:
                reader.capture = None
            value = bytes(capture)
        fields[key] = value
        # The inner document has its own original metadata ceiling. Its
        # already-bounded projection coexists under reserve, not under the
        # independent outer routing/provenance JSON size ceiling.
        used += (0 if key == 'document' and key in special else len(value)) + len(key) + 8
        if used > metadata_limit:
            _budget('record dependency metadata exceeds workspace')
        reader.whitespace()
        if reader.peek() == 125:
            reader.take()
            return fields
        reader.require(44)
        reader.whitespace()


def _document(reader, *, maximum, resident, depth, metadata_limit):
    inner = _Reader(_string(reader), maximum=maximum, resident=resident, depth=depth,
                    reserve=4*metadata_limit+8192)
    try:
        fields = _object(inner, allowed=_DOCUMENT_FIELDS,
            metadata_limit=metadata_limit,
            special={'p': lambda source: b'null' if _skip(source, 1) else b'true'})
        inner.whitespace()
        if inner.peek() is not None:
            _bad('record document has trailing JSON')
        return b'{' + b','.join(_FIELD_PREFIXES[k]+v for k,v in fields.items()) + b'}'
    finally:
        inner.close()


def project_frames(chunks, bounds, *, maximum_bytes, maximum_rows, resident, maximum_line, allow_target, decode):
    """Project bounded envelope JSON while exhausting every original frame byte."""
    # This is a physical raw-JSON workspace, not the original logical control
    # ceiling. Escaping, whitespace and parser bookkeeping can exceed compact
    # metadata size; decode applies both original independent control ceilings.
    metadata_limit = max(0, (resident-8192)//8)
    if metadata_limit < 128:
        _budget('record dependency metadata has no workspace')
    reader = _Reader(chunks, maximum=maximum_bytes, resident=resident,
                     depth=min(64, bounds.max_depth), line=maximum_line, reserve=4*metadata_limit+8192)
    count = 0
    try:
        while reader.peek() is not None:
            if count >= maximum_rows:
                _budget('record stream exceeds row ceiling')
            reader.start, reader.tokens = reader.position, 0
            from .record_codec import document_limit
            fields = _object(reader, allowed=_TARGET_FRAME_FIELDS if allow_target else _FRAME_FIELDS,
                metadata_limit=metadata_limit,
                special={'document': lambda source: _document(source, maximum=document_limit(bounds),
                    resident=resident, depth=reader.depth, metadata_limit=metadata_limit)})
            reader.whitespace()
            if reader.peek() != 10:
                _bad('record stream has an incomplete trailing frame')
            reader.take()
            if not _FRAME_FIELDS <= fields.keys():
                _bad('invalid record frame fields')
            raw = fields.pop('document')
            metadata = b'{' + b','.join(_FIELD_PREFIXES[k]+v for k,v in fields.items()) + b'}'
            count += 1
            result = decode(raw, metadata, len(reader.chunk) + 2*metadata_limit + 4096)
            # A suspended dependency iterator owns only its input chunk and
            # returned facts. Drop both projected JSON copies before the caller
            # follows a legacy reference or traverses another material.
            del raw, metadata, fields
            yield result
            del result
    finally:
        reader.close()
