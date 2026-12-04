"""Bounded non-image file decoders owned by the ordinary FileReader (05).

Every helper receives the reader's two narrow callbacks:

``admit(peak)``
    Admit the decoder's complete next peak *before* the allocation happens.
    The peak includes the decoder's own current holding, so the reader composes
    it with the original shared frame/resident grant without counting that
    holding twice. No new pool, authority or ledger is created here.
``hold(size)``
    Publish what the suspended generator still retains between yields, so the
    original Worker frame window sees it as source holding until real exit.

The guarantees are format/metadata bounds on the buffers this module creates or
asks a parser to create. Internal allocator slack of gzip, yajl or Arrow is a
host-managed (08) quantity and is not claimed as a hard RSS limit.
"""
from __future__ import annotations

import codecs
import io
import json
import re
import sys

from demiflow.execution.contracts.dataflow_errors import DataflowError

_STR_HEADER = sys.getsizeof('')
_BYTES_HEADER = sys.getsizeof(b'')


def _budget(message):
    raise DataflowError('BUDGET_EXCEEDED', message)


def _str_bytes(chars):
    """Largest CPython str object holding ``chars`` code points."""
    return 4 * chars + _STR_HEADER + 4


def _handoff(box):
    """Give the only reference away: a suspended generator keeps an empty box.

    ``yield value`` would leave ``value`` bound in the generator frame until
    it resumes, so the original mutable row would stay alive next to the
    consumer's frozen Record. Every helper yields through this instead.
    """
    return box.pop()


def read_chunk(bounds, resident):
    """One bounded physical read; never larger than a row plus one byte."""
    return max(1, min(65536, bounds.max_row_bytes + 1, max(1, resident // 64)))


# -- text ------------------------------------------------------------------

def text_lines(stream, *, encoding, max_chars, chunk, admit, hold, check_stop):
    """Universal-newline lines of a binary stream, one bounded chunk at a time.

    Equivalent to iterating ``open(path, 'rt', encoding=...)`` and removing the
    trailing newline: ``\\r\\n`` and lone ``\\r`` translate to ``\\n`` and decoding
    errors stay strict. A line longer than ``max_chars`` code points cannot form
    a row within the encoded row ceiling, so it is rejected before the next read
    rather than assembled in full.
    """
    decoder = io.IncrementalNewlineDecoder(codecs.getincrementaldecoder(encoding)(), translate=True)
    parts, size, held = [], 0, 0
    final = False
    try:
        while not final:
            check_stop()
            # Raw chunk, its decoded text (<= one code point per byte for every
            # Python text codec), a slice of it and the joined line may coexist
            # with the already held partial line.
            admit(held + _BYTES_HEADER + chunk + 2 * _str_bytes(chunk) + _str_bytes(size + chunk))
            raw = stream.read(chunk)
            final = not raw
            text = decoder.decode(raw, final=final)
            del raw
            start = 0
            while True:
                end = text.find('\n', start)
                if end < 0:
                    break
                if size + end - start > max_chars:
                    _budget('Text line exceeds max_row_bytes')
                piece = text[start:end]
                line = ''.join(parts) + piece if parts else piece
                del piece
                parts, size, held = [], 0, 0
                start = end + 1
                hold(sys.getsizeof(text))
                box = [line]
                del line
                yield _handoff(box)
            if start < len(text):
                piece = text[start:]
                size += len(piece)
                if size > max_chars:
                    _budget('Text line exceeds max_row_bytes')
                parts.append(piece)
                held += sys.getsizeof(piece)
                del piece
            del text
            hold(held)
        if parts:
            line = ''.join(parts)
            parts, size, held = [], 0, 0
            hold(0)
            box = [line]
            del line
            yield _handoff(box)
    finally:
        hold(0)


# -- JSON lines ------------------------------------------------------------

def loads_admitted(raw, *, admit, retained=0):
    """Admit the original codec's parse workspace for ``raw``, then parse it."""
    from demiflow.execution.contracts.record_codec import raw_workspace
    admit(retained + raw_workspace(raw, typed=False))
    return json.loads(raw)


def json_lines(stream, *, max_bytes, admit, hold, check_stop):
    """Nonblank JSONL values; each physical line is bounded before parsing."""
    try:
        while True:
            check_stop()
            admit(_BYTES_HEADER + max_bytes + 1)
            line = stream.readline(max_bytes + 1)
            if not line:
                return
            if len(line) > max_bytes:
                _budget('JSON line exceeds max_row_bytes')
            if line.strip():
                box = [loads_admitted(line, admit=admit, retained=sys.getsizeof(line))]
                del line
                yield _handoff(box)
    finally:
        hold(0)


# -- JSON items selected by an ijson prefix --------------------------------

_WS = frozenset(b' \t\r\n')
_ATOM = re.compile(rb'[^ \t\r\n\[\]{},:"]+')
_STRING_STOP = re.compile(rb'["\\]')
_NOMATCH = object()


def _json_error(message):
    import ijson
    # The yajl2 backend reports every parse failure with this type.
    return ijson.IncompleteJSONError(message)


def _reject_constant(name):
    raise _json_error('Invalid JSON constant: ' + name)


_YAJL_INT = 2 ** 63 - 1


def _yajl_int(text):
    value = int(text)
    if not -_YAJL_INT <= value <= _YAJL_INT:
        raise _json_error('parse error: integer overflow')
    return value


def _yajl_float(text):
    value = float(text)
    if value in (float('inf'), float('-inf')):
        raise _json_error('parse error: numeric (floating point) overflow')
    return value


_SURROGATE = re.compile('[\ud800-\udfff]')


def _yajl_strings(value):
    """yajl replaces an unpaired surrogate escape by '?'; keep that value."""
    if type(value) is str:
        return _SURROGATE.sub('?', value)
    if type(value) is list:
        return [_yajl_strings(item) for item in value]
    if type(value) is dict:
        return {_yajl_strings(key): _yajl_strings(item) for key, item in value.items()}
    return value


def _loads_like_ijson(raw):
    """json.loads with the ijson yajl2 ``use_float=True`` value semantics."""
    try:
        value = json.loads(raw.decode('utf-8'), parse_constant=_reject_constant,
                           parse_int=_yajl_int, parse_float=_yajl_float)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise _json_error(str(error)) from error
    if b'\\ud' in raw or b'\\uD' in raw:
        value = _yajl_strings(value)
    return value


def json_items(stream, prefix, *, max_bytes, chunk, admit, hold, check_stop):
    """Yield values at an ijson ``prefix`` from bounded raw byte spans.

    The ijson prefix language (``item`` for array members, object keys joined
    by ``.``, ``''`` for the document) and ``use_float=True`` number semantics
    are preserved. A lexical scanner finds every selected value's raw span
    before any parser sees it: a span above ``max_bytes`` is rejected while
    still raw, and a complete span is parsed only after the original
    raw_workspace admission. Everything outside selected values (the skeleton)
    is still validated by ijson, with each selected value replaced by
    ``null``; every skeleton token must itself fit ``max_bytes``.
    """
    import ijson

    def discard():
        while True:
            yield

    sink = discard()
    next(sink)
    validator = ijson.basic_parse_coro(sink, use_float=True)
    longest = max((len(part) for part in prefix.split('.')), default=0)
    key_limit = 12 * longest + 2  # A JSON escape spells one code point in <=12 bytes.

    # Lexical state. ``frames`` holds [kind, expect, component] per container:
    # kind 'o'/'a'; expect 'k' (key), 'v' (value) or 'e' (comma/close).
    frames = []
    paths = ['']             # Prefix of each open container (index 0 = document).
    top = ['v']              # Document-level expectation.
    capture = None           # bytearray of the selected value being collected.
    capture_depth = 0
    token = None             # Skeleton token kind in progress: 'str'/'key'/'atom'.
    token_bytes = bytearray()  # Kept only for keys short enough to match.
    token_size = 0
    in_string = escape = False
    skeleton = bytearray()
    data = b''

    def retained():
        # Include every suspended Python container, all retained paths/keys,
        # and the validator's outstanding token/container state. Aliases may
        # be counted twice conservatively; none disappear at a selected yield.
        structural = (sys.getsizeof(frames) + sys.getsizeof(paths) + sys.getsizeof(top)
            + sum(sys.getsizeof(frame) + (sys.getsizeof(frame[2]) if type(frame[2]) is str else 0)
                  for frame in frames)
            + sum(sys.getsizeof(path) for path in paths if type(path) is str))
        return (structural + sys.getsizeof(data) + sys.getsizeof(token_bytes)
            + sys.getsizeof(skeleton) + (sys.getsizeof(capture) if capture is not None else 0)
            + 256 * (len(frames) + 1) + 5 * token_size + 4 * _STR_HEADER)

    def publish():
        hold(retained())

    def extend(buffer, piece):
        # Admit bytearray's old backing, new capacity and transient input before
        # any growth. The next read also admits a full chunk for slicing.
        admit(retained() + 2 * (len(buffer) + len(piece)) + 256 + len(piece))
        buffer.extend(piece)

    def push():
        nonlocal skeleton
        if skeleton:
            # Complete tokens can also be decoded during send(), after the
            # scanner has reset token_size; reserve their text conversion too.
            admit(retained() + 6 * len(skeleton) + 4 * _STR_HEADER)
            validator.send(bytes(skeleton))
            skeleton = bytearray()

    def expectation():
        return frames[-1][1] if frames else top[0]

    def set_expectation(value):
        if frames:
            frames[-1][1] = value
        else:
            top[0] = value

    def value_prefix():
        if not frames:
            return ''
        kind, _, component = frames[-1]
        if component is _NOMATCH or paths[-1] is _NOMATCH or kind == 'o' and component is None:
            return _NOMATCH
        # ijson yajl2 prefixes: array members append '.item' unless their
        # array's prefix is empty; object members of a nested object always
        # append '.' + key (keeping empty keys), top-level ones are the key.
        # Prefix concatenation is a real allocation even on unmatched paths.
        admit(retained() + 2 * _str_bytes(len(paths[-1]) + 1 + (4 if kind == 'a' else len(component))))
        if kind == 'a':
            return 'item' if paths[-1] == '' else paths[-1] + '.item'
        return component if len(frames) == 1 else paths[-1] + '.' + component

    def finish_value():
        # A complete value moves its parent from 'v' to 'e'.
        set_expectation('e')

    def emit():
        nonlocal capture
        from demiflow.execution.contracts.record_codec import raw_workspace
        # The selected raw span and complete scanner state coexist with its
        # decoded value. Parsing does not retire outer frames or the read chunk.
        extend(skeleton, b'null')
        admit(retained() + raw_workspace(capture, typed=False))
        value = _loads_like_ijson(capture)
        capture = None
        publish()
        return value

    def grow_capture(piece):
        if len(capture) + len(piece) > max_bytes:
            _budget('JSON item exceeds max_row_bytes')
        extend(capture, piece)
        publish()

    try:
        while True:
            check_stop()
            admit(retained() + 2 * (_BYTES_HEADER + chunk))
            data = stream.read(chunk)
            if not data:
                break
            pos, end = 0, len(data)
            while pos < end:
                if in_string:
                    # Inside a string, find its closing quote, honouring escapes.
                    begin = pos
                    while pos < end:
                        if escape:
                            escape = False
                            pos += 1
                            continue
                        stop = _STRING_STOP.search(data, pos)
                        if stop is None:
                            pos = end
                            break
                        pos = stop.start()
                        if data[pos] == 0x5c:
                            escape = True
                            pos += 1
                            continue
                        pos += 1
                        in_string = False
                        break
                    piece = data[begin:pos]
                    if capture is not None:
                        grow_capture(piece)
                    else:
                        token_size += len(piece)
                        if token_size > max_bytes:
                            _budget('JSON token exceeds max_row_bytes')
                        if token == 'key' and token_size <= key_limit:
                            extend(token_bytes, piece)
                        extend(skeleton, piece)
                    del piece
                    if not in_string:
                        if capture is not None:
                            if len(frames) == capture_depth:
                                yield emit()
                                finish_value()
                        else:
                            if token == 'key':
                                if token_size <= key_limit:
                                    from demiflow.execution.contracts.record_codec import raw_workspace
                                    admit(retained() + raw_workspace(token_bytes, typed=False))
                                    name = _loads_like_ijson(token_bytes)
                                else:
                                    name = _NOMATCH
                                frames[-1][2] = name
                                frames[-1][1] = 'c'
                                del name
                            else:
                                finish_value()
                            token, token_size = None, 0
                            token_bytes.clear()
                    continue
                if token == 'atom':
                    match = _ATOM.match(data, pos)
                    stop = match.end() if match else pos
                    piece = data[pos:stop]
                    token_size += len(piece)
                    if token_size > max_bytes:
                        _budget('JSON token exceeds max_row_bytes')
                    if capture is not None:
                        grow_capture(piece)
                    else:
                        extend(skeleton, piece)
                    del piece
                    pos = stop
                    if pos == end:
                        break
                    token, token_size = None, 0
                    if capture is not None and len(frames) == capture_depth:
                        yield emit()
                    finish_value()
                    continue
                byte = data[pos]
                if byte in _WS:
                    stop = pos + 1
                    while stop < end and data[stop] in _WS:
                        stop += 1
                    if capture is not None:
                        grow_capture(data[pos:stop])
                    else:
                        extend(skeleton, data[pos:stop])
                    pos = stop
                    continue
                expect = expectation()
                starts_value = byte in b'{["' or byte not in b']},:'
                if (capture is None and starts_value and expect == 'v'
                        and not (byte == 0x22 and frames and frames[-1][1] == 'k')):
                    selected = value_prefix()
                    if selected is not _NOMATCH and selected == prefix:
                        admit(retained() + sys.getsizeof(bytearray()))
                        capture = bytearray()
                        capture_depth = len(frames)
                    del selected
                if byte in b'{[':
                    kind = 'o' if byte == 0x7b else 'a'
                    # Inside a selected value the path is irrelevant: the
                    # selected span ends when its own container closes.
                    opened = value_prefix() if capture is None else _NOMATCH
                    # Match the existing raw JSON codec's finite depth bound,
                    # including unmatched outer containers, before stack growth.
                    if len(frames) >= 128:
                        _budget('JSON structure exceeds codec depth bound')
                    admit(retained() + 512 + (sys.getsizeof(opened) if type(opened) is str else 0))
                    frames.append([kind, 'k' if kind == 'o' else 'v', None])
                    paths.append(opened)
                    del opened
                    if capture is not None:
                        grow_capture(data[pos:pos + 1])
                    else:
                        extend(skeleton, bytes((byte,)))
                    pos += 1
                    continue
                if byte in b']}':
                    if capture is not None:
                        grow_capture(data[pos:pos + 1])
                    else:
                        extend(skeleton, bytes((byte,)))
                    pos += 1
                    if frames:
                        frames.pop()
                        paths.pop()
                    if capture is not None and len(frames) == capture_depth:
                        yield emit()
                    finish_value()
                    continue
                if byte == 0x2c:  # ','
                    if frames:
                        frames[-1][1] = 'k' if frames[-1][0] == 'o' else 'v'
                        if frames[-1][0] == 'o':
                            frames[-1][2] = None
                    if capture is not None:
                        grow_capture(data[pos:pos + 1])
                    else:
                        extend(skeleton, bytes((byte,)))
                    pos += 1
                    continue
                if byte == 0x3a:  # ':'
                    if frames and frames[-1][1] == 'c':
                        frames[-1][1] = 'v'
                    if capture is not None:
                        grow_capture(data[pos:pos + 1])
                    else:
                        extend(skeleton, bytes((byte,)))
                    pos += 1
                    continue
                if byte == 0x22:
                    in_string = True
                    escape = False
                    if capture is None:
                        token = 'key' if frames and frames[-1][1] == 'k' else 'str'
                        token_size = 1
                        token_bytes.clear()
                        if token == 'key':
                            extend(token_bytes, bytes((byte,)))
                        extend(skeleton, bytes((byte,)))
                    else:
                        grow_capture(data[pos:pos + 1])
                    pos += 1
                    continue
                token, token_size = 'atom', 0
            data = b''
            push()
            publish()
        if token == 'atom':
            if capture is not None and len(frames) == capture_depth:
                yield emit()
            token = None
        if capture is not None:
            raise _json_error('Incomplete JSON content')
        push()
        validator.close()
    finally:
        # Explicitly terminate validator/sink as well as scanner state when the
        # consumer closes while suspended at a selected row.
        error = sys.exception()
        try:
            validator.close()
        except BaseException as cleanup:
            if error is None:
                raise
            if not isinstance(error, GeneratorExit):
                error.add_note('JSON validator cleanup failed: ' + type(cleanup).__name__)
        finally:
            sink.close()
            capture = None
            frames.clear(); paths.clear(); token_bytes.clear(); skeleton.clear()
            data = b''
            hold(0)


# -- located records -------------------------------------------------------

def located_records(path, *, format, item_prefix, max_records, missing,
                    max_bytes, chunk, admit, hold, check_stop, open_input=None):
    """Bounded equivalent of ``demiflow.data.records.iter_file_records``.

    Rows keep value/path/row/error/raw/snapshot, malformed lines stay rows and
    broken JSON containers raise. A physical line above ``max_bytes`` cannot
    become a row within the encoded row ceiling and is rejected before parse.
    ``open_input(path) -> (stream, descriptor)`` lets a fixed-source reader
    supply the content-proven descriptor instead of reopening the path.
    """
    import gzip
    from demiflow.data.records import file_snapshot
    if format not in {'jsonl', 'json', 'text'}:
        raise ValueError('format must be jsonl/json/text')
    if max_records is not None and max_records < 0:
        raise ValueError('negative max_records')
    if item_prefix is not None and format != 'json':
        raise ValueError('item_prefix requires json')
    if missing not in {'error', 'empty'}:
        raise ValueError('missing must be error/empty')
    origin = file_snapshot(path)
    path = origin['path']
    if not origin['exists']:
        if missing == 'error':
            raise FileNotFoundError(path)
        return
    if open_input is not None:
        stream, descriptor = open_input(path)
    else:
        stream = descriptor = (gzip.open if path.endswith('.gz') else open)(path, 'rb')
    with descriptor, stream:
        if format == 'json':
            values = json_items(stream, item_prefix or 'item', max_bytes=max_bytes, chunk=chunk,
                                admit=admit, hold=hold, check_stop=check_stop)
        else:
            def lines():
                while True:
                    check_stop()
                    admit(_BYTES_HEADER + max_bytes + 1)
                    line = stream.readline(max_bytes + 1)
                    if not line:
                        return
                    if len(line) > max_bytes:
                        _budget('Record line exceeds max_row_bytes')
                    box = [line]
                    del line
                    yield _handoff(box)
            values = lines()
        try:
            for index, value in enumerate(values, 1):
                if max_records is not None and index > max_records:
                    break
                raw = error = None
                try:
                    if format != 'json':
                        admit(sys.getsizeof(value) + _str_bytes(len(value)))
                        raw = value.decode('utf-8')
                        if format == 'text':
                            value = raw.rstrip('\r\n')
                        else:
                            from demiflow.execution.contracts.record_codec import raw_workspace
                            admit(sys.getsizeof(value) + raw_workspace(value, typed=False))
                            value = json.loads(raw)
                except (ValueError, UnicodeError) as exc:
                    raw = value.decode('utf-8', errors='replace') if isinstance(value, bytes) else raw
                    value = None
                    error = {'type': type(exc).__name__, 'detail': str(exc)}
                box = [{'value': value, 'path': path, 'row': index, 'error': error,
                        'raw': raw if error else None, 'snapshot': origin}]
                # Neither the raw line, its text nor the parsed value stays
                # bound here while the consumer holds the row.
                del value, raw, error
                yield _handoff(box)
        finally:
            values.close()
    if file_snapshot(path) != origin:
        raise ValueError('Source changed during read')


# -- Parquet ---------------------------------------------------------------

_PARQUET_FIXED = {'BOOLEAN': 1, 'INT32': 4, 'FLOAT': 4, 'INT64': 8, 'DOUBLE': 8, 'INT96': 12}


def _parquet_footer(stream, bounds):
    """Finite footer read check before pyarrow decodes the file metadata.

    Returns the footer byte length; a footer above the control ceiling is
    rejected before any metadata is read or decoded. Reads 8 bytes of the
    given descriptor and restores its position.
    """
    import os
    size = os.fstat(stream.fileno()).st_size
    if size < 12:
        return 0  # pyarrow reports the original invalid-file error.
    stream.seek(size - 8)
    tail = stream.read(8)
    stream.seek(0)
    length = int.from_bytes(tail[:4], 'little')
    if tail[4:] in (b'PAR1', b'PARE') and length > bounds.max_control_bytes:
        _budget('Parquet footer exceeds max_control_bytes')
    return min(length, size)


def _selected_leaves(metadata, group, columns):
    row_group = metadata.row_group(group)
    for index in range(row_group.num_columns):
        column = row_group.column(index)
        name = column.path_in_schema
        if columns is None or any(name == wanted or name.startswith(wanted + '.') for wanted in columns):
            yield column, metadata.schema.column(index)


def parquet_group_bound(metadata, group, columns):
    """(page/dictionary state, one decoded row) bound from footer facts only.

    Pages: each selected column chunk's compressed bytes plus its decompressed
    pages and a dictionary decoded with offsets (<= 3x uncompressed, since a
    PLAIN byte-array entry carries a 4-byte length). One row: a column whose
    max_repetition_level is 0 has exactly one value per row; a repeated column
    has at most the chunk's num_values in that row. Fixed values occupy <=16
    decoded bytes (decimal128), every value adds <=8 offset/validity bytes,
    and byte-array data per value is within the chunk's uncompressed bytes
    (dictionary entries are repeated, so repeated dictionary columns pay per
    value). RLE/dictionary expansion is thus bounded by these row/type facts,
    not by compressed size.
    """
    pages = row = 0
    for chunk, leaf in _selected_leaves(metadata, group, columns):
        uncompressed = chunk.total_uncompressed_size
        pages += chunk.total_compressed_size + 3 * uncompressed
        values = 1 if leaf.max_repetition_level == 0 else max(1, chunk.num_values)
        physical = leaf.physical_type
        if physical == 'BYTE_ARRAY':
            dictionary = any('DICTIONARY' in str(encoding) for encoding in chunk.encodings)
            data = values * uncompressed if dictionary or values == 1 else uncompressed
            row += values * 8 + data
        else:
            width = leaf.length if physical == 'FIXED_LEN_BYTE_ARRAY' else _PARQUET_FIXED.get(physical, 16)
            row += values * (max(width or 0, 16) + 8)
        row += 3 * 64
    return pages, row


def parquet_rows(path, *, columns, bounds, chunk, admit, hold, check_stop, on_schema,
                 open_input=None, native_rows=None):
    """See _parquet_rows; the published holding is cleared on any real exit.

    ``open_input(path)`` supplies the fixed source's content-proven descriptor;
    pyarrow then reads footer and pages only from that descriptor.
    """
    stream = open_input(path) if open_input is not None else open(path, 'rb')
    try:
        with stream:
            yield from _parquet_rows(stream, columns=columns, bounds=bounds, chunk=chunk, admit=admit,
                                     hold=hold, check_stop=check_stop, on_schema=on_schema,
                                     native_rows=native_rows)
    finally:
        hold(0)


def _parquet_rows(stream, *, columns, bounds, chunk, admit, hold, check_stop, on_schema, native_rows):
    """One-row Parquet batches, each row group admitted from footer facts first.

    The footer length is read and checked before pyarrow decodes metadata.
    pre_buffer is disabled and column chunks stream through a bounded buffer.
    Before each row group, its page/dictionary state and one decoded row are
    admitted from parquet_group_bound. The source's native adapter keeps the
    actual batch parent; unsupported types retain the original Python fallback,
    admitted from arrow_row_bound before to_pylist. These are format bounds:
    Arrow allocator and thrift object overhead stay with 08.
    """
    import pyarrow.parquet as pq
    from demiflow.execution.outputs.row_memory import arrow_row_bound
    footer = _parquet_footer(stream, bounds)
    admit(chunk + 2 * footer)
    with pq.ParquetFile(stream, buffer_size=max(4096, chunk), pre_buffer=False) as parquet:
        metadata = parquet.metadata
        for group in range(metadata.num_row_groups):
            check_stop()
            pages, row_bound = parquet_group_bound(metadata, group, columns)
            state = chunk + footer + pages
            admit(state + row_bound)
            hold(state)
            batches = parquet.iter_batches(batch_size=1, row_groups=[group], columns=columns)
            try:
                for batch in batches:
                    check_stop()
                    try:
                        if batch.nbytes > bounds.max_row_bytes:
                            _budget('Parquet row exceeds max_row_bytes')
                        on_schema(batch.schema)
                        buffers = batch.get_total_buffer_size()
                        admit(state + max(buffers, row_bound))
                        hold(state + buffers)
                        native = native_rows(batch) if native_rows is not None else None
                        if native is not None:
                            yield from native
                            continue
                        rows = []
                        if batch.num_rows:
                            conversion = sum(arrow_row_bound(batch, i) for i in range(batch.num_rows))
                            admit(state + max(buffers, row_bound) + conversion + 64 + 8 * batch.num_rows)
                            rows = batch.to_pylist()
                            rows.reverse()
                    finally:
                        del batch
                        hold(state)
                    while rows:
                        yield rows.pop()
                    del rows
            finally:
                close = getattr(batches, 'close', None)
                if close is not None:
                    close()
                hold(footer)
        hold(0)
