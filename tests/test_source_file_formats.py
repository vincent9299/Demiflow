"""05 FileReader non-image formats: original semantics with pre-allocation admission.

Each decoder admits its next peak through the reader's original grant before
the allocation happens, publishes what it holds between rows, and releases it
only when the generator or stream actually exits.
"""
import gzip
import io
import json
from types import SimpleNamespace as NS

import ijson
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from demiflow import data
from demiflow.data.records import iter_file_records
from demiflow.data.sources import FileSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources import file_formats
from demiflow.execution.sources import snapshots as source
from test_runtime_v3_s import FakeStore, make_bounds, make_services, first_split, drain, source_policy

# M09-M05-SOURCE-OPEN-OWNERSHIP-T1: this file's writer keeps every source
# opening owner handed to register_opening and cleans it through that owner.
_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def _hooks(peaks=None, holds=None, stop=None):
    return dict(admit=(peaks.append if peaks is not None else (lambda peak: None)),
                hold=(holds.append if holds is not None else (lambda size: None)),
                check_stop=stop or (lambda: None))


def _reader(tmp_path, fmt, paths, options=None, *, bounds=None, check_stop=None):
    plan = FileSource(fmt, tuple(str(p) for p in paths), options or {})
    store = FakeStore()
    bounds = bounds or make_bounds()
    snapshot = source.snapshot_source(plan, action=NS(action_id='action'), store=store, bounds=bounds,
                                      policy=source_policy())
    split = first_split(snapshot, plan, bounds=bounds)
    services = make_services(store, plan, snapshot.source_id, bounds=bounds)
    if check_stop is not None:
        from dataclasses import replace
        services = replace(services, check_stop=check_stop)
    return source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=register_opening)


def _rows(reader):
    from demiflow.execution.contracts.dataflow import thaw_record_value
    try:
        return [thaw_record_value(record.inline) for record in drain(reader)]
    finally:
        reader.close()


# -- text -------------------------------------------------------------------

@pytest.mark.parametrize('chunk', [1, 2, 5, 4096])
def test_text_lines_keep_universal_newlines_and_strict_decoding(chunk):
    raw = 'a\r\nb\rc\n\ndé中\r'.encode('utf-8')
    expected = [line.rstrip('\n') for line in io.TextIOWrapper(io.BytesIO(raw), encoding='utf-8')]
    assert list(file_formats.text_lines(io.BytesIO(raw), encoding='utf-8', max_chars=100,
                                        chunk=chunk, **_hooks())) == expected
    latin = 'caf\xe9\nx'.encode('latin-1')
    assert list(file_formats.text_lines(io.BytesIO(latin), encoding='latin-1', max_chars=100,
                                        chunk=chunk, **_hooks())) == ['caf\xe9', 'x']
    with pytest.raises(UnicodeDecodeError):
        list(file_formats.text_lines(io.BytesIO(b'ok\n\xff\n'), encoding='utf-8', max_chars=100,
                                     chunk=chunk, **_hooks()))


def test_text_long_line_rejected_before_whole_line_is_read_or_built():
    stream = io.BytesIO(b'x' * (10 << 20) + b'\n')
    peaks = []
    with pytest.raises(DataflowError, match='Text line exceeds') as caught:
        list(file_formats.text_lines(stream, encoding='utf-8', max_chars=4096, chunk=1024, **_hooks(peaks)))
    assert caught.value.code == 'BUDGET_EXCEEDED'
    assert stream.tell() <= 4096 + 2 * 1024
    # Every read was admitted first, with the already held partial line.
    assert peaks and max(peaks) < 4096 * 10 + 1024 * 20


def test_text_reader_semantics_gzip_and_drop_empty(tmp_path):
    plain = tmp_path / 'a.txt'
    plain.write_bytes(b'one\r\n\r\ntwo\rthree')
    packed = tmp_path / 'b.txt.gz'
    packed.write_bytes(gzip.compress(b'four\n\nfive\n'))
    assert _rows(_reader(tmp_path, 'text', [plain])) == [{'text': t} for t in ('one', 'two', 'three')]
    assert _rows(_reader(tmp_path, 'text', [plain], {'drop_empty_lines': False})) == [
        {'text': t} for t in ('one', '', 'two', 'three')]
    assert _rows(_reader(tmp_path, 'text', [packed])) == [{'text': 'four'}, {'text': 'five'}]


def test_text_small_grant_rejects_before_reading(tmp_path, monkeypatch):
    path = tmp_path / 'a.txt'
    path.write_text('row\n')
    bounds = make_bounds(max_resident_bytes=64 << 20)
    reader = _reader(tmp_path, 'text', [path], bounds=bounds)
    seen = []
    def shared(function, *args, _frame_source_reader_growth=None, **kwargs):
        seen.append((args[0], _frame_source_reader_growth))
        raise DataflowError('BUDGET_EXCEEDED', 'grant exhausted')
    reader._shared_frame_call = shared
    with pytest.raises(DataflowError, match='grant exhausted'):
        reader.next_record()
    # The first admission precedes any read and names this reader's growth.
    assert seen and seen[0][1] is reader
    assert reader._decode_hold == 0
    reader.close()
    reader.close()


# -- JSON -------------------------------------------------------------------

_JSON_CASES = [
    (b'[{"a":1},{"b":[1.5,-0,1E2]}]', 'item'),
    (b'{"data":[{"x":"\\u00e9\\ud83d\\ude00"},{"x":"\\ud800"}]}', 'data.item'),
    (b'{"":[1,[2]],"item":[3]}', 'item'),
    (b'{"a":{"":[4]}}', 'a..item'),
    (b'[[{"k":true}],[null]]', 'item.item'),
    (b'{"\\u0061":{"b":[5]}}', 'a.b.item'),
    (b'{"x":"big","n":9223372036854775807}', ''),
    (b'[9223372036854775808]', 'item'),
    (b'[1e400]', 'item'),
    (b'[NaN]', 'item'),
    (b'[1,]', 'item'),
    (b'[{"a":1}] x', 'item'),
    (b'[{"a":', 'item'),
]


@pytest.mark.parametrize('raw,prefix', _JSON_CASES)
@pytest.mark.parametrize('chunk', [1, 3, 4096])
def test_json_items_match_original_ijson_values_paths_and_errors(raw, prefix, chunk):
    def outcome(function):
        try:
            return 'ok', function()
        except ijson.JSONError as error:
            return 'error', type(error)
    ours = outcome(lambda: list(file_formats.json_items(io.BytesIO(raw), prefix, max_bytes=1 << 20,
                                                        chunk=chunk, **_hooks())))
    original = outcome(lambda: list(ijson.items(io.BytesIO(raw), prefix, use_float=True)))
    assert ours == original


def test_json_item_span_is_rejected_raw_before_any_parser(monkeypatch):
    calls = []
    monkeypatch.setattr(file_formats, '_loads_like_ijson', lambda raw: calls.append(raw))
    stream = io.BytesIO(b'[{"a":"' + b'x' * (1 << 20) + b'"}]')
    with pytest.raises(DataflowError, match='JSON item exceeds') as caught:
        list(file_formats.json_items(stream, 'item', max_bytes=4096, chunk=512, **_hooks()))
    assert caught.value.code == 'BUDGET_EXCEEDED' and calls == []
    assert stream.tell() <= 4096 + 2 * 512
    # A skeleton token outside the selected values is bounded the same way.
    stream = io.BytesIO(b'{"meta":"' + b'x' * (1 << 20) + b'","data":[1]}')
    with pytest.raises(DataflowError, match='JSON token exceeds'):
        list(file_formats.json_items(stream, 'data.item', max_bytes=4096, chunk=512, **_hooks()))
    assert stream.tell() <= 4096 + 2 * 512


def test_json_item_parse_workspace_is_admitted_before_parse(monkeypatch):
    from demiflow.execution.contracts.record_codec import raw_workspace
    order = []
    original = file_formats._loads_like_ijson
    monkeypatch.setattr(file_formats, '_loads_like_ijson', lambda raw: order.append('parse') or original(raw))
    item = b'{"wide":"' + b'y' * 3000 + b'","n":[1,2,3]}'
    peaks = []
    def admit(peak):
        peaks.append(peak)
        order.append('admit')
    values = list(file_formats.json_items(io.BytesIO(b'[' + item + b']'), 'item', max_bytes=1 << 20, chunk=256,
                                          admit=admit, hold=lambda size: None, check_stop=lambda: None))
    assert values == [json.loads(item)]
    assert order[order.index('parse') - 1] == 'admit'
    assert max(peaks) >= raw_workspace(item, typed=False)


def test_json_and_jsonl_reader_keep_object_rows_paths_and_gzip(tmp_path):
    array = tmp_path / 'a.json'
    array.write_text(' \n[{"x":1},{"x":2.5}]')
    lines = tmp_path / 'b.jsonl.gz'
    lines.write_bytes(gzip.compress(b'{"y":1}\n\n{"y":2}\n'))
    assert _rows(_reader(tmp_path, 'json', [array], {'include_paths': True})) == [
        {'x': 1, 'path': str(array)}, {'x': 2.5, 'path': str(array)}]
    assert _rows(_reader(tmp_path, 'jsonl', [lines])) == [{'y': 1}, {'y': 2}]
    scalar = tmp_path / 'c.json'
    scalar.write_text('[1]')
    with pytest.raises(DataflowError, match='object rows'):
        _rows(_reader(tmp_path, 'json', [scalar]))
    wide = tmp_path / 'd.jsonl'
    wide.write_text('{"z":"' + 'w' * 5000 + '"}\n')
    with pytest.raises(DataflowError, match='JSON line exceeds'):
        _rows(_reader(tmp_path, 'jsonl', [wide], bounds=make_bounds(max_row_bytes=4096)))


# -- records ----------------------------------------------------------------

@pytest.mark.parametrize('fmt,body,extra', [
    ('jsonl', b'{"a":1}\nnot-json\n\n{"a":2}', {}),
    ('text', b'one\r\ntwo\n\xff\n', {}),
    ('json', b'{"items":[{"a":1},2,"s"]}', {'item_prefix': 'items.item'}),
    ('jsonl', b'{"a":1}\n{"a":2}\n{"a":3}\n', {'max_records': 2}),
])
def test_records_rows_equal_original_located_reader(tmp_path, fmt, body, extra):
    path = tmp_path / ('r.' + fmt)
    path.write_bytes(body)
    original = list(iter_file_records(str(path), format=fmt, **extra))
    ours = list(file_formats.located_records(
        str(path), format=fmt, item_prefix=extra.get('item_prefix'), max_records=extra.get('max_records'),
        missing='error', max_bytes=1 << 20, chunk=64, **_hooks()))
    assert ours == original
    assert _rows(_reader(tmp_path, 'records', [path], {'format': fmt, **extra})) == original


def test_records_reject_wide_line_before_decode(tmp_path):
    path = tmp_path / 'r.jsonl'
    path.write_bytes(b'"' + b'v' * 10000 + b'"\n')
    with pytest.raises(DataflowError, match='Record line exceeds'):
        list(file_formats.located_records(str(path), format='jsonl', item_prefix=None, max_records=None,
                                          missing='error', max_bytes=4096, chunk=64, **_hooks()))


# -- Parquet ----------------------------------------------------------------

def _parquet(tmp_path, rows=10, group=3):
    path = tmp_path / 'p.parquet'
    table = pa.table({'i': list(range(rows)), 's': ['v' * n for n in range(rows)],
                      'l': [[n] * (n % 3) for n in range(rows)]})
    pq.write_table(table, path, row_group_size=group)
    return path, table


def test_parquet_rows_columns_and_schema_are_unchanged(tmp_path):
    path, table = _parquet(tmp_path)
    assert _rows(_reader(tmp_path, 'parquet', [path])) == table.to_pylist()
    assert _rows(_reader(tmp_path, 'parquet', [path], {'columns': ['s']})) == table.select(['s']).to_pylist()
    empty = tmp_path / 'e.parquet'
    pq.write_table(table.slice(0, 0), empty)
    assert _rows(_reader(tmp_path, 'parquet', [empty])) == []


def test_parquet_row_group_admitted_from_metadata_before_decode(tmp_path, monkeypatch):
    path, _ = _parquet(tmp_path, rows=4, group=4)
    decoded = []
    original = pq.ParquetFile.iter_batches
    def iter_batches(self, *args, **kwargs):
        decoded.append(kwargs.get('row_groups'))
        return original(self, *args, **kwargs)
    monkeypatch.setattr(pq.ParquetFile, 'iter_batches', iter_batches)
    peaks = []
    def admit(peak):
        peaks.append(peak)
        if len(peaks) == 1:
            raise DataflowError('BUDGET_EXCEEDED', 'row group exceeds grant')
    with pytest.raises(DataflowError, match='row group exceeds grant'):
        list(file_formats.parquet_rows(str(path), columns=None, bounds=make_bounds(), chunk=4096,
                                       admit=admit, hold=lambda size: None, check_stop=lambda: None,
                                       on_schema=lambda schema: None))
    metadata = pq.ParquetFile(path).metadata.row_group(0)
    assert decoded == [] and peaks[0] >= sum(metadata.column(i).total_uncompressed_size
                                             for i in range(metadata.num_columns))


def test_parquet_reader_publishes_and_releases_actual_holding(tmp_path):
    path, table = _parquet(tmp_path, rows=6, group=3)
    reader = _reader(tmp_path, 'parquet', [path])
    from demiflow.execution.contracts.dataflow import thaw_record_value
    first = reader.next_record().record
    assert thaw_record_value(first.inline) == table.to_pylist()[0]
    # Suspended inside a row group: its admitted pages and the pending row.
    assert reader.buffered_bytes > 0 and reader.retained_bytes > reader.buffered_bytes
    # The pending shell is distinct; its native body is already in the source
    # decoder holding and must not be charged as another inline Python copy.
    from demiflow.execution.contracts.dataflow import BufferRowRef
    assert type(first.inline) is BufferRowRef
    assert reader.pending_inline_bytes == 0
    assert reader.buffered_bytes >= first.inline.block.resident_bytes > 0
    reader.close()
    assert reader.buffered_bytes == 0 and reader.retained_bytes == 0
    assert thaw_record_value(first.inline) == table.to_pylist()[0]
    reader.close()


def test_cancellation_mid_parquet_keeps_primary_error_and_cleans_once(tmp_path):
    path, _ = _parquet(tmp_path, rows=6, group=3)
    stopping = []
    def stop():
        if stopping:
            raise DataflowError('CANCELLED', 'stop requested')
    reader = _reader(tmp_path, 'parquet', [path], check_stop=stop)
    reader.next_record()
    stopping.append(True)
    with pytest.raises(DataflowError, match='stop requested'):
        reader.next_record()
    reader.close()
    assert reader._decode_hold == 0 and reader._iter is None


# -- native CSV -------------------------------------------------------------

def test_native_csv_admits_input_and_first_decode_before_open(tmp_path, monkeypatch):
    path = tmp_path / 'c.csv'
    path.write_text('a,b\n1,x\n2,y\n')
    options = {'read_options': pacsv.ReadOptions(block_size=1 << 16)}
    assert _rows(_reader(tmp_path, 'csv', [path], options)) == [{'a': 1, 'b': 'x'}, {'a': 2, 'b': 'y'}]
    opened = []
    monkeypatch.setattr(pacsv, 'open_csv', lambda *a, **k: opened.append(1))
    reader = _reader(tmp_path, 'csv', [path], options)
    peaks = []
    def shared(function, size, bounds, _frame_source_reader_growth=None, **kwargs):
        peaks.append(size)
        if size >= 2 * (1 << 16) * 10:
            raise DataflowError('BUDGET_EXCEEDED', 'decode exceeds grant')
    reader._shared_frame_call = shared
    with pytest.raises(DataflowError, match='decode exceeds grant'):
        reader.next_record()
    assert opened == [] and reader._decode_hold == 0
    reader.close()


def test_default_csv_admits_each_logical_record_read(tmp_path):
    path = tmp_path / 'c.csv'
    path.write_text('a,b\n"multi\nline",2\n')
    reader = _reader(tmp_path, 'csv', [path])
    peaks = []
    reader._shared_frame_call = lambda function, size, bounds, **kw: peaks.append(size)
    rows = _rows(reader)
    assert rows == [{'a': 'multi\nline', 'b': '2'}]
    assert len(peaks) >= 3


# -- public SDK -------------------------------------------------------------

def test_public_sdk_reads_through_current_file_reader(tmp_path):
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    text = tmp_path / 't.txt'
    text.write_bytes(b'x\r\ny\n')
    array = tmp_path / 'a.json'
    array.write_text('[{"k":1},{"k":2}]')
    parquet, table = _parquet(tmp_path, rows=5, group=2)
    with RunContext.start(tmp_path / 'run'), local_execution(workers=1, worker_mode='thread',
                                                             temp_directory=str(tmp_path)):
        assert data.read_text(str(text)).take_all(max_rows=10, max_bytes=65536) == [{'text': 'x'}, {'text': 'y'}]
        assert data.read_json(str(array)).take_all(max_rows=10, max_bytes=65536) == [{'k': 1}, {'k': 2}]
        assert data.read_parquet(str(parquet)).take_all(max_rows=10, max_bytes=65536) == table.to_pylist()


# -- suspended generators keep only their decoder state ---------------------

def _suspended_locals(generator, seen=None):
    """Every value bound in a suspended generator chain (including helpers)."""
    import types
    seen = set() if seen is None else seen
    values = []
    pending = [generator]
    while pending:
        item = pending.pop()
        if id(item) in seen or item is None:
            continue
        seen.add(id(item))
        frame = getattr(item, 'gi_frame', None)
        if frame is not None:
            for value in frame.f_locals.values():
                values.append(value)
                if isinstance(value, types.GeneratorType):
                    pending.append(value)
        pending.append(getattr(item, 'gi_yieldfrom', None))
    return values


def _holds_row(values, marker):
    def visit(value, depth=0):
        if depth > 3:
            return False
        if isinstance(value, (str, bytes, bytearray)):
            # The raw/decoded read chunk spans later rows too; it is decoder
            # state already published as buffered_bytes, not the row itself.
            text = value if isinstance(value, str) else value.decode('latin-1')
            return marker in text and marker[:-1] + 'b' not in text
        if isinstance(value, dict):
            return any(visit(v, depth + 1) for v in value.values())
        if isinstance(value, (list, tuple)):
            return any(visit(v, depth + 1) for v in value)
        return False
    return [type(v).__name__ for v in values if visit(v)]


@pytest.mark.parametrize('fmt,name,body,options', [
    ('jsonl', 'r.jsonl', b'{"x":"MARKER-a"}\n{"x":"MARKER-b"}\n', {}),
    ('json', 'r.json', b'[{"x":"MARKER-a"},{"x":"MARKER-b"}]', {'include_paths': True}),
    ('text', 'r.txt', b'MARKER-a\nMARKER-b\n', {}),
    ('records', 'r.jsonl', b'{"x":"MARKER-a"}\nMARKER-bad\n', {'format': 'jsonl'}),
    ('csv', 'r.csv', b'x,y\nMARKER-a,1\nMARKER-b,2\n', {}),
    ('csv', 'n.csv', b'x,y\nMARKER-a,1\nMARKER-b,2\n', {'read_options': pacsv.ReadOptions(block_size=1 << 16)}),
    ('binary_files', 'b.bin', b'MARKER-a', {}),
])
def test_suspended_reader_does_not_retain_the_original_mutable_row(tmp_path, fmt, name, body, options):
    path = tmp_path / name
    path.write_bytes(body)
    reader = _reader(tmp_path, fmt, [path], options)
    record = reader.next_record().record
    assert 'MARKER-a' in json.dumps(__import__('demiflow.execution.contracts.dataflow',
        fromlist=['thaw_record_value']).thaw_record_value(record.inline), default=repr)
    # Only the frozen pending Record (counted by pending_record_bytes) holds it.
    assert _holds_row(_suspended_locals(reader._iter), 'MARKER-a') == []
    if fmt in ('json', 'text'):
        assert reader.buffered_bytes >= len(body)  # The live read chunk is published.
    reader.close()


def test_parquet_suspended_generator_keeps_no_converted_rows(tmp_path):
    path = tmp_path / 'p.parquet'
    pq.write_table(pa.table({'s': ['MARKER-%d' % i for i in range(4)]}), path, row_group_size=2)
    reader = _reader(tmp_path, 'parquet', [path])
    reader.next_record()
    assert _holds_row(_suspended_locals(reader._iter), 'MARKER-0') == []
    assert reader.buffered_bytes > 0
    reader.close()


def test_default_csv_holding_includes_live_header(tmp_path):
    path = tmp_path / 'c.csv'
    path.write_text('h' * 300 + ',b\n1,2\n')
    reader = _reader(tmp_path, 'csv', [path])
    reader.next_record()
    assert reader.buffered_bytes >= reader._stream.raw.workspace_bytes + 300
    reader.close()
    assert reader.buffered_bytes == 0


# -- Parquet footer and row/type bounds -------------------------------------

def test_parquet_dictionary_rle_expansion_is_within_row_type_bound(tmp_path):
    path = tmp_path / 'x.parquet'
    pq.write_table(pa.table({'l': [['v' * 1000] * 5000]}), path, use_dictionary=True, compression='snappy')
    parquet = pq.ParquetFile(path)
    metadata = parquet.metadata
    chunk = metadata.row_group(0).column(0)
    batch = next(parquet.iter_batches(batch_size=1))
    actual = batch.get_total_buffer_size()
    # Compressed+uncompressed chunk sizes understate the decoded row ...
    assert chunk.total_compressed_size + chunk.total_uncompressed_size < actual
    # ... the footer row/type bound does not.
    pages, row = file_formats.parquet_group_bound(metadata, 0, None)
    assert row >= actual


def test_parquet_oversized_footer_rejected_before_metadata_decode(tmp_path, monkeypatch):
    path = tmp_path / 'f.parquet'
    path.write_bytes(b'PAR1' + b'\0' * 64 + (1 << 30).to_bytes(4, 'little') + b'PAR1')
    opened = []
    monkeypatch.setattr(pq, 'ParquetFile', lambda *a, **k: opened.append(1))
    with pytest.raises(DataflowError, match='footer exceeds') as caught:
        list(file_formats.parquet_rows(str(path), columns=None, bounds=make_bounds(), chunk=4096,
                                       on_schema=lambda schema: None, **_hooks()))
    assert caught.value.code == 'BUDGET_EXCEEDED' and opened == []


# -- public SDK under a small grant -----------------------------------------

def test_public_read_parquet_small_grant_rejects_row_group_before_decode(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    path = tmp_path / 'big.parquet'
    pq.write_table(pa.table({'s': ['%06d' % i + 'v' * 2000 for i in range(2000)]}), path,
                   row_group_size=2000, use_dictionary=False, compression='NONE')
    decoded = []
    original = pq.ParquetFile.iter_batches
    monkeypatch.setattr(pq.ParquetFile, 'iter_batches',
                        lambda self, *a, **k: decoded.append(1) or original(self, *a, **k))
    with pytest.raises(DataflowError) as caught:
        with RunContext.start(tmp_path / 'run'), local_execution(workers=1, worker_mode='thread',
                                                                 memory_bytes=16 << 20):
            data.read_parquet(str(path)).map(lambda row: row).take_all(max_rows=10 ** 6, max_bytes=1 << 30)
    assert caught.value.code == 'BUDGET_EXCEEDED' and decoded == []


def test_public_downstream_admissions_include_reader_holding(tmp_path, monkeypatch):
    import threading
    from demiflow.execution.contracts import record_codec
    from demiflow.execution.pipeline.local_kernel import local_execution
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.sources.source_readers import FileReader
    path = tmp_path / 'p.parquet'
    table = pa.table({'s': ['%06d' % i + 'v' * 2000 for i in range(64)]})
    pq.write_table(table, path, row_group_size=32)
    readers, flag, seen = [], threading.local(), []
    original_decode = FileReader._admit_decode
    def decode(self, peak):
        readers.append(self) if self not in readers else None
        flag.on = True
        try:
            return original_decode(self, peak)
        finally:
            flag.on = False
    original_admit = record_codec._admit
    def admit(peak, maximum, *, retained=0):
        if readers and not getattr(flag, 'on', False):
            seen.append((retained, readers[0].retained_bytes))
        return original_admit(peak, maximum, retained=retained)
    monkeypatch.setattr(FileReader, '_admit_decode', decode)
    monkeypatch.setattr(record_codec, '_admit', admit)
    with RunContext.start(tmp_path / 'run'), local_execution(workers=1, worker_mode='thread',
                                                             memory_bytes=64 << 20):
        rows = data.read_parquet(str(path)).map(lambda row: row).take_all(max_rows=100, max_bytes=1 << 30)
    assert rows == table.to_pylist()
    # Other owners' admissions on the same grant include the reader's live
    # decoder/pending holding while it is suspended between rows.
    assert any(held > 0 and retained >= held for retained, held in seen)
