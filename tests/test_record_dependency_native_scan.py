"""Native JSON syntax scans preserve original opaque payload and stream bounds."""
import json
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import record_dependency_stream as scan
from demiflow.execution.contracts.dataflow_errors import DataflowError


def reader(raw, *, resident=1 << 20, depth=64, split=None):
    chunks = (raw,) if split is None else (raw[i:i + split] for i in range(0, len(raw), split))
    return scan._Reader(chunks, maximum=len(raw), resident=resident, depth=depth, reserve=1024)


def test_contiguous_payload_is_opaque_and_keeps_exact_original_token_count(monkeypatch):
    original, calls = scan._OPAQUE_JSON.decode, []
    def observed(raw):
        calls.append(raw)
        return original(raw)
    monkeypatch.setattr(scan, '_OPAQUE_JSON', SimpleNamespace(decode=observed))
    raw = b'{"a":[0,"b"],"x":{}}'
    source = reader(raw)
    assert scan._skip(source) is False
    assert calls == [raw.decode()] and source.tokens == 10
    assert source.position == len(raw) and source.peek() is None


@pytest.mark.parametrize('split,resident', [(None, 4096), (1, 1 << 20), (7, 1 << 20)])
def test_streaming_path_still_handles_small_windows_and_split_payloads(monkeypatch, split, resident):
    def forbidden(raw):
        raise AssertionError('Unadmitted or split container reached native parser')
    monkeypatch.setattr(scan, '_OPAQUE_JSON', SimpleNamespace(decode=forbidden))
    source = reader(b'{"long-key":[1,2,3]}', split=split, resident=resident)
    assert scan._skip(source) is False
    assert source.peek() is None


@pytest.mark.parametrize('capture', [False, True])
@pytest.mark.parametrize('raw', [b'{"x":"\\ud800"}', b'{"x":"\\udc00"}',
                               b'{"x":"\\ud800\\u0000"}', b'{"x":"\xff"}',
                               b'{"x":NaN0}', b'{"x":01}', b'{"x":}', b'{"x":[1,]}'])
def test_native_parser_cannot_accept_invalid_original_json(raw, capture):
    source = reader(raw)
    if capture:
        source.capture, source.capture_limit = bytearray(), len(raw)
    with pytest.raises(DataflowError):
        scan._skip(source)


def test_opaque_numbers_do_not_inherit_python_integer_conversion_limit():
    source = reader(b'{"n":' + b'9' * 5000 + b',"n":-Infinity}')
    assert scan._skip(source) is False
    assert source.peek() is None


def test_fast_path_preserves_depth_line_and_accumulated_token_limits():
    raw = b'{"a":[[0]]}'
    with pytest.raises(DataflowError, match='depth'):
        scan._skip(reader(raw, depth=2))
    source = reader(raw)
    source.line = len(raw) - 1
    with pytest.raises(DataflowError, match='line bound'):
        scan._skip(source)
    source = reader(raw)
    source.tokens = 262142
    with pytest.raises(DataflowError, match='structure'):
        scan._skip(source)


def test_wide_utf8_and_escaped_unicode_remain_valid():
    for ensure_ascii in (False, True):
        raw = json.dumps({'value': '中😀\n\t"\\'}, ensure_ascii=ensure_ascii).encode()
        source = reader(raw)
        assert scan._skip(source) is False
        assert source.peek() is None


def test_line_framing_rejects_raw_newline_inside_container():
    raw = b'{"x":\n[1, 2]}'
    source = reader(raw)
    source.line = len(raw)
    with pytest.raises(DataflowError):
        scan._skip(source)
    source = reader(raw)
    assert scan._skip(source) is False
    assert source.peek() is None


@pytest.mark.parametrize('split', [None, 1, 1024, 4096])
def test_escaped_document_uses_existing_chunk_window_without_changing_bytes(split):
    value = json.dumps({'rows': [{'id': i, 'text': '中😀\n\\"' * 4} for i in range(12)]}, ensure_ascii=False)
    raw = json.dumps(value, ensure_ascii=False).encode()
    assert 1024 < len(raw) < 4096
    source = reader(raw, split=split)
    parts = list(scan._string(source))
    assert b''.join(parts) == value.encode()
    assert source.peek() is None and max(map(len, parts)) <= 4096
    if split is None:
        assert len(parts) == 1


@pytest.mark.parametrize('damage', [b'\\q', b'\\ud800', b'\xff', b'\x00'])
def test_wider_string_checks_corruption_past_old_cutoff(damage):
    source = reader(b'"' + b'x' * 1500 + damage + b'"')
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
        list(scan._string(source))


def test_wider_string_never_borrows_past_original_workspace(monkeypatch):
    raw = json.dumps('"' * 800).encode()
    source = reader(raw, resident=4 * len(raw) + 2048)
    monkeypatch.setattr(scan.json.decoder, 'scanstring',
        lambda *args: pytest.fail('No workspace for a contiguous decoded string'))
    assert b''.join(scan._string(source)) == b'"' * 800


@pytest.mark.parametrize('split', [None, 1, 3])
@pytest.mark.parametrize('value', ['', 'document', '中😀', 'a"b\\c', 'x' * 256])
def test_envelope_keys_keep_original_bytes_and_limits(split, value):
    raw = json.dumps(value, ensure_ascii=False).encode()
    size = len(value.encode())
    source = reader(raw, split=split)
    assert scan._key(source, size) == value
    assert source.position == len(raw) and source.peek() is None and source.tokens == 1
    if size:
        with pytest.raises(DataflowError, match='field exceeds'):
            scan._key(reader(raw, split=split), size - 1)


def test_short_key_keeps_capture_line_and_token_admission():
    raw = b'"record_id"'
    source = reader(raw)
    source.capture, source.capture_limit = bytearray(), len(raw)
    assert scan._key(source, 9) == 'record_id'
    assert source.capture == raw
    for field, value, message in [('line', len(raw) - 1, 'line bound'),
                                  ('tokens', 262144, 'structure'),
                                  ('capture_limit', len(raw) - 1, 'metadata')]:
        source = reader(raw)
        source.capture, source.capture_limit = bytearray(), len(raw)
        setattr(source, field, value)
        with pytest.raises(DataflowError, match=message):
            scan._key(source, 9)


def test_short_key_without_spare_workspace_keeps_streaming_path(monkeypatch):
    raw = b'"record_id"'
    source = reader(raw, resident=2048)
    original, calls = scan._string, []
    def streamed(value):
        calls.append(value)
        yield from original(value)
    monkeypatch.setattr(scan, '_string', streamed)
    assert scan._key(source, 9) == 'record_id' and calls == [source]


@pytest.mark.parametrize('split', [None, 1, 7])
def test_metadata_capture_preserves_original_bytes_and_existing_prefix(split):
    raw = '{ "x": [1e2, NaN, "中😀", {"x":1,"x":2}], "x": -Infinity }'.encode()
    source = reader(raw, split=split)
    prefix = b'prior metadata:'
    source.capture = bytearray(prefix)
    source.capture_limit = len(prefix) + len(raw)
    assert scan._skip(source) is False
    assert source.capture == prefix + raw
    assert source.position == len(raw) and source.peek() is None


@pytest.mark.parametrize('field,value,message', [
    ('capture_limit', 16, 'metadata'), ('line', 10, 'line bound'),
    ('depth', 1, 'depth'), ('tokens', 262144, 'structure'),
])
def test_metadata_capture_refuses_overflow_before_native_parse(monkeypatch, field, value, message):
    raw = b'{"outer":[1,2,3]}'
    source = reader(raw)
    source.capture, source.capture_limit = bytearray(b'prefix'), len(raw) + 6
    setattr(source, field, value)
    def forbidden(raw):
        pytest.fail('Unadmitted metadata reached native parser')
    monkeypatch.setattr(scan, '_OPAQUE_JSON', SimpleNamespace(decode=forbidden))
    with pytest.raises(DataflowError, match=message):
        scan._skip(source)
