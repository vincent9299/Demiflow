"""One measured image admission preserves the original typed carrier exactly."""
import datetime
from decimal import Decimal

import numpy as np
import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_shuffle_seed import _record


@pytest.mark.parametrize('value', [
    {'state': [None, True, -0.0, 1 << 120, '原始🙂"\\\n', {'repeated': [1, 2]}]},
    {'typed': (b'original', {1, 2}, Decimal('1.2300'), datetime.date(2026, 12, 8))},
    {'array': np.arange(32, dtype='int32').reshape(4, 8)[:, ::2]},
    {'record': _record({'id': 0, 'body': b'original'}, 0, max_bytes=4096)},
    {'ref': ArtifactRef('f' * 64, 1, 'store', 'object', 'application/octet-stream')},
])
def test_single_admission_preserves_original_image_and_full_peak(value):
    maximum, workspace = 1 << 20, 16 << 20
    _, peak = state_codec.measure(value, max_bytes=maximum, workspace_bytes=workspace)
    original_peaks, measured_peaks = [], []
    original = state_codec.dumps(value, max_bytes=maximum, admit=original_peaks.append)
    actual = state_codec.dumps(value, max_bytes=maximum,
        workspace_bytes=workspace, admit=measured_peaks.append)
    assert actual == original
    assert measured_peaks == [peak] and peak >= original_peaks[0]
    assert len(actual) <= state_codec.measured_image_byte_bound(peak)
    # Decode and re-encode through the original reader, including native values.
    assert state_codec.dumps(state_codec.loads(actual, max_bytes=maximum), max_bytes=maximum) == original


def test_measured_image_rejects_before_allocating_the_packed_tree(monkeypatch):
    value = {'state': [None] * 1000}
    maximum = 1 << 20
    _, peak = state_codec.measure(value, max_bytes=maximum, workspace_bytes=maximum)
    def forbidden(*args, **kwargs):
        pytest.fail('Packing began before the complete image was admitted')
    monkeypatch.setattr(state_codec, '_encode_value', forbidden)
    with pytest.raises(DataflowError, match='budget|workspace'):
        state_codec.dumps(value, max_bytes=maximum, workspace_bytes=peak - 1)
    with pytest.raises(DataflowError, match='byte budget'):
        state_codec.dumps(value, max_bytes=64, workspace_bytes=maximum)


def test_workspace_scanner_still_bounds_real_nesting_and_quoted_punctuation():
    from demiflow.execution.contracts.record_codec import _raw_workspace
    raw = b'{"state":"' + b'[{},:]\\"\\\\' * 1000 + b'"}'
    assert _raw_workspace(raw, typed=True, max_depth=1) > len(raw)
    with pytest.raises(DataflowError, match='depth'):
        _raw_workspace(b'[[0]]', typed=True, max_depth=1)
    with pytest.raises(DataflowError, match='structure'):
        _raw_workspace(b'[0,1,2,3]', typed=False, max_depth=1, max_structure=3)


@pytest.mark.parametrize('text', ['[{},:]', 'quoted"[{},:]', 'slashes\\\\"[{},:]'])
@pytest.mark.parametrize('typed', [False, True])
def test_workspace_scan_preserves_structure_after_plain_and_escaped_strings(text, typed):
    import json
    from demiflow.execution.contracts.record_codec import _raw_workspace
    quoted = json.dumps(text).encode()
    # Quoted punctuation consumes no depth, while the adjacent real container
    # must still be scanned after either an ordinary or escaped closing quote.
    assert _raw_workspace(b'[' + quoted + b']', typed=typed, max_depth=1) > len(quoted)
    raw = b'[' + quoted + b',[[0]]]'
    with pytest.raises(DataflowError, match='depth'):
        _raw_workspace(raw, typed=typed, max_depth=2)
    assert _raw_workspace(raw, typed=typed, max_depth=3) > len(raw)


def test_measured_embedded_records_encode_once_per_occurrence(monkeypatch):
    record = _record({'id': 0, 'body': b'original', 'text': '原始🙂"\\\n',
        'array': np.arange(24, dtype='int32').reshape(4, 6)[:, ::2]}, 0, max_bytes=16384)
    other = _record({'id': 1, 'body': b'different'}, 1, max_bytes=4096)
    value = {'batch': [record, other, record], 'nested': ({'pending': other},)}
    maximum, workspace = 1 << 20, 16 << 20
    original = state_codec.dumps(value, max_bytes=maximum)
    _, peak = state_codec.measure(value, max_bytes=maximum, workspace_bytes=workspace)
    encode, calls = state_codec._encode_record_document, []
    def observed(item, **kwargs):
        calls.append(item)
        return encode(item, **kwargs)
    monkeypatch.setattr(state_codec, '_encode_record_document', observed)
    measured = []
    actual = state_codec.dumps(value, max_bytes=maximum,
        workspace_bytes=workspace, admit=measured.append)
    assert [id(item) for item in calls] == [id(record), id(other), id(record), id(other)]
    assert actual == original and measured == [peak]
    assert state_codec.dumps(state_codec.loads(actual, max_bytes=maximum), max_bytes=maximum) == original


def test_embedded_record_rejects_workspace_before_encoding_document(monkeypatch):
    record = _record({'id': 0, 'body': b'x' * 8192}, 0, max_bytes=16384)
    def forbidden(*args, **kwargs):
        pytest.fail('Record document allocated before its full workspace was admitted')
    monkeypatch.setattr(state_codec, '_encode_record_document', forbidden)
    with pytest.raises(DataflowError, match='budget|workspace'):
        state_codec.dumps({'batch': [record]}, max_bytes=1 << 20, workspace_bytes=4096)


def test_embedded_record_exact_workspace_refusal_still_precedes_packing(monkeypatch):
    value = {'batch': [_record({'id': index}, index, max_bytes=4096) for index in range(10)]}
    _, peak = state_codec.measure(value, max_bytes=1 << 20, workspace_bytes=1 << 20)
    def forbidden(*args, **kwargs):
        pytest.fail('Packing began before all original records were admitted')
    monkeypatch.setattr(state_codec, '_encode_value', forbidden)
    with pytest.raises(DataflowError, match='budget|workspace'):
        state_codec.dumps(value, max_bytes=1 << 20, workspace_bytes=peak - 1)
