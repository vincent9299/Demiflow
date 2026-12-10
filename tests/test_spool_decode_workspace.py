"""Original sort windows cover parse peaks and retained records separately."""
import pytest

from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import raw_workspace
from test_runtime_v3_shuffle_seed import _record


@pytest.mark.parametrize(('value', 'fits_original'), [
    ('x' * 70000, True), ('中🙂' * 17000, False), (b'\x00\xff' * 35000, True),
], ids=['ascii', 'unicode', 'binary'])
def test_original_sort_reader_keeps_wide_payload_and_key(value, fits_original):
    row = {'k': 'z' * 17000, 'i': 0, 'wide': value}
    fragment = state_codec.record_fragment(_record(row, 0, max_bytes=210000), max_bytes=1 << 20)
    maximum = 3 * (2 << 20) // 8
    if not fits_original:
        # Four-byte Unicode parse space must still be admitted. This additional
        # codec case does not redefine the original ASCII sort's 2 MiB grant.
        with pytest.raises(DataflowError, match='reader subwindow'):
            state_codec.spool_fragment_workspace(fragment, maximum)
        maximum = 2 << 20
    assert state_codec.spool_fragment_workspace(fragment, maximum) + 4096 <= maximum
    image = b''.join(state_codec.record_list_chunks((fragment,)))
    state_codec.admit_spool_image(image, maximum)
    restored = state_codec.loads(image, max_bytes=1 << 20)
    assert len(restored) == 1 and dict(restored[0].inline) == row


def test_spool_rejects_outer_peak_before_json_allocation(monkeypatch):
    fragment = state_codec.record_fragment(_record({'wide': 'x' * 70000}, 0, max_bytes=210000), max_bytes=1 << 20)
    def forbidden(*args, **kwargs):
        pytest.fail('outer parse started without its original window')
    monkeypatch.setattr(state_codec.json, 'loads', forbidden)
    with pytest.raises(DataflowError, match='reader subwindow'):
        state_codec.spool_fragment_workspace(fragment, raw_workspace(fragment, typed=False) - 1)


def test_spool_keeps_previous_decoded_record_charged():
    fragments = tuple(state_codec.record_fragment(_record({'wide': 'x' * 70000}, i, max_bytes=210000),
                      max_bytes=1 << 20) for i in range(2))
    maximum = state_codec.spool_fragment_workspace(fragments[0], 1 << 20) + 4096
    state_codec.admit_spool_image(b''.join(state_codec.record_list_chunks(fragments[:1])), maximum)
    with pytest.raises(DataflowError, match='reader subwindow'):
        state_codec.admit_spool_image(b''.join(state_codec.record_list_chunks(fragments)), maximum)


@pytest.mark.parametrize('unicode_text', [False, True])
def test_plain_metadata_workspace_does_not_decode_binary_tag_spellings(monkeypatch, unicode_text):
    from demiflow.execution.contracts import record_codec as frames
    raw = b'{"\\u0074":"bytes","v":"eHh4","text":"' + (
        '原始🙂'.encode() if unicode_text else b'plain\\ntext') + b'"}'
    def forbidden(*args, **kwargs):
        pytest.fail('Plain metadata workspace parsed a binary tag value')
    with monkeypatch.context() as patch:
        patch.setattr(frames.json, 'loads', forbidden)
        plain = frames.raw_workspace(raw, typed=False)
    assert len(raw) < plain <= frames.raw_workspace(raw, typed=True)
