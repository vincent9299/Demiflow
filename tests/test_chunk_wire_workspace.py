"""Measured original wire admission precedes both parse and typed construction."""
import tracemalloc
from unittest.mock import patch

import pytest

from demiflow.execution.contracts import dataflow_codec as codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import codec_workspace_scope
from test_chunk_contract import done
from test_runtime_v3_x import make_bounds


def test_original_wire_rejects_before_json_or_typed_copy_when_workspace_is_missing():
    bounds, value = make_bounds(), done()
    raw = codec.encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    with patch.object(codec.json, 'loads', side_effect=AssertionError('parse before admission')):
        with pytest.raises(DataflowError, match='resident|workspace'):
            codec.decode_wire(raw, type_name='WorkCompletion', bounds=bounds,
                              resident_bytes=len(raw) * 2, retained=len(raw))
    with patch.object(codec, '_construct_payload', side_effect=AssertionError('typed before admission')):
        with pytest.raises(DataflowError, match='resident|workspace'):
            codec.decode_wire(raw, type_name='WorkCompletion', bounds=bounds,
                              resident_bytes=len(raw) * 16, retained=0)


def test_wire_peak_contains_original_raw_text_json_and_frozen_dto():
    bounds, value = make_bounds(), done()
    raw = codec.encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    seen = []
    tracemalloc.start()
    try:
        with codec_workspace_scope(lambda peak, retained, maximum, *, native_basis: seen.append(peak)):
            result = codec.decode_wire(raw, type_name='WorkCompletion', bounds=bounds,
                                      resident_bytes=bounds.max_resident_bytes, retained=8192)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert result == value
    # The bounded decoder now admits intermediate scan windows as well as
    # the original raw and DTO phases. Preserve the measured peak assertion.
    assert len(seen) >= 2 and max(seen) >= peak + len(raw) + 8192


def test_new_inherited_reader_admits_existing_window_and_raw_before_store_read():
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.checkpoint.chunk_inheritance import read
    bounds, value = make_bounds(), done()
    raw = codec.encode_wire(value, type_name='WorkCompletion', bounds=bounds)
    ref = ArtifactRef('a'*64, len(raw), 'run', 'a'*64, 'application/x-demiflow-work-completion-v1')
    def no_read(*args, **kwargs):
        raise AssertionError('original raw was read before its memory admission')
    owner = SimpleNamespace(_last_image=None, _physical=SimpleNamespace(
        bounds=replace(bounds, max_resident_bytes=len(raw))), _store=SimpleNamespace(read=no_read))
    with pytest.raises(DataflowError, match='resident|workspace|resident budget'):
        read(owner, value.work_id, ref, maximum=len(raw), retained=())
