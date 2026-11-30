"""Compare passive checkpoint bounds with original encoded/frozen objects."""
from dataclasses import replace
import json

import pytest

from demiflow.execution.contracts.dataflow import Record, thaw_json
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def bounds():
    _, value = resolve_runtime_policy({}, {}, provider='local')
    return replace(value, max_row_bytes=65536, max_control_bytes=65536,
                   max_resident_bytes=64 * 1024**2)


def test_actual_frame_escaping_and_frozen_structures_fit_passive_bounds():
    import numpy as np
    b = bounds()
    rows = [{'null': None}, {'text': '\\"\n\U0010ffff' * 30}, [None] * 600,
            {str(i): [i, (None,)] for i in range(100)}, frozenset(range(200)),
            {'array': np.arange(4096, dtype=np.int16)[::16]},
            {'bytes': b'\x00' * 4096}]
    total_payload = total_frame = 0
    inner = outer = 0
    for index, row in enumerate(rows):
        size = len(codec._encode_payload(row, max_bytes=b.max_row_bytes))
        record = Record('a' * 64, {'index': 2**63 - 1}, None, row, size, index, None)
        raw = codec.encode_frame(record, b)
        metadata = codec._record_metadata(record)
        encoded = len(json.dumps(thaw_json(metadata), separators=(',', ':'), ensure_ascii=False).encode())
        frame_meta = {'record_id': record.record_id, 'sequence': record.sequence}
        outer = max(outer, len(json.dumps(frame_meta, separators=(',', ':')).encode()))
        inner = max(inner, encoded)
        actual_size, native, tree = codec._typed_shape(record.inline, b.max_row_bytes)
        native_bound, tree_bound = codec.frozen_payload_memory_bound(size)
        assert native <= native_bound and tree <= tree_bound
        assert codec._json_shape(metadata, b.max_control_bytes)[1] <= codec.json_metadata_memory_bound(encoded)
        total_payload += size
        total_frame += len(raw)
    assert total_frame <= codec.frame_storage_bound(len(rows), total_payload, bounds=b,
        metadata_bytes=inner, outer_metadata_bytes=outer)
    # Default metadata bounds remain safe when the caller has no narrower
    # source-position/schema proof; row bytes alone are not a frame bound.
    assert total_frame <= codec.frame_storage_bound(len(rows), total_payload, bounds=b)


def test_frame_bound_rejects_unproved_or_invalid_size_inputs():
    b = bounds()
    assert codec.frame_storage_bound(0, 0, bounds=b) == 0
    for arguments in ({'record_count': 0, 'payload_bytes': 1},
                      {'record_count': True, 'payload_bytes': 1},
                      {'record_count': 1, 'payload_bytes': -1},
                      {'record_count': 1, 'payload_bytes': 1,
                       'metadata_bytes': b.max_control_bytes + 1}):
        with pytest.raises(DataflowError):
            codec.frame_storage_bound(bounds=b, **arguments)
