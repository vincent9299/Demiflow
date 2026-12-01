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


def test_native_owner_bound_covers_descriptors_and_complete_frozen_backing():
    import numpy as np
    from datetime import datetime, timezone
    from demiflow.execution.contracts.buffer_layout import (
        describe_buffer_block, frozen_row_layout_bound, layout_bytes,
    )
    b = bounds()
    samples = [
        {'data': np.arange(4096, dtype=np.int16)[::16]},
        {'data': np.ones((1,) * 32, dtype=np.uint8)},
        {'data': b'x', 'nested': {str(i): [None, '\U0010ffff'] for i in range(200)}},
        {'data': b'x', 'date': datetime(2026, 12, 1, tzinfo=timezone.utc)},
    ]
    for value in samples:
        payload = len(codec._encode_payload(value, max_bytes=b.max_row_bytes))
        record = Record('a' * 64, {'index': 2**63 - 1}, None, value, payload, 0)
        block = describe_buffer_block((record,), bounds=b)
        assert block is not None
        metadata = thaw_json(block.layout['records'][0])
        metadata.pop('value_index')
        limit = frozen_row_layout_bound(payload, record_metadata=metadata,
                                        backing_bytes=payload, bounds=b)
        assert len(layout_bytes(block.layout)) <= limit.encoded_bytes
        assert codec.metadata_bytes(block.layout) <= limit.metadata_bytes
        assert block.resident_bytes <= limit.backing_bytes
    # An arbitrary inherited owner is deliberately not inferred from a tiny
    # projected payload. The query keeps the caller's whole-parent proof.
    limit = frozen_row_layout_bound(64, record_metadata=metadata,
                                    backing_bytes=1024**2, bounds=b)
    assert limit.backing_bytes == 1024**2


def test_passive_metadata_template_never_discounts_repeated_leaf_identity():
    maximum = 2**63 - 1
    reference = {'digest': 'f' * 64, 'size_bytes': maximum}
    template = {'shape': [maximum] * 32, 'strides': [maximum] * 32,
                'references': [reference] * 8}
    # A later decode does not promise the template's shared int/ref objects.
    decoded = json.loads(json.dumps(template))
    from demiflow.execution.contracts.dataflow import _freeze_json
    frozen = _freeze_json(decoded, 'original decoded metadata')
    bound = codec.metadata_structure_bound(template)
    assert codec.metadata_bytes(template) < codec.metadata_bytes(decoded)
    assert codec.metadata_bytes(decoded) <= bound
    assert codec.metadata_bytes(frozen) <= bound


def test_partial_record_image_workspace_covers_real_escaped_arrays_and_encoding_peak():
    import numpy as np
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    policy, original = resolve_runtime_policy({}, {}, provider='local')
    b = bounds()
    frame, body, temporary, _ = _closed_row_sizes(bounds=b, policy=policy)
    records = []
    for index, value in enumerate([{'text': '\\"\n\U0010ffff' * 300},
                                  {'array': np.arange(4096, dtype=np.int16)[::16]},
                                  {'bytes': b'x' * 4096}]):
        payload = len(codec._encode_payload(value, max_bytes=b.max_row_bytes))
        records.append(Record('a' * 64, {'index': index}, None, value, payload, index))
    template = {'batch': [], 'ordinal': 2**63 - 1}
    limit = state_codec.embedded_records_workspace_bound(template, max_bytes=b.max_state_bytes,
        record_count=len(records), record_bytes=frame, record_memory_bytes=body + temporary)
    value = {**template, 'batch': records}
    _, actual = state_codec.measure(value, max_bytes=b.max_state_bytes, workspace_bytes=limit)
    admitted = []
    state_codec.dumps(value, max_bytes=b.max_state_bytes, admit=admitted.append)
    assert actual <= limit and admitted and max(admitted) <= limit
