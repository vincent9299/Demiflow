"""Real peer ownership distinguishes reclaimable outputs from pinned inputs."""
from dataclasses import replace
import gc
import numpy as np
import pytest
from test_d11_transports import bounds, pair, record
from demiflow.execution.contracts.dataflow import describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import read_peer


def test_published_body_waits_for_real_release_without_accepting_a_second_owner(bounds):
    a, b = pair(replace(bounds, max_resident_bytes=2048), shared=True)
    try:
        first = a.put(b'a' * 1300, format='record_frames', row_count=1,
            encoded_bytes=1300, carriers=('local_channel',), deadline_ms=500)
        held = a.retained_bytes
        with pytest.raises(DataflowError) as pending:
            a.put(b'b' * 1300, format='record_frames', row_count=1,
                encoded_bytes=1300, carriers=('local_channel',), deadline_ms=500)
        assert pending.value.code == 'CAPACITY_PENDING' and pending.value.retryable
        assert pending.value.context['transport_publication_pending']
        assert pending.value.context['transport_minimum_bytes'] <= 2048
        assert list(a._buffers) == [first['key']] and a.retained_bytes == held
        a.release(first['key'])
        second = a.put(b'b' * 1300, format='record_frames', row_count=1,
            encoded_bytes=1300, carriers=('local_channel',), deadline_ms=500)
        assert a.retained_bytes == held
        a.release(second['key'])
    finally:
        a.close(); b.close()


def test_pinned_input_and_distinct_output_cannot_wait_for_each_other(bounds):
    a, b = pair(replace(bounds, max_resident_bytes=2048), shared=True)
    borrowed = None
    try:
        first = a.put(b'a' * 1300, format='record_frames', row_count=1,
            encoded_bytes=1300, carriers=('local_channel',), deadline_ms=500)
        borrowed = read_peer(first, bounds=b._bounds, receiver=b.endpoint,
            transport=b, deadline_ms=500, on_released=lambda: None)
        with pytest.raises(DataflowError) as refused:
            b.put(b'b' * 600, format='record_frames', row_count=1,
                encoded_bytes=600, carriers=('local_channel',), deadline_ms=500)
        assert refused.value.code == 'BUDGET_EXCEEDED' and not refused.value.retryable
        assert refused.value.context['transport_minimum_bytes'] > 2048
        assert not b._buffers and b.retained_bytes > 0
        borrowed.close(); borrowed = None; gc.collect()
        assert b.drain_releases() == 1
        a.release(first['key'])
        published = b.put(b'b' * 600, format='record_frames', row_count=1,
            encoded_bytes=600, carriers=('local_channel',), deadline_ms=500)
        b.release(published['key'])
    finally:
        if borrowed is not None: borrowed.close()
        b.close(cancelled=True); a.close(cancelled=True)


def test_forwarded_native_parent_is_counted_once_before_publication(bounds):
    a, b = pair(replace(bounds, max_resident_bytes=8192), shared=True)
    borrowed = None
    try:
        source = record({'array':np.arange(512, dtype=np.int64)})
        native = describe_buffer_block((source,), bounds=a._bounds)
        first = a.put(native, format='buffer_views', row_count=1,
            encoded_bytes=source.encoded_bytes, carriers=('local_channel',), deadline_ms=500)
        borrowed = read_peer(first, bounds=b._bounds, receiver=b.endpoint,
            transport=b, deadline_ms=500, on_released=lambda: None)
        body = borrowed.body
        forwarded = b.put(body, format='buffer_views', row_count=1,
            encoded_bytes=source.encoded_bytes, carriers=('local_channel',), deadline_ms=500)
        assert b.retained_bytes <= 8192
        assert np.frombuffer(body.buffers[-1], dtype=np.int64).tolist() == list(range(512))
        borrowed.close(); borrowed = None; del body; gc.collect()
        assert b.drain_releases() == 0
        assert not a.try_release(first['key'])
        b.release(forwarded['key']); gc.collect()
        assert b.drain_releases() == 1
        assert a.try_release(first['key'])
    finally:
        if borrowed is not None: borrowed.close()
        b.close(cancelled=True); a.close(cancelled=True)
