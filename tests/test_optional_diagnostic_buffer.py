"""Optional timing transport stays bounded and never waits for the consumer."""
import pytest

from demiflow.execution.journal.diagnostic_buffer import DiagnosticBuffer, FIXED_BYTES, SAMPLE, valid_samples


def buffer(slots=2, epoch=1):
    return DiagnosticBuffer(probabilities=(('callback_timing', 1.),),
        capacity_bytes=FIXED_BYTES + 3 * SAMPLE.size * slots,
        assignment_epoch=epoch, occurrence_count=2)


def test_ring_wrap_and_frame_byte_bound_preserve_only_selected_numbers():
    ring = buffer()
    assert ring.should_sample('callback_timing') and not ring.should_sample('request_timing')
    assert ring.offer(0, 'callback_timing', 10, 2, 0, 1)
    assert ring.offer(1, 'callback_timing', 20, 2, 1, 1)
    assert not ring.offer(0, 'callback_timing', 30, 2, 0, 1)
    first = ring.drain(max_bytes=95, assignment_epoch=1)
    assert tuple(SAMPLE.iter_unpack(first)) == ((0, 1, 10, 2, 0, 1),)
    assert ring.offer(0, 'callback_timing', 30, 2, 0, 1)
    tail = ring.drain(max_bytes=192, assignment_epoch=1)
    assert tuple(SAMPLE.iter_unpack(tail)) == ((1, 1, 20, 2, 1, 1), (0, 1, 30, 2, 0, 1))
    assert valid_samples(tail, occurrence_count=2, assignment_epoch=1, categories={1})
    assert len(ring._ring) + len(ring._scratch) + len(tail) + FIXED_BYTES <= ring.capacity_bytes


def test_busy_ring_drops_without_clock_encoding_or_blocking():
    ring = buffer()
    ring._lock.acquire()
    try:
        assert not ring.should_sample('callback_timing')
        assert not ring.offer(0, 'callback_timing', 1, 1, 0, 1)
        assert ring.drain(max_bytes=96, assignment_epoch=1) == b''
    finally:
        ring._lock.release()


def test_epoch_rebind_drops_prior_samples_and_late_callback():
    ring = buffer(epoch=None)
    assert not ring.should_sample('callback_timing')
    assert not ring.offer(0, 'callback_timing', 1, 1, 0, 1)
    assert ring.bind_epoch(1)
    assert ring.offer(0, 'callback_timing', 1, 1, 0, 1)
    assert ring.bind_epoch(2)
    assert not ring.offer(0, 'callback_timing', 1, 1, 0, 1)
    assert ring.drain(max_bytes=96, assignment_epoch=2) == b''
    assert ring.offer(0, 'callback_timing', 2, 1, 0, 2)
    assert ring.drain(max_bytes=96, assignment_epoch=1) == b''
    assert ring.drain(max_bytes=96, assignment_epoch=2) == b''


@pytest.mark.parametrize('values', [(2, 'callback_timing', 0, 1, 0, 1),
    (0, 'callback_timing', 2**64, 1, 0, 1), (0, 'callback_timing', True, 1, 0, 1),
    (0, 'callback_timing', 1, 1, 4, 1), (0, 'request_timing', 1, 1, 0, 1)])
def test_invalid_optional_sample_cannot_change_buffer(values):
    ring = buffer()
    assert not ring.offer(*values)
    assert ring.drain(max_bytes=96, assignment_epoch=1) == b''


def test_close_is_idempotent_and_releases_only_its_own_buffers():
    ring = buffer()
    ring.close()
    ring.close()
    assert not ring.should_sample('callback_timing')
    assert not ring.offer(0, 'callback_timing', 0, 1, 0, 1)
    assert ring.drain(max_bytes=96, assignment_epoch=1) == b''
    assert ring._ring is None and ring._scratch is None


def test_too_small_capacity_is_rejected_before_ring_allocation():
    with pytest.raises(ValueError):
        DiagnosticBuffer(probabilities=(('callback_timing', 1.),), capacity_bytes=FIXED_BYTES,
                         assignment_epoch=1, occurrence_count=1)
