"""Discarded callback errors release real input borrows without cyclic GC."""
import gc
import os
import threading
import time
import traceback
import weakref

import pytest

from demiflow.execution.contracts.dataflow import TransportEndpoint
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_inflight_calls import row


def test_closed_business_iterator_releases_its_compute_capture_without_gc():
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    metadata = {}

    def begin():
        original = row(0)
        reference = weakref.ref(original)
        iterator = calls._business_iterator(0, lambda slot: iter((original,)), metadata=metadata)
        assert next(iterator) is original
        return iterator, reference

    enabled = gc.isenabled()
    gc.disable()
    try:
        iterator, reference = begin()
        assert reference() is not None and 'iterator' in metadata
        iterator.close()
        assert metadata == {} and not calls.business_active
        # GeneratorExit has no error consumer. Its traceback must not form a
        # cycle with the closed wrapper and retain the original input closure.
        assert reference() is None
    finally:
        calls.close(timeout=2)
        if enabled:
            gc.enable()


@pytest.mark.parametrize('controlled', [False, True])
@pytest.mark.parametrize('failure', ['discarded', 'queued', 'delivered'])
def test_real_call_error_keeps_live_input_but_releases_discarded_frames(controlled, failure):
    from test_execution_slots_runtime import slots, OCCURRENCE
    owner, _ = slots()

    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    sender, receiver = PeerBuffers(bounds=bounds), PeerBuffers(bounds=bounds)
    endpoints = [TransportEndpoint(name, None, 'boot-' + name, 'host',
        'pytest-process-' + str(os.getpid()), None,
        ('local_ref', 'local_channel'), ('records',)) for name in ('sender', 'receiver')]
    for peer, endpoint, other in ((sender, endpoints[0], endpoints[1]),
                                  (receiver, endpoints[1], endpoints[0])):
        peer.bind_endpoint(endpoint)
        peer.bind_peer(other, shared_allowed=True)
    released, entered, finish = threading.Event(), threading.Event(), threading.Event()
    calls = ConcurrentCalls(1, check_stop=lambda: None,
        execution_slots=owner if controlled else None, occurrence_id=OCCURRENCE)
    enabled = gc.isenabled()
    gc.disable()
    try:
        original = row(0)
        locator = sender.put((original,), format='records', row_count=1,
            encoded_bytes=original.encoded_bytes, carriers=('local_channel',), deadline_ms=2000)
        borrowed = read_peer(locator, bounds=bounds, receiver=endpoints[1],
            transport=receiver, deadline_ms=2000, on_released=released.set)
        pending = [borrowed.body[0]]
        borrowed.close()
        def failed_callback(value):
            entered.set()
            assert finish.wait(3)
            raise LookupError('original callback failure')
        def compute(slot):
            yield failed_callback(pending.pop())
        calls._launch(0, compute, input=pending[0], scope='a' * 64, emitted=0)
        calls._activate_controlled()
        assert entered.wait(2)
        if failure == 'discarded':
            with pytest.raises(DataflowError, match='invocations did not drain'):
                calls.close(timeout=.01)
            receiver.drain_releases()
            assert not released.is_set() and sender._buffers[locator['key']].sending == 1
        finish.set()
        if failure != 'discarded':
            deadline = time.monotonic() + 2
            while calls.jobs[0][1].empty() and time.monotonic() < deadline:
                time.sleep(.001)
            assert not calls.jobs[0][1].empty()
        if failure == 'delivered':
            with pytest.raises(LookupError, match='original callback failure') as caught:
                list(calls.poll())
            # The actual error consumer still owns its traceback and input.
            assert any(frame.f_code.co_name == 'failed_callback'
                       for frame, _ in traceback.walk_tb(caught.value.__traceback__))
            calls.close(timeout=2)
            receiver.drain_releases()
            assert not released.is_set()
            # This diagnostic consumer clears its error only after the pool's
            # final dispatch frame exits too (the controlled Future is a
            # callback completion signal, not a thread-join receipt).
            calls.pool.shutdown(wait=True)
            traceback.clear_frames(caught.value.__traceback__)
        else:
            calls.close(timeout=2)
        receiver.drain_releases()
        assert released.is_set() and not receiver._borrows
        assert sender._buffers[locator['key']].sending == 0
        sender.release(locator['key'])
    finally:
        finish.set()
        calls.close(timeout=3)
        receiver.close(cancelled=True)
        sender.close(cancelled=True)
        if enabled:
            gc.enable()
