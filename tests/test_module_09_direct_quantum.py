"""A direct local acceptance keeps its original receiver handoff, context and lock."""
from contextvars import ContextVar, copy_context
import time

from test_module_09_delivery_quantum import delivery
from test_runtime_v3_b import _events


def original_local_borrow(producer, runner, command):
    peer = producer.worker._runner._peer
    probe = peer.prepare_shared_probe(runner._peer.endpoint, operation_id='c'*64, deadline_ms=1000)
    assert runner._peer.check_shared_probe(peer.endpoint, probe, deadline_ms=1000)
    peer.finish_shared_probe('c'*64, deadline_ms=1000)
    peer.bind_peer(runner._peer.endpoint, shared_allowed=True)
    runner._peer.bind_peer(peer.endpoint, shared_allowed=True)
    return peer.acquire(command['block']['peer']['key'], reader=runner._peer.endpoint,
        deadline_ms=runner.bounds.timeout_ms)


def test_actual_local_borrow_is_accepted_without_draining_all_outputs(tmp_path, monkeypatch):
    with delivery(tmp_path, monkeypatch) as (producer, consumer, command):
        runner = consumer.worker._runner
        # Exercise the existing non-checkpoint direct branch. The same typed
        # route, registered physical peers and original receiver admission stay.
        runner._checkpoint_window = None
        queued = runner._queue[0]
        runner._remove_queued(queued)
        context = ContextVar('direct-receiver-context', default='producer')
        token = context.set('receiver')
        try:
            runner._direct_context = copy_context()
        finally:
            context.reset(token)
        seen, push = [], runner._push_steps
        def forwarding(*args):
            seen.append(context.get())
            yield 1
            seen.append(context.get())
            yield from push(*args)
        monkeypatch.setattr(runner, '_push_steps', forwarding)
        borrowed = original_local_borrow(producer, runner, command)
        assert runner.try_receive_direct(queued, borrowed)
        owner = runner._active_delivery
        assert owner is not None and owner.borrowed is borrowed and seen == ['receiver']
        assert not any(e.kind == 'ack' and e.payload.get('admitted') for e in _events(consumer))
        assert not runner.try_receive_direct(queued, object())
        for _ in range(30):
            if runner._active_delivery is None:
                break
            consumer.worker.step(max_records=1, deadline_ms=50)
        assert runner._active_delivery is None and owner.closed
        assert set(seen) == {'receiver'} and len(seen) == 2*command['block']['row_count']
        assert any(e.kind == 'ack' and e.payload.get('admitted') for e in _events(consumer))


def test_expired_direct_admission_returns_the_unstarted_offer_to_original_fallback(tmp_path, monkeypatch):
    from types import SimpleNamespace as NS
    from demiflow.execution.worker import dataflow_graph_runner as module
    with delivery(tmp_path, monkeypatch) as (producer, consumer, command):
        runner = consumer.worker._runner
        runner._checkpoint_window = None
        queued = runner._queue[0]
        runner._remove_queued(queued)
        runner._direct_context = copy_context()
        clock = [time.monotonic()]
        def now():
            clock[0] += 1  # Expire before entering the original delivery iterator.
            return clock[0]
        monkeypatch.setattr(module, 'time', NS(monotonic=now))
        borrowed = original_local_borrow(producer, runner, command)
        try:
            assert not runner.try_receive_direct(queued, borrowed)
            assert runner._active_delivery is None and not runner._active_input_values
            assert not any(e.kind == 'ack' and e.payload.get('admitted') for e in _events(consumer))
        finally:
            borrowed.close()


def test_close_waits_for_actual_direct_callback_then_closes_its_suspended_handoff(tmp_path, monkeypatch):
    from threading import Event, Thread
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with delivery(tmp_path, monkeypatch) as (producer, consumer, command):
        runner = consumer.worker._runner
        runner._checkpoint_window = None
        queued = runner._queue[0]
        runner._remove_queued(queued)
        runner._direct_context = copy_context()
        entered, leave, exited, closed = Event(), Event(), Event(), Event()
        errors, closing_errors = [], []
        def forwarding(*args):
            entered.set()
            assert leave.wait(2)
            exited.set()
            yield 1
        monkeypatch.setattr(runner, '_push_steps', forwarding)
        borrowed = original_local_borrow(producer, runner, command)
        def receive():
            try:
                runner.try_receive_direct(queued, borrowed)
            except BaseException as error:
                errors.append(error)
        def close():
            try:
                runner.close(deadline=time.monotonic()+2)
            except BaseException as error:
                closing_errors.append(error)
            finally:
                closed.set()
        worker = Thread(target=receive)
        worker.start()
        assert entered.wait(1)
        closer = Thread(target=close)
        closer.start()
        try:
            assert runner.e._cancel_event.wait(1)
            assert not closed.wait(.03) and not exited.is_set()
            assert runner._active_delivery is not None
        finally:
            leave.set()
            worker.join(2)
            closer.join(2)
        assert not worker.is_alive() and not closer.is_alive()
        assert not closing_errors and closed.is_set() and exited.is_set()
        assert runner._active_delivery is None and runner._closed_locally
        assert all(isinstance(error, DataflowError) for error in errors)
