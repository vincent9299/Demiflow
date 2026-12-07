"""Mailbox implementation."""
from __future__ import annotations

import threading
import time
from collections import deque
from typing import Callable, TYPE_CHECKING
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.control_memory import control_completion
from demiflow.execution.contracts.dataflow_codec import wire_digest as _wire_digest, validate_dataflow_record
from demiflow.execution.contracts.dataflow import WorkerEvent, ControlReply
if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import Bounds, ControlReply, WorkerEvent


class _Waiter:
    __slots__ = ("operation_id", "digest", "reply", "done", "error", "asynchronous", "wake")

    def __init__(self, operation_id: str, digest: str):
        self.operation_id = operation_id
        self.digest = digest
        self.reply = None
        self.done = False
        self.error = None
        self.asynchronous = False
        self.wake = None

class ControlMailbox:
    def __init__(self, *, bounds: "Bounds", check_stop: Callable[[], None],
                 on_outbox: Callable[[], None] | None = None):
        self._bounds = bounds
        self._check_stop = check_stop
        self._outbox: deque = deque()
        self._pending: dict[str, _Waiter] = {}
        self._condition = threading.Condition()
        self._closed = False
        self._max = bounds.max_pending_events
        self._on_outbox = on_outbox

    def _room(self, event, *, pending=False):
        # Same finite window, one original slot reserved for actual returns.
        maximum = self._max if control_completion(event.kind, event.payload) else max(1, self._max - 1)
        return len(self._outbox) < maximum and (not pending or len(self._pending) < maximum)

    def _next_index(self):
        # Only closed cleanup/return commands can pass ordinary traffic.
        # The relative order of all business notifications remains unchanged.
        return next((i for i, value in enumerate(self._outbox)
                     if control_completion(value.kind, value.payload)), 0)

    def request(self, event: "WorkerEvent", *, deadline_ms: int) -> "ControlReply":
        self._check_stop()
        digest = _wire_digest(event, "WorkerEvent", self._bounds)
        deadline = time.monotonic() + deadline_ms / 1000.0
        owned = False
        with self._condition:
            if self._closed:
                raise DataflowError("CANCELLED", "control mailbox is closed")
            waiter = self._pending.get(event.operation_id)
            if waiter is not None:
                if waiter.asynchronous:
                    raise DataflowError('FENCED', 'Synchronous RPC cannot take an original asynchronous owner')
                if waiter.digest != digest:
                    raise DataflowError("INVALID_CONTRACT", "operation id reused with a different payload")
            else:
                while not self._room(event, pending=True):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise DataflowError("BUDGET_EXCEEDED", "control mailbox pending ceiling reached")
                    self._condition.wait(remaining)
                    if self._closed:
                        raise DataflowError("CANCELLED", "control mailbox is closed")
                if len(self._pending) >= self._max:
                    raise DataflowError("BUDGET_EXCEEDED", "control mailbox pending ceiling reached")
                waiter = _Waiter(event.operation_id, digest)
                self._pending[event.operation_id] = waiter
                was_empty = not self._outbox
                self._outbox.append(event)
                if was_empty and self._on_outbox is not None:
                    self._on_outbox()
                self._condition.notify_all()
                owned = True
            try:
                while not waiter.done:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise DataflowError("UNKNOWN_EFFECT", "control reply deadline elapsed; remote effect unknown")
                    self._condition.wait(remaining)
                if waiter.error is not None:
                    raise waiter.error
                if waiter.reply is None:
                    raise DataflowError("CANCELLED", "control mailbox closed before a reply arrived")
                return waiter.reply
            finally:
                if owned and self._pending.get(event.operation_id) is waiter:
                    del self._pending[event.operation_id]
                    self._condition.notify_all()

    def begin_request(self, event, *, wake=None):
        """Try one asynchronous RPC in the original outbox and pending window.

        False leaves the request with its original caller. True retains exactly
        one waiter until ``take_reply`` consumes its result or physical mailbox
        cleanup closes it. Reusing an operation ID requires identical bytes.
        """
        if wake is not None and not callable(wake):
            raise DataflowError('INVALID_CONTRACT', 'Asynchronous reply wake must be a local callback')
        self._check_stop()
        digest = _wire_digest(event, 'WorkerEvent', self._bounds)
        with self._condition:
            if self._closed:
                raise DataflowError('CANCELLED', 'control mailbox is closed')
            prior = self._pending.get(event.operation_id)
            if prior is not None:
                if not prior.asynchronous or prior.digest != digest or prior.wake is not wake:
                    raise DataflowError('FENCED', 'Asynchronous RPC changed its original request owner')
                return True
            if not self._room(event, pending=True):
                return False
            waiter = _Waiter(event.operation_id, digest)
            waiter.asynchronous = True
            waiter.wake = wake
            self._pending[event.operation_id] = waiter
            was_empty = not self._outbox
            self._outbox.append(event)
            if was_empty and self._on_outbox is not None:
                self._on_outbox()
            self._condition.notify_all()
            return True

    def take_reply(self, operation_id):
        """Consume one actual asynchronous reply; None means still outstanding."""
        with self._condition:
            waiter = self._pending.get(operation_id)
            if waiter is None or not waiter.asynchronous:
                raise DataflowError('FENCED', 'Reply has no original asynchronous request')
            if not waiter.done:
                return None
            del self._pending[operation_id]
            self._condition.notify_all()
            if waiter.error is not None:
                raise waiter.error
            if waiter.reply is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Asynchronous request ended without its original reply')
            return waiter.reply

    def retire_request(self, event):
        """Drop a stopped asynchronous caller's exact local waiter.

        The caller must first stop its original physical work. This cancels
        no remote operation and supplies no success receipt: an in-flight
        event and its durable effects remain with their original Driver owner.
        Other business and cleanup RPCs keep their waiters and reply paths.
        """
        digest = _wire_digest(event, 'WorkerEvent', self._bounds)
        with self._condition:
            waiter = self._pending.get(event.operation_id)
            if waiter is None or not waiter.asynchronous or waiter.digest != digest:
                raise DataflowError('FENCED', 'Retirement requires the original asynchronous request')
            del self._pending[event.operation_id]
            self._condition.notify_all()

    def _validate_notification(self, event):
        # One-way handoff has no digest consumer. Retain complete byte, shape
        # and resident admission without building an unused encoding/hash.
        if type(event) is not WorkerEvent:
            raise DataflowError('INVALID_CONTRACT', 'Mailbox requires an original frozen WorkerEvent')
        validate_dataflow_record(event, type_name='WorkerEvent', bounds=self._bounds)

    def send(self, event):
        # Notifications share the bounded outbox but never wait for a journal RPC.
        self._validate_notification(event)
        deadline = time.monotonic() + self._bounds.timeout_ms / 1000
        with self._condition:
            while not self._room(event):
                self._check_stop()
                remaining = deadline - time.monotonic()
                if self._closed or remaining <= 0:
                    raise DataflowError("DEADLINE_EXCEEDED", "worker notification backpressure deadline")
                self._condition.wait(min(.05, remaining))
            if self._closed:
                raise DataflowError("CANCELLED", "control mailbox closed")
            was_empty = not self._outbox
            self._outbox.append(event)
            if was_empty and self._on_outbox is not None:
                self._on_outbox()
            self._condition.notify_all()

    def wait_ready(self, *, deadline_ms: int) -> bool:
        """Wait for an existing outbox item without reading or admitting it.

        ``deadline_ms`` is the caller's remaining duration. A readiness hint
        grants no queue/body credit; only the original drain may transfer it.
        Closure wakes the waiter without fabricating an event.
        """
        if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Mailbox wait requires a positive bounded duration')
        with self._condition:
            self._condition.wait_for(lambda: bool(self._outbox) or self._closed, deadline_ms / 1000)
            return bool(self._outbox)

    def drain(self, *, max_events: int, admission=None) -> tuple["WorkerEvent", ...]:
        if max_events < 1:
            raise DataflowError("INVALID_CONTRACT", "drain max_events must be positive")
        limit = min(max_events, self._max)
        with self._condition:
            batch = []
            while self._outbox and len(batch) < limit:
                index = self._next_index()
                event = self._outbox[index]
                if admission is not None and not admission(event):
                    break
                batch.append(event)
                del self._outbox[index]
            self._condition.notify_all()
            return tuple(batch)

    def drain_encoded(self, *, max_events, encode, maximum):
        """Same original outbox, one aggregate bounded carrier byte result."""
        if type(max_events) is not int or max_events < 1 or type(maximum) is not int or maximum < 5:
            raise DataflowError('INVALID_CONTRACT', 'Encoded control drain requires original finite limits')
        with self._condition:
            result, count = bytearray(), 0
            while self._outbox and count < min(max_events, self._max):
                index = self._next_index()
                raw = encode(self._outbox[index])
                if type(raw) is not bytes or len(raw) + 4 > maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'Original event cannot fit its aggregate carrier frame')
                if len(result) + len(raw) + 4 > maximum:
                    break
                result.extend(len(raw).to_bytes(4, 'big'))
                result.extend(raw)
                del self._outbox[index]
                count += 1
            self._condition.notify_all()
            return bytes(result)

    def try_send(self, event):
        """Keep a synchronous control caller out of its own outbox wait.

        False transfers no responsibility: the original bounded sender must
        retain the event's facts and retry from its existing service thread.
        """
        self._validate_notification(event)
        with self._condition:
            if self._closed:
                raise DataflowError('CANCELLED', 'control mailbox closed')
            if not self._room(event):
                return False
            was_empty = not self._outbox
            self._outbox.append(event)
            if was_empty and self._on_outbox is not None:
                self._on_outbox()
            self._condition.notify_all()
            return True

    def take_transport_acks(self, *, max_bytes: int) -> tuple[dict, ...]:
        """Transfer unsent cleanup ACKs through the original close handoff."""
        return self._take_close_events(max_bytes=max_bytes, max_events=self._max,
                                       include_progress=False)['final_transport_acks']

    def take_final_observations(self, *, max_bytes: int, max_events: int) -> dict:
        """Transfer original queued progress and cleanup ACKs to one receipt.

        The IO pump uses the same lock, so an event belongs either to that
        pump or to the receipt. Refusal leaves the whole outbox unchanged.
        This does not create observations or wait for diagnostic samples.
        """
        return self._take_close_events(max_bytes=max_bytes, max_events=max_events,
                                       include_progress=True)

    def _take_close_events(self, *, max_bytes, max_events, include_progress):
        import json
        from demiflow.execution.contracts.dataflow_codec import encode_wire

        if type(max_bytes) is not int:
            raise DataflowError('BUDGET_EXCEEDED', 'Final transport receipt has no metadata room')
        if type(max_events) is not int or max_events < 0:
            raise DataflowError('BUDGET_EXCEEDED', 'Final observations have no event room')
        maximum = min(max_bytes, self._bounds.max_control_bytes)
        with self._condition:
            if self._closed:
                raise DataflowError('UNKNOWN_EFFECT', 'Cleanup mailbox closed before ACK handoff')
            values = {'final_progress': [], 'final_transport_acks': []}
            retained, count = deque(), 0
            size = len(json.dumps(values, separators=(',', ':')).encode()) if include_progress else 2
            for event in self._outbox:
                if include_progress and event.kind == 'progress':
                    target = values['final_progress']
                elif (event.kind == 'ack' and event.payload is not None
                        and event.payload.get('phase') in ('consumer', 'producer_released')):
                    target = values['final_transport_acks']
                else:
                    retained.append(event)
                    continue
                value = json.loads(encode_wire(event, type_name='WorkerEvent', bounds=self._bounds))['payload']
                size += len(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                       ensure_ascii=False).encode()) + bool(target)
                count += 1
                if size > maximum or count > min(max_events, self._max):
                    raise DataflowError('BUDGET_EXCEEDED', 'Final observations exceed close receipt bound')
                target.append(value)
            self._outbox = retained
            self._condition.notify_all()
            return {key: tuple(items) for key, items in values.items()}

    def deliver(self, reply: "ControlReply") -> None:
        if type(reply) is not ControlReply:
            raise DataflowError('INVALID_CONTRACT', 'Mailbox requires an original frozen ControlReply')
        validate_dataflow_record(reply, type_name='ControlReply', bounds=self._bounds)
        wake = None
        with self._condition:
            waiter = self._pending.get(reply.operation_id)
            if waiter is None:
                return
            if waiter.done:
                if waiter.reply is not None and (_wire_digest(waiter.reply, "ControlReply", self._bounds)
                        != _wire_digest(reply, "ControlReply", self._bounds)):
                    raise DataflowError("INVALID_CONTRACT", "conflicting duplicate control reply")
                return
            waiter.reply = reply
            waiter.done = True
            wake = waiter.wake
            self._condition.notify_all()
        if wake is not None:
            wake()

    def cancel_pending(self) -> None:
        """Wake business RPC waits before joining their owner on cancellation.

        A lost reply remains unknown. The port stays open for lifecycle cleanup;
        neither cancellation nor a late reply manufactures an effect receipt.
        """
        wakes = []
        with self._condition:
            for waiter in self._pending.values():
                if not waiter.done:
                    waiter.error = DataflowError('UNKNOWN_EFFECT', 'RPC cancelled; remote effect remains unknown')
                    waiter.done = True
                    if waiter.wake is not None:
                        wakes.append(waiter.wake)
            self._condition.notify_all()
        for wake in wakes:
            wake()

    def close(self) -> None:
        wakes = []
        with self._condition:
            self._closed = True
            for operation_id in list(self._pending):
                waiter = self._pending[operation_id]
                if waiter.done and waiter.reply is not None:
                    del self._pending[operation_id]
                    continue
                if not waiter.done:
                    waiter.error = DataflowError("UNKNOWN_EFFECT", "driver lost; control effect unknown")
                    waiter.done = True
                    if waiter.wake is not None:
                        wakes.append(waiter.wake)
            self._outbox.clear()
            self._condition.notify_all()
        for wake in wakes:
            wake()
