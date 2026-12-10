"""Nonblocking local checkpoint requests on the Worker's existing mailbox."""
from dataclasses import asdict, dataclass, replace
import math
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, worker_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import decode_operator_candidate, operator_candidate_id
from demiflow.execution.contracts.operator_checkpoint_control import (
    CONTROL_SCHEMA, decode_operator_checkpoint_control, decode_operator_checkpoint_reply,
    validate_operator_checkpoint_control,
)
from demiflow.execution.contracts.recovery_contract import identity


@dataclass
class _Request:
    candidate: object
    sequence: int = 0
    phase: str = 'register'
    payload: object = None
    event: object = None
    sent: bool = False
    retry_at: float = 0
    delay: float = .05
    receipt: object = None
    saved_reference: object = None
    deadline: float = 0
    reply_consumed: bool = False


class OperatorCheckpointChannel:
    """Keep one small original request per local candidate, never a save thread.

    The original control pump calls ``poll``. ``make_event`` must use the
    immutable original work binding and accept ``payload``/``operation_id``.
    Confirm polling retries only a saved dependency wait, with bounded backoff;
    it never triggers capture or creates a time-based checkpoint round.
    A None lifetime deadline keeps each RPC bounded by Bounds.timeout_ms.
    """

    def __init__(self, *, mailbox, bounds, work, make_event, deadline, work_wire_bytes=None,
                 on_confirmed=None):
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)
                or deadline <= time.monotonic()):
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint channel requires its finite original deadline')
        self.mailbox, self.bounds, self.work = mailbox, bounds, work
        self.make_event, self.deadline = make_event, deadline
        self.on_confirmed = on_confirmed
        if work_wire_bytes is not None and (type(work_wire_bytes) is not int
                or not 0 < work_wire_bytes <= bounds.max_control_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint work wire needs its sealed finite subwindow')
        wire_bounds = bounds if work_wire_bytes is None else replace(bounds, max_control_bytes=work_wire_bytes)
        self.work_wire = encode_wire(work, type_name='PartitionWork', bounds=wire_bounds).decode()
        self.controller = None
        self.pending = {}

    def bind(self, controller):
        """Bind the same Worker's single Saver controller before scheduling."""
        if self.controller is not None or controller.bounds != self.bounds or controller.deadline != self.deadline:
            raise DataflowError('FENCED', 'Checkpoint channel differs from its original controller')
        self.controller = controller

    def next_wakeup(self):
        """Return the original control pump's next retry or absolute deadline.

        This schedules only existing requests. It never triggers a capture,
        manufactures business progress, or waits inside the physical Saver.
        """
        if not self.pending:
            return None
        due, now = self.deadline, time.monotonic()
        def earlier(value):
            nonlocal due
            due = value if due is None else min(due, value)
        for request in self.pending.values():
            if request.receipt is not None:
                earlier(now + .01)
            elif request.phase == 'waiting':
                earlier(request.retry_at)
            elif request.phase in ('register', 'captured', 'saved', 'confirm'):
                earlier(request.deadline)
                if not request.sent:
                    # Mailbox backpressure retains this same request deadline.
                    earlier(now + .01)
        return due

    def _prepare(self, request, phase, **extra):
        if request.sequence >= 2**63 - 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Local checkpoint request sequence exhausted')
        sequence = request.sequence + 1
        candidate = request.candidate
        payload = dict(schema=CONTROL_SCHEMA, phase=phase, sequence=sequence,
            candidate=thaw_json(candidate), **extra)
        payload['operation_id'] = identity(['operator-checkpoint-request-v1', payload])
        payload = decode_operator_checkpoint_control(payload, bounds=self.bounds)
        origin, unit = candidate['origin'], candidate['unit']
        wire_payload = thaw_json(payload)
        operation = worker_rpc_id(run_id=unit['run_id'], action_id=unit['action_id'],
            attempt=origin['attempt'], fence=origin['fence'], allocation_id=origin['allocation_id'],
            boot_id=origin['boot_id'], work_id=origin['work_id'], assignment_epoch=origin['assignment_epoch'],
            kind='operator_checkpoint', payload=wire_payload)
        event = self.make_event(payload=wire_payload, operation_id=operation)
        # The private immutable request already passed full Bounds and nested
        # work admission above. Only the newly constructed event's original
        # binding remains to be checked; decoding the same request again
        # would allocate and then discard an identical tree.
        validate_operator_checkpoint_control(payload, identity=vars(event))
        request.sequence, request.phase = sequence, phase
        deadline = time.monotonic() + self.bounds.timeout_ms / 1000
        request.deadline = deadline if self.deadline is None else min(deadline, self.deadline)
        request.payload, request.event, request.sent = payload, event, False
        request.reply_consumed = False

    def _take_reply(self, request):
        try:
            reply = self.mailbox.take_reply(request.event.operation_id)
        except DataflowError as error:
            # The original mailbox removes a cancelled asynchronous waiter
            # before reporting its unknown remote effect. Retain that fact so
            # physical cleanup cannot consume the same waiter a second time.
            if error.code == 'UNKNOWN_EFFECT':
                request.reply_consumed = True
                request.phase = 'failed'
            raise
        if reply is not None:
            request.reply_consumed = True
        return reply

    def retire_waiters(self):
        """Retire exact local waiters after the original controller has stopped.

        A reply may still be travelling through the Driver. Removing this
        stopped receiver cannot cancel that remote effect or confirm a version;
        15 retains candidate custody until the actual Worker exit is proved.
        """
        for request in self.pending.values():
            if request.sent and not request.reply_consumed:
                try:
                    reply = self._take_reply(request)
                except DataflowError as error:
                    if error.code != 'UNKNOWN_EFFECT':
                        raise
                else:
                    if reply is None:
                        self.mailbox.retire_request(request.event)
                        request.reply_consumed = True
        self.pending.clear()

    def _send(self, request):
        if time.monotonic() >= request.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Local checkpoint control reached its original deadline')
        if not request.sent:
            if not self.mailbox.begin_request(request.event, wake=self.controller.wake):
                raise DataflowError('CAPACITY_PENDING', 'Original checkpoint mailbox is full', retryable=True)
            request.sent = True

    def register(self, candidate):
        """Enqueue one admission request; a full mailbox retains the same candidate."""
        if self.controller is None:
            raise DataflowError('FENCED', 'Checkpoint channel has no original controller')
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        key = operator_candidate_id(candidate, bounds=self.bounds)
        request = self.pending.get(key)
        if request is None:
            if len(self.pending) >= min(self.bounds.max_nodes, self.bounds.max_pending_events):
                raise DataflowError('CAPACITY_PENDING', 'Original checkpoint channel is full', retryable=True)
            if candidate['origin']['work_id'] != self.work.work_id:
                raise DataflowError('FENCED', 'Checkpoint channel changed its original work')
            request = _Request(candidate)
            self._prepare(request, 'register', work_wire=self.work_wire)
            self.pending[key] = request
        elif request.candidate != candidate or request.phase != 'register':
            raise DataflowError('FENCED', 'Registration changed its original channel phase')
        self._send(request)

    def captured(self, candidate, usage, *, done=False):
        """Queue stopped source grants after immutable local ownership transfers.

        This permits a next grant while saving runs. It refunds no old grant,
        confirms no progress and never waits for the mailbox or disk here.
        """
        key = operator_candidate_id(candidate, bounds=self.bounds)
        request = self.pending.get(key)
        if request is None or request.candidate != candidate or request.phase != 'registered':
            raise DataflowError('FENCED', 'Stopped source grant lacks its original admission')
        self._prepare(request, 'captured', source_window_usage=thaw_json(usage), source_done=done)
        self.controller.wake()

    def saved(self, candidate, reference):
        """Enqueue the typed immutable manifest only after physical save exit."""
        key = operator_candidate_id(candidate, bounds=self.bounds)
        request = self.pending.get(key)
        if request is None or request.candidate != candidate or type(reference) is not ArtifactRef:
            raise DataflowError('FENCED', 'Saved notification lacks its original admitted candidate')
        if request.phase == 'captured':
            if request.saved_reference is not None and request.saved_reference != reference:
                raise DataflowError('FENCED', 'Source save changed its original pending manifest')
            request.saved_reference = reference
            return
        if request.phase == 'registered':
            self._prepare(request, 'saved', manifest_ref=asdict(reference))
        elif request.phase != 'saved' or request.payload['manifest_ref'] != asdict(reference):
            raise DataflowError('FENCED', 'Saved notification changed its original manifest')
        self._send(request)

    def retry_dependency(self, candidate_id):
        """Retry an existing wait after a finishing local producer confirmed.

        This is a scheduling hint within the same Worker. The original Driver
        still checks all exact ranges; no head, capture or receipt is created.
        """
        request = self.pending.get(candidate_id)
        if request is not None and request.phase == 'waiting':
            request.retry_at = 0

    def poll(self):
        """Consume real replies and retry saved dependencies without blocking."""
        changed = False
        for key, request in tuple(self.pending.items()):
            if request.phase in ('registered', 'failed'):
                continue
            if (self.deadline is not None and time.monotonic() >= self.deadline
                    or request.receipt is None and request.phase != 'waiting'
                    and time.monotonic() >= request.deadline):
                raise DataflowError('DEADLINE_EXCEEDED', 'Local checkpoint reply reached its original deadline')
            if request.phase == 'waiting' and time.monotonic() >= request.retry_at:
                self._prepare(request, 'confirm')
            if request.phase == 'waiting':
                continue
            if not request.sent:
                # Registration/saved callbacks retain responsibility until
                # enqueue succeeds. Do not race their local accepted flag.
                if request.phase not in ('captured', 'confirm') and request.saved_reference is None:
                    continue
                try:
                    self._send(request)
                except DataflowError as error:
                    if error.code == 'CAPACITY_PENDING':
                        continue
                    raise
            receipt = request.receipt
            if receipt is None:
                reply = self._take_reply(request)
                if reply is None:
                    continue
                if reply.status != 'ok' or reply.payload_ref is not None:
                    request.phase = 'failed'
                    if reply.status != 'ok' and reply.payload is not None and reply.payload_ref is None:
                        from ..contracts.dataflow_failures import restore_failure
                        raise restore_failure(reply.payload)
                    raise DataflowError(reply.error_code or 'UNKNOWN_EFFECT',
                                        'Original operator checkpoint request was not acknowledged')
                receipt = request.receipt = decode_operator_checkpoint_reply(reply.payload, request.payload, bounds=self.bounds)
            status = receipt['status']
            if status == 'registered':
                if not self.controller.registered(request.candidate):
                    continue
                request.phase = 'registered'
            elif status == 'captured':
                request.phase = 'registered'
            elif status == 'confirmed':
                if not self.controller.confirm(request.candidate):
                    continue
                del self.pending[key]
                if self.on_confirmed is not None:
                    self.on_confirmed(request.candidate)
            else:
                request.phase = 'waiting'
                request.retry_at = time.monotonic() + (request.delay if status == 'waiting' else 0)
                if status == 'waiting':
                    request.delay = min(1.0, request.delay * 2)
            request.event = request.payload = request.receipt = None
            request.sent = False
            if status == 'captured' and request.saved_reference is not None:
                self._prepare(request, 'saved', manifest_ref=asdict(request.saved_reference))
            elif status == 'saved':
                request.saved_reference = None
            changed = True
        return changed
