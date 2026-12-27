"""Physical Worker bookkeeping for original Exchange deliveries.

The Exchange owns bodies and mappings. This bounded table retains only the
original delivery identity, channel credit and optional publication reservation
across work changes. A durable local-window output has no peer key: its original
consumer must still release its actual material view before publication space
returns. This does not delete the durable artifact or release its storage hold.
The table never retains a runner, grants work, or creates a transport service.
"""
from __future__ import annotations

from dataclasses import dataclass
import threading
import weakref

from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate_restored_transport_frontier(frontier, *, outputs, partition, routing):
    """Reject missing D11 continuation evidence before opening user execution."""
    if type(frontier) is not dict:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Worker transport frontier is missing')
    schema = frontier.get('schema')
    if schema not in ('demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5',
                      'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown worker transport frontier version')
    if schema == 'demiflow.worker-frontier.v3':
        if 'transport_tails' in frontier:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Legacy frontier contains unversioned transport fields')
        if frontier.get('durable_deliveries'):
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Legacy pending deliveries lack the D11 block identity; start a new run')
        closed = set(frontier.get('emitted_eoi', ())) | set(frontier.get('closed_outputs', ()))
        for spec in outputs:
            if (partition in spec.producer_partitions and spec.mode != 'finite_sealed'
                    and spec.edge_id not in closed and routing.get(spec.channel_id, 0) > 0):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Legacy partial output lacks each target final routing ordinal; start a new run')
        return
    tails = frontier.get('transport_tails')
    if type(tails) is not dict:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'D11 frontier is missing target routing ordinals')
    specs = {spec.edge_id: spec for spec in outputs
             if partition in spec.producer_partitions and spec.mode != 'finite_sealed'}
    for edge, values in tails.items():
        spec = specs.get(edge)
        if (spec is None or type(values) is not dict or not set(values) <= set(spec.consumer_partitions)
                or any(type(seq) is not int or not 0 <= seq < routing.get(spec.channel_id, 0)
                       for seq in values.values())):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'D11 target frontier differs from sealed routing facts')


@dataclass
class _Published:
    owner: tuple[str, int]
    partition: str
    key: str | None
    lease: object
    channels: object
    notify: object
    payload_digest: str | None = None
    receiver: tuple | None = None
    admitted: bool = False
    released: bool = False
    on_released: object = None
    ack_sending: bool = False
    release_requested: bool = False
    releasing: bool = False
    park_receipt_id: str | None = None
    release_failed: bool = False
    stream: object = None
    description: object = None
    descriptor_size: int = 0
    queued: bool = False
    rows: int = 0
    consumed: int = 0
    revision: int = 0


class _ConsumerRelease:
    """A cumulative ACK; no Record, native owner, runner or work services."""

    def __init__(self, manager, *, owner, delivery, producer_partition, rows):
        self._manager = weakref.ref(manager)
        self.owner, self.delivery = owner, delivery
        self.producer_partition, self.rows = producer_partition, rows
        self.consumed = 0
        self.admitted = self.released = False
        self._lock = threading.Lock()

    def admit(self, consumed):
        self.progress(consumed, admitted=True)

    def progress(self, consumed, *, admitted=False):
        """Report a real prefix; only complete adoption relinquishes credit."""
        with self._lock:
            if (type(consumed) is not int or not self.consumed <= consumed <= self.rows
                    or type(admitted) is not bool or self.admitted and not admitted):
                raise DataflowError('INVALID_CONTRACT', 'Invalid block consumption prefix')
            self.consumed = consumed
            self.admitted = admitted
            payload = self._payload()
            # A release callback must not overtake the first full admission.
            # The peer lane is nonblocking; the Driver mailbox may wait.
            manager = self._manager()
            if manager is not None and getattr(manager, 'direct', None) is not None:
                if manager.direct.reply(payload):
                    return
        self._send(payload)

    def release(self):
        # Called by the instance drain after real mappings/body holds close.
        with self._lock:
            self.released = True
            payload = self._payload() if self.admitted else None
        if payload is not None:
            self._send(payload)

    def _payload(self):
        return {'phase': 'consumer', 'delivery_id': self.delivery,
                'producer_partition': self.producer_partition,
                'consumed_rows': self.consumed, 'admitted': self.admitted,
                'released': self.released and self.admitted}

    def _send(self, payload):
        manager = self._manager()
        if manager is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Physical release owner is unavailable')
        manager.send_ack(self.owner, payload)


class WorkerTransport:
    """The existing per-delivery responsibility, lifted out of a work runner."""

    def __init__(self, executor, peer):
        self._executor = weakref.ref(executor)
        self.peer = peer
        self._maximum = executor._instance_services.bounds.max_pending_events
        self._published = {}
        self._settled = {}
        self.direct = None
        self._lock = threading.RLock()

    @property
    def has_capacity(self):
        with self._lock:
            return (len(self._published) < self._maximum
                    and (self.direct is None or self.peer.control.has_descriptor_room))

    def publish(self, delivery, *, owner, partition, key, lease, channels, notify,
                payload=None, receiver=None, on_released=None):
        from demiflow.execution.contracts.recovery_contract import identity
        with self._lock:
            if delivery in self._published or delivery in self._settled:
                raise DataflowError('INVALID_CONTRACT', 'Delivery body is already registered')
            if len(self._published) >= self._maximum:
                raise DataflowError('CAPACITY_PENDING', 'Physical delivery table is full', retryable=True)
            self._published[delivery] = _Published(owner, partition, key, lease, channels,
                weakref.WeakMethod(notify), None if payload is None else identity(payload), receiver,
                on_released=on_released)

    def authorize_local_delivery(self, command):
        from demiflow.execution.contracts.transport import endpoint_from_document
        from demiflow.execution.contracts.recovery_contract import identity
        with self._lock:
            entry = self._published.get(command['delivery_id'])
            receiver = (endpoint_from_document(command['receiver']).identity,
                        command['receiver_work_id'], command['receiver_assignment_epoch'])
            if (entry is None or entry.owner != (command['producer_work_id'], command['producer_assignment_epoch'])
                    or entry.receiver != receiver or entry.payload_digest != identity(command['payload'])
                    or command['payload']['block']['peer']['key'] != entry.key):
                raise DataflowError('FENCED', 'Local delivery differs from its original physical outbox owner')
            return not entry.admitted

    def capture_published(self, block, *, owner):
        """Borrow a necessary original output without reviving its old work.

        The registered capture supplies the original work/epoch. This bounded
        physical table proves that exact publication before 11 takes a local
        material hold. Neither operation acknowledges or retires the delivery.
        """
        from demiflow.execution.contracts.dataflow import TransferBlock
        with self._lock:
            if type(block) is not TransferBlock or block.peer is None:
                raise DataflowError('INVALID_CONTRACT', 'Publication capture requires its actual live body')
            entry = self._published.get(block.block_id)
            if (entry is None or entry.owner != owner or entry.key != block.peer['key']
                    or entry.released or entry.release_requested or entry.releasing):
                raise DataflowError('FENCED', 'Publication capture differs from its original work owner')
            return self.peer.capture_published(block.peer, row_count=block.row_count,
                                               encoded_bytes=block.encoded_bytes)

    def consumer(self, command, *, owner, rows):
        return _ConsumerRelease(self, owner=owner, delivery=command['delivery_id'],
                                producer_partition=command['producer_partition'], rows=rows)

    def acknowledge(self, command):
        """Only the exact original producer work may relinquish its body."""
        delivery, phase = command.get('delivery_id'), command.get('phase')
        owner = (command.get('work_id'), command.get('assignment_epoch'))
        if (type(owner[0]) is not str or type(owner[1]) is not int
                or phase not in ('input_admitted', 'release_body')):
            raise DataflowError('INVALID_CONTRACT', 'Invalid physical delivery acknowledgement')
        with self._lock:
            entry = self._published.get(delivery)
            if entry is None:
                settled = self._settled.get(delivery)
                if settled is None or settled[:2] != owner or len(settled) != 3:
                    raise DataflowError('FENCED', 'Release does not name an original delivery')
                partition = settled[2]
            else:
                if entry.owner != owner:
                    raise DataflowError('FENCED', 'Release differs from original producer work')
                if entry.park_receipt_id is not None:
                    raise DataflowError('FENCED', 'Custody handoff cannot become consumer admission')
                partition = entry.partition
                if phase == 'input_admitted':
                    if not entry.admitted:
                        if entry.lease is not None:
                            entry.channels.release(entry.lease)
                        entry.admitted = True
                        entry.lease = entry.channels = None
                        notify = entry.notify()
                        entry.notify = lambda: None
                        if entry.stream is not None:
                            self.peer.control.descriptions -= entry.descriptor_size
                            entry.description = None
                            entry.descriptor_size = 0
                    else:
                        return
                elif not entry.admitted:
                    raise DataflowError('INVALID_CONTRACT', 'Body release precedes input admission')
                else:
                    entry.release_requested = True
        if phase == 'input_admitted':
            # Source admission checks transport capacity under the runner
            # condition. Never acquire that condition while holding _lock.
            if entry is not None and notify is not None:
                notify(delivery)
            return
        if entry is None:
            # Its original confirmation has already entered the sole reliable
            # outbox. A duplicate command adds no new physical responsibility.
            self.send_ack(owner, {'phase': 'producer_released', 'delivery_id': delivery,
                'producer_partition': partition}, wait=False)
        elif self._release_physical(entry):
            self._confirm_released(delivery, entry, wait=False)
        executor = self._executor()
        if executor is not None:
            executor._wake_transport()

    def handoff_delivery(self, command):
        """Release an absent reader's original copy after 09 verified 13 custody.

        This does not mark the delivery admitted or consumed. Original channel
        credit and output callbacks retire here; its distinct confirmation
        follows real physical release through the same bounded outbox.
        """
        from ..contracts.operator_park import validate_operator_custody_command
        validate_operator_custody_command(command)
        delivery, receipt = command['delivery_id'], command['park_receipt_id']
        owner = command['work_id'], command['assignment_epoch']
        with self._lock:
            entry = self._published.get(delivery)
            if entry is None:
                settled = self._settled.get(delivery)
                if (settled is None or len(settled) != 5 or settled[:2] != owner
                        or settled[3:] != (receipt, command['payload_digest'])):
                    raise DataflowError('FENCED', 'Custody retry changed its original physical delivery')
                partition = settled[2]
            else:
                if (entry.owner != owner or entry.key is not None or entry.receiver is not None
                        or entry.admitted or entry.payload_digest != command['payload_digest']
                        or entry.park_receipt_id not in (None, receipt)):
                    raise DataflowError('FENCED', 'Custody handoff differs from its absent-reader delivery')
                entry.park_receipt_id = receipt
                if entry.lease is not None:
                    entry.channels.release(entry.lease)
                    entry.lease = entry.channels = None
                entry.notify = lambda: None
                entry.release_requested = True
        if entry is None:
            self.send_ack(owner, dict(phase='producer_handed_off', delivery_id=delivery,
                producer_partition=partition, park_receipt_id=receipt), wait=False)
        elif self._release_physical(entry):
            self._confirm_released(delivery, entry, wait=False)

    def _release_physical(self, entry):
        with self._lock:
            if entry.release_failed:
                raise DataflowError('UNKNOWN_EFFECT', 'Original output release callback did not confirm cleanup')
            if entry.released:
                return True
            if entry.releasing:
                return False
            entry.releasing = True
        try:
            ready = entry.key is None or self.peer.try_release(entry.key)
        except BaseException:
            with self._lock:
                entry.releasing = False
            raise
        with self._lock:
            entry.releasing = False
            if not ready:
                return False
            entry.released = True
            callback, entry.on_released = entry.on_released, None
        if callback is not None:
            try:
                callback()
            except BaseException:
                with self._lock:
                    entry.release_failed = True
                raise
        return True

    def _confirm_released(self, delivery, entry, *, wait):
        with self._lock:
            if self._published.get(delivery) is not entry or entry.ack_sending:
                return
            if not entry.released:
                raise DataflowError('INVALID_CONTRACT', 'Unreleased original output cannot confirm')
            entry.ack_sending = True
        try:
            payload = dict(phase='producer_released', delivery_id=delivery, producer_partition=entry.partition)
            if entry.park_receipt_id is not None:
                payload.update(phase='producer_handed_off', park_receipt_id=entry.park_receipt_id)
            sent = entry.stream is not None or self.send_ack(entry.owner, payload, wait=wait)
        except BaseException:
            with self._lock:
                entry.ack_sending = False
            raise
        with self._lock:
            entry.ack_sending = False
            if not sent:
                return  # Retained in this same bounded original published table.
            self._published.pop(delivery, None)
            if entry.stream is not None:
                entry.stream.outstanding -= 1
            self._settled[delivery] = (*entry.owner, entry.partition)
            if entry.park_receipt_id is not None:
                self._settled[delivery] += (entry.park_receipt_id, entry.payload_digest)
            while len(self._settled) > self._maximum:
                del self._settled[next(iter(self._settled))]

    def drain_confirmations(self):
        """Original instance service sends real releases after controller return."""
        with self._lock:
            pending = tuple((delivery, entry) for delivery, entry in self._published.items()
                            if entry.release_requested)
        for delivery, entry in pending:
            # This is the original service/close thread, never the synchronous
            # controller caller. No transport lock spans a bounded mailbox wait.
            if self._release_physical(entry):
                self._confirm_released(delivery, entry, wait=True)

    def send_ack(self, owner, payload, *, wait=True):
        if self.direct is not None and self.direct.reply(payload):
            return True
        executor = self._executor()
        if executor is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Physical Worker is unavailable')
        from demiflow.execution.contracts.dataflow import WorkerEvent
        from demiflow.execution.contracts.recovery_contract import identity
        ident = executor._identity()
        operation = identity(['transport-ack-v1', ident, owner, payload])
        event = WorkerEvent(schema='demiflow.dataflow_event.v4',
            kind='ack', operation_id=operation, **ident, payload=payload, payload_ref=None,
            work_id=owner[0], assignment_epoch=owner[1])
        if not wait:
            return executor._mailbox.try_send(event)
        executor._mailbox.send(event)
        return True
