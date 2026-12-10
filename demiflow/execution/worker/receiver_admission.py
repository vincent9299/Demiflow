"""Admission of original delivery descriptions inside one work's grant.

No body, credit or cursor is owned here. Data stays in the original runner
queue or the driver's original in-flight table. A queued unread description
is revocable until the business stack or checkpoint capture actually takes it.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes
from demiflow.execution.contracts.recovery_contract import identity

SCHEMA = 'demiflow.receiver_admission.v1'


def _signature(command):
    return identity({key: value for key, value in command.items()
        if key not in ('kind', 'work_id', 'assignment_epoch', 'activity_generation')})


class QueuedInput(dict):
    __slots__ = ('queue_bytes', 'signature')

    def __init__(self, command):
        super().__init__(command)
        self.signature = _signature(command)
        # Both slots and the original digest are real retained metadata.
        self.queue_bytes = metadata_bytes(self) + metadata_bytes(self.signature) + 64


def is_reserved(command):
    return type(command) is QueuedInput and command.queue_bytes > 0


class ReceiverAdmission:
    def __init__(self, runner):
        self.runner = runner
        self.revision = 0
        self.wait_generation = None
        self.wait_bytes = None
        self.blocked = {}
        self.completed = {}
        self._retained_bytes = None

    @property
    def retained_bytes(self):
        with self.runner._condition:
            if self._retained_bytes is None:
                self._retained_bytes = metadata_bytes((self.blocked, self.completed))
            return self._retained_bytes

    def _event(self, phase, command=None):
        self.revision += 1
        value = dict(schema=SCHEMA, phase=phase, revision=self.revision)
        if command is not None:
            value.update(delivery_id=command['delivery_id'],
                         producer_partition=command['producer_partition'])
        return value

    def offer(self, command):
        """Caller holds the existing runner condition; return only a receipt."""
        r = self.runner
        current = next((value for value in r._queue
            if value.get('delivery_id') == command['delivery_id']), None)
        active = getattr(r, '_active_command', None)
        if current is None and active is not None and active.get('delivery_id') == command['delivery_id']:
            current = active
        delivery = getattr(r, '_active_delivery', None)
        if (current is None and delivery is not None
                and delivery.command.get('delivery_id') == command['delivery_id']):
            # A checkpoint/control step can temporarily replace active_command
            # while this original business iterator still owns the input.
            # An unknown send retries that input, not a second queue entry.
            current = delivery.command
        previous = self.completed.get((command['edge_id'], command['producer_partition']))
        signature = ((current.signature if type(current) is QueuedInput else _signature(current))
                     if current is not None else
                     previous[1] if previous is not None and previous[0] == command['delivery_id'] else None)
        if signature is not None:
            if signature != command.signature:
                raise DataflowError('FENCED', 'Repeated delivery changed its original receiver description')
            return self._event('queue_accepted', command), False
        stream = command['edge_id'], command['producer_partition']
        blocked = self.blocked.get(stream)
        if (blocked is not None and command['first_route_sequence'] > blocked[0]
                or len(r._queue) >= r.bounds.max_pending_events
                or not r.e._frame_workspace.hold_queue(command.queue_bytes)):
            return self.defer(command), False
        r._queue.append(command)
        r._queue_metadata_bytes += command.queue_bytes
        r._frame_metadata_bytes = None
        if blocked is not None and command['delivery_id'] == blocked[1]:
            self.blocked.pop(stream)
            self._retained_bytes = None
        r._idle_sent = False
        return self._event('queue_accepted', command), True

    def defer(self, command):
        r = self.runner
        stream = command['edge_id'], command['producer_partition']
        frontier = command['first_route_sequence'], command['delivery_id']
        if stream not in self.blocked or frontier[0] < self.blocked[stream][0]:
            self.blocked[stream] = frontier
            self._retained_bytes = None
        generation, _ = r.e._frame_workspace.queue_capacity()
        self.wait_generation = generation
        self.wait_bytes = (command.queue_bytes if self.wait_bytes is None
                           else min(self.wait_bytes, command.queue_bytes))
        return self._event('queue_deferred', command)

    def complete(self, command):
        # The existing ordered stream needs only its latest completed offer.
        # Earlier offers are no longer unknown once the sole driver advances
        # that stream. Their old routing frontier still fences stale replay.
        # A successful direct local input has the same retry identity even
        # though it never acquired a queued-description wrapper.
        self.completed[(command['edge_id'], command['producer_partition'])] = (
            command['delivery_id'], command.signature if type(command) is QueuedInput else _signature(command))
        self._retained_bytes = None

    def capacity(self):
        if self.wait_generation is None:
            return None
        generation, available = self.runner.e._frame_workspace.queue_capacity()
        if generation <= self.wait_generation or available < self.wait_bytes:
            return None
        self.wait_generation = self.wait_bytes = None
        return self._event('receiver_capacity')

    def revoke(self, needed):
        """Retire unread original queue roots from the tail, never a body."""
        r, receipts, released = self.runner, [], 0
        with r._condition:
            batch = getattr(r, '_read_batch', None)
            if batch is not None:
                # read_peer_many is lazy. Keep every actually yielded root,
                # but close its still-unread metadata iterator before returning
                # future descriptors. A roomy native window keeps its batch;
                # this branch runs only for an actual failed codec admission.
                batch[1].close()
                del batch[0][batch[2]:]
                r._read_batch = None
                r._frame_metadata_bytes = None
            protected = {id(value) for value in batch[0]} if batch is not None else set()
            for command in reversed(tuple(r._queue)):
                if (not is_reserved(command) or id(command) in protected
                        or command['delivery_id'] in r._checkpoint_ingress):
                    continue
                size = command.queue_bytes
                r._queue.remove(command)
                r._queue_metadata_bytes -= size
                r._frame_metadata_bytes = None
                receipts.append(self.defer(command))
                command.queue_bytes = 0
                released += size
                # No command/body enters the deferred receipt.
                if released >= needed:
                    break
            command = None
        if released:
            # The tuple traversal and its last local reference have exited.
            r.e._frame_workspace.release_queue(released)
        for receipt in receipts:
            r._send('ack', receipt)
        return bool(released)
