"""Installed live memory streams. Bodies and leases stay in WorkerTransport."""
from dataclasses import dataclass

from ..contracts.dataflow_errors import DataflowError
from ..contracts.transport import validate_control_frame, validate_peer_locator
from ..exchange.delivery_rules import check_prefix
from ..exchange.peer_control import MAX_FRAME


@dataclass
class _Stream:
    grant: str
    route: object
    other: object
    waiting: str | None = None
    capacity: int = 0
    blocked: int = 0
    outstanding: int = 0
    pending: int = 0
    ended: bool = False
    confirmed: bool = False
    last: int | None = None


class PeerDeliveries:
    def __init__(self, transport):
        self.transport = transport
        self.inputs = {}
        self.outputs = {}
        self.readers = {}
        self.tails = {}
        self.waiting = set()

    def bind(self, routes, other, grant, *, sender):
        for route in routes:
            table = self.outputs if sender else self.inputs
            key = route['edge_id'], route['target_partition' if sender else 'producer_partition']
            old = table.setdefault(key, _Stream(grant, route, other))
            if old.grant != grant or old.route != route or old.other != other:
                raise DataflowError('FENCED', 'Live control cannot change its work route')

    def publish(self, payload):
        stream = self.outputs.get((payload['edge_id'], payload['target_partition']))
        if stream is None:
            return False
        if stream.ended:
            raise DataflowError('FENCED', 'Publication follows direct stream end')
        if stream.last is not None and payload['first_route_sequence'] != stream.last + 1:
            raise DataflowError('FENCED', 'Noncontiguous live publication')
        stream.last = payload['last_route_sequence']
        delivery = payload['delivery_id']
        with self.transport._lock:
            entry = self.transport._published[delivery]
            from ..contracts.record_codec import metadata_bytes
            size = metadata_bytes(payload) + 256
            if size > 2 * MAX_FRAME:
                raise DataflowError('BUDGET_EXCEEDED', 'Direct descriptor exceeds reserved workspace')
            entry.rows = payload['block']['row_count']
            entry.stream, entry.description, entry.descriptor_size = stream, payload, size
            self.transport.peer.control.descriptions += size
            stream.outstanding += 1
            stream.pending += 1
            self._offer(stream)
        return True

    def _offer(self, stream):
        # At most one unknown offer per ordered stream. Retry only the
        # earliest revoked/unoffered description in the bounded outbox.
        if stream.waiting or stream.blocked > stream.capacity:
            return
        for delivery, entry in self.transport._published.items():
            if entry.stream is stream and not entry.queued and not entry.admitted:
                stream.waiting = delivery
                self.transport.peer.control.send(stream.grant, entry.description)
                return

    def capacity_waiters(self):
        # Take the snapshot under the same runner condition as capacity().
        # A later deferral, even on the same grant, needs its own wakeup.
        grants, self.waiting = self.waiting, set()
        return grants

    def reply(self, payload):
        phase = payload.get('phase')
        delivery = payload.get('delivery_id')
        stream = self.readers.get(delivery)
        if stream is None:
            return False
        if phase == 'queue_deferred':
            self.waiting.add(stream.grant)
        self.transport.peer.control.send(stream.grant, payload)
        if payload.get('released'):
            self.readers.pop(delivery)
        return True

    def _receipt(self, key, payload):
        phase = payload['phase']
        if phase == 'stream_end':
            tail = payload['tail']
            stream = self.outputs.get((tail['edge_id'], tail['target_partition']))
            if (stream is None or key != stream.grant or not stream.ended
                    or stream.pending or stream.last != tail['last_route_sequence']
                    or any(tail[k] != stream.route[k] for k in ('route_epoch', 'producer_partition'))):
                raise DataflowError('FENCED', 'Unproved downstream stream end')
            stream.confirmed = True
            return
        with self.transport._lock:
            if phase == 'receiver_capacity':
                for stream in self.outputs.values():
                    if key == stream.grant:
                        stream.capacity = max(stream.capacity, payload['revision'])
                        self._offer(stream)
                return
            delivery = payload['delivery_id']
            entry = self.transport._published.get(delivery)
            if (entry is None or entry.stream is None or key != entry.stream.grant
                    or entry.partition != payload['producer_partition']):
                raise DataflowError('FENCED', 'Receipt has no matching direct publication')
            stream = entry.stream
            if phase in ('queue_accepted', 'queue_deferred'):
                if entry.admitted or entry.consumed:
                    raise DataflowError('FENCED', 'Queue decision after consumption')
                if payload['revision'] <= entry.revision:
                    return
                entry.revision = payload['revision']
                entry.queued = phase == 'queue_accepted'
                if not entry.queued:
                    stream.blocked = max(stream.blocked, entry.revision)
                if stream.waiting == delivery:
                    stream.waiting = None
                self._offer(stream)
                return
            if phase != 'consumer' or not entry.queued:
                raise DataflowError('FENCED', 'Direct consumption before queue admission')
            count = entry.rows
            consumed, admitted, released = (payload[k] for k in ('consumed_rows', 'admitted', 'released'))
            check_prefix(entry.consumed, count, entry.admitted, entry.release_requested,
                         consumed, admitted, released)
            if admitted and consumed != count:
                raise DataflowError('FENCED', 'Full demand cannot discard a direct suffix')
            entry.consumed = consumed
            first = admitted and not entry.admitted
            command = dict(delivery_id=delivery, work_id=entry.owner[0], assignment_epoch=entry.owner[1])
        if first:
            self.transport.acknowledge(dict(command, phase='input_admitted'))
            stream.pending -= 1
        if released:
            self.transport.acknowledge(dict(command, phase='release_body'))

    def _receive(self, runner, key, payload, block):
        stream = self.inputs.get((payload['edge_id'], payload['producer_partition']))
        if runner is None:
            raise DataflowError('FENCED', 'Delivery outlived its work')
        work, epoch = runner._work_binding
        if (stream is None or stream.grant != key or stream.ended
                or stream.route['receiver_work_id'] != work.work_id
                or stream.route['receiver_assignment_epoch'] != epoch
                or payload['target_partition'] != runner.partition
                or stream.route['route_epoch'] != payload['route_epoch']
                or block.peer is None or block.block_id != payload['delivery_id']
                or validate_peer_locator(block.peer) != stream.other
                or not block.row_count
                or payload['last_route_sequence'] - payload['first_route_sequence'] + 1 != block.row_count):
            raise DataflowError('FENCED', 'Peer description differs from installed route')
        with runner._condition:
            if self.readers.setdefault(block.block_id, stream) is not stream:
                raise DataflowError('FENCED', 'Direct delivery changed its upstream')
            if len(self.readers) > runner.bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Peer receiver identity window exhausted')
            # Publish queue receipt before business can observe the new head.
            runner._receive_queued_input(dict(payload, kind='data', work_id=work.work_id,
                                               assignment_epoch=epoch))

    def drain(self, runner):
        control = self.transport.peer.control
        for _ in range(64):
            value = control.take()
            if value is None:
                return
            key, payload = value
            if payload is None:
                if (any(s.grant == key and not s.confirmed for s in self.outputs.values())
                        or any(s.grant == key and not s.ended for s in self.inputs.values())
                        or any(s.grant == key for s in self.readers.values())):
                    raise DataflowError('UNKNOWN_EFFECT', 'Live control closed before stream drain')
                continue
            block = validate_control_frame(payload)
            if block is None:
                self._receipt(key, payload)
            else:
                self._receive(runner, key, payload, block)
        self.transport.peer._wake()

    def finish(self, payload):
        key = payload['edge_id'], payload['target_partition']
        stream = self.outputs.get(key)
        if stream is None:
            return False
        if stream.last is not None and stream.last != payload['last_route_sequence']:
            raise DataflowError('FENCED', 'Direct tail changed after publication')
        stream.last = payload['last_route_sequence']
        stream.ended = True
        self.tails[key] = payload
        return True

    def flush_tails(self, runner):
        # Only the business loop emits EOI. A release can follow EOI if an
        # operator retains input views until its finishing callback.
        for key in tuple(self.tails):
            if not self.outputs[key].pending:
                runner._send('eoi', self.tails.pop(key))

    def check_end(self, runner, command):
        edge, producer = command['edge_id'], command['producer_partition']
        stream = self.inputs.get((edge, producer))
        if stream is not None:
            # Restore stores the inclusive frontier as through - 1, even
            # for zero rows. The wire represents that empty prefix as None.
            consumed = runner._memory_frontiers.get(edge, {}).get(producer, -1)
            last = command['last_route_sequence']
            if consumed != (-1 if last is None else last):
                raise DataflowError('FENCED', 'Direct EOF disagrees with consumed prefix')
            stream.ended = True
            tail = {k: command[k] for k in ('edge_id', 'producer_partition', 'target_partition',
                                            'route_epoch', 'last_route_sequence', 'scope')}
            self.transport.peer.control.send(stream.grant, dict(phase='stream_end', tail=tail))

    def drained(self):
        return (not self.tails and not self.readers
                and all(s.ended for s in self.inputs.values())
                and not any(s.outstanding or (s.ended and not s.confirmed)
                            for s in self.outputs.values())
                and not self.transport.peer.control.queued)
