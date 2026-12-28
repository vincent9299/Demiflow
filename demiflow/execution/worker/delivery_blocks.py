"""Bounded ordinary output blocks owned by the original Worker business step."""
import sys
from time import monotonic

from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace, metadata_bytes
from ..contracts.recovery_contract import identity


def _item_metadata(delivery, sequence, release):
    return 80 + metadata_bytes((delivery, sequence)) + (0 if release is None else sys.getsizeof(release))


class DeliveryBlocks:
    def __init__(self, runner, row_limits):
        self.runner = runner
        self.row_limits = row_limits
        self.pending = {}
        self.flushing = None
        from ..kernels.operator import _SpoolHolding
        self._holding = _SpoolHolding(runner.bounds, runner.e._frame_workspace)

    def __bool__(self):
        return bool(self.pending or self.flushing)

    def owns_records(self, records):
        values = tuple(self.pending.values()) + (() if self.flushing is None else (self.flushing,))
        identities = {id(item[0]) for value in values for item in value['items']}
        return all(id(record) in identities for record in records)

    @property
    def retained_bytes(self):
        if not self:
            return 0
        values = tuple(self.pending.values()) + (() if self.flushing is None else (self.flushing,))
        metadata = sys.getsizeof(self.pending)
        for value in values:
            metadata += sys.getsizeof(value) + sys.getsizeof(value['items'])
            metadata += value['metadata_bytes'] + sys.getsizeof(value['metadata_bytes'])
            metadata += sys.getsizeof(value['encoded_bytes'])
        return metadata + self._holding.physical_size

    def pending_usage(self, edge_id, target, route_epoch):
        """Rows and bytes already assigned to this stream but not charged yet."""
        value = self.pending.get((edge_id, target, route_epoch))
        return (len(value['items']), value['encoded_bytes']) if value is not None else (0, 0)

    def append(self, record, *, edge, spec, target, delivery, sequence, release):
        runner = self.runner
        key = (None, None, None) if spec is None else (edge.edge_id, target, spec.route_epoch)
        if sum(len(value['items']) for value in self.pending.values()) >= runner.bounds.max_pending_events:
            self.flush(reason='full')
        value = self.pending.get(key)
        row_limit = (runner.bounds.max_pending_events if spec is None else
            min(spec.credit_rows, runner.bounds.max_pending_events,
                self.row_limits.get(edge.consumer, runner.bounds.max_pending_events)))
        logical_limit = (runner.bounds.max_batch_bytes if spec is None else
                         min(spec.credit_bytes, runner.bounds.max_batch_bytes))
        if value is not None and (len(value['items']) >= row_limit
                or value['encoded_bytes'] + record.encoded_bytes > logical_limit):
            self.flush_key(key)
            value = None
        # Preadmit actual next holding on the same original FrameWorkspace.
        # A full window seals earlier blocks; it never drops an input/result.
        proposed, update = self._holding.prepare(record)
        metadata = _item_metadata(delivery, sequence, release)
        size = self._holding.physical_growth(proposed, update) + metadata + 1024
        try:
            runner._frame_call(admit_workspace, size, runner.bounds)
        except DataflowError as exc:
            if exc.code != 'BUDGET_EXCEEDED':
                raise
            self.flush(reason='full')
            value = None
            # No persistent shell is required for an actually single-row
            # full-window output. Its existing publication stack owns it.
            runner._publish_records((record,), edge=edge, spec=spec, target=target,
                delivery=delivery, first_sequence=sequence, last_sequence=sequence,
                output_releases=(release,))
            return
        # Existing owners may share the body, but this exact output must join
        # the physical index before publication or a producer can release it.
        self._holding.commit(update)
        if value is None:
            opened = monotonic()
            value = dict(edge=edge, spec=spec, target=target, opened=opened, items=[], encoded_bytes=0,
                metadata_bytes=metadata_bytes((None if edge is None else edge.edge_id,
                    None if spec is None else spec.route_epoch, target, opened)))
            self.pending[key] = value
        value['items'].append((record, delivery, sequence, release))
        value['encoded_bytes'] += record.encoded_bytes
        value['metadata_bytes'] += metadata
        if (len(value['items']) >= row_limit
                or value['encoded_bytes'] >= logical_limit):
            self.flush_key(key)

    def wait_timeout(self, maximum):
        if not self.pending:
            return maximum
        due = min(value['opened'] for value in self.pending.values()) + .01
        return min(maximum, max(0., due - monotonic()))

    def flush(self, *, reason, edge_id=None):
        if reason not in ('full', 'latency', 'pause', 'eoi', 'close'):
            raise DataflowError('INVALID_CONTRACT', 'Unknown original block flush boundary')
        now = monotonic()
        for key in tuple(self.pending):
            value = self.pending[key]
            if edge_id is not None and key[0] != edge_id:
                continue
            if reason == 'latency' and now < value['opened'] + .01:
                continue
            self.flush_key(key)

    def flush_key(self, key):
        value = self.pending.pop(key)
        self.flushing = value
        try:
            while value['items']:
                items = value['items']
                count = len(items)
                record = None
                if value['spec'] is not None:
                    credit = self.runner.e._channels.reader_credit(value['spec'].channel_id, value['target'])
                    admitted, payload = 0, 0
                    for record, _, _, _ in items:
                        if admitted >= credit['rows_left'] or payload + record.encoded_bytes > credit['bytes_left']:
                            break
                        admitted += 1
                        payload += record.encoded_bytes
                    # If no whole first record fits, the existing publish wait
                    # services control/consumers. Otherwise seal the actual room.
                    count = admitted or 1
                while True:
                    members = items[:count]
                    # Terminals acquire one original delivery identity and
                    # consecutive route range when the block is published.
                    # They have no per-row edge identity or channel credit.
                    delivery = (None if value['spec'] is None else members[0][1] if count == 1 else
                        identity(['producer-block-v1', [member[1] for member in members]]))
                    try:
                        self.runner._publish_records(tuple(member[0] for member in members),
                            edge=value['edge'], spec=value['spec'], target=value['target'],
                            delivery=delivery, first_sequence=members[0][2],
                            last_sequence=members[-1][2],
                            output_releases=tuple(member[3] for member in members))
                        break
                    except DataflowError as exc:
                        split = exc.context.get('delivery_split_at')
                        if exc.code != 'CAPACITY_PENDING' or type(split) is not int or not 0 < split < count:
                            raise
                        count = split
                for member in members:
                    _, update = self._holding.prepare(member[0], remove=True)
                    self._holding.commit(update, account=False)
                # Handoff may already have removed a callback from the actual
                # items. Subtract their current ownership, not the old copied
                # members still present on this publication stack.
                for index in range(count):
                    current = items[index]
                    value['encoded_bytes'] -= current[0].encoded_bytes
                    value['metadata_bytes'] -= _item_metadata(*current[1:])
                del items[:count]
                # Publication has acquired its own original transport hold.
                del members, member, record, current
                self._holding.account_blocks()
        except BaseException:
            # A failed attempt still owns these actual unpublished results.
            # Its normal close retires them after the business stack exits.
            self.pending[key] = value
            raise
        finally:
            self.flushing = None

    def handed_off(self, callbacks):
        """The original transport now owns these exact physical releases."""
        if self.flushing is None:
            return
        identities = {id(callback) for callback in callbacks}
        items = self.flushing['items']
        for index, (record, delivery, sequence, release) in enumerate(items):
            if release is not None and id(release) in identities:
                self.flushing['metadata_bytes'] -= sys.getsizeof(release)
                items[index] = record, delivery, sequence, None

    def close(self):
        # Called only after the original business/direct invocation has exited.
        releases = [item[3] for value in self.pending.values() for item in value['items']]
        self.pending.clear()
        self.flushing = None
        self._holding.clear()
        for release in releases:
            if release is not None:
                release()
