"""Move actual gap facts between 11, 13 and the original 08 capture routes."""
import time

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.local_boundary import checkpoint_stream_id
from ..contracts.checkpoint_control import checkpoint_capture_command


class GapHandoff:
    """Retain fixed fragment identities until their actual adoption and release."""
    def __init__(self, capture):
        self.capture = capture
        self.fragments = {}
        self.waiting = set()
        self.closed = {}

    def control_state(self):
        return (tuple((key, value['command'], value['coverage'], value['adoption'],
            value['adopted'], value['released']) for key, value in self.fragments.items()),
            self.waiting, self.closed)

    def _hold(self, value):
        owner = self.capture.execution._control_residency
        if owner is not None:
            owner.reserve_retained(value, copies=4)

    def _remaining(self):
        remaining = int((self.capture.execution._checkpoint_deadline - time.monotonic()) * 1000)
        if remaining <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original gap handoff deadline expired')
        return remaining

    def saver_sets(self, receiver_id, partition, edges):
        c, e = self.capture, self.capture.execution
        result = []
        boundary = c.input_boundaries[receiver_id]
        work = c.cut.work_specs[receiver_id]
        owner = c.cut.work_assignments[receiver_id]
        endpoint = e._endpoints[owner[0]]
        for item in boundary['streams']:
            stream = item['stream']
            if stream['producer_partition'] != partition or not any(s.edge_id == stream['edge_id'] for s in edges):
                continue
            stream_id = checkpoint_stream_id(stream)
            identity = receiver_id, stream_id
            if identity in self.closed:
                result.append(self.closed[identity])
                continue
            required = e._checkpoint.required_gap_coverage(c.cut.cut_id, work_id=receiver_id, stream=stream)
            self._hold((boundary, required))
            coverage = e._exchange.gap_coverage(capture_id=c.registrations[receiver_id].capture_id,
                stream=stream, required=required, bounds=e._bounds)
            from ..exchange.gap_capture import select_gap_coverage
            empty = dict(kind='edge', through_route=0, blocks=[])
            remaining = required
            for old in self.fragments.values():
                if old['identity'] == identity:
                    remaining = select_gap_coverage(remaining, required=remaining,
                        processed=old['coverage'], pending=empty, bounds=e._bounds)
            if remaining['blocks']:
                # The fixed producer frontier already names the complete gap.
                # One original selection covers that range, including blocks
                # still arriving through ordinary transport. Per-delivery
                # captures multiply identical work/cut/saver metadata and can
                # consume the window needed to save their own business cut.
                if len(self.fragments) >= e._bounds.max_pending_events:
                    raise DataflowError('CAPACITY_PENDING', 'Original gap capture window is full')
                binding = dict(edge_id=stream['edge_id'], producer_partition=stream['producer_partition'],
                    target_partition=stream['target_partition'], route_epoch=stream['route_epoch'],
                    downstream_boundary=c.boundary_digests[receiver_id], start_range=thaw_json(remaining))
                self._hold((remaining, binding))
                registration = e._checkpoint.register_capture(c.cut.cut_id,
                    logical_unit=(work.stage_id, work.partition_id), works={receiver_id: work},
                    assignments={receiver_id: owner}, completed={}, material_only=True, gap_binding=binding)
                if registration.native_binding['schema'] != 'demiflow.checkpoint_capture.v2':
                    raise DataflowError('FENCED', 'New gap fragment requires its original range-qualified v2 binding')
                deadline = self._remaining()
                self._hold(registration.native_binding)
                command = checkpoint_capture_command(None, capture_id=registration.capture_id,
                    role='material_only', work_id=receiver_id, assignment_epoch=owner[2],
                    deadline_ms=deadline, gap_binding=binding, native_binding=registration.native_binding,
                    bounds=e._bounds)
                self._hold((remaining, command))
                self.fragments[registration.capture_id] = dict(identity=identity, coverage=remaining,
                    command=command, endpoint=endpoint, delivery_ids=tuple(block['delivery_id'] for block in remaining['blocks']),
                    installed=False, adoption=None, adopted=None, released=False)
                # One new selection per control turn. Registration's temporary
                # validation/encoding copies exit before the next selection;
                # the frozen original command remains in fragments. Retrying
                # preserves its identity and first deadline, never the copies.
                raise DataflowError('CAPACITY_PENDING', 'Original gap selection registered; continue control pumping')
            members = []
            for key, fragment in self.fragments.items():
                if fragment['identity'] != identity:
                    continue
                if not fragment['installed']:
                    endpoint.request_capture(fragment['command'])
                    fragment['installed'] = True
                if fragment['adopted'] is None:
                    if fragment['adoption'] is not None:
                        self._adopt(fragment)
                    else:
                        missing = select_gap_coverage(fragment['coverage'], required=fragment['coverage'],
                            processed=coverage['registered'], pending=empty, bounds=e._bounds)
                        if missing['blocks']:
                            raise DataflowError('CAPACITY_PENDING', 'Gap awaits its original delivery registration')
                        for delivery_id in fragment['delivery_ids']:
                            for target, command in e._exchange.dispatch_registered(delivery_id,
                                    receiver=endpoint, work=work, assignment_epoch=owner[2]):
                                target.send_business(command)
                                target.flush_business()
                if fragment['adopted'] is None:
                    raise DataflowError('CAPACITY_PENDING', 'Original gap awaits saved material and actual adoption')
                adoption = fragment['adoption']
                members.append(dict(capture_id=key, binding_digest=adoption['binding_digest'],
                    gap_digest=adoption['gap_digest']))
            uncovered = coverage['uncovered']
            for fragment in self.fragments.values():
                if fragment['identity'] == identity and fragment['adopted'] is not None:
                    uncovered = select_gap_coverage(uncovered, required=uncovered,
                        processed=fragment['coverage'], pending=empty, bounds=e._bounds)
            if uncovered['blocks']:
                raise DataflowError('CAPACITY_PENDING', 'Original gap material has not arrived')
            value = dict(schema='demiflow.checkpoint_saver_set.v1', stream=thaw_json(stream),
                boundary_digest=c.boundary_digests[receiver_id], members=sorted(members, key=lambda m:m['capture_id']), closed=True)
            e._checkpoint.seal_gap_savers(c.cut.cut_id, work_id=receiver_id, saver_sets=[value])
            self._hold(value)
            self.closed[identity] = value
            result.append(value)
        return sorted(result, key=lambda value: checkpoint_stream_id(value['stream']))

    def _adopt(self, fragment):
        e = self.capture.execution
        deadline = self._remaining()
        try:
            event = fragment['endpoint'].adopt_checkpoint_gap(fragment['adoption'], deadline_ms=deadline)
        except DataflowError as error:
            if error.code not in ('UNKNOWN_EFFECT', 'CAPACITY_PENDING'):
                raise
            return  # Retry the same original adoption; never manufacture its receipt.
        self._hold(event)
        e._checkpoint.observe_gap_adopted(event)
        fragment['adopted'] = event

    def observe(self, event):
        fragment = self.fragments.get(event.payload['capture_id'])
        if fragment is None:
            return False
        e = self.capture.execution
        if event.kind == 'checkpoint_gap_saved':
            command = e._checkpoint.contribute_gap_saved(event)
            if fragment['adoption'] is not None and fragment['adoption'] != command:
                raise DataflowError('FENCED', 'Gap save changed its original adoption')
            self._hold(command)
            fragment['adoption'] = command
            self._adopt(fragment)
        elif event.kind == 'checkpoint_released':
            if fragment['adoption'] is None:
                raise DataflowError('FENCED', 'Gap saver retired before its authenticated save')
            fragment['endpoint'].acknowledge_checkpoint_release(event)
            fragment['released'] = True
        else:
            raise DataflowError('FENCED', 'Material route received a business capture event')
        return True

    @property
    def all_released(self):
        return all(value['released'] and value['adopted'] is not None for value in self.fragments.values())
