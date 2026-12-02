"""Driver-process control plane for deliveries. Payloads stay at the peer or store."""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, field

from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.contracts.transport import validate_transfer_payload, transfer_from_document, validate_edge_eoi, validate_terminal_payload, endpoint_from_document


@dataclass(slots=True)
class _Delivery:
    producer: object
    receiver: object
    edge: str | None
    peer: bool = False
    pending_release: bool = False
    payload: dict | None = None
    row_count: int = 1
    consumed_rows: int = 0
    admitted: bool = False
    released: bool = False
    physical_output: bool = False
    chunk_position: tuple | None = None
    domain_retained: bool = False
    producer_work: tuple | None = None
    receiver_work: tuple | None = None
    queue_state: str = 'registered'
    queue_revision: int = 0
    producer_identity: tuple | None = field(init=False)
    receiver_identity: tuple | None = field(init=False)

    def __post_init__(self):
        self.producer_identity = _logical_identity(self.producer, self.producer_work)
        self.receiver_identity = _logical_identity(self.receiver, self.receiver_work)


def _logical_identity(endpoint, work=None):
    if endpoint is None:
        return None
    if type(endpoint) is tuple:  # Neutral controller physical identity.
        return endpoint, None
    identity_value = endpoint.logical_worker_identity
    if work is not None:
        from ..contracts.dataflow import _sha256
        if type(work) is not tuple or len(work) != 2 or type(work[1]) is not int or not 0 < work[1] < 2**63:
            raise DataflowError('FENCED', 'Delivery requires the original work and assignment epoch')
        _sha256(work[0], 'Delivery original work')
        return identity_value[0], work
    if identity_value[1] is None:
        raise DataflowError('FENCED', 'Delivery requires the original active logical work')
    return identity_value


def _ack_command(key, owner, **fields):
    work, epoch = owner[1]
    return dict(kind='ack', delivery_id=key, work_id=work, assignment_epoch=epoch, **fields)


class DeliveryExchange:
    def __init__(self, *, bounds=None):
        self._bounds = bounds
        self._inflight = {}
        self._released_peers = {}
        self._receiver_status = {}
        self._peer_history_limit = bounds.max_pending_events if bounds is not None else 4096
        self._admission_plan = None
        self._admission_lanes = frozenset()
        self._checkpoint_output_works = frozenset()
        self._target_eoi = {}
        self._target_last = {}
        self._pending_eoi = {}
        self._edge_acks = {}
        self._acked = 0
        # Parked payload/proof survives worker retirement. Live endpoints never
        # enter a recovery carrier or substitute for a consumer's cut.
        self._parked = {}
        self._credited = set()
        self._custody_transfers = set()
        self.edge_eoi = set()
        self._output_stops = set()
        self.satisfied_inputs = set()  # Actual cut frontier proofs, not immediate events.
        self._satisfied_consumers = {}  # Immediate authenticated events, including internal edges.
        self._finite_completions = {}
        self._finite_acks = {}
        self._finished_input_ports = set()  # Projection of original cut frontiers only.
        self.finite_seals = {}

    @staticmethod
    def _lane(payload):
        if payload is None:
            return None
        if payload.get('edge_id') is None:
            return ('terminal', payload['producer_partition'])
        return ('edge', payload['edge_id'], payload['producer_partition'], payload['target_partition'])

    def _live_lanes(self):
        return ({self._lane(entry.payload) for entry in self._inflight.values() if entry.payload is not None}
                | {self._lane(entry['payload']) for entry in self._parked.values()})

    def bind_admission(self, physical, graph, active_works, *, checkpoint_work_ids=()):
        """Reserve minimum downstream progress inside the original joint window.

        03 calls this with its actually admitted works before starting business
        execution. Only simultaneously active sealed streams are reserved; old
        physical responsibilities remain represented by the original live table.
        This is metadata admission, not a scheduler, body grant or second ledger.
        """
        from collections.abc import Mapping
        from dataclasses import fields
        from ..contracts.dataflow import PhysicalDataflow, DataflowGraph, PartitionWork
        from ..contracts.dataflow_codec import compute_whole_work_id
        if (type(physical) is not PhysicalDataflow or type(graph) is not DataflowGraph
                or graph.dag_id != physical.dag_id or self._bounds is None
                or any(getattr(self._bounds, field.name) > getattr(physical.bounds, field.name)
                       for field in fields(physical.bounds))):
            raise DataflowError('FENCED', 'Delivery admission requires its original sealed plan and bounds')
        if self._admission_plan is not None and self._admission_plan != (physical.plan_id, graph.action_id):
            raise DataflowError('FENCED', 'Delivery admission cannot change the original action plan')
        works = tuple(active_works.values()) if isinstance(active_works, Mapping) else tuple(active_works)
        if len(works) > self._bounds.max_partitions:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Active delivery works exceed the sealed partition bound')
        stages = {stage.stage_id: stage for stage in physical.stages}
        by_partition, lanes = {}, set()
        for work in works:
            if type(work) is not PartitionWork:
                raise DataflowError('INVALID_CONTRACT', 'Delivery admission needs original PartitionWork values')
            stage = stages.get(work.stage_id)
            if (stage is None or work.partition_id not in stage.partitions or work.partition_id in by_partition
                    or work.chunk is None and work.work_id != compute_whole_work_id(graph.action_id,
                        physical.plan_revision, work.stage_id, work.partition_id)):
                raise DataflowError('FENCED', 'Delivery work differs from its original sealed stage')
            if work.chunk is not None:
                from ..contracts.chunk_work import validate_chunk_work
                validate_chunk_work(work, action_id=graph.action_id, plan_revision=physical.plan_revision,
                    stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies)
            by_partition[work.partition_id] = stage
            if set(stage.occurrences) & set(graph.terminals):
                lanes.add(('terminal', work.partition_id))
        edges = {edge.edge_id: edge for edge in graph.edges}
        for spec in physical.exchanges:
            edge = edges.get(spec.edge_id)
            if edge is None or spec.mode == 'finite_sealed':
                continue
            if spec.routing == 'forward' and len(spec.producer_partitions) != len(spec.consumer_partitions):
                raise DataflowError('INVALID_CONTRACT', 'Forward delivery admission requires original ordinal pairs')
            for index, producer in enumerate(spec.producer_partitions):
                if producer not in by_partition or edge.producer not in by_partition[producer].occurrences:
                    continue
                targets = (spec.consumer_partitions[index],) if spec.routing == 'forward' else spec.consumer_partitions
                for consumer in targets:
                    if consumer in by_partition and edge.consumer in by_partition[consumer].occurrences:
                        lanes.add(('edge', spec.edge_id, producer, consumer))
        if len(lanes) > self._peer_history_limit:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Simultaneous delivery streams exceed the original progress window')
        if 512 * len(lanes) > self._bounds.max_state_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Simultaneous delivery descriptors exceed the original metadata window')
        if len(lanes | self._live_lanes()) > self._peer_history_limit:
            raise DataflowError('CAPACITY_PENDING', 'Old physical deliveries still own the next cohort window', retryable=True)
        proved = frozenset(checkpoint_work_ids)
        if (not proved <= {work.work_id for work in works}
                or proved and not physical.checkpoint_storage_bytes):
            raise DataflowError('FENCED', 'Checkpoint delivery ownership lacks original admitted work proof')
        self._admission_plan = physical.plan_id, graph.action_id
        self._admission_lanes = frozenset(lanes)
        self._checkpoint_output_works = proved
        self._trim_recent()

    def _trim_recent(self):
        live_receivers = {entry.receiver_identity for entry in self._inflight.values()}
        self._receiver_status = {key: value for key, value in self._receiver_status.items()
                                 if key in live_receivers}
        # Completed summaries share the same distinct-delivery budget. Evicting
        # an old summary never retires an active body or fabricates an ACK.
        while len(self._inflight.keys() | self._parked.keys() | self._released_peers.keys()) > self._peer_history_limit:
            if not self._released_peers:
                break
            self._released_peers.pop(next(iter(self._released_peers)))

    @staticmethod
    def _delivery_metadata(key, entry):
        return len(document([key, dict(producer=entry.producer_identity, receiver=entry.receiver_identity,
            edge=entry.edge, peer=entry.peer, payload=entry.payload, row_count=entry.row_count,
            consumed_rows=entry.row_count, admitted=False, released=False, pending_release=False,
            physical_output=entry.physical_output, chunk_position=entry.chunk_position,
            domain_retained=entry.domain_retained, queue_state=entry.queue_state,
            queue_revision=entry.queue_revision)]))

    def _admit_delivery(self, payload, *, producer, receiver, edge, rows, peer,
                        producer_work=None, receiver_work=None, chunk_position=None):
        lane = self._lane(payload)
        live = self._inflight.keys() | self._parked.keys()
        occupied = self._live_lanes()
        reserved = self._admission_lanes | occupied
        missing_others = len(reserved - occupied - {lane})
        if len(live) + 1 + missing_others > self._peer_history_limit:
            raise DataflowError('CAPACITY_PENDING', 'Original delivery window preserves downstream progress', retryable=True)
        # The immutable payload is also bounded by the existing control state
        # ceiling. No per-stream copy of the run budget is added.
        if self._bounds is not None:
            candidate = _Delivery(producer, receiver, edge, peer, payload=dict(payload), row_count=rows,
                producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position)
            amount = self._delivery_metadata(payload['delivery_id'], candidate)
            minimum = self._bounds.max_state_bytes // max(1, len(reserved))
            if amount > minimum:
                raise DataflowError('BUDGET_EXCEEDED', 'One delivery descriptor exceeds its guaranteed progress space')
            resident = sum(self._delivery_metadata(key, entry) for key, entry in self._inflight.items())
            resident += sum(len(document([key, entry])) for key, entry in self._parked.items())
            if resident + amount + minimum * missing_others > self._bounds.max_state_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Original delivery metadata window is full', retryable=True)
            while self._released_peers and resident + amount + sum(
                    len(document([key, value])) for key, value in self._released_peers.items()) > self._bounds.max_state_bytes:
                self._released_peers.pop(next(iter(self._released_peers)))
        while len(live | self._released_peers.keys()) + 1 > self._peer_history_limit:
            if not self._released_peers:
                break
            self._released_peers.pop(next(iter(self._released_peers)))

    def _require_new(self, key):
        if key in self._inflight or key in self._parked or key in self._released_peers:
            raise DataflowError("INVALID_CONTRACT", "duplicate in-flight delivery")

    def terminal(self, key, producer, *, payload, work_id, assignment_epoch, receiver):
        self._require_new(key)
        block = validate_terminal_payload(payload)
        if block is not None and block.peer is not None and endpoint_from_document(block.peer['producer']) != getattr(producer, '_transport_endpoint', None):
            raise DataflowError('FENCED', 'terminal peer differs from observed original producer')
        if key != payload['delivery_id'] or _logical_identity(producer)[1] != (work_id, assignment_epoch):
            raise DataflowError('FENCED', 'terminal differs from original producer work')
        if type(receiver) is not tuple or len(receiver) != 4 or receiver[0] != 'controller':
            raise DataflowError('INVALID_CONTRACT', 'terminal requires observed controller reader')
        rows = block.row_count if block is not None else payload['rows']
        first = payload['first_route_sequence'] if block is not None else payload['sequence']
        last = payload['last_route_sequence'] if block is not None else first + rows - 1
        tail_key = ('terminal', work_id, payload['producer_partition'])
        previous = self._target_last.get(tail_key)
        if rows and previous is not None and first <= previous:
            raise DataflowError('FENCED', 'terminal repeats an already observed original output range')
        self._admit_delivery(payload, producer=producer, receiver=receiver, edge='terminal',
            rows=rows, peer=block is not None and block.peer is not None)
        self._inflight[key] = _Delivery(producer, receiver, 'terminal', block is not None and block.peer is not None,
            payload=dict(payload), row_count=rows)
        if rows:
            self._target_last[tail_key] = last

    def route(self, payload, spec, producer, by_partition, *, parking, bounds, dispatch=True,
              producer_work=None, receiver_work=None, chunk_position=None):
        """Register the original delivery before dispatching its input.

        A chunk registers already authenticated producer and reserved receiver
        bindings before assign_work. These small facts survive logical reuse;
        the existing physical endpoints and body table remain the owners.
        """
        key = payload['delivery_id']
        self._require_new(key)
        block = validate_transfer_payload(payload)
        if block.peer is not None and endpoint_from_document(block.peer['producer']) != getattr(producer, '_transport_endpoint', None):
            raise DataflowError('FENCED', 'block peer differs from observed original producer')
        if (spec is None or payload['producer_partition'] not in spec.producer_partitions
                or payload['target_partition'] not in spec.consumer_partitions
                or payload['edge_id'] != spec.edge_id or payload['route_epoch'] != spec.route_epoch):
            raise DataflowError('FENCED', 'delivery is outside physical channel membership')
        self._peer_history_limit = bounds.max_pending_events
        target = by_partition.get(payload['target_partition'])
        if chunk_position is not None:
            from ..contracts.dataflow import _sha256
            if (dispatch or parking or target is None or spec.mode != 'memory_incremental'
                    or type(chunk_position) is not tuple or len(chunk_position) != 3
                    or chunk_position[0] != getattr(spec, 'chunk_domain_id', None)
                    or any(type(n) is not int or not 0 <= n < 2**63 for n in chunk_position[1:])
                    or producer_work is None or receiver_work is None
                    or target.logical_worker_identity[1] not in (None, receiver_work)):
                raise DataflowError('FENCED', 'Chunk route differs from its original reserved binding')
            _sha256(chunk_position[0], 'Delivery chunk domain')
        elif producer_work is not None or receiver_work is not None:
            raise DataflowError('FENCED', 'Ordinary delivery cannot replace its live logical binding')
        self._admit_delivery(payload, producer=producer if target is not None else None,
            receiver=target, edge=spec.edge_id, rows=block.row_count, peer=block.peer is not None,
            producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position)
        output = (spec.edge_id, payload['producer_partition'])
        tail_key = (*output, payload['target_partition'])
        if chunk_position is not None:
            # Each full output is one original work-local range, not a new
            # whole-stream sequence. Its tail lives exactly as long as its body.
            tail_key = ('chunk', key)
        if tail_key in self._target_eoi or output in self._output_stops:
            raise DataflowError('FENCED', 'delivery follows the original target tail')
        previous_tail = self._target_last.get(tail_key)
        if previous_tail is not None and (payload['first_route_sequence'] is None or payload['first_route_sequence'] <= previous_tail):
            raise DataflowError('FENCED', 'target block repeats or precedes its original route tail')
        if parking and spec.mode == 'durable_incremental':
            if block.artifact is None:
                raise DataflowError('INVALID_CONTRACT', 'only durable blocks can transfer to absent stage')
            if len(self._parked) >= bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'parked delivery window exceeds event budget')
            entry = dict(payload=dict(payload), consumed=False, producer_cut=None, consumer_cut=None)
            self._parked[key] = entry
            try: document(self._parked, bounds.max_state_bytes)
            except Exception:
                del self._parked[key]
                raise
        elif target is None:
            raise DataflowError('INVALID_CONTRACT', 'streaming consumer absent without durable park owner')
        if spec.mode == 'memory_incremental' and block.peer is None:
            raise DataflowError('INVALID_CONTRACT', 'live memory edge cannot silently persist its body')
        if spec.mode != 'memory_incremental' and block.peer is not None:
            raise DataflowError('INVALID_CONTRACT', 'durable edge cannot retain a live peer')
        self._peer_history_limit = bounds.max_pending_events
        # Chunk work consumes its authenticated input_refs directly. It still
        # owes the same consumption/physical release, but never a queue offer.
        entry = _Delivery(producer if target is not None else None, target, spec.edge_id,
            block.peer is not None, payload=dict(payload), row_count=block.row_count,
            producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position,
            domain_retained=chunk_position is not None,
            queue_state='direct' if chunk_position is not None else 'registered')
        # A proved local window retains actual durable output independently of
        # its channel credit, using the same original physical delivery table.
        # Ordinary parked material and its committed custody are unchanged.
        entry.physical_output = (block.artifact is not None and target is not None
            and not parking and entry.producer_identity[1][0] in self._checkpoint_output_works)
        self._inflight[key] = entry
        self._target_last[tail_key] = payload['last_route_sequence']
        if target is not None and dispatch:
            for actual, command in self._dispatch_receiver(entry.receiver_identity):
                actual.send_business(command)
        return target

    def _dispatch_receiver(self, receiver_identity):
        """One unknown queue handoff; accepted queued inputs remain concurrent.

        This is ordering of the original one-way control offer, not a limit
        on outstanding business inputs, native prefetch or connection credit.
        """
        if receiver_identity is None:
            return ()
        entries = [entry for entry in self._inflight.values()
                   if entry.receiver_identity == receiver_identity and entry.payload is not None
                   and entry.edge not in (None, 'terminal') and not entry.admitted
                   and entry.queue_state != 'direct']
        capacity, blocked = self._receiver_status.get(receiver_identity, (0, 0))
        if blocked > capacity or any(entry.queue_state == 'sent' for entry in entries):
            return ()
        for entry in entries:
            if entry.queue_state not in ('registered', 'deferred'):
                continue
            entry.queue_state = 'sent'
            work, epoch = receiver_identity[1]
            return ((entry.receiver, dict(entry.payload, kind='data',
                       work_id=work, assignment_epoch=epoch)),)
        return ()

    def prepare_local_delivery(self, key):
        """The same offer ordering also applies to the original direct path."""
        entry = self._inflight[key]
        ready = self._dispatch_receiver(entry.receiver_identity)
        if not ready:
            return False
        target, command = ready[0]
        if command['delivery_id'] == key:
            return True
        target.send_business(command)
        return False

    def receive_admission(self, payload, receiver, *, work_id, assignment_epoch):
        from ..contracts.transport import validate_transport_ack
        validate_transport_ack(payload)
        owner = (receiver.logical_worker_identity[0], (work_id, assignment_epoch))
        phase, revision = payload['phase'], payload['revision']
        capacity, blocked = self._receiver_status.get(owner, (0, 0))
        if phase == 'receiver_capacity':
            if not any(entry.receiver_identity == owner and entry.queue_state != 'direct'
                       for entry in self._inflight.values()):
                return ()  # Its already retired original work owns no retry.
            self._receiver_status[owner] = max(capacity, revision), blocked
        else:
            key = payload['delivery_id']
            entry = self._inflight.get(key)
            if entry is None:
                previous = self._released_peers.get(key)
                if (previous is not None and previous[1] == owner
                        and previous[2] == payload['producer_partition']):
                    return ()
                raise DataflowError('FENCED', 'Receiver offer has no original delivery')
            if (entry.receiver_identity != owner or entry.receiver is not receiver
                    or entry.payload['producer_partition'] != payload['producer_partition']):
                raise DataflowError('FENCED', 'Receiver offer differs from its original physical/work binding')
            if entry.queue_state == 'direct':
                raise DataflowError('FENCED', 'Direct chunk input never entered receiver queue admission')
            if revision <= entry.queue_revision:
                return ()
            entry.queue_revision = revision
            if phase == 'queue_accepted':
                entry.queue_state = 'accepted'
            elif phase == 'queue_deferred':
                if entry.admitted or entry.consumed_rows:
                    raise DataflowError('INVALID_CONTRACT', 'An adopted input cannot return to queue admission')
                entry.queue_state = 'deferred'
                self._receiver_status[owner] = capacity, max(blocked, revision)
            else:
                raise DataflowError('INVALID_CONTRACT', 'Unknown receiver admission phase')
        return self._dispatch_receiver(owner)

    def deliver_finite(self, spec, seal, by_partition):
        for partition in spec.consumer_partitions:
            target = by_partition.get(partition)
            key = identity([seal.digest, partition, 'scope-delivery'])
            if target is None or key in self._inflight:
                continue
            receiver = target.logical_worker_identity
            if receiver[1] is None or self._finite_acks.get(key) == receiver:
                continue
            self._inflight[key] = _Delivery(None, target, None)
            target.send_business({'kind': 'finite_input', 'edge_id': spec.edge_id,
                                  'seal_ref': asdict(seal), 'delivery_id': key})
            yield target

    @staticmethod
    def _matches(endpoint, saved, work_id, assignment_epoch):
        if endpoint is None:
            return saved is None and work_id is None and assignment_epoch is None
        if type(endpoint) is tuple:
            return saved == (endpoint, None) and work_id is None and assignment_epoch is None
        # The RPC owner already authenticated the event's original work; compare
        # that work against the saved binding, never the endpoint's new work.
        physical = endpoint.logical_worker_identity[0]
        return saved == (physical, (work_id, assignment_epoch))

    def acknowledge(self, key, receiver, *, work_id=None, assignment_epoch=None,
                    producer_partition=None, consumed_rows=None, admitted=None, released=None):
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if previous is not None and producer_partition == previous[2] and self._matches(receiver, previous[1], work_id, assignment_epoch):
                return ()
            if receiver is not None and key in self._finite_acks and _logical_identity(receiver) == self._finite_acks[key]:
                return ()
            raise DataflowError('FENCED', 'ack has no original delivery')
        # Finite-scope ACK keeps its original separate one-unit contract.
        if entry.edge is None:
            consumed_rows = 1 if consumed_rows is None else consumed_rows
            admitted = True if admitted is None else admitted
            released = True if released is None else released
        elif entry.payload['producer_partition'] != producer_partition:
            raise DataflowError('FENCED', 'ack producer partition differs from original delivery')
        if entry.edge is None and work_id is None and receiver is not None:
            work_id, assignment_epoch = _logical_identity(receiver)[1]
        if (receiver is not entry.receiver and receiver != entry.receiver
                or not self._matches(receiver, entry.receiver_identity, work_id, assignment_epoch)
                or receiver is None and key in self._parked):
            raise DataflowError('FENCED', 'ack is not from original consumer binding')
        if (type(consumed_rows) is not int or not entry.consumed_rows <= consumed_rows <= entry.row_count
                or type(admitted) is not bool or type(released) is not bool
                or released and not admitted or entry.admitted and not admitted
                or entry.released and not released):
            raise DataflowError('INVALID_CONTRACT', 'delivery acknowledgement is not a monotonic prefix')
        delta = consumed_rows - entry.consumed_rows
        entry.consumed_rows = consumed_rows
        self._acked += delta
        if entry.edge is not None:
            self._edge_acks[entry.edge] = self._edge_acks.get(entry.edge, 0) + delta
        if admitted and not entry.admitted:
            entry.admitted = True
            if entry.producer is not None:
                command = _ack_command(key, entry.producer_identity,
                                       **({'phase': 'input_admitted'} if entry.peer or entry.physical_output else {}))
                entry.producer.send_business(command)
        if released and not entry.released:
            entry.released = True
            if (entry.peer or entry.physical_output) and not entry.domain_retained:
                entry.pending_release = True
                entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='release_body'))
        if not (entry.peer or entry.physical_output) and entry.admitted and entry.released:
            del self._inflight[key]
            self._released_peers[key] = entry.producer_identity, entry.receiver_identity, (entry.payload['producer_partition'] if entry.payload is not None else None)
            self._trim_recent()
            if entry.edge is None and receiver is not None:
                self._finite_acks[key] = entry.receiver_identity
            parked = self._parked.get(key)
            if parked is not None:
                parked['consumed'] = True
                if entry.producer is not None: self._credited.add(key)
        return self._dispatch_receiver(entry.receiver_identity) + self._flush_eoi()

    def release_chunk_material(self, *, domain_id, position):
        """Drop domain custody after the original confirmed consumed boundary.

        The caller is the original driver/cut owner. This requests release of
        only its matching retained deliveries; it neither fabricates a reader
        exit nor returns W. The producer still confirms actual body release.
        """
        from ..contracts.dataflow import _sha256
        _sha256(domain_id, 'Delivery chunk domain')
        if (type(position) is not tuple or len(position) != 2
                or any(type(n) is not int or not 0 <= n < 2**63 for n in position)):
            raise DataflowError('INVALID_CONTRACT', 'Invalid original chunk position')
        for key, entry in tuple(self._inflight.items()):
            if entry.chunk_position != (domain_id, *position):
                continue
            entry.domain_retained = False
            if entry.released and not entry.pending_release and (entry.peer or entry.physical_output):
                entry.pending_release = True
                entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='release_body'))

    def confirm_release(self, key, producer, *, work_id=None, assignment_epoch=None, producer_partition=None):
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if previous is not None and producer_partition == previous[2] and self._matches(producer, previous[0], work_id, assignment_epoch):
                return
        if (entry is None or producer is not entry.producer
                or not self._matches(producer, entry.producer_identity, work_id, assignment_epoch)):
            raise DataflowError('FENCED', 'release is not from original producer binding')
        if entry.payload['producer_partition'] != producer_partition:
            raise DataflowError('FENCED', 'release partition differs from original delivery')
        if not (entry.peer or entry.physical_output) or not entry.pending_release or not entry.released:
            raise DataflowError('INVALID_CONTRACT', 'producer release precedes real reader release')
        self._released_peers[key] = entry.producer_identity, entry.receiver_identity, (entry.payload['producer_partition'] if entry.payload is not None else None)
        del self._inflight[key]
        if entry.chunk_position is not None:
            self._target_last.pop(('chunk', key), None)
        self._trim_recent()

    def can_cut(self, *, domain_id=None, position=None):
        """Query actual delivery release, never eligibility for active capture.

        The domain query covers dispatched bodies only. Its caller separately
        owns building/ready/active/output responsibilities before returning W.
        A checkpoint may still capture a nonempty memory domain.
        """
        if domain_id is not None or position is not None:
            from ..contracts.dataflow import _sha256
            _sha256(domain_id, 'Delivery chunk domain')
            if (type(position) is not tuple or len(position) != 2
                    or any(type(n) is not int or not 0 <= n < 2**63 for n in position)):
                raise DataflowError('INVALID_CONTRACT', 'Delivery release requires its exact source position')
            return not any(entry.chunk_position == (domain_id, *position) for entry in self._inflight.values())
        return self._inflight.keys() <= self._parked.keys()

    def snapshot_acks(self):
        return self._acked, self._edge_acks.copy()

    def published(self, sampled_count):
        self._acked -= sampled_count

    def transfer_parked_custody(self, *, image, deliveries, producer, completion, frontier):
        """Transfer only the finished producer's exact, already committed parked records."""
        work_id, epoch = completion.work_id, completion.assignment_epoch
        if image.cut.work_assignments.get(work_id) != (completion.allocation_id, completion.boot_id, epoch):
            raise DataflowError('FENCED', 'Parked custody does not belong to the committed producer')
        from demiflow.execution.contracts.dataflow import ArtifactRef

        roots = set(image.material_roots)
        for key, payload in frontier.items():
            entry = self._parked.get(key)
            published = deliveries.get(key)
            active = self._inflight.get(key)
            if (entry is None or published != entry or entry['payload'] != payload
                    or entry['producer_cut'] is None or key in self._credited or key in self._custody_transfers
                    or active is not None and active.receiver is not None
                    or payload['producer_partition'] != completion.partition_id):
                continue
            ref = transfer_from_document(payload['block']).artifact if 'block' in payload else ArtifactRef(**payload['ref'])
            if ref not in roots:
                raise DataflowError('CORRUPT_ARTIFACT', 'Committed parked custody lacks its exact material root')
            producer.send_business({'kind': 'parked_delivery_custody', 'work_id': work_id,
                'assignment_epoch': epoch, 'delivery_id': key, 'ref': asdict(ref),
                'cut_id': image.cut.cut_id, 'commit_id': image.commit_id})
            self._custody_transfers.add(key)

    def edge_progress(self, baseline):
        return max((count - baseline.get(edge, 0) for edge, count in self._edge_acks.items()), default=0)

    def restore_parked(self, entries):
        self._parked = copy.deepcopy(entries)

    def parked_snapshot(self):
        return copy.deepcopy({k: entry for k, entry in self._parked.items() if k not in self._credited})

    def waiting_for(self, partitions):
        return any(not e['consumed'] and e['payload']['target_partition'] in partitions
                   for e in self._parked.values())

    def parked_consumed(self):
        return all(e['consumed'] for e in self._parked.values())

    def bind_parked_consumer(self, endpoint, partitions):
        retained = [key for key, entry in self._parked.items()
                    if entry['payload']['target_partition'] in partitions]
        endpoint.send_business({'kind': 'park_policy', 'retain_consumed': retained})

    def return_parked_credit(self, endpoint, partitions):
        returned = False
        for key, entry in self._parked.items():
            if entry['consumed'] and entry['payload']['producer_partition'] in partitions and key not in self._credited:
                endpoint.send_business(_ack_command(key, _logical_identity(endpoint)))
                self._credited.add(key)
                returned = True
        if returned:
            endpoint.send_business({'kind': 'resume'})

    def redeliver_parked(self, by_partition):
        # Canonical JSON orders object keys, whereas business order comes from
        # the original producer and route sequence.
        ordered = sorted(self._parked.items(), key=lambda pair: tuple(pair[1]['payload'][field]
            for field in ('edge_id', 'producer_partition', 'route_epoch')) + (pair[1]['payload'].get('first_route_sequence', pair[1]['payload'].get('route_sequence', -1)), pair[1]['payload']['target_partition']))
        for key, entry in ordered:
            payload = entry['payload']
            target = by_partition.get(payload['target_partition'])
            if target is not None and not entry['consumed']:
                prior = self._inflight.get(key)
                if prior is not None and prior.receiver_identity == _logical_identity(target):
                    continue  # Already dispatched to this exact live work.
                # Per-edge progress counts only deliveries observed in this
                # driver generation. Cold replay begins with an empty frontier.
                self._inflight[key] = _Delivery(None, target, payload['edge_id'], payload=dict(payload),
                    row_count=transfer_from_document(payload['block']).row_count if 'block' in payload else 1)
                for actual, command in self._dispatch_receiver(self._inflight[key].receiver_identity):
                    actual.send_business(command)
                yield target

    def prove_parked(self, cut_id, partition, frontier):
        published = frontier.get('durable_deliveries', {})
        consumed = set(frontier.get('consumed_deliveries', ()))
        for key, entry in self._parked.items():
            payload = entry['payload']
            if payload['producer_partition'] == partition and not entry['consumed']:
                if published.get(key) != payload:
                    raise DataflowError('CORRUPT_ARTIFACT', 'park lacks original producer delivery snapshot')
                if entry['producer_cut'] is None:
                    entry['producer_cut'] = cut_id
            if payload['target_partition'] != partition:
                continue
            if key in consumed:
                entry['consumed'] = True
                entry['consumer_cut'] = cut_id
                self._inflight.pop(key, None)
            elif entry['consumed'] and entry['consumer_cut'] is None:
                raise DataflowError('CORRUPT_ARTIFACT', 'consumer ACK has no matching input frontier')

    def committed_parked(self, *, deliveries, completed_producers):
        for key, entry in tuple(self._parked.items()):
            if (entry['payload']['producer_partition'] in completed_producers
                    and entry['consumed'] and entry['consumer_cut'] is not None and deliveries.get(key) == entry):
                # The original producer can no longer reacquire a local
                # credit. The matching committed consumer frontier now owns
                # the true consumption; custody transfer never created it.
                self._credited.add(key)
        for key in self._credited:
            del self._parked[key]
            self._custody_transfers.discard(key)
        self._credited.clear()

    def restore_finite(self, seals):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        self.finite_seals = {key: ArtifactRef(**ref) for key, ref in seals.items()}

    def restore_parked_channels(self, prior):
        self.restore_parked(prior['deliveries'])
        self.edge_eoi = {tuple(x) for x in prior['edge_eoi']}
        self.satisfied_inputs = {tuple(x) for x in prior['satisfied_inputs']}
        for edge_id, consumer in self.satisfied_inputs:
            self.record_input_satisfied(edge_id, consumer)

    def record_input_satisfied(self, edge_id, consumer):
        self._satisfied_consumers.setdefault(edge_id, set()).add(consumer)

    def consumers_satisfied(self, edge_id, partitions):
        return set(partitions) <= self._satisfied_consumers.get(edge_id, set())

    def close_satisfied_outputs(self, spec, by_partition):
        if self.consumers_satisfied(spec.edge_id, spec.consumer_partitions):
            for producer in spec.producer_partitions:
                target = by_partition.get(producer)
                if target is not None and not self._output_ended(spec, producer):
                    yield target, {'kind': 'close_output', 'edge_id': spec.edge_id}

    def _output_ended(self, spec, producer):
        member = (spec.edge_id, producer)
        return (member in self.edge_eoi or member in self._output_stops
                or spec.channel_id in self.finite_seals
                or producer in self._finite_completions.get(spec.channel_id, ()))

    def record_output_stopped(self, spec, producer):
        """Preserve an authenticated output tail after every consumer has closed."""
        if (producer not in spec.producer_partitions
                or not self.consumers_satisfied(spec.edge_id, spec.consumer_partitions)):
            raise DataflowError('FENCED', 'Producer stopped without every original consumer closing')
        if self._output_ended(spec, producer):
            return False
        self._output_stops.add((spec.edge_id, producer))
        return True

    def relay_output_stopped(self, spec, producer, by_partition):
        if self.record_output_stopped(spec, producer):
            yield from self._relay_stopped_members(spec, producer, by_partition)

    def _relay_stopped_members(self, spec, producer, by_partition):
        for partition in spec.consumer_partitions:
            target = by_partition.get(partition)
            if target is not None:
                self._pending_eoi[spec.edge_id, producer, partition] = target, {
                    'kind': 'input_drained', 'edge_id': spec.edge_id, 'producer_partition': producer}
        yield from self._flush_eoi()

    def parked_work_ready(self, partitions, exchanges):
        if self.waiting_for(partitions):
            return True
        for spec in exchanges:
            if (spec.mode == 'finite_sealed' and spec.channel_id in self.finite_seals
                    and any(p in partitions and (spec.edge_id, p) not in self._finished_input_ports
                            and (spec.edge_id, p) not in self.satisfied_inputs
                            for p in spec.consumer_partitions)):
                return True  # The original sealed input still has work at this consumer.
            if not self.consumers_satisfied(spec.edge_id, spec.consumer_partitions):
                continue
            if any(p in partitions and not self._output_ended(spec, p) for p in spec.producer_partitions):
                return True  # Apply the pending close to the original producer.
            if (set(spec.consumer_partitions) & partitions
                    and all(self._output_ended(spec, p) for p in spec.producer_partitions)):
                return True  # Replay the stopped tail after any parked data.
        return False

    def record_finite_completion(self, spec, completion, *, store):
        from demiflow.execution.exchange.dataflow_channels import seal_scope
        members = self._finite_completions.setdefault(spec.channel_id, {})
        producer = completion.partition_id
        if producer in members and members[producer] != completion:
            raise DataflowError('INVALID_CONTRACT', 'conflicting finite producer completion')
        members[producer] = completion
        if set(members) == set(spec.producer_partitions):
            seal = seal_scope(spec.scope_id, tuple(members.values()), store=store)
            self.finite_seals[spec.channel_id] = seal
            return seal
        return None

    def relay_edge_eoi(self, payload, spec, by_partition, *, parking):
        validate_edge_eoi(payload)
        producer, target_id = payload['producer_partition'], payload['target_partition']
        member = spec.edge_id, producer
        key = (*member, target_id)
        if (payload['edge_id'] != spec.edge_id or payload['route_epoch'] != spec.route_epoch
                or producer not in spec.producer_partitions or target_id not in spec.consumer_partitions):
            raise DataflowError('FENCED', 'EOI differs from actual target membership')
        if member in self._output_stops:
            raise DataflowError('FENCED', 'producer reported EOF after stopped tail')
        previous = self._target_eoi.get(key)
        if previous is not None:
            if previous != payload:
                raise DataflowError('FENCED', 'EOI changed the original target tail')
            return
        if payload['last_route_sequence'] != self._target_last.get(key):
            raise DataflowError('FENCED', 'EOI tail differs from issued target deliveries')
        self._target_eoi[key] = dict(payload)
        if all((*member, target) in self._target_eoi for target in spec.consumer_partitions):
            self.edge_eoi.add(member)
        target = by_partition.get(target_id)
        if target is not None:
            self._pending_eoi[key] = target, dict(payload, kind='edge_eoi')
        yield from self._flush_eoi()

    def _flush_eoi(self):
        ready = []
        for key, (target, payload) in tuple(self._pending_eoi.items()):
            matches = [entry for entry in self._inflight.values() if entry.payload is not None
                       and entry.edge != 'terminal' and (entry.payload['edge_id'], entry.payload['producer_partition'],
                            entry.payload['target_partition']) == key]
            if any(not entry.admitted for entry in matches):
                continue
            if any(not entry['consumed'] and
                   (entry['payload']['edge_id'], entry['payload']['producer_partition'],
                    entry['payload']['target_partition']) == key and
                   (delivery not in self._inflight or not self._inflight[delivery].admitted)
                   for delivery, entry in self._parked.items()):
                continue
            if payload['kind'] == 'edge_eoi' and any(entry.payload['last_route_sequence'] is not None and
                   (payload['last_route_sequence'] is None or
                    entry.payload['last_route_sequence'] > payload['last_route_sequence']) for entry in matches):
                raise DataflowError('FENCED', 'EOI tail precedes an actual target block')
            ready.append((target, payload))
            del self._pending_eoi[key]
        return tuple(ready)

    def observe_finished_ports(self, partition, state):
        # This bounded graph membership projection is rebuilt from the original
        # authenticated frontier on recovery. Receipt of a seal is not EOI.
        self._finished_input_ports.update((edge_id, partition)
                                         for edge_id in state.get('finished_ports', ()))

    def prove_frontier(self, cut_id, partition, state):
        self.observe_finished_ports(partition, state)
        for edge_id in state.get('closed_inputs', ()):
            self.satisfied_inputs.add((edge_id, partition))
        for edge_id, producer in self.edge_eoi:
            if producer == partition and edge_id not in state.get('emitted_eoi', ()):
                raise DataflowError('CORRUPT_ARTIFACT', 'edge EOI lacks actual producer frontier')
        self.prove_parked(cut_id, partition, state)

    def launch_parked(self, assignments, by_partition, exchanges):
        for endpoint, partitions in assignments:
            self.bind_parked_consumer(endpoint, partitions)
            for edge in exchanges:
                if (all((edge.edge_id, p) in self.satisfied_inputs for p in edge.consumer_partitions)
                        and any(p in partitions and not self._output_ended(edge, p) for p in edge.producer_partitions)):
                    endpoint.send_business({'kind': 'close_output', 'edge_id': edge.edge_id})
            self.return_parked_credit(endpoint, partitions)
        yield from self.redeliver_parked(by_partition)
        for target, command in self.replay_edge_eoi(by_partition, exchanges):
            target.send_business(command)
        for target, command in self.replay_stopped_outputs(by_partition, exchanges):
            target.send_business(command)

    def restore_target_progress(self, spec, producer, tails):
        """Restore issued ordinals from a verified original worker frontier.

        A parked producer can restart after its last data block but before EOI.
        This restores only the observed output coordinate, never consumption,
        physical release or end of input. Older images cannot rewind a live
        coordinate when the same owner is revisited during phase rotation.
        """
        if (producer not in spec.producer_partitions or type(tails) is not dict
                or not set(tails) <= set(spec.consumer_partitions)
                or any(type(last) is not int or not 0 <= last < 2**63 for last in tails.values())):
            raise DataflowError('CORRUPT_ARTIFACT', 'Restored output progress differs from its original channel')
        for target, last in tails.items():
            key = spec.edge_id, producer, target
            previous = self._target_last.get(key)
            if previous is None or last > previous:
                if key in self._target_eoi:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Restored progress exceeds the original completed tail')
                self._target_last[key] = last

    def restore_target_eoi(self, payloads):
        """Install only already verified original per-target recovery evidence."""
        for payload in payloads:
            validate_edge_eoi(payload)
            key = payload['edge_id'], payload['producer_partition'], payload['target_partition']
            previous = self._target_eoi.get(key)
            if previous is not None and previous != payload:
                raise DataflowError('FENCED', 'restored target EOI conflicts with original tail')
            self._target_eoi[key] = dict(payload)
            self._target_last[key] = payload['last_route_sequence']

    def replay_edge_eoi(self, by_partition, specs):
        """Replay exact target facts; an edge-level EOF is not target evidence."""
        for edge_id, producer in self.edge_eoi:
            spec = next((item for item in specs if item.edge_id == edge_id), None)
            if spec is None:
                raise DataflowError('FENCED', 'restored edge EOI has no sealed exchange')
            for partition in spec.consumer_partitions:
                target = by_partition.get(partition)
                if target is None: continue
                key = edge_id, producer, partition
                payload = self._target_eoi.get(key)
                if payload is None or payload['route_epoch'] != spec.route_epoch:
                    raise DataflowError('CORRUPT_ARTIFACT', 'target EOI lacks original tail evidence')
                self._pending_eoi[key] = target, dict(payload, kind='edge_eoi')
        return self._flush_eoi()

    def replay_stopped_outputs(self, by_partition, exchanges):
        """Replay the original stopping proofs to current live consumers."""
        for edge_id, producer in sorted(self._output_stops):
            spec = next(x for x in exchanges if x.edge_id == edge_id)
            yield from self._relay_stopped_members(spec, producer, by_partition)
