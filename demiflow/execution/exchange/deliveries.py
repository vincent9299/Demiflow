"""Driver-process control plane for deliveries. Payloads stay at the peer or store."""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass

from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.contracts.transport import validate_transfer_payload, transfer_from_document, validate_edge_eoi, validate_terminal_payload, endpoint_from_document


def _full_demand(graph):
    if graph.jobs or any(n.kernel.kind == 'LimitOp' for n in graph.nodes):
        return False
    terminals = [n.kernel.kind for n in graph.nodes if n.kind == 'terminal']
    # take_all must prove exhaustion. Its limit is an error, never a
    # successful early stop, and the Driver still owns terminal delivery.
    return terminals == ['take_all'] or all(kind == 'run' for kind in terminals)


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
    registration: str | None = None
    admission_notified: bool = False
    release_notified: bool = False
    producer_identity: tuple | None = None
    receiver_identity: tuple | None = None
    offer: dict | None = None
    pending_whole: str | None = None
    pending_ack: tuple | None = None
    operator_custody: tuple | None = None

    def __post_init__(self):
        if self.producer_identity is None:
            self.producer_identity = _logical_identity(self.producer, self.producer_work)
        if self.receiver_identity is None:
            self.receiver_identity = _logical_identity(self.receiver, self.receiver_work)


def _binding_snapshot(endpoint):
    """Read one passive, coherent public host binding; never install transport."""
    from ..contracts.dataflow import TransportEndpoint, _sha256
    from ..contracts.recovery_contract import identifier
    value = endpoint.binding_snapshot()
    physical, work = value.worker_identity, value.work
    if type(physical) is not tuple or len(physical) != 2 or type(value.work_started) is not bool:
        raise DataflowError('FENCED', 'Endpoint snapshot lacks original physical facts')
    for part in physical:
        identifier(part)
    if work is not None:
        if type(work) is not tuple or len(work) != 3 or type(work[1]) is not int or not 0 < work[1] < 2**63:
            raise DataflowError('FENCED', 'Endpoint snapshot lacks original logical facts')
        _sha256(work[0], 'Endpoint original work')
        identifier(work[2])
    elif value.work_started:
        raise DataflowError('FENCED', 'Endpoint cannot start an absent work')
    installed = value.installed_transport
    if installed is not None and (type(installed) is not TransportEndpoint
            or (installed.allocation_id, installed.boot_id) != physical):
        raise DataflowError('FENCED', 'Installed transport differs from original physical binding')
    return value


def _logical_identity(endpoint, work=None, *, snapshot=None):
    if endpoint is None:
        return None
    if type(endpoint) is tuple:
        return endpoint, None
    value = _binding_snapshot(endpoint) if snapshot is None else snapshot
    if work is not None:
        from ..contracts.dataflow import _sha256
        if type(work) is not tuple or len(work) != 2 or type(work[1]) is not int or not 0 < work[1] < 2**63:
            raise DataflowError('FENCED', 'Delivery requires the original work and assignment epoch')
        _sha256(work[0], 'Delivery original work')
    elif value.work is None:
        raise DataflowError('FENCED', 'Delivery requires the original active logical work')
    else:
        work = value.work[:2]
    return value.worker_identity, work


def _ack_command(key, owner, **fields):
    work, epoch = owner[1]
    return dict(kind='ack', delivery_id=key, work_id=work, assignment_epoch=epoch, **fields)


class DeliveryExchange:
    def __init__(self, *, bounds, physical, store):
        from ..contracts.dataflow import Bounds, PhysicalDataflow
        from dataclasses import fields
        if (type(bounds) is not Bounds or type(physical) is not PhysicalDataflow
                or any(getattr(bounds, item.name) > getattr(physical.bounds, item.name)
                       for item in fields(bounds))
                or getattr(store, 'store_id', None) != physical.policy.store_id):
            raise DataflowError('INVALID_CONTRACT', 'Exchange requires its sealed plan, store and original bounds')
        self._bounds = bounds
        self._physical, self._store = physical, store
        self._channels = {spec.channel_id: spec for spec in physical.exchanges}
        self._edges = {spec.edge_id: spec for spec in physical.exchanges}
        self._partition_stages = {part: stage for stage in physical.stages for part in stage.partitions}
        self._domains = {spec.chunk_domain_id for spec in physical.exchanges if spec.chunk_domain_id is not None}
        self._inflight = {}
        self.wait_routes = False
        self._direct_streams = {}
        self._whole_inputs = {}
        self._released_peers = {}
        self._released_metadata_bytes = 0
        self._receiver_status = {}
        self._peer_history_limit = bounds.max_pending_events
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
        # Bounded volatile custody facts, one per actual parked body. These
        # never enter a recovery carrier or manufacture an old ACK on restore.
        self._park_proofs = {}
        self._credited = set()
        self._custody_transfers = set()
        self.edge_eoi = set()
        self._output_stops = set()
        self.satisfied_inputs = set()  # Actual cut frontier proofs, not immediate events.
        self._demand_evidence = {}  # Original authenticated closure facts, not an ACK or new ledger.
        self._satisfied_consumers = {}  # Immediate authenticated events, including internal edges.
        self._input_partitions = {edge: set(spec.consumer_partitions) for edge, spec in self._edges.items()}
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
        if (type(physical) is not PhysicalDataflow or physical != self._physical or type(graph) is not DataflowGraph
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
                    stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=physical.bounds)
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
                    # GraphRunner hands an internal edge directly to the
                    # next kernel of this Work. No physical delivery can ever
                    # fill a reserved slot for that logical checkpoint stream.
                    if consumer == producer:
                        continue
                    if consumer in by_partition and edge.consumer in by_partition[consumer].occurrences:
                        lanes.add(('edge', spec.edge_id, producer, consumer))
        if len(lanes) > self._peer_history_limit:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Simultaneous delivery streams exceed the original progress window')
        if 512 * len(lanes) > self._bounds.max_state_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Simultaneous delivery descriptors exceed the original metadata window')
        if len(lanes | self._live_lanes()) > self._peer_history_limit:
            raise DataflowError('CAPACITY_PENDING', 'Old physical deliveries still own the next cohort window', retryable=True)
        proved = frozenset(checkpoint_work_ids)
        #03 supplies work IDs only after proving their original finite
        #invocation windows. This declaration governs body/ACK custody; P is
        #an optional disk reservation and cannot stand in for that proof.
        if not proved <= {work.work_id for work in works}:
            raise DataflowError('FENCED', 'Checkpoint delivery ownership lacks original admitted work proof')
        input_partitions = {edge.edge_id: {part for stage in physical.stages
            if edge.consumer in stage.occurrences for part in stage.partitions} for edge in graph.edges}
        self._input_partitions = input_partitions
        self._admission_plan = physical.plan_id, graph.action_id
        self._admission_lanes = frozenset(lanes)
        self._checkpoint_output_works = proved
        self._trim_recent()

    def prepare_routes(self, graph, *, remote_ready=False):
        physical = self._physical
        self.wait_routes = ((physical.policy.provider in ('local', 'ray_core')
                             or (remote_ready and physical.policy.provider == 'native_remote'))
            and physical.operator_checkpoint is not None and not physical.chunk_policies
            and _full_demand(graph)
            and not any(s.mode == 'durable_incremental' for s in physical.exchanges)
            and any(s.mode == 'memory_incremental' and s.producer_partitions != s.consumer_partitions
                    for s in physical.exchanges))

    def direct_candidates(self, graph, works, hosts, *, eligible_pairs=(), unavailable=()):
        """Only entire co-resident memory components with full demand.

        A component cannot need an intermediate park to let an absent
        producer run. Finite seals can start a new component; a live
        durable reader, early demand or ordered merge cannot.
        """
        physical = self._physical
        if not self.wait_routes:
            return set()
        live = {w.partition_id for w in works if w.chunk is None}
        nodes = {n.occurrence_id: n for n in graph.nodes}
        specs = {s.edge_id: s for s in physical.exchanges}
        excluded = set(unavailable)
        adjacent = {}
        for edge in graph.edges:
            spec = specs[edge.edge_id]
            if spec.mode != 'memory_incremental':
                continue
            consumer = nodes[edge.consumer].kernel
            # Finite ports may retain borrowed records until kernel close.
            # Live control waits for real releases before closing that work.
            # Include fused ports when excluding the connected component.
            if any(p.requirement == 'finite_complete' for p in consumer.inputs):
                excluded.update(spec.consumer_partitions)
            if spec.producer_partitions == spec.consumer_partitions:
                continue
            both = set(spec.producer_partitions + spec.consumer_partitions)
            if (not both <= live
                    or consumer.kind == 'WriteOp' or spec.chunk_domain_id is not None
                    or any(p.ordering != 'none' for p in consumer.inputs)
                    or consumer.configuration.get('execution_contract', {}).get('batch_membership') == 'fixed'):
                excluded.update(both)
            for p in both:
                adjacent.setdefault(p, []).append(both)
        from collections import Counter
        pairs = self.admitted_pairs()
        remote = set()
        for p, q in pairs:
            if p not in hosts or q not in hosts:
                excluded.update((p, q))
            elif hosts[p] != hosts[q]:
                if (p, q) not in eligible_pairs:
                    excluded.update((p, q))
                remote.update((p, q))
        if remote - excluded:
            # Admission lanes already enumerate actual forward pairs and
            # every possible adaptive destination (including empty streams).
            from .peer_control import fits_remote_window
            streams, credits, upstream = Counter(), Counter(), Counter()
            for lane in self._admission_lanes:
                if lane[0] == 'edge':
                    _, edge_id, p, q = lane
                    streams[p] += 1
                    streams[q] += 1
                    credits[q] += specs[edge_id].credit_rows
            for _, q in pairs:
                upstream[q] += 1
            for p in remote - excluded:
                if not fits_remote_window(self._bounds, streams[p], credits[p], upstream[p]):
                    excluded.add(p)
        for part, count in Counter(p for pair in pairs for p in pair).items():
            # Include listeners, wake sockets, outstanding body fetches and
            # at least one response slot per live physical neighbour.
            if (count > 32 or 2 * count + 12 > self._bounds.max_open_files
                    or 2 * count + 4 > self._bounds.max_pending_events
                    or (count + 1) * (256 << 10) > min(self._bounds.max_control_bytes,
                                                       self._bounds.max_resident_bytes // 8)):
                excluded.add(part)
        pending = list(excluded)
        while pending:
            for group in adjacent.pop(pending.pop(), ()):
                pending.extend(group - excluded)
                excluded.update(group)
        return {(p, q) for p, q in pairs if p in adjacent and q in adjacent}

    def admitted_pairs(self):
        return {lane[2:] for lane in self._admission_lanes if lane[0] == 'edge'}

    def check_direct_growth(self, pairs):
        # All lanes are already unique. No admission RPC is issued between
        # this check and the serial install, which rechecks the actual entries.
        count = sum(1 for lane in self._admission_lanes if lane[0] == 'edge'
                    and lane[2:] in pairs and lane[1:] not in self._direct_streams)
        if count:
            self._check_control_growth(2048 * count)

    def direct_partitions(self):
        """Partitions bound to a fully resident live component in this phase."""
        return {part for _, producer, receiver in self._direct_streams
                for part in (producer, receiver)}

    def live_control(self, key):
        binding = self._direct_streams.get(key)
        return binding[-1] if binding is not None else None

    def check_direct_binding(self, producer, receiver, routes, *, control):
        additions = {}
        for route in routes:
            key = route['edge_id'], route['producer_partition'], route['target_partition']
            if ('edge', *key) not in self._admission_lanes:
                raise DataflowError('FENCED', 'Direct stream outside admitted physical group')
            value = (producer.identity, receiver.identity, route, control)
            old = self._direct_streams.get(key)
            if old is not None and old != value:
                raise DataflowError('FENCED', 'Live stream cannot change its physical binding')
            if old is None:
                additions[key] = value
        if additions:
            self._check_control_growth(2048 * len(additions))
        return additions

    def bind_direct(self, producer, receiver, routes, *, control):
        self._direct_streams.update(self.check_direct_binding(producer, receiver, routes, control=control))

    def _trim_recent(self):
        live_receivers = {entry.receiver_identity for entry in self._inflight.values()}
        self._receiver_status = {key: value for key, value in self._receiver_status.items()
                                 if key in live_receivers}
        # Completed summaries share the same distinct-delivery budget. Evicting
        # an old summary never retires an active body or fabricates an ACK.
        while len(self._inflight.keys() | self._parked.keys() | self._released_peers.keys()) > self._peer_history_limit:
            if not self._released_peers:
                break
            self._forget_released(next(iter(self._released_peers)))
        self._finite_acks = {key: owner for key, owner in self._finite_acks.items()
                             if key in self._released_peers}

    @staticmethod
    def _delivery_metadata(key, entry):
        return len(document([key, dict(producer=entry.producer_identity, receiver=entry.receiver_identity,
            edge=entry.edge, peer=entry.peer, payload=entry.payload, row_count=entry.row_count,
            consumed_rows=entry.row_count, admitted=False, released=False, pending_release=False,
            physical_output=entry.physical_output, chunk_position=entry.chunk_position,
            domain_retained=entry.domain_retained, queue_state=entry.queue_state,
            queue_revision=entry.queue_revision, registration=entry.registration,
            admission_notified=entry.admission_notified, release_notified=entry.release_notified,
            offer=entry.offer, pending_whole=entry.pending_whole, pending_ack=entry.pending_ack,
            operator_custody=entry.operator_custody)]))

    def _control_metadata(self):
        """All live control descriptions share the original state allowance."""
        amount = sum(self._delivery_metadata(key, entry) for key, entry in self._inflight.items())
        amount += sum(len(document(value['document'])) + 256 for value in self._whole_inputs.values())
        amount += sum(len(document([key, entry])) for key, entry in self._parked.items())
        amount += sum(len(document([key, proof])) for key, proof in self._park_proofs.items())
        # Completed summaries are immutable and measured once at insertion.
        # Their list contributes the cached items plus its commas; the empty
        # list below already accounts for its two brackets. Do not serialize
        # the entire accumulated ACK history for every subsequent delivery.
        amount += self._released_metadata_bytes + max(0, len(self._released_peers) - 1)
        amount += len(document([
            [], list(self._receiver_status.items()),
            list(self._target_eoi.items()), list(self._target_last.items()),
            [(k, v[:3]) for k, v in self._direct_streams.items()],
            [(key, payload) for key, (_, payload) in self._pending_eoi.items()],
            self._edge_acks, self._acked, sorted(self._credited), sorted(self._custody_transfers),
            sorted(self.edge_eoi), sorted(self._output_stops), sorted(self.satisfied_inputs),
            [(edge, sorted(parts)) for edge, parts in self._satisfied_consumers.items()],
            [(channel, [(part, asdict(value)) for part, value in members.items()])
             for channel, members in self._finite_completions.items()],
            list(self._finite_acks.items()), sorted(self._finished_input_ports),
            [(channel, asdict(ref)) for channel, ref in self.finite_seals.items()]]))
        from .demand_evidence import evidence_document
        amount += sum(128 + len(document(evidence_document(v, bounds=self._bounds))) for v in self._demand_evidence.values())
        return amount

    def _check_control_growth(self, amount):
        if self._control_metadata() + amount > self._bounds.max_state_bytes:
            raise DataflowError('CAPACITY_PENDING', 'Exchange control descriptions share one state window', retryable=True)

    def _admit_delivery(self, payload, *, producer, receiver, edge, rows, peer,
                        producer_work=None, receiver_work=None, chunk_position=None, parking=False,
                        producer_identity=None, receiver_identity=None):
        lane = self._lane(payload)
        live = self._inflight.keys() | self._parked.keys()
        occupied = self._live_lanes()
        # A parked target may be absent at bind time. Include the current
        # delivery in the divisor even when all live lanes are still empty.
        reserved = self._admission_lanes | occupied | {lane}
        missing_others = len(reserved - occupied - {lane})
        if len(live) + 1 + missing_others > self._peer_history_limit:
            raise DataflowError('CAPACITY_PENDING', 'Original delivery window preserves downstream progress', retryable=True)
        # The immutable payload is also bounded by the existing control state
        # ceiling. No per-stream copy of the run budget is added.
        if self._bounds is not None:
            candidate = _Delivery(producer, receiver, edge, peer, payload=dict(payload), row_count=rows,
                producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position,
                registration='f' * 64, producer_identity=producer_identity, receiver_identity=receiver_identity)
            amount = self._delivery_metadata(payload['delivery_id'], candidate)
            if parking:
                amount += len(document([payload['delivery_id'], dict(payload=payload,
                    consumed=False, producer_cut=None, consumer_cut=None)]))
                amount += len(document([payload['delivery_id'], dict(
                    producer_owner=candidate.producer_identity, consumer_owner=candidate.receiver_identity,
                    producer=None, producer_exited=False)]))
            amount += 256  # New route-tail coordinates and later bounded ACK counters.
            minimum = self._bounds.max_state_bytes // max(1, len(reserved))
            if amount > minimum:
                raise DataflowError('BUDGET_EXCEEDED', 'One delivery descriptor exceeds its guaranteed progress space')
            resident = self._control_metadata()
            resident -= self._released_metadata_bytes
            if resident + amount + minimum * missing_others > self._bounds.max_state_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Original delivery metadata window is full', retryable=True)
            while self._released_peers and resident + amount + self._released_metadata_bytes > self._bounds.max_state_bytes:
                self._forget_released(next(iter(self._released_peers)))
        while len(live | self._released_peers.keys()) + 1 > self._peer_history_limit:
            if not self._released_peers:
                break
            self._forget_released(next(iter(self._released_peers)))

    @staticmethod
    def _descriptor(payload, producer, receiver, *, producer_work=None, receiver_work=None, chunk_position=None,
                    producer_identity=None, receiver_identity=None):
        return dict(payload=payload, producer=producer_identity if producer_identity is not None else _logical_identity(producer, producer_work),
                    receiver=receiver_identity if receiver_identity is not None else _logical_identity(receiver, receiver_work), chunk_position=chunk_position)

    def _require_new(self, key, *, descriptor):
        fingerprint = identity(descriptor)
        prior = self._inflight.get(key)
        summary = self._released_peers.get(key)
        previous = prior.registration if prior is not None else summary[3] if summary is not None else None
        if previous is not None:
            if previous != fingerprint:
                raise DataflowError('INVALID_CONTRACT', 'delivery retransmission changed its original descriptor')
            return False
        if key in self._parked or prior is not None:
            raise DataflowError('FENCED', 'parked history cannot restore a former live delivery authorization')
        return True

    def _remember(self, key, entry):
        summary = (entry.producer_identity, entry.receiver_identity,
            entry.payload['producer_partition'] if entry.payload is not None else None, entry.registration)
        if entry.operator_custody is not None:
            summary += (entry.operator_custody,)
        amount = len(document([key, summary]))
        if key in self._released_peers:
            self._forget_released(key)
        self._released_peers[key] = summary
        self._released_metadata_bytes += amount
        self._trim_recent()

    def _forget_released(self, key):
        """Retire only a completed summary and its original encoded charge."""
        amount = len(document([key, self._released_peers[key]]))
        del self._released_peers[key]
        self._released_metadata_bytes -= amount

    def _park_owner(self, key):
        return identity(['exchange-park', self._physical.plan_id, key])

    def _payload_document(self, payload, block):
        from ..contracts.transport import transfer_document
        return copy.deepcopy(dict(payload, block=transfer_document(block, bounds=self._bounds)) if block is not None else dict(payload))

    def terminal(self, key, producer, *, payload, work_id, assignment_epoch, receiver):
        block = validate_terminal_payload(payload)
        snapshot = _binding_snapshot(producer)
        owner = _logical_identity(producer, snapshot=snapshot)
        if block is not None and block.peer is not None and endpoint_from_document(block.peer['producer']) != snapshot.installed_transport:
            raise DataflowError('FENCED', 'terminal peer differs from observed original producer')
        if key != payload['delivery_id'] or (owner[1] != (work_id, assignment_epoch) or snapshot.work[2] != payload['producer_partition']):
            raise DataflowError('FENCED', 'terminal differs from original producer work')
        if type(receiver) is not tuple or len(receiver) != 4 or receiver[0] != 'controller':
            raise DataflowError('INVALID_CONTRACT', 'terminal requires observed controller reader')
        if payload['producer_partition'] not in self._partition_stages:
            raise DataflowError('FENCED', 'terminal producer is outside its sealed plan')
        payload = self._payload_document(payload, block)
        descriptor = self._descriptor(payload, producer, receiver, producer_identity=owner)
        if not self._require_new(key, descriptor=descriptor):
            return
        rows = block.row_count if block is not None else payload['rows']
        first = payload['first_route_sequence'] if block is not None else payload['sequence']
        last = payload['last_route_sequence'] if block is not None else first + rows - 1
        tail_key = ('terminal', work_id, payload['producer_partition'])
        previous = self._target_last.get(tail_key)
        if rows and previous is not None and first <= previous:
            raise DataflowError('FENCED', 'terminal repeats an already observed original output range')
        self._admit_delivery(payload, producer=producer, receiver=receiver, edge='terminal',
            rows=rows, peer=block is not None and block.peer is not None, producer_identity=owner)
        self._inflight[key] = _Delivery(producer, receiver, 'terminal', block is not None and block.peer is not None,
            payload=payload, row_count=rows, registration=identity(descriptor), producer_identity=owner)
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
        block = validate_transfer_payload(payload)
        snapshot = _binding_snapshot(producer)
        if block.peer is not None and endpoint_from_document(block.peer['producer']) != snapshot.installed_transport:
            raise DataflowError('FENCED', 'block peer differs from observed original producer')
        if (spec is None or self._edges.get(spec.edge_id) != spec or bounds != self._bounds
                or payload['producer_partition'] not in spec.producer_partitions
                or payload['target_partition'] not in spec.consumer_partitions
                or payload['edge_id'] != spec.edge_id or payload['route_epoch'] != spec.route_epoch):
            raise DataflowError('FENCED', 'delivery is outside physical channel membership')
        target = by_partition.get(payload['target_partition'])
        if self._physical.operator_checkpoint is not None and target is not None:
            parking = False  # The actual resident consumer owns normal admission and release.
        target_snapshot = None if target is None else _binding_snapshot(target)
        producer_owner = _logical_identity(producer, producer_work, snapshot=snapshot)
        receiver_owner = _logical_identity(target, receiver_work, snapshot=target_snapshot)
        if (producer_work is None and snapshot.work[2] != payload['producer_partition']
                or target_snapshot is not None and target_snapshot.work is not None
                and target_snapshot.work[2] != payload['target_partition']):
            raise DataflowError('FENCED', 'Delivery partition differs from its original binding')
        if chunk_position is not None:
            from ..contracts.dataflow import _sha256
            if (dispatch or parking or target is None or spec.mode != 'memory_incremental'
                    or type(chunk_position) is not tuple or len(chunk_position) != 3
                    or chunk_position[0] != getattr(spec, 'chunk_domain_id', None)
                    or any(type(n) is not int or not 0 <= n < 2**63 for n in chunk_position[1:])
                    or producer_work is None or receiver_work is None
                    or (None if target_snapshot.work is None else target_snapshot.work[:2]) not in (None, receiver_work)):
                raise DataflowError('FENCED', 'Chunk route differs from its original reserved binding')
            _sha256(chunk_position[0], 'Delivery chunk domain')
        elif producer_work is not None or receiver_work is not None:
            raise DataflowError('FENCED', 'Ordinary delivery cannot replace its live logical binding')
        elif spec.chunk_domain_id is not None:
            raise DataflowError('FENCED', 'Chunk delivery requires its original domain position and work bindings')
        if spec.mode == 'finite_sealed':
            raise DataflowError('INVALID_CONTRACT', 'ordinary finite input requires its complete scope seal')
        if spec.mode == 'memory_incremental' and block.peer is None:
            raise DataflowError('INVALID_CONTRACT', 'live memory edge cannot silently persist its body')
        if spec.mode != 'memory_incremental' and block.peer is not None:
            raise DataflowError('INVALID_CONTRACT', 'durable edge cannot retain a live peer')
        if target is None and not (parking and spec.mode == 'durable_incremental'):
            raise DataflowError('INVALID_CONTRACT', 'streaming consumer absent without durable park owner')
        payload = self._payload_document(payload, block)
        descriptor = self._descriptor(payload, producer, target, producer_work=producer_work,
                                      receiver_work=receiver_work, chunk_position=chunk_position,
                                      producer_identity=producer_owner, receiver_identity=receiver_owner)
        if not self._require_new(key, descriptor=descriptor):
            return target
        output = (spec.edge_id, payload['producer_partition'])
        tail_key = (*output, payload['target_partition'])
        if chunk_position is not None:
            # Each full output is one original work-local range, not a new
            # whole-stream sequence. Its tail lives exactly as long as its body.
            tail_key = ('chunk', key)
        if tail_key in self._direct_streams:
            raise DataflowError('FENCED', 'Direct delivery cannot be registered twice')
        if tail_key in self._target_eoi or output in self._output_stops:
            raise DataflowError('FENCED', 'delivery follows the original target tail')
        previous_tail = self._target_last.get(tail_key)
        if previous_tail is not None and (payload['first_route_sequence'] is None or payload['first_route_sequence'] <= previous_tail):
            raise DataflowError('FENCED', 'target block repeats or precedes its original route tail')
        self._admit_delivery(payload, producer=producer,
            receiver=target, edge=spec.edge_id, rows=block.row_count, peer=block.peer is not None,
            producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position,
            parking=parking and spec.mode == 'durable_incremental',
            producer_identity=producer_owner, receiver_identity=receiver_owner)
        parked = None
        if parking and spec.mode == 'durable_incremental':
            if block.artifact is None:
                raise DataflowError('INVALID_CONTRACT', 'only durable blocks can transfer to absent stage')
            if len(self._parked) >= bounds.max_pending_events:
                raise DataflowError('CAPACITY_PENDING', 'parked delivery window exceeds event budget', retryable=True)
            parked = dict(payload=payload, consumed=False, producer_cut=None, consumer_cut=None)
            document({**self._parked, key: parked}, bounds.max_state_bytes)
        # Chunk work consumes its authenticated input_refs directly. It still
        # owes the same consumption/physical release, but never a queue offer.
        entry = _Delivery(producer, target, spec.edge_id,
            block.peer is not None, payload=payload, row_count=block.row_count,
            producer_work=producer_work, receiver_work=receiver_work, chunk_position=chunk_position,
            domain_retained=chunk_position is not None,
            producer_identity=producer_owner, receiver_identity=receiver_owner,
            queue_state='direct' if chunk_position is not None else 'registered', registration=identity(descriptor))
        # A proved local window retains actual durable output independently of
        # its channel credit, using the same original physical delivery table.
        # Ordinary parked material and its committed custody are unchanged.
        entry.physical_output = (block.artifact is not None and target is not None
            and not parking and entry.producer_identity[1][0] in self._checkpoint_output_works)
        if parked is not None:
            # Independent transport already has authenticated writer custody
            # from publication through real handoff/physical exit. An extra
            # legacy direct pin has no cut image to inherit it on cold resume.
            if self._physical.operator_checkpoint is None:
                self._store.retain(block.artifact, owner=self._park_owner(key))
            self._parked[key] = parked
            self._park_proofs[key] = dict(producer_owner=entry.producer_identity,
                consumer_owner=entry.receiver_identity, producer=None, producer_exited=False)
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
                   and entry.queue_state not in ('direct', 'whole_direct')]
        capacity, blocked = self._receiver_status.get(receiver_identity, (0, 0))
        if blocked > capacity or any(entry.queue_state == 'sent' for entry in entries):
            return ()
        for entry in entries:
            if entry.queue_state not in ('registered', 'deferred'):
                continue
            work, epoch = receiver_identity[1]
            command = dict(entry.payload, kind='data', work_id=work, assignment_epoch=epoch)
            if not entry.receiver.input_dispatch_ready(command):
                return ()  # The original registered offer remains unsent.
            entry.queue_state = 'sent'
            return ((entry.receiver, command),)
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

    def dispatch_registered(self, delivery_id, *, receiver, work, assignment_epoch):
        """Resume only this original registered offer after capture installation.

        Return endpoint/command pairs for the caller's existing control pump.
        An unknown send retries identical content; accepted or consumed inputs
        are never queued again. This method creates no delivery or credit.
        """
        from .delivery_queries import dispatch_registered
        return dispatch_registered(self, delivery_id, receiver=receiver,
                                   work=work, assignment_epoch=assignment_epoch)

    def gap_coverage(self, *, capture_id, stream, required, bounds):
        """Project actual held/registered rows for 13's fixed required gap.

        The returned immutable facts grant neither capture nor recovery rights;
        available material still requires saving and actual adoption.
        """
        from .delivery_queries import gap_coverage
        return gap_coverage(self, capture_id=capture_id, stream=stream, required=required, bounds=bounds)

    def receive_admission(self, payload, receiver, *, work_id, assignment_epoch):
        from ..contracts.transport import validate_transport_ack
        validate_transport_ack(payload)
        owner = (_binding_snapshot(receiver).worker_identity, (work_id, assignment_epoch))
        phase, revision = payload['phase'], payload['revision']
        capacity, blocked = self._receiver_status.get(owner, (0, 0))
        if phase == 'receiver_capacity':
            if not any(entry.receiver_identity == owner and entry.queue_state not in ('direct', 'whole_direct')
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
            if entry.queue_state == 'whole_direct':
                # The authenticated fixed registration feeds this receiver's
                # own bounded queue. Its acceptance receipt creates no second
                # remote offer; consumption/release still use original ACKs.
                if phase not in ('queue_accepted', 'queue_deferred'):
                    raise DataflowError('INVALID_CONTRACT', 'Unknown whole input admission phase')
                if phase == 'queue_deferred' and (entry.admitted or entry.consumed_rows):
                    raise DataflowError('INVALID_CONTRACT', 'An adopted whole input cannot defer admission')
                entry.queue_revision = max(entry.queue_revision, revision)
                return ()
            if revision <= entry.queue_revision:
                return ()
            if phase == 'queue_deferred' and (entry.admitted or entry.consumed_rows):
                raise DataflowError('INVALID_CONTRACT', 'An adopted input cannot return to queue admission')
            if phase not in ('queue_accepted', 'queue_deferred'):
                raise DataflowError('INVALID_CONTRACT', 'Unknown receiver admission phase')
            entry.queue_revision = revision
            if phase == 'queue_accepted':
                entry.queue_state = 'accepted'
            elif phase == 'queue_deferred':
                entry.queue_state = 'deferred'
                self._receiver_status[owner] = capacity, max(blocked, revision)
        return self._dispatch_receiver(owner)

    def deliver_finite(self, spec, seal, by_partition, *, dispatch=True):
        """Register one original finite delivery; optionally send its command.

        With dispatch=False the receiver may be authorized but not started;
        yield original delivery IDs without sending or creating a second ACK.
        Whole pending work without an endpoint work yet uses bind_whole_inputs.
        """
        if type(dispatch) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Finite dispatch flag must be boolean')
        self._finite_members(spec, seal)
        for partition in spec.consumer_partitions:
            target = by_partition.get(partition)
            key = identity([seal.digest, partition, 'scope-delivery'])
            if target is None:
                continue
            snapshot = _binding_snapshot(target)
            if (snapshot.installed_transport is None or snapshot.work is None
                    or snapshot.work[2] != partition):
                raise DataflowError('FENCED', 'Finite registration lacks its original receiver binding')
            receiver = self._started_owner(target, (partition,)) if dispatch else _logical_identity(target, snapshot=snapshot)
            payload = {'kind': 'finite_input', 'edge_id': spec.edge_id,
                       'seal_ref': asdict(seal), 'delivery_id': key}
            descriptor = dict(payload=payload, producer=None, receiver=receiver)
            if not self._require_new(key, descriptor=descriptor):
                if not dispatch:
                    yield key
                continue
            candidate = _Delivery(None, target, None, registration=identity(descriptor),
                receiver_identity=receiver, offer=payload, queue_state='sent' if dispatch else 'registered')
            if len(self._inflight.keys() | self._parked.keys()) >= self._peer_history_limit:
                raise DataflowError('CAPACITY_PENDING', 'finite input shares the original delivery window', retryable=True)
            self._check_control_growth(self._delivery_metadata(key, candidate))
            self._inflight[key] = candidate
            self._trim_recent()
            if dispatch:
                target.send_business(dict(payload, work_id=receiver[1][0], assignment_epoch=receiver[1][1]))
            yield target if dispatch else key

    def bind_whole_inputs(self, work, *, receiver, assignment_epoch, parked_channels, processed_prefix=None):
        """Bind fixed refs after 15 authorization, before dispatch/work_started.

        Return 16's original delivery mapping. No input command, ACK or resource
        grant is emitted; failed/unknown dispatch retains the same registration.
        """
        from .whole_registration import bind_whole_inputs
        return bind_whole_inputs(self, work, receiver=receiver,
                                 assignment_epoch=assignment_epoch, parked_channels=parked_channels,
                                 processed_prefix=processed_prefix)

    def activate_whole_inputs(self, registration, *, started_event):
        """Activate only after 08 authenticates this exact original work_started.

        Previously received original ACKs resume on this same ledger; duplicate
        starts cannot send inputs or acknowledge a different work.
        """
        from .whole_registration import activate_whole_inputs
        return activate_whole_inputs(self, registration, started_event=started_event)

    def whole_input_refs(self, work, *, parked_channels=None, processed_prefix=None):
        """Project fixed whole inputs without sending or granting consumption.

        Existing finite seals are complete. ``parked_channels`` must be 13's
        original authenticated typed channel refs for this whole work;
        bare parked payload refs cannot prove their channel or processed range.
        03 freezes the returned refs before dispatch and suppresses duplicate
        finite_input/redelivery for the same work. No state is retired here.
        A restored work carries 13's confirmed prefix and keeps its original
        fixed refs; later parked sends use the existing live delivery ledger.
        """
        from .dataflow_channels import _project_whole_input_refs
        if processed_prefix is not None:
            from ..contracts.local_boundary import decode_checkpoint_prefix
            decode_checkpoint_prefix(processed_prefix, bounds=self._bounds)
        refs = {} if parked_channels is None else dict(parked_channels)
        from .dataflow_channels import _whole_input_specs
        inputs = _whole_input_specs(work, self._physical, self._bounds)
        for spec in inputs:
            if spec.mode == 'finite_sealed':
                seal = self.finite_seals.get(spec.channel_id)
                if seal is not None:
                    if spec.channel_id in refs and refs[spec.channel_id] != seal:
                        raise DataflowError('FENCED', 'Whole input changes original finite seal')
                    refs[spec.channel_id] = seal
            elif (spec.mode == 'durable_incremental' and processed_prefix is None
                  and spec.channel_id not in refs) and any(
                    not entry['consumed'] and entry['payload']['edge_id'] == spec.edge_id
                    and entry['payload']['target_partition'] == work.partition_id for entry in self._parked.values()):
                raise DataflowError('CAPACITY_PENDING', 'Parked whole input needs original typed channel custody')
        projected, facts = _project_whole_input_refs(work, physical=self._physical, channel_refs=refs,
                                                   store=self._store, bounds=self._bounds)
        for key, entry in self._parked.items():
            original = entry['payload']
            if entry['consumed'] or original['target_partition'] != work.partition_id:
                continue
            candidate = next((payload for spec, _, complete, members in facts if not complete
                              and spec.edge_id == original['edge_id'] for payload in members
                              if payload['delivery_id'] == key), None)
            if candidate is None and processed_prefix is not None:
                continue  # Original live redelivery owns this later input.
            if candidate is None:
                raise DataflowError('CAPACITY_PENDING', 'Whole input omits an original parked delivery')
            if candidate != original:
                raise DataflowError('FENCED', 'Whole input changes original parked delivery material')
        return projected

    def _finite_members(self, spec, seal):
        from .dataflow_channels import read_finite_seal_members
        if (spec is None or self._channels.get(spec.channel_id) != spec
                or spec.mode != 'finite_sealed' or spec.chunk_domain_id is not None
                or getattr(seal, 'store_id', None) != self._store.store_id):
            raise DataflowError('FENCED', 'finite delivery differs from its original sealed scope')
        return read_finite_seal_members(seal, spec=spec, store=self._store, bounds=self._bounds)

    @staticmethod
    def _matches(endpoint, saved, work_id, assignment_epoch):
        if endpoint is None:
            return saved is None and work_id is None and assignment_epoch is None
        if type(endpoint) is tuple:
            return saved == (endpoint, None) and work_id is None and assignment_epoch is None
        # The RPC owner already authenticated the event's original work; compare
        # that work against the saved binding, never the endpoint's new work.
        physical = _binding_snapshot(endpoint).worker_identity
        return saved == (physical, (work_id, assignment_epoch))

    def acknowledge(self, key, receiver, *, work_id=None, assignment_epoch=None,
                    producer_partition=None, consumed_rows=None, admitted=None, released=None, dispatch=True):
        if type(dispatch) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Delivery dispatch selection must be boolean')
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if previous is not None and producer_partition == previous[2] and self._matches(receiver, previous[1], work_id, assignment_epoch):
                return
            if receiver is not None and key in self._finite_acks and _logical_identity(receiver) == self._finite_acks[key]:
                return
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
        from .delivery_rules import check_prefix
        check_prefix(entry.consumed_rows, entry.row_count, entry.admitted, entry.released,
                     consumed_rows, admitted, released)
        if entry.pending_whole is not None:
            previous = entry.pending_ack
            if previous is not None and (consumed_rows < previous[0] or previous[1] and not admitted
                                         or previous[2] and not released):
                raise DataflowError('INVALID_CONTRACT', 'Pending whole ACK cannot regress its original prefix')
            if previous is None:
                self._check_control_growth(64)
            entry.pending_ack = (consumed_rows, admitted, released)
            return
        producer_exited = self._park_producer_exited(key, entry)
        cleanup = getattr(entry.producer, 'transport_cleanup_confirmed', None)
        producer_cleaned = callable(cleanup) and cleanup() is True
        if producer_cleaned and _binding_snapshot(entry.producer).worker_identity != entry.producer_identity[0]:
            raise DataflowError('FENCED', 'Transport cleanup differs from original producer')
        delta = consumed_rows - entry.consumed_rows
        entry.consumed_rows = consumed_rows
        self._acked += delta
        if entry.edge is not None:
            self._edge_acks[entry.edge] = self._edge_acks.get(entry.edge, 0) + delta
        entry.admitted = admitted
        if admitted and not entry.admission_notified:
            if entry.producer is not None and not producer_exited and not producer_cleaned:
                command = _ack_command(key, entry.producer_identity,
                                       **({'phase': 'input_admitted'} if entry.peer or entry.physical_output else {}))
                entry.producer.send_business(command)
            entry.admission_notified = True
        entry.released = released
        if released and not entry.release_notified and (entry.peer or entry.physical_output) and not entry.domain_retained:
            entry.pending_release = True
            if not producer_cleaned:
                entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='release_body'))
                entry.release_notified = True
        if not (entry.peer or entry.physical_output) and entry.admitted and entry.released:
            del self._inflight[key]
            self._remember(key, entry)
            if entry.edge is None and receiver is not None:
                self._finite_acks[key] = entry.receiver_identity
            parked = self._parked.get(key)
            if parked is not None:
                parked['consumed'] = True
                if entry.producer is not None and not producer_exited: self._credited.add(key)
        if dispatch:
            for target, command in self._dispatch_receiver(entry.receiver_identity) + self._flush_eoi():
                target.send_business(command)

    def release_chunk_material(self, *, domain_id, position):
        """Drop domain custody after the original confirmed consumed boundary.

        The caller is the original driver/cut owner. This requests release of
        only its matching retained deliveries; it neither fabricates a reader
        exit nor returns W. The producer still confirms actual body release.
        """
        from ..contracts.dataflow import _sha256
        _sha256(domain_id, 'Delivery chunk domain')
        if domain_id not in self._domains:
            raise DataflowError('FENCED', 'Delivery domain is outside the sealed plan')
        if (type(position) is not tuple or len(position) != 2
                or any(type(n) is not int or not 0 <= n < 2**63 for n in position)):
            raise DataflowError('INVALID_CONTRACT', 'Invalid original chunk position')
        for key, entry in tuple(self._inflight.items()):
            if entry.chunk_position != (domain_id, *position):
                continue
            entry.domain_retained = False
            if entry.released and not entry.release_notified and (entry.peer or entry.physical_output):
                entry.pending_release = True
                entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='release_body'))
                entry.release_notified = True

    def confirm_release(self, key, producer, *, work_id=None, assignment_epoch=None, producer_partition=None):
        """Accept actual producer exit and return its original physical payload.

        Only a first, authenticated release returns material for retirement.
        This proves no durable consumption or checkpoint progress; consumers
        and producer must already have released their original physical body.
        """
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if previous is not None and len(previous) == 4 and producer_partition == previous[2] and self._matches(producer, previous[0], work_id, assignment_epoch):
                return
        if (entry is None or producer is not entry.producer
                or not self._matches(producer, entry.producer_identity, work_id, assignment_epoch)):
            raise DataflowError('FENCED', 'release is not from original producer binding')
        if entry.payload['producer_partition'] != producer_partition:
            raise DataflowError('FENCED', 'release partition differs from original delivery')
        if not (entry.peer or entry.physical_output) or not entry.pending_release or not entry.released:
            raise DataflowError('INVALID_CONTRACT', 'producer release precedes real reader release')
        del self._inflight[key]
        self._remember(key, entry)
        if entry.chunk_position is not None:
            self._target_last.pop(('chunk', key), None)
        self._trim_recent()
        return entry.payload if entry.physical_output else None

    def begin_operator_custody(self, custody):
        """Bind 13's proof to one absent consumer's actual parked transport.

        No consumption is acknowledged. The caller sends the returned command
        through the original producer endpoint; a lost send retains this same
        bounded responsibility until its distinct physical release arrives.
        """
        from ..contracts.operator_park import (OperatorDeliveryCustody, decode_operator_work_park,
                                             validate_operator_custody_command)
        if type(custody) is not OperatorDeliveryCustody or self._physical.operator_checkpoint is None:
            raise DataflowError('FENCED', 'Independent custody requires the original typed verifier receipt')
        command, receipt = custody.command, custody.park
        validate_operator_custody_command(command)
        checked = decode_operator_work_park(receipt.value, bounds=self._bounds)
        origin = checked.value['origin']
        owner = ((origin['allocation_id'], origin['boot_id']), (origin['work_id'], origin['assignment_epoch']))
        key = command['delivery_id']
        entry = self._inflight.get(key)
        if (checked.receipt_id != receipt.receipt_id or command['park_receipt_id'] != receipt.receipt_id
                or checked.value['plan_id'] != self._physical.plan_id
                or checked.value['plan_revision'] != self._physical.plan_revision
                or (command['work_id'], command['assignment_epoch']) != owner[1]
                or entry is None or entry.producer_identity != owner or entry.receiver_identity is not None
                or entry.peer or entry.admitted or entry.consumed_rows or entry.released
                or key not in self._parked or self._parked[key]['consumed']
                or identity(entry.payload) != command['payload_digest']
                or _logical_identity(entry.producer) != owner
                or entry.producer.execution_view().activity_generation != checked.value['activity_generation']):
            raise DataflowError('FENCED', 'Independent custody differs from its exact absent-reader delivery')
        marker = receipt.receipt_id, command['payload_digest']
        if entry.operator_custody not in (None, marker):
            raise DataflowError('FENCED', 'Independent custody changed its pending original handoff')
        if entry.operator_custody is None:
            self._check_control_growth(len(document(marker)))
            entry.operator_custody = marker
        return entry.producer, dict(command)

    def confirm_operator_custody(self, key, producer, *, park_receipt_id, work_id,
                                assignment_epoch, producer_partition):
        """Retire the transport copy only after its real producer release.

        Independently saved segments now retain the still-unconsumed records.
        The returned descriptor permits original staging retirement; consumer
        ranges, ACK counters and source permissions remain unchanged.
        """
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if (previous is not None and len(previous) == 5 and previous[4][0] == park_receipt_id
                    and previous[2] == producer_partition
                    and self._matches(producer, previous[0], work_id, assignment_epoch)):
                return None
            raise DataflowError('FENCED', 'Independent custody release lacks its original pending transfer')
        if (entry.producer is not producer or not self._matches(producer, entry.producer_identity, work_id, assignment_epoch)
                or entry.operator_custody is None or entry.operator_custody[0] != park_receipt_id
                or entry.receiver_identity is not None or entry.admitted or entry.consumed_rows or entry.released
                or entry.payload['producer_partition'] != producer_partition or key not in self._parked):
            raise DataflowError('FENCED', 'Independent custody release changed its original unconsumed delivery')
        block = validate_transfer_payload(entry.payload)
        self._release_parked_material(key, block.artifact)
        del self._inflight[key]
        self._remember(key, entry)
        return entry.payload

    def chunk_borrows_released(self, *, domain_id, position):
        """Observe consumer borrow exits for one original memory chunk.

        ``position`` is its (split_ordinal, chunk_ordinal). True means every
        registered delivery at that position has its authenticated released
        acknowledgement, including any retained capture/view borrow. Producer
        custody may still remain. This passive query neither releases it nor
        acknowledges source/output publication, returns W, or proves that an
        undispatched chunk completed. 03 must also verify 12's consumed range
        and all original work releases before retiring execution capacity.
        """
        from ..contracts.dataflow import _sha256
        _sha256(domain_id, 'Delivery chunk domain')
        policy = self._physical.chunk_policies.get(domain_id)
        if policy is None or policy.handoff_mode != 'memory_incremental':
            raise DataflowError('FENCED', 'Borrow exit query requires its original sealed memory domain')
        if (type(position) is not tuple or len(position) != 2
                or any(type(n) is not int or not 0 <= n < 2**63 for n in position)):
            raise DataflowError('INVALID_CONTRACT', 'Borrow exit query requires its exact source position')
        return not any(entry.chunk_position == (domain_id, *position) and not entry.released
                       for entry in self._inflight.values())

    def can_cut(self, *, domain_id=None, position=None):
        """Query actual delivery release, never eligibility for active capture.

        The domain query covers dispatched bodies only. Its caller separately
        owns building/ready/active/output responsibilities before returning W.
        A checkpoint may still capture a nonempty memory domain.
        """
        if domain_id is not None or position is not None:
            from ..contracts.dataflow import _sha256
            _sha256(domain_id, 'Delivery chunk domain')
            if domain_id not in self._domains:
                raise DataflowError('FENCED', 'Delivery domain is outside the sealed plan')
            if position is None:
                return not any(entry.chunk_position is not None and entry.chunk_position[0] == domain_id
                               for entry in self._inflight.values())
            if (type(position) is not tuple or len(position) != 2
                    or any(type(n) is not int or not 0 <= n < 2**63 for n in position)):
                raise DataflowError('INVALID_CONTRACT', 'Delivery release requires its exact source position')
            return not any(entry.chunk_position == (domain_id, *position) for entry in self._inflight.values())
        return all(key in self._parked and not (entry.peer or entry.physical_output or entry.pending_release)
                   for key, entry in self._inflight.items())

    def snapshot_acks(self):
        return self._acked, self._edge_acks.copy()

    def snapshot_ack_summaries(self, *, reserve_retained):
        """Freeze the original bounded released identities for one real cut.

        The caller's existing control owner admits construction and retention
        before any tuple/hash copy. The readonly original table includes the
        full identities; two measured copies also cover the smaller sorted
        key/fingerprint projection and its bounded hash workspace.
        """
        from types import MappingProxyType
        if not callable(reserve_retained):
            raise DataflowError('INVALID_CONTRACT', 'ACK summary freeze requires original control admission')
        reserve_retained(MappingProxyType(self._released_peers), copies=2)
        return tuple((key, identity(self._released_peers[key])) for key in sorted(self._released_peers))

    def published(self, sampled_count, *, captured_summaries):
        if type(sampled_count) is not int or not 0 <= sampled_count <= self._acked:
            raise DataflowError('INVALID_CONTRACT', 'published ACK count exceeds its original sampled prefix')
        from ..contracts.dataflow import _sha256
        if type(captured_summaries) is not tuple or len(captured_summaries) > self._peer_history_limit:
            raise DataflowError('INVALID_CONTRACT', 'Published ACK summaries exceed their original closed window')
        previous = None
        for item in captured_summaries:
            if type(item) is not tuple or len(item) != 2:
                raise DataflowError('INVALID_CONTRACT', 'Published ACK summary is not an immutable identity pair')
            key, fingerprint = item
            _sha256(key, 'Published original delivery')
            _sha256(fingerprint, 'Published original summary')
            if previous is not None and key <= previous:
                raise DataflowError('INVALID_CONTRACT', 'Published ACK summaries repeat or reorder original identities')
            previous = key
        # Validate the complete projection before changing either progress or
        # summaries. A later ACK, changed binding or live body remains intact.
        self._acked -= sampled_count
        for key, fingerprint in captured_summaries:
            summary = self._released_peers.get(key)
            if key not in self._inflight and summary is not None and identity(summary) == fingerprint:
                self._forget_released(key)
                if self._finite_acks.get(key) == summary[1]:
                    self._finite_acks.pop(key, None)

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
                    or self._park_proofs.get(key, {}).get('cold_custody') is not None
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
        restored = self._validated_parked(entries)
        if self._inflight or self._parked or self._credited:
            raise DataflowError('FENCED', 'cannot restore over live parked delivery responsibilities')
        self._parked = restored

    def _validated_parked(self, entries, *, confirmed_consumed=False):
        from ..contracts.dataflow import ArtifactRef, _sha256
        from .dataflow_channels import _LEGACY_DELIVERY_KEYS
        if type(entries) is not dict or len(entries) > self._peer_history_limit:
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid original parked delivery window')
        document(entries, self._bounds.max_state_bytes)
        for key, entry in entries.items():
            if type(entry) is not dict or set(entry) != {'payload', 'consumed', 'producer_cut', 'consumer_cut'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'invalid closed parked delivery fact')
            payload = entry['payload']
            if type(payload) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'parked delivery payload must be a document')
            spec = self._edges.get(payload.get('edge_id'))
            if (spec is None or spec.mode != 'durable_incremental' or spec.chunk_domain_id is not None
                    or payload.get('delivery_id') != key or payload.get('route_epoch') != spec.route_epoch
                    or payload.get('producer_partition') not in spec.producer_partitions
                    or payload.get('target_partition') not in spec.consumer_partitions
                    or type(entry['consumed']) is not bool):
                raise DataflowError('CORRUPT_ARTIFACT', 'parked delivery differs from its original sealed route')
            _sha256(key, 'parked delivery identity')
            for name in ('producer_cut', 'consumer_cut'):
                if entry[name] is not None:
                    _sha256(entry[name], 'parked original cut')
            if (entry['producer_cut'] is None or entry['consumed'] != (entry['consumer_cut'] is not None)):
                raise DataflowError('CORRUPT_ARTIFACT', 'restored park lacks its confirmed original cut facts')
            if 'block' in payload:
                block = validate_transfer_payload(payload)
                ref = block.artifact
                if ref is None or block.peer is not None:
                    raise DataflowError('CORRUPT_ARTIFACT', 'parked block lacks reliable original material')
            else:
                if (set(payload) != _LEGACY_DELIVERY_KEYS
                        or any(type(payload[name]) is not int or payload[name] < 0
                               for name in ('sequence', 'route_sequence'))):
                    raise DataflowError('CORRUPT_ARTIFACT', 'invalid legacy original parked record')
                routed = identity(['dataflow-delivery-v3', payload['record_id'], spec.edge_id,
                                   payload['target_partition'], payload['route_sequence']])
                if key != identity(['producer-delivery-v3', payload['producer_partition'], routed]):
                    raise DataflowError('CORRUPT_ARTIFACT', 'legacy parked identity changed its route')
                ref = ArtifactRef(**payload['ref'])
            # An authenticated cold ACK may already have consumed this body
            # and retired its last hold before a lost reply. Its original
            # unpin remains idempotent; missing unconsumed material never does.
            if (ref.store_id != self._store.store_id
                    or not (confirmed_consumed and entry['consumed']) and not self._store.inspect(ref)):
                raise DataflowError('CORRUPT_ARTIFACT', 'parked material is absent from its original store')
        return copy.deepcopy(entries)

    def operator_park_pending(self, endpoint):
        """Whether an actual absent consumer holds this producer's finite window."""
        owner = _logical_identity(endpoint)
        return any(entry.producer_identity == owner and entry.receiver_identity is None
                   and key in self._parked for key, entry in self._inflight.items())

    def operator_park_payloads(self, endpoint):
        """Borrow bounded original undelivered payloads for 13's custody proof."""
        owner = _logical_identity(endpoint)
        return tuple(entry.payload for key, entry in self._inflight.items()
                     if entry.producer_identity == owner and entry.receiver_identity is None
                     and key in self._parked and entry.operator_custody is None)

    def worker_deliveries_drained(self, endpoint):
        """A sibling may still own a body. Neither end of this boot may do so."""
        return (not self._parked and all(entry.producer is not endpoint and entry.receiver is not endpoint
                                         for entry in self._inflight.values()))

    def independent_phase_drained(self):
        """Actual physical deliveries must all settle before phase retirement."""
        return not self._inflight and not self._parked

    def retire_independent_phase_receivers(self):
        """Drop exited receiver metadata, retaining original logical route tails."""
        if self._physical.operator_checkpoint is None or not self.independent_phase_drained():
            raise DataflowError('FENCED', 'Independent receiver retirement still owns physical deliveries')
        self._receiver_status.clear()
        self._whole_inputs.clear()
        self._direct_streams.clear()

    def parked_snapshot(self):
        return copy.deepcopy(self._parked)

    def waiting_for(self, partitions):
        return any(not e['consumed'] and e['payload']['target_partition'] in partitions
                   for e in self._parked.values())

    def parked_consumed(self):
        return all(e['consumed'] for e in self._parked.values())

    def bind_parked_consumer(self, endpoint, partitions):
        owner = self._started_owner(endpoint, partitions)
        retained = [key for key, entry in self._parked.items()
                    if entry['payload']['target_partition'] in partitions]
        endpoint.send_business({'kind': 'park_policy', 'retain_consumed': retained,
                                'work_id': owner[1][0], 'assignment_epoch': owner[1][1]})

    def _started_owner(self, endpoint, partitions):
        snapshot = _binding_snapshot(endpoint)
        if (len(partitions) != 1 or next(iter(partitions)) not in self._partition_stages
                or not snapshot.work_started or snapshot.installed_transport is None
                or snapshot.work is None or snapshot.work[2] != next(iter(partitions))):
            raise DataflowError('FENCED', 'Park binding requires one original started partition')
        owner = _logical_identity(endpoint, snapshot=snapshot)
        from ..contracts.dataflow_codec import compute_whole_work_id
        stage = self._partition_stages[next(iter(partitions))]
        if self._admission_plan is not None and owner[1][0] != compute_whole_work_id(
                self._admission_plan[1], self._physical.plan_revision, stage.stage_id, next(iter(partitions))):
            raise DataflowError('FENCED', 'Park binding differs from the original logical work')
        return owner

    def return_parked_credit(self, endpoint, partitions):
        current = self._started_owner(endpoint, partitions)
        returned = False
        for key, entry in self._parked.items():
            if entry['consumed'] and entry['payload']['producer_partition'] in partitions and key not in self._credited:
                proof = self._park_proofs.get(key, {})
                if proof.get('producer_exited', False) or proof.get('cold_custody') is not None:
                    continue
                active = self._inflight.get(key)
                saved = self._released_peers.get(key)
                owner = self._park_proofs.get(key, {}).get('producer_owner')
                if owner is None:
                    owner = active.producer_identity if active is not None else saved[0] if saved is not None else None
                # Only the still-live original work holds the original lease.
                # A restored work settles saved credit through its verified
                # channel image, never a partition-based ACK to a new epoch.
                if owner is None or owner != current:
                    continue
                endpoint.send_business(_ack_command(key, owner))
                self._credited.add(key)
                returned = True
        if returned:
            endpoint.send_business({'kind': 'resume', 'work_id': current[1][0], 'assignment_epoch': current[1][1]})

    def _park_producer_exited(self, key, delivery, *, snapshot=None):
        """Observe only the retained original endpoint's confirmed physical exit.

        This volatile fact neither acknowledges a lease nor survives a cold
        restore. The original producer and consumer cut proofs still govern
        custody release. A lost socket or a replacement endpoint proves none
        of those facts.
        """
        proof = self._park_proofs.get(key)
        if proof is None or key not in self._parked:
            return False
        if proof.get('producer_exited', False):
            return True
        if delivery is None or delivery.producer is None:
            return False
        owner = delivery.producer_identity
        snapshot = _binding_snapshot(delivery.producer) if snapshot is None else snapshot
        if (owner != proof['producer_owner'] or snapshot.worker_identity != owner[0]):
            raise DataflowError('FENCED', 'Park exit differs from its original physical producer')
        closed = getattr(delivery.producer, 'closed', None)
        if not callable(closed) or closed() is not True:
            return False
        updated = dict(proof, producer_exited=True)
        self._check_control_growth(len(document([key, updated])) - len(document([key, proof])))
        self._park_proofs[key] = updated
        return True

    def redeliver_parked(self, by_partition):
        # Canonical JSON orders object keys, whereas business order comes from
        # the original producer and route sequence.
        ordered = sorted(self._parked.items(), key=lambda pair: tuple(pair[1]['payload'][field]
            for field in ('edge_id', 'producer_partition', 'route_epoch')) + (pair[1]['payload'].get('first_route_sequence', pair[1]['payload'].get('route_sequence', -1)), pair[1]['payload']['target_partition']))
        for key, entry in ordered:
            payload = entry['payload']
            target = by_partition.get(payload['target_partition'])
            if target is not None and not entry['consumed']:
                receiver_owner = self._started_owner(target, (payload['target_partition'],))
                prior = self._inflight.get(key)
                if prior is not None and prior.receiver_identity == receiver_owner:
                    continue  # Already dispatched to this exact live work.
                # Per-edge progress counts only deliveries observed in this
                # driver generation. Cold replay begins with an empty frontier.
                producer_snapshot = (_binding_snapshot(prior.producer)
                    if prior is not None and prior.producer is not None else None)
                producer_exited = self._park_producer_exited(key, prior, snapshot=producer_snapshot)
                original = (prior.producer if not producer_exited and prior is not None and prior.producer is not None
                            and producer_snapshot.work is not None
                            and _logical_identity(prior.producer, snapshot=producer_snapshot) == prior.producer_identity else None)
                producer_owner = prior.producer_identity if original is not None else None
                descriptor = self._descriptor(payload, original, target,
                    producer_identity=producer_owner, receiver_identity=receiver_owner)
                proof = self._park_proofs.get(key)
                if proof is not None:
                    updated = dict(proof, consumer_owner=receiver_owner)
                    self._check_control_growth(len(document([key, updated])) - len(document([key, proof])))
                    self._park_proofs[key] = updated
                self._inflight[key] = _Delivery(original, target, payload['edge_id'], payload=copy.deepcopy(payload),
                    row_count=transfer_from_document(payload['block']).row_count if 'block' in payload else 1,
                    registration=identity(descriptor), producer_identity=producer_owner,
                    receiver_identity=receiver_owner)
                for actual, command in self._dispatch_receiver(self._inflight[key].receiver_identity):
                    actual.send_business(command)
                yield target

    def _park_updates(self, cut_id, partition, frontier, *, captured=False):
        from collections.abc import Mapping
        published = frontier.get('durable_deliveries', {})
        consumed = frontier.get('consumed_deliveries', {})
        if (not isinstance(published, Mapping) or not isinstance(consumed, Mapping)
                or max(len(published), len(consumed)) > self._bounds.max_pending_events):
            raise DataflowError('CORRUPT_ARTIFACT', 'Park proof exceeds its original delivery fact window')
        updates = []
        for key, entry in self._parked.items():
            payload = entry['payload']
            update = {}
            if payload['producer_partition'] == partition:
                proof = self._park_proofs.get(key, {})
                if proof.get('cold_custody') is not None:
                    # Original cold custody is already authenticated by 13.
                    # The resumed producer can have retired this saved debt;
                    # its new frontier cannot replace the original park cut.
                    if key in published and published[key] != payload:
                        raise DataflowError('FENCED', 'Recovered park changed its original delivery material')
                else:
                    if (published.get(key) != payload and (not entry['consumed'] or key in published)
                            and (not captured or key in published)):
                        raise DataflowError('CORRUPT_ARTIFACT', 'park lacks original producer delivery snapshot')
                    if published.get(key) == payload and proof.get('producer') is None:
                        # An abandoned candidate never freezes the only admissible
                        # cut forever. Only a real ACK fixes the original receipt.
                        update['producer_cut'] = cut_id
            if payload['target_partition'] != partition:
                updates.append((key, update))
                continue
            if key in consumed:
                if consumed[key] != self._edges[payload['edge_id']].channel_id:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Park consumption belongs to another original channel')
                update.update(consumed=True, consumer_cut=cut_id)
            elif entry['consumed'] and entry['consumer_cut'] is None and not captured:
                raise DataflowError('CORRUPT_ARTIFACT', 'consumer ACK has no matching input frontier')
            updates.append((key, update))
        growth = sum(len(document([key, {**self._parked[key], **update}]))
                     - len(document([key, self._parked[key]])) for key, update in updates)
        return updates, growth

    def _install_park_updates(self, updates):
        for key, update in updates:
            self._parked[key].update(update)
            if update.get('consumed'):
                entry = self._inflight.pop(key, None)
                if entry is not None:
                    self._remember(key, entry)

    def prove_parked(self, cut_id, partition, frontier):
        updates, growth = self._park_updates(cut_id, partition, frontier)
        self._check_control_growth(growth)
        self._install_park_updates(updates)

    def committed_parked(self, committed):
        """Retire our hold after 13's actual ACK, possibly across generations.

        13 has already authenticated the whole image and transitive material
        closure. A direct material_roots entry is not a closure proof, and a
        later cut need not keep a consumed body or superseded contribution.
        """
        from ..contracts.dataflow import RecoveryImage
        from ..contracts.dataflow_codec import compute_participant_id
        if type(committed) is not RecoveryImage or committed.cut.plan_revision != self._physical.plan_revision:
            raise DataflowError('FENCED', 'park retirement requires its original confirmed recovery image')
        contributions = {(item.cut_id, item.participant_id): item for item in committed.contributions}
        retired, updates = [], {}
        for key, entry in tuple(self._parked.items()):
            payload = entry['payload']
            producer, consumer = payload['producer_partition'], payload['target_partition']
            producer_id = compute_participant_id(self._partition_stages[producer].stage_id, producer)
            consumer_id = compute_participant_id(self._partition_stages[consumer].stage_id, consumer)
            produced = contributions.get((entry['producer_cut'], producer_id))
            consumed = contributions.get((entry['consumer_cut'], consumer_id))
            from ..contracts.dataflow import ArtifactRef
            ref = transfer_from_document(payload['block']).artifact if 'block' in payload else ArtifactRef(**payload['ref'])
            prior = self._park_proofs.get(key, dict(producer_owner=None, consumer_owner=None, producer=None))
            proof = dict(prior)
            cold = proof.get('cold_custody')
            if cold is not None:
                if (cold['producer_cut'] != entry['producer_cut'] or cold['ref'] != asdict(ref)):
                    raise DataflowError('FENCED', 'Recovered park changed its original confirmed custody')
                if not entry['consumed']:
                    continue
                if cold['consumer_cut'] is not None and cold['consumer_cut'] == entry['consumer_cut']:
                    # This consumption was proved by the original cold ACK.
                    # A previous release failure kept its exact park index.
                    retired.append((key, ref))
                elif consumed is not None:
                    self._confirmed_park_owner(committed, consumed, consumer, proof['consumer_owner'])
                    retired.append((key, ref))
                continue
            if proof['producer'] is None and produced is not None:
                owner = self._confirmed_park_owner(committed, produced, producer, prior['producer_owner'])
                proof.update(producer_owner=owner, producer=dict(commit_id=committed.commit_id,
                    cut_id=produced.cut_id, work_id=produced.work_id, allocation_id=produced.allocation_id,
                    boot_id=produced.boot_id, assignment_epoch=produced.assignment_epoch, ref=asdict(ref),
                    completed=produced.completion_ref is not None and
                              committed.completed_work.get(produced.work_id) == produced.completion_ref))
                updates[key] = proof
            receipt = proof['producer']
            if receipt is not None and (receipt['cut_id'] != entry['producer_cut'] or receipt['ref'] != asdict(ref)):
                raise DataflowError('FENCED', 'Park changed its original confirmed producer or material')
            if not entry['consumed'] or receipt is None or consumed is None:
                continue
            self._confirmed_park_owner(committed, consumed, consumer, proof['consumer_owner'])
            if key not in self._credited and not receipt['completed'] and not proof.get('producer_exited', False):
                continue
            retired.append((key, ref))
        growth = sum(len(document([key, proof])) - (len(document([key, self._park_proofs[key]]))
                     if key in self._park_proofs else 0) for key, proof in updates.items())
        self._check_control_growth(growth)
        self._park_proofs.update(updates)
        # A failed release keeps this exact index for a later retry. Each
        # successful release retires only our owner; the confirmed image keeps
        # its independently retained recovery root.
        for key, ref in retired:
            self._release_parked_material(key, ref)

    def _release_parked_material(self, key, ref):
        if self._physical.operator_checkpoint is None:
            self._store.release(ref, owner=self._park_owner(key))
        del self._parked[key]
        self._park_proofs.pop(key, None)
        self._custody_transfers.discard(key)
        self._credited.discard(key)

    def _confirmed_park_owner(self, image, contribution, partition, original):
        """Match the frozen owner, never a later worker with the same partition."""
        if contribution.work_id is None or contribution.allocation_id is None or contribution.assignment_epoch is None:
            raise DataflowError('FENCED', 'Park confirmation lacks its original work and owner')
        owner = ((contribution.allocation_id, contribution.boot_id),
                 (contribution.work_id, contribution.assignment_epoch))
        if original is not None and owner != original:
            raise DataflowError('FENCED', 'Park confirmation changed its original work or physical owner')
        if contribution.cut_id == image.cut.cut_id:
            work = image.cut.work_specs.get(contribution.work_id)
            if (work is None or (work.stage_id, work.partition_id) !=
                    (self._partition_stages[partition].stage_id, partition)
                    or image.cut.work_assignments.get(contribution.work_id) !=
                       (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)):
                raise DataflowError('FENCED', 'Park confirmation differs from the actual frozen cut work')
        return owner

    def restore_finite(self, seals):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        if type(seals) is not dict or len(seals) > len(self._channels):
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid saved finite scope membership')
        document(seals, self._bounds.max_state_bytes)
        prepared = {}
        for key, value in seals.items():
            spec = self._channels.get(key)
            ref = ArtifactRef(**value)
            self._finite_members(spec, ref)
            prepared[key] = ref
        if self.finite_seals and self.finite_seals != prepared:
            raise DataflowError('FENCED', 'cannot restore over a different original finite seal')
        growth = len(document([(channel, asdict(ref)) for channel, ref in prepared.items()]))
        growth -= len(document([(channel, asdict(ref)) for channel, ref in self.finite_seals.items()]))
        self._check_control_growth(growth)
        self.finite_seals = prepared

    def restore_parked_channels(self, prior, *, image=None, assert_recovered_custody=None):
        if type(prior) is not dict or not {'deliveries', 'edge_eoi', 'satisfied_inputs'} <= set(prior):
            raise DataflowError('CORRUPT_ARTIFACT', 'parked channel recovery lacks original domain facts')
        cold = image is not None or assert_recovered_custody is not None
        if cold:
            from ..contracts.dataflow import RecoveryImage
            if (type(image) is not RecoveryImage or not callable(assert_recovered_custody)
                    or image.cut.plan_revision != self._physical.plan_revision):
                raise DataflowError('FENCED', 'Cold park custody requires its original image and recovery assertion')
            # 13 authenticates exact image/residency, strict prior attempt and
            # then 01/08's independent entry-wide physical cleanup gate.
            # This creates no old producer receipt or restored credit.
            if assert_recovered_custody(image, prior) is not None:
                raise DataflowError('FENCED', 'Cold park custody requires the original completed assertion')
        restored = self._validated_parked(prior['deliveries'], confirmed_consumed=cold)
        demand = None
        if cold:
            from .dataflow_channels import read_cut_demand_evidence
            from .demand_evidence import merge_evidence
            demand = merge_evidence(tuple(value for contribution in image.contributions
                if (value := read_cut_demand_evidence(contribution, physical=self._physical,
                    store=self._store, bounds=self._bounds, material_roots=image.material_roots)) is not None), bounds=self._bounds)
        elif prior.get('demand_evidence') is not None:
            raise DataflowError('FENCED', 'Cold demand proof needs its original authenticated image')
        sets = []
        for name, field in (('edge_eoi', 'producer_partitions'), ('satisfied_inputs', 'consumer_partitions')):
            values = prior[name]
            if type(values) is not list or len(values) > self._bounds.max_edges * self._bounds.max_partitions:
                raise DataflowError('CORRUPT_ARTIFACT', 'invalid parked channel membership table')
            document(values, self._bounds.max_state_bytes)
            prepared = set()
            for item in values:
                if (type(item) is not list or len(item) != 2 or any(type(value) is not str for value in item)
                        or item[0] not in self._edges or item[1] not in getattr(self._edges[item[0]], field)
                        or self._edges[item[0]].chunk_domain_id is not None or tuple(item) in prepared):
                    raise DataflowError('CORRUPT_ARTIFACT', 'parked channel fact differs from its sealed members')
                prepared.add(tuple(item))
            sets.append(prepared)
        if (self._inflight or self._parked or self._park_proofs or self._credited or self.edge_eoi
                or self.satisfied_inputs or self._satisfied_consumers):
            raise DataflowError('FENCED', 'cannot restore over live channel responsibilities')
        satisfied = {}
        for edge_id, consumer in sets[1]:
            satisfied.setdefault(edge_id, set()).add(consumer)
        amount = sum(len(document([key, value])) for key, value in restored.items())
        amount += len(document([sorted(values) for values in sets]))
        def cold_proof(entry):
            payload = entry['payload']
            ref = payload['block']['artifact'] if 'block' in payload else payload['ref']
            return dict(producer_owner=None, consumer_owner=None, producer=None,
                cold_custody=dict(commit_id=image.commit_id, cut_id=image.cut.cut_id,
                    producer_cut=entry['producer_cut'], consumer_cut=entry['consumer_cut'], ref=dict(ref)))
        if cold:
            amount += sum(len(document([key, cold_proof(entry)])) for key, entry in restored.items())
        demand_by_input = {}
        if demand is not None:
            from .demand_evidence import validate_sealed_evidence, evidence_document, validate_input_evidence
            demand = validate_sealed_evidence(demand, physical=self._physical, bounds=self._bounds)
            for entry in demand['demand_edges']:
                stream = entry['stream']; pair = stream['edge_id'], stream['target_partition']
                # Current-ACK typed demand rows carry their own proven
                # closure, including retired chunks absent from whole parked
                # tables. A legacy bool/set still supplies no such proof.
                from .streams import exchange_stream_producers
                direct = {row['stream']['producer_partition'] for row in demand['demand_edges']
                          if (row['stream']['edge_id'], row['stream']['target_partition']) == pair}
                if direct == set(exchange_stream_producers(self._edges[pair[0]], pair[1])):
                    validate_input_evidence(demand, self._edges[pair[0]], pair[1])
                    demand_by_input[pair] = demand
                    satisfied.setdefault(pair[0], set()).add(pair[1])
            amount += sum(128 + len(document(evidence_document(v, bounds=self._bounds))) for v in demand_by_input.values())
        amount += len(document([(edge, sorted(parts)) for edge, parts in satisfied.items()]))
        self._check_control_growth(amount)
        proofs = {key: cold_proof(entry) for key, entry in restored.items()} if cold else {}
        self._parked = restored
        self._park_proofs = proofs
        self.edge_eoi, self.satisfied_inputs = sets
        self._satisfied_consumers = satisfied
        self._demand_evidence = demand_by_input
        if cold:
            from ..contracts.dataflow import ArtifactRef
            for key, entry in tuple(restored.items()):
                ref = ArtifactRef(**proofs[key]['cold_custody']['ref'])
                if entry['consumed']:
                    self._release_parked_material(key, ref)
                else:
                    # 13 authenticated this exact ACK's full material closure
                    # and prior physical exits. That closure now owns replay;
                    # retire only the redundant previous driver's direct pin.
                    # The unconsumed delivery and cold proof remain unchanged.
                    self._store.release(ref, owner=self._park_owner(key))

    def record_input_satisfied(self, edge_id, consumer, *, evidence=None):
        """Record original authenticated closure; legacy closure alone grants no R4 proof."""
        from .demand_evidence import record_input_satisfied
        return record_input_satisfied(self, edge_id, consumer, evidence=evidence)

    def output_demand_evidence(self, spec, producer):
        """Project immutable origins and demands only for fully proven real consumers."""
        from .demand_evidence import output_demand_evidence
        return output_demand_evidence(self, spec, producer)

    def consumers_satisfied(self, edge_id, partitions):
        return set(partitions) <= self._satisfied_consumers.get(edge_id, set())

    def close_satisfied_outputs(self, spec, by_partition):
        from .streams import exchange_stream_targets
        for producer in spec.producer_partitions:
            if self.consumers_satisfied(spec.edge_id, exchange_stream_targets(spec, producer)):
                target = by_partition.get(producer)
                if target is not None and not self._output_ended(spec, producer):
                    command = {'kind': 'close_output', 'edge_id': spec.edge_id}
                    if getattr(self._physical, 'operator_checkpoint', None) is not None:
                        evidence = self.output_demand_evidence(spec, producer)
                        if evidence is not None:
                            from ..contracts.dataflow import thaw_json
                            command['demand'] = thaw_json(evidence)
                    yield target, command

    def _output_ended(self, spec, producer):
        member = (spec.edge_id, producer)
        return (member in self.edge_eoi or member in self._output_stops
                or spec.channel_id in self.finite_seals
                or producer in self._finite_completions.get(spec.channel_id, ()))

    def record_output_stopped(self, spec, producer):
        """Preserve an authenticated output tail after every consumer has closed."""
        from .streams import exchange_stream_targets
        if (self._channels.get(spec.channel_id) != spec or spec.chunk_domain_id is not None
                or producer not in spec.producer_partitions
                or not self.consumers_satisfied(spec.edge_id, exchange_stream_targets(spec, producer))):
            raise DataflowError('FENCED', 'Producer stopped without every original consumer closing')
        if self._output_ended(spec, producer):
            return False
        self._check_control_growth(len(document([spec.edge_id, producer])))
        self._output_stops.add((spec.edge_id, producer))
        return True

    def relay_output_stopped(self, spec, producer, by_partition):
        if self.record_output_stopped(spec, producer):
            yield from self._relay_stopped_members(spec, producer, by_partition)

    def _relay_stopped_members(self, spec, producer, by_partition):
        from .streams import exchange_stream_targets
        pending = {}
        for partition in exchange_stream_targets(spec, producer):
            target = by_partition.get(partition)
            if target is not None:
                work, epoch = _logical_identity(target)[1]
                pending[spec.edge_id, producer, partition] = target, {
                    'kind': 'input_drained', 'edge_id': spec.edge_id, 'producer_partition': producer,
                    'work_id': work, 'assignment_epoch': epoch}
        self._check_control_growth(len(document([(key, value[1]) for key, value in pending.items()])))
        self._pending_eoi.update(pending)
        yield from self._flush_eoi()

    def parked_work_ready(self, partitions, exchanges):
        from .streams import exchange_stream_targets, exchange_stream_producers
        if self.waiting_for(partitions):
            return True
        for spec in exchanges:
            if (spec.mode == 'finite_sealed' and spec.channel_id in self.finite_seals
                    and any(p in partitions and (spec.edge_id, p) not in self._finished_input_ports
                            and (spec.edge_id, p) not in self.satisfied_inputs
                            for p in spec.consumer_partitions)):
                return True  # The original sealed input still has work at this consumer.
            if any(p in partitions and not self._output_ended(spec, p)
                    and self.consumers_satisfied(spec.edge_id, exchange_stream_targets(spec, p))
                    for p in spec.producer_partitions):
                return True  # Apply the pending close to the original producer.
            if any(p in partitions and self.consumers_satisfied(spec.edge_id, (p,))
                    and all(self._output_ended(spec, source) for source in exchange_stream_producers(spec, p))
                    for p in spec.consumer_partitions):
                return True  # Replay the stopped tail after any parked data.
        return False

    def record_finite_completion(self, spec, completion, *, store):
        from demiflow.execution.exchange.dataflow_channels import seal_scope
        from ..contracts.dataflow import ProducerCompletion
        if (self._channels.get(spec.channel_id) != spec or spec.mode != 'finite_sealed'
                or spec.chunk_domain_id is not None or store is not self._store
                or type(completion) is not ProducerCompletion or completion.status != 'succeeded'
                or completion.partition_id not in spec.producer_partitions
                or completion.generation != spec.route_epoch
                or completion.manifest_ref.store_id != self._store.store_id
                or not store.inspect(completion.manifest_ref)):
            raise DataflowError('INVALID_CONTRACT', 'finite completion differs from its original succeeded producer')
        members = self._finite_completions.get(spec.channel_id, {})
        producer = completion.partition_id
        if producer in members and members[producer] != completion:
            raise DataflowError('INVALID_CONTRACT', 'conflicting finite producer completion')
        growth = 0 if producer in members else len(document([spec.channel_id, [producer, asdict(completion)]]))
        if spec.channel_id not in self.finite_seals:
            # Preserve space for the final real seal before accepting its last
            # member. Its material size is bounded independently by the store.
            from ..contracts.record_codec import SEAL_MEDIA_TYPE
            growth += len(document([spec.channel_id, dict(store_id=store.store_id, key='f' * 64,
                digest='f' * 64, size_bytes=2**63-1, media_type=SEAL_MEDIA_TYPE)]))
        self._check_control_growth(growth)
        members = self._finite_completions.setdefault(spec.channel_id, {})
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
        if (self._edges.get(spec.edge_id) != spec or spec.chunk_domain_id is not None
                or payload['edge_id'] != spec.edge_id or payload['route_epoch'] != spec.route_epoch
                or producer not in spec.producer_partitions or target_id not in spec.consumer_partitions):
            raise DataflowError('FENCED', 'EOI differs from actual target membership')
        if member in self._output_stops:
            raise DataflowError('FENCED', 'producer reported EOF after stopped tail')
        previous = self._target_eoi.get(key)
        if previous is not None:
            if previous != payload:
                raise DataflowError('FENCED', 'EOI changed the original target tail')
            return
        if key in self._direct_streams:
            # The live sender has retired every credit up to this tail. The
            # receiver verifies its own contiguous frontier before applying EOF.
            _, _, route, _ = self._direct_streams[key]
            if any(by_partition[p].logical_worker_identity[1] != (
                    route[role + '_work_id'], route[role + '_assignment_epoch'])
                    for role, p in (('producer', producer), ('receiver', target_id))):
                raise DataflowError('FENCED', 'Direct tail changed its original work')
            tail = payload['last_route_sequence']
            before = self._target_last.get(key)
            if before is not None and (tail is None or tail < before):
                raise DataflowError('FENCED', 'Direct tail precedes its recovered frontier')
            delta = (0 if tail is None else tail + 1) - (0 if before is None else before + 1)
            self._acked += delta
            self._edge_acks[spec.edge_id] = self._edge_acks.get(spec.edge_id, 0) + delta
            self._target_last[key] = tail
        if payload['last_route_sequence'] != self._target_last.get(key):
            raise DataflowError('FENCED', 'EOI tail differs from issued target deliveries')
        self._check_control_growth(2 * len(document([key, payload])) + 256)
        self._target_eoi[key] = dict(payload)
        if all((*member, target) in self._target_eoi for target in spec.consumer_partitions):
            self.edge_eoi.add(member)
        from .streams import exchange_stream_targets
        if payload['last_route_sequence'] is None and target_id not in exchange_stream_targets(spec, producer):
            # Keep the producer's original complete target evidence. A
            # forward peer with no data route needs no business notification.
            return
        target = by_partition.get(target_id)
        if target is not None:
            work, epoch = _logical_identity(target)[1]
            self._pending_eoi[key] = target, dict(payload, kind='edge_eoi', work_id=work, assignment_epoch=epoch)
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

    def _finished_members(self, partition, state):
        values = state.get('finished_ports', ())
        if (type(values) not in (tuple, list) or len(values) > self._bounds.max_edges
                or any(type(edge) is not str or partition not in self._input_partitions.get(edge, ()) for edge in values)
                or len(set(values)) != len(values)):
            raise DataflowError('FENCED', 'Finished input differs from its original graph consumer')
        return {(edge, partition) for edge in values}

    def observe_finished_ports(self, partition, state):
        # Rebuilt from the authenticated original frontier; a seal is not EOI.
        added = self._finished_members(partition, state) - self._finished_input_ports
        self._check_control_growth(len(document(sorted(added))) if added else 0)
        self._finished_input_ports.update(added)

    def prove_frontier(self, cut_id, partition, state, *, work_id, assignment_epoch):
        """Install tentative same-cut facts after 13 authenticates their owner.

        The caller compares the original contribution with its frozen cut.
        Candidate-wide coverage remains with prove_local_boundaries at commit;
        these facts alone never confirm publication or retire parked material.
        """
        from ..contracts.dataflow import _sha256
        from ..contracts.dataflow_codec import compute_whole_work_id
        from collections.abc import Mapping
        _sha256(cut_id, 'original frontier cut')
        _sha256(work_id, 'original frontier work')
        stage = self._partition_stages.get(partition)
        if (stage is None or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63
                or not isinstance(state, Mapping)):
            raise DataflowError('FENCED', 'frontier lacks its original whole-work binding')
        if self._admission_plan is not None and work_id != compute_whole_work_id(
                self._admission_plan[1], self._physical.plan_revision, stage.stage_id, partition):
            raise DataflowError('FENCED', 'frontier names another action or a chunk work')
        for name, direction in (('closed_inputs', 'consumer_partitions'), ('finished_ports', 'consumer_partitions'),
                                ('emitted_eoi', 'producer_partitions')):
            values = state.get(name, ())
            if (type(values) not in (tuple, list) or len(values) > len(self._edges)
                    or any(type(edge) is not str or edge not in self._edges
                           or partition not in getattr(self._edges[edge], direction)
                           or self._edges[edge].chunk_domain_id is not None for edge in values)
                    or len(values) != len(set(values))):
                raise DataflowError('FENCED', 'frontier facts differ from original sealed channel direction')
        # Business continues after local capture. A later live EOI or delivery
        # ACK is not a claim made by this saved frontier. 13 projects candidate
        # residency from the original saved contributions before publication.
        finished = self._finished_members(partition, state) - self._finished_input_ports
        satisfied = {(edge, partition) for edge in state.get('closed_inputs', ())} - self.satisfied_inputs
        updates, growth = self._park_updates(cut_id, partition, state, captured=True)
        growth += sum(len(document(sorted(values))) for values in (finished, satisfied) if values)
        self._check_control_growth(growth)
        self._install_park_updates(updates)
        self._finished_input_ports.update(finished)
        self.satisfied_inputs.update(satisfied)

    def launch_parked(self, assignments, by_partition, exchanges):
        from .streams import exchange_stream_targets
        assignments = tuple(assignments)
        launched = {partition: endpoint for endpoint, partitions in assignments for partition in partitions}
        if any(by_partition.get(partition) is not endpoint for partition, endpoint in launched.items()):
            raise DataflowError('FENCED', 'Park launch differs from the original current bindings')
        for endpoint, partitions in assignments:
            self.bind_parked_consumer(endpoint, partitions)
            for edge in exchanges:
                if any(p in partitions and not self._output_ended(edge, p)
                        and all((edge.edge_id, target) in self.satisfied_inputs
                                for target in exchange_stream_targets(edge, p))
                        for p in edge.producer_partitions):
                    endpoint.send_business({'kind': 'close_output', 'edge_id': edge.edge_id})
            self.return_parked_credit(endpoint, partitions)
        yield from self.redeliver_parked(launched)
        for target, command in self.replay_edge_eoi(launched, exchanges):
            target.send_business(command)
        for target, command in self.replay_stopped_outputs(launched, exchanges):
            target.send_business(command)

    def restore_target_progress(self, spec, producer, tails):
        """Restore issued ordinals from a verified original worker frontier.

        A parked producer can restart after its last data block but before EOI.
        This restores only the observed output coordinate, never consumption,
        physical release or end of input. Older images cannot rewind a live
        coordinate when the same owner is revisited during phase rotation.
        """
        if (self._edges.get(spec.edge_id) != spec or producer not in spec.producer_partitions or type(tails) is not dict
                or not set(tails) <= set(spec.consumer_partitions)
                or any(type(last) is not int or not 0 <= last < 2**63 for last in tails.values())):
            raise DataflowError('CORRUPT_ARTIFACT', 'Restored output progress differs from its original channel')
        updates = {}
        for target, last in tails.items():
            key = spec.edge_id, producer, target
            previous = self._target_last.get(key)
            if previous is None or last > previous:
                if key in self._target_eoi:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Restored progress exceeds the original completed tail')
                updates[key] = last
        self._check_control_growth(len(document(list(updates.items()))))
        self._target_last.update(updates)

    def _only_finite_registrations(self):
        """Recognize original finite input offers with no live producer body."""
        for key, entry in self._inflight.items():
            offer = entry.offer
            if (entry.edge is not None or entry.payload is not None or entry.producer is not None
                    or entry.pending_release or entry.receiver_identity is None or not offer
                    or offer.get('kind') != 'finite_input' or offer.get('delivery_id') != key):
                return False
            spec = self._edges.get(offer.get('edge_id'))
            if (spec is None or spec.mode != 'finite_sealed'
                    or entry.registration != identity(dict(payload=offer, producer=None, receiver=entry.receiver_identity))):
                return False
        return True

    def restore_operator_prefix(self, fact):
        """Install 13-verified forward progress before new physical dispatch.

        Old bodies are replayed by the granted consumer work. This updates
        only the original transport tail, so a later real EOF is checked
        against both that prefix and subsequent live deliveries.
        """
        from ..contracts.operator_routes import require_operator_incremental, operator_route_targets
        if 'finite' in fact:
            spec = self._channels.get(fact['channel_id'])
            return self.record_finite_completion(spec, fact['finite'], store=self._store)
        stream = fact['stream']
        spec = self._edges.get(stream['edge_id'])
        if spec is None:
            raise DataflowError('FENCED', 'Independent prefix has no original channel')
        require_operator_incremental(spec)
        producer, target, through = fact['producer_partition'], stream['target_partition'], fact['through']
        if (producer not in spec.producer_partitions or target not in spec.consumer_partitions
                or target not in operator_route_targets(spec, producer)
                or stream['route_epoch'] != spec.route_epoch or type(through) is not int or through < 0
                or type(fact['finished']) is not bool):
            raise DataflowError('FENCED', 'Independent prefix differs from its original inactive channel')
        key = stream['edge_id'], producer, target
        tail = None if through == 0 else through - 1
        if self._inflight:
            # 13 has verified the original producer and coverage again at
            # dispatch. Other finite inputs may already be registered. Only
            # acknowledge the existing open memory tail, without installing it.
            if (spec.mode == 'memory_incremental' and through and not fact['finished']
                    and fact.get('emitted_eoi') is False and self._target_last.get(key) == tail
                    and key not in self._target_eoi and not self._output_ended(spec, producer)
                    and not self.consumers_satisfied(spec.edge_id, (target,))
                    and self._only_finite_registrations()):
                return
            raise DataflowError('FENCED', 'Independent prefix differs from its original inactive channel')
        if key in self._target_last and self._target_last[key] != tail:
            raise DataflowError('FENCED', 'Independent prefix cannot replace observed transport progress')
        if through:
            self.restore_target_progress(spec, producer, {target: tail})
        if fact['finished']:
            self.restore_target_eoi((dict(scope='edge', edge_id=spec.edge_id,
                producer_partition=producer, target_partition=target, route_epoch=spec.route_epoch,
                last_route_sequence=tail),))
            self.edge_eoi.add((spec.edge_id, producer))

    def restore_target_eoi(self, payloads):
        """Install only already verified original per-target recovery evidence."""
        updates = {}
        for payload in payloads:
            validate_edge_eoi(payload)
            spec = self._edges.get(payload['edge_id'])
            if (spec is None or payload['route_epoch'] != spec.route_epoch
                    or payload['producer_partition'] not in spec.producer_partitions
                    or payload['target_partition'] not in spec.consumer_partitions):
                raise DataflowError('FENCED', 'restored target EOI is outside its sealed channel')
            key = payload['edge_id'], payload['producer_partition'], payload['target_partition']
            previous = updates.get(key, self._target_eoi.get(key))
            if previous is not None and previous != payload:
                raise DataflowError('FENCED', 'restored target EOI conflicts with original tail')
            last = self._target_last.get(key)
            if last is not None and (payload['last_route_sequence'] is None or last > payload['last_route_sequence']):
                raise DataflowError('FENCED', 'restored target EOI precedes an original observed delivery')
            updates[key] = dict(payload)
            if len(updates) > self._bounds.max_edges * self._bounds.max_partitions ** 2:
                raise DataflowError('BUDGET_EXCEEDED', 'restored target EOI exceeds sealed stream membership')
            document(list(updates.items()), self._bounds.max_state_bytes)
        self._check_control_growth(2 * len(document(list(updates.items()))))
        self._target_eoi.update(updates)
        self._target_last.update((key, payload['last_route_sequence']) for key, payload in updates.items())

    def replay_edge_eoi(self, by_partition, specs):
        """Replay exact target facts; an edge-level EOF is not target evidence."""
        from .streams import exchange_stream_targets
        for edge_id, producer in self.edge_eoi:
            spec = next((item for item in specs if item.edge_id == edge_id), None)
            if spec is None:
                raise DataflowError('FENCED', 'restored edge EOI has no sealed exchange')
            for partition in exchange_stream_targets(spec, producer):
                target = by_partition.get(partition)
                if target is None: continue
                key = edge_id, producer, partition
                payload = self._target_eoi.get(key)
                if payload is None or payload['route_epoch'] != spec.route_epoch:
                    raise DataflowError('CORRUPT_ARTIFACT', 'target EOI lacks original tail evidence')
                work, epoch = _logical_identity(target)[1]
                self._check_control_growth(len(document([key, payload])) + 128)
                self._pending_eoi[key] = target, dict(payload, kind='edge_eoi', work_id=work, assignment_epoch=epoch)
        return self._flush_eoi()

    def replay_stopped_outputs(self, by_partition, exchanges):
        """Replay the original stopping proofs to current live consumers."""
        for edge_id, producer in sorted(self._output_stops):
            spec = next(x for x in exchanges if x.edge_id == edge_id)
            yield from self._relay_stopped_members(spec, producer, by_partition)
