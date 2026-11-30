"""Driver-process control plane for deliveries. Payloads stay at the peer or store."""
from __future__ import annotations

import copy
from dataclasses import asdict, dataclass, field

from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity


@dataclass(slots=True)
class _Delivery:
    producer: object
    receiver: object
    edge: str | None
    peer: bool = False
    pending_release: bool = False
    producer_identity: tuple | None = field(init=False)
    receiver_identity: tuple | None = field(init=False)

    def __post_init__(self):
        self.producer_identity = _logical_identity(self.producer)
        self.receiver_identity = _logical_identity(self.receiver)


def _logical_identity(endpoint):
    if endpoint is None:
        return None
    identity_value = endpoint.logical_worker_identity
    if identity_value[1] is None:
        raise DataflowError('FENCED', 'Delivery requires the original active logical work')
    return identity_value


def _ack_command(key, owner, **fields):
    work, epoch = owner[1]
    return dict(kind='ack', delivery_id=key, work_id=work, assignment_epoch=epoch, **fields)


class DeliveryExchange:
    def __init__(self):
        self._inflight = {}
        self._released_peers = {}
        self._peer_history_limit = 0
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
        self.finite_seals = {}

    def _require_new(self, key):
        if key in self._inflight or key in self._parked or key in self._released_peers:
            raise DataflowError("INVALID_CONTRACT", "duplicate in-flight delivery")

    def terminal(self, key, producer):
        self._require_new(key)
        self._inflight[key] = _Delivery(producer, None, 'terminal')

    def route(self, payload, spec, producer, by_partition, *, parking, bounds):
        key = payload['delivery_id']
        self._require_new(key)
        if (spec is None or payload['producer_partition'] not in spec.producer_partitions
                or payload['target_partition'] not in spec.consumer_partitions):
            raise DataflowError("FENCED", "delivery is outside physical channel membership")
        target = by_partition.get(payload['target_partition'])
        output = (spec.edge_id, payload['producer_partition'])
        if output in self.edge_eoi or output in self._output_stops:
            raise DataflowError('FENCED', 'Delivery follows the original producer tail')
        if parking and spec.mode == 'durable_incremental':
            if 'ref' not in payload or 'peer' in payload:
                raise DataflowError('INVALID_CONTRACT', 'only durable records can transfer to an absent stage')
            if len(self._parked) >= bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'parked delivery window exceeds event budget')
            entry = {'payload': dict(payload), 'consumed': False, 'producer_cut': None, 'consumer_cut': None}
            self._parked[key] = entry
            try:
                document(self._parked, bounds.max_state_bytes)
            except Exception:
                del self._parked[key]
                raise
        elif target is None:
            raise DataflowError('INVALID_CONTRACT', 'streaming consumer is absent without a durable park owner')
        # An absent consumer is bound only when its partition is resident.
        # Do not keep a retired producer endpoint alive across a parked wave.
        peer = spec.mode == 'memory_incremental' and 'peer' in payload
        if peer:
            self._peer_history_limit = bounds.max_pending_events
        self._inflight[key] = _Delivery(producer if target is not None else None, target, spec.edge_id, peer)
        if target is not None:
            target.send_business(dict(payload, kind='data'))
        return target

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

    def acknowledge(self, key, receiver):
        entry = self._inflight.get(key)
        if (entry is None and receiver is not None and key in self._finite_acks
                and receiver.logical_worker_identity == self._finite_acks[key]):
            return
        if (entry is None and receiver is not None and key in self._released_peers
                and _logical_identity(receiver) == self._released_peers[key][1]):
            return
        if (entry is None or receiver is not entry.receiver
                or _logical_identity(receiver) != entry.receiver_identity
                or receiver is None and key in self._parked):
            raise DataflowError("FENCED", "ack is not from the expected consumer")
        if entry.pending_release:
            return
        self._acked += 1
        if entry.edge is not None:
            self._edge_acks[entry.edge] = self._edge_acks.get(entry.edge, 0) + 1
        if entry.peer:
            # A decoded socket record no longer borrows its sender's bytes.
            # Its credit can return, but the sender still owes actual release.
            entry.pending_release = True
            entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='input_admitted'))
            entry.producer.send_business(_ack_command(key, entry.producer_identity, phase='release_body'))
            return
        del self._inflight[key]
        if entry.edge is None and receiver is not None:
            self._finite_acks[key] = receiver.logical_worker_identity
        parked = self._parked.get(key)
        if parked is not None:
            parked['consumed'] = True
        if entry.producer is not None:
            entry.producer.send_business(_ack_command(key, entry.producer_identity))
            if parked is not None:
                self._credited.add(key)

    def confirm_release(self, key, producer):
        entry = self._inflight.get(key)
        if entry is None:
            previous = self._released_peers.get(key)
            if previous is not None and _logical_identity(producer) == previous[0]:
                return
        if (entry is None or producer is not entry.producer
                or _logical_identity(producer) != entry.producer_identity):
            raise DataflowError('FENCED', 'release is not from the original producer')
        if not entry.peer or not entry.pending_release:
            raise DataflowError('INVALID_CONTRACT', 'producer release precedes consumer admission')
        self._released_peers[key] = (entry.producer_identity, entry.receiver_identity)
        del self._inflight[key]
        if len(self._released_peers) > self._peer_history_limit:
            self._released_peers.pop(next(iter(self._released_peers)))

    def can_cut(self):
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
            ref = ArtifactRef(**payload['ref'])
            if ref not in roots:
                raise DataflowError('CORRUPT_ARTIFACT', 'Committed parked custody lacks its exact material root')
            producer.send_business({'kind': 'parked_delivery_custody', 'work_id': work_id,
                'assignment_epoch': epoch, 'delivery_id': key, 'ref': payload['ref'],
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
            for field in ('edge_id', 'producer_partition', 'route_epoch', 'route_sequence', 'target_partition')))
        for key, entry in ordered:
            payload = entry['payload']
            target = by_partition.get(payload['target_partition'])
            if target is not None and not entry['consumed']:
                prior = self._inflight.get(key)
                # Per-edge progress counts only deliveries observed in this
                # driver generation. Cold replay begins with an empty frontier.
                self._inflight[key] = _Delivery(None, target, prior.edge if prior is not None else None)
                target.send_business(dict(payload, kind='data'))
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

    @staticmethod
    def _relay_stopped_members(spec, producer, by_partition):
        for partition in spec.consumer_partitions:
            target = by_partition.get(partition)
            if target is not None:
                yield target, {'kind': 'input_drained', 'edge_id': spec.edge_id, 'producer_partition': producer}

    def parked_work_ready(self, partitions, exchanges):
        if self.waiting_for(partitions):
            return True
        for spec in exchanges:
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
        member = (spec.edge_id, payload['producer_partition'])
        if member in self._output_stops:
            raise DataflowError('FENCED', 'Producer reported EOF after its stopped tail')
        if member in self.edge_eoi:
            return
        self.edge_eoi.add(member)
        for target_id in spec.consumer_partitions:
            target = by_partition.get(target_id)
            if target is not None:
                yield target, dict(payload, kind='edge_eoi')

    def prove_frontier(self, cut_id, partition, state):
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
        for edge_id, producer in sorted(self.edge_eoi):
            spec = next(x for x in exchanges if x.edge_id == edge_id)
            for partition in spec.consumer_partitions:
                target = by_partition.get(partition)
                if target is not None:
                    target.send_business({'kind': 'edge_eoi', 'edge_id': edge_id, 'producer_partition': producer})
        for target, command in self.replay_stopped_outputs(by_partition, exchanges):
            target.send_business(command)

    def replay_stopped_outputs(self, by_partition, exchanges):
        """Replay the original stopping proofs to current live consumers."""
        for edge_id, producer in sorted(self._output_stops):
            spec = next(x for x in exchanges if x.edge_id == edge_id)
            yield from self._relay_stopped_members(spec, producer, by_partition)
