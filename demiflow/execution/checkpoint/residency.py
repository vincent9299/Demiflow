"""Validate and encode original residency cut proofs without owning live phase state."""
from __future__ import annotations

from dataclasses import asdict
from demiflow.execution.contracts.recovery_contract import document

import json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import compute_participant_id
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.scheduler.residency import partition_phases

FINITE_SCHEMA = 'demiflow.finite_residency.v1'
FINITE_WAVE_SCHEMA = 'demiflow.finite_residency.v2'
DURABLE_SCHEMA = 'demiflow.durable_residency.v1'
PARTITION_SCHEMA = 'demiflow.durable_residency.v2'
SCHEMAS = (DURABLE_SCHEMA, PARTITION_SCHEMA)


def finite_pending_participants(physical, residency, *, error_code):
    """Validate the original driver's explicit, bounded not-yet-dispatched set."""
    fields = {'schema', 'active_stages', 'completed_stages', 'phase_complete',
              'finite_seals', 'satisfied_source_splits', 'pending_partitions'}
    def reject():
        raise DataflowError(error_code, 'Invalid explicit finite-wave pending membership')
    if (type(residency) is not dict or set(residency) != fields
            or residency['schema'] != FINITE_WAVE_SCHEMA
            or type(residency['phase_complete']) is not bool):
        reject()
    stages = {stage.stage_id for stage in physical.stages}
    for name in ('active_stages', 'completed_stages'):
        values = residency[name]
        if (type(values) is not list or any(type(value) is not str for value in values)
                or len(values) != len(set(values)) or not set(values) <= stages):
            reject()
    pending = residency['pending_partitions']
    if (type(pending) is not list
            or len(pending) > sum(len(stage.partitions) for stage in physical.stages)
            or any(type(part) is not str for part in pending)
            or pending != sorted(set(pending))
            or not set(pending) <= member_partitions(physical, residency, 'active')
            or residency['phase_complete'] and pending):
        reject()
    return set(participant_ids(physical, pending))


def participants_for(physical, stages):
    return tuple(compute_participant_id(s.stage_id, p) for s in physical.stages
                 if s.stage_id in stages for p in s.partitions)

def validate_recovered_residency(physical, cut, contributions, residency, *,
                                 facts=(), artifacts=None, current_commit, image=None):
    """Every inherited contribution must be an unchanged earlier ACKed fact.

    Its origin cut/boot is retained. No synthetic initial worker is admitted.
    Old v3 cuts without residency continue to require the full participant table.
    """
    from demiflow.execution.contracts.checkpoint import contribution_json as _contribution_json, artifact_from_json as _artifact_from_json
    def reject(message):
        raise DataflowError('CORRUPT_ARTIFACT', message)
    wave = type(residency) is dict and residency.get('schema') == FINITE_WAVE_SCHEMA
    pending_ids = (finite_pending_participants(physical, residency, error_code='CORRUPT_ARTIFACT')
                   if wave else set())
    if (not wave and (type(residency) is not dict or set(residency) - {'satisfied_source_splits'} != {
            'schema', 'active_stages', 'completed_stages', 'phase_complete', 'finite_seals'}
            or residency['schema'] != FINITE_SCHEMA or type(residency['phase_complete']) is not bool)):
        reject('invalid residency cut schema')
    satisfied = residency.get('satisfied_source_splits', [])
    if (not isinstance(satisfied, list) or any(type(s) is not str for s in satisfied)
            or len(set(satisfied)) != len(satisfied)
            or not set(satisfied) <= {s.split_id for s in physical.splits}):
        reject('residency input completion names undeclared source splits')
    active, completed = residency['active_stages'], residency['completed_stages']
    all_stages = {s.stage_id for s in physical.stages}
    if (not isinstance(active, list) or not active or not isinstance(completed, list)
            or len(set(active)) != len(active) or len(set(completed)) != len(completed)
            or set(active) & set(completed) or not set(active + completed) <= all_stages):
        reject('invalid active/completed residency stages')
    active_ids = set(participants_for(physical, active))
    carried_ids = set(participants_for(physical, completed))
    if wave:
        if image is None:
            reject('finite waves require their original logical-work recovery image')
        present = {c.participant_id for c in contributions}
        current = {c.participant_id for c in contributions if c.cut_id == cut.cut_id}
        inherited = {c.participant_id for c in contributions if c.cut_id != cut.cut_id}
        completed_ids = {c.participant_id for c in contributions if c.work_id in image.completed_work}
        if (len(present) != len(contributions) or current != set(cut.participants)
                or not current <= active_ids or not inherited <= completed_ids
                or present & pending_ids or present | pending_ids != active_ids | carried_ids):
            reject('residency participant set differs from actual dispatched and pending work')
    elif (not _matches_active_phase(cut, contributions, active_ids, image)
            or {c.participant_id for c in contributions} != active_ids | carried_ids
            or len(contributions) != len(active_ids | carried_ids)):
        reject('residency participant set differs from actual stages')
    if cut.final and (not residency['phase_complete'] or set(active + completed) != all_stages):
        reject('final residency cut precedes completion of every stage')
    if image is not None:
        _validate_completed_projection(physical, image, cut, current_commit,
            member_partitions(physical, residency, 'completed'),
            member_partitions(physical, residency, 'active'), residency['phase_complete'])
    else:
        origins = {}
        required_origins = {(c.cut_id, c.participant_id) for c in contributions
                            if c.participant_id not in active_ids}
        completed_proofs = set()
        for fact in facts:
            if fact['commit_id'] == current_commit or fact['sequence'] >= cut.sequence:
                continue
            ref = ((fact.get('prepared') or {}).get('state') or {}).get('dataflow-cut-v3')
            if ref is None:
                continue
            previous = artifacts.read(ref)
            old_cut = previous.get('cut', {})
            for c in previous.get('contributions', ()):
                if ((c['cut_id'], c['participant_id']) in required_origins
                        and c['cut_id'] == old_cut.get('cut_id')
                        and c['participant_id'] in old_cut.get('participants', ())):
                    origins[(c['cut_id'], c['participant_id'])] = c
            old = previous.get('residency')
            if old and old.get('phase_complete'):
                completed_proofs.update(set(old['active_stages']) & set(completed))
        if not set(completed) <= completed_proofs:
            reject('retired stages lack an ACKed completion cut')
        for contribution in contributions:
            if contribution.participant_id in active_ids:
                if contribution.cut_id != cut.cut_id:
                    reject('active contribution belongs to a different cut')
            elif origins.get((contribution.cut_id, contribution.participant_id)) != _contribution_json(
                    contribution, bounds=physical.bounds):
                reject('inherited contribution differs from its original ACKed worker fact')
    finite_ids = {e.channel_id for e in physical.exchanges if e.mode == 'finite_sealed'}
    seals = residency['finite_seals']
    if type(seals) is not dict or not set(seals) <= finite_ids:
        reject('residency carries an undeclared finite channel')
    for ref in seals.values():
        _artifact_from_json(ref)

def member_partitions(physical, value, name):
    if value.get('schema') == PARTITION_SCHEMA:
        return set(value[name + '_partitions'])
    return {p for stage in physical.stages if stage.stage_id in value[name + '_stages']
            for p in stage.partitions}

def participant_ids(physical, partitions):
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    return tuple(compute_participant_id(s.stage_id, p) for s in physical.stages
                 for p in s.partitions if p in partitions)

def frontier(contribution, partition, store, bounds, *, image=None, physical=None):
    if contribution.completion_ref is not None:
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        from demiflow.execution.exchange.dataflow_channels import read_completion_frontiers
        ref = contribution.completion_ref
        if physical is None or (image is not None and ref not in image.material_roots):
            raise DataflowError('CORRUPT_ARTIFACT', 'Whole channel frontier lacks its original material proof')
        value = decode_wire(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)),
                            type_name='WorkCompletion', bounds=bounds)
        if (value.partition_id != partition or value.work_id != contribution.work_id
                or (value.allocation_id, value.boot_id, value.assignment_epoch)
                != (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Whole channel frontier belongs to another work owner')
        closed, emitted, deliveries, consumed, tails = set(), set(), {}, {}, {}
        complete_tails = True
        for doc in read_completion_frontiers(value, physical=physical, store=store, bounds=bounds).values():
            closed.update(doc['closed_inputs'])
            emitted.update(doc['emitted_eoi'])
            deliveries.update(doc['durable_deliveries'])
            consumed.update(doc['consumed_deliveries'])
            if 'transport_tails' not in doc:
                complete_tails = False
            else:
                tails.update(doc['transport_tails'])
        return {'closed_inputs': sorted(closed), 'emitted_eoi': sorted(emitted),
                'durable_deliveries': deliveries, 'consumed_deliveries': consumed,
                **({'transport_tails': tails} if complete_tails else {})}
    ref = contribution.operator_states.get(identity(['worker-frontier', partition]))
    if ref is None or (image is not None and ref not in image.material_roots):
        raise DataflowError('CORRUPT_ARTIFACT', 'parked worker lacks its actual frontier')
    value = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_state_bytes)))
    if value.get('schema') in ('demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6',
                              'demiflow.worker-frontier.v7'):
        from ..contracts.worker_frontier import worker_frontier_roots
        worker_frontier_roots(value, bounds=bounds)
    return value


def _validate_completed_projection(physical, image, cut, commit_id, archived, active, phase_complete):
    if image.cut != cut or image.commit_id != commit_id:
        raise DataflowError('CORRUPT_ARTIFACT', 'Residency does not belong to this recovery image')
    by_participant = {c.participant_id: c for c in image.contributions}
    required = archived | (active if phase_complete else set())
    required_participants = set(participant_ids(physical, required))
    terminal = {participant for participant, c in by_participant.items() if c.work_id in image.completed_work}
    if not required_participants <= terminal:
        raise DataflowError('CORRUPT_ARTIFACT', 'Residency claims work without corresponding natural completion')


def _matches_active_phase(cut, contributions, phase_participants, image):
    inherited_completed = set()
    if image is not None:
        inherited_completed = {item.participant_id for item in contributions
                                if item.cut_id != cut.cut_id and item.work_id in image.completed_work}
    return set(cut.participants) == phase_participants - inherited_completed


def residency_material_roots(residency):
    from demiflow.execution.contracts.checkpoint import artifact_from_json
    if residency is None:
        return ()
    try:
        refs = [artifact_from_json(value) for value in residency['finite_seals'].values()]
        if residency['schema'] in SCHEMAS:
            for entry in residency['deliveries'].values():
                payload = entry['payload']
                if 'block' in payload:
                    from ..contracts.transport import validate_transfer_payload
                    block = validate_transfer_payload(payload)
                    if block.artifact is None or block.peer is not None:
                        raise DataflowError('INVALID_CONTRACT', 'Residency requires durable delivery bodies')
                    refs.append(block.artifact)
                else:
                    refs.append(artifact_from_json(payload['ref']))
        return tuple(refs)
    except (TypeError, KeyError, AttributeError) as exc:
        raise DataflowError('INVALID_CONTRACT', 'Residency does not carry typed material roots') from exc


def validate_durable_residency(physical, cut, contributions, residency, *,
                               facts=(), artifacts=None, current_commit, store, image=None,
                               prior=None, recovering=False):
    from demiflow.execution.contracts.checkpoint import contribution_json as _contribution_json, contribution_from_json as _contribution_from_json, artifact_from_json as _artifact_from_json
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    def reject(reason):
        raise DataflowError('CORRUPT_ARTIFACT', reason)
    keys = {'schema', 'epoch', 'active_stages', 'visited_stages', 'completed_stages',
            'phase_complete', 'finite_seals', 'satisfied_source_splits', 'deliveries', 'edge_eoi', 'satisfied_inputs'}
    if type(residency) is not dict or residency.get('schema') not in SCHEMAS:
        reject('invalid durable residency schema')
    partitioned = residency['schema'] == PARTITION_SCHEMA
    if partitioned:
        keys |= {'active_partitions', 'visited_partitions', 'completed_partitions'}
    if set(residency) != keys:
        reject('invalid durable residency fields')
    stages = {s.stage_id for s in physical.stages}
    partitions = {p for s in physical.stages for p in s.partitions}
    for name in ('active', 'visited', 'completed'):
        values = residency[name + '_stages']
        if (type(values) is not list or any(type(x) is not str for x in values)
                or len(values) != len(set(values)) or not set(values) <= stages):
            reject('invalid durable residency stage membership')
        if partitioned:
            parts = residency[name + '_partitions']
            if (type(parts) is not list or any(type(x) is not str for x in parts)
                    or len(parts) != len(set(parts)) or not set(parts) <= partitions):
                reject('invalid durable residency partition membership')
            projected = {s.stage_id for s in physical.stages
                         if (set(s.partitions) <= set(parts) if name == 'completed'
                             else bool(set(s.partitions) & set(parts)))}
            if set(values) != projected:
                reject('partition residency disagrees with its stage projection')
    active = member_partitions(physical, residency, 'active')
    visited = member_partitions(physical, residency, 'visited')
    completed = member_partitions(physical, residency, 'completed')
    if (not active or completed & active or not completed <= visited
            or type(residency['phase_complete']) is not bool
            or type(residency['epoch']) is not int or not 0 <= residency['epoch'] < cut.sequence):
        reject('invalid parked generation/completion frontier')
    if partitioned and active not in [set(parts) for _, parts in partition_phases(physical)]:
        reject('active partition wave differs from sealed replica concurrency')
    if not _matches_active_phase(cut, contributions, set(participant_ids(physical, active)), image):
        reject('active parked cut participants differ')
    expected = set(participant_ids(physical, active | visited))
    if {c.participant_id for c in contributions} != expected or len(contributions) != len(expected):
        reject('parked recovery invented or omitted a visited worker')
    if cut.final and (not residency['phase_complete'] or completed | active != partitions):
        reject('final parked cut precedes all partition completion')
    owners = {p: s for s in physical.stages for p in s.partitions}
    exchanges = {e.edge_id: e for e in physical.exchanges}
    entries = residency['deliveries']
    if type(entries) is not dict or len(entries) > physical.bounds.max_pending_events:
        reject('invalid parked delivery window')
    origins = {}
    completed_proofs = set()
    if image is not None:
        _validate_completed_projection(physical, image, cut, current_commit, completed, active,
                                       residency['phase_complete'])
        if not set(residency_material_roots(residency)) <= set(image.material_roots):
            reject('parked recovery lacks its actual material roots')
        origins = {(c.cut_id, c.participant_id): c for c in contributions}
    else:
        # Legacy facts are scanned, not retained as a second history ledger.
        # Only the current worker state and parked delivery owners need proof.
        required_origins = {(c.cut_id, c.participant_id) for c in contributions}
        for entry in entries.values():
            if (type(entry) is not dict
                    or set(entry) != {'payload', 'consumed', 'producer_cut', 'consumer_cut'}
                    or type(entry['payload']) is not dict or type(entry['consumed']) is not bool):
                reject('invalid parked delivery fact')
            for role, field in (('producer', 'producer_partition'), ('consumer', 'target_partition')):
                if role == 'consumer' and not entry['consumed']:
                    continue
                part = entry['payload'].get(field)
                cut_id = entry[role + '_cut']
                if type(part) is not str or part not in owners or type(cut_id) is not str:
                    reject('parked delivery has no original owner cut')
                required_origins.add((cut_id, compute_participant_id(owners[part].stage_id, part)))
        for fact in facts:
            if fact['sequence'] > cut.sequence:
                continue
            ref = ((fact.get('prepared') or {}).get('state') or {}).get('dataflow-cut-v3')
            if ref is None:
                continue
            carrier = artifacts.read(ref)
            old_cut = carrier['cut']
            for value in carrier['contributions']:
                if ((value['cut_id'], value['participant_id']) in required_origins
                        and value['cut_id'] == old_cut['cut_id']
                        and value['participant_id'] in old_cut['participants']):
                    origins[(value['cut_id'], value['participant_id'])] = _contribution_from_json(value)
            old = carrier.get('residency')
            if fact['commit_id'] != current_commit and old and old.get('phase_complete'):
                completed_proofs.update(member_partitions(physical, old, 'active') & completed)
        if not completed <= completed_proofs:
            reject('completed parked partitions lack their actual ACKed completion cut')
        for contribution in contributions:
            if origins.get((contribution.cut_id, contribution.participant_id)) != contribution:
                reject('parked state differs from its original ACKed contribution')
    prior_entries = (prior or {}).get('deliveries', {})
    frontiers = {}

    def read_frontier(contribution, partition):
        key = contribution.cut_id, contribution.participant_id
        if key not in frontiers:
            frontiers[key] = frontier(contribution, partition, store, physical.bounds,
                                      image=image, physical=physical)
        return frontiers[key]

    for key, entry in entries.items():
        if type(entry) is not dict or set(entry) != {'payload', 'consumed', 'producer_cut', 'consumer_cut'}:
            reject('invalid parked delivery fact')
        payload = entry['payload']
        edge = exchanges.get(payload.get('edge_id'))
        if (edge is None or edge.mode != 'durable_incremental' or payload.get('delivery_id') != key
                or payload.get('producer_partition') not in edge.producer_partitions
                or payload.get('target_partition') not in edge.consumer_partitions
                or payload.get('route_epoch') != edge.route_epoch
                or 'peer' in payload or type(entry['consumed']) is not bool):
            reject('parked delivery differs from sealed route')
        if 'block' in payload:
            from demiflow.execution.contracts.transport import validate_transfer_payload
            block = validate_transfer_payload(payload)
            if block.artifact is None or block.peer is not None:
                reject('parked block has no reliable original artifact')
        else:
            if type(payload.get('route_sequence')) is not int or payload['route_sequence'] < 0:
                reject('parked delivery has no original route ordinal')
            _artifact_from_json(payload['ref'])
        producer = payload['producer_partition']
        pid = compute_participant_id(owners[producer].stage_id, producer)
        origin = origins.get((entry['producer_cut'], pid))
        previous = prior_entries.get(key)
        carried_producer = (image is not None and previous is not None
            and (previous['payload'], previous['producer_cut']) == (payload, entry['producer_cut']))
        if not carried_producer and not (image is not None and recovering):
            if origin is None or read_frontier(origin, producer).get('durable_deliveries', {}).get(key) != payload:
                reject('parked ref differs from actual producer frontier')
        if entry['consumed']:
            consumer = payload['target_partition']
            cid = compute_participant_id(owners[consumer].stage_id, consumer)
            proof = origins.get((entry['consumer_cut'], cid))
            carried_consumer = (carried_producer and previous['consumed']
                                and previous['consumer_cut'] == entry['consumer_cut'])
            if not carried_consumer and not (image is not None and recovering):
                if proof is None or key not in read_frontier(proof, consumer).get('consumed_deliveries', ()):
                    reject('parked consumption ACK lacks actual consumer frontier')
    valid_eoi = {(edge.edge_id, p) for edge in physical.exchanges for p in edge.producer_partitions}
    if any(type(x) is not list or len(x) != 2 or tuple(x) not in valid_eoi for x in residency['edge_eoi']):
        reject('parked EOI differs from sealed channel')
    latest = {c.participant_id: c for c in contributions}
    for edge_id, producer in residency['edge_eoi']:
        cid = compute_participant_id(owners[producer].stage_id, producer)
        if cid not in latest or edge_id not in read_frontier(latest[cid], producer).get('emitted_eoi', ()):
            reject('parked EOI lacks actual producer frontier')
    for value in residency['satisfied_inputs']:
        if type(value) is not list or len(value) != 2:
            reject('invalid parked input satisfaction')
        edge_id, consumer = value
        if edge_id not in exchanges or consumer not in exchanges[edge_id].consumer_partitions:
            reject('parked input satisfaction differs from sealed edge')
        cid = compute_participant_id(owners[consumer].stage_id, consumer)
        if cid not in latest or edge_id not in read_frontier(latest[cid], consumer).get('closed_inputs', ()):
            reject('parked input satisfaction lacks actual consumer frontier')
    if not set(residency['satisfied_source_splits']) <= {s.split_id for s in physical.splits}:
        reject('parked source satisfaction differs from declared splits')
    finite = {e.channel_id for e in physical.exchanges if e.mode == 'finite_sealed'}
    if not set(residency['finite_seals']) <= finite:
        reject('parked finite scope is undeclared')
    for value in residency['finite_seals'].values():
        _artifact_from_json(value)


def durable_metadata(physical, *, schema, epoch, active_stages, active_partitions,
                     visited, completed, phase_done, finite_seals, satisfied_splits,
                     deliveries, edge_eoi, satisfied_inputs, bounds):
    stages = physical.stages
    value = {'schema': schema, 'epoch': epoch,
            'active_stages': list(active_stages),
            'visited_stages': sorted(s.stage_id for s in stages if set(s.partitions) & visited),
            'completed_stages': sorted(s.stage_id for s in stages if set(s.partitions) <= completed),
            'phase_complete': phase_done,
            'finite_seals': {key: asdict(ref) for key, ref in finite_seals.items()},
            'satisfied_source_splits': list(satisfied_splits),
            'deliveries': deliveries,
            'edge_eoi': [list(x) for x in sorted(edge_eoi)],
            'satisfied_inputs': [list(x) for x in sorted(satisfied_inputs)]}
    if schema == PARTITION_SCHEMA:
        value.update(active_partitions=list(active_partitions),
            visited_partitions=sorted(visited), completed_partitions=sorted(completed))
    # producer/consumer cut proofs enlarge entries after begin; enforce the
    # same bound again before replacing the pending carrier.
    document(value, bounds.max_state_bytes)
    return value

def prove_durable_contributions(physical, cut, contributions, *, store, bounds,
                                transform_occurrences, prove_frontier):
    owned = {p: s for s in physical.stages for p in s.partitions}
    by_id = {c.participant_id: c for c in contributions.values()}
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    for partition, stage in owned.items():
        cid = compute_participant_id(stage.stage_id, partition)
        contribution = by_id.get(cid)
        if contribution is None or cid not in cut.participants:
            continue
        work = (cut.work_specs or {}).get(contribution.work_id)
        owner = (cut.work_assignments or {}).get(contribution.work_id)
        if (work is None or work.chunk is not None or contribution.cut_id != cut.cut_id
                or (work.stage_id, work.partition_id) != (stage.stage_id, partition)
                or owner != (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)):
            raise DataflowError('FENCED', 'Durable frontier differs from its original frozen work owner')
        state = frontier(contribution, partition, store, bounds, physical=physical)
        prove_frontier(cut.cut_id, partition, state, work_id=contribution.work_id,
                       assignment_epoch=contribution.assignment_epoch)
        # Nonrecoverable state cannot disappear merely because it has a cut.
        from demiflow.execution.contracts import state_codec
        from demiflow.execution.storage.streams import read_kernel_image
        for occurrence, ref in contribution.operator_states.items():
            if occurrence not in transform_occurrences:
                continue
            image = state_codec.loads(read_kernel_image(store, ref, bounds,
                occurrence=occurrence, partition=partition), max_bytes=bounds.max_state_bytes)
            for value in [image.get('state'), *(image.get('worker_states') or [])]:
                if value and value.get('mode') == 'nonrecoverable':
                    raise DataflowError('RESOURCE_INFEASIBLE', 'parked operator state has no recoverable adapter')


def finite_metadata(*, active_stages, completed_stages, phase_done, satisfied_splits, finite_seals,
                    pending_partitions=None):
    from demiflow.execution.contracts.checkpoint import artifact_json
    if pending_partitions is not None and (type(pending_partitions) is not tuple
            or any(type(part) is not str for part in pending_partitions)):
        raise DataflowError('INVALID_CONTRACT', 'Finite wave requires an explicit frozen pending tuple')
    return {'schema': FINITE_SCHEMA if pending_partitions is None else FINITE_WAVE_SCHEMA,
        **({'pending_partitions': sorted(pending_partitions)} if pending_partitions is not None else {}),
        'active_stages': list(active_stages),
        'completed_stages': sorted(completed_stages),
        'phase_complete': phase_done,
        'satisfied_source_splits': list(satisfied_splits),
        'finite_seals': {key: artifact_json(ref) for key, ref in finite_seals.items()}}
