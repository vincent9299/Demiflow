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
WORK_SCHEMA = 'demiflow.durable_residency.v3'
SCHEMAS = (DURABLE_SCHEMA, PARTITION_SCHEMA, WORK_SCHEMA)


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
    if value.get('schema') in (PARTITION_SCHEMA, WORK_SCHEMA):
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
    work_version = residency['schema'] == WORK_SCHEMA
    partitioned = residency['schema'] in (PARTITION_SCHEMA, WORK_SCHEMA)
    if work_version:
        keys |= {'cut_id', 'active_work_assignments', 'completed_work_ids', 'chunk_frontiers'}
        validate_work_residency(physical, cut, residency, confirmed_image=image, recovering=True)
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
    if (not active and not work_version or completed & active or not completed <= visited
            or type(residency['phase_complete']) is not bool
            or type(residency['epoch']) is not int or not 0 <= residency['epoch'] < cut.sequence):
        reject('invalid parked generation/completion frontier')
    if partitioned and not work_version and active not in [set(parts) for _, parts in partition_phases(physical)]:
        reject('active partition wave differs from sealed replica concurrency')
    if not work_version and not _matches_active_phase(cut, contributions, set(participant_ids(physical, active)), image):
        reject('active parked cut participants differ')
    expected = (set(cut.participants) | {c.participant_id for c in contributions if c.cut_id != cut.cut_id}
                if work_version else set(participant_ids(physical, active | visited)))
    if {c.participant_id for c in contributions} != expected or len(contributions) != len(expected):
        reject('parked recovery invented or omitted a visited worker')
    if cut.final and not work_version and (not residency['phase_complete'] or completed | active != partitions):
        reject('final parked cut precedes all partition completion')
    owners = {p: s for s in physical.stages for p in s.partitions}
    exchanges = {e.edge_id: e for e in physical.exchanges}
    entries = residency['deliveries']
    if type(entries) is not dict or len(entries) > physical.bounds.max_pending_events:
        reject('invalid parked delivery window')
    origins = {}
    completed_proofs = set()
    if image is not None:
        if work_version:
            if image.cut != cut or image.commit_id != current_commit:
                reject('work residency changed its original recovery image')
            if residency['phase_complete'] and not set(cut.work_specs) <= (
                    set(image.completed_work) | set(cut.handoff_completions)):
                reject('work residency phase completion lacks original completed work')
        else:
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


def _work_projection(physical, cut, assignments, completed_ids, chunk_frontiers, *, confirmed_image, recovering=False):
    """Derive partition facts only from original work and confirmed carriers."""
    from collections.abc import Mapping
    from demiflow.execution.contracts.dataflow import CutRequest, RecoveryImage
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    if (type(cut) is not CutRequest or cut.plan_revision != physical.plan_revision
            or cut.work_specs is None or not isinstance(assignments, Mapping)
            or type(completed_ids) not in (tuple, list, set, frozenset)
            or any(type(key) is not str for key in completed_ids)
            or len(completed_ids) != len(set(completed_ids)) or chunk_frontiers != cut.chunk_frontiers):
        raise DataflowError('FENCED', 'Work residency requires the exact original cut maps')
    if not set(chunk_frontiers) <= set(physical.chunk_policies):
        raise DataflowError('FENCED', 'Residency frontier belongs to another sealed domain')
    if not set(assignments) <= set(cut.work_specs):
        raise DataflowError('FENCED', 'Residency adds an active work outside its cut')
    active, active_parts = {}, set()
    for key, pair in assignments.items():
        if (type(pair) not in (tuple, list) or len(pair) != 2 or pair[0] != cut.work_specs[key]
                or type(pair[1]) not in (tuple, list) or len(pair[1]) != 3
                or type(pair[1][2]) is not int or tuple(pair[1]) != cut.work_assignments[key]):
            raise DataflowError('FENCED', 'Residency changed its original work or assignment epoch')
        active[key] = list(cut.work_assignments[key])
        active_parts.add(pair[0].partition_id)
    if not (set(cut.work_specs) - set(assignments)) <= set(cut.handoff_completions):
        raise DataflowError('FENCED', 'Inactive cut work lacks its original completion handoff')
    expected, completed_parts, visited = set(), set(), {work.partition_id for work in cut.work_specs.values()}
    if confirmed_image is not None:
        if (type(confirmed_image) is not RecoveryImage
                or confirmed_image.cut.plan_revision != cut.plan_revision
                or (not recovering and confirmed_image.cut.sequence >= cut.sequence)):
            raise DataflowError('FENCED', 'Residency completion does not come from the previous ACK')
        for item in confirmed_image.contributions:
            if item.work_id in cut.work_specs:
                work = cut.work_specs[item.work_id]
                visited.add(work.partition_id)
            else:
                # The original participant identity determines a whole partition;
                # no physical birth/epoch or chunk completion is inferred here.
                for stage in physical.stages:
                    for partition in stage.partitions:
                        if item.participant_id == compute_participant_id(stage.stage_id, partition):
                            visited.add(partition)
            if (item.completion_ref is not None
                    and confirmed_image.completed_work.get(item.work_id) == item.completion_ref
                    and (not recovering or item.cut_id != cut.cut_id)):
                expected.add(item.work_id)
                for stage in physical.stages:
                    for partition in stage.partitions:
                        if item.participant_id == compute_participant_id(stage.stage_id, partition):
                            completed_parts.add(partition)
    if set(completed_ids) != expected or expected & set(assignments) or active_parts & completed_parts:
        raise DataflowError('FENCED', 'Residency completion differs from original ACKed whole work')
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    # Admit the encoded/decoded projection while the original cut and all
    # previously projected frontiers are still live. No nested full window.
    frontiers = {}
    for key, value in sorted(chunk_frontiers.items()):
        held = owned_control_memory((physical, cut, assignments, confirmed_image, chunk_frontiers,
            active, expected, completed_parts, visited, frontiers),
            maximum=physical.bounds.max_resident_bytes, unique=True)
        workspace = owned_control_memory((value, value, value, value),
            maximum=physical.bounds.max_resident_bytes - held)
        admit_workspace(workspace, physical.bounds, retained=held)
        frontiers[key] = json.loads(encode_wire(value, type_name='ChunkFrontier', bounds=physical.bounds))
    return dict(cut_id=cut.cut_id, active_work_assignments=dict(sorted(active.items())),
        completed_work_ids=sorted(expected), chunk_frontiers=frontiers,
        active_partitions=sorted(active_parts), visited_partitions=sorted(visited | completed_parts),
        completed_partitions=sorted(completed_parts))


def validate_work_residency(physical, cut, residency, *, confirmed_image, recovering=False):
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    try:
        assignments = {key: (cut.work_specs[key], tuple(owner))
                       for key, owner in residency['active_work_assignments'].items()}
        from demiflow.execution.contracts.control_memory import owned_control_memory
        from demiflow.execution.contracts.record_codec import admit_workspace
        frontiers = {}
        for key, value in residency['chunk_frontiers'].items():
            held = owned_control_memory((physical, cut, residency, confirmed_image, assignments, frontiers),
                                        maximum=physical.bounds.max_resident_bytes, unique=True)
            workspace = owned_control_memory((value, value), maximum=physical.bounds.max_resident_bytes - held)
            admit_workspace(workspace, physical.bounds, retained=held)
            frontiers[key] = decode_wire_document(value, type_name='ChunkFrontier', bounds=physical.bounds)
        expected = _work_projection(physical, cut, assignments, residency['completed_work_ids'], frontiers,
                                    confirmed_image=confirmed_image, recovering=recovering)
    except (KeyError, TypeError, AttributeError) as exc:
        raise DataflowError('FENCED', 'Residency lost its original work identity') from exc
    if any(residency.get(key) != value for key, value in expected.items()):
        raise DataflowError('FENCED', 'Residency projection differs from its exact original work maps')
    return expected


def durable_metadata(physical, *, schema, epoch, phase_done, finite_seals, satisfied_splits,
                     deliveries, edge_eoi, satisfied_inputs, bounds, active_stages=None, active_partitions=None,
                     visited=(), completed=(), cut=None, active_work_assignments=None,
                     completed_work_ids=None, chunk_frontiers=None, confirmed_image=None):
    stages = physical.stages
    projection = None
    if schema == WORK_SCHEMA:
        if bounds != physical.bounds or type(epoch) is not int or epoch < 0 or type(phase_done) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Work residency requires original bounds and an explicit phase')
        if active_stages is not None or active_partitions is not None or visited or completed:
            raise DataflowError('INVALID_CONTRACT', 'Work residency cannot borrow legacy phase membership')
        projection = _work_projection(physical, cut, active_work_assignments, completed_work_ids,
                                      chunk_frontiers, confirmed_image=confirmed_image)
        active_partitions = projection['active_partitions']
        visited, completed = set(projection['visited_partitions']), set(projection['completed_partitions'])
        active_stages = sorted(s.stage_id for s in stages if set(s.partitions) & set(active_partitions))
        if epoch != (confirmed_image.cut.sequence if confirmed_image is not None else 0):
            raise DataflowError('FENCED', 'Work residency epoch differs from its original prior ACK')
    elif any(value is not None for value in (cut, active_work_assignments, completed_work_ids, chunk_frontiers, confirmed_image)):
        raise DataflowError('INVALID_CONTRACT', 'Historical residency cannot acquire new work identities')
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
    if schema in (PARTITION_SCHEMA, WORK_SCHEMA):
        value.update(active_partitions=list(active_partitions),
            visited_partitions=sorted(visited), completed_partitions=sorted(completed))
    if projection is not None:
        value.update(projection)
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


def captured_residency_inputs(inputs, contributions, *, physical, store, prior):
    """Project a candidate from actual saved members, excluding later live facts.

    The caller has authenticated each contribution and its original cut owner.
    Retained custody may carry the preceding ACK's exact producer proof. Live
    EOI/consumption observations never advance the saved recovery boundary.
    """
    from demiflow.execution.contracts.control_memory import owned_control_memory
    bounds = physical.bounds
    entries = {}
    previous = (prior or {}).get('deliveries', {})
    for key, entry in inputs['deliveries'].items():
        old = previous.get(key)
        same = old is not None and old['payload'] == entry['payload']
        entries[key] = dict(payload=entry['payload'],
            producer_cut=old['producer_cut'] if same else None,
            consumed=old['consumed'] if same else False,
            consumer_cut=old['consumer_cut'] if same else None)
    eoi, satisfied = set(), set()
    owners = {compute_participant_id(stage.stage_id, partition): partition
              for stage in physical.stages for partition in stage.partitions}
    for contribution in contributions:
        partition = owners[contribution.participant_id]
        state = frontier(contribution, partition, store, bounds, physical=physical)
        owned_control_memory((inputs, entries, eoi, satisfied, state),
                             maximum=bounds.max_resident_bytes, unique=True)
        eoi.update((edge, partition) for edge in state.get('emitted_eoi', ()))
        satisfied.update((edge, partition) for edge in state.get('closed_inputs', ()))
        produced, consumed = state.get('durable_deliveries', {}), state.get('consumed_deliveries', {})
        for key, entry in entries.items():
            payload = entry['payload']
            if payload['producer_partition'] == partition and key in produced:
                if produced[key] != payload:
                    raise DataflowError('FENCED', 'Captured park changed its original producer material')
                if entry['producer_cut'] is None:
                    entry['producer_cut'] = contribution.cut_id
            if payload['target_partition'] == partition and key in consumed:
                spec = next(edge for edge in physical.exchanges if edge.edge_id == payload['edge_id'])
                if consumed[key] != spec.channel_id:
                    raise DataflowError('FENCED', 'Captured park changed its original consumer channel')
                if not entry['consumed']:
                    entry.update(consumed=True, consumer_cut=contribution.cut_id)
    return dict(inputs, deliveries={key: entry for key, entry in entries.items()
                                    if entry['producer_cut'] is not None},
                edge_eoi=eoi, satisfied_inputs=satisfied)
