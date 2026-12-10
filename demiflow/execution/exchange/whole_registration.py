"""Pending whole inputs share the original finite/parked delivery ledger."""
from dataclasses import asdict, replace

from ..contracts.dataflow import PartitionWork
from ..contracts.dataflow_codec import compute_whole_work_id
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document, identity
from ..contracts.record_codec import admit_workspace, metadata_structure_bound
from .dataflow_channels import validate_whole_input_refs


def whole_delivery_processed(payload, prefix, *, bounds):
    """Test an original full block against an already authenticated input prefix.

    This pure projection grants no history authority. 13 supplies the driver's
    original ACK prefix; 09 uses the same prefix from its verified restore.
    """
    if prefix is None:
        return False
    from ..contracts.local_boundary import decode_checkpoint_prefix, checkpoint_stream_id, decode_checkpoint_block
    from .boundary_prefix import covered_by_prefix, prefix_maps
    checked = decode_checkpoint_prefix(prefix, bounds=bounds)
    block = decode_checkpoint_block(dict(delivery_id=payload['delivery_id'],
        block_id=payload['block']['block_id'], row_count=payload['block']['row_count'],
        first_route_sequence=payload['first_route_sequence'], last_route_sequence=payload['last_route_sequence'],
        rows=[[0, payload['block']['row_count']]]), bounds=bounds)
    stream = dict(kind='edge', **{name: payload[name] for name in (
        'edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    entry = prefix_maps(checked)['inputs'].get(checkpoint_stream_id(stream))
    return covered_by_prefix(block, entry)


def bind_whole_inputs(exchange, work, *, receiver, assignment_epoch, parked_channels, processed_prefix=None):
    """Bind fixed whole refs to the pending original physical owner without sending."""
    from .deliveries import _Delivery, _binding_snapshot
    from ..contracts.whole_registration import (WholeInputRegistration, make_whole_input_registration,
        validate_whole_input_registration)
    from ..contracts.dataflow import thaw_json

    if type(work) is not PartitionWork or work.chunk is not None or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63:
        raise DataflowError('FENCED', 'Whole registration needs the original work and epoch')
    view = receiver.execution_view()
    snapshot, assignment = view.binding, view.assignment
    if (snapshot != _binding_snapshot(receiver) or not view.activated or snapshot.installed_transport is None
            or assignment is None or (assignment.plan_id, assignment.plan_revision) !=
                (exchange._physical.plan_id, exchange._physical.plan_revision)
            or snapshot.work not in (None, (work.work_id, assignment_epoch, work.partition_id))
            or work.work_id != compute_whole_work_id(assignment.action_id, assignment.plan_revision,
                                                    work.stage_id, work.partition_id)
            or work.partition_id not in view.lease.partition_ids
            or work.stage_id not in {stage.stage_id for stage in exchange._physical.stages
                                    if work.partition_id in stage.partitions}):
        raise DataflowError('FENCED', 'Whole pending input changed its original authorized physical binding')
    owner = snapshot.worker_identity, (work.work_id, assignment_epoch)
    facts = validate_whole_input_refs(work, physical=exchange._physical, store=exchange._store, bounds=exchange._bounds)
    if exchange.whole_input_refs(work, parked_channels=parked_channels,
                                 processed_prefix=processed_prefix) != work.input_refs:
        raise DataflowError('FENCED', 'Whole registration cannot replace fixed input references')
    admit_workspace(4096 + 8 * sum(ref.size_bytes for ref in work.input_refs), exchange._bounds,
                    retained=exchange._control_metadata())
    entries, staged, proofs = [], {}, {}
    for spec, ref, complete, members in facts:
        deliveries = ((identity([ref.digest, work.partition_id, 'scope-delivery']), None),) if complete else tuple(
            (payload['delivery_id'], payload) for payload in members)
        for key, payload in deliveries:
            entries.append(dict(edge_id=spec.edge_id, channel_id=spec.channel_id, delivery_id=key, input_ref=asdict(ref)))
            if not complete and whole_delivery_processed(payload, processed_prefix, bounds=exchange._bounds):
                # Its immutable carrier remains in the original work and is
                # validated again by 09. Already processed input needs no new
                # delivery owner, receive ACK or producer custody transfer.
                continue
            prior = exchange._inflight.get(key)
            summary = exchange._released_peers.get(key)
            if summary is not None and summary[1] == owner:
                continue
            if prior is not None and prior.receiver_identity not in (None, owner):
                raise DataflowError('FENCED', 'Whole input still belongs to its original different receiver')
            if complete:
                offer = dict(kind='finite_input', edge_id=spec.edge_id, seal_ref=asdict(ref), delivery_id=key)
                descriptor = dict(payload=offer, producer=None, receiver=owner)
                if prior is not None and prior.registration != identity(descriptor):
                    raise DataflowError('FENCED', 'Whole finite registration changes its original descriptor')
                candidate = prior if prior is not None else _Delivery(None, receiver, None,
                    receiver_identity=owner, registration=identity(descriptor), offer=offer)
            else:
                parked = exchange._parked.get(key)
                if parked is None or parked['payload'] != payload:
                    raise DataflowError('FENCED', 'Whole parked input lacks its original restored delivery custody')
                if prior is not None and prior.payload != payload:
                    raise DataflowError('FENCED', 'Whole parked input changes its original body')
                producer = None if prior is None else prior.producer
                producer_owner = None if prior is None else prior.producer_identity
                descriptor = exchange._descriptor(payload, producer, receiver,
                    producer_identity=producer_owner, receiver_identity=owner)
                candidate = (replace(prior, receiver=receiver, receiver_identity=owner, registration=identity(descriptor))
                    if prior is not None else _Delivery(None, receiver, spec.edge_id, payload=payload,
                    row_count=payload['block']['row_count'], receiver_identity=owner, registration=identity(descriptor)))
                proof = exchange._park_proofs.get(key)
                if proof is None:
                    raise DataflowError('FENCED', 'Whole parked input lost its original custody proof')
                proofs[key] = dict(proof, consumer_owner=owner)
            staged[key] = replace(candidate, queue_state='whole_direct')
    content = dict(schema='demiflow.whole_input_registration.v1', run_id=assignment.run_id,
        action_id=assignment.action_id, plan_id=assignment.plan_id, plan_revision=assignment.plan_revision,
        allocation_id=owner[0][0], boot_id=owner[0][1], work_id=work.work_id,
        assignment_epoch=assignment_epoch, entries=entries)
    admit_workspace(4 * metadata_structure_bound(content) + 1024, exchange._bounds)
    value = thaw_json(make_whole_input_registration(content, bounds=exchange._bounds))
    registration = WholeInputRegistration(**value, bounds=exchange._bounds)
    validate_whole_input_registration(registration, assignment=assignment, work=work,
                                     assignment_epoch=assignment_epoch, bounds=exchange._bounds)
    key = value['registration_id']
    old = exchange._whole_inputs.get(key)
    if old is not None:
        if old['document'] != value or old['receiver'] is not receiver:
            raise DataflowError('FENCED', 'Whole input retry changed its original registration')
        return old['registration']
    for previous in exchange._whole_inputs.values():
        if (previous['document']['work_id'] == work.work_id
                and (not previous['active'] or any(entry.pending_whole == previous['document']['registration_id']
                    or entry.receiver_identity == previous['owner'] for entry in exchange._inflight.values()))):
            raise DataflowError('FENCED', 'Whole input replacement precedes original work retirement')
    retired = [key for key, previous in exchange._whole_inputs.items()
        if previous['active'] and not any(entry.pending_whole == key or entry.receiver_identity == previous['owner']
            for entry in exchange._inflight.values())]
    if (len(exchange._whole_inputs) - len(retired) >= exchange._bounds.max_pending_events
            or len(exchange._inflight.keys() | staged.keys() | exchange._parked.keys()) > exchange._peer_history_limit):
        raise DataflowError('CAPACITY_PENDING', 'Whole registration shares the original bounded delivery window')
    for item in staged.values():
        item.pending_whole = key
    growth = len(document(value)) + 256
    growth += sum(exchange._delivery_metadata(k, v) - (exchange._delivery_metadata(k, exchange._inflight[k])
        if k in exchange._inflight else 0) for k, v in staged.items())
    growth += sum(len(document(v)) - len(document(exchange._park_proofs[k])) for k, v in proofs.items())
    growth -= sum(len(document(exchange._whole_inputs[k]['document'])) + 256 for k in retired)
    exchange._check_control_growth(growth)
    receiver.validate_execution_view(view)
    for retired_key in retired:
        del exchange._whole_inputs[retired_key]
    exchange._whole_inputs[key] = dict(registration=registration, document=value, receiver=receiver, owner=owner, active=False)
    exchange._inflight.update(staged)
    exchange._park_proofs.update(proofs)
    return registration


def activate_whole_inputs(exchange, registration, *, started_event):
    """Activate an authenticated start and replay bounded original ACKs exactly once."""
    from ..contracts.dataflow import WorkerEvent
    from ..contracts.whole_registration import WholeInputRegistration, validate_whole_inputs_started
    from .deliveries import _binding_snapshot
    if type(registration) is not WholeInputRegistration or type(started_event) is not WorkerEvent:
        raise DataflowError('FENCED', 'Whole activation requires original registration and authenticated event')
    item = exchange._whole_inputs.get(registration.registration_id)
    if item is None or item['registration'] != registration:
        raise DataflowError('FENCED', 'Whole activation has no matching pending registration')
    receiver, facts = item['receiver'], item['document']
    validate_whole_inputs_started(registration, started_event=started_event, bounds=exchange._bounds)
    if started_event.kind != 'work_started' or any(getattr(started_event, k) != facts[k] for k in
            ('run_id', 'plan_revision', 'allocation_id', 'boot_id', 'work_id', 'assignment_epoch')):
        raise DataflowError('FENCED', 'Whole activation changed its original started identity')
    receiver.validate_event_identity(started_event)
    snapshot = _binding_snapshot(receiver)
    if (not snapshot.work_started or snapshot.worker_identity != item['owner'][0]
            or snapshot.work is None or snapshot.work[:2] != item['owner'][1]):
        raise DataflowError('FENCED', 'Whole activation precedes the actual original work start')
    item['active'] = True
    for metadata in facts['entries']:
        key = metadata['delivery_id']
        entry = exchange._inflight.get(key)
        if entry is None:
            continue
        if entry.receiver_identity != item['owner'] or entry.pending_whole not in (None, registration.registration_id):
            raise DataflowError('FENCED', 'Whole activation changed its original delivery owner')
        entry.pending_whole = None
        ack = entry.pending_ack
        if ack is not None:
            exchange.acknowledge(key, receiver, work_id=facts['work_id'], assignment_epoch=facts['assignment_epoch'],
                producer_partition=None if entry.payload is None else entry.payload['producer_partition'],
                consumed_rows=ack[0], admitted=ack[1], released=ack[2])
            entry.pending_ack = None
    return registration
