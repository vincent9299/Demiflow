"""Original Exchange ledger queries used by the single driver control pump."""
from dataclasses import fields
from types import MappingProxyType

from ..contracts import local_boundary as contract
from ..contracts.dataflow import Bounds, PartitionWork, _sha256, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace, metadata_structure_bound
from .gap_capture import select_gap_coverage
from .streams import exchange_stream_targets


def dispatch_registered(exchange, delivery_id, *, receiver, work, assignment_epoch):
    """Advance one original registered command, preserving receiver and ACK identity."""
    _sha256(delivery_id, 'Original registered delivery')
    if type(work) is not PartitionWork or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63:
        raise DataflowError('FENCED', 'Registered dispatch needs its original work and epoch')
    owner = exchange._started_owner(receiver, (work.partition_id,))
    if owner[1] != (work.work_id, assignment_epoch):
        raise DataflowError('FENCED', 'Registered dispatch changed its original work')
    entry = exchange._inflight.get(delivery_id)
    if entry is None:
        previous = exchange._released_peers.get(delivery_id)
        if previous is not None and previous[1] == owner:
            return ()
        raise DataflowError('FENCED', 'Dispatch has no original delivery registration')
    if entry.receiver is not receiver or entry.receiver_identity != owner:
        raise DataflowError('FENCED', 'Registered dispatch changed its original receiver')
    if entry.admitted or entry.released or entry.consumed_rows or entry.queue_state in ('direct', 'whole_direct', 'accepted'):
        return ()
    payload = entry.offer if entry.offer is not None else entry.payload
    if payload is None:
        raise DataflowError('FENCED', 'Registered delivery has no original command')
    capacity, blocked = exchange._receiver_status.get(owner, (0, 0))
    if blocked > capacity or any(other is not entry and other.receiver_identity == owner
            and other.queue_state == 'sent' and not other.admitted for other in exchange._inflight.values()):
        return ()
    command = dict(payload, kind=payload.get('kind', 'data'),
                   work_id=work.work_id, assignment_epoch=assignment_epoch)
    if not receiver.input_dispatch_ready(command):
        return ()
    entry.queue_state = 'sent'
    return ((receiver, command),)


def gap_coverage(exchange, *, capture_id, stream, required, bounds):
    """Project bounded original held ranges; availability is not saved/adopted proof."""
    _sha256(capture_id, 'Original capture')
    if type(bounds) is not Bounds or any(getattr(bounds, f.name) > getattr(exchange._bounds, f.name)
                                         for f in fields(bounds)):
        raise DataflowError('FENCED', 'Gap query cannot enlarge original bounds')
    admit_workspace(8 * metadata_structure_bound((stream, required)) + 1024, bounds)
    stream = contract.decode_checkpoint_stream(stream, bounds=bounds)
    required = contract.decode_checkpoint_coverage(required, bounds=bounds)
    if stream['kind'] != 'edge' or required['kind'] != 'edge' or required['through_route']:
        raise DataflowError('FENCED', 'Required gap must name exact original block coordinates')
    spec = exchange._edges.get(stream['edge_id'])
    if (spec is None or spec.mode == 'finite_sealed' or spec.route_epoch != stream['route_epoch']
            or stream['producer_partition'] not in spec.producer_partitions
            or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])):
        raise DataflowError('FENCED', 'Gap query changes its original sealed stream')
    # The live and parked tables are already bounded. Project only coordinates,
    # never peer locators, artifact bodies, endpoint objects or guessed blocks.
    count = len(exchange._inflight) + len(exchange._parked)
    if count > 2 * bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Gap query exceeds its original ledger window')
    admit_workspace(8 * metadata_structure_bound((stream, required)) + 2048 * count + 1024, bounds)
    blocks, registered = {}, set()
    for live, table in ((True, exchange._inflight), (False, exchange._parked)):
        for key, entry in table.items():
            if live and entry.pending_release:
                continue  # The release command may already have removed its body.
            payload = entry.payload if live else entry['payload']
            if payload is None or 'block' not in payload or any(payload.get(k) != stream[k] for k in
                    ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')):
                continue
            block = payload['block']
            if not block['row_count']:
                continue
            descriptor = dict(delivery_id=key, block_id=block['block_id'], row_count=block['row_count'],
                first_route_sequence=payload['first_route_sequence'], last_route_sequence=payload['last_route_sequence'],
                rows=[[0, block['row_count']]])
            if key in blocks and descriptor != blocks[key]:
                raise DataflowError('FENCED', 'Gap ledger conflicts on original block identity')
            blocks[key] = descriptor
            if live:
                registered.add(key)
    empty = dict(kind='edge', through_route=0, blocks=[])
    full = dict(empty, blocks=list(blocks.values()))
    available = select_gap_coverage(full, required=required, processed=empty, pending=empty, bounds=bounds)
    selected = dict(empty, blocks=[b for b in available['blocks'] if b['delivery_id'] in registered])
    registered = contract.decode_checkpoint_coverage(selected, bounds=bounds)
    uncovered = select_gap_coverage(required, required=required, processed=available, pending=empty, bounds=bounds)
    deliveries = tuple(MappingProxyType(dict(delivery_id=b['delivery_id'], coverage=
                       contract.decode_checkpoint_coverage(dict(empty, blocks=[thaw_json(b)]), bounds=bounds)))
                       for b in available['blocks'])
    return MappingProxyType(dict(capture_id=capture_id, stream=stream, required=required, available=available,
        registered=registered, uncovered=uncovered, deliveries=deliveries))
