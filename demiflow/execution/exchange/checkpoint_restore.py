"""Project confirmed local output custody into a new process's channel credit.

Only the original 13-confirmed contribution selected by 03's authenticated
restore dispatch reaches this helper. It is never a live receipt/body-release
path: 08 still establishes that the previous physical Worker has exited.
"""
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


def restore_confirmed_output_credit(channels, *, contribution, boundary, work, outputs, frontier):
    """Retire saved connection leases whose complete output custody was ACKed.

    Check every original lease and durable resend before changing any credit.
    Memory byte counts come from the saved lease's independent conservation
    proof; durable transfers additionally retain their original encoded bytes.
    The return value names only durable payloads no longer needing redelivery.
    Route ordinals, input progress, persisted documents and physical owners do
    not change. A missing exact descriptor rejects this cold recovery.
    """
    from .dataflow_channels import _validate_completion_state
    from demiflow.execution.contracts.transport import validate_transfer_payload
    if (contribution.schema != 'demiflow.dataflow_cut_contribution.v5'
            or contribution.local_boundary_ref is None or contribution.work_id != work.work_id
            or boundary['work_id'] != work.work_id or boundary['cut_id'] != contribution.cut_id):
        raise DataflowError('FENCED', 'Credit projection requires its original confirmed local work boundary')
    specs = {spec.edge_id: spec for spec in outputs}
    by_channel = {spec.channel_id: spec for spec in outputs}
    blocks = {}
    for output in boundary['outputs']:
        if output['partition_id'] != work.partition_id:
            raise DataflowError('FENCED', 'Confirmed output differs from its original producer partition')
        for value in output['blocks']:
            stream, block = value['stream'], value['block']
            spec = specs.get(stream['edge_id'])
            delivery = block['delivery_id']
            if (spec is None or spec.mode not in ('memory_incremental', 'durable_incremental')
                    or stream['producer_partition'] != work.partition_id
                    or stream['target_partition'] not in spec.consumer_partitions
                    or stream['route_epoch'] != spec.route_epoch or delivery in blocks
                    or thaw_json(block['rows']) != [[0, block['row_count']]]
                    or block['last_route_sequence'] >= channels.routing.values().get(spec.channel_id, 0)):
                raise DataflowError('FENCED', 'Confirmed output lacks its original complete delivery identity')
            blocks[delivery] = spec, stream, block
    for spec in channels.specs:
        doc = channels.snapshot_document(spec.channel_id)
        _validate_completion_state({**doc, 'buffer_segment': None, 'seal_ref': None}, spec, channels.bounds)
    leases = channels.outstanding_leases()
    for lease in leases:
        value = blocks.get(lease.operation_id)
        if value is None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Saved connection lease lacks confirmed original output coverage')
        spec, stream, block = value
        if (by_channel.get(lease.channel_id) != spec or lease.reader_id != stream['target_partition']
                or lease.rows != block['row_count']):
            raise DataflowError('FENCED', 'Saved connection lease differs from its confirmed original delivery')
    durable = frontier.get('durable_deliveries', {})
    for delivery, payload in durable.items():
        value = blocks.get(delivery)
        if value is None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Durable resend lacks confirmed original output coverage')
        spec, stream, descriptor = value
        block = validate_transfer_payload(payload)
        lease = next((item for item in leases if item.operation_id == delivery), None)
        if (spec.mode != 'durable_incremental' or block.artifact is None or lease is None
                or payload['delivery_id'] != delivery
                or any(payload[key] != stream[key] for key in
                       ('edge_id', 'producer_partition', 'target_partition', 'route_epoch'))
                or block.block_id != descriptor['block_id'] or block.row_count != descriptor['row_count']
                or block.encoded_bytes != lease.size_bytes
                or any(payload[key] != descriptor[key] for key in ('first_route_sequence', 'last_route_sequence'))):
            raise DataflowError('FENCED', 'Durable resend differs from its confirmed original block and lease')
    for lease in leases:
        channels.release(lease)
    return frozenset(durable)
