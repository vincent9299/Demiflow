"""Chunk bodies use the original peer, delivery lifetime and frame workspace."""
from demiflow.execution.contracts.dataflow import Record, TransferBlock, describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, frame_parts


def put_chunk_records(runner, records, *, format, row_count, encoded_bytes):
    """Publish a bounded original tuple for a receiver that may be placed later.

    Carrier offers follow the sealed edge requirement. Actual deployment and
    peer authorization remain mandatory before a future consumer can read.
    """
    if (format != 'records' or type(records) is not tuple or type(row_count) is not int
            or not 0 <= row_count <= runner.bounds.max_output_rows or len(records) != row_count
            or any(type(record) is not Record for record in records)
            or type(encoded_bytes) is not int
            or encoded_bytes != sum(record.encoded_bytes for record in records)):
        raise DataflowError('INVALID_CONTRACT', 'Chunk publication requires its original record tuple')
    if not runner.e._transport.has_capacity:
        raise DataflowError('CAPACITY_PENDING', 'Chunk body awaits original delivery-table room')
    specs = runner.e._output_specs
    if len(specs) != 1 or specs[0].chunk_domain_id is None:
        raise DataflowError('FENCED', 'Chunk body requires its original independent output boundary')
    spec, = specs
    endpoint = runner._peer.endpoint
    if endpoint is None:
        raise DataflowError('FENCED', 'Chunk publication precedes physical transport installation')
    requirement = spec.transport_requirement
    allowed = ({'local_ref', 'local_channel'} if requirement == 'same_process' else
               {'shm'} if requirement == 'same_host_shared' else {'local_channel', 'shm', 'tcp'})
    offers = tuple(carrier for carrier in endpoint.carriers if carrier in allowed)
    if not offers:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk endpoint lacks the sealed transport capability')
    # A whole tuple can use native layout; otherwise one bounded frame body.
    # Both keep original row IDs and sequences and use the existing decoder.
    block = describe_buffer_block(records, bounds=runner.bounds)
    if block is not None and 'buffer_views' in endpoint.formats:
        from demiflow.execution.contracts.buffer_layout import layout_bytes
        metadata = len(layout_bytes(block.layout))
        runner._frame_call(admit_workspace, block.resident_bytes + metadata + 4096, runner.bounds)
        body, kind = block, 'buffer_views'
    else:
        if 'record_frames' not in endpoint.formats:
            # A local-only deployment can retain the exact original tuple.
            offers = tuple(carrier for carrier in offers if carrier in {'local_ref', 'local_channel'})
            if not offers or 'records' not in endpoint.formats:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk endpoint lacks its bounded record representation')
            body, kind = records, 'records'
        else:
            sizes = []
            for record in records:
                size, parts = runner._frame_call(frame_parts, record, runner.bounds)
                parts.close()
                sizes.append(size)
            size = sum(sizes)
            runner._frame_call(admit_workspace, 2 * size + 4096, runner.bounds)
            data = bytearray(size)
            at = 0
            for record, expected in zip(records, sizes):
                actual, parts = runner._frame_call(frame_parts, record, runner.bounds)
                if actual != expected:
                    parts.close()
                    raise DataflowError('INVALID_CONTRACT', 'Chunk record changed during original serialization')
                try:
                    for part in parts:
                        end = at + len(part)
                        data[at:end] = part
                        at = end
                finally:
                    parts.close()
            body, kind = bytes(data), 'record_frames'
    return runner._peer.put(body, format=kind, row_count=row_count, encoded_bytes=encoded_bytes,
                            carriers=offers, deadline_ms=runner.bounds.timeout_ms)


def register_chunk_body(runner, block):
    """Retain physical responsibility before its original ready/finished event."""
    if type(block) is not TransferBlock or block.peer is None:
        raise DataflowError('INVALID_CONTRACT', 'Live chunk publication requires its real peer body')
    work, epoch = runner._work_binding
    runner.e._transport.publish(block.block_id, owner=(work.work_id, epoch),
        partition=work.partition_id, key=block.peer['key'], lease=None, channels=None,
        notify=runner._chunk_input_admitted)
