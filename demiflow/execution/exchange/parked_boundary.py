"""Original durable sender custody for a consumer outside the captured cohort.

A retained sender block is pending input, never processed consumer progress.
Only the existing saved frontier and channel lease can prove that custody.
"""
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError


def read_parked_deliveries(contribution, *, work, physical, store, bounds, absent):
    """Verify exact saved durable sends to absent original consumer partitions.

    Reads share the original metadata and resident bounds. No synthesized
    consumer boundary, lease, ACK, route ordinal or source cursor is returned.
    """
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.storage.reading import read_json_artifact
    from .dataflow_channels import (_channel_evidence_state, _validate_completion_state,
        _validate_frontier, _verify_completion_deliveries)
    selected = tuple(spec for spec in physical.exchanges if spec.mode == 'durable_incremental'
        and work.partition_id in spec.producer_partitions
        and set(spec.consumer_partitions).intersection(absent))
    if not selected:
        return ()
    remaining = min(bounds.max_control_bytes, bounds.max_state_bytes)
    result, held = [], []
    def memory():
        return owned_control_memory((contribution, work, held, result),
                                    maximum=bounds.max_resident_bytes, unique=True)
    def read(ref):
        nonlocal remaining
        if type(ref) is not ArtifactRef or ref.size_bytes > remaining:
            raise DataflowError('BUDGET_EXCEEDED', 'Parked output exceeds original metadata window')
        value = read_json_artifact(store, ref, max_bytes=remaining, bounds=bounds,
            resident_bytes=bounds.max_resident_bytes, retained=memory())
        remaining -= ref.size_bytes
        held.append(value)
        return value
    frontier_ref = contribution.operator_states.get(identity(['worker-frontier', work.partition_id]))
    if frontier_ref is None or frontier_ref.media_type != 'application/json':
        raise DataflowError('CORRUPT_ARTIFACT', 'Parked output lost its original saved frontier')
    frontier = read(frontier_ref)
    worker_frontier_roots(frontier, bounds=bounds)
    for spec in selected:
        encoded = contribution.channels.get(spec.channel_id)
        if encoded is None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Parked output lost its original saved channel')
        ref = encoded if type(encoded) is ArtifactRef else ArtifactRef(**dict(encoded))
        channel = read(ref)
        state = _channel_evidence_state(channel, ref.media_type)
        _validate_completion_state(state, spec, bounds)
        if (channel['cut_id'], channel['plan_revision']) != (contribution.cut_id, physical.plan_revision):
            raise DataflowError('FENCED', 'Parked output belongs to another original capture')
        # Project only descriptors; all payload bodies remain owned by the
        # decoded original frontier. Admit the new tables before construction.
        admit_workspace(2048 + 256 * len(frontier['durable_deliveries']), bounds, retained=memory())
        sends = {key: value for key, value in frontier['durable_deliveries'].items()
                 if value['edge_id'] == spec.edge_id}
        fields = dict(closed_inputs=[],
            emitted_eoi=[spec.edge_id] if spec.edge_id in frontier['emitted_eoi'] else [],
            durable_deliveries=sends, consumed_deliveries={},
            transport_tails={spec.edge_id: frontier['transport_tails'][spec.edge_id]}
                if spec.edge_id in frontier['transport_tails'] else {})
        held.append(fields)
        _validate_frontier(fields, spec, state, bounds)
        def frame_call(fn, *args, retained=0, **kwargs):
            return fn(*args, retained=retained + memory(), **kwargs)
        _verify_completion_deliveries(sends, state, spec, store=store, bounds=bounds,
                                     partition=work.partition_id, frame_call=frame_call)
        for payload in sends.values():
            if payload['target_partition'] in absent:
                if len(result) >= bounds.max_pending_events:
                    raise DataflowError('BUDGET_EXCEEDED', 'Parked ranges exceed the original pending window')
                frame_call(admit_workspace, 8192, bounds)
                result.append(delivery_range(payload))
        held.pop()
        held.pop()
    return tuple(result)


def delivery_range(payload):
    """Project a validated original durable block without changing coordinates."""
    from demiflow.execution.contracts.transport import validate_transfer_payload
    block = validate_transfer_payload(payload)
    if block.artifact is None:
        raise DataflowError('FENCED', 'Parked delivery has no durable body')
    stream = dict(kind='edge', **{name: payload[name] for name in
        ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    member = dict(delivery_id=payload['delivery_id'], block_id=block.block_id,
        first_route_sequence=payload['first_route_sequence'],
        last_route_sequence=payload['last_route_sequence'], row_count=block.row_count,
        rows=[[0, block.row_count]])
    return stream, member
