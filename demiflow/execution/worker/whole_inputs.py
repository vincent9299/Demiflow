"""Consume the original work's fixed reliable inputs in its business owner.

11 validates materials and scopes, 16 validates the finite subsequence, and
13's already authenticated local boundary supplies processed ranges. This
module creates neither a new delivery identity nor another recovery authority.
"""
from dataclasses import replace
from types import MappingProxyType

from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_errors import DataflowError


def prepare_whole_inputs(executor):
    from ..exchange.dataflow_channels import validate_whole_input_refs
    from ..contracts.whole_finite_input import WholeFiniteSeal, validate_whole_finite_inputs
    from ..contracts.control_memory import owned_control_memory
    from ..contracts.record_codec import admit_workspace
    from .snapshot import _freeze as freeze_json

    work, epoch = executor._work_binding
    if work.chunk is not None:
        return
    services, workspace = executor._services, executor._frame_workspace
    if (services.work, services.assignment_epoch) != (work, epoch):
        raise DataflowError('FENCED', 'Whole input validation lost its original work')
    if getattr(executor, '_whole_input_facts', None) is not None:
        raise DataflowError('FENCED', 'Whole inputs already have an original owner')
    available = min(services.bounds.max_resident_bytes, workspace.query())
    if available <= 0:
        raise DataflowError('CAPACITY_PENDING', 'Whole input verification awaits original memory')
    # The original physical claim prevents a concurrent saver from spending
    # this verification workspace. Provider scans use the same narrowed cap.
    with workspace.business_scope():
        workspace.claim('business', available)
        facts = validate_whole_input_refs(work, physical=executor._physical, store=services.store,
            bounds=replace(services.bounds, max_resident_bytes=available))
        seals = {spec.edge_id: WholeFiniteSeal(ref, spec.scope_id, members)
                 for spec, ref, complete, members in facts if complete}
        validate_whole_finite_inputs(work, inputs=tuple(executor._input_specs),
            seals=seals, bounds=services.bounds)
        copying = owned_control_memory((facts, seals), maximum=available)
        admit_workspace(3 * copying, services.bounds, resident_bytes=available)
        facts = tuple((spec, ref, complete, members if complete else
            tuple(freeze_json(payload) for payload in members)) for spec, ref, complete, members in facts)
        deliveries = {payload['delivery_id']: payload for spec, ref, complete, members in facts
                      if not complete for payload in members}
        size = owned_control_memory((facts, seals, deliveries), maximum=available,
                                    unique=True, retained_only=True)
    if size > services.bounds.max_control_bytes or not workspace.hold_queue(size):
        raise DataflowError('CAPACITY_PENDING', 'Whole input descriptors await original control room')
    executor._whole_input_facts, executor._whole_input_seals = facts, MappingProxyType(seals)
    executor._whole_input_deliveries = MappingProxyType(deliveries)
    executor._whole_input_bytes = size


def release_whole_inputs(executor):
    size = getattr(executor, '_whole_input_bytes', 0)
    if size:
        executor._frame_workspace.release_queue(size)
    executor._whole_input_facts = executor._whole_input_seals = None
    executor._whole_input_deliveries = None
    executor._whole_input_bytes = 0


def require_finite_input(services, spec, ref):
    """A valid seal is readable only when frozen in this exact original work."""
    work = services.work
    if (work is None or work.chunk is not None or ref not in work.input_refs
            or spec not in services.assignment.inputs or work.partition_id not in spec.consumer_partitions):
        raise DataflowError('FENCED', 'Finite input is outside the original fixed work references')


def install_whole_inputs(runner):
    work, epoch = runner._work_binding
    if work.chunk is not None:
        return
    facts = getattr(runner.e, '_whole_input_facts', None)
    if facts is None:
        raise DataflowError('FENCED', 'Whole runner has no verified fixed input projection')
    if runner.e._work_binding != (work, epoch):
        raise DataflowError('FENCED', 'Whole input installation changed its original work')
    for spec, ref, complete, members in facts:
        if complete:
            # Reuses existing finite restoration/adoption. No synthetic ACK:
            # an actual original finite_input retry can receive its own ACK.
            runner._adopt_finite_input(spec, ref)
    runner._whole_input_position = (0, 0)


def advance_whole_inputs(runner):
    """Queue at most one original durable carrier, after earlier saved gaps."""
    if runner._replaying_checkpoint:
        return False
    generation, _ = runner.e._frame_workspace.queue_capacity()
    if getattr(runner, '_whole_input_wait_generation', None) == generation:
        return False
    facts = getattr(runner.e, '_whole_input_facts', None) or ()
    outer, inner = getattr(runner, '_whole_input_position', (len(facts), 0))
    while outer < len(facts):
        spec, ref, complete, members = facts[outer]
        if complete or inner == len(members):
            outer, inner = outer + 1, 0
            continue
        payload = members[inner]
        work, epoch = runner._work_binding
        command = dict(thaw_json(payload), kind='data', work_id=work.work_id, assignment_epoch=epoch)
        # Original receiver admission is authoritative, including backpressure.
        # Never change producer work/epoch, block id, route or ACK recipient.
        receipt = runner.receive(command)
        if receipt['phase'] != 'queue_accepted':
            runner._whole_input_wait_generation = generation
            return False
        runner._whole_input_wait_generation = None
        runner._whole_input_position = (outer, inner + 1)
        return True
    runner._whole_input_position = (outer, inner)
    return False


def whole_inputs_pending(runner):
    facts = getattr(runner.e, '_whole_input_facts', None) or ()
    outer, inner = getattr(runner, '_whole_input_position', (len(facts), 0))
    return any(not complete and (inner if i == outer else 0) < len(members)
        for i, (_, _, complete, members) in enumerate(facts) if i >= outer)


def fixed_row_progress(runner, payload, index):
    """Return original processed status and one tentative exact-row update.

    Saved gaps drain first. A frozen carrier may still overlap a processed
    prefix or a partial original block; those rows are validated but not fed
    into business again. New rows use the existing local-boundary recorder.
    """
    original = (getattr(runner.e, '_whole_input_deliveries', None) or {}).get(payload['delivery_id'])
    if original is None:
        return False, None
    from ..contracts.local_boundary import checkpoint_block_matches, checkpoint_stream_id
    from ..exchange.boundary_prefix import covered_by_prefix, prefix_maps
    stream = dict(kind='edge', **{name: payload[name] for name in
        ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    block = dict(delivery_id=payload['delivery_id'], block_id=payload['block']['block_id'],
        first_route_sequence=payload['first_route_sequence'], last_route_sequence=payload['last_route_sequence'],
        row_count=payload['block']['row_count'], rows=[])
    # The full original payload is checked before its mutable receiver copy
    # drops the locator. The immutable proof retained by the work never changes.
    original_block = dict(block, block_id=original['block']['block_id'],
        row_count=original['block']['row_count'], first_route_sequence=original['first_route_sequence'],
        last_route_sequence=original['last_route_sequence'])
    if (any(payload[name] != original[name] for name in ('edge_id', 'producer_partition',
            'target_partition', 'route_epoch')) or not checkpoint_block_matches(block, original_block)):
        raise DataflowError('FENCED', 'Fixed carrier changed its original stream or block')
    prefix = prefix_maps(runner._checkpoint_prefix)['inputs'].get(checkpoint_stream_id(stream))
    if covered_by_prefix(block, prefix):
        return True, None
    old = runner._checkpoint_input_blocks.get((stream['edge_id'], stream['producer_partition']), {}).get(block['delivery_id'])
    if old is not None:
        if not checkpoint_block_matches(old, block):
            raise DataflowError('FENCED', 'Fixed carrier changed its authenticated restored block')
        if any(start <= index < end for start, end in old['rows']):
            return True, None
    return False, runner._prepare_recovered_input(stream, block, index, runner._exchange[stream['edge_id']])


def validate_fixed_payload(runner, payload):
    """Check the full original locator before receiver decoding drops it."""
    original = (getattr(runner.e, '_whole_input_deliveries', None) or {}).get(payload['delivery_id'])
    if original is not None and thaw_json(original) != thaw_json(payload):
        raise DataflowError('FENCED', 'Fixed carrier changed its authenticated original payload')
