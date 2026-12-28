"""Next independent candidates in the original shared storage reservation."""
from dataclasses import replace

from ..contracts.dataflow_errors import DataflowError


def terminal_manifest_reservation(*, bounds):
    """Fixed manifest and staging allowance inside every terminal candidate."""
    from ..storage.staging import staging_growth_step
    return bounds.max_control_bytes + staging_growth_step(bounds.max_spill_bytes)


def operator_checkpoint_storage(unit_limits, *, graph, stages, bounds, sources, splits, exchanges, policy,
                                finite_tails=False, run_close_proof=False):
    """Bound new material for one pending candidate per declared local unit.

    Existing confirmed bodies remain actually charged. They are never counted
    as free bytes by this proof; 15 can replenish P only from truly free space.
    Ordinary output-only saves consume the candidate's finite segment allowance.
    Indexed spools reserve one append window plus final state; prior saved
    windows stay actually charged, and the original ledger refills only from
    free bytes. Unknown output extent is never represented as free storage.
    This query opens no source and writes/reserves no storage.
    """
    from ..worker.checkpoint_budget import checkpoint_row_format_bound, checkpoint_output_frame_bytes
    from ..storage.segments import chunk_storage_bound, record_tail_storage_bound
    from ..storage.block_capture import forest_seal_storage_bound
    from ..storage.staging import staging_growth_step
    from ..outputs.sinks import publication_storage_bound, completion_business_minimum
    from ..contracts.value_dependencies import reference_only_sources
    refs = reference_only_sources(graph)
    value_dependencies = bool(graph.jobs)
    current_lifetimes = all(value.get('progress_revision', 0) >= 4 for value in unit_limits.values())
    local_material = (run_close_proof or current_lifetimes) and all(
        'format_capacity_bytes' in value for value in unit_limits.values())
    windowed = local_material and current_lifetimes and all(
        'spool_index_roots' in value for value in unit_limits.values())
    nodes = tuple(node for node in graph.nodes if node.occurrence_id not in refs)
    if (not stages or set(unit_limits) != {node.occurrence_id for node in nodes}):
        return None
    if refs or value_dependencies:
        from ..contracts.value_dependencies import row_resource_graph
        graph = row_resource_graph(graph)
        sources = tuple(source for source in sources if source.source_id not in refs)
    from ..worker.checkpoint_budget import checkpoint_closed_payload_bound
    payloads = {value.get('row_payload_bytes') for value in unit_limits.values()}
    if len(payloads) != 1:
        return None
    payload = next(iter(payloads))
    if payload is not None and payload != (checkpoint_closed_payload_bound(graph,
            sources=sources, bounds=bounds, allow_rename=bool(payload)) or 0):
        return None
    row = checkpoint_row_format_bound(graph, exchanges=exchanges,
        sources=sources, splits=splits, policy=policy,
        bounds=replace(bounds, max_row_bytes=payload) if payload else bounds)
    if row is None:
        return None
    frame = row[0]
    from ..worker.checkpoint_budget import _finite_entry_counts, materialized_source_counts
    inputs, outputs = _finite_entry_counts(graph, bounds=bounds, stages=stages,
        structural=True, streaming_groups=True,
        source_counts=materialized_source_counts(sources) if value_dependencies else None,
        fixed_predictions=value_dependencies) if finite_tails else ({}, {})
    ordinary_tail = record_tail_storage_bound(bounds=bounds)
    def tail(node):
        # A live/frozen tail cannot contain more than all original rows of
        # this owner. Limit's sealed extent remains valid even when its input
        # expands indefinitely. Unknown extents retain the ordinary ceiling.
        count = (inputs if node.kind == 'terminal' else outputs).get(node.occurrence_id)
        return ordinary_tail if count is None else min(ordinary_tail, count * frame)
    document = min(bounds.max_control_bytes, bounds.max_state_bytes)
    extent = staging_growth_step(bounds.max_spill_bytes)
    total = 0
    unit_storage = {}
    partitions = {occ: len(stage.partitions) for stage in stages for occ in stage.occurrences}
    has_demand = run_close_proof or any(node.kernel.kind in ('LimitOp', 'take') for node in graph.nodes)
    try:
        for node in nodes:
            before = total
            limits = unit_limits[node.occurrence_id]
            # v14's measured source/image owners bound these local runtime
            # and manifest documents before capture. Two copies of the full
            # global state ceiling are not two new local documents. Native
            # terminal/index material retains its separate bound below. The
            # run-close format uses these same owners; sealed older run plans
            # keep their exact original arithmetic.
            local_document = (min(document, max(limits['capture_bytes'], limits['save_bytes']))
                if value_dependencies or local_material else document)
            # Indexed roots refer to previously written, still charged bodies.
            # The serial Saver appends one bounded delta per stream; reserving
            # every retained root as new output duplicates those old bodies.
            segments = (limits['output_streams'] if local_material and limits.get('spool_index_roots', 0)
                        else limits['output_segments'])
            rows = limits['output_rows'] * segments
            from ..kernels.operator_image_budget import streaming_group_state
            if streaming_group_state(node.kernel) and outputs.get(node.occurrence_id) is not None:
                # Every original group is nonempty and removes its members.
                # Separate byte-limited segments cannot multiply that complete
                # output extent. Keep one full copy per logical route; neither
                # sampling row sizes nor sharing native bodies is assumed.
                rows = min(rows, outputs[node.occurrence_id] * limits['output_streams'])
            position_carrier = 16384 + 21 * limits['output_rows']
            if limits['output_segments'] and position_carrier > bounds.max_control_bytes:
                return None
            # Closed RecordBlocks trees include actual frames, scratch and all
            # changed indexes. Route fan-out is overcounted, never discounted.
            frames = frame * rows
            if limits.get('output_payload_bytes'):
                frames = segments * checkpoint_output_frame_bytes(
                    row_frame_bytes=frame, rows=limits['output_rows'],
                    payload_bytes=limits['output_payload_bytes'], bounds=bounds)
            if 'format_capacity_bytes' in limits:
                # The original writer rejects a frame larger than its cold
                # reader's complete holding window BEFORE writing new bytes.
                # Reused exchange bodies create no new frame material here;
                # their original physical owner remains charged. Count all
                # rows conservatively, with no native-body/alias discount.
                # v1-v7 arithmetic remains exact for sealed history.
                frames = min(frames, rows * limits['format_capacity_bytes'])
            material = chunk_storage_bound(payload_bytes=frames, record_count=rows, bounds=bounds)
            # One typed position carrier per segment, one runtime carrier and
            # one local manifest. Store.put can retain its next staging extent.
            total += material + segments * position_carrier
            total += 2 * local_document + limits['image_bytes'] + extent
            if limits.get('spool_index_roots', 0):
                # One leaf and a binary carry write at most the original
                # six-copy forest/tail metadata allowance. Older pages remain
                # physically charged; this is the next append window only.
                total += limits['spool_metadata_bytes']
            if has_demand:
                total += document + extent  # Original stop facts retained by an early final version.
            if node.kind == 'source':
                # The closed scalar source can keep one undelivered original
                # Record beside its cursor; immutable external refs aren't copied.
                total += frame + document + extent
            elif node.kind == 'terminal':
                # The live terminal owns old bodies. Only its frozen tail and
                # newly sealed original index/manifest are candidate material.
                # The frozen prefix borrows the already charged business
                # scratch. Store.put creates one new staged inode and settles
                # that same charge into the durable object atomically. It
                # does not allocate another copy at publication. Preserve the
                # old sealed reservation arithmetic outside the v14 proof.
                total += ((1 if value_dependencies or local_material else 2) * tail(node)
                    + forest_seal_storage_bound(bounds=replace(bounds, max_partitions=1))
                    + terminal_manifest_reservation(bounds=bounds))
            for exchange in exchanges:
                if (exchange.mode == 'finite_sealed' and any(edge.edge_id == exchange.edge_id
                        and edge.producer == node.occurrence_id for edge in graph.edges)):
                    total += ((1 if value_dependencies or local_material else 2) * tail(node)
                        + forest_seal_storage_bound(bounds=replace(bounds, max_partitions=1))
                        + bounds.max_control_bytes + extent)
            unit_storage[node.occurrence_id] = total - before
            # Historical plans reserve a candidate for every partition.
            total += (partitions[node.occurrence_id] - 1) * (total - before)
        if windowed and policy.max_active_workers is not None:
            # A Worker owns one current work, and parking/reassignment requires
            # quiet confirmed heads with no unfinished candidate. Keep every
            # unit's next material inside that work, including shared groups,
            # beside every other active Worker. Dormant logical partitions do
            # not also write candidates. Previously saved bodies stay actually
            # charged; the existing v2 append window refills only from free
            # storage and never refunds those bodies or bypasses the ceiling.
            # Passive plans without a worker ceiling keep the full reserve.
            work_peak = max(sum(unit_storage[occ] for occ in stage.occurrences) for stage in stages)
            total = min(total, policy.max_active_workers * work_peak)
        terminal_tails = {stage.stage_id: max(tail(node) for node in graph.nodes
            if node.kind == 'terminal' and node.occurrence_id in stage.occurrences)
            for stage in stages if any(node.kind == 'terminal' and node.occurrence_id in stage.occurrences
                                       for node in graph.nodes)} if finite_tails else None
        publication = publication_storage_bound(graph, stages, bounds=bounds, terminal_tail_bytes=terminal_tails,
            fixed_inputs=value_dependencies)
        if publication is None:
            return None
        # v4 keeps the original natural-completion/publication workspace
        # outside P: those writers use ordinary storage, not a candidate's
        # purpose. Reserving it inside P can starve their staging growth before
        # the Driver is able to release P for final publication. Old sealed
        # proofs retain their exact arithmetic.
        separate_completion = all('output_payload_bytes' in value for value in unit_limits.values())
        if not separate_completion:
            total += publication
    except DataflowError as error:
        if error.code not in ('BUDGET_EXCEEDED', 'RESOURCE_INFEASIBLE'):
            raise
        return None
    completion = max(publication, completion_business_minimum(bounds=bounds)) if separate_completion else (
        completion_business_minimum(bounds=bounds))
    if total >= 2**63 or total + completion > bounds.max_spill_bytes:
        return None
    return total
