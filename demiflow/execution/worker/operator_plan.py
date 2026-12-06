"""Passive owner declarations for the independent local checkpoint path.

The compiler consumes these values before placement. This module opens no
source, constructs no business callback and grants no resource. Unsupported
adapters return no proof, preserving the distinction from an empty state.
"""
from ..contracts.dataflow import PartitionWork
from ..contracts.dataflow_codec import encode_wire
from ..contracts.dataflow_errors import DataflowError
from .operator_budget import operator_unit_memory, terminal_snapshot_memory


def operator_checkpoint_limits(graph, *, stages, exchanges, sources, splits, policy, bounds,
                               output_rows=16, output_segments=8, restore_proof=True):
    """Compose each original local unit's complete finite state and output owners.

    Output rows/segments are bounded buffering capacity, never a coordinated
    capture trigger or a change to business batch membership. All input and
    output logical edges remain present even when the physical stage is fused.
    This first assembly accepts the same local scalar adapters as the Worker;
    remote/chunk/native/shared owners require their corresponding proof.
    """
    from ..contracts.dataflow import shared_binding
    from ..contracts.dataflow_kinds import kinds_with
    from ..contracts.relational_region import interpret_region
    from ..kernels.operator_image_budget import operator_image_memory
    from ..sources.chunk_metadata import (
        source_chunk_metadata_bounds, source_control_memory_bound, source_control_node_bound,
    )
    from .checkpoint_budget import checkpoint_row_format_bound
    if (type(output_rows) is not int or not 0 < output_rows <= bounds.max_pending_events
            or type(output_segments) is not int or not 0 < output_segments <= bounds.max_pending_events):
        raise DataflowError('INVALID_CONTRACT', 'Operator output capacity requires finite original windows')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if (graph.jobs or not stages or any(len(stage.partitions) != 1 for stage in stages)
            or {occ for stage in stages for occ in stage.occurrences} != set(nodes)
            or any(interpret_region(graph, stage) is not None for stage in stages)
            or any(shared_binding(node.kernel.configuration, node.occurrence_id) is not None
                   for node in graph.nodes)):
        return None
    from ..contracts.operator_routes import require_operator_forward
    by_occurrence = {occ: stage for stage in stages for occ in stage.occurrences}
    remote_inputs = {occ: [] for occ in nodes}
    for exchange in exchanges:
        try:
            require_operator_forward(exchange)
        except DataflowError as error:
            if error.code != 'UNSUPPORTED_CAPABILITY':
                raise
            return None
        edge = next(edge for edge in graph.edges if edge.edge_id == exchange.edge_id)
        if by_occurrence[edge.producer].stage_id != by_occurrence[edge.consumer].stage_id:
            remote_inputs[edge.consumer].append(edge.producer)
    source_map = {source.source_id: source for source in sources}
    split_map = {}
    for split in splits:
        split_map.setdefault(split.source_id, []).append(split)
    if any(source.kind not in ('range', 'items') for source in sources):
        return None  # No native schema/backing or split-switching proof yet.
    if any(len(split_map.get(node.occurrence_id, ())) != 1 for node in graph.nodes if node.kind == 'source'):
        return None
    row = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
        splits=splits, policy=policy, bounds=bounds)
    if row is None:
        return None
    frame, body, codec, _ = row
    wire_sizes = {}
    for stage in stages:
        work = PartitionWork('demiflow.partition_work.v1', 'f' * 64, stage.stage_id, stage.partitions[0],
            tuple(split.split_id for occ in stage.occurrences for split in splits if split.source_id == occ), ())
        wire_sizes[stage.stage_id] = len(encode_wire(work, type_name='PartitionWork', bounds=bounds))
    preserving = kinds_with('keeps_layout')
    single_forest = all(node.kind in ('source', 'terminal') or
        node.kernel.kind in preserving and node.kernel.kind != 'RandomShuffleOp' for node in graph.nodes)
    if not single_forest:
        return None  # A different original block topology needs its own bound.
    if bounds.max_row_bytes + 2 > bounds.max_control_bytes or bounds.max_row_bytes // 3 + 2 > 65536:
        return None
    # Scalar terminal columns are names from its first bounded mapping row.
    # The list's JSON string fragments are a subset of that typed payload.
    # Every empty-name entry still needs two quotes and a separator.
    terminal = terminal_snapshot_memory(bounds=bounds, partitions=1,
        columns_bytes=bounds.max_row_bytes + 2, columns_nodes=bounds.max_row_bytes // 3 + 2)
    if terminal is None:
        return None
    result = {}
    for node in graph.nodes:
        occurrence = node.occurrence_id
        stage = by_occurrence[occurrence]
        incoming = sum(edge.consumer == occurrence for edge in graph.edges)
        outgoing = sum(edge.producer == occurrence for edge in graph.edges)
        cursor_bytes = cursor_nodes = state_capture = state_save = pending = image = image_workspace = 0
        if node.kind == 'source':
            split, = split_map[occurrence]
            snapshot = source_map[occurrence]
            metadata = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
            cursor_nodes = source_control_node_bound(snapshot, split, bounds=bounds)
            state_capture = source_control_memory_bound(snapshot, split, bounds=bounds)
            if metadata is None or cursor_nodes is None or state_capture is None:
                return None
            cursor_bytes = metadata[0]
            state_capture += 4096  # Frozen source shell and fixed scalar cursor owners.
        elif node.kind == 'terminal':
            state_capture, state_save = terminal.capture_bytes, terminal.save_bytes
        else:
            memory = operator_image_memory(node.kernel, occurrence_id=occurrence,
                partition_id=stage.partitions[0], bounds=bounds,
                record_bytes=frame, record_memory_bytes=body + codec)
            if memory is None:
                return None
            image, image_workspace, pending = memory.image_bytes, memory.workspace_bytes, memory.pending_inputs
        try:
            result[occurrence] = operator_unit_memory(bounds=bounds,
                input_streams=incoming, input_ranges=0 if not incoming else 2 * (incoming + pending + output_rows),
                pending_inputs=pending, output_streams=outgoing, output_rows=output_rows,
                # Saved output-only windows coexist until this unit reaches
                # its next state boundary. Every segment's route selections
                # consume ranges, even when cumulative coverage is contiguous.
                output_ranges=2 * (outgoing + output_rows * output_segments) if outgoing else 0,
                output_segments=output_segments if outgoing else 0,
                row_bytes=body, row_codec_bytes=codec, image_bytes=image, image_workspace_bytes=image_workspace,
                work_wire_bytes=wire_sizes[stage.stage_id], cursor_bytes=cursor_bytes, cursor_nodes=cursor_nodes,
                source_window=node.kind == 'source', state_capture_bytes=state_capture,
                state_save_bytes=state_save, restore_proof=restore_proof, remote_inputs=len(remote_inputs[occurrence]))
        except DataflowError as error:
            if error.code != 'RESOURCE_INFEASIBLE':
                raise
            return None
    if restore_proof:
        # The foreign producer's head/runtime is decoded serially, then only
        # its bounded route facts remain. Use its original full codec proof;
        # no neighbor's business image is loaded or borrowed.
        original_windows = {occ: value['restore_workspace_bytes'] for occ, value in result.items()}
        for occurrence, producers in remote_inputs.items():
            result[occurrence]['restore_workspace_bytes'] = max(
                result[occurrence]['restore_workspace_bytes'],
                max((original_windows[producer] for producer in producers), default=0))
        from ..contracts.operator_replay_index import MAX_ROOTS
        encoded = sum(8192 + value['output_streams'] * (4096 + 4096 * MAX_ROOTS)
            + len(remote_inputs[occ]) * (8192 + 4096 * MAX_ROOTS) for occ, value in result.items())
        nodes = sum(64 + value['output_streams'] * (32 + 32 * MAX_ROOTS)
            + len(remote_inputs[occ]) * (64 + 32 * MAX_ROOTS) for occ, value in result.items())
        if encoded > min(bounds.max_control_bytes, bounds.max_state_bytes) or nodes > 65536:
            return None
    return result
