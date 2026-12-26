"""Passive owner declarations for the independent local checkpoint path.

The compiler consumes these values before placement. This module opens no
source, constructs no business callback and grants no resource. Unsupported
adapters return no proof, preserving the distinction from an empty state.
"""
from ..contracts.dataflow import ArtifactRef, PartitionWork
from ..contracts.dataflow_codec import encode_wire
from ..contracts.dataflow_errors import DataflowError
from .operator_budget import manifest_events, operator_unit_memory, terminal_snapshot_memory


from contextlib import contextmanager
from contextvars import ContextVar


_compilation_proofs = ContextVar('demiflow_operator_compilation_proofs', default=None)


@contextmanager
def compilation_budget_proofs():
    """Retain immutable layout facts and one scalar image proof per node.

    The table belongs to one compilation and one immutable physical layout.
    A changed layout discards it; no runtime state or business image is saved.
    """
    cache = {}
    token = _compilation_proofs.set(cache)
    try:
        yield
    finally:
        cache.clear()
        _compilation_proofs.reset(token)


def _has_demand(graph, *, close_proof, run_close_proof):
    kinds = ('LimitOp', 'take')
    if close_proof:
        kinds += ('iter_rows', 'iter_batches')
    if run_close_proof:
        kinds += ('run',)
    return any(node.kernel.kind in kinds for node in graph.nodes)


def _demand_limits(graph, stages, exchanges, sources, splits, *, bounds, policy,
                   demand_proof, delivery_blocks, close_proof, run_close_proof, progress_revision):
    """Report bounds depend on layout and grammar, never the trial's buffer sizes."""
    from .completion_budget import _satisfaction_member_limit, _natural_frontier_bounds
    from ..contracts.completion_bounds import control_value_format_bound
    demands = {}
    has_demand = _has_demand(graph, close_proof=close_proof, run_close_proof=run_close_proof)
    frontiers = (_natural_frontier_bounds(graph, stages, exchanges, sources, splits,
        bounds=bounds, policy=policy, finite_extents=demand_proof,
        delivery_blocks=delivery_blocks) if has_demand else None)
    if has_demand and frontiers is None:
        return None
    for stage in stages:
        # The original stop report contains physical ingress facts. It
        # carries no global-cut replay or pending kernel image; use that
        # original format proof, independently of retired cut trigger limits.
        member = _satisfaction_member_limit(graph, stages=stages, exchanges=exchanges,
            sources=sources, splits=splits, bounds=bounds, stage=stage, policy=policy, _snapshots=frontiers,
            consumer_close=close_proof, run_close=run_close_proof, independent_work=progress_revision >= 5)
        if member is None:
            return None
        # One flat original output-demand table can coexist with this work's
        # own complete stop set. It is bounded by the same full v3 grammar.
        copies = 2 if (any(node.kernel.kind == 'LimitOp' for node in graph.nodes)
            and any(edge.producer in stage.occurrences and edge.consumer not in stage.occurrences
                    for edge in graph.edges)) else 1
        proof = (control_value_format_bound(encoded_bytes=8192 + copies * member.count * (member.encoded_bytes + 1),
            nodes=128 + copies * member.count * member.nodes) if member.count else None)
        if member.count and (proof is None or proof.encoded_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes)):
            return None
        demands[stage.stage_id] = proof
    return has_demand, demands


def operator_checkpoint_limits(graph, *, stages, exchanges, sources, splits, policy, bounds,
                               output_rows=16, output_segments=8, restore_proof=True, expansion_proof=False,
                               payload_proof=False, sealed_payload_bytes=None, demand_proof=False, close_proof=False,
                               format_capacity_bytes=None, state_capacity_proof=False, image_capacity_proof=False,
                               finite_replay_proof=False, input_capacity_proof=False, spool_index_proof=False,
                               value_dependency_proof=False, attempt_only_proof=False, run_close_proof=False, progress_revision=0):
    """Compose each original local unit's complete finite state and output owners.

    Output rows/segments are bounded buffering capacity, never a coordinated
    capture trigger or a change to business batch membership. All input and
    output logical edges remain present even when the physical stage is fused.
    Source cursors, native backing, rows and kernel images require complete
    original owner proofs; a missing chunk/shared adapter grants nothing.
    """
    from ..contracts.relational_region import interpret_region
    from ..kernels.operator_image_budget import (
        operator_image_memory, measured_operator_state, drained_stateless_calls, streaming_group_state,
    )
    from ..sources.chunk_metadata import (
        source_chunk_metadata_bounds, source_control_memory_bound, source_control_node_bound,
    )
    from .checkpoint_budget import checkpoint_row_format_bound
    if type(state_capacity_proof) is not bool or state_capacity_proof and format_capacity_bytes is None:
        raise DataflowError('INVALID_CONTRACT', 'Measured state requires its original format capacity')
    if type(image_capacity_proof) is not bool or image_capacity_proof and not state_capacity_proof:
        raise DataflowError('INVALID_CONTRACT', 'Measured images require complete original state capacity')
    if type(finite_replay_proof) is not bool or finite_replay_proof and not image_capacity_proof:
        raise DataflowError('INVALID_CONTRACT', 'Finite replay requires complete original image capacity')
    if type(input_capacity_proof) is not bool or input_capacity_proof and not finite_replay_proof:
        raise DataflowError('INVALID_CONTRACT', 'Input capacity requires complete original producer windows')
    if type(spool_index_proof) is not bool or spool_index_proof and not input_capacity_proof:
        raise DataflowError('INVALID_CONTRACT', 'Indexed output requires complete original input capacity')
    if type(value_dependency_proof) is not bool or value_dependency_proof and not spool_index_proof:
        raise DataflowError('INVALID_CONTRACT', 'Value dependencies require complete original local owner proofs')
    if type(attempt_only_proof) is not bool or attempt_only_proof and not spool_index_proof:
        raise DataflowError('INVALID_CONTRACT', 'Attempt-only progress requires its complete original owner proof')
    if type(run_close_proof) is not bool or run_close_proof and not close_proof:
        raise DataflowError('INVALID_CONTRACT', 'Run close requires its complete original demand proof')
    opaque = any(node.kernel.state == 'nonrecoverable' for node in graph.nodes)
    if opaque and not attempt_only_proof:
        return None
    if format_capacity_bytes is not None and (type(format_capacity_bytes) is not int
            or not 0 < format_capacity_bytes <= bounds.max_resident_bytes
            or not (restore_proof and expansion_proof and payload_proof and demand_proof and close_proof)):
        raise DataflowError('INVALID_CONTRACT', 'Measured formats require a complete original capacity declaration')
    if (type(output_rows) is not int or not 0 < output_rows <= bounds.max_pending_events
            or type(output_segments) is not int or not 0 < output_segments <= bounds.max_pending_events):
        raise DataflowError('INVALID_CONTRACT', 'Operator output capacity requires finite original windows')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if value_dependency_proof:
        from ..contracts.value_dependencies import reference_only_sources
        nodes = {occ: node for occ, node in nodes.items() if occ not in reference_only_sources(graph)}
    close_proof = close_proof and any(node.kernel.kind in ('iter_rows', 'iter_batches') for node in graph.nodes)
    if (graph.jobs and not value_dependency_proof or not stages
            or {occ for stage in stages for occ in stage.occurrences} != set(nodes)
            or any(interpret_region(graph, stage) is not None for stage in stages)):
        return None
    if value_dependency_proof:
        from ..contracts.value_dependencies import row_resource_graph
        graph = row_resource_graph(graph)
        sources = tuple(source for source in sources if source.source_id in nodes)
    cache = _compilation_proofs.get()
    if cache is not None:
        basis = (graph, stages, exchanges, sources, splits, policy, bounds)
        if cache.get('basis') != basis:
            cache.clear()
            cache.update(basis=basis, images={}, sources={})
    from ..contracts.operator_routes import require_operator_incremental, operator_route_producers, operator_route_targets
    by_occurrence = {occ: stage for stage in stages for occ in stage.occurrences}
    if any(nodes[edge.consumer].kernel.kind == 'WriteOp'
            and by_occurrence[edge.producer].stage_id == by_occurrence[edge.consumer].stage_id
            for edge in graph.edges):
        return None  # Original publication admission is on this physical input boundary.
    remote_inputs = {occ: [] for occ in nodes}
    incoming_edges, outgoing_edges = {occ: [] for occ in nodes}, {occ: [] for occ in nodes}
    edges_by_id = {}
    for edge in graph.edges:
        edges_by_id.setdefault(edge.edge_id, edge)
        incoming_edges[edge.consumer].append(edge)
        outgoing_edges[edge.producer].append(edge)
    input_exchanges, output_exchanges = {occ: [] for occ in nodes}, {occ: [] for occ in nodes}
    for exchange in exchanges:
        try:
            require_operator_incremental(exchange)
        except DataflowError as error:
            if error.code != 'UNSUPPORTED_CAPABILITY':
                raise
            return None
        edge = edges_by_id[exchange.edge_id]
        input_exchanges[edge.consumer].append(exchange)
        output_exchanges[edge.producer].append(exchange)
        if by_occurrence[edge.producer].stage_id != by_occurrence[edge.consumer].stage_id:
            # Limits are shared by the occurrence's work instances. Count
            # the largest actual incoming membership, never a sampled flow.
            members = max(len(operator_route_producers(exchange, partition))
                          for partition in exchange.consumer_partitions)
            remote_inputs[edge.consumer].extend([edge.producer] * members)
    source_map = {source.source_id: source for source in sources}
    split_map = {}
    for split in splits:
        split_map.setdefault(split.source_id, []).append(split)
    if any(len(split_map.get(node.occurrence_id, ())) != len(by_occurrence[node.occurrence_id].partitions)
           for node in nodes.values() if node.kind == 'source'):
        return None
    # The original source owner proves complete cursor, native-parent and
    # Record formats below. Do not replace that proof with a scalar-kind list.
    from dataclasses import replace
    from .checkpoint_budget import checkpoint_closed_payload_bound
    # A nominal demand frontier retains per-delivery provenance. Taking
    # a newly proved rename bound there can select a larger control image
    # before the measured format is even tried. Keep the original nominal
    # trial and apply the refinement to the bounded format. Replay always
    # reconstructs the proof selected by the sealed plan.
    allow_rename = (sealed_payload_bytes != 0 if sealed_payload_bytes is not None else
        format_capacity_bytes is not None or not _has_demand(
            graph, close_proof=close_proof, run_close_proof=run_close_proof))
    payload = checkpoint_closed_payload_bound(graph, sources=sources, bounds=bounds,
        allow_rename=allow_rename) if payload_proof else None
    row_bounds = bounds if payload is None else replace(bounds, max_row_bytes=payload)
    prior_row = None if cache is None else cache.get('row')
    if prior_row is not None and prior_row[0] == row_bounds:
        row = prior_row[1]
    else:
        row = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=row_bounds)
        if cache is not None:
            cache['row'] = (row_bounds, row)
    if row is None:
        return None
    frame, body, codec, _ = row
    if format_capacity_bytes is not None:
        # Source handoff retains its original Record/native parent in this
        # output owner before acknowledging the reader and becoming safe.
        # A source capture then owns its cursor, not another pending body.
        # Measure the complete retained parent and cold codec, just as for a
        # UDF output; a small row never discounts a larger native allocation.
        body, codec = min(body, format_capacity_bytes), min(codec, format_capacity_bytes)
    # Work membership and its encoded reference grammar do not depend on the
    # optional row/byte buffer trial. Reuse this immutable proof only inside
    # the existing compilation/layout scope; a changed basis or grammar
    # revision recomputes it before any new owner limits are returned.
    prior_wire = None if cache is None else cache.get('wire')
    wire_revision = progress_revision >= 3
    if prior_wire is not None and prior_wire[0] == wire_revision:
        wire_sizes = prior_wire[1]
    else:
        wire_sizes = {}
        for stage in stages:
            sizes = []
            from ..contracts.record_codec import SEAL_MEDIA_TYPE
            finite_inputs = sum(exchange.mode == 'finite_sealed'
                and edges_by_id[exchange.edge_id].consumer in stage.occurrences
                and edges_by_id[exchange.edge_id].producer not in stage.occurrences for exchange in exchanges)
            # A legal control character occupies six encoded JSON bytes, wider
            # than a four-byte Unicode scalar. Keep older sealed proofs unchanged.
            reference_key = ('\x00' if progress_revision >= 3 else '\U0010ffff') * 1024
            references = tuple(ArtifactRef(digest='f' * 64, size_bytes=2**63 - 1, store_id='s' * 128,
                key=reference_key, media_type=SEAL_MEDIA_TYPE) for _ in range(finite_inputs))
            for index, partition in enumerate(stage.partitions):
                work = PartitionWork('demiflow.partition_work.v1', 'f' * 64, stage.stage_id, partition,
                    tuple(split.split_id for occ in stage.occurrences
                          for offset, split in enumerate(split_map.get(occ, ()))
                          if offset % len(stage.partitions) == index), references)
                sizes.append(len(encode_wire(work, type_name='PartitionWork', bounds=bounds)))
            wire_sizes[stage.stage_id] = max(sizes)
        if cache is not None:
            cache['wire'] = (wire_revision, wire_sizes)
    from ..kernels.operator_image_budget import (operator_scalar_layout, finite_spool_state,
                                                finite_operator_image_memory)
    from .checkpoint_budget import _finite_entry_counts, materialized_source_counts
    counts_key = (value_dependency_proof or progress_revision >= 3, value_dependency_proof or progress_revision >= 5)
    previous = None if cache is None else cache.get('finite_counts')
    if previous is not None and previous[0] == counts_key:
        finite_counts, finite_outputs_count = previous[1]
    else:
        finite_counts, finite_outputs_count = _finite_entry_counts(graph, bounds=bounds, stages=stages,
            streaming_groups=True, source_counts=materialized_source_counts(sources) if counts_key[0] else None,
            fixed_predictions=counts_key[1])
        if cache is not None:
            cache['finite_counts'] = counts_key, (finite_counts, finite_outputs_count)
    from ..contracts.operator_replay_index import MAX_ROOTS
    # Replay intervals are disjoint, nonempty output selections. There cannot
    # be more intervals than original output ordinals. A binary forest has
    # at most one root at each height; unknown extents keep the full grammar.
    root_counts = ({occ: MAX_ROOTS if count is None else min(MAX_ROOTS, max(1, count.bit_length()))
                    for occ, count in finite_outputs_count.items()} if finite_replay_proof else {})
    from ..contracts.operator_replay_index import PAGE_ITEMS
    indexed = {occ for occ, node in nodes.items() if spool_index_proof and node.kernel.kind == 'reduce'
        and (finite_counts[occ] is None or finite_counts[occ] + 1 > MAX_ROOTS + PAGE_ITEMS)}
    # Large drained expansions use the same bounded append index as reduce.
    # v17 funds this existing storage owner; old sealed layouts retain their
    # original flat descriptor proof. No callback or business limit changes.
    if spool_index_proof:
        from ..kernels.operator_image_budget import expanding_invocation_output
        for occ, node in nodes.items():
            expansion = expanding_invocation_output(node.kernel, bounds=bounds)
            if expansion is not None:
                count, _ = expansion
                windows = node.kernel.configuration.get('concurrency', 1) * (
                    (count + output_rows - 1) // output_rows + 1) + 1
                # Preserve every formerly admissible flat proof. Even one
                # output route needs at least eleven entries per flat window
                # in the combined manifest envelope. Shapes beyond that hard
                # ceiling were never sealable; use the existing bounded index.
                if windows > MAX_ROOTS + PAGE_ITEMS and (
                        run_close_proof or 11 * windows > bounds.max_pending_events):
                    indexed.add(occ)
    draining_consumers = set()
    if spool_index_proof and progress_revision >= 5:
        # A local consumer must keep draining while its producer finishes an
        # opaque expansion. Fund the existing append index along that fused
        # path, so its only candidate need not wait behind an upstream head.
        # Revisions 0-4 retain their byte-for-byte historical owner arithmetic.
        draining = {occ for occ, node in nodes.items() if node.kind not in ('source', 'terminal')
            and (expanding_invocation_output(node.kernel, bounds=bounds) is not None
                 or node.kernel.kind == 'reduce' or streaming_group_state(node.kernel))}
        pending = list(draining)
        while pending:
            producer = pending.pop()
            for edge in outgoing_edges[producer]:
                consumer = edge.consumer
                if (by_occurrence[producer].stage_id == by_occurrence[consumer].stage_id
                        and nodes[consumer].kind not in ('source', 'terminal')
                        and consumer not in draining_consumers):
                    draining_consumers.add(consumer)
                    if consumer not in draining:
                        draining.add(consumer)
                        pending.append(consumer)
        indexed.update(draining_consumers)
    single_forest = all(node.kind in ('source', 'terminal') or
        operator_scalar_layout(node.kernel) for node in graph.nodes)
    if not single_forest:
        return None  # A different original block topology needs its own bound.
    if format_capacity_bytes is None and (row_bounds.max_row_bytes + 2 > bounds.max_control_bytes
            or row_bounds.max_row_bytes // 3 + 2 > 65536):
        return None
    # Scalar terminal columns are names from its first bounded mapping row.
    # The list's JSON string fragments are a subset of that typed payload.
    # Every empty-name entry still needs two quotes and a separator.
    if format_capacity_bytes is None:
        terminal = terminal_snapshot_memory(bounds=bounds, partitions=1,
            columns_bytes=row_bounds.max_row_bytes + 2, columns_nodes=row_bounds.max_row_bytes // 3 + 2,
            scalar_frames=payload is not None)
    else:
        from .checkpoint_budget import CheckpointMemory
        # Measured capture checks the complete original forest/prepared-sink
        # metadata before copying. These are physical windows, not smaller
        # row/state ceilings or a sampled promise about a callback's output.
        capacity = min(format_capacity_bytes, bounds.max_state_bytes)
        terminal = CheckpointMemory(2 * capacity + 4096, 4 * capacity + 8192)
    if terminal is None:
        return None
    demand_key = (demand_proof, format_capacity_bytes is None, close_proof, run_close_proof, progress_revision)
    previous = None if cache is None else cache.get('demand')
    if previous is not None and previous[0] == demand_key:
        demand_limits = previous[1]
    else:
        demand_limits = _demand_limits(graph, stages, exchanges, sources, splits,
            bounds=bounds, policy=policy, demand_proof=demand_proof, delivery_blocks=format_capacity_bytes is None,
            close_proof=close_proof, run_close_proof=run_close_proof, progress_revision=progress_revision)
        if cache is not None:
            cache['demand'] = demand_key, demand_limits
    if demand_limits is None:
        return None
    has_demand, demands = demand_limits
    result, output_bundles = {}, {}
    for node in nodes.values():
        occurrence = node.occurrence_id
        stage = by_occurrence[occurrence]
        incoming = sum(edge.producer in stage.occurrences for edge in incoming_edges[occurrence])
        # Runtime EOI records retain the original full channel membership,
        # including forward peers with no data for this partition.
        incoming += sum(len(exchange.producer_partitions) for exchange in input_exchanges[occurrence]
            if edges_by_id[exchange.edge_id].producer not in stage.occurrences)
        outgoing = sum(edge.consumer in stage.occurrences for edge in outgoing_edges[occurrence])
        outgoing += sum(max(len(operator_route_targets(exchange, partition)) for partition in stage.partitions)
            for exchange in output_exchanges[occurrence]
            if edges_by_id[exchange.edge_id].consumer not in stage.occurrences)
        from ..operator_bindings.checkpoint import pending_image_capability
        invocation = pending_image_capability(node.kernel)
        windows = output_segments
        facts = node.kernel.configuration.get('execution_contract', {})
        calls = node.kernel.configuration.get('concurrency', 1)
        if progress_revision >= 3:
            config = node.kernel.configuration
            reserve = config.get('call_output_min_bytes')
            credit = config.get('call_input_min_bytes')
            minimum = config.get('codec_min_bytes')
            if (type(reserve) is int and reserve > 0 and type(credit) is int
                    and type(minimum) is int and minimum >= credit + reserve):
                # ConcurrentCalls charges this output reserve for every live
                # slot. Its byte window is no larger than its worker grant,
                # itself bounded by the original total resident ceiling.
                # Keep count as the user's ceiling; this only proves how many
                # slots can coexist, including grants widened by slack.
                calls = min(calls, bounds.max_resident_bytes // reserve)
        if node.kind == 'source':
            # A source transfers one original row before its next legal cursor
            # boundary. Keep one full delta and one in-progress handoff.
            windows = 2
        elif (facts.get('batch_membership') == 'row'
                and facts.get('output_cardinality') in ('one', 'at_most_one')
                and node.kernel.inputs
                and all(port.requirement == 'incremental' for port in node.kernel.inputs)):
            # A completed row cannot expand into arbitrary extra segments.
            # Once output awaits capture, ready_for_input drains admitted
            # calls before admitting more; every call can contribute at most
            # one widest result, beside the preceding full output window.
            windows = calls + 1
        if streaming_group_state(node.kernel):
            # One original push can evict retained groups, then emit its new
            # group. Include a pre-existing partial output window as well.
            # A nonempty group owns at least one original input; a proved
            # finite input extent can only reduce the maximum retained count.
            groups = node.kernel.configuration['max_groups']
            if finite_counts[occurrence] is not None:
                groups = min(groups, finite_counts[occurrence])
            windows = groups + 2
            if finite_outputs_count[occurrence] is not None:
                # Every nonempty segment owns at least one emitted group.
                # The complete original output extent also includes an older
                # partial window; do not add that window's rows a second time.
                windows = min(windows, max(1, finite_outputs_count[occurrence]))
        elif node.kernel.kind == 'reduce':
            # The original user fold cannot snapshot its active Python
            # iterator or hidden callback state. Drain all outputs through
            # the existing finite spool before confirming its local version.
            # One output per original key is at most one per input; a widest
            # legal result may need its own segment. Never infer small rows.
            count = finite_counts[occurrence]
            if occurrence in indexed:
                # One logarithmic forest plus a leaf-sized tail. Original
                # result windows are written by the same asynchronous Saver.
                windows = MAX_ROOTS + PAGE_ITEMS
            else:
                if count is None or count + 1 > bounds.max_pending_events:
                    return None
                windows = max(windows, count + 1)
        elif invocation is not None and not invocation['snapshot_pending']:
            # These calls must physically drain before this unit can capture.
            # Every already admitted result can require its own byte-limited
            # segment. Reserve that original concurrency before execution;
            # fresh inputs stop once any completed output awaits capture.
            live_calls = (min(calls, invocation['concurrent_calls']) if progress_revision >= 3
                          else invocation['concurrent_calls'])
            windows = max(windows, live_calls * invocation['output_rows'] + 1)
        elif measured_operator_state(node.kernel) or drained_stateless_calls(node.kernel):
            # Ordinary owners drain all admitted calls before capture. Keep
            # their original finite output-only spool window and capacity
            # for every admitted call to hand off a result before its END.
            windows = max(windows, calls + 1)
        payload_window = 0
        output_body = body
        if expansion_proof:
            from ..kernels.operator_image_budget import expanding_invocation_output
            expansion = expanding_invocation_output(node.kernel, bounds=bounds)
            if expansion is not None:
                count, payload_window = expansion
                from .checkpoint_budget import checkpoint_output_bundle_memory
                # All other arguments are fixed inside this one pure query.
                # Equal payload caps have exactly the same format proof.
                if payload_window not in output_bundles:
                    output_bundles[payload_window] = checkpoint_output_bundle_memory(graph, exchanges=exchanges,
                        sources=sources, splits=splits, policy=policy, bounds=bounds,
                        rows=output_rows, payload_bytes=payload_window)
                output_body = output_bundles[payload_window]
                if output_body is None:
                    return None
                if format_capacity_bytes is not None:
                    output_body = min(output_body, format_capacity_bytes)
                # A call's complete byte allowance fits a fresh buffer.
                # Count-limited windows may split that call. Include one
                # pre-existing partial window and every already admitted call;
                # ready_for_input stops new calls once a spool exists.
                windows = node.kernel.configuration.get('concurrency', 1) * (
                    (count + output_rows - 1) // output_rows + 1) + 1
        if occurrence in indexed:
            windows = (MAX_ROOTS + PAGE_ITEMS if occurrence in draining_consumers
                       else min(windows, MAX_ROOTS + PAGE_ITEMS))
        if progress_revision >= 3 and finite_outputs_count[occurrence] is not None:
            # Nonempty segments cannot outnumber the complete authenticated
            # output extent. Keep a slot for an empty/finishing boundary.
            windows = min(windows, max(1, finite_outputs_count[occurrence]) + 1)
        segments = windows * outgoing
        dense = expansion_proof and all(exchange.routing in ('forward', 'broadcast')
            or len(exchange.consumer_partitions) == 1 for exchange in output_exchanges[occurrence])
        output_ranges = 2 * (outgoing + (segments if dense else output_rows * segments)) if outgoing else 0
        if streaming_group_state(node.kernel) and finite_outputs_count[occurrence] is not None:
            # These newly admitted owners use dense route ordinals, while each
            # segment contains at most output_rows selected positions. Coverage
            # and selection are checked against separate ceilings. Their two
            # simultaneous arrays are already charged by operator_unit_memory;
            # multiplying the logical range ceiling by two double-counts them.
            output_ranges = (outgoing + min(output_rows * segments,
                finite_outputs_count[occurrence] * outgoing)) if outgoing else 0
        cursor_bytes = cursor_nodes = state_capture = state_save = pending = image = image_workspace = 0
        borrowed_only = False
        finite_outputs = sum(exchange.mode == 'finite_sealed' for exchange in output_exchanges[occurrence])
        if node.kind == 'source':
            source_proof = None if cache is None else cache['sources'].get(occurrence)
            if source_proof is None:
                snapshot = source_map[occurrence]
                for split in split_map[occurrence]:
                    metadata = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
                    nodes_bound = source_control_node_bound(snapshot, split, bounds=bounds)
                    memory_bound = source_control_memory_bound(snapshot, split, bounds=bounds)
                    if metadata is None or nodes_bound is None or memory_bound is None:
                        return None
                    cursor_bytes = max(cursor_bytes, metadata[0])
                    cursor_nodes = max(cursor_nodes, nodes_bound)
                    state_capture = max(state_capture, memory_bound)
                if cache is not None:
                    cache['sources'][occurrence] = (cursor_bytes, cursor_nodes, state_capture)
            else:
                cursor_bytes, cursor_nodes, state_capture = source_proof
            state_capture += 4096  # Frozen source shell and fixed scalar cursor owners.
        elif node.kind == 'terminal':
            state_capture, state_save = terminal.capture_bytes, terminal.save_bytes
        else:
            arguments = dict(occurrence_id=occurrence,
                partition_id=max(stage.partitions, key=len), bounds=bounds,
                record_bytes=frame, record_memory_bytes=body + codec)
            borrowed_only = all(any(exchange.mode == 'finite_sealed' and exchange.edge_id == edge.edge_id
                for exchange in input_exchanges[occurrence]) for edge in incoming_edges[occurrence])
            # A complete borrowed-input image holds fixed descriptors and a
            # finish cursor, with no inline business rows. Its original full
            # metadata proof must fit even when Record blocks are tiny. v14
            # charged this for value jobs; progress revision 5 also charges
            # ordinary finite stages. Old sealed limits stay exact.
            finite = finite_spool_state(node.kernel)
            if finite:
                ports = {edge.input_port: len(exchange.producer_partitions)
                    for edge in incoming_edges[occurrence] for exchange in input_exchanges[occurrence]
                    if exchange.edge_id == edge.edge_id and exchange.mode == 'finite_sealed'}
                # With no inline records this image contains descriptors only.
                # Use the original row proof so capacity trials share its exact size.
                if borrowed_only:
                    arguments['record_memory_bytes'] = row[1] + row[2]
                complete_borrowed = (value_dependency_proof or progress_revision >= 5) and borrowed_only
                measured_state = progress_revision >= 5 and node.kernel.state != 'none'
                arguments.update(input_rows=0 if borrowed_only else finite_counts[occurrence],
                    format_capacity_bytes=format_capacity_bytes if image_capacity_proof
                        and (not complete_borrowed or measured_state) else None)
                if progress_revision >= 5 and complete_borrowed:
                    arguments['borrowed_metadata_proof'] = True
            else:
                ports = {}
                arguments['format_capacity_bytes'] = (format_capacity_bytes if image_capacity_proof
                    or state_capacity_proof and measured_operator_state(node.kernel) else None)
            key = (node.kernel, finite, tuple(arguments.items()), tuple(ports.items()))
            previous = None if cache is None else cache['images'].get(occurrence)
            if previous is not None and previous[0] == key:
                memory = previous[1]
            else:
                memory = (finite_operator_image_memory(node.kernel, **arguments, borrowed_ports=ports) if finite
                    else operator_image_memory(node.kernel, **arguments))
                if cache is not None:
                    cache['images'][occurrence] = (key, memory)
            if memory is None:
                return None
            image, image_workspace, pending = memory.image_bytes, memory.workspace_bytes, memory.pending_inputs
            if progress_revision >= 3:
                if facts.get('batch_membership') == 'row':
                    pending = min(pending, calls + 1)
                if finite_counts[occurrence] is not None:
                    pending = min(pending, finite_counts[occurrence])
            if close_proof:
                # The current synchronous input can be between its output
                # yield and iterator exhaustion when the consumer closes.
                # Keep that one token alongside actual kernel pending calls.
                pending += 1
            elif demand_proof and has_demand:
                from ..kernels.operator_image_budget import expanding_invocation_output
                if progress_revision >= 4 or opaque or expanding_invocation_output(node.kernel, bounds=bounds) is not None:
                    # An early stop can interrupt one synchronous input at its
                    # output yield, including an ordinary pure map or Limit.
                    # Its iterator can exit before exhaustion. The final head
                    # must keep that token pending, without a resumable call.
                    # v1-v5 sealed owner arithmetic remains unchanged.
                    pending = max(1, pending)
        if finite_outputs:
            # Each original unpartitioned producer forest is captured once.
            # Reuse the terminal forest proof. Measured plans check each full
            # forest against that same original capacity before copying it;
            # its extra manifest room covers the finite-spool descriptor.
            state_capture += finite_outputs * terminal.capture_bytes
            state_save = max(state_save, terminal.save_bytes)
        try:
            demand = demands[stage.stage_id]
            if demand is not None:
                state_capture += demand.peak_bytes
                state_save += demand.peak_bytes
            # Same-work routes assign dense stream ordinals before enqueue;
            # LocalOperatorHandoff claims each original FIFO head and the
            # runner owns only one graph continuation at a time. Restoration
            # fills the missing original prefix before new work. Thus each
            # local represented stream has at most one range. Pending calls
            # can still split completed ranges and keep their full own bound.
            # Remote inputs and sealed revisions 0/1 retain the general proof.
            input_ranges = (incoming if progress_revision >= 2 and not remote_inputs[occurrence]
                else 0 if not incoming else 2 * (incoming + pending + output_rows))
            if (progress_revision >= 5 and node.kernel.kind == 'join' and borrowed_only
                    and not pending and dense and outgoing == 1
                    and manifest_events(incoming, input_ranges, pending, outgoing, output_ranges, segments)
                    > bounds.max_pending_events):
                # An ordered finite input resumes at represented_prefix. Its
                # borrowed blocks never introduce a gap inside that stream.
                # Dense output has one interval per segment. Coverage and
                # selection have separate ceilings, already charged by the
                # manifest proof. Only refine an otherwise impossible envelope
                # so earlier sealed plans keep exactly their original limits.
                input_ranges = incoming
                output_ranges = outgoing + segments
            result[occurrence] = operator_unit_memory(bounds=bounds,
                input_streams=incoming, input_ranges=input_ranges,
                pending_inputs=pending, output_streams=outgoing, output_rows=output_rows,
                # Saved output-only windows coexist until this unit reaches
                # its next state boundary. Every segment's route selections
                # consume ranges, even when cumulative coverage is contiguous.
                output_ranges=output_ranges,
                output_segments=segments,
                row_bytes=body, row_codec_bytes=codec, image_bytes=image, image_workspace_bytes=image_workspace,
                work_wire_bytes=wire_sizes[stage.stage_id], cursor_bytes=cursor_bytes, cursor_nodes=cursor_nodes,
                source_window=node.kind == 'source', state_capture_bytes=state_capture,
                state_save_bytes=state_save, restore_proof=restore_proof, remote_inputs=len(remote_inputs[occurrence]),
                extra_state_refs=finite_outputs, output_body_bytes=output_body,
                bounded_replay_ranges=format_capacity_bytes is not None,
                replay_roots=max((root_counts[producer] for producer in
                    (*((occurrence,) if outgoing else ()), *remote_inputs[occurrence])), default=1)
                    if finite_replay_proof else None,
                metadata_copies=5 if input_capacity_proof else 6,
                dense_output_metadata=streaming_group_state(node.kernel) or occurrence in indexed
                    or (value_dependency_proof or opaque or progress_revision >= 5) and dense,
                indexed_replay=occurrence in indexed or any(producer in indexed
                    for producer in remote_inputs[occurrence]), progress_revision=progress_revision)
            if indexed or value_dependency_proof or opaque or run_close_proof and format_capacity_bytes is not None:
                result[occurrence]['spool_index_roots'] = MAX_ROOTS if occurrence in indexed else 0
            if expansion_proof:
                result[occurrence]['output_payload_bytes'] = payload_window
            if payload_proof:
                result[occurrence]['row_payload_bytes'] = 0 if payload is None else payload
            if format_capacity_bytes is not None:
                result[occurrence]['format_capacity_bytes'] = format_capacity_bytes
            if demand is not None:
                result[occurrence]['control_bytes'] += demand.decoded_resident_bytes
                if restore_proof:
                    result[occurrence]['restore_metadata_bytes'] += demand.decoded_resident_bytes
                    result[occurrence]['restore_workspace_bytes'] = max(result[occurrence]['restore_workspace_bytes'],
                        demand.peak_bytes + 26 * demand.encoded_bytes + 4096)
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
        encoded = sum(8192 + value['output_streams'] * (4096 + 4096 * value.get('replay_root_count', MAX_ROOTS))
            + len(remote_inputs[occ]) * (8192 + 4096 * value.get('replay_root_count', MAX_ROOTS))
            for occ, value in result.items())
        carrier_nodes = sum(64 + value['output_streams'] * (32 + 32 * value.get('replay_root_count', MAX_ROOTS))
            + len(remote_inputs[occ]) * (64 + 32 * value.get('replay_root_count', MAX_ROOTS))
            for occ, value in result.items())
        if encoded > min(bounds.max_control_bytes, bounds.max_state_bytes) or carrier_nodes > 65536:
            return None
    if input_capacity_proof:
        from ..contracts.dataflow_kinds import record_call_kinds
        record_calls = record_call_kinds()
        local_inputs = {occurrence: [] for occurrence in result}
        for edge in graph.edges:
            local_inputs[edge.consumer].append(edge.producer)
        for occurrence, value in result.items():
            if value['image_bytes']:
                # Capturing an image and physically saving it use the same
                # serial Saver lane at different times. Its decode also fits
                # this unit's separately proved restore lane. Reuse those
                # existing scratch windows instead of limiting the codec to
                # the small Record block size. Immutable image bytes keep
                # their original cap; every live/captured owner stays charged.
                value['image_workspace_bytes'] = max(value['image_workspace_bytes'],
                    min(value['save_bytes'], value['restore_workspace_bytes']))
                if streaming_group_state(nodes[occurrence].kernel):
                    from ..contracts.state_codec import measured_image_byte_bound
                    # A group image contains many original rows, not just
                    # one Record block. Use its already reserved image codec
                    # window for that full image and charge the extra frozen
                    # bytes in capture. No save/restore scratch is duplicated.
                    image = min(bounds.max_state_bytes,
                        measured_image_byte_bound(value['image_workspace_bytes']))
                    value['capture_bytes'] += image - value['image_bytes']
                    value['image_bytes'] = image
            config = nodes[occurrence].kernel.configuration
            credit = config.get('call_input_min_bytes')
            inputs = local_inputs[occurrence]
            # Only an original fused handoff preserves the identical Record
            # and its complete native parents. Remote decoding and finite
            # batch reconstruction need their own proof, not this allowance.
            local = (nodes[occurrence].kernel.kind in record_calls and inputs
                and all(by_occurrence[parent].stage_id == by_occurrence[occurrence].stage_id
                for parent in inputs) and all(port.requirement == 'incremental'
                    for port in nodes[occurrence].kernel.inputs))
            value['input_resident_bytes'] = (min(credit, max(result[parent]['output_bytes'] for parent in inputs))
                if local and type(credit) is int and 'call_output_min_bytes' in config
                and 'codec_min_bytes' in config else 0)
    return result
