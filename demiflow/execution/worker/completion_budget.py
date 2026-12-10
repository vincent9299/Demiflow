"""Passive complete-member limits for an original whole-work completion.

These are format limits, not a new grant or evidence of successful work. Every
variable field is counted before the Worker opens a source or starts a kernel;
16 composes the same limits into its encoded/decoded/coexistence proof.
"""
from types import MappingProxyType

from demiflow.execution.contracts.dataflow_errors import DataflowError


def work_completion_member_limits(graph, physical, *, stage, work):
    """Prove all original member fields from the complete original sealed plan.

    Unknown source cursor grammar returns None. The original stage, partition
    and assigned splits remain explicit; a stage allow-list is not a work.
    No source, program, journal, storage writer or quota owner is constructed.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit
    from demiflow.execution.contracts.execution_shares import source_window_usage_bounds
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound, source_control_node_bound
    from ..contracts.operator_checkpoint_spec import DEMAND_SCHEMAS, CLOSE_SCHEMAS, CAPACITY_SCHEMAS, RUN_CLOSE_SCHEMAS

    bounds = physical.bounds
    if (type(work) is not PartitionWork or work.chunk is not None
            or stage not in physical.stages or stage.stage_id != work.stage_id
            or work.partition_id not in stage.partitions or graph.dag_id != physical.dag_id
            or work.work_id != compute_whole_work_id(graph.action_id, physical.plan_revision,
                                                     stage.stage_id, work.partition_id)):
        raise DataflowError('FENCED', 'Completion proof needs its original whole stage and work')
    return _member_limits(graph, stages=physical.stages, exchanges=physical.exchanges,
        sources=physical.sources, splits=physical.splits, bounds=bounds, stage=stage,
        partition=work.partition_id, source_split_ids=work.source_split_ids,
        policy=physical.policy, chunk_policies=physical.chunk_policies,
        independent=getattr(physical, 'operator_checkpoint', None) is not None,
        finite_extents=(getattr(physical, 'operator_checkpoint', None) or {}).get('schema')
            in DEMAND_SCHEMAS,
        consumer_close=(getattr(physical, 'operator_checkpoint', None) or {}).get('schema')
            in CLOSE_SCHEMAS,
        run_close=(getattr(physical, 'operator_checkpoint', None) or {}).get('schema') in RUN_CLOSE_SCHEMAS,
        delivery_blocks=(getattr(physical, 'operator_checkpoint', None) or {}).get('schema')
            not in CAPACITY_SCHEMAS,
        independent_work=physical.operator_checkpoint is not None and all(
            unit['limits'].get('progress_revision', 0) >= 5
            for unit in physical.operator_checkpoint['units'].values()))


def _member_limits(graph, *, stages, exchanges, sources, splits, bounds, stage,
                   partition, source_split_ids=None, policy=None, chunk_policies=None, snapshot=None,
                   independent=False, finite_extents=False, consumer_close=False, run_close=False, delivery_blocks=True,
                   independent_work=False):
    """Pure member grammar shared by candidate capture and sealed admission."""
    from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit
    from demiflow.execution.contracts.execution_shares import source_window_usage_bounds
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound, source_control_node_bound
    all_splits = splits
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: value.stage_id for value in stages for occ in value.occurrences}
    # A fixed training value with no row output is not a row participant.
    # Only this explicit original value edge exempts a source from coverage.
    references = ({edge.producer for edge in graph.value_edges if edge.kind == 'fixed_dataset'}
                  & set(graph.sources)) - {edge.producer for edge in graph.edges}
    if (len(nodes) != len(graph.nodes) or set(nodes) - references != set(owners)
            or sum(len(value.occurrences) for value in stages) != len(owners)):
        return None
    local = [nodes[occ] for occ in stage.occurrences]
    source_ids = {node.occurrence_id for node in local if node.kind == 'source'}
    splits = tuple(split for source_id in stage.occurrences if source_id in source_ids
        for index, split in enumerate(s for s in splits if s.source_id == source_id)
        if stage.partitions[index % len(stage.partitions)] == partition)
    if source_split_ids is not None and source_split_ids != tuple(split.split_id for split in splits):
        raise DataflowError('FENCED', 'Completion proof changed the original work source membership')
    snapshots = {value.source_id: value for value in sources}
    if len(snapshots) != len(sources):
        return None
    source_wire = source_nodes = 0
    for split in splits:
        source_snapshot = snapshots.get(split.source_id)
        if source_snapshot is None:
            return None
        proof = source_chunk_metadata_bounds(source_snapshot, split, bounds=bounds)
        resident = source_control_memory_bound(source_snapshot, split, bounds=bounds)
        node_bound = source_control_node_bound(source_snapshot, split, bounds=bounds)
        if proof is None or resident is None or node_bound is None:
            return None
        # 05 bounds the complete original cursor including refs, offsets and
        # provenance. A singleton adds two bytes; JSON nodes cannot outnumber
        # bytes (even empty strings/literals require their own syntax).
        source_wire = max(source_wire, proof[0] + 2)
        # 05 counts its complete closed cursor, independently of string width.
        # The singleton sequence contributes one additional value node.
        source_nodes = max(source_nodes, node_bound + 1)
    edges = {edge.edge_id: edge for edge in graph.edges}
    specs, outputs = {}, []
    for spec in exchanges:
        edge = edges.get(spec.edge_id)
        if edge is None:
            return None
        producer, consumer = owners[edge.producer], owners[edge.consumer]
        if producer == consumer or stage.stage_id not in (producer, consumer):
            continue
        if spec.channel_id in specs:
            return None
        specs[spec.channel_id] = spec
        if producer == stage.stage_id:
            outputs.append(spec)
    finite_count = sum(len(spec.producer_partitions) for spec in outputs if spec.mode == 'finite_sealed')
    if finite_count > bounds.max_pending_events:
        return None
    usage_count = 2 if splits else 0  # original source owner: one stopped + one current grant
    usage = source_window_usage_bounds(1 if usage_count else 0, bounds=bounds)
    if usage is None:
        return None
    # ArtifactRef's closed grammar: 1024 key + 256 media code points, up to
    # six escaped bytes each, 128 ASCII store ID, 64 digest, int63 and framing.
    # Map keys are bounded original ASCII IDs (at most 128 characters). These
    # limits cover any legal returned ref, including multiple channel roots.
    ref_wire, ref_nodes = 6 * (1024 + 256) + 128 + 64 + 19 + 256, 6
    # Projection counts value nodes, not keys: one ref object and five
    # scalar fields; a singleton map/array adds one node. Source usage has
    # an array, two objects, one grant ID and four integer leaves (8 nodes).
    mapping_wire = ref_wire + 128 + 16
    demand_frontier = independent and any(node.kernel.kind in (('run',) if run_close else ()) + (
        ('LimitOp', 'take', 'iter_rows', 'iter_batches') if consumer_close else ('LimitOp', 'take'))
        for node in graph.nodes)
    frontiers = (_natural_frontier_bounds(graph, stages, exchanges, sources, all_splits,
        bounds=bounds, policy=policy, finite_extents=finite_extents,
        delivery_blocks=delivery_blocks) if demand_frontier else None)
    if demand_frontier and frontiers is None:
        return None
    satisfaction = _satisfaction_member_limit(graph, stages=stages, exchanges=exchanges,
        sources=sources, splits=all_splits, bounds=bounds, stage=stage, policy=policy,
        chunk_policies=chunk_policies, snapshot=snapshot, _snapshots=frontiers, consumer_close=consumer_close,
        run_close=run_close, independent_work=independent_work)
    if satisfaction is None:
        return None
    limits = dict(
        work_satisfactions=satisfaction,
        sources=Limit(len(splits), source_wire, source_nodes),
        operator_states=Limit(sum(node.kind not in {'source', 'terminal'} for node in local), mapping_wire, ref_nodes + 1),
        channels=Limit(len(specs), mapping_wire + 96, 48),
        buffers=Limit(finite_count, ref_wire + 2, ref_nodes + 1),
        # The generic Worker never appends effect refs. Domain effects remain
        # in their original journal; adding a new producer must extend proof.
        effects=Limit(0, 0, 0),
        sinks=Limit(sum(node.kind == 'terminal' for node in local), mapping_wire, ref_nodes + 1),
        boundary_ref=Limit(1, ref_wire, ref_nodes),
        source_window_usage=Limit(usage_count, usage['encoded_bytes'], 8),
    )
    return MappingProxyType(limits)


def admit_work_completion(graph, physical, *, stage, work, memory_bytes):
    """Reject an unprovable mandatory handoff before any original business IO."""
    from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
    limits = work_completion_member_limits(graph, physical, stage=stage, work=work)
    proof = work_completion_format_bound(limits, schema='demiflow.work_completion.v5')
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Whole completion has no complete original member proof')
    if (proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes)
            or proof.peak_bytes > min(memory_bytes, physical.bounds.max_resident_bytes)):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Whole completion cannot fit its original control and physical workspace')
    return limits, proof


def validate_completion_members(runner, limits):
    """Check actual original roots before capturing or saving any members."""
    e, work = runner.e, runner._work_binding[0]
    if (len(getattr(runner, '_terminal_stops', {})) > limits['work_satisfactions'].count
            or set(runner._source_readers) != set(work.source_split_ids)
            or len(runner._source_readers) > limits['sources'].count
            or len(e._kernels) > limits['operator_states'].count
            or len(e._input_specs) + len(e._output_specs) > limits['channels'].count
            or len(e._effect_refs) > limits['effects'].count
            or sum(len(e._channels.completions(spec.channel_id)) for spec in e._output_specs
                   if spec.mode == 'finite_sealed') > limits['buffers'].count):
        raise DataflowError('BUDGET_EXCEEDED', 'Actual completion roots exceed the original pre-business member proof')


def natural_frontier_block_limit(stages, *, bounds):
    """Original C caps unconfirmed descriptors when no capture window exists.

    A fresh block has ten JSON value nodes and fewer than 512 wire bytes.
    Six 16-owned copies and four raw copies cost at most 76 KiB per block.
    Half of the original C share remains for other mandatory completion roots,
    replies and carrier workspaces. This is a cap, never an extra grant.
    """
    owners = sum(len(stage.partitions) for stage in stages)
    control = min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    return min(bounds.max_pending_events, max(1, control // (2 * max(1, owners) * (76 << 10))))


def _natural_frontier_bounds(graph, stages, exchanges, sources, splits, *, bounds, policy,
                             finite_extents=False, delivery_blocks=True):
    """Bound fresh common-boundary facts without claiming recoverable state.

    A plan with no capture proof has no checkpoint replay/pending-input image.
    Its processed source cursors, finite positions and exact received blocks
    still have closed formats. The block table is capped across the entire
    work by its original natural_frontier_block_limit, not per stream.
    Independent units never retain that legacy table: their original output
    bodies and exact positions belong to each confirmed head. v8 accounts for
    the actual empty table; older sealed plans retain their original arithmetic.
    """
    from types import SimpleNamespace
    from ..contracts.recovery_contract import document
    from ..sources.chunk_metadata import source_chunk_metadata_bounds, source_control_node_bound
    from ..exchange.streams import exchange_stream_producers
    maximum = 2**63 - 1
    owners = {occ: stage.stage_id for stage in stages for occ in stage.occurrences}
    edges = {edge.edge_id: edge for edge in graph.edges}
    source_map = {source.source_id: source for source in sources}
    def nodes(value):
        if isinstance(value, dict):
            return 1 + sum(nodes(child) for child in value.values())
        if isinstance(value, (tuple, list)):
            return 1 + sum(nodes(child) for child in value)
        return 1
    from .checkpoint_budget import _finite_entry_counts
    _, finite_outputs = _finite_entry_counts(graph, bounds=bounds, stages=stages, structural=finite_extents)
    result = {}
    for stage in stages:
        points = []
        for partition in stage.partitions:
            inputs = []
            cursor_wire = cursor_nodes = 0
            for source_id in stage.occurrences:
                assigned = [split for split in splits if split.source_id == source_id]
                for index, split in enumerate(assigned):
                    if stage.partitions[index % len(stage.partitions)] != partition:
                        continue
                    source = source_map.get(source_id)
                    if source is None:
                        return None
                    proof = source_chunk_metadata_bounds(source, split, bounds=bounds)
                    count = source_control_node_bound(source, split, bounds=bounds)
                    if proof is None or count is None:
                        return None
                    cursor_wire += proof[0]
                    cursor_nodes += count
                    inputs.append(dict(input_id='f' * 64,
                        port=dict(occurrence_id=source_id, input_port=None),
                        stream=dict(kind='source', source_id=source_id, split_id=split.split_id,
                                    source_version='f' * 64),
                        coverage=dict(kind='source', through=maximum, complete=[]), cursor=None, state_ids=[]))
            memory = False
            finite_blocks = 0
            for spec in exchanges:
                edge = edges.get(spec.edge_id)
                if edge is None:
                    return None
                if (owners[edge.consumer] != stage.stage_id
                        or owners[edge.producer] == stage.stage_id):
                    continue  # Internal fused calls create no transport blocks.
                for producer in exchange_stream_producers(spec, partition):
                    if spec.mode == 'finite_sealed':
                        reference = dict(store_id=policy.store_id, key='f' * 64, digest='f' * 64,
                            size_bytes=maximum, media_type='\U0010ffff' * 256)
                        coverage = dict(kind='finite', manifest_ref=reference, ranges=[[0, maximum]])
                    elif spec.mode in ('memory_incremental', 'durable_incremental'):
                        memory = True
                        count = finite_outputs.get(edge.producer)
                        finite_blocks = (None if finite_blocks is None or count is None
                                         else finite_blocks + count)
                        coverage = dict(kind='edge', through_route=maximum, blocks=[])
                    else:
                        return None
                    inputs.append(dict(input_id='f' * 64,
                        port=dict(occurrence_id=edge.consumer, input_port=edge.input_port),
                        stream=dict(kind='edge', edge_id=spec.edge_id, producer_partition=producer,
                                    target_partition=partition, route_epoch=maximum),
                        coverage=coverage, cursor=None, state_ids=[]))
            frontier = dict(inputs=inputs, pending_inputs=[])
            wire, count = len(document(frontier)), nodes(frontier)
            if memory and delivery_blocks:
                block = dict(delivery_id='f' * 64, block_id='f' * 64,
                    first_route_sequence=maximum, last_route_sequence=maximum,
                    row_count=maximum, rows=[[0, maximum]])
                block_count = natural_frontier_block_limit(stages, bounds=bounds)
                if finite_blocks is not None:
                    # Each nonempty original transport block contains at least
                    # one output row. A sealed finite extent bounds the number
                    # of blocks without sampling or changing runtime admission.
                    block_count = min(block_count, finite_blocks)
                wire += block_count * (1 + len(document(block)))
                count += block_count * nodes(block)
            points.append((wire + cursor_wire, count + cursor_nodes))
        result[stage.stage_id] = SimpleNamespace(
            satisfaction_frontier_bytes=max(wire for wire, _ in points),
            satisfaction_frontier_nodes=max(count for _, count in points))
    return result


def _satisfaction_member_limit(graph, *, stages, exchanges, sources, splits, bounds,
                              stage, policy, chunk_policies=None, snapshot=None, _snapshots=None, consumer_close=False,
                              run_close=False, independent_work=False):
    """Complete v2/v3 provenance widths from the finite original sealed graph.

    Every possible origin and directed consumer edge is included. Work and
    cursor bodies are bounded by their original formats, not live samples or
    another module's resident grant. Disjoint targeted authorizations cannot
    exceed the original stage's input-port cardinality.
    """
    from ..contracts.completion_bounds import CompletionMemberLimit as Limit
    from ..sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound, source_control_node_bound
    from ..exchange.gap_capture import checkpoint_transfer_metadata_bound
    from ..exchange.streams import exchange_stream_targets
    nodes = {node.occurrence_id: node for node in graph.nodes}
    terminal_kinds = (('run',) if run_close else ()) + (
        ('take', 'iter_rows', 'iter_batches') if consumer_close else ('take',))
    limits = [node for node in graph.nodes if node.kernel.kind in ('LimitOp', *terminal_kinds)]
    if not limits:
        return Limit(0, 0, 0)
    local_count = sum(node.occurrence_id in stage.occurrences for node in limits)
    action_take = any(node.kernel.kind in terminal_kinds for node in limits)
    # Demand travels upstream only along sealed row edges. A terminal cannot
    # inherit the Limit before it, nor can an unrelated sibling branch stop
    # this work. Keep every reachable branch, including all fan-out targets.
    reachable = set(stage.occurrences)
    pending = list(reachable)
    outgoing = {}
    for edge in graph.edges:
        outgoing.setdefault(edge.producer, []).append(edge)
    while pending:
        for edge in outgoing.get(pending.pop(), ()):
            if edge.consumer not in reachable:
                reachable.add(edge.consumer)
                pending.append(edge.consumer)
    downstream_limits = [node for node in limits if node.kernel.kind == 'LimitOp'
        and node.occurrence_id in reachable and node.occurrence_id not in stage.occurrences]
    if not local_count and not action_take and not downstream_limits:
        return Limit(0, 0, 0)
    from .checkpoint_budget import work_snapshot_bounds
    if _snapshots is not None:
        snapshots = _snapshots
    elif len(stages) == 1 and not exchanges and snapshot is not None:
        snapshots = {stage.stage_id: snapshot}
    elif len(stages) == 1 and not exchanges:
        from ..contracts.dataflow import DataflowGraph, StageSpec
        if type(graph) is not DataflowGraph or type(stage) is not StageSpec:
            return None
        # A fused work has no channel/window capture proof. Its common
        # boundary contains only original source cursors, IDs and int63 ranges;
        # it never embeds row bodies. Cover both processed/pending projections.
        from types import SimpleNamespace
        source_map = {source.source_id: source for source in sources}
        wire = memory = 0
        for split in splits:
            if split.source_id not in source_map:
                return None
            value = source_chunk_metadata_bounds(source_map[split.source_id], split, bounds=bounds)
            held = source_control_memory_bound(source_map[split.source_id], split, bounds=bounds)
            if value is None or held is None:
                return None
            wire += 2048 + value[0] + 68 * len(nodes)
            memory += 8192 + held + 512 * len(nodes)
        snapshots = {stage.stage_id: SimpleNamespace(local_bytes=2 * wire + 512,
            local_memory=2 * memory + 2048)}
    else:
        snapshots = work_snapshot_bounds(graph, stages, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=bounds, chunk_policies=chunk_policies)
        if snapshots is not None and any(s.stage_id not in snapshots for s in stages) and not chunk_policies:
            # Completed finite prefixes are deliberately absent from the
            # capture set. Their stop/completion still names the original
            # cursors and routes; use the existing natural-boundary grammar
            # for those members only, preserving every suffix capture proof.
            prefixes = _natural_frontier_bounds(graph, stages, exchanges, sources, splits,
                bounds=bounds, policy=policy)
            if prefixes is not None:
                snapshots = {**prefixes, **snapshots}
        if snapshots is None and not chunk_policies:
            from .checkpoint_budget import checkpoint_work_windows
            windows = checkpoint_work_windows(graph, stages, exchanges=exchanges, sources=sources,
                splits=splits, policy=policy, bounds=bounds)
            if windows is None:
                snapshots = _natural_frontier_bounds(graph, stages, exchanges, sources, splits,
                    bounds=bounds, policy=policy)
    if snapshots is None or any(s.stage_id not in snapshots for s in stages):
        return None
    local = snapshot or snapshots[stage.stage_id]
    def frontier_limit(point, owner):
        wire = getattr(point, 'satisfaction_frontier_bytes', None)
        nodes = getattr(point, 'satisfaction_frontier_nodes', None)
        if wire is None or nodes is None:
            # Fused/no-channel work and explicit old passive fixtures retain
            # their complete boundary ceiling; absence never implies zero.
            wire, nodes = point.local_bytes, point.local_memory // 16
        port_count = len({(edge.consumer, edge.input_port) for edge in graph.edges
                          if edge.consumer in owner.occurrences}) + sum(
            node.kind == 'source' and node.occurrence_id in owner.occurrences for node in graph.nodes)
        # One immutable boundary_frontier is encoded once. The two v2 port
        # lists each contain at most every original input: a <=128-character occurrence
        # and a <=128-character ASCII port. The two objects fit 640 bytes;
        # 2048 bytes/32 nodes cover the closed v2/v3 identity shell (at
        # most 15 fields, its object and the two port-list containers).
        # DTO/parse coexistence belongs to16's
        # format proof, not a second encoded copy of this member.
        return 2048 + 640 * port_count + wire, 32 + 6 * port_count + nodes
    local_wire, local_nodes = frontier_limit(local, stage)
    # Local limits already authorize all then-closed physical inputs in
    # their v2 facts. Only an external Limit requires an additional v3 fact.
    # Action take is global and still needs one v2 authorization on every work.
    local_count += int(action_take and not any(nodes[occ].kernel.kind in terminal_kinds for occ in stage.occurrences))
    if not downstream_limits:
        return Limit(local_count, local_wire, local_nodes)
    ports = {(e.consumer, e.input_port) for e in graph.edges
             if e.consumer in stage.occurrences and e.producer not in stage.occurrences}
    ports.update((n.occurrence_id, None) for n in graph.nodes if n.kind == 'source' and n.occurrence_id in stage.occurrences)
    if not exchanges:
        return Limit(local_count, local_wire, local_nodes)
    origins = sum(len(s.partitions) for s in stages for n in limits
                  if n.kernel.kind == 'LimitOp' and n.occurrence_id in s.occurrences and n.occurrence_id in reachable)
    if not origins:
        return Limit(max(1, local_count), local_wire, local_nodes)
    ref_wire, ref_nodes = 6 * (1024 + 256) + 128 + 64 + 19 + 256, 6
    source_map = {source.source_id: source for source in sources}
    cursor_wire = cursor_nodes = 0
    for split in splits:
        if split.source_id not in source_map:
            raise DataflowError('FENCED', 'Completion provenance changed original source membership')
        proof = source_chunk_metadata_bounds(source_map[split.source_id], split, bounds=bounds)
        memory = source_control_memory_bound(source_map[split.source_id], split, bounds=bounds)
        if proof is None or memory is None:
            return None
        cursor_wire = max(cursor_wire, proof[0])
        node_bound = source_control_node_bound(source_map[split.source_id], split, bounds=bounds)
        if node_bound is None:
            return None
        cursor_nodes = max(cursor_nodes, node_bound)
    # A whole input may retain multiple original durable carriers. Chunk work
    # adds its complete two-cursor/input-body descriptor, never a source count.
    from ..contracts.whole_registration import whole_input_reference_limit
    owners = {occ: member.stage_id for member in stages for occ in member.occurrences}
    edge_by_id = {edge.edge_id: edge for edge in graph.edges}
    def belongs(spec, member):
        return (not independent_work or
            owners[edge_by_id[spec.edge_id].consumer] == member.stage_id
            and owners[edge_by_id[spec.edge_id].producer] != member.stage_id)
    # Independent work registration carries finite input seals only. Durable
    # replay is selected through operator heads in the existing O lane; it is
    # not a legacy pending-cut carrier copied into every demand origin.
    input_refs = max((whole_input_reference_limit(
        finite_channels=sum(spec.mode == 'finite_sealed' for spec in exchanges
                            if partition in spec.consumer_partitions and belongs(spec, member)),
        durable_producers=0 if independent_work else sum(len(spec.producer_partitions) for spec in exchanges
            if spec.mode == 'durable_incremental' and partition in spec.consumer_partitions),
        max_pending_events=bounds.max_pending_events)
        for member in stages for partition in member.partitions), default=0)
    # Whole work has one 64-byte digest, two <=128-byte ASCII IDs, its
    # schema/keys, arrays and null chunk: the fixed document is <1024 bytes.
    work_wire = 1024 + len(splits) * 68 + input_refs * (ref_wire + 128)
    # Whole PartitionWork has eight fields, including two arrays and its null
    # chunk. Text widths are covered by work_wire, not repeated value nodes.
    work_nodes = 16 + len(splits) + input_refs * (ref_nodes + 8)
    if chunk_policies:
        from .checkpoint_budget import checkpoint_work_windows, checkpoint_row_format_bound
        windows = checkpoint_work_windows(graph, stages, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=bounds, chunk_policies=chunk_policies)
        row_format = checkpoint_row_format_bound(graph, exchanges=exchanges, sources=sources,
            splits=splits, policy=policy, bounds=bounds)
        if windows is None or row_format is None:
            return None
        row_count = max([cp.max_rows for cp in chunk_policies.values()] + [window.admission_units * max(
            (entry.terminal_rows + sum(out.rows for out in entry.outputs) for entry in window.entries.values()), default=0)
            for window in windows.values()])
        layout = row_format[3]
        transfer_wire = transfer_nodes = 0
        for spec in exchanges:
            proof = checkpoint_transfer_metadata_bound(spec=spec, store_id=policy.store_id,
                row_count=row_count, layout_bytes=row_count * layout.encoded_bytes,
                layout_memory=row_count * layout.metadata_bytes)
            if proof is None:
                return None
            transfer_wire = max(transfer_wire, proof[0])
            transfer_nodes = max(transfer_nodes, proof[1] // 16)
        work_wire += 4096 + 2 * cursor_wire + max(ref_wire, transfer_wire)
        work_nodes += 128 + 2 * cursor_nodes + max(ref_nodes, transfer_nodes)
    work_formats = {}
    if independent_work and not chunk_policies:
        for member in stages:
            references = max((whole_input_reference_limit(
                finite_channels=sum(spec.mode == 'finite_sealed' and belongs(spec, member)
                    and partition in spec.consumer_partitions for spec in exchanges),
                durable_producers=0, max_pending_events=bounds.max_pending_events)
                for partition in member.partitions), default=0)
            assigned = sum(split.source_id in member.occurrences for split in splits)
            work_formats[member.stage_id] = (1024 + assigned * 68 + references * (ref_wire + 128),
                16 + assigned + references * (ref_nodes + 8))
    origin_wire = origin_nodes = 0
    for s in stages:
        if not any(n.kernel.kind == 'LimitOp' and n.occurrence_id in s.occurrences and n.occurrence_id in reachable for n in limits):
            continue
        point = snapshots[s.stage_id]
        point_wire, point_nodes = frontier_limit(point, s)
        own_wire, own_nodes = work_formats.get(s.stage_id, (work_wire, work_nodes))
        origin_wire = max(origin_wire, 1024 + own_wire + point_wire)
        # Origin has three IDs plus its work and local fact (five fields).
        origin_nodes = max(origin_nodes, 8 + own_nodes + point_nodes)
    ancestors = {node.occurrence_id for node in limits
                 if node.kernel.kind == 'LimitOp' and node.occurrence_id in reachable}
    pending = list(ancestors)
    incoming = {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
    while pending:
        for edge in incoming.get(pending.pop(), ()):
            if edge.producer in reachable and edge.producer not in ancestors:
                ancestors.add(edge.producer)
                pending.append(edge.producer)
    route_ids = {edge.edge_id for edge in graph.edges
                 if edge.producer in reachable and edge.consumer in ancestors}
    routes = sum(len(exchange_stream_targets(spec, producer)) for spec in exchanges
                 if spec.edge_id in route_ids for producer in spec.producer_partitions)
    downstream_wire = (local_wire + origins * origin_wire
                       + routes * (1024 + work_wire + 68 * origins))
    downstream_nodes = (local_nodes + origins * origin_nodes
                        + routes * (16 + work_nodes + origins))
    if work_formats:
        route_wire = route_nodes = 0
        for spec in exchanges:
            if spec.edge_id not in route_ids:
                continue
            own_wire, own_nodes = work_formats[owners[edge_by_id[spec.edge_id].consumer]]
            count = sum(len(exchange_stream_targets(spec, producer)) for producer in spec.producer_partitions)
            route_wire += count * (1024 + own_wire + 68 * origins)
            route_nodes += count * (16 + own_nodes + origins)
        downstream_wire = local_wire + origins * origin_wire + route_wire
        downstream_nodes = local_nodes + origins * origin_nodes + route_nodes
    return Limit(local_count + len(ports), max(local_wire, downstream_wire), max(local_nodes, downstream_nodes))


def satisfaction_member_limit(graph, *, stages, exchanges, sources, splits, bounds,
                              stage, policy, chunk_policies=None, snapshot=None):
    """Complete original satisfaction grammar; source/work bounds are unchanged."""
    return _satisfaction_member_limit(graph, stages=stages, exchanges=exchanges, sources=sources,
        splits=splits, bounds=bounds, stage=stage, policy=policy, chunk_policies=chunk_policies,
        snapshot=snapshot)
