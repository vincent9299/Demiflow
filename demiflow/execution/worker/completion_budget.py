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
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound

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
        policy=physical.policy, chunk_policies=physical.chunk_policies)


def _member_limits(graph, *, stages, exchanges, sources, splits, bounds, stage,
                   partition, source_split_ids=None, policy=None, chunk_policies=None, snapshot=None):
    """Pure member grammar shared by candidate capture and sealed admission."""
    from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit
    from demiflow.execution.contracts.execution_shares import source_window_usage_bounds
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds, source_control_memory_bound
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
        if proof is None or resident is None:
            return None
        # 05 bounds the complete original cursor including refs, offsets and
        # provenance. A singleton adds two bytes; JSON nodes cannot outnumber
        # bytes (even empty strings/literals require their own syntax).
        source_wire = max(source_wire, proof[0] + 2)
        # The public source metadata proof charges every primitive/container
        # occurrence (each at least16 bytes). Its upper resident bound therefore
        # also bounds node count; do not treat string bytes as separate nodes.
        source_nodes = max(source_nodes, min(proof[0], resident // 16) + 2)
    edges = {edge.edge_id: edge for edge in graph.edges}
    specs, outputs = {}, []
    for spec in exchanges:
        edge = edges.get(spec.edge_id)
        if edge is None:
            return None
        producer, consumer = owners[edge.producer], owners[edge.consumer]
        if stage.stage_id not in (producer, consumer):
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
    # 12 escaped bytes each, 128 ASCII store ID, 64 digest, int63 and framing.
    # Map keys are bounded original IDs (at most 256 text code points). These
    # limits cover any legal returned ref, including multiple channel roots.
    ref_wire, ref_nodes = 12 * (1024 + 256) + 128 + 64 + 19 + 256, 32
    mapping_wire = ref_wire + 12 * 256 + 16
    satisfaction = Limit(0, 0, 0)
    if any(node.kernel.kind in ('LimitOp', 'take') for node in graph.nodes):
        # The satisfaction frontier is a strict projection of the same actual
        # LocalBoundary, plus its closed identity/limit/digest and port list.
        # Use that producer's full format proof, not a measured happy path.
        if snapshot is None:
            if policy is None:
                return None
            from .checkpoint_budget import work_snapshot_bounds
            values = work_snapshot_bounds(graph, stages, exchanges=exchanges, splits=all_splits,
                sources=sources, policy=policy, bounds=bounds, chunk_policies=chunk_policies)
            snapshot = None if values is None else values.get(stage.stage_id)
        if snapshot is None or snapshot.local_bytes <= 0 or snapshot.local_memory <= 0:
            return None
        # Each port also occurs in the original boundary; two complete copies
        # cover the projection and affected_inputs. A 4096-byte/128-node shell
        # bounds all fixed identifiers, field names and int63 scalars.
        satisfaction = Limit(sum(node.kernel.kind in ('LimitOp', 'take') for node in graph.nodes),
                             8192 + 2 * snapshot.local_bytes,
                             256 + 2 * (snapshot.local_memory // 16))
    limits = dict(
        work_satisfactions=satisfaction,
        sources=Limit(len(splits), source_wire, source_nodes),
        operator_states=Limit(sum(node.kind not in {'source', 'terminal'} for node in local), mapping_wire, 36),
        channels=Limit(len(specs), mapping_wire + 96, 48),
        buffers=Limit(finite_count, ref_wire + 2, ref_nodes + 1),
        # The generic Worker never appends effect refs. Domain effects remain
        # in their original journal; adding a new producer must extend proof.
        effects=Limit(0, 0, 0),
        sinks=Limit(sum(node.kind == 'terminal' for node in local), mapping_wire, 36),
        boundary_ref=Limit(1, ref_wire, ref_nodes),
        source_window_usage=Limit(usage_count, usage['encoded_bytes'], 32),
    )
    return MappingProxyType(limits)


def admit_work_completion(graph, physical, *, stage, work, memory_bytes):
    """Reject an unprovable mandatory handoff before any original business IO."""
    from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
    limits = work_completion_member_limits(graph, physical, stage=stage, work=work)
    proof = work_completion_format_bound(limits, schema='demiflow.work_completion.v4')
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
