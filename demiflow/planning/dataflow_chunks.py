"""Optional chunk candidates using the original compiler and owner proofs.

No call here allocates resources or enables execution. The original compiler
may choose the proof for parked stages; sealed assignment remains authoritative.
"""
from dataclasses import replace
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ChunkPolicy
from demiflow.execution.contracts.dataflow_codec import compute_chunk_domain_id, compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.compiler_support.capabilities import (
    chunk_source_metadata, chunk_requirements, checkpoint_business_minimum,
)


def _linear_source_domains(graph, stages, snapshots, splits, source_domains):
    """Find original source-to-terminal paths without changing graph identity.

    These are structural candidates, not admission proofs. Each actual source
    split remains attached to its original source. The output/capture owners
    still have to prove every candidate on the complete original graph.
    """
    from .dataflow_place import _independent_row_work
    nodes = {node.occurrence_id: node for node in graph.nodes}
    from .dataflow_training import reference_only_sources
    members = [occ for stage in stages for occ in stage.occurrences]
    if len(members) != len(set(members)) or set(members) != set(nodes) - reference_only_sources(graph):
        raise DataflowError('INVALID_CONTRACT', 'Chunk candidates require complete original stage membership')
    if set(source_domains) - set(graph.sources):
        return ()
    sources = {source.source_id: source for source in snapshots}
    if len(sources) != len(snapshots):
        raise DataflowError('INVALID_CONTRACT', 'Chunk candidates repeat a source snapshot')
    if set(sources) != set(graph.sources):
        return ()
    source_splits = {source: [] for source in graph.sources}
    for split in splits:
        if split.source_id not in source_splits:
            raise DataflowError('INVALID_CONTRACT', 'Chunk candidate split has no original source')
        source_splits[split.source_id].append(split)
    incoming = {occ: [] for occ in nodes}
    outgoing = {occ: [] for occ in nodes}
    for edge in graph.edges:
        incoming[edge.consumer].append(edge)
        outgoing[edge.producer].append(edge)
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    result = []
    for source in graph.sources:
        snapshot = sources.get(source)
        parts = source_splits[source]
        if (source not in source_domains or snapshot is None or not snapshot.finite
                or snapshot.replay not in ('seek', 'durable_spool')
                or not parts or any(part.required_domain != source_domains[source] for part in parts)):
            continue
        cursor, ordered, seen = source, [], set()
        while cursor not in seen:
            node = nodes[cursor]
            seen.add(cursor)
            ordered.append(cursor)
            if len(incoming[cursor]) != (0 if cursor == source else 1):
                break
            if node.kind == 'terminal':
                if (cursor in graph.terminals and not outgoing[cursor]
                        and all(set(owners[occ].occurrences) <= seen for occ in ordered)
                        and len({owners[occ].stage_id for occ in ordered}) >= 2):
                    result.append(tuple(ordered))
                break
            if node.kind != 'source' and (not _independent_row_work(node)
                    or any(port.requirement != 'incremental' for port in node.kernel.inputs)):
                break
            if len(outgoing[cursor]) != 1:
                break
            cursor = outgoing[cursor][0].consumer
    return tuple(result)


def _domains(graph, stages, snapshots, splits, source_domains):
    """Structural domains in the complete graph, preserving outside whole work."""
    if graph.jobs:
        return ()
    paths = _linear_source_domains(graph, stages, snapshots, splits, source_domains)
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    accepted, used = [], set()
    for path in paths:
        source = path[0]
        original_splits = tuple(split for split in splits if split.source_id == source)
        owner = owners[source]
        # One original source work per split, sequentially on its one reader.
        # Fusing a reader or packing splits cannot manufacture this proof.
        if (owner.occurrences != (source,) or len(owner.partitions) != len(original_splits)
                or used.intersection(path)):
            continue
        accepted.append(path)
        used.update(path)
    return tuple(accepted)


def _domain(graph, stages, snapshots, splits, source_domains):
    """The single full-graph case retained for the original candidate caller."""
    paths = _domains(graph, stages, snapshots, splits, source_domains)
    return paths[0] if len(paths) == 1 and len(paths[0]) == len(graph.nodes) else None


def _validate_domain_membership(graph, physical):
    """Recompute every domain from the original graph/action/revision/splits.

    DTO checks cannot recompute action identity or prove the domain is an
    independent ordered path. Whole edges outside the chosen domains keep
    their original mode and ownership; they cannot acquire a domain label.
    """
    domains = {}
    for split in physical.splits:
        if domains.setdefault(split.source_id, split.required_domain) != split.required_domain:
            raise DataflowError('INVALID_CONTRACT', 'Source splits disagree on their original domain')
    paths = set(_domains(graph, physical.stages, physical.sources, physical.splits, domains))
    members, used_splits = {}, set()
    for key, chunk in physical.chunk_policies.items():
        originals = tuple(split.split_id for split in physical.splits
                          if split.source_id in chunk.occurrences)
        if (key != chunk.domain_id or chunk.occurrences not in paths
                or originals != chunk.source_split_ids
                or used_splits.intersection(originals)
                or set(members).intersection(chunk.occurrences)
                or compute_chunk_domain_id(graph.action_id, physical.plan_revision,
                    chunk.occurrences, originals) != key):
            raise DataflowError('INVALID_CONTRACT', 'Sealed chunk differs from its original independent linear domain')
        members.update((occ, key) for occ in chunk.occurrences)
        used_splits.update(originals)
    original_edges = {edge.edge_id: edge for edge in graph.edges}
    if (len(physical.exchanges) != len(original_edges)
            or {edge.edge_id for edge in physical.exchanges} != set(original_edges)):
        raise DataflowError('INVALID_CONTRACT', 'Chunk candidate lost original graph edge coverage')
    for exchange in physical.exchanges:
        edge = original_edges[exchange.edge_id]
        first, second = members.get(edge.producer), members.get(edge.consumer)
        if first != second:
            raise DataflowError('INVALID_CONTRACT', 'Chunk edge crosses its original independent domain')
        if exchange.chunk_domain_id != first:
            raise DataflowError('INVALID_CONTRACT', 'Chunk edge has a foreign domain or labels whole work')
        if first is not None and (not _linear_exchange(exchange)
                or exchange.mode != physical.chunk_policies[first].handoff_mode
                or exchange.scope_id is not None or exchange.storage_bytes != 0):
            raise DataflowError('INVALID_CONTRACT', 'Chunk edge differs from its original domain handoff')
    return members


def parallel_chunk_stage(graph, stage):
    """A middle stage whose every occurrence is stateless independent row work."""
    from .dataflow_place import _independent_row_work
    nodes = {node.occurrence_id: node for node in graph.nodes}
    return all(nodes[occ].kind not in ('source', 'terminal') and nodes[occ].kernel.state == 'none'
               and _independent_row_work(nodes[occ]) for occ in stage.occurrences)


def _expand_replicas(graph, stages, chunk, policy, prove):
    """Raise replica_max of parallel chunk stages above their partitions while the solver still proves them."""
    ceiling = min(policy.max_replicas, policy.max_active_workers or policy.max_replicas, chunk.max_pending_chunks)
    stages, placed = tuple(stages), None
    for index, stage in enumerate(stages):
        if not set(stage.occurrences) <= set(chunk.occurrences) or not parallel_chunk_stage(graph, stage):
            continue
        target = ceiling
        while target > len(stage.partitions) and target > stage.replica_max:
            candidate = (*stages[:index], replace(stage, replica_max=target), *stages[index + 1:])
            try:
                proof = prove(candidate)
            except DataflowError as exc:
                if exc.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                    raise
                target -= 1
            else:
                stages, placed = candidate, proof
                break
    return stages, placed


def _exchanges(graph, exchanges, policies):
    """Rewrite selected domains while retaining every outside whole edge."""
    owners = {occ: chunk for chunk in policies.values() for occ in chunk.occurrences}
    edges = {edge.edge_id: edge for edge in graph.edges}
    result = []
    for exchange in exchanges:
        edge = edges[exchange.edge_id]
        chunk = owners.get(edge.producer)
        if chunk != owners.get(edge.consumer):
            raise DataflowError('INVALID_CONTRACT', 'Chunk handoff crosses its original independent domain')
        result.append(exchange if chunk is None else replace(exchange,
            mode=chunk.handoff_mode, scope_id=None, storage_bytes=0, chunk_domain_id=chunk.domain_id))
    return tuple(result)


def _linear_exchange(exchange):
    # Different original stage partition IDs cause the ordinary compiler to
    # call a one-target edge rebalance. Its only actual target is still fixed;
    # keep that routing and all IDs rather than fabricating equal partitions.
    return (exchange.routing == 'forward' or exchange.routing == 'rebalance'
            and len(exchange.consumer_partitions) == 1)


def _stage_grants(graph, stages, policies, works, overhead):
    nodes = {node.occurrence_id: node for node in graph.nodes}
    retained = dict(overhead.stage_retained_bytes)
    captures = dict(overhead.stage_capture_memory)
    members = {occ: chunk for chunk in policies.values() for occ in chunk.occurrences}
    result = []
    for stage in stages:
        chunk = members.get(stage.occurrences[0])
        business = sum((stage.kernel_memory_bytes or {}).get(occ,
            nodes[occ].kernel.profile.requests['memory_bytes']) for occ in stage.occurrences)
        # Frozen older bodies can coexist with the next active work. Their W
        # footprint replaces the original ordinary output window; it is not a
        # second grant and is never subtracted from a live allocation.
        required = (business + (chunk.max_pending_chunks if chunk else 1) * retained[stage.stage_id]
                    + works[stage.stage_id].memory.additional_bytes + captures[stage.stage_id].additional_bytes)
        resident = max(stage.resident_bytes, stage.profile.requests['memory_bytes'], required)
        split = ({} if stage.work_buffer_bytes is None else
                 {'work_buffer_bytes': resident - stage.instance_resident_bytes})
        result.append(replace(stage, resident_bytes=resident, **split,
            profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': resident})))
    return tuple(result)


def _chunk_replica_bounds(graph, stages, chunk):
    """Bound live instances by the shared window, retaining every partition."""
    sources = set(graph.sources)
    result = []
    for stage in stages:
        if not set(stage.occurrences).intersection(chunk.occurrences):
            result.append(stage)
            continue
        ceiling = 1 if sources.intersection(stage.occurrences) else chunk.max_pending_chunks
        ceiling = min(stage.replica_max, ceiling)
        if stage.replica_min > ceiling:
            return None
        result.append(replace(stage, replica_max=ceiling,
                              replica_target=min(stage.replica_target, ceiling)))
    return tuple(result)



def _validate_source_input_proof(policies, overhead, *, snapshots, splits, bounds):
    """Keep 05 metadata and 09's complete F0 in the same sealed source share."""
    from demiflow.execution.compiler_support.capabilities import source_frame_storage_bound
    for key, chunk in policies.items():
        local_splits = tuple(split for split in splits if split.split_id in chunk.source_split_ids)
        local_sources = tuple(source for source in snapshots if source.source_id in chunk.occurrences)
        facts = chunk_source_metadata(local_sources, local_splits, bounds=bounds)
        if (not facts or max(value[0] for value in facts) > chunk.source_cursor_metadata_bytes
                or max(value[1] for value in facts) > chunk.source_record_metadata_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Chunk source metadata differs from its original owner proof')
        frame = (bounds.max_row_bytes if chunk.handoff_mode == 'memory_incremental' else
            source_frame_storage_bound(source_record_metadata_bytes=chunk.source_record_metadata_bytes,
                                       bounds=bounds))
        if frame is None or overhead.domains[key].input_bytes != chunk.max_rows * frame:
            raise DataflowError('INVALID_CONTRACT', 'Chunk input share differs from complete original source F0')




def _release_whole_capture(graph, stages, *, bounds, snapshots, splits, exchanges, policy):
    """Replace the compiler-added whole capture with the new complete cut.

    This is candidate arithmetic before allocation. No live owner is released,
    and ordinary business/work/format floors remain in the same stage grant.
    """
    from demiflow.execution.compiler_support.capabilities import checkpoint_capture_memory
    result = []
    for stage in stages:
        proof = checkpoint_capture_memory(graph, stage, bounds=bounds, splits=splits,
            sources=snapshots, stages=stages, exchanges=exchanges, policy=policy)
        if proof is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Original whole capture has no complete owner proof')
        resident = stage.resident_bytes - proof.additional_bytes
        work = stage.work_buffer_bytes - proof.additional_bytes
        if min(resident, work) <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Original whole capture overlaps required business work')
        result.append(replace(stage, resident_bytes=resident, work_buffer_bytes=work,
            profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': resident})))
    return tuple(result)


def _chunk_working_floors(graph, stages, *, bounds):
    """Return optional whole codec slack before reserving the complete cut H.

    Keep original business maxima, partitions, mandatory work and all other
    stage costs. Only the compiler's already-proved optional kernel capacity
    may be redistributed; the new owner proof grows actual capture windows.
    """
    from .dataflow_budget import minimum_workspace_graph
    floors = {node.occurrence_id: node.kernel.profile.requests['memory_bytes']
              for node in minimum_workspace_graph(graph, bounds).nodes}
    originals = {node.occurrence_id: node.kernel.profile.requests['memory_bytes'] for node in graph.nodes}
    result = []
    for stage in stages:
        grants = dict(stage.kernel_memory_bytes or {})
        released = 0
        for occurrence in stage.occurrences:
            old = grants.get(occurrence, originals[occurrence])
            new = min(old, floors[occurrence])
            if new < old:
                grants[occurrence] = new
                released += old - new
        if released:
            resident = max(stage.resident_bytes, stage.profile.requests['memory_bytes']) - released
            if resident <= stage.instance_resident_bytes:
                raise DataflowError('INVALID_CONTRACT', 'Optional codec slack overlaps original instance residency')
            stage = replace(stage, resident_bytes=resident, kernel_memory_bytes=grants,
                work_buffer_bytes=resident - stage.instance_resident_bytes,
                profile=replace(stage.profile, requests={**stage.profile.requests, 'memory_bytes': resident}))
        result.append(stage)
    return tuple(result)


def _prove_policies(graph, stages, snapshots, splits, exchanges, residency, policies, *,
                    policy, bounds, hosts, source_domains, whole_capture=False):
    """Prove one complete graph, tightening each domain from its own owner facts."""
    from .dataflow_place import solve_residency
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    if whole_capture:
        stages = _release_whole_capture(graph, stages, bounds=bounds, snapshots=snapshots,
            splits=splits, exchanges=exchanges, policy=policy)
    stages = _chunk_working_floors(graph, stages, bounds=bounds)
    rewritten = _exchanges(graph, exchanges, policies)

    def query(trial, selected):
        return chunk_requirements(graph, trial, exchanges=rewritten, snapshots=snapshots,
            splits=splits, policy=policy, bounds=bounds, chunk_policies=selected)

    proof = query(stages, policies)
    if proof is None:
        return None
    works, overhead, progress = proof
    if set(overhead.domains) != set(policies):
        raise DataflowError('INVALID_CONTRACT', 'Chunk owner omitted an original domain')
    _validate_source_input_proof(policies, overhead, snapshots=snapshots, splits=splits, bounds=bounds)
    policies = {key: replace(chunk, max_input_bytes=overhead.domains[key].input_bytes,
        max_chunk_resident_bytes=overhead.domains[key].chunk_resident_bytes,
        max_chunk_spill_bytes=overhead.domains[key].chunk_spill_bytes,
        max_chunk_metadata_bytes=overhead.domains[key].chunk_metadata_bytes)
        for key, chunk in policies.items()}
    for chunk in policies.values():
        stages = _chunk_replica_bounds(graph, stages, chunk)
        if stages is None:
            return None
    grants = _stage_grants(graph, stages, policies, works, overhead)

    def prove(trial):
        again = query(trial, policies)
        if (again is None or again[2] != progress
                or again[1].memory != overhead.memory
                or set(again[1].domains) != set(policies)):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk layout changes the complete owner proof')
        checked = _stage_grants(graph, trial, policies, again[0], again[1])
        if checked != trial:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk layout lacks its complete capture workspace')
        placed = solve_residency(trial, rewritten, hosts=hosts, bounds=bounds,
            source_domains=source_domains, chunk_policies=policies, progress_spill_bytes=progress,
            checkpoint_workspace_bytes=overhead.memory.additional_bytes,
            max_active_workers=policy.max_active_workers,
            max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
            publication_reservation=PublicationReservation(graph, trial, bounds), source_snapshots=snapshots)
        if residency.execution_progress or residency.execution_group_progress:
            if placed.simultaneous_groups != residency.simultaneous_groups:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk layout changes the original shared-call cohort')
            placed = replace(placed, execution_progress=residency.execution_progress,
                             execution_group_progress=residency.execution_group_progress)
        if placed.required_spill_bytes + checkpoint_business_minimum(bounds=bounds) > bounds.max_spill_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk P leaves no ordinary completion extent')
        return placed

    placed = prove(grants)
    for chunk in policies.values():
        expanded, expanded_proof = _expand_replicas(graph, grants, chunk, policy, prove)
        if expanded_proof is not None:
            grants, placed = expanded, expanded_proof
    return MappingProxyType(policies), progress, grants, rewritten, placed


def _evaluate(graph, stages, snapshots, splits, exchanges, residency, *, plan_revision,
              policy, bounds, hosts, source_domains, whole_capture=False, max_rows=64):
    paths = _domains(graph, stages, snapshots, splits, source_domains)
    original_edges = {edge.edge_id: edge for edge in graph.edges}
    seeds = {}
    for path in paths:
        members = set(path)
        if any(not _linear_exchange(exchange) for exchange in exchanges
               if original_edges[exchange.edge_id].producer in members):
            continue
        original_splits = tuple(split for split in splits if split.source_id == path[0])
        source_bounds = chunk_source_metadata(tuple(source for source in snapshots
            if source.source_id == path[0]), original_splits, bounds=bounds)
        if source_bounds is None:
            continue
        ids = tuple(split.split_id for split in original_splits)
        key = compute_chunk_domain_id(graph.action_id, plan_revision, path, ids)
        seeds[key] = (path, ids, source_bounds)
    if not seeds or bounds.max_pending_events < 2:
        return None
    # Each domain owns an independent W. The initial bounded search uses W=2,
    # with no shared counter and no Cartesian product of domain row windows.
    for mode in ('memory_incremental', 'durable_incremental'):
        if mode == 'durable_incremental' and any(
                policy.store_id not in host.online_reclamation_domains for host in hosts):
            continue
        rows = min(max_rows, bounds.max_output_rows, bounds.max_pending_events)
        while rows:
            policies = {key: ChunkPolicy('demiflow.chunk-policy.v1', key, path, ids,
                rows, bounds.max_resident_bytes, 2, mode, bounds.max_resident_bytes,
                0 if mode == 'memory_incremental' else bounds.max_spill_bytes,
                bounds.max_control_bytes, max(item[0] for item in source_bounds),
                max(item[1] for item in source_bounds))
                for key, (path, ids, source_bounds) in seeds.items()}
            try:
                value = _prove_policies(graph, stages, snapshots, splits, exchanges, residency,
                    policies, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains,
                    whole_capture=whole_capture)
            except DataflowError as exc:
                if exc.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                    raise
            else:
                if value is not None:
                    return value
            rows //= 2
    return None


def plan_chunk_work(graph, stages, snapshots, splits, exchanges, residency, *,
                    plan_revision, policy, bounds, hosts, source_domains):
    """Return an owner-proved domain policy and one-cut P, or the whole fallback.

    The candidate preserves all original logical partitions, only decreases
    whole-chunk row count, and never infers replay equivalence from a function
    name. Unknown source/state/output/terminal facts return an empty mapping.
    The caller must bind the same grants/exchanges with the original solver.
    """
    value = _evaluate(graph, stages, snapshots, splits, exchanges, residency,
        plan_revision=plan_revision, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
    return (MappingProxyType({}), 0) if value is None else (value[0], value[1])


def _compile_chunk_candidate(graph, whole, *, hosts, source_domains, max_rows=64):
    """Bind an owner-proved sealed candidate or return the exact whole object."""
    if whole.chunk_policies:
        raise DataflowError('INVALID_CONTRACT', 'Chunk evaluation requires the complete original whole candidate')
    value = _evaluate(graph, whole.stages, whole.sources, whole.splits, whole.exchanges, whole.residency,
        plan_revision=whole.plan_revision, policy=whole.policy, bounds=whole.bounds,
        hosts=hosts, source_domains=source_domains, whole_capture=whole.checkpoint_storage_bytes is not None,
        max_rows=max_rows)
    if value is None:
        return whole
    policies, progress, stages, exchanges, residency = value
    if whole.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
        from .dataflow_distribution import bind_layouts
        stages, exchanges = bind_layouts(graph, stages, exchanges)
    candidate = replace(whole, schema=('demiflow.physical_dataflow.v8'
                        if whole.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9') else 'demiflow.physical_dataflow.v7'),
        physical_compositions=None, control_layout=None,
        stages=stages, exchanges=exchanges, residency=residency,
        scopes=tuple(scope for scope in whole.scopes
                     if scope.scope_id in {edge.scope_id for edge in exchanges if edge.scope_id is not None}),
        chunk_policies=policies, checkpoint_storage_bytes=progress)
    candidate = replace(candidate, plan_id=compute_physical_digest(candidate))
    from .dataflow_place import validate_physical_dataflow
    validate_physical_dataflow(graph, candidate, progress_bound=False, completion_bound=False)
    return candidate


def prefer_chunk_candidate(graph, whole, candidate):
    """Keep whole on a tie; compare only already proved physical facts.

    This is a bounded local choice, not a latency estimate or an alternate
    placement authority. Extra parallel work is useful only if it does not
    add another sequential residency phase or lose other row-work slots.
    """
    if candidate is whole or not candidate.chunk_policies:
        return False
    from .dataflow_place import _parked_edges
    if _parked_edges(candidate) < _parked_edges(whole):
        return True
    if len(candidate.residency.simultaneous_groups) > len(whole.residency.simultaneous_groups):
        return False
    if len(candidate.residency.simultaneous_groups) < len(whole.residency.simultaneous_groups):
        return True
    from .dataflow_place import _independent_row_work
    def capacity(physical):
        owners = {occ: stage for stage in physical.stages for occ in stage.occurrences}
        windows = {occ: chunk.max_pending_chunks for chunk in physical.chunk_policies.values()
                   for occ in chunk.occurrences}
        return {node.occurrence_id: min(owners[node.occurrence_id].replica_max,
                    windows[node.occurrence_id]) if node.occurrence_id in windows else
                min(len(owners[node.occurrence_id].partitions), owners[node.occurrence_id].replica_target)
                for node in graph.nodes if _independent_row_work(node)}
    before, after = capacity(whole), capacity(candidate)
    return (any(after[occ] > value for occ, value in before.items())
            and all(after[occ] >= value for occ, value in before.items()))


def validate_chunk_candidate(graph, physical):
    """Recheck frozen topology, identity and owner budgets without live grants."""
    _validate_domain_membership(graph, physical)
    policies = physical.chunk_policies
    for chunk in policies.values():
        if _chunk_replica_bounds(graph, physical.stages, chunk) != physical.stages:
            raise DataflowError('INVALID_CONTRACT', 'Sealed chunk exceeds its single reader or shared work window')
    proof = chunk_requirements(graph, physical.stages, exchanges=physical.exchanges,
        snapshots=physical.sources, splits=physical.splits, policy=physical.policy,
        bounds=physical.bounds, chunk_policies=policies)
    if proof is None:
        raise DataflowError('INVALID_CONTRACT', 'Sealed chunk lacks complete owner format and capture proofs')
    works, overhead, progress = proof
    from .dataflow_place import _kernel_spill_reservation, _source_widths, _DURABLE_MODES
    members = {occ for chunk in policies.values() for occ in chunk.occurrences}
    required = (sum(value.max_pending_chunks * value.max_chunk_spill_bytes for value in policies.values())
        + sum(edge.storage_bytes for edge in physical.exchanges
              if edge.chunk_domain_id is None and edge.mode in _DURABLE_MODES) + progress
        + _kernel_spill_reservation(physical.stages, physical.residency.simultaneous_groups,
            chunk_stages={stage.stage_id for stage in physical.stages if members.intersection(stage.occurrences)},
            source_widths=_source_widths(physical.stages, physical.sources)))
    if set(overhead.domains) != set(policies):
        raise DataflowError('INVALID_CONTRACT', 'Sealed chunk lacks an original domain proof')
    _validate_source_input_proof(policies, overhead, snapshots=physical.sources, splits=physical.splits, bounds=physical.bounds)
    for key, chunk in policies.items():
        facts = overhead.domains[key]
        if (chunk.max_input_bytes != facts.input_bytes
                or chunk.max_chunk_resident_bytes != facts.chunk_resident_bytes
                or chunk.max_chunk_spill_bytes != facts.chunk_spill_bytes
                or chunk.max_chunk_metadata_bytes != facts.chunk_metadata_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Sealed domain differs from its own original owner budgets')
    if (progress != physical.checkpoint_storage_bytes or required != physical.residency.required_spill_bytes
            or required + checkpoint_business_minimum(bounds=physical.bounds) > physical.bounds.max_spill_bytes):
        raise DataflowError('INVALID_CONTRACT', 'Sealed chunk P or domain storage differs from the original owners')
    grants = _stage_grants(graph, physical.stages, policies, works, overhead)
    if any(original.resident_bytes != checked.resident_bytes or original.profile != checked.profile
           for original, checked in zip(physical.stages, grants)):
        raise DataflowError('INVALID_CONTRACT', 'Sealed chunk lacks its complete Worker body/capture workspace')
    if physical.residency.checkpoint_workspace_bytes != overhead.memory.additional_bytes:
        raise DataflowError('INVALID_CONTRACT', 'Sealed chunk lacks its domain capture workspace')
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    PublicationReservation(graph, physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
