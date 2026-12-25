"""Fit proven completion and retained metadata inside the original driver C."""
from dataclasses import replace
from demiflow.execution.contracts.dataflow_errors import DataflowError


def _limited_candidate(graph, physical, *, workers, hosts, source_domains, replica_limit=None, pending_limit=None):
    """Reduce physical concurrency only; preserve every original logical work."""
    from .dataflow_place import solve_residency
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.compiler_support.capabilities import checkpoint_storage_requirement
    policy = replace(physical.policy, max_active_workers=workers)
    replica_limit = workers if replica_limit is None else min(workers, replica_limit)
    members = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
    if any(stage.replica_min > replica_limit for stage in physical.stages):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original replica minimum cannot fit completion capacity')
    stages = tuple(replace(stage, replica_target=min(stage.replica_target, replica_limit),
        replica_max=min(stage.replica_max, replica_limit) if members.intersection(stage.occurrences) else stage.replica_max)
        for stage in physical.stages)
    if any(stage.replica_min > stage.replica_target for stage in stages):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original replica minimum cannot fit completion capacity')
    if physical.chunk_policies:
        from .dataflow_chunks import _prove_policies
        selected = {key: replace(chunk, max_pending_chunks=min(chunk.max_pending_chunks, pending_limit))
                    if pending_limit is not None else chunk
                    for key, chunk in physical.chunk_policies.items()}
        facts = _prove_policies(graph, stages, physical.sources, physical.splits, physical.exchanges,
            physical.residency, selected, policy=policy, bounds=physical.bounds,
            hosts=hosts, source_domains=source_domains)
        if facts is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Reduced concurrency lacks its complete original cut proof')
        policies, storage, stages, exchanges, residency = facts
    else:
        policies, exchanges = physical.chunk_policies, physical.exchanges
        storage = physical.checkpoint_storage_bytes
        if storage is not None and physical.operator_checkpoint is not None:
            from demiflow.execution.compiler_support.capabilities import operator_checkpoint_storage_requirement
            from demiflow.execution.contracts.operator_checkpoint_spec import DEMAND_SCHEMAS, RUN_CLOSE_SCHEMAS
            storage = operator_checkpoint_storage_requirement(
                {occ: unit['limits'] for occ, unit in physical.operator_checkpoint['units'].items()},
                graph=graph, stages=stages, exchanges=exchanges, sources=physical.sources,
                splits=physical.splits, policy=policy, bounds=physical.bounds,
                finite_tails=physical.operator_checkpoint['schema'] in DEMAND_SCHEMAS,
                run_close_proof=physical.operator_checkpoint['schema'] in RUN_CLOSE_SCHEMAS)
            if storage is None:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Reduced concurrency lost independent checkpoint storage')
        elif storage is not None:
            storage = checkpoint_storage_requirement(graph, stages, bounds=physical.bounds,
                sources=physical.sources, splits=physical.splits, exchanges=exchanges,
                residency=physical.residency, policy=policy)
            if storage is None:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Reduced concurrency lost the original checkpoint proof')
        residency = solve_residency(stages, exchanges, hosts=hosts, bounds=physical.bounds,
            source_domains=source_domains, source_snapshots=physical.sources,
            max_active_workers=workers, max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'),
            checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes,
            publication_reservation=PublicationReservation(graph, stages, physical.bounds,
                declared=physical.residency.control_reserved_bytes,
                checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes,
                operator_workspace_bytes=(physical.operator_checkpoint or {}).get('driver_workspace_bytes', 0)))
        if storage is not None:
            residency = replace(residency, required_spill_bytes=residency.required_spill_bytes + storage)
        from .dataflow_place import _seal_whole_replica_targets
        stages = _seal_whole_replica_targets(stages, residency, source_snapshots=physical.sources)
    result = replace(physical, policy=policy, stages=stages, exchanges=exchanges, residency=residency,
        chunk_policies=policies, checkpoint_storage_bytes=storage, physical_compositions=None, plan_id='0' * 64)
    return replace(result, plan_id=compute_physical_digest(result))


def seal_execution_proofs(graph, physical, *, execution, hosts, source_domains, node_groups, full_width=False):
    """Seal v9 with exact owner layout and physical compositions, or refuse.

    Search only original physical concurrency. Source/split/partition identity,
    business row/batch/state limits, and total C/RAM/spill remain unchanged.
    Every candidate rechecks topology, cut costs and callback progress; no
    control account or resource grant is created by this pure calculation.
    """
    from .dataflow_place import completion_control_layout, _bind_execution_progress, validate_physical_dataflow
    from .dataflow_compositions import seal_physical_compositions
    from demiflow.execution.contracts.control_layout import freeze_control_layout
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    original, refused = physical, None
    maximum = physical.policy.max_active_workers or sum(stage.replica_max for stage in physical.stages)
    attempts = [(maximum, None)]
    width = 0 if full_width else maximum
    while width:
        attempts.extend(((width, width), (width, 1)))
        width //= 2
    # First preserve every original W. If retained control cannot fit, shrink
    # only the allowed in-flight window, never rows, batches or source input.
    windows = [None]
    pending = max((chunk.max_pending_chunks for chunk in physical.chunk_policies.values()), default=1)
    while pending > 1:
        pending //= 2
        windows.append(pending)
    attempts = [(workers, replicas, window) for window in windows for workers, replicas in attempts]
    seen = set()
    for workers, replica_limit, pending_limit in attempts:
        if (workers, replica_limit, pending_limit) in seen:
            continue
        seen.add((workers, replica_limit, pending_limit))
        try:
            candidate = original if replica_limit is None and pending_limit is None else _limited_candidate(
                graph, original, workers=workers, replica_limit=replica_limit, pending_limit=pending_limit, hosts=hosts, source_domains=source_domains)
            candidate = _bind_execution_progress(graph, candidate, node_groups=node_groups, completion_bound=False)
            candidate = seal_physical_compositions(graph, candidate, hosts=hosts, source_domains=source_domains)
            layout = freeze_control_layout(completion_control_layout(graph, candidate, execution=execution, hosts=hosts),
                                           bounds=candidate.bounds)
            candidate = replace(candidate, schema='demiflow.physical_dataflow.v9', control_layout=layout, plan_id='0' * 64)
            candidate = replace(candidate, plan_id=compute_physical_digest(candidate))
            validate_physical_dataflow(graph, candidate)
            return candidate
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
            if refused is None:
                refused = error
        # Logarithmic physical-width and W searches, bounded by original declarations.
        # The minimum still passes the same memory-cohort/progress checks.
    raise refused
