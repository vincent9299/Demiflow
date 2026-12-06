"""Seal original logical edges and operator workspace declarations together."""
from dataclasses import replace

from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate_operator_checkpoint_topology(graph, physical):
    """Authenticate exact logical ownership, including every fused internal edge.

    This identity check is also usable for read-only sealed history. It does
    not load programs, open sources, grant memory or activate a protocol.
    """
    spec = physical.operator_checkpoint
    if spec is None:
        return
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if set(spec['units']) != set(nodes):
        raise DataflowError('FENCED', 'Operator checkpoint specification omits original graph nodes')
    chunk_members = {occ for policy in physical.chunk_policies.values() for occ in policy.occurrences}
    for occurrence, template in spec['units'].items():
        node = nodes[occurrence]
        adapter = node.kind if node.kind in ('source', 'terminal') else 'kernel'
        scope = 'source' if adapter == 'source' else 'chunk' if occurrence in chunk_members else 'partition'
        if (template['scope_kind'] != scope or template['state_adapter'] != adapter
                or tuple(template['inputs']) != tuple(sorted(edge.edge_id for edge in graph.edges if edge.consumer == occurrence))
                or tuple(template['outputs']) != tuple(sorted(edge.edge_id for edge in graph.edges if edge.producer == occurrence))):
            raise DataflowError('FENCED', 'Operator checkpoint scope or logical edge differs from the sealed graph')


def bind_operator_checkpoint_spec(graph, physical, *, unit_limits, driver_workspace_bytes):
    """Bind complete 09/13 owner declarations to the immutable physical digest.

    Call only after placement has admitted these bytes beside business and
    fixed instance costs. This function cannot enlarge an existing grant or
    silently fall back to global cuts if a declaration is missing.
    """
    from demiflow.execution.contracts.operator_checkpoint_spec import SCHEMA
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.compiler_support.capabilities import operator_checkpoint_stage_memory
    if set(unit_limits) != {node.occurrence_id for node in graph.nodes}:
        raise DataflowError('FENCED', 'Operator checkpoint resources must cover every original occurrence')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    chunk_members = {occ for policy in physical.chunk_policies.values() for occ in policy.occurrences}
    units, stages = {}, {}
    for stage in physical.stages:
        limits = [unit_limits[occ] for occ in stage.occurrences]
        stages[stage.stage_id] = operator_checkpoint_stage_memory(limits)
        # Per-kernel business windows remain intact, including large states.
        business = sum((stage.kernel_memory_bytes or {}).get(occ,
            nodes[occ].kernel.profile.requests.get('memory_bytes', 0)) for occ in stage.occurrences)
        if stage.work_buffer_bytes is None or business + sum(stages[stage.stage_id].values()) > stage.work_buffer_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator owners do not fit beside their original business windows')
        for occurrence in stage.occurrences:
            node = nodes[occurrence]
            adapter = node.kind if node.kind in ('source', 'terminal') else 'kernel'
            units[occurrence] = dict(stage_id=stage.stage_id,
                scope_kind='source' if adapter == 'source' else 'chunk' if occurrence in chunk_members else 'partition',
                state_adapter=adapter,
                inputs=sorted(edge.edge_id for edge in graph.edges if edge.consumer == occurrence),
                outputs=sorted(edge.edge_id for edge in graph.edges if edge.producer == occurrence),
                limits=unit_limits[occurrence])
    if (physical.control_layout is None
            or driver_workspace_bytes > physical.control_layout['operation_bytes']):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator verification lacks its original serial driver workspace')
    candidate = replace(physical, operator_checkpoint=dict(schema=SCHEMA, units=units, stages=stages,
        driver_workspace_bytes=driver_workspace_bytes), plan_id='0' * 64)
    validate_operator_checkpoint_topology(graph, candidate)
    return replace(candidate, plan_id=compute_physical_digest(candidate))


def validate_operator_checkpoint_resources(graph, physical):
    """Recheck admitted coexistence when loading an executable sealed plan."""
    if physical.operator_checkpoint is None:
        return
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    spec = physical.operator_checkpoint
    reservation = PublicationReservation.from_physical(graph, physical)
    if (physical.control_layout is None
            or reservation.operation_bytes > physical.control_layout['operation_bytes']):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Operator verification lost its original driver workspace')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    for stage in physical.stages:
        business = sum((stage.kernel_memory_bytes or {}).get(occ,
            nodes[occ].kernel.profile.requests.get('memory_bytes', 0)) for occ in stage.occurrences)
        if stage.work_buffer_bytes is None or business + sum(spec['stages'][stage.stage_id].values()) > stage.work_buffer_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Operator owners cannot borrow their live business windows')
