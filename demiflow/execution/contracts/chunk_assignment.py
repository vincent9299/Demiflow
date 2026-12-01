"""Closed deployment membership; constructing it grants no chunk execution."""
from .dataflow_errors import DataflowError


def validate_chunk_assignment(assignment):
    """Validate typed domain membership within the original Worker deployment.

    The loaded sealed PhysicalDataflow still owns capability and budget proof.
    This value only projects its original stage, edge and split membership.
    """
    policies = assignment.chunk_policies
    assigned = {occ for stage in assignment.stages for occ in stage.occurrences}
    if len(assigned) > assignment.bounds.max_nodes:
        raise DataflowError('INVALID_CONTRACT', 'Chunk assignment exceeds its original node bound')
    for policy in policies.values():
        if not assigned.intersection(policy.occurrences):
            raise DataflowError('FENCED', 'Chunk policy has no original assigned stage')
    for stage in assignment.stages:
        domains = [policy for policy in policies.values()
                   if set(stage.occurrences).intersection(policy.occurrences)]
        if len(domains) > 1 or domains and not set(stage.occurrences) <= set(domains[0].occurrences):
            raise DataflowError('FENCED', 'Chunk stage mixes distinct original domain membership')
        if domains:
            policy = domains[0]
            ordered = tuple(occ for occ in policy.occurrences if occ in stage.occurrences)
            if stage.occurrences != ordered:
                raise DataflowError('FENCED', 'Chunk stage changed its sealed domain order')
    for edge in (*assignment.inputs, *assignment.outputs):
        domain = edge.chunk_domain_id
        attached = [stage for stage in assignment.stages
                    if set(stage.partitions).intersection((*edge.producer_partitions,
                                                         *edge.consumer_partitions))]
        if domain is None:
            if any(set(stage.occurrences).intersection(policy.occurrences)
                   for stage in attached for policy in policies.values()):
                raise DataflowError('FENCED', 'Chunk stage has an undeclared ordinary boundary')
            continue
        policy = policies.get(domain)
        if (policy is None or edge.mode != policy.handoff_mode
                or not attached or any(not set(stage.occurrences) <= set(policy.occurrences)
                                       for stage in attached)):
            raise DataflowError('FENCED', 'Chunk boundary differs from its original typed domain')
    for split in assignment.source_splits:
        domains = [policy for policy in policies.values() if split.source_id in policy.occurrences]
        if domains and split.split_id not in domains[0].source_split_ids:
            raise DataflowError('FENCED', 'Chunk source split differs from its original domain')
