"""Closed original domain membership, shared by DTO and wire validation."""
from .dataflow_errors import DataflowError


def _field(value, name):
    return value[name] if type(value) is dict else getattr(value, name)


def validate_chunk_domain_membership(*, stages, splits, policies, exchanges, complete):
    """Check only supplied original stage/split/edge facts, never domain hashes.

    A physical plan supplies all facts. A deployment retains the entire sealed
    policy map but only its assigned stages and adjacent edges. Unrelated
    policies confer no work or read authority on that deployment.
    """
    assigned = {occ for stage in stages for occ in _field(stage, 'occurrences')}
    domains, split_domains, seen = {}, {}, set()
    for key, policy in policies.items():
        members = tuple(_field(policy, 'occurrences'))
        originals = tuple(_field(policy, 'source_split_ids'))
        if (key != _field(policy, 'domain_id') or seen.intersection(members)
                or any(split in split_domains for split in originals)
                or complete and not set(members) <= assigned):
            raise DataflowError('INVALID_CONTRACT', 'Chunk domains require disjoint original occurrences and source splits')
        seen.update(members)
        domains[key] = (members, originals, _field(policy, 'handoff_mode'))
        split_domains.update((split, key) for split in originals)
    for key, (members, originals, _) in domains.items():
        original_set = set(originals)
        actual = {_field(split, 'split_id') for split in splits if _field(split, 'source_id') in members}
        if complete and actual != original_set:
            raise DataflowError('INVALID_CONTRACT', 'Chunk domain must contain exactly its original source splits')
        for split in splits:
            source, split_id = _field(split, 'source_id'), _field(split, 'split_id')
            if (split_id in original_set) != (source in members):
                raise DataflowError('FENCED', 'Chunk source split differs from its original domain source')
    stage_domains = []
    for stage in stages:
        members = tuple(_field(stage, 'occurrences'))
        owners = [key for key, (occurrences, _, _) in domains.items() if set(members).intersection(occurrences)]
        if len(owners) > 1 or owners and not set(members) <= set(domains[owners[0]][0]):
            raise DataflowError('FENCED', 'Chunk stage mixes distinct original domain membership')
        owner = owners[0] if owners else None
        if owner is not None and members != tuple(occ for occ in domains[owner][0] if occ in members):
            raise DataflowError('FENCED', 'Chunk stage changed its sealed domain order')
        stage_domains.append((set(_field(stage, 'partitions')), owner))
    for edge in exchanges:
        # Original whole-edge wire omits this optional field. Required fields
        # still use strict indexing above, shared with the DTO's None default.
        key = edge.get('chunk_domain_id') if type(edge) is dict else edge.chunk_domain_id
        endpoints = set((*_field(edge, 'producer_partitions'), *_field(edge, 'consumer_partitions')))
        attached = [owner for partitions, owner in stage_domains if partitions.intersection(endpoints)]
        if key is None:
            if any(owner is not None for owner in attached):
                raise DataflowError('FENCED', 'Chunk stage has an undeclared ordinary boundary')
        elif (key not in domains or _field(edge, 'mode') != domains[key][2]
              or not attached or any(owner != key for owner in attached)):
            raise DataflowError('FENCED', 'Chunk boundary differs from its original typed domain')


def validate_chunk_assignment(assignment):
    """Check the deployment projection while retaining all original policies."""
    assigned = {occ for stage in assignment.stages for occ in stage.occurrences}
    if len(assigned) > assignment.bounds.max_nodes:
        raise DataflowError('INVALID_CONTRACT', 'Chunk assignment exceeds its original node bound')
    validate_chunk_domain_membership(stages=assignment.stages, splits=assignment.source_splits,
        policies=assignment.chunk_policies, exchanges=(*assignment.inputs, *assignment.outputs), complete=False)
