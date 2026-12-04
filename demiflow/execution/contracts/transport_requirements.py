"""Sealed location predicates, without host observation or resource authority."""
from .dataflow_errors import DataflowError


def validate_transport_pair(requirement, producer, consumer, *, shared_allowed):
    """Check a placement premise against the original observed endpoint pair."""
    if requirement == 'any':
        return
    from .transport import TransportEndpoint
    if (requirement not in {'same_process', 'same_host_shared'}
            or type(producer) is not TransportEndpoint or type(consumer) is not TransportEndpoint
            or type(shared_allowed) is not bool):
        raise DataflowError('INVALID_CONTRACT', 'Restricted transport requires the original observed pair')
    same_process = (producer.host_id, producer.process_key) == (consumer.host_id, consumer.process_key)
    shared_host = (producer.host_id == consumer.host_id
        and producer.sharing_domain is not None and producer.sharing_domain == consumer.sharing_domain
        and 'shm' in producer.carriers and 'shm' in consumer.carriers)
    allowed = same_process if requirement == 'same_process' else same_process or shared_host
    if not allowed or not shared_allowed:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Actual transport pair does not satisfy the sealed placement requirement')


def transport_stage_groups(stages, exchanges):
    """Return conservative host co-location groups for restricted live edges.

    A group preserves every stage and its full partition membership. It is a
    placement constraint, never evidence of shared-memory or process identity;
    the host must still probe the actual pair before business is started.
    """
    owners = {partition: stage.stage_id for stage in stages for partition in stage.partitions}
    parents = {stage.stage_id: stage.stage_id for stage in stages}
    def root(key):
        while parents[key] != key:
            key = parents[key]
        return key
    for edge in exchanges:
        if edge.transport_requirement == 'any':
            continue
        if edge.mode != 'memory_incremental':
            raise DataflowError('INVALID_CONTRACT', 'Restricted transport requires its live memory edge')
        try:
            members = {owners[partition] for partition in (*edge.producer_partitions, *edge.consumer_partitions)}
        except KeyError as exc:
            raise DataflowError('INVALID_CONTRACT', 'Transport constraint contains a foreign partition') from exc
        first = min(members)
        for member in sorted(members):
            parents[root(member)] = root(first)
    groups = {}
    for stage in parents:
        groups.setdefault(root(stage), set()).add(stage)
    return {stage: frozenset(groups[root(stage)]) for stage in parents}
