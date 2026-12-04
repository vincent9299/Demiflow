"""Host packing component shared by runtime admission and passive tests.

The caller supplies already checked demands, host facts and eligibility. This
component computes a placement witness only: it owns no plan, grant, account,
worker or mutation port. Runtime admission remains in DataflowScheduler.
"""
from ..contracts.dataflow_errors import DataflowError
from ...planning.dataflow_policy import gpu_count


def pack_host_demands(pending, *, hosts, live, members, transport_groups,
                      requested_hosts, allowed, producer_hosts):
    """Pack finite demands against original current host capacities.

    ``allowed`` checks each member's original source/store/isolation facts;
    ``producer_hosts`` supplies its upstream stages and their current hosts.
    Callbacks must not grant resources. Unknown live capacity stays charged.
    Failure with live occupation is backpressure, not a new empty allowance.
    """
    def reject(reason):
        occupied = bool(pending and live)
        raise DataflowError('CAPACITY_PENDING' if occupied else 'RESOURCE_INFEASIBLE',
                            reason, retryable=occupied)
    descriptors = {h.host_id: h for h in hosts}
    remaining = {key: dict(host.logical_resources) for key, host in descriptors.items()}
    for stage_id, host, capacity in live:
        if host not in remaining:
            raise DataflowError('CAPACITY_PENDING', 'Original live allocation has no current verified host', retryable=True)
        for key, amount in capacity.items():
            remaining[host][key] = remaining[host].get(key, 0) - amount
            if remaining[host][key] < 0:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Observed allocation exceeds verified host capacity')
    assigned, groups = {}, {}
    for demand in pending:
        affinity = frozenset(stage for member in members[demand[2]]
            for stage in transport_groups.get(member, ())
            if len(transport_groups.get(member, ())) > 1)
        key = ('group', tuple(sorted(affinity))) if len(affinity) > 1 else ('work', demand[2])
        groups.setdefault(key, []).append(demand)
    for group, demands in sorted(groups.items(), key=lambda pair: (
            -sum(max(item[3], item[1].requests['memory_bytes']) for item in pair[1]),
            -sum(item[1].requests['cpu_millis'] for item in pair[1]), pair[0])):
        need = {key: sum(item[1].requests[key] for item in demands)
                for key in ('cpu_millis', 'memory_bytes')}
        need['memory_bytes'] = sum(max(item[3], item[1].requests['memory_bytes']) for item in demands)
        need['gpu'] = sum(gpu_count(item[1]) for item in demands)
        affinity = group[1] if group[0] == 'group' else ()
        pinned = {host for stages, host, _ in live if set(stages).intersection(affinity)}
        feasible = [host for host, capacity in remaining.items()
                    if (not pinned or pinned == {host})
                    and all(requested_hosts.get(operation, host) == host
                            for _, _, operation, _ in demands)
                    and all(need[key] <= capacity.get(key, 0) for key in need)
                    and all(allowed(stage, profile, descriptors[host], operation)
                        for _, profile, operation, _ in demands for stage in members[operation])]
        if not feasible:
            reject('No verified host satisfies worker capacity and sealed transport placement')
        upstream, nearby = producer_hosts({stage for stage, _, _, _ in demands})
        nearby.update(assigned[operation] for stage, _, operation, _ in pending
                      if stage in upstream and operation in assigned)
        host = min(feasible, key=lambda key: (key not in nearby, -remaining[key]['cpu_millis'], key))
        for _, _, operation_id, _ in demands:
            assigned[operation_id] = host
        for key, amount in need.items():
            remaining[host][key] = remaining[host].get(key, 0) - amount
    return assigned
