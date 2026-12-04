"""Seal physical instance costs from original owner facts, without a grant."""
from dataclasses import replace
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.resources.contracts import ResourceProfile


def physical_instance_overhead(graph, stages, *, bounds, constants_ref):
    """Consume 09's complete control/loading proof; unknown never means zero."""
    from demiflow.execution.worker.checkpoint_budget import physical_instance_overhead as query
    proof = query(graph, tuple(stages), bounds=bounds, constants_ref=constants_ref)
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Physical instance has no complete control/loading proof')
    if (not isinstance(proof, Mapping) or set(proof) != {'control_bytes', 'loading_bytes'} or any(
            type(value) is not int or not 0 <= value < 2**63 for value in proof.values())):
        raise DataflowError('INVALID_CONTRACT', 'Physical instance cost is not a finite original owner proof')
    total = proof['control_bytes'] + proof['loading_bytes']
    if total >= 2**63:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Physical instance fixed costs exceed int63')
    return total


def resident_groups(graph, stages):
    """Deduplicate only the same sealed shared actor and original program.

    Private occurrence bytes remain separate, including zero-byte domain
    instances. A shared binding must name the same complete membership,
    state owner, implementation, lifecycle declaration and byte bound.
    """
    from demiflow.execution.contracts.dataflow import shared_binding
    from .dataflow_distribution import instance_bytes
    nodes = {node.occurrence_id: node for node in graph.nodes}
    order = {stage.stage_id: index for index, stage in enumerate(stages)}
    groups, shared = {}, {}
    for stage in stages:
        for occurrence in stage.occurrences:
            kernel = nodes[occurrence].kernel
            config = kernel.configuration
            total, common, owner = instance_bytes(config, occurrence)
            groups[occurrence] = dict(instance_id=occurrence, stage_ids=[stage.stage_id], resident_bytes=total - common)
            if owner is None:
                continue
            binding = shared_binding(config, occurrence)
            if not set(binding['members']) <= {occ for value in stages for occ in value.occurrences}:
                raise DataflowError('INVALID_CONTRACT', 'Shared physical instance omits original colocated members')
            if common and (type(config.get('actor_binding_version')) is not int
                    or config.get('actor_binding_version') != 1
                    or not config.get('execution_contract', {}).get('lifecycle')):
                raise DataflowError('INVALID_CONTRACT', 'Shared residency requires original identity and lifecycle proof')
            identity = (binding, kernel.implementation_ref, config.get('actor_binding_version'),
                        config.get('execution_contract', {}).get('lifecycle'), common)
            previous = shared.setdefault(owner, (identity, []))
            if previous[0] != identity:
                raise DataflowError('INVALID_CONTRACT', 'Shared physical instance changed identity, lifecycle or loading facts')
            if stage.stage_id not in previous[1]:
                previous[1].append(stage.stage_id)
    for owner, (identity, stage_ids) in shared.items():
        # The private owner entry is already present; combine its bytes with
        # the common instance while retaining all actual dependent stages.
        group = groups[owner] if owner in groups else dict(instance_id=owner, resident_bytes=0)
        group['resident_bytes'] += identity[-1]
        group['stage_ids'] = sorted(set(group.get('stage_ids', ())) | set(stage_ids), key=order.__getitem__)
        groups[owner] = group
    return list(groups.values())



def _within_limits(requests, limits):
    for key, amount in requests.items():
        if key in ('accelerators', 'custom'):
            continue
        if key in limits and amount > limits[key]:
            return False
    devices = {item['type']: item['count'] for item in limits.get('accelerators', ())}
    if any(item['type'] in devices and item['count'] > devices[item['type']]
           for item in requests.get('accelerators', ())):
        return False
    for name, value in requests.get('custom', {}).items():
        old = limits.get('custom', {}).get(name)
        if old is not None and (old['unit'] != value['unit'] or value['amount'] > old['amount']):
            return False
    return True


def _profile(stages, memory):
    """One active work's CPU; all resident device/storage owners stay charged."""
    from demiflow.execution.contracts.dataflow import thaw_json
    first = stages[0].profile
    if any(stage.profile.requirements != first.requirements or stage.profile.limits != first.limits
           for stage in stages):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Sequential composition has incompatible original resource constraints')
    requests, devices, custom = {}, {}, {}
    for stage in stages:
        for key, value in stage.profile.requests.items():
            if key == 'accelerators':
                for item in value:
                    devices[item['type']] = devices.get(item['type'], 0) + item['count']
            elif key == 'custom':
                for name, item in value.items():
                    old = custom.setdefault(name, dict(unit=item['unit'], amount=0))
                    if old['unit'] != item['unit']:
                        raise DataflowError('INVALID_CONTRACT', 'Composition custom resource units disagree')
                    old['amount'] += item['amount']
            elif key == 'cpu_millis':
                requests[key] = max(requests.get(key, 0), value)
            elif key != 'memory_bytes':
                requests[key] = requests.get(key, 0) + value
    requests['memory_bytes'] = memory
    if devices:
        requests['accelerators'] = [dict(type=key, count=value) for key, value in sorted(devices.items())]
    if custom:
        requests['custom'] = custom
    if first.limits is not None and not _within_limits(requests, first.limits):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Physical composition exceeds original explicit resource limits')
    return ResourceProfile(requests=requests, limits=thaw_json(first.limits), requirements=thaw_json(first.requirements))


def composition_for_stages(graph, stages, *, bounds, constants_ref):
    """Prove one original ordered stage set and freeze its canonical identity."""
    from demiflow.execution.contracts.physical_composition import physical_composition_id, freeze_physical_composition
    stages = tuple(stages)
    if not stages or len({stage.stage_id for stage in stages}) != len(stages):
        raise DataflowError('INVALID_CONTRACT', 'Physical composition needs distinct original stages')
    if any(stage.work_buffer_bytes is None for stage in stages):
        raise DataflowError('INVALID_CONTRACT', 'Physical composition needs sealed original work windows')
    groups = resident_groups(graph, stages)
    fixed = physical_instance_overhead(graph, stages, bounds=bounds, constants_ref=constants_ref)
    windows = {stage.stage_id: stage.work_buffer_bytes for stage in stages}
    memory = sum(group['resident_bytes'] for group in groups) + fixed + max(windows.values())
    if memory > bounds.max_resident_bytes:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Physical composition exceeds original resident ceiling')
    profile = _profile(stages, memory)
    value = dict(schema='demiflow.physical_composition.v1', stage_ids=[stage.stage_id for stage in stages],
        required_profile=profile.to_dict(), resident_groups=groups, fixed_bytes=fixed, work_window_bytes=windows)
    value['composition_id'] = physical_composition_id(value, bounds=bounds)
    return freeze_physical_composition(value, bounds=bounds)


def seal_physical_compositions(graph, physical, *, hosts, source_domains):
    """Keep a proved singleton for every stage and eligible sequential reuse.

    A memory-connected cohort cannot share one sequential work window. The
    original solver rechecks singleton fixed costs, full cohorts, CPU/devices,
    storage and source-host access before any optional reuse is offered.
    """
    from demiflow.execution.contracts.dataflow import thaw_json, sealed_execution_ceilings
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from .dataflow_place import solve_residency, _prove_host_groups
    singles = [composition_for_stages(graph, (stage,), bounds=physical.bounds,
        constants_ref=physical.constants_ref) for stage in physical.stages]
    charged = tuple(replace(stage, resident_bytes=proof['required_profile']['requests']['memory_bytes'],
        profile=ResourceProfile(**thaw_json(proof['required_profile'])),
        work_buffer_bytes=proof['required_profile']['requests']['memory_bytes'] - stage.instance_resident_bytes)
        for stage, proof in zip(physical.stages, singles))
    # Fixed instance bytes do not borrow C, O, S, H, or an active work window.
    checked = solve_residency(charged, physical.exchanges, hosts=hosts, bounds=physical.bounds,
        max_active_workers=physical.policy.max_active_workers,
        max_cpu_millis=sealed_execution_ceilings(graph).get('cpu_millis'), source_domains=source_domains,
        chunk_policies=physical.chunk_policies, source_snapshots=physical.sources,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes,
        publication_reservation=PublicationReservation(graph, physical.stages, physical.bounds,
            declared=physical.residency.control_reserved_bytes,
            checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes))
    if checked.simultaneous_groups != physical.residency.simultaneous_groups:
        raise DataflowError('INVALID_CONTRACT', 'Composition changed original progress cohorts')
    compositions = {value['composition_id']: value for value in singles}
    # Adjacent singleton cohorts may run sequentially in one real instance.
    # The bounded search emits at most one alternative per adjacent pair.
    cohorts = physical.residency.simultaneous_groups
    stages = {stage.stage_id: stage for stage in physical.stages}
    for left, right in zip(cohorts, cohorts[1:]):
        if len(compositions) >= physical.bounds.max_nodes or len(left) != 1 or len(right) != 1:
            continue
        selected = (stages[left[0]], stages[right[0]])
        try:
            value = composition_for_stages(graph, selected, bounds=physical.bounds, constants_ref=physical.constants_ref)
            profile = ResourceProfile(**thaw_json(value['required_profile']))
            reservation = PublicationReservation(graph, physical.stages, physical.bounds,
                declared=physical.residency.control_reserved_bytes,
                checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
            reserved = max(reservation.reserved(left), reservation.reserved(right))
            if (profile.requests['memory_bytes'] + reserved
                    + physical.residency.checkpoint_workspace_bytes > physical.bounds.max_resident_bytes):
                continue
            # A placement witness is one physical instance, not a new logical
            # stage. Keep original StageSpecs and their partition/layout IDs.
            from types import SimpleNamespace
            proxy = SimpleNamespace(stage_id=selected[0].stage_id,
                occurrences=selected[0].occurrences + selected[1].occurrences,
                profile=profile, resident_bytes=profile.requests['memory_bytes'],
                partitions=selected[0].partitions[:1], replica_min=1, replica_target=1, replica_max=1)
            _prove_host_groups(((proxy,),), hosts=hosts, source_domains=source_domains)
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'UNSUPPORTED_CAPABILITY'):
                raise
            continue
        compositions[value['composition_id']] = value
    result = replace(physical, physical_compositions=compositions, plan_id='0' * 64)
    return replace(result, plan_id=compute_physical_digest(result))


def validate_physical_compositions(graph, physical):
    """Recompute every sealed composition against the same pure owner facts.

    Host binding remains08's runtime proof. This validates original costs and
    membership before seal/replay can authorize business, including a supplied
    composition map whose own digest is internally consistent but false.
    """
    values = physical.physical_compositions
    if not values:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'New execution requires its sealed physical compositions')
    stages = {stage.stage_id: stage for stage in physical.stages}
    for value in values.values():
        selected = tuple(stages[key] for key in value['stage_ids'])
        expected = composition_for_stages(graph, selected, bounds=physical.bounds,
                                          constants_ref=physical.constants_ref)
        if expected != value:
            raise DataflowError('FENCED', 'Physical composition differs from its original complete owner proofs')
        # A single physical executor opens one active work window. Never offer
        # that executor for multiple mandatory simultaneously-live stages.
        if any(len(set(value['stage_ids']).intersection(group)) > 1
               for group in physical.residency.simultaneous_groups):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Sequential composition joins mandatory live peers')

    # The compiler always retains one complete singleton witness per stage.
    # Recheck original simultaneous accounting without requiring current hosts
    # (08 authenticates their actual capacity at binding, including rounding).
    from .dataflow_place import _resident_replicas, _source_widths
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    singles = {value['stage_ids'][0]: value for value in values.values() if len(value['stage_ids']) == 1}
    if set(singles) != set(stages):
        raise DataflowError('INVALID_CONTRACT', 'Physical compositions lack original complete stage witnesses')
    members = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
    chunk_stages = {stage.stage_id for stage in physical.stages if members.intersection(stage.occurrences)}
    source_widths = _source_widths(physical.stages, physical.sources)
    reservation = PublicationReservation(graph, physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes,
        checkpoint_workspace_bytes=physical.residency.checkpoint_workspace_bytes)
    for ids in physical.residency.simultaneous_groups:
        group = tuple(stages[key] for key in ids)
        memory = sum(singles[stage.stage_id]['required_profile']['requests']['memory_bytes']
            * _resident_replicas(stage, group, chunk_stages=chunk_stages, source_widths=source_widths)
            for stage in group)
        if memory + reservation.reserved(ids) + physical.residency.checkpoint_workspace_bytes > physical.bounds.max_resident_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original physical compositions exceed total resident capacity')
