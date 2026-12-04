"""Place sealed resident groups using current completion and channel readiness facts."""
from __future__ import annotations

from types import MappingProxyType

from demiflow.execution.contracts.dataflow_errors import DataflowError


def whole_source_wave_widths(stages, sources):
    """Project finite source instance widths without changing logical work.

    Only a source-only stage with an original finite, seekable or durably
    spooled snapshot qualifies. Other stages retain their original residency
    requirements. Callers exclude chunk stages using the sealed mode; this
    passive query neither grants resources nor proves downstream progress.
    """
    from demiflow.execution.contracts.dataflow import SourceSnapshot, StageSpec

    if type(stages) is not tuple or type(sources) is not tuple:
        raise DataflowError('INVALID_CONTRACT', 'Source wave facts must be original tuples')
    if any(type(stage) is not StageSpec for stage in stages) or any(
            type(source) is not SourceSnapshot for source in sources):
        raise DataflowError('INVALID_CONTRACT', 'Source wave facts require sealed stage and source values')
    snapshots = {source.source_id: source for source in sources}
    if len(snapshots) != len(sources) or len({stage.stage_id for stage in stages}) != len(stages):
        raise DataflowError('INVALID_CONTRACT', 'Source wave facts repeat a stage or source identity')
    widths = {}
    for stage in stages:
        if len(stage.occurrences) != 1:
            continue
        source = snapshots.get(stage.occurrences[0])
        if source is None or not source.finite or source.replay not in ('seek', 'durable_spool'):
            continue
        if not stage.partitions or len(set(stage.partitions)) != len(stage.partitions):
            raise DataflowError('INVALID_CONTRACT', 'Source wave requires unique original logical partitions')
        widths[stage.stage_id] = min(len(stage.partitions), stage.replica_target)
    return MappingProxyType(widths)


def value_predecessors(physical):
    """Row stage prerequisites across job edges; jobs never become cut participants."""
    row_stages = {stage.stage_id for stage in physical.stages}
    jobs = {job.stage_id for job in physical.jobs}
    inputs = {}
    for edge in physical.value_edges:
        inputs.setdefault(edge.consumer, []).append(edge.producer)
    resolved = {}
    def row_producers(job, visiting):
        if job in visiting:
            raise DataflowError('INVALID_CONTRACT', 'cycle in physical model dependencies')
        if job not in resolved:
            result = set()
            for owner in inputs.get(job, ()):
                if owner in jobs:
                    result.update(row_producers(owner, visiting | {job}))
                elif owner in row_stages:
                    result.add(owner)
            resolved[job] = result
        return resolved[job]
    return {stage: set().union(*(row_producers(job, set()) for job in inputs[stage]))
            for stage in row_stages & inputs.keys()}

def exchange_stage_owners(physical):
    """Resolve every sealed endpoint, never infer ownership from its first member."""
    owners = {}
    stages = set()
    for stage in physical.stages:
        if stage.stage_id in stages:
            raise DataflowError('INVALID_CONTRACT', 'Residency repeats a sealed stage')
        stages.add(stage.stage_id)
        for partition in stage.partitions:
            if partition in owners:
                raise DataflowError('INVALID_CONTRACT', 'Residency partition has multiple owners')
            owners[partition] = stage.stage_id
    result = []
    for edge in physical.exchanges:
        endpoints = []
        for members in (edge.producer_partitions, edge.consumer_partitions):
            if not members or len(set(members)) != len(members) or any(p not in owners for p in members):
                raise DataflowError('INVALID_CONTRACT', 'Exchange has unknown or repeated residency endpoints')
            owned = {owners[p] for p in members}
            if len(owned) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Exchange endpoints cross sealed stage owners')
            endpoints.append(next(iter(owned)))
        if edge.chunk_domain_id is not None:
            policy = physical.chunk_policies.get(edge.chunk_domain_id)
            stage_nodes = {s.stage_id: set(s.occurrences) for s in physical.stages}
            if policy is None or any(not stage_nodes[sid] <= set(policy.occurrences) for sid in endpoints):
                raise DataflowError('INVALID_CONTRACT', 'Exchange is outside its sealed chunk domain')
        result.append((edge, *endpoints))
    return tuple(result)

def finite_phases(physical, *, split_durable=False):
    stages = {s.stage_id: s for s in physical.stages}
    edges = exchange_stage_owners(physical)
    parent = {sid: sid for sid in stages}
    def find(sid):
        while parent[sid] != sid:
            sid = parent[sid]
        return sid
    for edge, producer, consumer in edges:
        if edge.mode == 'memory_incremental' or not split_durable and edge.mode != 'finite_sealed':
            parent[find(producer)] = find(consumer)
    groups = {}
    for sid in stages:
        groups.setdefault(find(sid), []).append(sid)
    dependencies = {key: set() for key in groups}
    for edge, producer, consumer in edges:
        a, b = find(producer), find(consumer)
        if a != b:
            dependencies[b].add(a)
    for consumer, producers in value_predecessors(physical).items():
        dependencies[find(consumer)].update(find(p) for p in producers)
    result = []
    while dependencies:
        ready = next((key for key, deps in dependencies.items() if not deps), None)
        if ready is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'streaming residency groups require cyclic simultaneous placement')
        result.append(tuple(groups[ready]))
        del dependencies[ready]
        for deps in dependencies.values():
            deps.discard(ready)
    return tuple(result)

def pack_finite_phases(physical, *, fits, prior=None):
    """Admit independent ready cohorts together under the existing envelope.

    Cohorts/ports come only from the sealed physical plan. This is placement of
    that plan, not a new graph or persistent authority. On recovery, keep the
    original unfinished active cohort exactly; completed workers never restart.
    """
    groups = list(finite_phases(physical))
    edges = exchange_stage_owners(physical)
    dependencies = {s.stage_id: set() for s in physical.stages}
    for edge, producer, consumer in edges:
        if producer != consumer:
            dependencies[consumer].add(producer)
    model_dependencies = value_predecessors(physical)
    for consumer, producers in model_dependencies.items():
        dependencies[consumer].update(producers)
    completed = set(prior['completed_stages']) if prior is not None else set()
    active = tuple(prior['active_stages']) if prior is not None else ()
    if prior is not None and prior['phase_complete']:
        completed.update(active)
        active = ()
    result = []
    accounted = set(completed) | set(active)
    for group in groups:
        overlap = set(group) & accounted
        if overlap and overlap != set(group):
            raise DataflowError('CORRUPT_ARTIFACT', 'history splits an inseparable resident cohort')
    groups = [group for group in groups if not set(group) <= accounted]
    if active:
        if any(dependencies[s] - set(active) - completed for s in active) or not fits(active):
            raise DataflowError('RESOURCE_INFEASIBLE', 'original active cohort cannot resume within admitted capacity')
        result.append(active)
        completed.update(active)
    while groups:
        ready = [g for g in groups if all(not dependencies[s] - set(g) - completed for s in g)]
        if not ready:
            raise DataflowError('RESOURCE_INFEASIBLE', 'finite placement has no ready cohort')
        selected = ()
        for group in ready:
            if selected and (model_dependencies.keys() & set(group) or model_dependencies.keys() & set(selected)):
                continue
            if fits(selected + group):
                selected += group
        if not selected:
            raise DataflowError('RESOURCE_INFEASIBLE', 'ready cohort exceeds admitted host or resident capacity')
        result.append(selected)
        completed.update(selected)
        groups = [g for g in groups if not set(g) <= completed]
    return tuple(result)

def partition_phases(physical):
    """Cycle isolated stage partitions; memory peers remain one live cohort."""
    stages = {s.stage_id: s for s in physical.stages}
    result = []
    for group in finite_phases(physical, split_durable=True):
        members = tuple(p for sid in group for p in stages[sid].partitions)
        if len(group) == 1:
            width = stages[group[0]].replica_target
            result.extend((group, members[i:i + width]) for i in range(0, len(members), width))
        else:
            result.append((group, members))
    return tuple(result)


def choose_durable_phase(physical, groups, partition_groups, *, completed, value_inputs,
                         sources, finite_seals, edge_eoi, waiting_for):
    # Finish original finite prerequisites before starting an independent live
    # input. Otherwise a live callback can occupy the only resident slot while
    # its downstream operator is still waiting for that finite input.
    required = {p for edge in physical.exchanges
                if edge.mode == 'finite_sealed' and edge.channel_id not in finite_seals
                and not set(edge.consumer_partitions) <= completed
                for p in edge.producer_partitions}
    while True:
        expanded = required | {p for edge in physical.exchanges
            if set(edge.consumer_partitions) & required for p in edge.producer_partitions}
        expanded.update(p for index, stages in enumerate(groups)
            if set(partition_groups[index]) & required
            for stage in stages for p in value_inputs.get(stage, ()))
        if expanded == required:
            break
        required = expanded
    # Within each dependency class a ready consumer runs before another source
    # window. All readiness facts still belong to the original channel/cut.
    for prerequisites in (True, False):
        candidates = [index for index in range(len(groups))
            if bool(set(partition_groups[index]) & required) == prerequisites]
        for index in reversed(candidates):
            group = set(partition_groups[index])
            if any(value_inputs.get(s, set()) - completed for s in groups[index]):
                continue
            if group <= completed:
                continue
            # A cohort can contain already completed siblings. They will not
            # be assigned again; their old finite seal or stopped input cannot
            # make its remaining consumer ready. Inspect only actual unfinished
            # work, including inputs from those now-retired siblings.
            unfinished = group - completed
            inputs = [edge for edge in physical.exchanges
                      if set(edge.consumer_partitions) & unfinished
                      and not set(edge.producer_partitions) <= unfinished]
            if any(edge.mode == 'finite_sealed' and edge.channel_id not in finite_seals for edge in inputs):
                continue
            pending = waiting_for(unfinished)
            eof = bool(inputs) and all(edge.mode == 'finite_sealed' or
                    all((edge.edge_id, p) in edge_eoi for p in edge.producer_partitions) for edge in inputs)
            if pending or eof:
                return index
        for index in candidates:
            if set(partition_groups[index]) <= completed:
                continue
            if any(value_inputs.get(s, set()) - completed for s in groups[index]):
                continue
            if any(set(s.occurrences) & sources for s in physical.stages if s.stage_id in groups[index]):
                return index
    raise DataflowError('RESOURCE_INFEASIBLE', 'no runnable parked stage has input or an authenticated EOI')
