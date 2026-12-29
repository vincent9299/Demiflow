"""Physical placement and resource feasibility (lane P, C03).

The single admission point for physical resource feasibility: CPU/GPU/API/IO
roles are scheduled independently, replicas stay bounded, and a plan is only
emitted when work, control and the minimal consumer set can all run inside the
admitted budgets. ``resources/contracts.py`` is byte-frozen and only consumed.
"""
from __future__ import annotations

from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD
from demiflow.execution.compiler_support.capabilities import compilation_proofs as _compilation_proofs

import json
import logging
from dataclasses import dataclass, replace
from typing import Mapping

from demiflow.execution.contracts.dataflow import (
    ArtifactRef,
    Bounds,
    ChunkPolicy,
    CapabilityReport,
    DataflowGraph,
    ExchangeSpec,
    FiniteScope,
    HostDescriptor,
    PhysicalDataflow,
    ResidencyPlan,
    RuntimePolicy,
    SourceSnapshot,
    SourceSplit,
    StageSpec,
)
from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.resources.contracts import ResourceProfile
from .dataflow_policy import gpu_count
from .dataflow_chunks import plan_chunk_work

_LOG = logging.getLogger('demiflow.planning.memory')
_RECOVERY_STRENGTH = {"attempt_only": 0, "delivery_only": 1, "final_commit": 2, "checkpoint": 3}
_RECOVERY_NAME = {value: key for key, value in _RECOVERY_STRENGTH.items()}
_MEMORY_MODE = "memory_incremental"
_DURABLE_MODES = frozenset({"durable_incremental", "finite_sealed"})
_COMPLETE_INPUT_MEMORY_REASON = 'complete_input_residency;'


def _error(code: str, message: str, **context: object) -> DataflowError:
    # Managed runs persist the exception message. Include the same measured
    # quantities as the SDK diagnostic without serializing arbitrary context.
    if 'required' in context and 'available' in context and 'resource' in context:
        detail = f"{context['resource']} required={context['required']}, available={context['available']}"
        stage = context.get('group_first_stage', context.get('stage_id'))
        if stage is not None:
            detail += f", stage={stage}"
        if 'group_size' in context:
            detail += f", stages={context['group_size']}"
        message = f"{message} ({detail})"
    return DataflowError(code, message, context=context)


def _node_map(graph: DataflowGraph) -> dict[str, object]:
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if len(nodes) != len(graph.nodes):
        raise _error("INVALID_CONTRACT", "duplicate occurrence in graph")
    return nodes


def _validate_execution_terminals(graph):
    from .dataflow_registry import terminal_registry
    nodes = _node_map(graph)
    if not graph.terminals or len(set(graph.terminals)) != len(graph.terminals):
        raise _error('INVALID_CONTRACT', 'An execution graph requires unique executable terminals')
    for occurrence in graph.terminals:
        node = nodes.get(occurrence)
        if node is None or node.kind != 'terminal' or node.kernel.kind not in terminal_registry():
            raise _error('INVALID_CONTRACT', 'An executable terminal must be a declared consumption action')


def _adjacency(graph: DataflowGraph):
    consumers: dict[str, list] = {node.occurrence_id: [] for node in graph.nodes}
    producers: dict[str, list] = {node.occurrence_id: [] for node in graph.nodes}
    indegree = {node.occurrence_id: 0 for node in graph.nodes}
    for edge in graph.edges:
        if edge.producer not in consumers or edge.consumer not in producers:
            raise _error("INVALID_CONTRACT", "edge references an unknown occurrence", edge_id=edge.edge_id)
        consumers[edge.producer].append(edge)
        producers[edge.consumer].append(edge)
        indegree[edge.consumer] += 1
    return consumers, producers, indegree


def _topo_order(graph: DataflowGraph) -> list[str]:
    _, _, indegree = _adjacency(graph)
    order_index = {node.occurrence_id: i for i, node in enumerate(graph.nodes)}
    ready = sorted((occ for occ, deg in indegree.items() if deg == 0), key=order_index.__getitem__)
    consumers, _, _ = _adjacency(graph)
    result: list[str] = []
    while ready:
        occ = ready.pop(0)
        result.append(occ)
        newly = []
        for edge in consumers[occ]:
            indegree[edge.consumer] -= 1
            if indegree[edge.consumer] == 0:
                newly.append(edge.consumer)
        if newly:
            ready = sorted(ready + newly, key=order_index.__getitem__)
    if len(result) != len(graph.nodes):
        raise _error("INVALID_CONTRACT", "graph contains a cycle")
    return result


def _isolation_tokens(profile: ResourceProfile) -> tuple[str, ...]:
    # Keep one compiler-local facade for all host and slack checks; the
    # resource contract owns interpretation and INVALID_SPEC propagation.
    from demiflow.resources.contracts import required_isolation
    return required_isolation(profile)



def _host_profile_capable(profile, host):
    """Consume 08's proved browser declaration beside original isolation."""
    required = (profile.requirements or {}).get('browser_network')
    if required is not None and required != 'isolated_http_v1':
        raise _error('UNSUPPORTED_CAPABILITY', 'Unknown sealed browser network requirement')
    return (set(_isolation_tokens(profile)) <= set(host.isolation_capabilities)
            and (required is None or getattr(host, 'browser_network', None) == required))


def _partition_ids(stage_id: str, count: int) -> tuple[str, ...]:
    # Native K3/K4 identifiers exclude ':'; the physical plan must be usable
    # by both frozen protocols without rewriting its partition identities.
    return tuple(f"{stage_id}-p{index}" for index in range(count))


def _kernel_refs(node) -> tuple[ArtifactRef, ...]:
    refs = []
    for ref in (node.kernel.implementation_ref, node.program_ref):
        if ref is not None and ref not in refs:
            refs.append(ref)
    return tuple(refs)


def _is_multi_input(node) -> bool:
    return len(node.kernel.inputs) > 1


def _independent_row_work(node):
    kernel = node.kernel
    facts = kernel.configuration.get('execution_contract')
    return (facts is not None and facts['row_local'] and facts['batch_membership'] == 'row'
            and facts['state_ownership'] == 'none' and facts['instance_scope'] in ('work', 'instance')
            and all(port['kind'] == 'unknown' for port in facts['input_distribution'].values())
            and not kernel.configuration['ordered_output']
            and kernel.effect in ('pure', 'replayable_external'))


def _movable_work(node):
    """Expensive registered row kernels whose result is independent of target."""
    from demiflow.execution.contracts.dataflow_kinds import FIXED_LOOKUP_ADAPTER, binding_adapter_for
    kernel = node.kernel
    config = kernel.configuration
    return (kernel.kind == 'MapOp' and config.get('binding_adapter')
            == binding_adapter_for(kernel.kind, FIXED_LOOKUP_ADAPTER))


def _adaptive_input(graph, *, fields=False, projection=False):
    """Only an unordered, exact row operation ending in a discard/count run.

    Neither pure Python declarations nor replayable requests prove that a
    change of partition preserves the original invocation identity.
    """
    if (graph.jobs or graph.value_edges or len(graph.sources) != 1 or len(graph.terminals) != 1
            or len(graph.edges) != len(graph.nodes) - 1):
        return None
    nodes = _node_map(graph)
    inputs = {edge.consumer: edge for edge in graph.edges}
    if len(inputs) != len(graph.edges) or len({e.producer for e in graph.edges}) != len(inputs):
        return None
    terminal = next((n for n in graph.nodes if n.kernel.kind == 'run'), None)
    if terminal is None or terminal.occurrence_id not in inputs:
        return None
    node = nodes[inputs[terminal.occurrence_id].producer]
    if projection:
        if len(graph.nodes) != 4:
            return None
        # Retain the exact original producer. Only change the existing
        # unkeyed fan-out into a final field adapter.
        from .dataflow_fusion import _FIELD_OPS, _local_member
        before = inputs.get(node.occurrence_id)
        if (before is None or node.kernel.kind not in _FIELD_OPS or not _local_member(node)
                or _routing(node, before.input_port) != ('forward', ())):
            return None
        producer = nodes[before.producer].kernel
        if (producer.kind != 'MapOp' or not producer.configuration.get('streaming_map')
                or producer.configuration.get('task_group') or producer.configuration.get('thread_attempt')
                or producer.configuration.get('concurrency_group') or producer.configuration.get('node_concurrency')):
            return None
    elif fields:
        from .dataflow_fusion import _FIELD_OPS, _local_member
        seen = set()
        while node.kernel.kind in _FIELD_OPS:
            occ = node.occurrence_id
            if occ in seen or occ not in inputs or not _local_member(node):
                return None
            seen.add(occ)
            node = nodes[inputs[occ].producer]
    if (not projection and not _movable_work(node)) or not _independent_row_work(node):
        return None
    config = node.kernel.configuration
    facts = config['execution_contract']
    if (node.kernel.state != 'none' or node.kernel.effect != 'pure'
            or facts.get('replay_equivalence') != 'exact' or facts.get('instance_scope') != 'work'
            or facts.get('output_cardinality') != 'one' or config.get('thread_attempt')
            or any(n.kernel.configuration.get('graph_route') or n.kernel.configuration.get('ordered_output')
                   or n.kernel.configuration.get('shared_actor') or n.kernel.state != 'none'
                   or n.kernel.effect != 'pure' or n.kernel.kind == 'LimitOp'
                   or n.kernel.configuration.get('execution_contract', {}).get('batch_membership') == 'fixed'
                   or any(p.ordering != 'none' or p.requirement != 'incremental' for p in n.kernel.inputs)
                   for n in graph.nodes)):
        return None
    return inputs.get(node.occurrence_id)


def _adaptive_receivers(graph, edge):
    # _adaptive_input has proved a unique, incremental chain ending in run.
    outputs = {e.producer: e for e in graph.edges}
    receiver = edge.consumer
    members = set()
    while receiver in outputs:
        if receiver in members:
            raise _error('INVALID_CONTRACT', 'Cyclic adaptive chain')
        members.add(receiver)
        receiver = outputs[receiver].consumer
    return members


def _valid_adaptive_layout(graph, stages, exchanges, residency):
    routes = [e for e in exchanges if e.routing == 'adaptive']
    if not routes:
        return True
    edge = _adaptive_input(graph, fields=True)
    if edge is None:
        edge = _adaptive_input(graph, projection=True)
        if edge is None or len(routes[0].producer_partitions) != 1:
            return False
    if len(routes) != 1 or edge.edge_id != routes[0].edge_id:
        return False
    spec = routes[0]
    owners = _stage_of_occurrence(stages)
    width = len(spec.consumer_partitions)
    if (edge.consumer not in owners or edge.producer not in owners
            or spec.mode != _MEMORY_MODE or spec.keys or width < 2
            or owners[edge.consumer].occurrences != (edge.consumer,)
            or owners[edge.consumer].partitions != spec.consumer_partitions
            or owners[edge.producer].partitions != spec.producer_partitions):
        return False
    members = _adaptive_receivers(graph, edge)
    if any(o not in owners or owners[o].replica_target != width or len(owners[o].partitions) != width for o in members):
        return False
    group = {owners[o].stage_id for o in members}
    if not any(group.issubset(ids) for ids in residency.simultaneous_groups):
        return False
    channels = {e.edge_id: e for e in exchanges}
    return all(e.edge_id in channels and channels[e.edge_id].routing == 'forward' and channels[e.edge_id].mode == _MEMORY_MODE
               and not channels[e.edge_id].keys for e in graph.edges
               if e.producer in members and e.consumer in members)


def _partitioned_key_work(node):
    """Independent keyed owners require the same explicit hash contract on every input.

    A partition or key state label alone is not proof: unknown input placement,
    global order and a shared semantic lifetime all keep a single owner.
    """
    facts = node.kernel.configuration.get('execution_contract', {})
    requirements = tuple(facts.get('input_distribution', {}).values())
    return (bool(requirements) and all(port['kind'] == 'hash' for port in requirements)
            and len({(port['key_encoding_version'], port['partition_function'], len(port['keys']))
                     for port in requirements}) == 1
            and facts.get('state_ownership') in ('none', 'partition', 'key')
            and facts.get('instance_scope') == 'work'
            and not node.kernel.configuration.get('ordered_output', False)
            and node.kernel.effect == 'pure')


def _replica_bounds(node, partitions: int, policy: RuntimePolicy) -> tuple[int, int, int]:
    kernel = node.kernel
    independent = node.kind != 'source' and _independent_row_work(node)
    if node.kind != 'source':
        if not (independent or _partitioned_key_work(node)):
            return 1, 1, 1
    elif kernel.state != 'none' or kernel.effect != 'pure' or _is_multi_input(node):
        return 1, 1, 1
    ceiling = max(1, min(policy.max_replicas, policy.max_active_workers or policy.max_replicas))
    if not independent:
        ceiling = min(partitions, ceiling)
    # Independent row work can later admit several chunks of one partition.
    # This is only a candidate ceiling. Whole work starts at most P instances;
    # its final binding below removes the unused chunk ceiling.
    return 1, min(partitions, ceiling), ceiling


def partition_stages(
    graph: DataflowGraph,
    *,
    policy: RuntimePolicy,
    bounds: Bounds,
    adaptive_input=None,
    adaptive_width=None,
) -> tuple[StageSpec, ...]:
    nodes = _node_map(graph)
    partitions = max(1, min(policy.default_partitions, bounds.max_partitions))
    receivers = _adaptive_receivers(graph, adaptive_input) if adaptive_input else ()
    stages = []
    for occ in _topo_order(graph):
        node = nodes[occ]
        kernel = node.kernel
        stage_id = "stage-" + occ
        count = partitions if (node.kind == 'source' or _independent_row_work(node)
                               or _partitioned_key_work(node)) else 1
        if occ in receivers:
            count = min(count, policy.max_replicas, policy.max_active_workers or count, adaptive_width or count)
        elif _movable_work(node):
            count = 1
        # A sealed thread_attempt borrows the authenticated driver's live
        # declaration, not a second independent resident state owner. Keep the
        # original profile (including its function image allowance), input,
        # output and snapshot budgets; only the extra residency floor is zero.
        # Staging sets the marker. execution='thread' alone cannot authorize
        # this: an explicitly process-hosted map still owns its state copy.
        state_bytes = (bounds.max_state_bytes if kernel.state != "none"
                       and not kernel.configuration.get('thread_attempt') else 0)
        # Per-replica working set: one input batch, the declared output bound
        # and any state ceiling co-reside inside the provisioned worker.
        resident = bounds.max_batch_bytes + kernel.output_bound_bytes + state_bytes
        # A selected one-row worker may carry a measured codec workspace
        # below the full pair of maximum business rows.
        if 'codec_min_bytes' in kernel.configuration and kernel.state == 'none':
            resident = min(resident, kernel.profile.requests['memory_bytes'])
        from demiflow.execution.contracts.dataflow import REF_CARRIER
        from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
        memory = kernel.configuration.get('terminal_memory', {})
        if ((node.kind == 'terminal' or kernel.kind == 'WriteOp')
                and kernel.configuration.get('input_carrier') == REF_CARRIER
                or node.kind == 'terminal' and memory.get('schema') == TERMINAL_WORKSPACE):
            resident = kernel.profile.requests['memory_bytes']
        if kernel.kind == 'AggregateOp':
            resident = kernel.profile.requests['memory_bytes']
        if kernel.kind == 'reduce':
            from demiflow.execution.contracts.relational_region import reducer_resident_bytes as resident_bytes
            from demiflow.execution.contracts.relational_region import reducer_contract as contract
            reducer_memory = contract(kernel)
            if reducer_memory is not None:
                resident = resident_bytes(reducer_memory,bounds)
                if 'codec_min_bytes' in kernel.configuration:
                    # A layout tried with the measured floor holds that floor.
                    resident = min(resident, kernel.profile.requests['memory_bytes'])
                state_bytes = bounds.max_state_bytes
        replica_min, replica_target, replica_max = _replica_bounds(node, count, policy)

        profile = service_profile(kernel, policy=policy, bounds=bounds)
        # Task-scoped opaque declarations are reloaded synchronously once per
        # worker. The sealed payload size accounts its decode buffer; Python
        # object heap is not inferred from a pickle's length.
        startup = kernel.configuration.get('task_load_bytes', 0)
        measured_state = (kernel.state != 'none' and 'task_batch_rows' in kernel.configuration
            and kernel.uses_measured_workspace(bounds)
            and not kernel.configuration.get('shared_actor'))
        if measured_state:
            # The private reload and the measured state/payload use one grant.
            # Keep the decoder's known peak aside from the working allowance.
            resident = profile.requests['memory_bytes']
            if resident <= startup:
                raise _error('RESOURCE_INFEASIBLE', 'private task load exhausts its worker memory',
                             stage_id=stage_id, resource='memory_bytes', required=startup, available=resident)
            state_bytes = min(state_bytes, resident - startup)
        elif startup:
            fixed = kernel.configuration.get('fixed_worker_min_bytes')
            resident = max(resident, fixed or 0) + startup
            if fixed is not None:
                granted = profile.requests['memory_bytes']
                if resident > granted:
                    raise _error('RESOURCE_INFEASIBLE', 'private task load exceeds its declared worker memory',
                                 stage_id=stage_id, resource='memory_bytes', required=resident, available=granted)
            else:
                profile = replace(profile, requests={**profile.requests,
                    'memory_bytes': profile.requests['memory_bytes'] + startup})
        stages.append(StageSpec(
            stage_id=stage_id,
            occurrences=(occ,),
            partitions=_partition_ids(stage_id, count),
            profile=profile,
            replica_min=replica_min,
            replica_target=replica_target,
            replica_max=replica_max,
            resident_bytes=resident,
            output_bytes=kernel.output_bound_bytes,
            state_bytes=state_bytes,
            kernel_refs=_kernel_refs(node),
        ))
    return tuple(stages)


def _stage_of_occurrence(stages: tuple[StageSpec, ...]) -> dict[str, StageSpec]:
    owner: dict[str, StageSpec] = {}
    for stage in stages:
        for occ in stage.occurrences:
            if occ in owner:
                raise _error("INVALID_CONTRACT", "occurrence has two stage owners", occurrence_id=occ)
            owner[occ] = stage
    return owner


def _fusible(a: StageSpec, b: StageSpec, node_a, node_b) -> bool:
    if len(a.occurrences) != 1 or len(b.occurrences) != 1:
        return False
    if len(a.partitions) != len(b.partitions):
        return False
    if a.profile != b.profile:
        return False
    for node in (node_a, node_b):
        kernel = node.kernel
        if kernel.effect != "pure" or kernel.state != "none" or not kernel.mergeable:
            return False
        facts = kernel.configuration.get('execution_contract', {})
        if (not _independent_row_work(node) or facts.get('instance_scope') != 'work'
                or any(port.requirement != 'incremental' or port.ordering != 'none'
                       for port in kernel.inputs)):
            return False
        if node.kind in {"source", "terminal"} or _is_multi_input(node):
            return False
    return True


def select_fusion_groups(
    graph: DataflowGraph,
    stages: tuple[StageSpec, ...],
    *,
    policy: RuntimePolicy,
    hosts=None,
    source_domains=None,
) -> tuple[StageSpec, ...]:
    if not policy.fusion:
        return stages
    nodes = _node_map(graph)
    owner = _stage_of_occurrence(stages)
    consumers, producers, _ = _adjacency(graph)
    stage_order = {stage.stage_id: i for i, stage in enumerate(stages)}

    def single_linear_edge(stage: StageSpec) -> object | None:
        occ = stage.occurrences[0]
        out_edges = consumers[occ]
        if len(out_edges) != 1:
            return None
        edge = out_edges[0]
        downstream = owner[edge.consumer]
        if len(producers[edge.consumer]) != 1:
            return None
        return downstream

    merged: dict[str, StageSpec] = {}
    consumed: set[str] = set()
    for stage in stages:
        if stage.stage_id in consumed:
            continue
        group = [stage]
        consumed.add(stage.stage_id)
        current = stage
        while True:
            downstream = single_linear_edge(current)
            if downstream is None or downstream.stage_id in consumed:
                break
            tail_node = nodes[current.occurrences[-1]]
            head_node = nodes[downstream.occurrences[0]]
            if not _fusible(current, downstream, tail_node, head_node):
                break
            # Cumulative co-residency must still fit one provisioned replica;
            # two full-budget stages may not be fused into a double allowance.
            ceiling = current.profile.requests["memory_bytes"]
            combined = sum(item.resident_bytes for item in group) + downstream.resident_bytes
            if combined > ceiling:
                break
            if hosts is not None and not any(
                    combined <= host.logical_resources.get('memory_bytes', 0)
                    and current.profile.requests['cpu_millis'] <= host.logical_resources.get(
                        'cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
                    and _host_profile_capable(current.profile, host)
                    for host in _source_hosts(hosts,
                        (occ for item in (*group, downstream) for occ in item.occurrences), source_domains)):
                break
            group.append(downstream)
            consumed.add(downstream.stage_id)
            current = downstream
        if len(group) == 1:
            merged[stage.stage_id] = stage
            continue
        head = group[0]
        occurrences = tuple(occ for item in group for occ in item.occurrences)
        fused_id = "stage-" + occurrences[0]
        refs: list[ArtifactRef] = []
        for item in group:
            for ref in item.kernel_refs:
                if ref not in refs:
                    refs.append(ref)
        replica_min, replica_target, replica_max = _replica_bounds(
            nodes[occurrences[0]], len(head.partitions), policy
        )
        merged[fused_id] = StageSpec(
            stage_id=fused_id,
            occurrences=occurrences,
            partitions=head.partitions,
            profile=head.profile,
            replica_min=replica_min,
            replica_target=replica_target,
            replica_max=replica_max,
            resident_bytes=sum(item.resident_bytes for item in group),
            output_bytes=sum(item.output_bytes for item in group),
            state_bytes=sum(item.state_bytes for item in group),
            kernel_refs=tuple(refs),
        )
    return tuple(sorted(merged.values(), key=lambda s: stage_order[s.stage_id]))


def _input_port(node, port_name: str):
    for port in node.kernel.inputs:
        if port.name == port_name:
            return port
    return None


def _routing(node, input_port="main"):
    kind = node.kernel.kind
    config = node.kernel.configuration
    requirement = config.get('execution_contract', {}).get('input_distribution', {}).get(input_port)
    if requirement is not None:
        if requirement['kind'] == 'range':
            raise _error('UNSUPPORTED_CAPABILITY', 'Range partition execution is not implemented')
        if requirement['kind'] == 'hash':
            return 'hash', tuple(requirement['keys'])
        if requirement['kind'] == 'round_robin':
            return 'rebalance', ()
        if requirement['kind'] == 'single':
            return 'forward', ()
    if kind == "broadcast":
        return "broadcast", ()
    if kind in {"join", "reduce", "groups", "repartition", "repartition_hash"}:
        keys = (config.get("right_on") if kind == "join" and input_port == "right" else None)
        keys = keys or config.get("on") or config.get("keys")
        if not keys:
            raise _error("INVALID_CONTRACT", "hash exchange requires the declared business keys")
        return "hash", tuple(str(key) for key in keys)
    if kind in {"random_shuffle", "rebalance", "repartition_rebalance"}:
        return "rebalance", ()
    return "forward", ()


def _full_map_input(graph):
    # A linear all-rows demand, not just a 'run' action. Preserve the
    # original prefetch contract for limits, branches and native calls.
    if (graph.jobs or graph.value_edges or len(graph.sources) != 1
            or len(graph.edges) != len(graph.nodes) - 1
            or len({e.producer for e in graph.edges}) != len(graph.edges)
            or len({e.consumer for e in graph.edges}) != len(graph.edges)):
        return None
    for node in graph.nodes:
        k = node.kernel
        c = k.configuration
        if (k.kind not in ('materialized', 'range', 'MapOp', 'SelectColumnsOp',
                           'RenameColumnsOp', 'WriteOp', 'run')
                or (node.kind == 'terminal' and k.kind != 'run')
                or c.get('graph_route') or c.get('task_batch_rows')
                or (c.get('ordered_output') and k.kind != 'WriteOp')
                or c.get('write_selection') or c.get('output_ref')
                or (k.kind != 'WriteOp' and k.effect != 'pure')):
            return None
        if k.kind == 'MapOp' and (not c.get('streaming_map') or c.get('execution') != 'inline'
                or c.get('concurrency') != 1 or c.get('queue_depth', 1) is not None
                or c.get('shared_actor') or c.get('thread_attempt') or k.state != 'none'
                or any(p.ordering != 'none' or p.requirement != 'incremental' for p in k.inputs)):
            return None
    first = next((e for e in graph.edges if e.producer in graph.sources), None)
    return first if first and _node_map(graph)[first.consumer].kernel.kind == 'MapOp' else None


def plan_exchanges(
    graph: DataflowGraph,
    stages: tuple[StageSpec, ...],
    *,
    policy: RuntimePolicy,
    bounds: Bounds,
    exchange_overrides: tuple[ExchangeSpec, ...] | None = None,
    seal_windows: bool = True,
    adaptive_input=None,
    full_map_input=None,
) -> tuple[tuple[StageSpec, ...], tuple[ExchangeSpec, ...]]:
    from .dataflow_distribution import bind_layouts
    if exchange_overrides is not None:
        if (len(exchange_overrides) != len(graph.edges)
                or {edge.edge_id for edge in exchange_overrides} != {edge.edge_id for edge in graph.edges}):
            raise _error('INVALID_CONTRACT', 'Exchange override must cover every original edge once')
        return bind_layouts(graph, stages, _share_exchange_storage(exchange_overrides, bounds),
                            seal_windows=seal_windows)
    nodes = _node_map(graph)
    owner = _stage_of_occurrence(stages)
    credit_rows = max(1, min(256, bounds.max_pending_events))
    credit_bytes = max(1, min(bounds.max_resident_bytes, bounds.max_batch_bytes * 4))
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    ceilings = sealed_execution_ceilings(graph)
    credit_rows = min(credit_rows, ceilings.get('inflight_rows', credit_rows))
    credit_bytes = min(credit_bytes, ceilings.get('inflight_bytes', credit_bytes))
    exchanges = []
    for edge in graph.edges:
        producer_stage = owner[edge.producer]
        consumer_stage = owner[edge.consumer]
        consumer_node = nodes[edge.consumer]
        port = _input_port(consumer_node, edge.input_port)
        if port is None:
            raise _error("INVALID_CONTRACT", "edge targets an unknown input port", edge_id=edge.edge_id)
        # Keep a complete finite seed while fit dependencies are unresolved.
        # relax_model_exchanges later proves model readiness independently
        # from row delivery on the complete stage/job graph.
        model_boundary = (consumer_node.kernel.configuration.get("predict_step") is not None
                          or nodes[edge.producer].kernel.configuration.get("predict_step") is not None)
        if port.requirement == "finite_complete" or model_boundary:
            mode = "finite_sealed"
        elif policy.durability == "durable":
            mode = "durable_incremental"
        else:
            mode = _MEMORY_MODE
        edge_credit_rows = credit_rows
        if mode == _MEMORY_MODE and producer_stage.stage_id != consumer_stage.stage_id:
            # Plain tasks declare their input batch size. Bound live transport
            # prefetch by it so early-close need not drain a generic 64/256-row
            # window first. Finite scopes still spool their complete input;
            # task boundaries and historical sealed admission remain unchanged.
            # A durable window owns disk-backed references, not the consumer's
            # in-memory task queue. It must fit one bounded producer invocation
            # while that consumer is absent; its bytes and pending deliveries
            # remain charged by the original store/channel authorities.
            task_rows = [nodes[occ].kernel.configuration['task_batch_rows']
                         for occ in consumer_stage.occurrences
                         if nodes[occ].kernel.configuration.get('task_batch_rows')]
            edge_credit_rows = min([credit_rows, *task_rows])
            config = consumer_node.kernel.configuration
            if config.get('streaming_map') or 'concurrency' in config:
                # The receiving worker owns its active calls separately. The
                # cross-worker window is the declared input queue, not a second
                # generic 256-row prefetch allowance ahead of that queue.
                # Native consumers declare the same concurrency contract;
                # their admitted external work must also drain on early close.
                depth = config.get('queue_depth') or config.get('concurrency', 1)
                if (edge == full_map_input and not task_rows
                        and _routing(consumer_node, edge.input_port) == ('forward', ())):
                    # Total across all writers to one target. The byte window,
                    # native backing grants and operator workspace still bind
                    # independently. Keep the single-row floor for wide rows.
                    producers = (1 if len(producer_stage.partitions) == len(consumer_stage.partitions)
                                 else len(producer_stage.partitions))
                    rows = min(16, bounds.max_pending_events,
                               min(credit_bytes, bounds.max_batch_bytes) // bounds.max_row_bytes)
                    depth = max(depth, rows // producers)
                edge_credit_rows = min(edge_credit_rows, depth)
        routing, keys = _routing(consumer_node, edge.input_port)
        if adaptive_input == edge:
            if (routing != 'forward' or keys or mode != _MEMORY_MODE
                    or len(consumer_stage.partitions) < 2 or len(consumer_stage.occurrences) != 1):
                raise _error('RESOURCE_INFEASIBLE', 'Adaptive input needs independent resident receivers')
            routing = 'adaptive'
            if _movable_work(consumer_node):
                depth = config.get('queue_depth') or config.get('concurrency') or 1
                edge_credit_rows = min(edge_credit_rows, max(1, depth // len(producer_stage.partitions)))
        if routing == "forward" and len(producer_stage.partitions) != len(consumer_stage.partitions):
            routing = "rebalance"
        scope_id = "scope-" + edge.edge_id if mode == "finite_sealed" else None
        # A finite input keeps its complete bounded spool, independently of
        # the live transport window. The common splitter below assigns shares
        # of the original run disk ceiling; the store still charges all actual
        # staging/native/output bytes against that one authority.
        storage_bytes = (0 if mode == _MEMORY_MODE else bounds.max_spill_bytes
                         if mode == 'finite_sealed' else min(bounds.max_spill_bytes, credit_bytes * 8))
        exchanges.append(ExchangeSpec(
            channel_id="chan-" + edge.edge_id,
            edge_id=edge.edge_id,
            producer_partitions=producer_stage.partitions,
            consumer_partitions=consumer_stage.partitions,
            mode=mode,
            routing=routing,
            keys=keys,
            scope_id=scope_id,
            route_epoch=0,
            credit_rows=edge_credit_rows,
            credit_bytes=credit_bytes,
            storage_bytes=storage_bytes,
            read_domain=policy.store_id,
            reason=f"{mode}/{routing}:requirement={port.requirement},ordering={port.ordering}",
        ))
    return bind_layouts(graph, stages, _share_exchange_storage(tuple(exchanges), bounds),
                        optimize=True, seal_windows=seal_windows)


def _share_exchange_storage(exchanges, bounds, *, stages=(), snapshots=()):
    """Divide the one run ceiling; each edge cannot reserve the whole pool."""
    durable = [edge for edge in exchanges if edge.mode in _DURABLE_MODES]
    available = bounds.max_spill_bytes
    if stages and any(stage.kernel_spill_bytes for stage in stages):
        groups, seen = [], set()
        for stage in stages:
            if stage.stage_id not in seen:
                group = _memory_group(stages, exchanges, stage.stage_id)
                groups.append(tuple(s.stage_id for s in stages if s.stage_id in group))
                seen.update(group)
        available -= _kernel_spill_reservation(stages, tuple(groups),
            source_widths=_source_widths(stages, snapshots))
    if not durable or sum(edge.storage_bytes for edge in durable) <= available:
        return exchanges
    share = available // len(durable)
    if share < 1:
        raise _error('BUDGET_EXCEEDED', 'spill budget cannot admit every durable edge',
                     resource='max_spill_bytes', required=len(durable), available=available)
    return tuple(replace(edge, storage_bytes=min(edge.storage_bytes, share),
                         credit_bytes=min(edge.credit_bytes, share))
                 if edge.mode in _DURABLE_MODES else edge for edge in exchanges)


def _partition_owner(stages: tuple[StageSpec, ...]) -> dict[str, StageSpec]:
    owner: dict[str, StageSpec] = {}
    for stage in stages:
        for partition in stage.partitions:
            owner[partition] = stage
    return owner


def _source_hosts(hosts, occurrences, source_domains):
    """Filter original host facts for only the sources owned by this candidate."""
    domains = {} if source_domains is None else source_domains
    if not isinstance(domains, Mapping) or any(type(source) is not str or type(domain) is not str or not domain
            for source, domain in domains.items()):
        raise _error('INVALID_CONTRACT', 'Source access domains must be original source-to-domain facts')
    required = {domains[occ] for occ in occurrences if occ in domains}
    return tuple(host for host in hosts if required <= set(host.source_domains))


def _resident_replicas(stage, group, *, chunk_stages=(), source_widths=None):
    """Count simultaneous owners, retaining every logical work and consumer."""
    if stage.stage_id in chunk_stages:
        # Original chunk work admission is bounded by replica_max, independently
        # of how many logical partitions the stage covers. Whole source waves
        # cannot reduce this count; neither can an isolated cohort's target.
        return stage.replica_max
    if len(group) == 1:
        return min(len(stage.partitions), stage.replica_target)
    if stage.stage_id not in chunk_stages and stage.stage_id in (source_widths or {}):
        return source_widths[stage.stage_id]
    required = len(stage.partitions)
    # Chunk W/instance scheduling has its own sealed proof. This whole-work
    # constraint must not rewrite that domain's target or pending-work bound.
    if stage.stage_id not in chunk_stages and required > stage.replica_max:
        raise _error('RESOURCE_INFEASIBLE', 'Whole memory cohort exceeds the original replica ceiling',
                     resource='replica_max', required=required, available=stage.replica_max,
                     group_first_stage=group[0].stage_id, group_size=len(group), stage_id=stage.stage_id)
    return required


def _source_widths(stages, snapshots):
    from demiflow.execution.compiler_support.capabilities import whole_source_wave_widths
    values = whole_source_wave_widths(stages, snapshots)
    by_id = {stage.stage_id: stage for stage in stages}
    sources = {source.source_id for source in snapshots}
    if not isinstance(values, Mapping):
        raise _error('INVALID_CONTRACT', 'Source wave capability must be an original stage mapping')
    for key, width in values.items():
        stage = by_id.get(key)
        if (stage is None or len(stage.occurrences) != 1 or stage.occurrences[0] not in sources
                or type(width) is not int or not 1 <= width <= min(len(stage.partitions), stage.replica_target)):
            raise _error('INVALID_CONTRACT', 'Source wave capability differs from original stage membership')
    return values


def _seal_whole_replica_targets(stages, residency, *, source_snapshots=()):
    """Freeze actual whole-cohort concurrency before optional grant allocation."""
    by_id = {stage.stage_id: stage for stage in stages}
    targets = {}
    source_widths = _source_widths(stages, source_snapshots)
    for ids in residency.simultaneous_groups:
        group = tuple(by_id[key] for key in ids)
        if len(group) > 1:
            targets.update((stage.stage_id, _resident_replicas(stage, group, source_widths=source_widths))
                           for stage in group)
    result = []
    for stage in stages:
        target = targets.get(stage.stage_id, stage.replica_target)
        maximum = min(stage.replica_max, len(stage.partitions))
        result.append(replace(stage, replica_target=target, replica_max=maximum)
                      if (stage.replica_target, stage.replica_max) != (target, maximum) else stage)
    return tuple(result)


def _prove_host_groups(ordered_components, *, hosts, source_domains, transport_groups=None, chunk_stages=(),
                       shared_stages=frozenset(), source_widths=None):
    # A cluster sum cannot prove that one real instance fits on any real host,
    # nor that all fused source capabilities coexist on that host. This is a
    # conservative deterministic packing witness, not a placement authority.
    _source_hosts(hosts, (), source_domains)  # Validate even an empty stage group.
    source_domains = {} if source_domains is None else source_domains
    for group in ordered_components:
        available_hosts = {host.host_id: [host.logical_resources.get('cpu_millis',
                host.logical_resources.get('cpu', 0.0) * 1000),
                host.logical_resources.get('memory_bytes', 0.0), host.logical_resources.get('gpu', 0.0)]
                for host in hosts}
        demands = []
        for stage in group:
            requests = stage.profile.requests
            if requests.get('custom') or any(device['type'] != 'gpu'
                                               for device in requests.get('accelerators', ())):
                # HostDescriptor has no typed custom-resource units or other
                # accelerator capacities. Their absence cannot mean zero cost.
                # Scratch/storage retains its separate original budget proof.
                raise _error('RESOURCE_INFEASIBLE', 'Declared resource has no original host capacity proof',
                             stage_id=stage.stage_id)
            required_domains = {source_domains[occ] for occ in stage.occurrences if occ in source_domains}
            # A sealed same_host_shared edge may only run where the actual
            # 08 probe proved host-local shared memory; B rechecks the pair.
            eligible = tuple(sorted(host.host_id for host in _source_hosts(hosts, stage.occurrences, source_domains)
                if _host_profile_capable(stage.profile, host)
                and (stage.stage_id not in shared_stages or getattr(host, 'shared_memory', False) is True)))
            need = (stage.profile.requests['cpu_millis'],
                    max(stage.resident_bytes, stage.profile.requests['memory_bytes']), gpu_count(stage.profile))
            count = _resident_replicas(stage, group, chunk_stages=chunk_stages, source_widths=source_widths)
            demands.extend((eligible, need, stage.stage_id, index, required_domains) for index in range(count))
        bundles = {}
        for demand in demands:
            eligible, need, stage_id, index, _ = demand
            affinity = (transport_groups or {}).get(stage_id, frozenset((stage_id,)))
            # Unrestricted replicas retain their original independent placement.
            key = ('group', tuple(sorted(affinity))) if len(affinity) > 1 else ('work', stage_id, index)
            bundles.setdefault(key, []).append(demand)
        for _, members in sorted(bundles.items(), key=lambda pair: (
                len(set.intersection(*(set(item[0]) for item in pair[1]))),
                -sum(item[1][1] for item in pair[1]), pair[0])):
            eligible = set.intersection(*(set(item[0]) for item in members))
            need = tuple(sum(item[1][index] for item in members) for index in range(3))
            chosen = next((host_id for host_id in sorted(eligible)
                           if all(used <= capacity for used, capacity in zip(need, available_hosts[host_id]))), None)
            if chosen is None:
                raise _error('RESOURCE_INFEASIBLE', 'No host fits the original source/isolation, transport and resource demand',
                             stage_id=members[0][2], required_source_domains=sorted(
                                 set.union(*(item[4] for item in members))))
            available_hosts[chosen] = [capacity - used for used, capacity in zip(need, available_hosts[chosen])]



def _kernel_spill_reservation(stages, simultaneous_groups, *, chunk_stages=(), source_widths=None):
    """Reserve each selected work's shared finite-port peak once.

    Each stage uses its proven active-work count, never logical P or a count
    of input ports. Shares of distinct phases remain reserved together: the
    compiler has no authority to assume that an older retained spool has
    already been released. Durable inputs retain their separate edge quotas.
    """
    by_id = {stage.stage_id: stage for stage in stages}
    total = 0
    for keys in simultaneous_groups:
        group = tuple(by_id[key] for key in keys)
        for stage in group:
            shares = stage.kernel_spill_bytes or {}
            if (not isinstance(shares, Mapping) or set(shares) - set(stage.occurrences)
                    or any(type(value) is not int or not 0 <= value < 2**63 for value in shares.values())):
                raise _error('INVALID_CONTRACT', 'Finite spool shares must belong to their original kernels')
            if stage.stage_id in chunk_stages and any(shares.values()):
                raise _error('INVALID_CONTRACT', 'A row-local chunk cannot grant a finite-input spool')
            total += sum(shares.values()) * _resident_replicas(stage, group,
                chunk_stages=chunk_stages, source_widths=source_widths)
    return total


def solve_residency(
    stages: tuple[StageSpec, ...],
    exchanges: tuple[ExchangeSpec, ...],
    *,
    hosts: tuple[HostDescriptor, ...],
    bounds: Bounds,
    max_active_workers: int | None = None,
    max_cpu_millis: int | None = None,
    publication_workspace_bytes: int = 0,
    publication_reservation=None,
    source_domains: Mapping[str, str] | None = None,
    chunk_policies: Mapping[str, ChunkPolicy] | None = None,
    progress_spill_bytes: int = 0,
    checkpoint_workspace_bytes: int = 0,
    source_snapshots: tuple[SourceSnapshot, ...] = (),
) -> ResidencyPlan:
    if not stages:
        raise _error("INVALID_CONTRACT", "physical plan has no stages")
    if not hosts:
        raise _error("RESOURCE_INFEASIBLE", "no host can run the plan",
                     resource="hosts", required=1, available=0)
    if len({host.host_id for host in hosts}) != len(hosts):
        raise _error('INVALID_CONTRACT', 'A host capacity must appear exactly once')
    control_reserved = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    if type(publication_workspace_bytes) is not int or publication_workspace_bytes < 0:
        raise _error('INVALID_CONTRACT', 'publication workspace must be nonnegative')
    control_reserved += publication_workspace_bytes
    if publication_reservation is not None:
        control_reserved = publication_reservation.maximum
    for name, amount in (('progress spill', progress_spill_bytes), ('checkpoint workspace', checkpoint_workspace_bytes)):
        if type(amount) is not int or not 0 <= amount <= 2**63 - 1:
            raise _error('INVALID_CONTRACT', name + ' must be a bounded nonnegative integer')
    chunk_policies = chunk_policies or {}
    for key, chunk in chunk_policies.items():
        if not isinstance(chunk, ChunkPolicy) or key != chunk.domain_id:
            raise _error('INVALID_CONTRACT', 'Residency chunk policy must bind its original domain')
    chunk_occurrences = {occ for chunk in chunk_policies.values() for occ in chunk.occurrences}
    chunk_stages = {stage.stage_id for stage in stages if chunk_occurrences.intersection(stage.occurrences)}
    source_widths = _source_widths(stages, source_snapshots)
    for exchange in exchanges:
        if exchange.chunk_domain_id is not None:
            chunk = chunk_policies.get(exchange.chunk_domain_id)
            if chunk is None or chunk.handoff_mode != exchange.mode:
                raise _error('INVALID_CONTRACT', 'Residency chunk exchange lacks its original domain policy')
    # Chunk input/output/retained bodies belong to the original stage grants.
    # The caller supplies only the separately proved coordinator capture and
    # metadata workspace here, once; never charge those bodies a second time.
    domain_reserved = checkpoint_workspace_bytes
    control_reserved += domain_reserved
    available = bounds.max_resident_bytes - control_reserved
    if available <= 0:
        raise _error("RESOURCE_INFEASIBLE", "control reservation leaves no working memory",
                     resource="memory_bytes", required=control_reserved + min(s.resident_bytes for s in stages),
                     available=bounds.max_resident_bytes)

    partition_owner = _partition_owner(stages)
    producer_ids: set[str] = set()
    consumer_ids: set[str] = set()
    parent = {stage.stage_id: stage.stage_id for stage in stages}

    def find(item: str) -> str:
        while parent[item] != item:
            parent[item] = parent[parent[item]]
            item = parent[item]
        return item

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    for exchange in exchanges:
        if not exchange.producer_partitions or not exchange.consumer_partitions:
            raise _error("INVALID_CONTRACT", "exchange has an empty partition set", channel_id=exchange.channel_id)
        prod = partition_owner[exchange.producer_partitions[0]].stage_id
        cons = partition_owner[exchange.consumer_partitions[0]].stage_id
        producer_ids.add(prod)
        consumer_ids.add(cons)
        if exchange.mode == _MEMORY_MODE:
            # A memory edge requires simultaneous residency. Runtime additionally
            # proves whether durable boundaries can be retired safely.
            union(prod, cons)

    order = {stage.stage_id: i for i, stage in enumerate(stages)}
    components: dict[str, list[StageSpec]] = {}
    for stage in stages:
        components.setdefault(find(stage.stage_id), []).append(stage)
    ordered_components = sorted(components.values(), key=lambda group: min(order[s.stage_id] for s in group))

    simultaneous = []
    for group in ordered_components:
        # Only an isolated stage can cycle partitions. A memory-connected
        # cohort still needs every live producer and consumer simultaneously.
        count = lambda s: _resident_replicas(s, group, chunk_stages=chunk_stages, source_widths=source_widths)
        if max_active_workers is not None and sum(count(s) for s in group) > max_active_workers:
            raise _error("RESOURCE_INFEASIBLE", "memory-connected group exceeds active worker budget",
                         resource="max_active_workers", required=sum(count(s) for s in group),
                         available=max_active_workers, group_first_stage=group[0].stage_id, group_size=len(group),
                         max_active_workers=max_active_workers)
        footprint = sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes'])
                        * count(stage) for stage in group)
        group_available = (bounds.max_resident_bytes - domain_reserved - publication_reservation.reserved(s.stage_id for s in group)
                           if publication_reservation is not None else available)
        if footprint > group_available:
            raise _error(
                "RESOURCE_INFEASIBLE",
                "a memory-connected stage group exceeds the resident budget and cannot be staged",
                resource="memory_bytes", required=footprint, resident_bytes=footprint, available=group_available,
                group_first_stage=group[0].stage_id, group_size=len(group),
            )
        simultaneous.append(tuple(stage.stage_id for stage in group))

    leaf_stages = consumer_ids - producer_ids
    consumer_slots = max(1, len(leaf_stages))
    smallest = min(stage.resident_bytes for stage in stages)
    if smallest > (bounds.max_resident_bytes - domain_reserved - publication_reservation.base
                   if publication_reservation is not None else available):
        raise _error("RESOURCE_INFEASIBLE", "even the smallest stage cannot start within the resident budget",
                     resource="memory_bytes", required=smallest, available=(
                         bounds.max_resident_bytes - domain_reserved - publication_reservation.base if publication_reservation else available))

    kernel_spill = _kernel_spill_reservation(stages, tuple(simultaneous),
        chunk_stages=chunk_stages, source_widths=source_widths)
    required_spill = (sum(ex.storage_bytes for ex in exchanges if ex.mode in _DURABLE_MODES)
                      + sum(chunk.max_pending_chunks * chunk.max_chunk_spill_bytes for chunk in chunk_policies.values())
                      + progress_spill_bytes + kernel_spill)
    if required_spill > bounds.max_spill_bytes:
        raise _error("BUDGET_EXCEEDED", "durable channel storage exceeds the spill budget",
                     resource="max_spill_bytes", required=required_spill, spill_bytes=required_spill, available=bounds.max_spill_bytes)

    cpu_capacity = sum(host.logical_resources.get(
        "cpu_millis", host.logical_resources.get("cpu", 0.0) * 1000) for host in hosts)
    if max_cpu_millis is not None:
        if type(max_cpu_millis) is not int or max_cpu_millis <= 0:
            raise _error("INVALID_CONTRACT", "CPU ceiling must be a positive integer")
        cpu_capacity = min(cpu_capacity, max_cpu_millis)
    memory_capacity = sum(host.logical_resources.get("memory_bytes", 0.0) for host in hosts)
    gpu_capacity = sum(host.logical_resources.get("gpu", 0.0) for host in hosts)
    isolation: set[str] = set()
    for group in ordered_components:
        count = lambda s: _resident_replicas(s, group, chunk_stages=chunk_stages, source_widths=source_widths)
        cpu_needed = sum(s.profile.requests["cpu_millis"] * count(s) for s in group)
        memory_needed = sum(s.profile.requests["memory_bytes"] * count(s) for s in group)
        gpu_needed = sum(gpu_count(s.profile) * count(s) for s in group)
        for stage in group:
            isolation.update(_isolation_tokens(stage.profile))
        if cpu_needed > cpu_capacity:
            raise _error("RESOURCE_INFEASIBLE", "insufficient CPU capacity for resident group", resource="cpu_millis", required=cpu_needed, cpu_millis=cpu_needed,
                         available=cpu_capacity, group_first_stage=group[0].stage_id, group_size=len(group))
        if memory_needed > memory_capacity:
            raise _error("RESOURCE_INFEASIBLE", "insufficient host memory for resident group", resource="host_memory_bytes", required=memory_needed, memory_bytes=memory_needed,
                         available=memory_capacity, group_first_stage=group[0].stage_id, group_size=len(group))
        if gpu_needed > gpu_capacity:
            raise _error("RESOURCE_INFEASIBLE", "insufficient GPU capacity", resource="gpu", required=gpu_needed, gpu=gpu_needed,
                         available=gpu_capacity, group_first_stage=group[0].stage_id, group_size=len(group))
    supported_isolation: set[str] = set()
    for host in hosts:
        supported_isolation.update(host.isolation_capabilities)
    missing = isolation - supported_isolation
    if missing:
        raise _error("RESOURCE_INFEASIBLE", "provider lacks required isolation", isolation=sorted(missing)[0])

    from demiflow.execution.contracts.transport_requirements import transport_stage_groups
    from .dataflow_transport_candidates import shared_stage_ids
    _prove_host_groups(ordered_components, hosts=hosts, source_domains=source_domains,
                       transport_groups=transport_stage_groups(stages, exchanges), chunk_stages=chunk_stages,
                       shared_stages=shared_stage_ids(stages, exchanges), source_widths=source_widths)

    return ResidencyPlan(
        simultaneous_groups=tuple(simultaneous),
        control_reserved_bytes=control_reserved,
        consumer_reserved_slots=consumer_slots,
        required_spill_bytes=required_spill,
        checkpoint_workspace_bytes=checkpoint_workspace_bytes,
    )


def infer_recovery(
    graph: DataflowGraph,
    snapshots: tuple[SourceSnapshot, ...],
    *,
    policy: RuntimePolicy,
    splits: tuple[SourceSplit, ...] | None = None,
) -> CapabilityReport:
    """Report the recovery capability provable from the facts actually supplied.

    ``recovery`` is only the upper bound of known facts. Missing source facts
    make the report unsupported with an ``unresolved:`` reason; explain may
    pass none, physical compilation must cover every graph source exactly.
    ``required_domains`` is the store domain plus every split's real access
    domain; without splits it is not guessed and the gap is reported.
    """
    cap = _RECOVERY_STRENGTH["checkpoint"]
    reasons: list[str] = []
    unresolved: list[str] = []
    sources = set(graph.sources)
    owners: dict[str, SourceSnapshot] = {}
    for snapshot in snapshots:
        if snapshot.source_id in owners:
            raise _error("INVALID_CONTRACT", "duplicate source facts", source_id=snapshot.source_id)
        owners[snapshot.source_id] = snapshot
    if not sources <= owners.keys():
        unresolved.append("unresolved: source facts missing")
    domains = {policy.store_id}
    if splits is None:
        if sources:
            unresolved.append("unresolved: source access domains unavailable")
    else:
        by_source: dict[str, str] = {}
        for split in splits:
            if split.source_id not in owners:
                raise _error("INVALID_CONTRACT", "source split has no source facts", source_id=split.source_id)
            known = by_source.setdefault(split.source_id, split.required_domain)
            if known != split.required_domain:
                raise _error("INVALID_CONTRACT", "one source declares conflicting access domains",
                             source_id=split.source_id)
        if not sources <= by_source.keys():
            unresolved.append("unresolved: source access domains missing")
        domains.update(by_source.values())
    for snapshot in snapshots:
        if snapshot.replay == "attempt_only":
            cap = min(cap, _RECOVERY_STRENGTH["attempt_only"])
            reasons.append(f"source {snapshot.source_id} replay=attempt_only")
        elif snapshot.replay == "lease_queue":
            cap = min(cap, _RECOVERY_STRENGTH["final_commit"])
            reasons.append(f"source {snapshot.source_id} replay=lease_queue")
        elif snapshot.replay == "durable_spool" and not snapshot.finite:
            cap = min(cap, _RECOVERY_STRENGTH["final_commit"])
            reasons.append(f"source {snapshot.source_id} spool is not finite")
    for node in graph.nodes:
        kernel = node.kernel
        if kernel.state == "nonrecoverable":
            cap = min(cap, _RECOVERY_STRENGTH["attempt_only"])
            reasons.append(f"node {node.occurrence_id} state=nonrecoverable")
        if kernel.effect == "unknown_replay_forbidden":
            # Unknown paid results must never be judged automatically retryable.
            cap = min(cap, _RECOVERY_STRENGTH["delivery_only"])
            reasons.append(f"node {node.occurrence_id} effect=unknown_replay_forbidden")
    recovery = _RECOVERY_NAME[cap]
    supported = cap >= _RECOVERY_STRENGTH[policy.required_recovery] and not unresolved
    if cap < _RECOVERY_STRENGTH[policy.required_recovery]:
        reasons.append(f"unsupported: required recovery exceeds provable "
                       f"(required={policy.required_recovery}, provable={recovery})")
    reasons.extend(unresolved)
    profiles: list[ResourceProfile] = []
    seen: set[str] = set()
    for node in graph.nodes:
        key = json.dumps(node.kernel.profile.to_dict(), sort_keys=True)
        if key not in seen:
            seen.add(key)
            profiles.append(node.kernel.profile)
    return CapabilityReport(
        supported=supported,
        reasons=tuple(reasons),
        recovery=recovery,
        required_domains=tuple(sorted(domains)),
        required_profiles=tuple(profiles),
    )


def _check_bounds(bounds: Bounds) -> None:
    for name in (
        "max_nodes", "max_edges", "max_partitions", "max_depth", "max_control_bytes",
        "max_row_bytes", "max_batch_bytes", "max_resident_bytes", "max_spill_bytes",
        "max_state_bytes", "max_pending_events", "max_open_files", "max_output_rows", "timeout_ms",
    ):
        value = getattr(bounds, name)
        if type(value) is not int or value <= 0:
            raise _error("BUDGET_EXCEEDED", "bounds field must be a positive int (0 never means unlimited)", field=name)


def _whole_completion_proofs(graph, physical):
    """Query the original owners for each mandatory whole-work identity."""
    from demiflow.execution.compiler_support.capabilities import whole_completion_bound
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    chunk_members = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
    sources = {node.occurrence_id for node in graph.nodes if node.kind == 'source'}
    source_splits = {source: tuple(split.split_id for split in physical.splits
                                  if split.source_id == source) for source in sources}
    for stage in physical.stages:
        if chunk_members.intersection(stage.occurrences) and not sources.intersection(stage.occurrences):
            continue  # Row chunks use their complete chunk-format proof.
        # A chunk domain's source reader still has its original whole work
        # and final cursor/EOI completion. Its consumer chunks cannot replace
        # that mandatory format or lend it coordinator H.
        for index, partition in enumerate(stage.partitions):
            originals = tuple(split for occurrence in stage.occurrences if occurrence in sources
                for offset, split in enumerate(source_splits[occurrence])
                if offset % len(stage.partitions) == index)
            work = PartitionWork('demiflow.partition_work.v1',
                compute_whole_work_id(graph.action_id, physical.plan_revision, stage.stage_id, partition),
                stage.stage_id, partition, originals, ())
            yield stage, work, whole_completion_bound(graph, physical, stage=stage, work=work)


def completion_peak_bytes(graph, physical):
    """Sum simultaneous original work peaks under the sealed dispatch ceiling.

    Independent cohorts may overlap at runtime. Only the original active-worker
    ceiling and each stage's actual replica bound limit the sum; a largest-work
    maximum alone cannot authorize concurrent dispatch. Source waves preserve
    every original partition, and chunk readers keep their whole completion.
    """
    peaks = {}
    for stage, work, proof in _whole_completion_proofs(graph, physical):
        if proof is None:
            raise _error('UNSUPPORTED_CAPABILITY', 'Original work lacks its complete completion format proof',
                         stage_id=stage.stage_id, partition_id=work.partition_id)
        peaks.setdefault(stage.stage_id, []).append(proof.peak_bytes)
    slots, stage_slots = [], {}
    stage_map = {stage.stage_id: stage for stage in physical.stages}
    groups_by_stage = {sid: tuple(stage_map[key] for key in group)
        for group in physical.residency.simultaneous_groups for sid in group}
    chunk_members = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
    chunk_stages = {stage.stage_id for stage in physical.stages if chunk_members.intersection(stage.occurrences)}
    source_widths = _source_widths(physical.stages, physical.sources)
    for stage in physical.stages:
        values = peaks.get(stage.stage_id)
        if values is None:
            # Chunk completion has its own member grammar. Its owner must
            # supply the handling peak; H/capture bytes are not driver C.
            from demiflow.execution.compiler_support.capabilities import chunk_completion_bound
            proof = chunk_completion_bound(graph, physical, stage=stage)
            if proof is None:
                raise _error('UNSUPPORTED_CAPABILITY', 'Chunk work lacks its complete completion format proof')
            if (stage.work_buffer_bytes is None
                    or proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes)
                    or proof.peak_bytes > min(stage.work_buffer_bytes, physical.bounds.max_resident_bytes)):
                raise _error('RESOURCE_INFEASIBLE', 'Chunk completion exceeds its original format or work workspace')
            values = [proof.peak_bytes] * stage.replica_max
            stage_slots[stage.stage_id] = values
        else:
            count = _resident_replicas(stage, groups_by_stage[stage.stage_id],
                chunk_stages=chunk_stages, source_widths=source_widths)
            stage_slots[stage.stage_id] = sorted(values, reverse=True)[:count]
        slots.extend(stage_slots[stage.stage_id])
    if physical.operator_checkpoint is not None:
        # Independently running ready works can reserve completion before a
        # finite predecessor finishes. There is no cut round retiring the
        # entire predecessor phase first; retain every possible live hold.
        return sum(sorted(slots, reverse=True)[:physical.policy.max_active_workers])
    # 03 retires every original phase completion hold before dispatching its
    # finite successors. 07 may pack independent ready cohorts together, so
    # they must still be summed. A chain cover of the dependency DAG gives a
    # safe upper bound: max inside each proven sequential chain, sum between
    # chains. It never infers exclusivity merely from stage list order.
    from demiflow.execution.scheduler.residency import finite_phases, exchange_stage_owners, value_predecessors
    groups = finite_phases(physical)
    owners = {sid: index for index, group in enumerate(groups) for sid in group}
    parents = {index: set() for index in range(len(groups))}
    for edge, producer, consumer in exchange_stage_owners(physical):
        if owners[producer] != owners[consumer]:
            parents[owners[consumer]].add(owners[producer])
    for consumer, producers in value_predecessors(physical).items():
        parents[owners[consumer]].update(owners[sid] for sid in producers if owners[sid] != owners[consumer])
    chains = []
    for index, group in enumerate(groups):
        peak = sum(sum(stage_slots[sid]) for sid in group)
        ancestors, pending = set(), list(parents[index])
        while pending:
            parent = pending.pop()
            if parent not in ancestors:
                ancestors.add(parent)
                pending.extend(parents[parent] - ancestors)
        possible = [chain for chain in chains if chain[0] in ancestors]
        if possible:
            chain = min(possible, key=lambda item: max(item[1], peak) - item[1])
            chain[:] = index, max(chain[1], peak)
        else:
            chains.append([index, peak])
    return min(sum(value for _, value in chains),
               sum(sorted(slots, reverse=True)[:physical.policy.max_active_workers]))


def completion_control_layout(graph, physical, *, execution=None, hosts=()):
    """Project original C from the frozen ExecutionConfig and real owner peaks.

    During replay, the sealed carrier bytes are used unchanged. No policy
    projection substitutes for the original deployment declaration, and no
    connector, live account, source reader or resource grant is constructed.
    """
    from types import MappingProxyType
    from demiflow.execution.hosts.configuration import control_carrier_requirements
    from demiflow.execution.scheduler.driver_control import control_budget_layout
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    from demiflow.execution.compiler_support.capabilities import driver_control_retained_bound
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    sealed = getattr(physical, 'control_layout', None)
    reservation = PublicationReservation.from_physical(graph, physical)
    if execution is None:
        if sealed is None:
            raise _error('INVALID_CONTRACT', 'Completion planning requires the original ExecutionConfig')
        carrier = dict(raw_window_bytes=sealed['raw_window_bytes'],
                       operation_bytes=sealed['operation_bytes'] - reservation.operation_bytes)
    else:
        if type(execution) is not ExecutionConfig:
            raise _error('INVALID_CONTRACT', 'Completion planning requires the original ExecutionConfig')
        carrier = control_carrier_requirements(execution, bounds=physical.bounds, hosts=hosts)
        if carrier is None:
            raise _error('UNSUPPORTED_CAPABILITY', 'Original ExecutionConfig has no complete control carrier declaration')
        if hosts and any(host.provider != physical.policy.provider for host in hosts):
            raise _error('FENCED', 'Control carrier host facts differ from the selected original provider')
    peak = completion_peak_bytes(graph, physical)
    retained = driver_control_retained_bound(graph, physical, bounds=physical.bounds)
    if retained is None:
        raise _error('UNSUPPORTED_CAPABILITY', 'Original driver has no complete retained control bound')
    arguments = dict(capacity_bytes=reservation.base, raw_window_bytes=carrier['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes + carrier['operation_bytes'],
        completion_peak_bytes=peak, control_retained_bytes=retained)
    layout = MappingProxyType(dict(schema='demiflow.control_budget_layout.v2', **arguments,
        **{key: value for key, value in control_budget_layout(**arguments).items() if key not in arguments}))
    if physical.operator_checkpoint is not None:
        from demiflow.execution.contracts.operator_checkpoint_control import operator_checkpoint_control_bound
        from demiflow.execution.contracts.operator_park import operator_work_park_bound
        from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES
        requests = [operator_checkpoint_control_bound(work_wire_bytes=unit['limits']['work_wire_bytes'],
                        canonical_work_wire=unit['limits'].get('progress_revision', 0) >= 3)
                    for unit in physical.operator_checkpoint['units'].values()]
        requests.extend(operator_work_park_bound(units=len(stage.occurrences)) for stage in physical.stages)
        # Original candidate/quiet messages must fit even when completion and
        # retained owners leave almost no spare C. Their full grammar already
        # bounds reconstruction copies; add the carrier and reply coexistence.
        ingress = max(proof.peak_bytes for proof in requests) + 4096 + 3 * carrier['raw_window_bytes'] + SMALL_REPLY_BYTES
        if ingress > layout['ingress_bytes']:
            raise _error('RESOURCE_INFEASIBLE', 'Independent control requests exceed their original receive lane '
                f"(required={ingress}, available={layout['ingress_bytes']})")
    if sealed is not None and sealed != layout:
        raise _error('FENCED', 'Original completion/control layout differs from its sealed owner proofs')
    return layout


def validate_whole_completion_bounds(graph, physical, *, execution=None):
    """Recheck complete formats against the original completion lane and work grant."""
    from demiflow.execution.contracts.dataflow import stage_work_buffer_bytes
    control = completion_control_layout(graph, physical, execution=execution)['completion_bytes']
    for stage, work, proof in _whole_completion_proofs(graph, physical):
        if proof is None:
            raise _error('UNSUPPORTED_CAPABILITY', 'Whole completion has no complete original member/format proof',
                         stage_id=stage.stage_id, partition_id=work.partition_id)
        workspace = stage_work_buffer_bytes(physical, work=work)
        if workspace is None:
            raise _error('UNSUPPORTED_CAPABILITY', 'Whole completion has no original work workspace',
                         stage_id=stage.stage_id)
        if (proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes)
                or proof.peak_bytes > min(control, workspace, physical.bounds.max_resident_bytes)):
            raise _error('RESOURCE_INFEASIBLE', 'Whole completion exceeds its original control or work workspace',
                stage_id=stage.stage_id, partition_id=work.partition_id,
                encoded_bytes=proof.encoded_bytes, peak_bytes=proof.peak_bytes,
                completion_bytes=control, work_bytes=workspace)


def _prefer_completion_feasible(graph, current, candidate, *, preferred, execution=None, hosts=(), source_domains=None):
    """A resource preference never selects a known-unfit completion format."""
    if candidate is current:
        return current
    def fits(value):
        try:
            if execution is None:
                # Internal tentative search can compare mandatory work floors
                # before the original capture declaration reaches final seal.
                # This is not control admission or new execution eligibility.
                from demiflow.execution.contracts.dataflow import stage_work_buffer_bytes
                for stage, work, proof in _whole_completion_proofs(graph, value):
                    workspace = stage_work_buffer_bytes(value, work=work)
                    if (proof is None or workspace is None
                            or proof.encoded_bytes > min(value.bounds.max_control_bytes, value.bounds.max_state_bytes)
                            or proof.peak_bytes > min(workspace, value.bounds.max_resident_bytes)):
                        return False
            else:
                from .dataflow_control import seal_execution_proofs
                seal_execution_proofs(graph, value, execution=execution, hosts=hosts,
                    source_domains=source_domains, node_groups=execution.node_groups)
        except DataflowError as error:
            if error.code not in ('RESOURCE_INFEASIBLE', 'UNSUPPORTED_CAPABILITY'):
                raise
            return False
        return True
    candidate_fits, current_fits = fits(candidate), fits(current)
    if candidate_fits != current_fits:
        return candidate if candidate_fits else current
    # Two tentative layouts can both lack the final completion proof. Keep
    # the original resource comparison for subsequent chunk/fusion search;
    # neither receives execution eligibility until final strict validation.
    return candidate if preferred else current


def _fit_whole_completion_workspace(graph, floor_graph, stages, exchanges, residency, *,
        snapshots, splits, policy, hosts, bounds, constants_ref, jobs, values, capability,
        finite_spool_bound, source_domains, execution=None, checkpoint_fit=None, full_width=False):
    """Fit owner-proved completion floors before optional checkpoint/codec room.

    A tentative whole layout is also the input to chunk search. If its full
    completion floor cannot fit, retain that tentative layout for alternatives;
    only final selection may pass the mandatory validation above. No runtime
    account, permission, source read, kernel grant or caller ceiling is changed.
    """
    from .dataflow_distribution import bind_layouts
    original = stages, exchanges, residency
    # Parking only changes memory edges to durable/finite. Each new layout
    # gets its own proof; the monotonically increasing floors converge after
    # at most one such change per edge plus the final unchanged layout.
    for _ in range(len(exchanges) + 2):
        stages, exchanges = bind_layouts(graph, stages, exchanges, seal_windows=False)
        proof_stages, proof_exchanges, proof_residency = stages, exchanges, residency
        operator = None
        if checkpoint_fit is not None:
            from .operator_checkpoints import operator_checkpoint_declaration
            proof_stages, proof_exchanges, proof_residency, units, workspace, _ = checkpoint_fit(stages, exchanges)
            operator = operator_checkpoint_declaration(floor_graph, stages=proof_stages,
                chunk_policies={}, unit_limits=units, driver_workspace_bytes=workspace, bounds=bounds,
                run_close_proof=any(node.kernel.kind == 'run' for node in graph.nodes))
        from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
        physical = PhysicalDataflow(schema='demiflow.physical_dataflow.v8', native_call_schema=NATIVE_WORK_SCOPE_SCHEMA,
            dag_id=graph.dag_id, plan_id='0' * 64, plan_revision=0,
            stages=proof_stages, exchanges=proof_exchanges, residency=proof_residency,
            operator_checkpoint=operator,
            scopes=tuple(FiniteScope(scope_id=edge.scope_id, generation=0,
                membership=edge.producer_partitions, completion_condition='input_eoi')
                for edge in exchanges if edge.mode == 'finite_sealed'),
            sources=_join_arrow_snapshots(graph, snapshots, splits, stages), splits=splits,
            policy=policy, bounds=bounds, constants_ref=constants_ref,
            recovery=capability.recovery, limitations=capability.reasons, jobs=jobs, value_edges=values)
        floors = {stage.stage_id: stage.work_buffer_bytes for stage in stages}
        original_floors = dict(floors)
        for stage, work, proof in _whole_completion_proofs(graph, physical):
            if proof is not None:
                # Independent owner windows already belong to this work.
                # Grow only a missing completion floor, using that protocol's
                # actual work grammar instead of a legacy common-cut image.
                floors[stage.stage_id] = max(floors[stage.stage_id], original_floors[stage.stage_id]
                    + max(0, proof.peak_bytes - stage.work_buffer_bytes))
        if all(floors[stage.stage_id] == stage.work_buffer_bytes for stage in stages):
            return stages, exchanges, residency
        grown = tuple(replace(stage, work_buffer_bytes=floors[stage.stage_id],
            resident_bytes=stage.instance_resident_bytes + floors[stage.stage_id],
            profile=replace(stage.profile, requests={**stage.profile.requests,
                'memory_bytes': stage.instance_resident_bytes + floors[stage.stage_id]})) for stage in stages)
        try:
            stages, exchanges, residency = _select_budgeted_residency(
                floor_graph, snapshots, grown, exchanges, hosts=hosts, bounds=bounds, policy=policy,
                finite_spool_bound=finite_spool_bound, source_domains=source_domains,
                constants_ref=constants_ref if execution is not None else None, composition_graph=graph,
                checkpoint_fit=checkpoint_fit, full_width=full_width)
        except DataflowError as error:
            if full_width or error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
            return original
    raise _error('INTERNAL_PROTOCOL', 'Whole completion workspace proof did not converge')


def validate_physical_dataflow(graph: DataflowGraph, physical: PhysicalDataflow, *, progress_bound: bool = True,
                               completion_bound: bool = True, purpose: str = 'execute') -> None:
    if purpose not in ('execute', 'confirmed_results'):
        raise _error('INVALID_CONTRACT', 'Physical validation purpose must be execute or confirmed_results')
    if purpose == 'confirmed_results':
        from .dataflow_authentication import validate_physical_identity
        validate_physical_identity(graph, physical)
        return
    _validate_execution_terminals(graph)
    if any(e.routing == 'adaptive' for e in physical.exchanges):
        if (physical.operator_checkpoint is None or physical.chunk_policies
                or not _valid_adaptive_layout(graph, physical.stages, physical.exchanges, physical.residency)):
            raise _error('INVALID_CONTRACT', 'Adaptive input lacks an exact resident row adapter')
    from .operator_checkpoints import validate_operator_checkpoint_topology, validate_operator_checkpoint_resources
    validate_operator_checkpoint_topology(graph, physical)
    validate_operator_checkpoint_resources(graph, physical, completion_bound=completion_bound)
    if physical.schema not in ("demiflow.physical_dataflow.v9", "demiflow.physical_dataflow.v8", "demiflow.physical_dataflow.v7", "demiflow.physical_dataflow.v6", "demiflow.physical_dataflow.v5",
                              "demiflow.physical_dataflow.v4" if graph.jobs else "demiflow.physical_dataflow.v3"):
        raise _error("INVALID_CONTRACT", "unexpected physical schema")
    if physical.dag_id != graph.dag_id:
        raise _error("INVALID_CONTRACT", "physical dag_id does not match the graph")
    _check_bounds(physical.bounds)
    if physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
        from .dataflow_distribution import validate_layouts
        validate_layouts(graph, physical)
    _validate_execution_progress(graph, physical, bound=progress_bound)
    from .dataflow_transport_candidates import validate_transport_requirements
    validate_transport_requirements(graph, physical)
    nodes = _node_map(graph)
    if physical.chunk_policies:
        from .dataflow_chunks import validate_chunk_candidate
        validate_chunk_candidate(graph, physical)
    elif physical.checkpoint_storage_bytes is not None and physical.operator_checkpoint is None:
        from demiflow.execution.compiler_support.capabilities import checkpoint_storage_requirement
        from demiflow.execution.compiler_support.capabilities import checkpoint_capture_memory
        from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
        expected = checkpoint_storage_requirement(graph, physical.stages, bounds=physical.bounds,
            exchanges=physical.exchanges, residency=physical.residency,
            policy=physical.policy, splits=physical.splits, sources=physical.sources)
        durable = (sum(ex.storage_bytes for ex in physical.exchanges if ex.mode in _DURABLE_MODES)
                   + _kernel_spill_reservation(physical.stages, physical.residency.simultaneous_groups,
                       source_widths=_source_widths(physical.stages, physical.sources)))
        if (expected != physical.checkpoint_storage_bytes
                or physical.residency.required_spill_bytes != durable + expected
                or physical.residency.required_spill_bytes + checkpoint_business_minimum(bounds=physical.bounds)
                    > physical.bounds.max_spill_bytes):
            raise _error('INVALID_CONTRACT', 'Sealed checkpoint P differs from original writer bounds or spill decomposition')
        for stage in physical.stages:
            memory = checkpoint_capture_memory(graph, stage, bounds=physical.bounds, splits=physical.splits,
                sources=physical.sources, stages=physical.stages, exchanges=physical.exchanges, policy=physical.policy)
            business = sum((stage.kernel_memory_bytes or {}).get(occ,
                nodes[occ].kernel.profile.requests['memory_bytes']) for occ in stage.occurrences)
            if memory is None or min(stage.resident_bytes, stage.profile.requests['memory_bytes']) < business + memory.additional_bytes:
                raise _error('INVALID_CONTRACT', 'Sealed asynchronous checkpoint lacks its simultaneous capture/save memory')

    native_windows = {}
    seen_occ: dict[str, str] = {}
    stage_ids: set[str] = set()
    for stage in physical.stages:
        if stage.stage_id in stage_ids:
            raise _error("INVALID_CONTRACT", "duplicate stage_id", stage_id=stage.stage_id)
        stage_ids.add(stage.stage_id)
        if not stage.occurrences:
            raise _error("INVALID_CONTRACT", "dangling stage without occurrences", stage_id=stage.stage_id)
        if not stage.partitions or len(set(stage.partitions)) != len(stage.partitions):
            raise _error("INVALID_CONTRACT", "stage partitions must be non-empty and unique", stage_id=stage.stage_id)
        if len(stage.partitions) > physical.bounds.max_partitions:
            raise _error("BUDGET_EXCEEDED", "stage exceeds max_partitions", stage_id=stage.stage_id)
        if not 1 <= stage.replica_min <= stage.replica_target <= stage.replica_max <= physical.policy.max_replicas:
            raise _error("INVALID_CONTRACT", "invalid replica bounds", stage_id=stage.stage_id)
        if stage.replica_max > len(stage.partitions):
            # Only a proved parallel chunk stage separates instances from partitions.
            from .dataflow_chunks import parallel_chunk_stage
            chunked = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
            windows = [chunk.max_pending_chunks for chunk in physical.chunk_policies.values()
                       if set(stage.occurrences) <= set(chunk.occurrences)]
            if (not set(stage.occurrences) <= chunked or not parallel_chunk_stage(graph, stage)
                    or stage.replica_max > max(windows, default=0)):
                raise _error("INVALID_CONTRACT", "replicas exceed partitions outside a proved parallel chunk stage",
                             stage_id=stage.stage_id)
        for occ in stage.occurrences:
            if occ not in nodes:
                raise _error("INVALID_CONTRACT", "stage owns an unknown occurrence", occurrence_id=occ)
            if occ in seen_occ:
                raise _error("INVALID_CONTRACT", "occurrence has two stage owners", occurrence_id=occ)
            seen_occ[occ] = stage.stage_id
            window = (stage.kernel_memory_bytes or {}).get(occ)
            if window is not None:
                kernel = nodes[occ].kernel
                if physical.operator_checkpoint is not None:
                    from demiflow.execution.contracts.operator_checkpoint_spec import operator_input_capacity
                    kernel = operator_input_capacity(kernel, physical.operator_checkpoint['units'][occ]['limits'])
                kernel.with_memory_bytes(window, sealed_bounds=physical.bounds)
                if window < kernel.configuration.get('codec_min_bytes', kernel.profile.requests['memory_bytes']):
                    native_windows[occ] = window
    from .dataflow_transport_candidates import validate_native_windows
    validate_native_windows(graph, physical, native_windows)
    from .dataflow_training import physical_values, reference_only_sources
    refs = reference_only_sources(graph)
    if set(seen_occ) != set(nodes) - refs:
        raise _error("INVALID_CONTRACT", "stages do not cover every occurrence exactly once")

    if (physical.jobs, physical.value_edges) != physical_values(graph, physical.stages):
        raise _error("INVALID_CONTRACT", "physical job stages or value bindings differ from their logical ports")
    if any(split.source_id in refs for split in physical.splits):
        raise _error("INVALID_CONTRACT", "version-only input has executable splits")
    owner = _stage_of_occurrence(physical.stages)
    edge_ids = {edge.edge_id for edge in graph.edges}
    seen_edges: set[str] = set()
    channels: set[str] = set()
    partition_owner = _partition_owner(physical.stages)
    valid_domains = {physical.policy.store_id} | {split.required_domain for split in physical.splits}
    sealed_scopes: dict[str, ExchangeSpec] = {}
    for exchange in physical.exchanges:
        if exchange.edge_id not in edge_ids:
            raise _error("INVALID_CONTRACT", "exchange references an unknown edge", edge_id=exchange.edge_id)
        if exchange.edge_id in seen_edges:
            raise _error("INVALID_CONTRACT", "edge has more than one exchange", edge_id=exchange.edge_id)
        seen_edges.add(exchange.edge_id)
        if exchange.channel_id in channels:
            raise _error("INVALID_CONTRACT", "duplicate channel_id", channel_id=exchange.channel_id)
        channels.add(exchange.channel_id)
        edge = next(e for e in graph.edges if e.edge_id == exchange.edge_id)
        prod_stage = owner[edge.producer]
        cons_stage = owner[edge.consumer]
        if not set(exchange.producer_partitions) <= set(prod_stage.partitions):
            raise _error("INVALID_CONTRACT", "exchange producer partitions foreign to stage", edge_id=exchange.edge_id)
        if not set(exchange.consumer_partitions) <= set(cons_stage.partitions):
            raise _error("INVALID_CONTRACT", "exchange consumer partitions foreign to stage", edge_id=exchange.edge_id)
        if exchange.read_domain not in valid_domains:
            raise _error("INVALID_CONTRACT", "unknown read_domain", read_domain=exchange.read_domain)
        if exchange.mode == "finite_sealed":
            if exchange.scope_id is None:
                raise _error("INVALID_CONTRACT", "sealed exchange lacks a scope", edge_id=exchange.edge_id)
            sealed_scopes[exchange.scope_id] = exchange
    if seen_edges != edge_ids:
        raise _error("INVALID_CONTRACT", "every edge must have exactly one exchange")

    # New bounded finite-input candidates retain their semantic finite ports.
    # Recompute from the original source membership and final kernel grant;
    # the reason records the choice but is never itself a capability proof.
    finite_edges = {exchange.edge_id for exchange in physical.exchanges
                    if exchange.reason.startswith(_COMPLETE_INPUT_MEMORY_REASON)}
    modes = {exchange.edge_id: exchange.mode for exchange in physical.exchanges}
    # A direct finite memory handoff requires its proof even if a supplied
    # plan removes the explanation or the claimed storage share.
    finite_edges.update(edge.edge_id for edge in graph.edges
                        if modes[edge.edge_id] == _MEMORY_MODE
                        and len(owner[edge.consumer].occurrences) == 1
                        and _input_port(nodes[edge.consumer], edge.input_port).requirement == 'finite_complete')
    finite_memory = {edge.consumer for edge in graph.edges if edge.edge_id in finite_edges}
    if finite_memory:
        from .dataflow_budget import complete_input_residency
        producers = {owner[edge.producer].stage_id for edge in graph.edges if edge.edge_id in finite_edges}
        if any(stage.replica_min != len(stage.partitions) or stage.replica_target != len(stage.partitions)
               for stage in physical.stages if stage.stage_id in producers):
            raise _error('INVALID_CONTRACT', 'Finite memory input lacks its complete producer cohort')
        for occurrence in finite_memory:
            stage = owner[occurrence]
            proof = complete_input_residency(graph, occurrence, stage,
                physical.sources, physical.splits, bounds=physical.bounds, policy=physical.policy)
            if (len(stage.occurrences) != 1 or proof is None
                    or any(modes[edge.edge_id] != _MEMORY_MODE for edge in graph.edges
                           if edge.consumer == occurrence)
                    or (stage.kernel_spill_bytes or {}).get(occurrence, 0) != proof['storage_bytes']):
                raise _error('INVALID_CONTRACT', 'Sealed finite input lacks its complete residency proof')
    for stage in physical.stages:
        if any(value and occurrence not in finite_memory
               for occurrence, value in (stage.kernel_spill_bytes or {}).items()):
            raise _error('INVALID_CONTRACT', 'Finite spool allowance has no original direct memory input')

    incoming: dict[str, set[str]] = {occ: set() for occ in nodes}
    for edge in graph.edges:
        node = nodes[edge.consumer]
        if _input_port(node, edge.input_port) is None:
            raise _error("INVALID_CONTRACT", "edge targets an unknown input port", edge_id=edge.edge_id)
        incoming[edge.consumer].add(edge.input_port)
    for occ, node in nodes.items():
        declared = {port.name for port in node.kernel.inputs}
        if declared and incoming[occ] != declared:
            raise _error("INVALID_CONTRACT", "input ports must each have a unique connection", occurrence_id=occ)

    consumers, _, _ = _adjacency(graph)
    reached: set[str] = set()
    stack = list(graph.sources)
    while stack:
        occ = stack.pop()
        if occ in reached:
            continue
        reached.add(occ)
        stack.extend(edge.consumer for edge in consumers[occ])
    for terminal in graph.terminals:
        if terminal not in reached:
            raise _error("INVALID_CONTRACT", "terminal is unreachable from any source", occurrence_id=terminal)
    if len(set(graph.terminals)) != len(graph.terminals):
        raise _error("INVALID_CONTRACT", "duplicate sink terminal")
    for stage in physical.stages:
        if not any(occ in reached for occ in stage.occurrences):
            raise _error("INVALID_CONTRACT", "dangling stage unreachable from sources", stage_id=stage.stage_id)

    snapshot_ids = {snapshot.source_id for snapshot in physical.sources}
    if len(snapshot_ids) != len(physical.sources):
        raise _error("INVALID_CONTRACT", "duplicate source snapshot")
    if snapshot_ids != set(graph.sources):
        raise _error("SOURCE_CHANGED", "source snapshots drift from the graph sources")
    from .dataflow_training import validate_fixed_dataset_sources
    validate_fixed_dataset_sources(graph, physical.sources)
    split_ids: set[str] = set()
    split_domains = {}
    for split in physical.splits:
        if split.source_id not in snapshot_ids:
            raise _error("SOURCE_CHANGED", "split references an unknown source snapshot", split_id=split.split_id)
        if split.split_id in split_ids:
            raise _error("INVALID_CONTRACT", "duplicate split_id", split_id=split.split_id)
        split_ids.add(split.split_id)
        if physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
            previous = split_domains.setdefault(split.source_id, split.required_domain)
            if previous != split.required_domain:
                raise _error('INVALID_CONTRACT', 'Sealed source splits disagree on access domain')
    if physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9') and set(split_domains) != snapshot_ids - refs:
        raise _error('SOURCE_CHANGED', 'Sealed splits must cover every executable source, including empty sources')

    # Re-derive source-only waves from the original sealed source facts. Every
    # other memory consumer still needs all logical targets simultaneously.
    by_id = {stage.stage_id: stage for stage in physical.stages}
    members = [key for group in physical.residency.simultaneous_groups for key in group]
    if (len(members) != len(set(members)) or set(members) != set(by_id)
            or any(not group for group in physical.residency.simultaneous_groups)):
        raise _error('INVALID_CONTRACT', 'Residency must cover each original stage exactly once')
    reservation = None
    if physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
        # A digest binds the supplied claims, not their consistency. A memory
        # channel still needs both endpoints in the same runnable cohort even
        # when a caller supplies a newly digested, otherwise valid plan.
        cohorts = {key: index for index, group in enumerate(physical.residency.simultaneous_groups)
                   for key in group}
        for edge in graph.edges:
            if (modes[edge.edge_id] == _MEMORY_MODE
                    and cohorts[owner[edge.producer].stage_id] != cohorts[owner[edge.consumer].stage_id]):
                raise _error('INVALID_CONTRACT', 'Sealed memory channel crosses its runnable cohort')
        required = (sum(edge.storage_bytes for edge in physical.exchanges
                        if edge.chunk_domain_id is None and edge.mode in _DURABLE_MODES)
                    + sum(chunk.max_pending_chunks * chunk.max_chunk_spill_bytes
                          for chunk in physical.chunk_policies.values())
                    + (physical.checkpoint_storage_bytes or 0)
                    + _kernel_spill_reservation(physical.stages, physical.residency.simultaneous_groups,
                        chunk_stages={stage.stage_id for stage in physical.stages
                            if any(set(stage.occurrences).intersection(chunk.occurrences)
                                   for chunk in physical.chunk_policies.values())},
                        source_widths=_source_widths(physical.stages, physical.sources)))
        if required != physical.residency.required_spill_bytes or required > physical.bounds.max_spill_bytes:
            raise _error('INVALID_CONTRACT', 'Sealed spill differs from original exchange, domain and checkpoint storage')
        # The publication owner interprets T=C+O+S+H. H is never available to
        # ordinary control or publication and is not added again here.
        checkpoint_workspace = physical.residency.checkpoint_workspace_bytes
        if not physical.chunk_policies and checkpoint_workspace not in (None, 0):
            raise _error('INVALID_CONTRACT', 'Whole plan has no independent checkpoint workspace proof')
        if physical.chunk_policies and checkpoint_workspace is None:
            raise _error('INVALID_CONTRACT', 'Historical chunk plan lacks an explicit checkpoint workspace proof')
        from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
        reservation = PublicationReservation(graph, physical.stages, physical.bounds,
            declared=physical.residency.control_reserved_bytes,
            checkpoint_workspace_bytes=checkpoint_workspace,
            operator_workspace_bytes=(physical.operator_checkpoint or {}).get('driver_workspace_bytes', 0))
    source_widths = _source_widths(physical.stages, physical.sources)
    chunk_occurrences = {occ for chunk in physical.chunk_policies.values() for occ in chunk.occurrences}
    chunk_stages = {stage.stage_id for stage in physical.stages
                    if set(stage.occurrences).intersection(chunk_occurrences)}
    for keys in physical.residency.simultaneous_groups:
        group = tuple(by_id[key] for key in keys)
        counts = {stage.stage_id: _resident_replicas(stage, group,
                  chunk_stages=chunk_stages, source_widths=source_widths) for stage in group}
        if any(stage.stage_id not in chunk_stages and stage.replica_target != counts[stage.stage_id]
               for stage in group):
            raise _error('INVALID_CONTRACT', 'Sealed replica targets differ from proved source and consumer concurrency')
        if (physical.policy.max_active_workers is not None
                and sum(counts.values()) > physical.policy.max_active_workers):
            raise _error('INVALID_CONTRACT', 'Sealed memory cohort exceeds its original active worker ceiling')
        if physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
            reserved = (reservation.reserved(keys) if reservation is not None
                        else physical.residency.control_reserved_bytes)
            footprint = sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes'])
                            * counts[stage.stage_id] for stage in group)
            if footprint + reserved > physical.bounds.max_resident_bytes:
                raise _error('INVALID_CONTRACT', 'Sealed cohort exceeds its original resident memory budget')
            from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
            ceiling = sealed_execution_ceilings(graph).get('cpu_millis')
            if ceiling is not None and sum(stage.profile.requests['cpu_millis'] * counts[stage.stage_id]
                                           for stage in group) > ceiling:
                raise _error('INVALID_CONTRACT', 'Sealed cohort exceeds its original CPU ceiling')

    if _RECOVERY_STRENGTH[physical.recovery] < _RECOVERY_STRENGTH[physical.policy.required_recovery]:
        raise _error("INVALID_CONTRACT", "recovery guarantee weaker than required_recovery")

    scope_ids: set[str] = set()
    for scope in physical.scopes:
        if scope.scope_id in scope_ids:
            raise _error("INVALID_CONTRACT", "duplicate scope_id", scope_id=scope.scope_id)
        scope_ids.add(scope.scope_id)
        exchange = sealed_scopes.get(scope.scope_id)
        if exchange is None:
            raise _error("INVALID_CONTRACT", "scope has no sealed exchange", scope_id=scope.scope_id)
        if tuple(scope.membership) != exchange.producer_partitions:
            raise _error("INVALID_CONTRACT", "scope membership must equal the finite producer set", scope_id=scope.scope_id)
    if scope_ids != set(sealed_scopes):
        raise _error("INVALID_CONTRACT", "every sealed exchange needs a complete finite scope")

    if graph.jobs:
        from .dataflow_training import validate_model_delivery
        validate_model_delivery(physical)

    if physical.constants_ref is None:
        raise _error("INVALID_CONTRACT", "physical plan lacks constants_ref")
    if compute_physical_digest(physical) != physical.plan_id:
        raise _error("INVALID_CONTRACT", "plan_id does not match the canonical physical projection")
    if completion_bound and physical.schema in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
        if physical.schema != 'demiflow.physical_dataflow.v9':
            raise _error('INCOMPATIBLE_HISTORY', 'New execution requires sealed v9 control and physical composition proofs')
        from .dataflow_compositions import validate_physical_compositions
        validate_physical_compositions(graph, physical)
        validate_whole_completion_bounds(graph, physical)


def _refine_source_partitions(
    graph: DataflowGraph,
    stages: tuple[StageSpec, ...],
    splits: tuple[SourceSplit, ...],
    snapshots: tuple[SourceSnapshot, ...],
    policy: RuntimePolicy,
    bounds: Bounds,
    width: int | None = None,
) -> tuple[StageSpec, ...]:
    sources = {snapshot.source_id: snapshot for snapshot in snapshots}
    by_source: dict[str, int] = {}
    for split in splits:
        by_source[split.source_id] = by_source.get(split.source_id, 0) + 1
    refined = []
    for stage in stages:
        source_occ = next((occ for occ in stage.occurrences if occ in sources), None)
        count = by_source.get(source_occ, 0) if source_occ else 0
        if source_occ is None or count == 0:
            refined.append(stage)
            continue
        if count > bounds.max_partitions:
            raise _error("BUDGET_EXCEEDED", "source splits exceed max_partitions", source_id=source_occ)
        node = next(n for n in graph.nodes if n.occurrence_id == source_occ)
        replica_min, replica_target, replica_max = _replica_bounds(node, count, policy)
        if width is not None:
            replica_target, replica_max = min(replica_target, width), min(replica_max, width)
        # Every original split keeps a logical bucket. Width only limits live
        # readers; residency proves whether all required consumers can advance.
        refined.append(replace(
            stage,
            partitions=_partition_ids(stage.stage_id, count),
            replica_min=replica_min,
            replica_target=replica_target,
            replica_max=replica_max,
        ))
    return tuple(refined)


def _bounded_resident_handoffs(graph, snapshots, stages, exchanges, bounds, finite_spool_bound):
    """Prove a small, fully consumed row chain can park around a resident owner.

    This optional whole-work layout does not replace incremental parking for
    unknown streams, bounded collectors, branches, or unverified row counts.
    Its storage proof covers new spools, including the materialized terminal;
    existing objects and effect records still require the original run admission.
    """
    if (finite_spool_bound is None or len(graph.sources) != 1 or len(graph.terminals) != 1 or graph.jobs or graph.value_edges
            or any('graph_route' in node.kernel.configuration or 'graph_result' in node.kernel.configuration
                   for node in graph.nodes)):
        return {}, 0
    nodes = _node_map(graph)
    consumers, producers, _ = _adjacency(graph)
    terminal = nodes[graph.terminals[0]]
    if terminal.kernel.kind != 'materialize':
        return {}, 0
    snapshot = next((item for item in snapshots if item.source_id == graph.sources[0]), None)
    # These two identities come from actual immutable source membership.
    # Materialized row_count can instead be a caller hint, so it is not proof.
    if (snapshot is None or not snapshot.finite or snapshot.replay != 'seek'
            or snapshot.kind not in {'items', 'range'}):
        return {}, 0
    rows = snapshot.immutable_identity.get('count')
    if type(rows) is not int or not 0 <= rows <= bounds.max_output_rows:
        return {}, 0
    resident = []
    for occurrence in _topo_order(graph):
        node = nodes[occurrence]
        if (len(producers[occurrence]) != (0 if occurrence in graph.sources else 1)
                or len(consumers[occurrence]) != (0 if occurrence in graph.terminals else 1)):
            return {}, 0
        if occurrence in graph.sources or occurrence in graph.terminals:
            continue
        if not _independent_row_work(node):
            return {}, 0
        facts = node.kernel.configuration['execution_contract']
        if facts['output_cardinality'] not in {'one', 'at_most_one'} or node.kernel.configuration.get('material_output'):
            return {}, 0
        if facts['instance_scope'] == 'instance':
            resident.append(occurrence)
        elif node.kernel.effect != 'pure':
            return {}, 0
    # No downstream callback or early collector delays a failure until after
    # all paid work. The only resident owner feeds the full materialization.
    if len(resident) != 1 or consumers[resident[0]][0].consumer != terminal.occurrence_id:
        return {}, 0
    stage = next(item for item in stages if resident[0] in item.occurrences)
    if len(stage.partitions) <= stage.replica_target:
        return {}, 0
    members = set(stage.partitions)
    adjacent = [edge for edge in exchanges if members.intersection(edge.producer_partitions)
                or members.intersection(edge.consumer_partitions)]
    if not adjacent or any(edge.mode != _MEMORY_MODE or edge.routing not in {'forward', 'rebalance', 'hash'}
                           for edge in adjacent):
        return {}, 0
    required = {edge.edge_id: finite_spool_bound(rows, len(edge.producer_partitions), bounds)
                for edge in adjacent}
    # This chain has no layout-changing operation. The target has one forest
    # per real terminal partition, including empty partitions.
    target = next(item for item in stages if terminal.occurrence_id in item.occurrences)
    terminal_bytes = (finite_spool_bound(rows, len(target.partitions), bounds)
                      + (rows + 2 * len(target.partitions) + 1) * bounds.max_control_bytes)
    return required, terminal_bytes


def _select_budgeted_residency(graph, snapshots, stages, exchanges, *, hosts, bounds, policy,
                              finite_spool_bound=None, source_domains=None, constants_ref=None, composition_graph=None,
                              checkpoint_fit=None, full_width=False):
    """Choose new-plan transport; never reinterpret an already sealed exchange.

    Return selected stages, exchanges and residency together. Smaller activity
    targets retain every logical partition; only the original solver proves
    they fit. If no such candidate fits, checkpointable boundaries may park a
    bounded durable window. Whole memory cohorts retain their actual demand.
    """
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    ceilings = sealed_execution_ceilings(graph)
    cpu_ceiling = ceilings.get('cpu_millis')
    from demiflow.execution.scheduler.dataflow_publication_budget import graph_workspace_bytes
    publication = graph_workspace_bytes(graph)
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    reservation = PublicationReservation(graph, stages, bounds)
    preferred_targets = {stage.stage_id: stage.replica_target for stage in stages}
    # Transport trials often retain the exact same immutable stage. Keep only
    # its last original fixed-inventory proof, bounded by this layout's stages.
    fixed_inventory = {}

    def solve_candidate(candidate, selected_exchanges, **arguments):
        # Candidate selection must include the same fixed inventory that 09
        # will require at birth. Return the ordinary plan: compositions own
        # these bytes at final sealing, so charging them into StageSpec would
        # charge them a second time there. Pure component planning without an
        # original constants reference still has no execution eligibility.
        if constants_ref is not None:
            from .dataflow_compositions import physical_instance_overhead
            charged = []
            for stage in candidate:
                prior = fixed_inventory.get(stage.stage_id)
                if prior is not None and prior[0] == stage:
                    fixed = prior[1]
                else:
                    fixed = physical_instance_overhead(composition_graph if composition_graph is not None else graph,
                        (stage,), bounds=bounds, constants_ref=constants_ref)
                    fixed_inventory[stage.stage_id] = (stage, fixed)
                charged.append(replace(stage, resident_bytes=stage.resident_bytes + fixed,
                    work_buffer_bytes=(stage.work_buffer_bytes + fixed
                        if stage.work_buffer_bytes is not None else None),
                    profile=replace(stage.profile, requests={**stage.profile.requests,
                        'memory_bytes': stage.profile.requests['memory_bytes'] + fixed})))
            solve_residency(tuple(charged), selected_exchanges, **arguments)
        result = solve_residency(candidate, selected_exchanges, **arguments)
        if checkpoint_fit is not None and len(selected_exchanges) == len(graph.edges):
            # A live cohort must fit its independent checkpoint owners too.
            # Feed that refusal into this same transport/replica search;
            # otherwise a business-only winner masks a legal finite layout.
            # Final composition still seals the complete chosen windows once.
            checkpoint_fit(candidate, selected_exchanges)
        return result

    def restore_independent_targets(selected_stages, selected_exchanges, residency):
        # Shrinking a failed live-memory cohort is only one placement attempt.
        # Once finite/durable handoff splits it, its isolated stages may again
        # afford their original parallel preference. Re-prove the whole plan
        # before sealing those waves; never use slack from future worker exit.
        independent = {group[0] for group in residency.simultaneous_groups if len(group) == 1}
        for index, stage in enumerate(selected_stages):
            target = preferred_targets[stage.stage_id]
            while stage.stage_id in independent and target > stage.replica_target:
                candidate = (*selected_stages[:index], replace(stage, replica_target=target),
                             *selected_stages[index + 1:])
                try:
                    proof = solve_candidate(candidate, selected_exchanges, hosts=hosts, bounds=bounds,
                        max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
                        publication_workspace_bytes=publication,
                        publication_reservation=PublicationReservation(graph, candidate, bounds),
                        source_domains=source_domains, source_snapshots=snapshots)
                except DataflowError as error:
                    if error.code != 'RESOURCE_INFEASIBLE':
                        raise
                    target //= 2
                else:
                    selected_stages, residency = candidate, proof
                    break
        return selected_stages, selected_exchanges, residency
    try:
        return stages, exchanges, solve_candidate(stages, exchanges, hosts=hosts, bounds=bounds,
                                         max_active_workers=policy.max_active_workers,
                                         max_cpu_millis=cpu_ceiling, publication_workspace_bytes=publication,
                                         publication_reservation=reservation, source_domains=source_domains, source_snapshots=snapshots)
    except DataflowError as original:
        if full_width or original.code != "RESOURCE_INFEASIBLE" or any(e.routing == 'adaptive' for e in exchanges):
            raise
        # Target is simultaneous instance preference, not logical membership.
        # Keep every original partition and route while trying each smaller
        # preference in stable stage order. The same solver still counts real P
        # for a whole memory cohort; lowering target cannot hide that demand.
        while any(stage.replica_target > stage.replica_min for stage in stages):
            for index, stage in enumerate(stages):
                if stage.replica_target == stage.replica_min:
                    continue
                stages = (*stages[:index], replace(stage,
                    replica_target=max(stage.replica_min, stage.replica_target // 2)),
                    *stages[index + 1:])
                reservation = PublicationReservation(graph, stages, bounds)
                try:
                    selected = solve_candidate(stages, exchanges, hosts=hosts, bounds=bounds,
                        max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
                        publication_workspace_bytes=publication, publication_reservation=reservation,
                        source_domains=source_domains, source_snapshots=snapshots)
                except DataflowError as failure:
                    if failure.code != 'RESOURCE_INFEASIBLE':
                        raise
                    original = failure
                else:
                    return stages, exchanges, selected
        # Temporal scheduling cannot manufacture a missing device or make one
        # indivisible stage fit. Preserve that real admission error rather than
        # masking it with the disk cost of an irrelevant durable fallback.
        try:
            solve_candidate(stages, (), hosts=hosts, bounds=bounds,
                            max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
                            publication_workspace_bytes=publication, publication_reservation=reservation, source_domains=source_domains, source_snapshots=snapshots)
        except DataflowError:
            raise
        eligible = (all(s.replay != "attempt_only" for s in snapshots)
                    and all(n.kernel.state != "nonrecoverable" for n in graph.nodes))
        owners = _partition_owner(stages)
        candidates = [e for e in exchanges if e.mode == _MEMORY_MODE
                      and not e.reason.startswith(_COMPLETE_INPUT_MEMORY_REASON)
                      and owners[e.producer_partitions[0]].stage_id != owners[e.consumer_partitions[0]].stage_id]
        if bounds.max_spill_bytes > 0:
            # Finish a real finite source before starting its downstream
            # resident cohort. This does not park or restore any callback:
            # a nonrecoverable downstream owner still runs one whole lifetime.
            nodes = _node_map(graph)
            finite_sources = {source.source_id for source in snapshots if source.finite
                              and source.immutable_identity.get('independent_completion') is True}
            source_stages = {stage.stage_id for stage in stages if all(
                occurrence in finite_sources and nodes[occurrence].kind == 'source'
                and nodes[occurrence].kernel.effect == 'pure'
                and nodes[occurrence].kernel.state == 'none' for occurrence in stage.occurrences)}
            graph_edges = {edge.edge_id: edge for edge in graph.edges}
            # Batch publication consumes the original incremental stream;
            # completing a source first must not change its fixed batch edge
            # into the whole-write protocol.
            material = {edge.edge_id for edge in candidates
                        if owners[edge.producer_partitions[0]].stage_id in source_stages
                        and not (nodes[graph_edges[edge.edge_id].consumer].kernel.kind == 'WriteOp'
                            and nodes[graph_edges[edge.edge_id].consumer].kernel.configuration.get('commit_scope') == 'batch')}
            if material:
                proposal = _share_exchange_storage(tuple(replace(edge,
                    mode='finite_sealed', scope_id='scope-' + edge.edge_id,
                    storage_bytes=bounds.max_spill_bytes,
                    reason='independent_source_completion;' + edge.reason)
                    if edge.edge_id in material else edge for edge in exchanges), bounds,
                    stages=stages, snapshots=snapshots)
                try:
                    selected = solve_candidate(stages, proposal, hosts=hosts, bounds=bounds,
                        max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
                        publication_workspace_bytes=publication, publication_reservation=reservation, source_domains=source_domains, source_snapshots=snapshots)
                except DataflowError as failure:
                    if failure.code != 'RESOURCE_INFEASIBLE':
                        raise
                else:
                    return restore_independent_targets(stages, proposal, selected)
        if not eligible or not candidates or bounds.max_spill_bytes <= 0:
            raise _error("RESOURCE_INFEASIBLE",
                         "memory group cannot fit and its source/state cannot safely park", **original.context) from original
        nodes = _node_map(graph)
        edges = {edge.edge_id: edge for edge in graph.edges}
        # For a finite, fully materialized action a shared actor can finish
        # one lifetime between two bounded spools. Parking its worker per
        # window would repeatedly close and recreate the same declared owner.
        shared_stages = {stage.stage_id for stage in stages if any(
            nodes[occ].kernel.configuration.get('shared_actor') for occ in stage.occurrences)}
        terminals = (nodes[occ].kernel for occ in graph.terminals)
        complete_action = all(s.finite for s in snapshots) and all(
            kernel.kind in {'materialize', 'take_all'} for kernel in terminals)
        resident_spools, terminal_spool = _bounded_resident_handoffs(
            graph, snapshots, stages, exchanges, bounds, finite_spool_bound)
        def park(exchange, reason):
            producer = nodes[edges[exchange.edge_id].producer].kernel
            # A finite kernel emits its complete result inside finish(). An
            # absent consumer cannot ACK a per-row durable window, and parking
            # halfway through that invocation cannot snapshot its generator.
            # Use the existing bounded finite spool/EOI proof for this natural
            # boundary. Incremental and effectful kernels keep their original
            # checkpoint/ACK protocol. Only newly compiled plans select here.
            finite = (producer.effect == "pure" and bool(producer.inputs)
                      and all(port.requirement == "finite_complete" for port in producer.inputs))
            if complete_action and shared_stages.intersection((
                    owners[exchange.producer_partitions[0]].stage_id,
                    owners[exchange.consumer_partitions[0]].stage_id)):
                finite = True
            mode = "finite_sealed" if finite else "durable_incremental"
            return replace(exchange, mode=mode,
                scope_id="scope-" + exchange.edge_id if finite else None,
                credit_rows=min(256, bounds.max_pending_events, ceilings.get('inflight_rows', 256)),
                storage_bytes=(bounds.max_spill_bytes if finite else
                               min(bounds.max_spill_bytes, exchange.credit_bytes * 8)),
                reason=f"{mode}:{reason}{_PARKED_TAG}" +
                       ("finite_completion;" if finite else "checkpointed_parking;") + exchange.reason)

        # Park only the memory edges inside the group the solver could not
        # place, then ask it again. A group that fits keeps its live memory
        # transport: parking it would only add checkpointed handoffs of a
        # bounded window between stages that could have run together.
        current, failure = tuple(exchanges), original
        while True:
            reason = ("active_worker_budget" if failure.context.get('resource') == 'max_active_workers'
                      else "resident_budget")
            pending = [e for e in current if e in candidates]
            local = [e for e in pending if {owners[e.producer_partitions[0]].stage_id,
                     owners[e.consumer_partitions[0]].stage_id} <= _memory_group(
                         stages, current, failure.context.get('group_first_stage'))]
            parked = set(local or pending)
            if not parked:
                raise failure
            current = _share_exchange_storage(tuple(park(e, reason) if e in parked else e
                                                    for e in current), bounds, stages=stages, snapshots=snapshots)
            selected = current
            # Change both sides together only after the original placement has
            # selected them for parking. Unknown or insufficient storage keeps
            # the existing incremental layout, without weakening its limits.
            if resident_spools and all(edge.mode == 'durable_incremental' for edge in current
                                       if edge.edge_id in resident_spools):
                proposal = tuple(replace(edge, mode='finite_sealed', scope_id='scope-' + edge.edge_id,
                    storage_bytes=resident_spools[edge.edge_id],
                    credit_bytes=min(edge.credit_bytes, resident_spools[edge.edge_id]),
                    reason=f'finite_sealed:{reason}{_PARKED_TAG}bounded_resident_whole;' + edge.reason)
                    if edge.edge_id in resident_spools else edge for edge in current)
                total = terminal_spool + sum(edge.storage_bytes for edge in proposal if edge.mode in _DURABLE_MODES)
                if total <= bounds.max_spill_bytes:
                    selected = proposal
            try:
                result = solve_candidate(stages, selected, hosts=hosts, bounds=bounds,
                                                max_active_workers=policy.max_active_workers,
                                                max_cpu_millis=cpu_ceiling, publication_workspace_bytes=publication,
                                                publication_reservation=reservation, source_domains=source_domains, source_snapshots=snapshots)
                return restore_independent_targets(stages, selected, result)
            except DataflowError as exc:
                if exc.code != "RESOURCE_INFEASIBLE":
                    raise
                failure = exc


_PARKED_TAG = "_requires_"


def _parked_edges(physical):
    """Edges the selection parked because their memory group did not fit."""
    return sum(1 for edge in physical.exchanges
               if edge.chunk_domain_id is None
               and edge.reason.split(':', 1)[-1].startswith(('resident_budget' + _PARKED_TAG,
                                                            'active_worker_budget' + _PARKED_TAG)))


def _narrower_source_plan(graph, snapshots, splits, selected, arguments):
    """Read a source with fewer simultaneous readers while preserving every bucket.

    Only consulted when the full-width selection parked an edge or found no
    layout. Each narrower width (halving) is a fresh selection by the same
    solver; the widest one that parks fewer edges than the best so far wins,
    and a width that parks nothing ends the search. A parked window moves a
    bounded number of rows per checkpoint, relaunching its stages each time.
    """
    policy = arguments['policy']
    counts = {}
    for split in splits:
        counts[split.source_id] = counts.get(split.source_id, 0) + 1
    # The full proposal retains logical P, even above simultaneous replicas.
    # Start from that actual width; pre-capping then halving skipped the widest
    # legal candidate when a replica ceiling first forced a whole-cohort split.
    width = max(counts.values(), default=1)
    best, parked = None, (_parked_edges(selected) if selected is not None else None)
    while width > 1 and parked != 0:
        width //= 2
        try:
            candidate = _compile_physical(graph, snapshots, splits, **arguments,
                                          _measured_relational=False, _source_width=width)
        except DataflowError as exc:
            if exc.code != 'RESOURCE_INFEASIBLE':
                raise
            continue
        count = _parked_edges(candidate)
        if parked is None or count < parked:
            best, parked = candidate, count
    return best


def _memory_group(stages, exchanges, first_stage):
    """The stages joined to ``first_stage`` by memory edges (empty if unnamed)."""
    if first_stage is None:
        return set()
    owners = _partition_owner(stages)
    neighbours = {}
    for exchange in exchanges:
        if exchange.mode == _MEMORY_MODE:
            a = owners[exchange.producer_partitions[0]].stage_id
            b = owners[exchange.consumer_partitions[0]].stage_id
            neighbours.setdefault(a, set()).add(b)
            neighbours.setdefault(b, set()).add(a)
    group, pending = set(), [first_stage]
    while pending:
        stage = pending.pop()
        if stage not in group:
            group.add(stage)
            pending.extend(neighbours.get(stage, ()))
    return group


def _join_arrow_snapshots(graph, snapshots, splits, stages):
    """Keep a fixed Lance probe columnar up to a co-located finite hash join."""
    from .dataflow_compile import _plain
    from ..execution.contracts.relational_region import TYPED_JOIN_SUFFIX
    if len(stages) == 1 and stages[0].stage_id.endswith(TYPED_JOIN_SUFFIX):
        return tuple(replace(source, immutable_identity={**_plain(source.immutable_identity),
            'record_carrier_v1': 'mapped_arrow'}) for source in snapshots)
    # The probe reaches this one worker directly, in source order. A hash
    # exchange, a UDF, a fork or another consumer may need the original row.
    if (graph.jobs or len(graph.nodes) != 4 or len(graph.edges) != 3 or len(snapshots) != 2
            or len(splits) != 2 or len(stages) != 1 or len(stages[0].partitions) != 1):
        return snapshots
    nodes = _node_map(graph)
    for edge in graph.edges:
        join = nodes[edge.consumer].kernel
        if (edge.input_port == 'left' and nodes[edge.producer].kernel.kind == 'lance'
                and join.kind == 'join' and join.configuration.get('how', 'inner') in ('inner', 'semi')
                and len(join.configuration.get('on', ())) == 1):
            return tuple(replace(source, immutable_identity={**_plain(source.immutable_identity),
                'record_carrier_v1': 'arrow_batch'}) if source.source_id == edge.producer else source
                         for source in snapshots)
    return snapshots


@_compilation_proofs()
def compile_physical_dataflow(
    graph: DataflowGraph,
    snapshots: tuple[SourceSnapshot, ...],
    splits: tuple[SourceSplit, ...],
    *,
    policy: RuntimePolicy,
    hosts: tuple[HostDescriptor, ...],
    bounds: Bounds,
    constants_ref: ArtifactRef,
    finite_spool_bound=None,
    node_groups=None,
    source_domains=None,
    execution=None,
    _operator_checkpoints=True,
    check_deadline=None,
    _try_local=True,
) -> PhysicalDataflow:
    """Select the original resource layout, then prove shared-call progress.

    The driver may interrupt the search at candidate/window boundaries.
    This guard cannot change the plan or extend the original startup deadline.

    New plans use independent operator checkpoints. The private legacy switch
    exists for historical-protocol verification; recovery loads the sealed plan.
    ``node_groups`` is the frozen run table supplied by the driver. A failed
    progress proof never retries with fewer partitions or a different handoff.
    A control-capacity refusal can reduce physical concurrency and reselect
    its required cohorts before the new candidate passes every original proof.
    """
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    if type(execution) is not ExecutionConfig:
        raise _error('INVALID_CONTRACT', 'Physical compilation requires the original ExecutionConfig')
    if node_groups is not None and node_groups != execution.node_groups:
        raise _error('INVALID_CONTRACT', 'Physical compilation changed the original execution group declaration')
    _validate_execution_terminals(graph)
    # This is only the owner's universal lower bound: every real carrier and
    # completion/retained proof can add costs, never remove these minima.
    # Refuse an impossible original C before querying program loading facts.
    from demiflow.execution.scheduler.driver_control import control_base_capacity, control_budget_layout
    control_budget_layout(capacity_bytes=control_base_capacity(bounds), raw_window_bytes=0)

    def prove_hosts(physical):
        # Source access is a current deployment proof. Recheck the actual
        # final groups after every optional fusion/parking choice; no fallback
        # may silently place a source on a host lacking its original access.
        from demiflow.execution.contracts.transport_requirements import transport_stage_groups
        from .dataflow_transport_candidates import shared_stage_ids
        stage_by_id = {stage.stage_id: stage for stage in physical.stages}
        _prove_host_groups(tuple(tuple(stage_by_id[key] for key in group)
                                for group in physical.residency.simultaneous_groups),
                           hosts=hosts, source_domains=source_domains, transport_groups=transport_stage_groups(physical.stages, physical.exchanges),
                           shared_stages=shared_stage_ids(physical.stages, physical.exchanges),
                           source_widths=_source_widths(physical.stages, physical.sources),
                           chunk_stages={stage.stage_id for stage in physical.stages
                               if any(set(stage.occurrences).intersection(chunk.occurrences)
                                      for chunk in physical.chunk_policies.values())})

    from .dataflow_control import seal_execution_proofs

    def finish(candidate, *, full_width=False):
        if check_deadline is not None:
            check_deadline()
        return seal_execution_proofs(graph, candidate, execution=execution, hosts=hosts,
            source_domains=source_domains, node_groups=execution.node_groups, full_width=full_width)

    def try_layout(groups, adaptive, *, reference=None, width=None, source_width=None):
        # One optional physical solve. A local refusal must not trigger the
        # normal control-width search, change transport, or displace a reader.
        from .dataflow_fusion import preserves_boundaries
        try:
            candidate = _compile_whole_physical(graph, snapshots, splits, policy=policy,
                hosts=hosts, bounds=bounds, constants_ref=constants_ref, finite_spool_bound=finite_spool_bound,
                source_domains=source_domains, execution=execution, _operator_checkpoints=True,
                check_deadline=check_deadline, _adaptive_edge=adaptive, _measured_terminal=adaptive is not None,
                _adaptive_width=width, _source_width=source_width,
                _local_groups=groups, _local_baseline=reference)
            if candidate is None or candidate.operator_checkpoint is None:
                return None
            if reference is None and (any(e.mode != _MEMORY_MODE for e in candidate.exchanges)
                    or (groups and any(s.replica_target != len(s.partitions) for s in candidate.stages))
                    or (adaptive is not None and not any(e.edge_id == adaptive.edge_id and e.routing == 'adaptive'
                                                        for e in candidate.exchanges))):
                return None
            prove_hosts(candidate)
            sealed = finish(candidate, full_width=True)
        except DataflowError as error:
            unsupported = (error.code == 'UNSUPPORTED_CAPABILITY'
                and error.context.get('resource_scope') == 'operator_checkpoint_layout')
            if not unsupported and error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                raise
            return None
        if reference is None:
            return sealed
        if not groups:
            return sealed if _same_projection_layout(reference, sealed, adaptive.edge_id) else None
        return sealed if preserves_boundaries(reference, sealed, groups, graph=graph) else None

    # The whole-chain fast path may be the only feasible plan. Keep its
    # precedence and spend the optional attempt at most once per action.
    single_field_scan = (len(graph.nodes) == 3 and len(splits) == len(snapshots) == 1
                         and snapshots[0].kind == 'lance' and policy.default_partitions > 1)
    allow_local = (_try_local and _operator_checkpoints and policy.fusion and policy.durability != 'durable'
                   and policy.max_active_workers != 1 and (len(graph.nodes) >= 4 or single_field_scan)
                   and not graph.jobs and not graph.value_edges)
    adaptive = None
    if allow_local and len(graph.sources) == 1:
        from .dataflow_fusion import local_chain
        adaptive = _preferred_adaptive_input(graph, policy, bounds)
        chain = local_chain(graph, adaptive)
        if chain:
            candidate = try_layout((chain,), adaptive)
            if candidate is not None:
                return candidate
            allow_local = False

    def optional_local(base):
        # This reference may still lack a feasible driver control layout.
        # Only a separately sealed trial can be returned from this function.
        if not allow_local or base.policy != policy or any(e.mode == 'durable_incremental' for e in base.exchanges):
            return None
        # Do not replace a finite-memory algorithm or retry adaptive admission.
        if any(port.requirement == 'finite_complete' for n in graph.nodes for port in n.kernel.inputs):
            finite = {e.edge_id for e in base.exchanges if e.mode == 'finite_sealed'}
            nodes = _node_map(graph)
            if any(e.edge_id not in finite and _input_port(nodes[e.consumer], e.input_port).requirement == 'finite_complete'
                   for e in graph.edges):
                return None
        chosen = next((e for e in base.exchanges if e.routing == 'adaptive'), None)
        edge = next((e for e in graph.edges if e.edge_id == chosen.edge_id), None) if chosen else None
        from .dataflow_fusion import local_segments
        if check_deadline is not None:
            check_deadline()
        groups = local_segments(graph, base, hosts=hosts, source_domains=source_domains)
        return try_layout(groups, edge, reference=base,
            width=len(chosen.consumer_partitions) if chosen else None) if groups else None

    # One extra solve on the original graph. Keep the established direct
    # Lookup and local-chain selection unless the full receiver group cannot fit.
    extended = _preferred_adaptive_input(graph, policy, bounds, fields=True) if (
        _operator_checkpoints and _try_local) else None
    if extended is not None:
        count = len(_adaptive_receivers(graph, extended))
        width = maximum = min(policy.default_partitions, policy.max_replicas, bounds.max_partitions)
        available = policy.max_active_workers
        # The source and run terminal each need a slot. This trial has one
        # separate stage per field. The real placement remains authoritative.
        if available and width * count + 2 > available:
            width = 2
        narrow = width < maximum
        if (count > 1 or narrow) and (not available or width * count + 2 <= available):
            source_width = 1 if available and width * count + 1 + len(splits) > available else None
            extra = try_layout((), extended, width=width, source_width=source_width)
            if extra is not None:
                return optional_local(extra) or extra

    restricted = False
    try:
        # D11: the universal (any) candidate is always proved first.
        physical = _select_physical_dataflow(graph, snapshots, splits, policy=policy,
            hosts=hosts, bounds=bounds, constants_ref=constants_ref, finite_spool_bound=finite_spool_bound,
            source_domains=source_domains, execution=execution,
            _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
    except DataflowError as error:
        allow_local = False
        if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
            raise
        arguments = dict(policy=policy, hosts=hosts, bounds=bounds, constants_ref=constants_ref,
            finite_spool_bound=finite_spool_bound, source_domains=source_domains, execution=execution,
            _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
        try:
            physical = _restricted_transport_selection(graph, snapshots, splits, error=error, **arguments)
            restricted = True
        except DataflowError as refused:
            # Never preempt a feasible native, terminal-only or parked layout.
            # One final whole layout can measure the row calls and terminal
            # together, using the original graph, bounds and checkpoint proofs.
            from .dataflow_budget import can_measure_row_chain
            if (refused is not error or not _operator_checkpoints or error.code != 'RESOURCE_INFEASIBLE'
                    or error.context.get('resource') != 'memory_bytes' or not can_measure_row_chain(graph, bounds)):
                raise
            try:
                physical = _compile_whole_physical(graph, snapshots, splits, **arguments,
                    _measured_terminal=True, _measured_relational=True)
            except DataflowError as exc:
                if exc.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                    raise
                raise refused from exc

    if source_domains is not None or restricted:
        prove_hosts(physical)
    try:
        base = finish(physical)
    except DataflowError as error:
        width = policy.max_active_workers or sum(stage.replica_max for stage in physical.stages)
        if (not _operator_checkpoints or error.code != 'RESOURCE_INFEASIBLE'
                or error.context.get('resource_scope') != 'driver_control_layout'
                or width <= 1):
            raise
        # Co-location can remove enough simultaneous completion work to
        # keep the requested width. Never retry local groups in the recursion.
        trial = optional_local(physical)
        if trial is not None:
            return trial
        # A smaller worker ceiling cannot retain an earlier, wider memory
        # cohort. Reselect it through the original pure compiler instead of
        # rejecting a legal staged layout. The finite halving search changes
        # no partitions, resource ceiling, source identity or group declaration.
        return compile_physical_dataflow(graph, snapshots, splits,
            policy=replace(policy, max_active_workers=max(1, width // 2)),
            hosts=hosts, bounds=bounds, constants_ref=constants_ref,
            finite_spool_bound=finite_spool_bound, node_groups=node_groups,
            source_domains=source_domains, execution=execution,
            _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline, _try_local=False)

    trial = optional_local(base)
    if trial is not None:
        return trial
    if (_operator_checkpoints and _try_local and extended is None and not restricted
            and policy.durability != 'durable' and len(graph.nodes) == 4
            and all(len(s.occurrences) == 1 for s in base.stages)
            and all(e.mode == _MEMORY_MODE for e in base.exchanges)):
        edge = _adaptive_input(graph, projection=True)
        spec = next((e for e in base.exchanges if edge and e.edge_id == edge.edge_id), None)
        if (spec and spec.routing == 'rebalance' and len(spec.producer_partitions) == 1
                and len(spec.consumer_partitions) > 1):
            # A known small input with no row expansion cannot exhaust
            # even one receiver's credit. Keep the cheap round-robin plan.
            source, = base.sources
            rows = source.immutable_identity.get('count') if source.kind == 'range' else None
            cardinality = _node_map(graph)[edge.producer].kernel.configuration['execution_contract']['output_cardinality']
            if (cardinality in ('one', 'at_most_one') and type(rows) is int
                    and rows <= spec.credit_rows and rows * bounds.max_row_bytes <= spec.credit_bytes):
                return base
            # Reuse the original save window and cap all prefetch at its
            # baseline. Only the choice of destination can change.
            return try_layout((), edge, reference=base, width=len(spec.consumer_partitions)) or base
    return base


def _same_projection_layout(base, candidate, edge_id):
    # Do not pay for a different placement or another physical handoff.
    def shape(plan):
        return (plan.policy, plan.residency.simultaneous_groups,
                [(s.occurrences, s.partitions, s.replica_target) for s in plan.stages],
                [(e.edge_id, e.mode, e.producer_partitions, e.consumer_partitions, e.transport_requirement,
                  e.credit_rows, e.credit_bytes, e.routing if e.edge_id != edge_id else None) for e in plan.exchanges])
    return (any(e.edge_id == edge_id and e.routing == 'adaptive' for e in candidate.exchanges)
            and shape(base) == shape(candidate))


def _restricted_transport_selection(graph, snapshots, splits, *, policy, hosts, bounds, constants_ref,
                                    finite_spool_bound, source_domains, error, execution=None, _operator_checkpoints=False,
                                    check_deadline=None):
    """Select the restricted candidate after the universal (any) proof failed.

    Only consumers whose every input is a proved native shared edge may use
    their sealed native_input_min_bytes floor. The original selector runs on a
    graph view with that floor; the result binds those edges same_host_shared
    and is revalidated against the original graph, so any edge, missing fact
    or unproved host keeps the original refusal. No effect has happened yet.
    """
    from .dataflow_transport_candidates import SHARED, native_window_graph, relieved_source_edges
    edges = relieved_source_edges(graph, snapshots=snapshots, splits=splits, bounds=bounds, hosts=hosts)
    relieved = native_window_graph(graph, edges, snapshots=snapshots, splits=splits, bounds=bounds) if edges else None
    if relieved is None:
        error.add_note('transport: no proved restricted candidate; universal any refusal retained')
        raise error
    try:
        physical = _select_physical_dataflow(relieved, snapshots, splits, policy=policy, hosts=hosts,
            bounds=bounds, constants_ref=constants_ref, finite_spool_bound=finite_spool_bound,
            source_domains=source_domains, execution=execution,
            _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
    except DataflowError as second:
        if second.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
            raise
        error.add_note('transport: proved shared candidate is also infeasible: ' + str(second))
        raise error from second
    # A positive copy saving is only a candidate fact. Small native bodies may
    # save less than their receiver shells, and final slack may restore another
    # consumer's universal floor. Restrict only inputs whose selected kernel
    # window actually needs the native proof; unrelated branches retain any.
    kernels = {node.occurrence_id: node.kernel for node in graph.nodes}
    native_windows = {occ for stage in physical.stages
                      for occ, window in (stage.kernel_memory_bytes or {}).items()
                      if window < kernels[occ].configuration.get(
                          'codec_min_bytes', kernels[occ].profile.requests['memory_bytes'])}
    required_edges = {edge.edge_id for edge in graph.edges
                      if edge.edge_id in edges and edge.consumer in native_windows}
    exchanges = tuple(replace(edge, transport_requirement=SHARED) if edge.edge_id in required_edges
                      and edge.mode == 'memory_incremental' and edge.distribution is not None
                      and edge.chunk_domain_id is None else edge for edge in physical.exchanges)
    physical = replace(physical, exchanges=exchanges, plan_id='0' * 64)
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    try:
        validate_physical_dataflow(graph, physical, progress_bound=False, completion_bound=False)
    except DataflowError as invalid:
        error.add_note('transport: restricted selection is not provable: ' + str(invalid))
        raise error from invalid
    return physical


def _bind_execution_progress(graph, physical, *, node_groups, completion_bound=True):
    """Prove actual simultaneous callback frontiers of supported streaming paths."""
    from .dataflow_policy import PREFLIGHT_BOUNDS
    from demiflow.execution.contracts.dataflow import ExecutionLimits

    if not isinstance(node_groups, Mapping):
        raise _error('INVALID_CONTRACT', 'execution groups require the frozen run mapping')
    if len(node_groups) > PREFLIGHT_BOUNDS.max_nodes:
        raise _error('BUDGET_EXCEEDED', 'execution group table exceeds the fixed run graph bound')
    for group, maximum in node_groups.items():
        ExecutionLimits(maximum, group=group)
    derived = _derive_execution_progress(graph, physical, node_groups=node_groups)
    if derived is None:
        validate_physical_dataflow(graph, physical, completion_bound=completion_bound)
        return physical
    progress, group_progress = derived
    residency = replace(physical.residency, execution_progress=progress, execution_group_progress=group_progress)
    result = replace(physical, residency=residency, plan_id='0' * 64)
    result = replace(result, plan_id=compute_physical_digest(result))
    validate_physical_dataflow(graph, result, completion_bound=completion_bound)
    return result


def _derive_execution_progress(graph, physical, *, node_groups):
    """The one pure progress rule: (node progress, group progress), or None without shared declarations.

    ``node_groups`` is the frozen run table when compiling. Sealed-plan
    verification passes None: the run caps are not sealed facts, so only the
    group cap comparisons are skipped; every declaration, cohort and count is
    still derived from the original graph and the sealed residency.
    """
    from collections import Counter, deque
    from demiflow.execution.contracts.dataflow import ExecutionLimits, execution_cohort_id
    from demiflow.execution.contracts.recovery_contract import document

    controls, declarations = {}, {}
    for node in graph.nodes:
        config = node.kernel.configuration
        declaration = config.get('control_declaration_id')
        if declaration is None:
            if config.get('node_concurrency') is not None or config.get('concurrency_group') is not None:
                raise _error('INVALID_CONTRACT', 'shared execution requires its original declaration identity')
            continue
        limits = ExecutionLimits(config['concurrency'], config.get('node_concurrency'), config.get('concurrency_group'))
        if node_groups is not None and limits.group is not None and limits.group not in node_groups:
            raise _error('INVALID_CONTRACT', 'execution group has no frozen run limit')
        if declaration in declarations and declarations[declaration] != limits:
            raise _error('INVALID_CONTRACT', 'one execution declaration has inconsistent limits')
        controls[node.occurrence_id], declarations[declaration] = (declaration, limits), limits
    if not controls:
        return None
    if node_groups is not None:
        referenced_groups = {limits.group: node_groups[limits.group]
                             for limits in declarations.values() if limits.group is not None}
        if len(referenced_groups) > physical.bounds.max_nodes:
            raise _error('BUDGET_EXCEEDED', 'execution groups exceed the original graph bound')
        document(referenced_groups, physical.bounds.max_control_bytes)

    stages = _stage_of_occurrence(physical.stages)
    cohorts = {stage: execution_cohort_id(group)
               for group in physical.residency.simultaneous_groups for stage in group}
    exchanges = {exchange.edge_id: exchange for exchange in physical.exchanges}
    nodes = _node_map(graph)
    incoming = {key: [] for key in nodes}
    outgoing = {key: [] for key in nodes}
    for edge in graph.edges:
        incoming[edge.consumer].append(edge)
        outgoing[edge.producer].append(edge)
    remaining = {key: len(edges) for key, edges in incoming.items()}
    readers = {key: len(edges) for key, edges in outgoing.items()}
    ready = deque(key for key, count in remaining.items() if not count)
    live, progress, group_progress = {}, {}, {}
    visited = 0
    scalar = {'MapOp', 'BoundMapOp', 'FilterOp', 'MapBatchesOp',
              'prompt', 'embedding', 'agent', 'fetch', 'document'}
    relay = {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp',
             'RandomSampleOp', 'LimitOp', 'RepartitionOp'}
    while ready:
        occurrence = ready.popleft()
        node = nodes[occurrence]
        active = set()
        for edge in incoming[occurrence]:
            held = live.get(edge.producer, ())
            exchange = exchanges.get(edge.edge_id)
            if held and exchange is not None and exchange.mode != _MEMORY_MODE:
                if exchange.mode != 'finite_sealed':
                    raise _error('RESOURCE_INFEASIBLE', 'shared generator has no proven completed handoff')
                held = ()
            active.update(held)
            readers[edge.producer] -= 1
            if not readers[edge.producer]:
                live.pop(edge.producer, None)
        if active and (len(incoming[occurrence]) > 1 or len(outgoing[occurrence]) > 1):
            raise _error('RESOURCE_INFEASIBLE', 'shared generator progress through branching input is unproven')
        if active and node.kind not in ('source', 'terminal') and node.kernel.kind not in scalar | relay | {'FlatMapOp'}:
            raise _error('RESOURCE_INFEASIBLE', 'shared generator progress through this kernel is unproven')
        if occurrence in controls:
            if node.kernel.kind not in scalar | {'FlatMapOp'}:
                raise _error('RESOURCE_INFEASIBLE', 'shared callback lifetime is not proven by its registered kind')
            simultaneous = active | {occurrence}
            # A lone callback needs no fixed inter-node progress reservation.
            # Scalar results hold buffers, not execution slots, downstream.
            if len(simultaneous) > 1:
                cohort = cohorts[stages[occurrence].stage_id]
                if any(cohorts[stages[item].stage_id] != cohort for item in simultaneous):
                    raise _error('RESOURCE_INFEASIBLE', 'live callbacks cross an unproven residency boundary')
                node_counts = Counter(controls[item][0] for item in simultaneous)
                group_counts = Counter(controls[item][1].group for item in simultaneous
                                       if controls[item][1].group is not None)
                for declaration, count in node_counts.items():
                    limits = declarations[declaration]
                    if limits.node is not None and count > limits.node:
                        raise _error('RESOURCE_INFEASIBLE', 'node execution cap cannot advance its live callback chain')
                    values = progress.setdefault(cohort, {})
                    values[declaration] = max(values.get(declaration, 0), count)
                for group, count in group_counts.items():
                    if node_groups is not None and count > node_groups[group]:
                        raise _error('RESOURCE_INFEASIBLE', 'execution group cannot advance its live callback chain')
                    values = group_progress.setdefault(cohort, {})
                    values[group] = max(values.get(group, 0), count)
            if node.kernel.kind == 'FlatMapOp':
                if graph.jobs or graph.value_edges:
                    raise _error('RESOURCE_INFEASIBLE', 'shared generator progress with value dependencies is unproven')
                active.add(occurrence)
        if active and len(outgoing[occurrence]) > 1:
            raise _error('RESOURCE_INFEASIBLE', 'shared generator fanout has no proven simultaneous input set')
        live[occurrence] = frozenset(active)
        visited += 1
        for edge in outgoing[occurrence]:
            remaining[edge.consumer] -= 1
            if not remaining[edge.consumer]:
                ready.append(edge.consumer)
    if visited != len(nodes):
        raise _error('INVALID_CONTRACT', 'execution progress requires an acyclic original graph')
    document({'nodes': progress, 'groups': group_progress}, physical.bounds.max_control_bytes)
    return progress, group_progress



def _validate_execution_progress(graph, physical, *, bound=True):
    """Sealed shared-call facts must equal what the original declarations prove.

    Intermediate candidates are validated before progress is bound; they must
    not carry any progress yet. The final plan must carry exactly the derived
    progress, so a stripped or altered table is refused.
    """
    if not bound:
        if physical.residency.execution_progress or physical.residency.execution_group_progress:
            raise _error('INVALID_CONTRACT', 'Execution progress is bound only on the final physical plan')
        return
    if physical.schema not in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6',
                               'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
        return  # Earlier schemas cannot carry shared execution progress (contracts PhysicalDataflow).
    derived = _derive_execution_progress(graph, physical, node_groups=None)
    progress, group_progress = derived if derived is not None else ({}, {})
    plain = lambda value: {key: dict(item) for key, item in value.items()}
    if (plain(physical.residency.execution_progress) != plain(progress)
            or plain(physical.residency.execution_group_progress) != plain(group_progress)):
        raise _error('INVALID_CONTRACT', 'Sealed execution progress differs from its original declarations')

def _preferred_adaptive_input(graph, policy, bounds, *, fields=False):
    if (policy.durability != 'durable'
            and (policy.max_active_workers is None or policy.max_active_workers >= 4)
            and min(policy.default_partitions, policy.max_replicas, bounds.max_partitions) > 1):
        return _adaptive_input(graph, fields=fields)
    return None


def _select_physical_dataflow(
    graph, snapshots, splits, *, policy, hosts, bounds, constants_ref, finite_spool_bound=None,
    source_domains=None, execution=None, _operator_checkpoints=False, check_deadline=None,
) -> PhysicalDataflow:
    """Select and seal one physical layout.

    Join and reducer kernels first get their maximum-row windows. When that
    selection must park an edge (or finds no layout), sources are first read
    with fewer simultaneous readers if that lets more stages stream together. Only when
    no layout fits at all does a second selection give the kernels that
    declared a floor that floor (and then any slack); their grant then counts
    actual bytes. If that also cannot fit, the original refusal stands.
    ``finite_spool_bound`` is the driver's passive storage-bound capability,
    taking routed rows, producer count and bounds. It performs no I/O or
    allocation. Without it, optional finite residency is not provable.
    """
    arguments = dict(policy=policy, hosts=hosts, bounds=bounds, constants_ref=constants_ref,
                     finite_spool_bound=finite_spool_bound, source_domains=source_domains, execution=execution,
                     _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
    if _operator_checkpoints:
        adaptive = _preferred_adaptive_input(graph, policy, bounds)
        if adaptive is not None:
            # Try to retain source throughput first. Only the number of
            # concurrent readers changes on retry, never the split identities.
            for width in ((None, 1) if len(splits) > 1 else (None,)):
                try:
                    return _compile_whole_physical(graph, snapshots, splits, **arguments,
                        _adaptive_edge=adaptive, _measured_terminal=True, _source_width=width)
                except DataflowError as error:
                    if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                        raise
    selected = refused = None
    try:
        selected = _compile_physical(graph, snapshots, splits, **arguments, _measured_relational=False)
    except DataflowError as exc:
        if exc.code != 'RESOURCE_INFEASIBLE':
            raise
        refused = exc
    if selected is None or _parked_edges(selected):
        narrower = _narrower_source_plan(graph, snapshots, splits, selected, arguments)
        if narrower is not None:
            selected = narrower
    if selected is None or _parked_edges(selected):
        # The terminal already declares and enforces this measured workspace.
        # Try it before parking an incremental callback chain: a finite source
        # does not prove that its downstream callbacks can finish independently.
        # The original solver, host checks and slack allocation still admit the
        # whole live group; no business row/batch or explicit grant is changed.
        measured_arguments = {**arguments, '_measured_terminal': True}
        measured = None
        try:
            measured = _compile_physical(graph, snapshots, splits, **measured_arguments)
        except DataflowError as exc:
            if exc.code != 'RESOURCE_INFEASIBLE':
                raise
        if measured is None or _parked_edges(measured):
            narrower = _narrower_source_plan(graph, snapshots, splits, measured, measured_arguments)
            if narrower is not None:
                measured = narrower
        if measured is not None and not _parked_edges(measured):
            selected = measured
    if selected is not None:
        return selected
    from demiflow.execution.contracts.relational_region import MEASURED_KINDS
    if not any(node.kernel.kind in MEASURED_KINDS and 'codec_min_bytes' in node.kernel.configuration
               for node in graph.nodes):
        raise refused
    try:
        physical = _compile_physical(graph, snapshots, splits, **arguments, _measured_relational=True)
    except DataflowError as exc:
        if exc.code == 'RESOURCE_INFEASIBLE':
            raise refused
        raise
    from demiflow.execution.contracts.relational_region import measured_relational_windows
    for occurrence, kind, granted, preferred in measured_relational_windows(graph, physical):
        _LOG.warning('Resource notice: %s %s is running with measured memory: %d of its preferred %d bytes; the plan does not '
                     'fit with maximum-size rows. This is not an execution failure; a row above about %d bytes may exceed the budget during '
                     'the run. Raise memory_bytes, or declare max_row_bytes to have the plan checked before it starts.',
                     kind, occurrence[:12], granted, preferred, bounds.max_row_bytes * granted // preferred)
    return physical


def _ordered_union_material_edges(graph, snapshots, *, all_ordered=False):
    """Original finite input material required for a non-progressing fan-in.

    A shared ancestor cannot advance its first port while its later port is
    backpressured forever. Without a local capture proof, ordinary cuts also
    cannot drain a blocked future port. Finite source snapshots permit the
    original bounded whole-material route; no source or callback is executed.
    """
    nodes = {node.occurrence_id: node for node in graph.nodes}
    incoming = {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
    memo = {}
    def ancestors(occurrence):
        if occurrence not in memo:
            values = {occurrence}
            for edge in incoming.get(occurrence, ()):
                values.update(ancestors(edge.producer))
            memo[occurrence] = values
        return memo[occurrence]
    finite = {snapshot.source_id for snapshot in snapshots if snapshot.finite}
    selected = set()
    for node in graph.nodes:
        if node.kernel.kind != 'union' or not node.kernel.configuration.get('ordered'):
            continue
        ports = {port.name: index for index, port in enumerate(node.kernel.inputs)}
        edges = sorted(incoming.get(node.occurrence_id, ()), key=lambda edge: ports[edge.input_port])
        branches = [ancestors(edge.producer) for edge in edges]
        shared = any(left & right for i, left in enumerate(branches) for right in branches[i + 1:])
        last_sources = {occ for occ in branches[-1] if nodes[occ].kind == 'source'} if branches else set()
        live_tail = not last_sources <= finite
        if not (all_ordered or shared or live_tail):
            continue
        # The final independent branch has no later port to unblock. Keep its original
        # incremental cohort; only its finite prerequisites need material.
        # Materializing that tail would destroy take/cancel on unknown streams.
        material = list(zip(edges, branches))
        if not shared and material:
            material.pop()
        sources = {occ for _, branch in material for occ in branch if nodes[occ].kind == 'source'}
        if not sources <= finite:
            raise _error('RESOURCE_INFEASIBLE',
                'Ordered fan-in needs a bounded local capture or finite original input material',
                occurrence_id=node.occurrence_id)
        selected.update(edge.edge_id for edge, _ in material)
    return selected


@dataclass
class _WholeAttempt:
    """Only a layout that actually fused a finite suffix has an unfused alternative."""
    fused_suffix: bool = False


def _compile_physical(graph, snapshots, splits, *, policy, hosts, bounds, constants_ref,
                      finite_spool_bound=None,
                      _allow_specialized_relations=True, _measured_relational=False,
                      _source_width=None, _ordered_finite=False, _measured_terminal=False, source_domains=None,
                      execution=None, _operator_checkpoints=False, check_deadline=None) -> PhysicalDataflow:
    """Compare complete whole/chunk layouts for this bounded search point.

    Whole keeps precedence on a tie. A chunk may remove a parked handoff or
    expose more independently executable row work. Its original owner proofs
    and solver must cover the full candidate before that comparison.
    """
    arguments = dict(policy=policy, hosts=hosts, bounds=bounds, constants_ref=constants_ref,
        finite_spool_bound=finite_spool_bound, _allow_specialized_relations=_allow_specialized_relations,
        _measured_relational=_measured_relational, _source_width=_source_width,
        _ordered_finite=_ordered_finite, _measured_terminal=_measured_terminal, source_domains=source_domains,
        execution=execution,
            _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
    finite_candidate = (not graph.jobs and policy.durability != 'durable'
        and any(node.kernel.inputs and all(port.requirement == 'finite_complete'
            for port in node.kernel.inputs) for node in graph.nodes))
    def compile_whole(**overrides):
        trial = _WholeAttempt()
        try:
            return _compile_whole_physical(graph, snapshots, splits, **arguments, **overrides, _trial=trial)
        except DataflowError as error:
            if (not trial.fused_suffix
                    or error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED', 'UNSUPPORTED_CAPABILITY')):
                raise
            # Co-location is optional. A combined business grant may fit a
            # host while its independent save/restore windows do not. Prove
            # the original separate owners under exactly the same ceilings.
            return _compile_whole_physical(graph, snapshots, splits, **arguments,
                **overrides, _preserve_finite_suffix=True)
    whole, refusal = None, None
    try:
        whole = compile_whole()
    except DataflowError as error:
        if not (_operator_checkpoints and finite_candidate and error.code in
                ('UNSUPPORTED_CAPABILITY', 'RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED')):
            raise
        refusal = error
    if finite_candidate:
        try:
            memory = compile_whole(_finite_memory=True)
        except DataflowError as error:
            if (error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED')
                    and not (_operator_checkpoints and error.code == 'UNSUPPORTED_CAPABILITY')):
                raise
        else:
            # Compare complete layouts, including their actual checkpoint P.
            # Removing an existing asynchronous proof is not a memory win.
            if whole is None:
                whole = memory
            elif (whole.checkpoint_storage_bytes is None or memory.checkpoint_storage_bytes is not None):
                before = sum(edge.mode in _DURABLE_MODES for edge in whole.exchanges)
                after = sum(edge.mode in _DURABLE_MODES for edge in memory.exchanges)
                whole = _prefer_completion_feasible(graph, whole, memory, preferred=after < before, execution=execution, hosts=hosts, source_domains=source_domains)
    if whole is None:
        raise refusal
    if source_domains is None or _operator_checkpoints:
        # The optional chunk transform changes logical ownership and requires
        # its own independent checkpoint proof. Keep this complete whole-work
        # candidate until that adapter exists; never reuse stale unit windows.
        return whole
    from .dataflow_chunks import _compile_chunk_candidate, prefer_chunk_candidate, _domains
    # Optional whole-cut slack is a preference of that candidate, not a
    # mandatory floor for a different chunk layout. Rebuild the same complete
    # whole baseline without that preference before applying chunk owner H/P.
    # No live grant or business maximum is changed.
    chunk_base = whole
    if whole.checkpoint_storage_bytes is None and _domains(graph, whole.stages, snapshots, splits, source_domains):
        chunk_base = _compile_whole_physical(graph, snapshots, splits, **arguments,
                                              _capture_preferences=False)
    def select_chunk(current, base):
        # Every row window must pass the final control/loading/completion
        # proof as well as the local chunk H/P proof. A rejected large window
        # does not prove that all smaller windows under the same grants fail.
        maximum = 64
        while maximum:
            candidate = _compile_chunk_candidate(graph, base, hosts=hosts,
                source_domains=source_domains, max_rows=maximum)
            if candidate is base:
                return current
            preferred = prefer_chunk_candidate(graph, current, candidate)
            selected = _prefer_completion_feasible(graph, current, candidate,
                preferred=preferred, execution=execution, hosts=hosts, source_domains=source_domains)
            if selected is candidate or not preferred:
                return selected
            maximum = max(value.max_rows for value in candidate.chunk_policies.values()) // 2
        return current
    selected = select_chunk(whole, chunk_base)
    # The optional one-worker shortcuts can consume the only reader boundary
    # before chunk evaluation. Preserve a second complete layout at this same
    # search point; never mutate the fused candidate or its partition IDs.
    if any(len(stage.occurrences) > 1 and set(stage.occurrences).intersection(graph.sources)
           for stage in whole.stages):
        unfused = partition_stages(graph, policy=policy, bounds=bounds)
        unfused = _refine_source_partitions(graph, unfused, splits, snapshots, policy, bounds, _source_width)
        if _domains(graph, unfused, snapshots, splits, source_domains):
            try:
                original_sources = _compile_whole_physical(graph, snapshots, splits, **arguments,
                                                          _preserve_chunk_sources=True, _capture_preferences=False)
                candidate = select_chunk(selected, original_sources)
            except DataflowError as error:
                if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                    raise
            else:
                selected = candidate
    return selected


def _compile_whole_physical(graph, snapshots, splits, **options):
    # Try the enlarged transport window through the very same placement,
    # native-retention, checkpoint and workspace proofs as the original.
    if (options.get('_operator_checkpoints') and options.get('_adaptive_edge') is None
            and all(s.replay == 'seek' for s in snapshots)):
        first = _full_map_input(graph)
        if first is not None:
            try:
                return _place_whole(graph, snapshots, splits, full_map_input=first, **options)
            except DataflowError as error:
                if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
                    raise
    return _place_whole(graph, snapshots, splits, full_map_input=None, **options)


def _place_whole(graph, snapshots, splits, *, policy, hosts, bounds, constants_ref, full_map_input,
                      finite_spool_bound=None,
                      _allow_specialized_relations=True, _measured_relational=False,
                      _source_width=None, _ordered_finite=False, _measured_terminal=False,
                      source_domains=None, _preserve_chunk_sources=False, _finite_memory=False, execution=None,
                      _capture_preferences=True, _finite_finish_material=False, _operator_checkpoints=False,
                      _preserve_finite_suffix=False, _adaptive_edge=None, _adaptive_width=None,
                      check_deadline=None, _trial=None, _local_groups=(), _local_baseline=None) -> PhysicalDataflow | None:
    if check_deadline is not None:
        check_deadline()
    _check_bounds(bounds)
    snapshot_ids = {snapshot.source_id for snapshot in snapshots}
    if snapshot_ids != set(graph.sources):
        raise _error("SOURCE_CHANGED", "snapshots must cover exactly the graph sources")
    from .dataflow_training import validate_fixed_dataset_sources
    validate_fixed_dataset_sources(graph, snapshots)
    for split in splits:
        if split.source_id not in snapshot_ids:
            raise _error("SOURCE_CHANGED", "split references an unknown source", split_id=split.split_id)

    from .dataflow_budget import minimum_workspace_graph, allocate_workspace_slack
    declared_graph = graph
    graph = minimum_workspace_graph(graph, bounds, allow_measured_terminal=_measured_terminal or any(
        s.replay == "attempt_only" for s in snapshots), measured_relational=_measured_relational)
    finite_memory = frozenset()
    if _finite_memory:
        from .dataflow_budget import complete_input_floor_graph
        graph, finite_memory = complete_input_floor_graph(declared_graph, graph, snapshots, splits,
                                                         bounds=bounds, policy=policy)
        if not finite_memory:
            raise _error('RESOURCE_INFEASIBLE', 'No complete finite input fits an original kernel grant')
    from .dataflow_training import physical_values, reference_only_sources
    refs = reference_only_sources(graph)
    # Version-only training inputs have no executable split, but their access
    # domain is still a required capability of this plan (infer_recovery).
    all_splits = tuple(splits)
    splits = tuple(split for split in splits if split.source_id not in refs)
    stages = partition_stages(graph, policy=policy, bounds=bounds, adaptive_input=_adaptive_edge,
                              adaptive_width=_adaptive_width)
    stages = _refine_source_partitions(graph, stages, splits, snapshots, policy, bounds, _source_width)
    # Optional co-location must fit the same caller ceiling as the original
    # allocation scope. Project capacity only for planning; real providers keep
    # their original descriptors and admission authority.
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    cpu_ceiling = sealed_execution_ceilings(graph).get('cpu_millis')
    if cpu_ceiling is not None:
        hosts = tuple(replace(host, logical_resources={**host.logical_resources,
            'cpu_millis': min(host.logical_resources.get('cpu_millis',
                host.logical_resources.get('cpu', 0) * 1000), cpu_ceiling)}) for host in hosts)
    from .dataflow_shared import colocate_shared_actors
    stages = colocate_shared_actors(graph, stages, bounds=bounds, hosts=hosts, source_domains=source_domains)
    # Whole-row-region shortcuts assume a single action sink. A v4 job or
    # materialization boundary may not be swallowed by one such region.
    independent_finite = _operator_checkpoints and any(
        any(port.requirement == 'finite_complete' for port in node.kernel.inputs) for node in graph.nodes)
    if not graph.jobs and not independent_finite:
        if not _preserve_chunk_sources:
            from .dataflow_single_worker import fuse_single_worker_dag
            stages = fuse_single_worker_dag(graph, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
            from .dataflow_fusion import fuse_single_worker_pipeline
            stages = fuse_single_worker_pipeline(graph, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
        from .dataflow_thread_fusion import fuse_thread_suffix
        stages = fuse_thread_suffix(graph, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
        from .dataflow_relational_regions import fuse_relational_regions
        stages = fuse_relational_regions(graph, stages, policy=policy, bounds=bounds, hosts=hosts,
                                        snapshots=snapshots if _allow_specialized_relations else (), source_domains=source_domains)
        from .dataflow_finite_fusion import fuse_finite_suffix
        # A proved direct-input kernel needs its original independent grant
        # and spill share. Compare that complete candidate with the ordinary
        # fused layout instead of fusing away the only proved alternative.
        stages = fuse_finite_suffix(graph, stages, policy=policy, bounds=bounds, hosts=hosts,
                                   source_domains=source_domains, preserve_occurrences=finite_memory)
    if not graph.jobs and independent_finite:
        if not _preserve_finite_suffix:
            from .dataflow_finite_fusion import fuse_finite_suffix
            # Keep finite inputs on their original sealed owners. Only the
            # finite kernel and its synchronous consumers share a Worker;
            # each still has its own independent state/progress proof.
            fused = fuse_finite_suffix(graph, stages, policy=policy, bounds=bounds, hosts=hosts,
                source_domains=source_domains, preserve_occurrences=finite_memory)
            if _trial is not None and fused != stages:
                _trial.fused_suffix = True
            stages = fused
        # Incremental suffix fusion preserves every original kernel owner;
        # only finite-region substitution lacks the independent adapter.
        from .dataflow_thread_fusion import fuse_thread_suffix
        stages = fuse_thread_suffix(graph, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
    stages = select_fusion_groups(graph, stages, policy=policy, source_domains=source_domains, hosts=hosts)
    aligned_scan = None
    if _local_groups:
        from .dataflow_fusion import group_local_stages, single_split_fields
        if _local_baseline is None and _adaptive_edge is None:
            aligned_scan = single_split_fields(graph, stages, _local_groups, splits, snapshots, policy, bounds)
            if aligned_scan is not None:
                stages = aligned_scan
            elif len(graph.nodes) == 3:
                return None
        stages = group_local_stages(graph, stages, _local_groups, hosts=hosts, source_domains=source_domains,
                                    partial=_local_baseline is not None, reference=_local_baseline)
        if stages is None:
            return None
    from .dataflow_graph_adapter import specialize_graph_stages, specialize_graph_exchanges
    stages = specialize_graph_stages(graph, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
    stages = tuple(stage for stage in stages if not refs.intersection(stage.occurrences))
    if _allow_specialized_relations and not independent_finite:
        from .dataflow_relational_regions import place_key_exclusion, place_join_probe, place_typed_join
        stages = place_join_probe(graph, snapshots, splits, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
        stages = place_key_exclusion(graph, snapshots, splits, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
        stages = place_typed_join(graph, snapshots, splits, stages, policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains)
    jobs, values = physical_values(graph, stages)
    stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds,
                                      seal_windows=False, adaptive_input=_adaptive_edge,
                                      full_map_input=full_map_input)
    if aligned_scan is not None and (len(stages) != 3 or any(len(s.partitions) != 1 for s in stages)
            or any(e.routing != 'forward' or e.keys for e in exchanges)):
        return None
    ordered_material = _ordered_union_material_edges(graph, snapshots, all_ordered=_ordered_finite)
    finite_finish_stages = {stage.stage_id for stage in stages if any(
        node.occurrence_id in stage.occurrences and any(
            port.requirement == 'finite_complete' for port in node.kernel.inputs)
        for node in graph.nodes)}
    owners = _stage_of_occurrence(stages)
    finish_material = {edge.edge_id for edge in graph.edges
        if edge.producer in owners and owners[edge.producer].stage_id in finite_finish_stages}
    exchanges = tuple(replace(edge, mode='finite_sealed', scope_id='scope-' + edge.edge_id,
        storage_bytes=bounds.max_spill_bytes,
        reason=('ordered_port_requires_finite_material;' if edge.edge_id in ordered_material
                else 'finite_finish_requires_bounded_material;') + edge.reason)
        if (edge.edge_id in ordered_material or _finite_finish_material and edge.edge_id in finish_material)
        and edge.mode != 'finite_sealed' else edge for edge in exchanges)
    # The ordered handoff adds durable owners after plan_exchanges divided
    # storage. Divide that same run ceiling again before feasibility checks.
    exchanges = _share_exchange_storage(exchanges, bounds)
    adapted = specialize_graph_exchanges(graph, stages, exchanges, bounds=bounds)
    if adapted != exchanges:
        stages, exchanges = plan_exchanges(graph, stages, policy=policy, bounds=bounds,
                                          exchange_overrides=adapted, seal_windows=False)
    if finite_memory:
        owners = _stage_of_occurrence(stages)
        eligible = {occ for occ in finite_memory if len(owners[occ].occurrences) == 1
                    and not any(edge.edge_id in ordered_material for edge in graph.edges if edge.consumer == occ)}
        edges = {edge.edge_id for edge in graph.edges if edge.consumer in eligible
                 and edge.edge_id not in ordered_material}
        # A complete finite input cannot drain between source waves. Every
        # original producer must reach its boundary before this memory cohort
        # can acknowledge a cut and recycle source-window capacity.
        producers = {owners[edge.producer].stage_id for edge in graph.edges if edge.edge_id in edges}
        for stage in stages:
            if stage.stage_id in producers and len(stage.partitions) > stage.replica_max:
                raise _error('RESOURCE_INFEASIBLE', 'Finite memory input requires its complete producer cohort')
        stages = tuple(replace(stage, replica_min=len(stage.partitions), replica_target=len(stage.partitions))
                       if stage.stage_id in producers else stage for stage in stages)
        exchanges = tuple(replace(edge, mode=_MEMORY_MODE, scope_id=None, storage_bytes=0,
                                  reason=_COMPLETE_INPUT_MEMORY_REASON + edge.reason)
                          if edge.edge_id in edges else edge for edge in exchanges)
        from .dataflow_budget import bind_finite_spill
        stages = bind_finite_spill(declared_graph, stages, exchanges, snapshots, splits,
                                   bounds=bounds, policy=policy)
        exchanges = _share_exchange_storage(exchanges, bounds, stages=stages, snapshots=snapshots)
    if _local_baseline is not None and _local_baseline.scopes:
        # A smaller checkpoint may free spill capacity. Leave it unassigned
        # rather than widening the original finite handoffs. If the solver
        # must shrink a handoff, the final comparison will reject this plan.
        caps = {e.edge_id: e.storage_bytes for e in _local_baseline.exchanges}
        exchanges = tuple(replace(e, storage_bytes=caps[e.edge_id])
                          if e.mode == 'finite_sealed' and caps[e.edge_id] < e.storage_bytes else e
                          for e in exchanges)
    if _local_baseline is not None:
        # A larger combined work buffer must not silently increase prefetch
        # at an external endpoint. Final layout binding may still refuse it.
        from .dataflow_fusion import _write_projection_shift
        prior = {e.edge_id: e for e in _local_baseline.exchanges}
        shift = _write_projection_shift(graph, _local_baseline)
        if shift and _local_groups == (shift.members,):
            left, right = prior[shift.before], prior[shift.after]
            prior[shift.after] = replace(right, credit_rows=min(left.credit_rows, right.credit_rows),
                                         credit_bytes=min(left.credit_bytes, right.credit_bytes))
        exchanges = tuple(replace(e, credit_bytes=min(e.credit_bytes, prior[e.edge_id].credit_bytes),
                                  credit_rows=min(e.credit_rows, prior[e.edge_id].credit_rows))
                          if e.producer_partitions != e.consumer_partitions else e for e in exchanges)
    graph_requested_exchanges = exchanges
    checkpoint_fit = None
    if _operator_checkpoints:
        from .operator_checkpoints import admit_operator_checkpoint_windows
        fixed_window = None
        if _local_baseline is not None:
            limits = next(iter(_local_baseline.operator_checkpoint['units'].values()))['limits']
            fixed_window = (limits.get('format_capacity_bytes'), limits['output_rows'])
        admitted = None
        def checkpoint_fit(candidate, selected_exchanges):
            # Retain only the last successful pure query in this compilation.
            # If completion fitting leaves that same layout intact, sealing
            # consumes its exact result instead of repeating the full search.
            # A changed stage or transport requires a fresh complete proof.
            nonlocal admitted
            if admitted is None or admitted[:2] != (candidate, selected_exchanges):
                proof = admit_operator_checkpoint_windows(declared_graph, graph, candidate, selected_exchanges,
                    hosts=hosts, bounds=bounds, policy=policy, sources=snapshots, splits=splits,
                    constants_ref=constants_ref, source_domains=source_domains, check_deadline=check_deadline,
                    fixed_window=fixed_window, bounded_format=aligned_scan is not None or _adaptive_width is not None)
                admitted = (candidate, selected_exchanges, proof)
            return admitted[2]
    try:
        stages, exchanges, residency = _select_budgeted_residency(
            graph, snapshots, stages, exchanges, hosts=hosts, bounds=bounds, policy=policy,
            finite_spool_bound=finite_spool_bound, source_domains=source_domains,
            constants_ref=constants_ref if execution is not None else None, composition_graph=declared_graph,
            checkpoint_fit=checkpoint_fit, full_width=bool(_local_groups))
    except DataflowError as exc:
        from ..execution.contracts.relational_region import (
            JOIN_PROBE_SUFFIX, KEY_BATCH_ARROW_SUFFIX, OFFSET_PREFIX, TYPED_JOIN_SUFFIX,
        )
        specialized_suffixes = (KEY_BATCH_ARROW_SUFFIX, JOIN_PROBE_SUFFIX, TYPED_JOIN_SUFFIX)
        if _local_baseline is not None or not _allow_specialized_relations or exc.code != 'RESOURCE_INFEASIBLE' or not any(
                s.stage_id.startswith(OFFSET_PREFIX) or s.stage_id.endswith(specialized_suffixes) for s in stages):
            raise
        # A larger optional stage may not coexist with other mandatory
        # reservations. Retry only this fresh physical choice, before sealing.
        return _compile_whole_physical(declared_graph, snapshots, all_splits, policy=policy, hosts=hosts, bounds=bounds,
                                 constants_ref=constants_ref, finite_spool_bound=finite_spool_bound,
                                 _allow_specialized_relations=False,
                                 _measured_relational=_measured_relational, _source_width=_source_width,
                                 _ordered_finite=_ordered_finite, _measured_terminal=_measured_terminal,
                                 source_domains=source_domains, _preserve_chunk_sources=_preserve_chunk_sources,
                                 _finite_memory=_finite_memory, execution=execution,
                                 _finite_finish_material=_finite_finish_material, _operator_checkpoints=_operator_checkpoints,
                                 _preserve_finite_suffix=_preserve_finite_suffix,
                                 check_deadline=check_deadline, _trial=_trial)
    from .dataflow_training import relax_model_exchanges
    stages, exchanges, residency = relax_model_exchanges(graph, stages, exchanges, residency,
        policy=policy, bounds=bounds, hosts=hosts, source_domains=source_domains,
        protected_edges=ordered_material, source_snapshots=snapshots, checkpoint_fit=checkpoint_fit)
    from .dataflow_graph_adapter import pack_graph_residency
    exchanges, residency = pack_graph_residency(graph, stages, exchanges, residency,
        requested=graph_requested_exchanges, hosts=hosts, bounds=bounds, policy=policy, source_domains=source_domains, source_snapshots=snapshots)
    from .dataflow_graph_adapter import tighten_graph_credits
    exchanges = tighten_graph_credits(graph, exchanges, bounds=bounds)
    from .dataflow_graph_adapter import constrain_graph_storage
    constrained = constrain_graph_storage(graph, exchanges)
    if constrained != exchanges:
        # Automatic durable parking must not discard an explicit graph limit.
        # Keep the same sole solver's sealed spill/accounting facts consistent.
        exchanges = _share_exchange_storage(constrained, bounds, stages=stages, snapshots=snapshots)
        from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
        residency = solve_residency(stages, exchanges, hosts=hosts, bounds=bounds,
            max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
            publication_reservation=PublicationReservation(graph, stages, bounds), source_domains=source_domains, source_snapshots=snapshots)
    capability = infer_recovery(declared_graph, snapshots, policy=policy, splits=all_splits)
    if not capability.supported:
        raise _error(
            "UNSUPPORTED_CAPABILITY",
            "required recovery is not provable for this graph: "
            + (capability.reasons[0] if capability.reasons else "unknown"),
            reason=capability.reasons[0] if capability.reasons else "unknown",
        )
    stages, exchanges, residency = _fit_whole_completion_workspace(
        declared_graph, graph, stages, exchanges, residency,
        snapshots=snapshots, splits=splits, policy=policy, hosts=hosts, bounds=bounds,
        constants_ref=constants_ref, jobs=jobs, values=values, capability=capability,
        finite_spool_bound=finite_spool_bound, source_domains=source_domains, execution=execution,
        checkpoint_fit=checkpoint_fit, full_width=bool(_local_groups))
    # The saver and its immutable capture coexist with business. Keep their
    # proven owner windows in the same original Worker grant before allocating
    # optional codec slack; do not enlarge a kernel's per-call business window.
    operator_limits, operator_workspace = None, 0
    if _operator_checkpoints:
        stages, exchanges, residency, operator_limits, operator_workspace, checkpoint_bytes = checkpoint_fit(stages, exchanges)
        from .operator_checkpoints import operator_workspace_kernel
        bounded_nodes = []
        declared_kernels = {node.occurrence_id: node.kernel for node in declared_graph.nodes}
        for node in graph.nodes:
            kernel = (operator_workspace_kernel(node.kernel, operator_limits[node.occurrence_id], bounds=bounds,
                      declared=declared_kernels[node.occurrence_id])
                if node.occurrence_id in operator_limits else node.kernel)
            bounded_nodes.append(replace(node, kernel=kernel))
        graph = replace(graph, nodes=tuple(bounded_nodes))
    else:
        from demiflow.execution.compiler_support.capabilities import checkpoint_storage_requirement
        from demiflow.execution.compiler_support.capabilities import checkpoint_capture_memory
        checkpoint_bytes = checkpoint_storage_requirement(declared_graph, stages, bounds=bounds,
            exchanges=exchanges, residency=residency, policy=policy, splits=splits, sources=snapshots)
        from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
        if (checkpoint_bytes is not None and checkpoint_bytes + checkpoint_business_minimum(bounds=bounds)
                > bounds.max_spill_bytes):
            # Async capture is optional, including for a fused stage with no
            # exchanges to repartition. Keep the original whole completion route.
            checkpoint_bytes = None
        checkpoint_exchanges = exchanges
        if (checkpoint_bytes is not None and len(stages) > 1
                and any(exchange.mode == 'finite_sealed' for exchange in exchanges)):
            # This proved finite suffix is optional. Its old material stays in
            # business storage; P and one ordinary completion extent must remain
            # outside those quotas in the same original run budget.
            from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
            from demiflow.execution.compiler_support.capabilities import minimum_record_storage
            ordinary = (bounds.max_spill_bytes - checkpoint_bytes - checkpoint_business_minimum(bounds=bounds)
                        - _kernel_spill_reservation(stages, residency.simultaneous_groups,
                            source_widths=_source_widths(stages, snapshots)))
            if ordinary < sum(exchange.mode in _DURABLE_MODES for exchange in exchanges):
                checkpoint_bytes = None
            else:
                candidate = _share_exchange_storage(exchanges, replace(bounds, max_spill_bytes=ordinary))
                minimum_frame = minimum_record_storage(bounds=bounds)
                if any(exchange.mode in _DURABLE_MODES and exchange.storage_bytes < minimum_frame
                       for exchange in candidate):
                    checkpoint_bytes = None
                elif checkpoint_storage_requirement(declared_graph, stages, bounds=bounds,
                        exchanges=candidate, residency=residency, policy=policy, splits=splits, sources=snapshots) != checkpoint_bytes:
                    checkpoint_bytes = None
                else:
                    checkpoint_exchanges = candidate
        checkpoint_memory = ([checkpoint_capture_memory(declared_graph, stage, bounds=bounds, splits=splits,
                              sources=snapshots, stages=stages, exchanges=checkpoint_exchanges, policy=policy)
                              for stage in stages] if checkpoint_bytes is not None else [])
        if checkpoint_memory and all(value is not None for value in checkpoint_memory):
            checkpoint_stages = tuple(replace(stage,
                resident_bytes=max(stage.resident_bytes, stage.profile.requests['memory_bytes']) + memory.additional_bytes,
                work_buffer_bytes=stage.work_buffer_bytes + memory.additional_bytes,
                profile=replace(stage.profile, requests={**stage.profile.requests,
                    'memory_bytes': max(stage.resident_bytes, stage.profile.requests['memory_bytes']) + memory.additional_bytes}))
                for stage, memory in zip(stages, checkpoint_memory))
            from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
            try:
                checkpoint_residency = solve_residency(checkpoint_stages, checkpoint_exchanges, hosts=hosts, bounds=bounds,
                    max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
                    publication_reservation=PublicationReservation(graph, checkpoint_stages, bounds), source_domains=source_domains, source_snapshots=snapshots)
            except DataflowError as error:
                if error.code != 'RESOURCE_INFEASIBLE':
                    raise
                # The ordinary placement has already passed its original solver.
                # An optional asynchronous proof must not make that plan fail or
                # leave any capture/save increment in its final worker grants.
                checkpoint_bytes = None
            else:
                stages, exchanges, residency = checkpoint_stages, checkpoint_exchanges, checkpoint_residency
        else:
            # Preserve the original whole-work recovery route where the source or
            # cross-work capture has no enforced memory window yet. Never seal P
            # as permission to start an unproven background saver.
            checkpoint_bytes = None
    if checkpoint_bytes is None and _local_baseline is not None:
        return None
    if checkpoint_bytes is None and not _finite_finish_material and any(
            edge.edge_id in finish_material and edge.mode != 'finite_sealed' for edge in exchanges):
        # A whole finite finish has no bounded checkpoint window while it
        # emits an unknown number of rows. Route its original output through
        # the existing finite material owner, rather than retaining an
        # unbounded list of unconfirmed incremental block identities.
        return _compile_whole_physical(declared_graph, snapshots, all_splits,
            policy=policy, hosts=hosts, bounds=bounds, constants_ref=constants_ref,
            finite_spool_bound=finite_spool_bound,
            _allow_specialized_relations=_allow_specialized_relations,
            _measured_relational=_measured_relational, _source_width=_source_width,
            _ordered_finite=_ordered_finite, _measured_terminal=_measured_terminal,
            source_domains=source_domains, _preserve_chunk_sources=_preserve_chunk_sources,
            _finite_memory=_finite_memory, execution=execution,
            _capture_preferences=_capture_preferences, _finite_finish_material=True,
            _operator_checkpoints=_operator_checkpoints, _preserve_finite_suffix=_preserve_finite_suffix,
            check_deadline=check_deadline, _trial=_trial)
    if checkpoint_bytes is None and not _ordered_finite:
        ordered = {node.occurrence_id for node in graph.nodes
                   if node.kernel.kind == 'union' and node.kernel.configuration.get('ordered')}
        ordered_edges = {edge.edge_id for edge in graph.edges if edge.consumer in ordered}
        if any(edge.edge_id in ordered_edges and edge.mode != 'finite_sealed' for edge in exchanges):
            return _compile_physical(declared_graph, snapshots, all_splits, policy=policy, hosts=hosts,
                bounds=bounds, constants_ref=constants_ref, finite_spool_bound=finite_spool_bound,
                _allow_specialized_relations=_allow_specialized_relations,
                _measured_relational=_measured_relational, _source_width=_source_width,
                _ordered_finite=True, source_domains=source_domains, execution=execution,
                _operator_checkpoints=_operator_checkpoints, check_deadline=check_deadline)
    stages = _seal_whole_replica_targets(stages, residency, source_snapshots=snapshots)
    if _adaptive_edge is not None and (not any(e.routing == 'adaptive' for e in exchanges)
            or not _valid_adaptive_layout(declared_graph, stages, exchanges, residency)):
        raise _error('RESOURCE_INFEASIBLE', 'Adaptive receiver chain cannot remain resident')
    fixed_costs = {}
    if execution is not None:
        from .dataflow_compositions import physical_instance_overhead
        fixed_costs = {stage.stage_id: physical_instance_overhead(declared_graph, (stage,),
            bounds=bounds, constants_ref=constants_ref) for stage in stages}
    # Even a synchronous, measured cut can retain incoming gap material while
    # its saver drains. Completion serialization is only a mandatory floor,
    # not that simultaneous working set. Prefer the original 09 capture/save
    # bound from otherwise unused group memory. A partial preference is not
    # an asynchronous capture proof: P remains absent and runtime admission
    # still checks every actual holding inside the sealed work window.
    capture_preferences = {}
    if _capture_preferences and checkpoint_bytes is None and len(stages) > 1:
        for stage in stages:
            memory = checkpoint_capture_memory(declared_graph, stage, bounds=bounds,
                splits=splits, sources=snapshots, stages=stages,
                exchanges=exchanges, policy=policy)
            if memory is not None:
                capture_preferences[stage.stage_id] = memory.additional_bytes
            else:
                from demiflow.execution.compiler_support.capabilities import measured_checkpoint_workspace_target
                capture_preferences[stage.stage_id] = measured_checkpoint_workspace_target(bounds=bounds)
    floor_stages, floor_exchanges = stages, exchanges
    from .dataflow_distribution import bind_layouts
    # Optional slack introduces per-kernel overrides and final layout fields.
    # Those DTOs are part of 09's fixed inventory too. Recompute from the same
    # floors until the retained inventory fits its pre-reserved window; never
    # spend all RAM first and add the new metadata after placement.
    for _ in range(16):
        stages, reserved = allocate_workspace_slack(declared_graph, graph, floor_stages, residency,
            hosts=hosts, bounds=bounds, source_domains=source_domains,
            source_snapshots=snapshots, instance_overheads=fixed_costs,
            capture_preferences=capture_preferences, operator_workspace_bytes=operator_workspace)
        stages, exchanges = bind_layouts(declared_graph, stages, floor_exchanges)
        if finite_memory:
            from .dataflow_budget import bind_finite_spill
            stages = bind_finite_spill(declared_graph, stages, exchanges, snapshots, splits,
                                       bounds=bounds, policy=policy)
        if execution is None:
            break
        actual_costs = {stage.stage_id: physical_instance_overhead(declared_graph, (stage,),
            bounds=bounds, constants_ref=constants_ref) for stage in stages}
        if all(actual_costs[key] <= fixed_costs[key] for key in actual_costs):
            break
        fixed_costs = {key: max(fixed_costs[key], value) for key, value in actual_costs.items()}
    else:
        raise _error('RESOURCE_INFEASIBLE', 'Final physical metadata has no stable original fixed window')
    # Validate the exact grants and the original (not floor) publication contract.
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    residency = solve_residency(stages, exchanges, hosts=hosts, bounds=bounds,
        max_active_workers=policy.max_active_workers, max_cpu_millis=cpu_ceiling,
        publication_reservation=PublicationReservation(declared_graph, stages, bounds, declared=reserved,
            operator_workspace_bytes=operator_workspace), source_domains=source_domains, source_snapshots=snapshots)
    graph = declared_graph
    scopes = tuple(
        FiniteScope(
            scope_id=exchange.scope_id,
            generation=0,
            membership=exchange.producer_partitions,
            completion_condition="input_eoi",
        )
        for exchange in exchanges if exchange.mode == "finite_sealed"
    )
    if checkpoint_bytes is not None:
        from demiflow.execution.compiler_support.capabilities import checkpoint_business_minimum
        required = residency.required_spill_bytes + checkpoint_bytes
        if required + checkpoint_business_minimum(bounds=bounds) > bounds.max_spill_bytes:
            raise _error('RESOURCE_INFEASIBLE', 'Original spill plus next checkpoint P and ordinary completion minimum exceed the storage budget')
        residency = replace(residency, required_spill_bytes=required)
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
    operator_declaration = None
    if operator_limits is not None:
        from .operator_checkpoints import operator_checkpoint_declaration
        operator_declaration = operator_checkpoint_declaration(declared_graph, stages=stages,
            chunk_policies={}, unit_limits=operator_limits, driver_workspace_bytes=operator_workspace, bounds=bounds,
            run_close_proof=any(node.kernel.kind == 'run' for node in declared_graph.nodes))
    physical = PhysicalDataflow(
        schema="demiflow.physical_dataflow.v8", native_call_schema=NATIVE_WORK_SCOPE_SCHEMA,
        checkpoint_storage_bytes=checkpoint_bytes, operator_checkpoint=operator_declaration,
        jobs=jobs, value_edges=values,
        dag_id=graph.dag_id,
        plan_id="0" * 64,
        plan_revision=0,
        stages=stages,
        exchanges=exchanges,
        residency=residency,
        scopes=scopes,
        sources=_join_arrow_snapshots(graph, snapshots, splits, stages),
        splits=splits,
        policy=policy,
        bounds=bounds,
        recovery=capability.recovery,
        limitations=capability.reasons,
        constants_ref=constants_ref,
    )
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    validate_physical_dataflow(graph, physical, progress_bound=False, completion_bound=False)
    if execution is not None:
        # Completion/capture floors can grow after the first residency choice.
        # Recheck the complete physical instance before returning this candidate,
        # so the existing measured-terminal search can still select a valid
        # original layout. Final sealing repeats this proof with bound progress.
        from .dataflow_compositions import seal_physical_compositions
        seal_physical_compositions(graph, physical, hosts=hosts, source_domains=source_domains)
    if graph.jobs:
        from .dataflow_training import validate_training_inputs
        validate_training_inputs(graph, physical, bounds=bounds)
    return physical


def batch_carrier(graph, physical):
    """Optimize only a sealed, sequential source-to-terminal slice.

    Reordering, forks and mixed sources keep the original row codec. Otherwise
    one-cache consumers could reread an entire batch once per interleaved row.
    This selects a payload representation, never another execution route.
    """
    if len(physical.splits) != 1:
        return None
    if sum(node.kind == 'source' for node in graph.nodes) != 1:
        return None
    if sum(node.kind == 'terminal' for node in graph.nodes) != 1:
        return None
    terminal = next(node for node in graph.nodes if node.kind == 'terminal')
    writes = [node for node in graph.nodes if node.kernel.kind == 'WriteOp']
    graph_write = terminal.kernel.kind == 'run' and bool(writes)
    # The finite aggregate reader already consumes original Arrow Records via
    # its bounded cache and emits a new ordinary row. Collectors after that
    # boundary measure the result, never the source carrier's size estimate.
    aggregate = (terminal.kernel.kind in {'run', 'take', 'take_all', 'materialize', 'iter_rows', 'iter_batches'}
                 and any(node.kernel.kind == 'AggregateOp' for node in graph.nodes))
    # Retired write_lance/count terminals are not current consumers (their
    # confirmed history is only inspected, never executed through a carrier).
    if not graph_write and not aggregate and terminal.kernel.kind not in ('materialize', 'iter_rows'):
        # size_bytes/summary and bounded collectors retain their original exact
        # row accounting. The carrier estimate is a resource bound, not a new
        # public measurement of a row's serialized size.
        return None
    mapped_arrow = terminal.kernel.configuration.get('input_carrier') == 'mapped_arrow.v1'
    if any(node.kind not in ('source', 'terminal') and node.kernel.kind not in ('LimitOp', 'AggregateOp')
           and not (mapped_arrow and node.kernel.kind == 'MapBatchesOp')
           # An ordinary write barrier publishes through 12/13, then forwards
           # the same Records. Target type is irrelevant to carrier selection.
           # Selection and output-reference projection retain their original
           # general path; they may inspect or change the input value.
           and not (graph_write and node.kernel.kind == 'WriteOp'
                    and not node.kernel.configuration.get('write_selection')
                    and not node.kernel.configuration.get('output_ref'))
           for node in graph.nodes):
        return None
    if len(graph.edges) != len(graph.nodes) - 1:
        return None
    producers = [edge.producer for edge in graph.edges]
    consumers = [edge.consumer for edge in graph.edges]
    if (len(set(producers)) != len(producers) or len(set(consumers)) != len(consumers)
            or any(len(edge.producer_partitions) != 1 or len(edge.consumer_partitions) != 1
                   for edge in physical.exchanges)):
        return None
    if mapped_arrow:
        return 'mapped_arrow.v1'
    # Existing seals did not request contiguous native batches. Keep their
    # original scan boundaries and reference representation on recovery.
    return 'original_scan_batches'


def service_profile(kernel, *, policy, bounds):
    if not kernel.configuration.get(MANAGED_HTTP_DEVICES_FIELD):
        return kernel.profile
    # Only the per-instance profile is derived here. Whether a provider/host
    # really supports these device slots is checked by the sealed device
    # binding (06 service_constants) and the host's actual inventory (08).
    rss = (policy.native_limits or {}).get('max_rss_bytes')
    if type(rss) is not int or rss <= 0:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service requires explicit native_resources.max_rss_bytes')
    if rss < kernel.profile.requests['memory_bytes'] or rss > bounds.max_resident_bytes:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Managed GPU service RSS does not fit the original run envelope')
    return replace(kernel.profile, requests={**kernel.profile.requests, 'memory_bytes': rss})
