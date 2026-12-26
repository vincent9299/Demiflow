"""Place compatible incremental kernels together on the existing business runner.

Logical occurrences and their observations remain intact. This only chooses
physical co-location in the existing GraphRunner. It creates no executor or
recovery authority. Resource grants cover the sum of all live kernel windows.
"""
from dataclasses import replace

from ..resources.contracts import ResourceProfile
from ..execution.contracts.dataflow import FIXED_SCAN_BATCHES
from .dataflow_registry import terminal_registry

_SOURCES = frozenset({'items', 'range', 'file', 'lance', 'materialized', 'iterable', 'literal_empty'})
_TERMINALS = frozenset(terminal_registry())
_FIELD_OPS = frozenset({'SelectColumnsOp', 'RenameColumnsOp', 'DropColumnsOp'})


def _local_member(node):
    from ..execution.contracts.dataflow_kinds import binding_adapter_for
    from .dataflow_configuration import task_scope_eligible
    from .dataflow_place import _independent_row_work

    k = node.kernel
    config = k.configuration
    facts = config.get('execution_contract', {})
    if (node.kind != 'transform' or not k.mergeable or k.resource_role != 'cpu' or len(k.inputs) != 1
            or facts.get('instance_scope') != 'work' or config.get('concurrency', 1) != 1
            or config.get('binding_adapter') != binding_adapter_for(k.kind)
            or config.get('thread_attempt') or config.get('process_lifecycle')
            or any(config.get(key) is not None for key in (
                'node_concurrency', 'concurrency_group', 'fixed_worker_min_bytes', 'flush_interval',
                'predict_step', 'resource_budget', 'request_policy_ref', 'request_policy_refs',
                'explicit_request_resources', 'request_budgets', 'local_read_roots', 'queue_depth'))):
        return False
    if k.kind in _FIELD_OPS:
        return (_independent_row_work(node) and facts.get('replay_equivalence') == 'exact'
                and facts.get('output_cardinality') == 'one' and not config.get('streaming_map'))
    # Ordinary callbacks are not movable row work. Only share an existing
    # single stream, preserving its task owner or stage-local call queue.
    lifecycle = facts.get('lifecycle', {})
    if (facts.get('batch_membership') != 'row' or facts.get('state_ownership') != 'none'
            or facts.get('output_cardinality') != 'at_most_one' or lifecycle.get('resolution') != 'static'
            or any(lifecycle.get('hooks', {}).values()) or config.get('catch')
            or any(v['kind'] != 'unknown' for v in facts['input_distribution'].values())):
        return False
    if k.kind == 'FilterOp':
        return (task_scope_eligible(k.kind, config) and config.get('task_origin') is True
                and bool(config.get('task_group')) and bool(config.get('task_batch_rows')))
    return (k.kind == 'MapOp' and config.get('streaming_map') and config.get('execution') == 'inline'
            and config.get('callable_scope') == 'stage' and config.get('row_result') == 'mapping'
            and not config.get('task_group'))


def local_chain(graph, adaptive):
    """A whole linear segment between independent source and output owners."""
    from .dataflow_place import _adjacency, _node_map, _routing
    if (graph.jobs or graph.value_edges or len(graph.sources) != 1 or len(graph.terminals) != 1
            or len(graph.nodes) < 4 or len(graph.edges) != len(graph.nodes) - 1):
        return ()
    nodes = _node_map(graph)
    source, terminal = graph.sources[0], graph.terminals[0]
    if nodes[source].kernel.kind not in _SOURCES or nodes[terminal].kernel.kind not in ('run', 'take_all'):
        return ()
    if any(n.kernel.effect != 'pure' or n.kernel.state != 'none'
           or n.kernel.configuration.get('ordered_output') or 'graph_route' in n.kernel.configuration
           or n.kernel.configuration.get('shared_actor')
           or any(p.requirement != 'incremental' or p.ordering != 'none' for p in n.kernel.inputs)
           for n in graph.nodes):
        return ()
    outgoing, incoming, _ = _adjacency(graph)
    end = terminal if adaptive is None else adaptive.consumer
    chain, kinds, current = [], [], source
    task_group = None
    for _ in graph.edges:
        if len(outgoing[current]) != 1:
            return ()
        edge, = outgoing[current]
        current = edge.consumer
        if len(incoming[current]) != 1:
            return ()
        if current == end:
            break
        node = nodes[current]
        if not _local_member(node) or _routing(node, edge.input_port) != ('forward', ()):
            return ()
        # Lowering propagates a Filter's original task identity through
        # following projections. Never absorb a different group's relay.
        group = node.kernel.configuration.get('task_group')
        if node.kernel.kind in _FIELD_OPS and group != task_group:
            return ()
        task_group = group
        chain.append(current)
        kinds.append(node.kernel.kind)
    if current != end or len(chain) < 2 or len(chain) != len(nodes) - (3 if adaptive is not None else 2):
        return ()
    if 'MapOp' in kinds:
        return tuple(chain) if kinds == ['MapOp', 'FilterOp', 'MapOp'] else ()
    return tuple(chain) if kinds.count('FilterOp') <= 1 else ()


def group_local_stages(graph, stages, chain, *, hosts, source_domains):
    """Preserve all memory and the CPU of calls that may overlap."""
    from .dataflow_place import _host_profile_capable, _source_hosts
    from .dataflow_thread_fusion import _overlapping_calls
    if any(len(s.occurrences) != 1 for s in stages):
        return None  # Keep any more specialized layout intact.
    owners = {s.occurrences[0]: s for s in stages}
    members = [owners[occ] for occ in chain]
    head = members[0]
    width = len(head.partitions)
    if any(len(s.partitions) != width or s.replica_target != width
           or s.profile.limits or s.profile.requirements
           or set(s.profile.requests) - {'cpu_millis', 'memory_bytes'} for s in members):
        return None
    memory = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in members)
    selected = set(chain)
    overlap = any(_overlapping_calls(n.kernel) for n in graph.nodes if n.occurrence_id in selected)
    cpu = (sum if overlap else max)(s.profile.requests['cpu_millis'] for s in members)
    profile = ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': memory})
    if not any(memory <= host.logical_resources.get('memory_bytes', 0)
               and cpu <= host.logical_resources.get('cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
               and _host_profile_capable(profile, host) for host in _source_hosts(hosts, chain, source_domains)):
        return None
    group = replace(head, occurrences=chain, profile=profile, resident_bytes=memory,
        replica_min=max(s.replica_min for s in members), replica_max=width,
        output_bytes=sum(s.output_bytes for s in members), state_bytes=sum(s.state_bytes for s in members),
        kernel_refs=tuple(dict.fromkeys(ref for s in members for ref in s.kernel_refs)))
    return tuple(group if s is head else s for s in stages if s is head or s.occurrences[0] not in selected)


def fuse_single_worker_pipeline(graph, stages, *, policy, bounds, hosts=None, source_domains=None):
    from .dataflow_place import _source_hosts
    if not policy.fusion:
        return stages
    # Preserve independently runnable CPU pipelines when the requested ceiling
    # can already host them. Automatic co-location only extends the layout that
    # worker pressure would otherwise force into a shared suffix.
    fixed_scan = (len(graph.nodes) == 2 and any(
        n.kind == 'terminal' and n.kernel.configuration.get('input_carrier') == FIXED_SCAN_BATCHES
        for n in graph.nodes))
    if not fixed_scan and policy.max_active_workers != 1 and (policy.max_active_workers is None
            or sum(len(stage.partitions) for stage in stages) <= policy.max_active_workers):
        return stages
    if len(graph.sources) != 1 or len(graph.terminals) != 1 or len(stages) < 2:
        return stages
    nodes = {node.occurrence_id: node for node in graph.nodes}
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    inputs, outputs = {}, {}
    for edge in graph.edges:
        inputs.setdefault(edge.consumer, []).append(edge)
        outputs.setdefault(edge.producer, []).append(edge)
    chain, current = [], graph.sources[0]
    while current not in chain:
        chain.append(current)
        if current == graph.terminals[0]:
            break
        edges = outputs.get(current, ())
        if len(edges) != 1 or len(inputs.get(edges[0].consumer, ())) != 1:
            return stages
        current = edges[0].consumer
    if len(chain) != len(nodes) or chain[-1] != graph.terminals[0]:
        return stages
    members = [owners[occ] for occ in chain]
    for index, (occ, stage) in enumerate(zip(chain, members)):
        node, kernel = nodes[occ], nodes[occ].kernel
        if len(stage.occurrences) != 1 or len(stage.partitions) != 1:
            return stages
        if kernel.state != 'none' or kernel.effect != 'pure':
            return stages
        if stage.profile.limits or stage.profile.requirements:
            return stages
        if set(stage.profile.requests) - {'cpu_millis', 'memory_bytes'}:
            return stages
        if index == 0:
            if node.kind != 'source' or kernel.kind not in _SOURCES:
                return stages
        elif index == len(chain) - 1:
            if node.kind != 'terminal' or (kernel.kind not in _TERMINALS and not fixed_scan):
                return stages
        elif (node.kind != 'transform' or kernel.resource_role != 'cpu' or not kernel.mergeable
              or len(kernel.inputs) != 1 or kernel.inputs[0].requirement != 'incremental'
              or kernel.configuration.get('concurrency', 1) != 1):
            return stages
        if kernel.configuration.get('streaming_map') or kernel.configuration.get('flush_interval'):
            # A blocking source pull shares this business thread. Keeping a
            # timer-driven operator here would delay its flush until the next
            # source row/EOI, violating the declared incremental deadline.
            return stages
    resident = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in members)
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    if resident > bounds.max_resident_bytes - control:
        return stages
    requests = {'cpu_millis': max(s.profile.requests['cpu_millis'] for s in members),
                'memory_bytes': resident}
    # max_active_workers is a ceiling, not a demand to create transport
    # between synchronous kernels. Optional co-location must fit one real
    # host; aggregate cluster capacity cannot justify a merged allocation.
    if hosts is None:
        if policy.max_active_workers != 1:
            return stages
    elif not any(requests['cpu_millis'] <= host.logical_resources.get(
            'cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
            and resident <= host.logical_resources.get('memory_bytes', 0) for host in _source_hosts(hosts, chain, source_domains)):
        return stages
    refs = tuple(dict.fromkeys(ref for s in members for ref in s.kernel_refs))
    return (replace(members[0], occurrences=tuple(chain), profile=ResourceProfile(requests=requests),
        replica_min=1, replica_target=1, replica_max=1, resident_bytes=resident,
        output_bytes=sum(s.output_bytes for s in members), state_bytes=0, kernel_refs=refs),)
