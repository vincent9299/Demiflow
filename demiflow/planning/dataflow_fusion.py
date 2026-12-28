"""Place compatible kernels together on the existing business runner.

Logical occurrences and their observations remain intact. This only chooses
physical co-location in the existing GraphRunner. It creates no executor or
recovery authority. Resource grants cover the sum of all live kernel windows.
"""
from collections import Counter
from dataclasses import replace
from typing import NamedTuple

from ..resources.contracts import ResourceProfile
from ..execution.contracts.dataflow import FIXED_SCAN_BATCHES
from .dataflow_registry import terminal_registry

_SOURCES = frozenset({'items', 'range', 'file', 'lance', 'materialized', 'iterable', 'literal_empty'})
_TERMINALS = frozenset(terminal_registry())
_FIELD_OPS = frozenset({'SelectColumnsOp', 'RenameColumnsOp', 'DropColumnsOp'})
_PROJECT_PRODUCERS = frozenset({'join', 'RepartitionOp', 'MapBatchesOp'})


def _plain_cpu(k):
    """One ordinary work-local binding, without a separate resource grant."""
    from ..execution.contracts.dataflow_kinds import binding_adapter_for

    config = k.configuration
    facts = config.get('execution_contract', {})
    lifecycle = facts.get('lifecycle', {})
    return (k.effect == 'pure' and k.state == 'none' and k.resource_role == 'cpu'
            and facts.get('instance_scope') == 'work' and facts.get('state_ownership') == 'none'
            and config.get('binding_adapter') == binding_adapter_for(k.kind)
            and config.get('concurrency', 1) == 1 and not config.get('catch')
            and not config.get('thread_attempt') and not config.get('process_lifecycle')
            and not config.get('shared_actor') and not config.get('ordered_output')
            and not any(lifecycle.get('hooks', {}).values())
            and not any(config.get(key) is not None for key in (
                'node_concurrency', 'concurrency_group', 'fixed_worker_min_bytes', 'flush_interval',
                'predict_step', 'resource_budget', 'request_policy_ref', 'request_policy_refs',
                'explicit_request_resources', 'request_budgets', 'local_read_roots', 'queue_depth',
                'hard_timeout', 'request_policy')))


def _local_member(node, *, task_member=False):
    from .dataflow_configuration import task_scope_eligible
    from .dataflow_place import _independent_row_work

    k = node.kernel
    config = k.configuration
    facts = config.get('execution_contract', {})
    if (node.kind != 'transform' or (k.kind not in _FIELD_OPS and k.kind not in ('FilterOp', 'MapOp'))
            or not k.mergeable or len(k.inputs) != 1 or k.inputs[0].requirement != 'incremental'
            or k.inputs[0].ordering != 'none' or not _plain_cpu(k)):
        return False
    if k.kind in _FIELD_OPS:
        return (_independent_row_work(node) and facts.get('replay_equivalence') == 'exact'
                and facts.get('output_cardinality') == 'one' and not config.get('streaming_map'))
    # Ordinary callbacks are not movable row work. Only share an existing
    # single stream, preserving its task owner or stage-local call queue.
    lifecycle = facts.get('lifecycle', {})
    if (facts.get('batch_membership') != 'row'
            or facts.get('output_cardinality') != 'at_most_one' or lifecycle.get('resolution') != 'static'
            or any(v['kind'] != 'unknown' for v in facts['input_distribution'].values())):
        return False
    if k.kind == 'FilterOp':
        return (task_scope_eligible(k.kind, config)
                and (config.get('task_origin') is True or task_member and config.get('task_origin') is False)
                and bool(config.get('task_group')) and bool(config.get('task_batch_rows')))
    return (k.kind == 'MapOp' and config.get('streaming_map') and config.get('execution') == 'inline'
            and config.get('callable_scope') == 'stage' and config.get('row_result') == 'mapping'
            and not config.get('task_group'))


def _projection_head(node, inputs, channels):
    """Attach a projection to an intact producer, never absorb its inputs."""
    k = node.kernel
    c = k.configuration
    facts = c.get('execution_contract', {})
    if (k.kind not in _PROJECT_PRODUCERS or not _plain_cpu(k) or c.get('task_group')
            or facts.get('lifecycle', {}).get('resolution') != 'static'
            or len(k.inputs) != len(inputs) or any(p.ordering != 'none' for p in k.inputs)):
        return False
    if k.kind == 'MapBatchesOp':
        return (len(inputs) == 1 and k.inputs[0].requirement == 'incremental'
                and channels[inputs[0].edge_id].mode == 'memory_incremental'
                and channels[inputs[0].edge_id].routing in ('forward', 'rebalance')
                and facts.get('batch_membership') == 'fixed' and bool(c.get('batch_size'))
                and c.get('batch_format') in ('rows', 'pyarrow') and not c.get('zero_copy_batch'))
    if (any(p.requirement != 'finite_complete' for p in k.inputs)
            or any(channels[e.edge_id].mode != 'finite_sealed' for e in inputs)):
        return False
    if k.kind == 'join':
        return (c.get('kind') == 'keyed' and c.get('how') in ('inner', 'left')
                and len(inputs) == 2 and {e.input_port for e in inputs} == {'left', 'right'}
                and all(channels[e.edge_id].routing in ('hash', 'forward') for e in inputs))
    return len(inputs) == 1 and c.get('shuffle') is True and not c.get('sort')


def _complete_filter_task(path, nodes):
    """Every callback after the origin consumes that exact task's original ordinal."""
    first = nodes[path[0]].kernel
    config = first.configuration
    if first.kind != 'FilterOp' or config.get('task_origin') is not True:
        return False
    for occ in path[1:]:
        k = nodes[occ].kernel
        c = k.configuration
        if c.get('task_group') != config['task_group']:
            return False
        if k.kind not in _FIELD_OPS and (k.kind != 'FilterOp' or c.get('task_origin') is not False
                                         or c.get('task_batch_rows') != config['task_batch_rows']):
            return False
    return True


def local_chain(graph, adaptive):
    """A whole linear segment between independent source and output owners."""
    from .dataflow_place import _adjacency, _node_map, _routing
    if (graph.jobs or graph.value_edges or len(graph.sources) != 1 or len(graph.terminals) != 1
            or len(graph.nodes) < 3 or len(graph.edges) != len(graph.nodes) - 1):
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
        if not _local_member(node, task_member=True) or _routing(node, edge.input_port) != ('forward', ()):
            return ()
        # Lowering propagates a Filter's original task identity through
        # following projections. Never absorb a different group's relay.
        group = node.kernel.configuration.get('task_group')
        if node.kernel.kind in _FIELD_OPS and group != task_group:
            return ()
        task_group = group
        chain.append(current)
        kinds.append(node.kernel.kind)
    if current != end or len(chain) != len(nodes) - (3 if adaptive is not None else 2):
        return ()
    if len(chain) < 2 and not (adaptive is None and nodes[source].kernel.kind == 'lance'
                               and nodes[terminal].kernel.kind == 'run'
                               and kinds in (['SelectColumnsOp'], ['DropColumnsOp'])):
        return ()
    if kinds.count('FilterOp') > 1:
        return tuple(chain) if adaptive is None and _complete_filter_task(chain, nodes) else ()
    if any(nodes[o].kernel.configuration.get('task_origin') is False for o in chain):
        return ()
    if 'MapOp' in kinds:
        return tuple(chain) if kinds == ['MapOp', 'FilterOp', 'MapOp'] else ()
    return tuple(chain)


def _local_index(graph, base):
    from .dataflow_place import _adjacency, _node_map, _stage_of_occurrence

    outgoing, incoming, _ = _adjacency(graph)
    return (_node_map(graph), _stage_of_occurrence(base.stages), outgoing, incoming,
            {e.edge_id: e for e in base.exchanges})


def _aligned_tail(graph, base, *, index=None):
    """Prove the one implicit 1 -> P -> 1 detour into a count-only terminal.

    Only exact field operators lose buckets. Callback ownership, its input
    route and every user-requested shuffle stay put. Re-derive this proof
    from the reference layout at assembly and verification, never from a hint.
    """
    from .dataflow_place import _routing

    if (len(graph.terminals) != 1 or len(graph.sources) != 1 or graph.jobs or graph.value_edges
            or base.chunk_policies or not base.operator_checkpoint
            or any(e.routing == 'adaptive' for e in base.exchanges)
            or any(n.kernel.kind in ('WriteOp', 'LimitOp', 'take') or n.kernel.configuration.get('shared_actor')
                   or 'graph_route' in n.kernel.configuration or n.kernel.configuration.get('ordered_output')
                   or any(p.ordering != 'none' for p in n.kernel.inputs) for n in graph.nodes)):
        return ()
    nodes, owners, outgoing, incoming, channels = index or _local_index(graph, base)
    current, = graph.terminals
    sink = nodes[current]
    if (sink.kernel.kind != 'run' or len(owners[current].partitions) != 1
            or len(owners[current].occurrences) != 1):
        return ()
    fields = []
    while len(incoming[current]) == 1:
        edge, = incoming[current]
        spec = channels[edge.edge_id]
        prev = edge.producer
        stage = owners[prev]
        if (len(outgoing[prev]) != 1 or len(stage.occurrences) != 1
                or edge.input_port != 'main' or edge.output_port != 'main'
                or spec.mode != 'memory_incremental' or spec.keys
                or _routing(nodes[current], edge.input_port) != ('forward', ())):
            return ()
        width = len(stage.partitions)
        if width == 1:
            if not fields or spec.routing != 'rebalance':
                return ()
            producer = nodes[prev]
            if producer.kernel.kind == 'MapOp':
                if not _local_member(producer):
                    return ()
            elif (producer.kernel.kind not in ('MapBatchesOp', 'RepartitionOp')
                  or not any(nodes[o].kernel.kind != 'RenameColumnsOp' for o in fields)
                  or not _projection_head(producer, incoming[prev], channels)):
                return ()
            return (prev, *reversed(fields))
        k = nodes[prev].kernel
        if (k.kind not in _FIELD_OPS or not _local_member(nodes[prev]) or k.configuration.get('task_group')
                or stage.replica_target != width or stage.replica_min != 1
                or spec.routing != ('forward' if fields else 'rebalance')
                or fields and width != len(owners[current].partitions)):
            return ()
        fields.append(prev)
        current = prev
    return ()


def single_split_fields(graph, stages, groups, splits, snapshots, policy, bounds):
    """Avoid a synthetic expansion between a single fixed scan and a count sink."""
    from .dataflow_place import _node_map, _partition_ids, _replica_bounds, _routing, _stage_of_occurrence
    from .operator_checkpoints import initial_format_capacity

    if (len(splits) != 1 or len(snapshots) != 1 or snapshots[0].kind != 'lance'
            or not snapshots[0].immutable_identity.get('fixed_dataset_source')
            or snapshots[0].immutable_identity.get('position_schema') != 'lance-scan-v1'
            or snapshots[0].immutable_identity['query']['version'] != snapshots[0].immutable_identity['version']
            or splits[0].locator.get('global_query') or len(groups) != 1
            or len(groups[0]) != len(graph.nodes) - 2 or policy.default_partitions <= 1
            or any(len(s.occurrences) != 1 for s in stages)):
        return None
    # Do not turn a memory-constrained, parked pipeline into more live
    # processes. Preflight the original field group at full width, with
    # one initial codec window per Work. Placement still proves all grants.
    works = policy.default_partitions + 2  # scan, field replicas, count
    floors = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) * len(s.partitions)
                 for s in stages)
    if ((policy.max_active_workers is not None and works > policy.max_active_workers)
            or floors + works * initial_format_capacity(bounds) > bounds.max_resident_bytes):
        return None
    nodes, owners = _node_map(graph), _stage_of_occurrence(stages)
    source, terminal = graph.sources[0], graph.terminals[0]
    fields = groups[0]
    if (nodes[terminal].kernel.kind != 'run' or len(owners[terminal].partitions) != 1
            or len(owners[source].partitions) != 1 or splits[0].source_id != source
            or _routing(nodes[terminal]) != ('forward', ())
            or not any(nodes[o].kernel.kind in ('SelectColumnsOp', 'DropColumnsOp') for o in fields)):
        return None
    changed = {}
    for occ in fields:
        node, stage = nodes[occ], owners[occ]
        if (node.kernel.kind not in _FIELD_OPS or node.kernel.configuration.get('task_group')
                or stage.replica_min != 1 or stage.replica_target != len(stage.partitions)
                or len(stage.partitions) != policy.default_partitions):
            return None
        lo, target, hi = _replica_bounds(node, 1, policy)
        changed[occ] = replace(stage, partitions=_partition_ids(stage.stage_id, 1),
                               replica_min=lo, replica_target=target, replica_max=hi)
    return tuple(changed.get(s.occurrences[0], s) for s in stages)


def _local_profile(nodes, members, *, hosts, source_domains, aligned=()):
    """A necessary host bound. The residency solver still proves all live windows."""
    from .dataflow_place import _host_profile_capable, _source_hosts
    from .dataflow_thread_fusion import _overlapping_calls

    width = len(members[0].partitions)
    if any(len(s.occurrences) != 1 or s.replica_target != len(s.partitions)
           or (len(s.partitions) != width and s.occurrences[0] not in aligned)
           or s.profile.limits or s.profile.requirements
           or set(s.profile.requests) - {'cpu_millis', 'memory_bytes'} for s in members):
        return None
    chain = tuple(s.occurrences[0] for s in members)
    memory = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in members)
    overlap = (nodes[chain[0]].kernel.kind in _PROJECT_PRODUCERS
               or any(_overlapping_calls(nodes[occ].kernel) for occ in chain))
    cpu = (sum if overlap else max)(s.profile.requests['cpu_millis'] for s in members)
    profile = ResourceProfile(requests={'cpu_millis': cpu, 'memory_bytes': memory})
    if any(memory <= host.logical_resources.get('memory_bytes', 0)
           and cpu <= host.logical_resources.get('cpu_millis', host.logical_resources.get('cpu', 0) * 1000)
           and _host_profile_capable(profile, host) for host in _source_hosts(hosts, chain, source_domains)):
        return profile
    return None


def group_local_stages(graph, stages, groups, *, hosts, source_domains, partial=False, reference=None):
    """Assemble disjoint groups once, on fresh workspace floors, before placement."""
    from .dataflow_place import _node_map, _stage_of_occurrence

    if not partial and any(len(s.occurrences) != 1 for s in stages):
        return None  # The whole-chain fast path never replaces a specialized layout.
    nodes, owners = _node_map(graph), _stage_of_occurrence(stages)
    replacements, absorbed = {}, set()
    for chain in groups:
        if any(o not in owners or o in replacements or o in absorbed for o in chain):
            return None
        members = [owners[occ] for occ in chain]
        aligned = ()
        if any(len(s.partitions) != len(members[0].partitions) for s in members):
            tail = _aligned_tail(graph, reference) if reference is not None else ()
            if tail and chain[-len(tail):] == tail:
                aligned = frozenset(tail[1:])
            else:
                shift = _write_projection_shift(graph, reference) if reference is not None else None
                if not shift or chain != shift.members:
                    return None
                aligned = chain[-1:]
        profile = _local_profile(nodes, members, hosts=hosts, source_domains=source_domains, aligned=aligned)
        if profile is None:
            return None
        head = members[0]
        replacements[chain[0]] = replace(head, occurrences=chain, profile=profile,
            resident_bytes=profile.requests['memory_bytes'],
            replica_min=max(s.replica_min for s in members), replica_max=len(head.partitions),
            output_bytes=sum(s.output_bytes for s in members), state_bytes=sum(s.state_bytes for s in members),
            kernel_refs=tuple(dict.fromkeys(ref for s in members for ref in s.kernel_refs)))
        absorbed.update(chain[1:])
    return tuple(replacements.get(s.occurrences[0], s) for s in stages if s.occurrences[0] not in absorbed)


def _fallback_segments(path, nodes):
    """Take maximal field runs and only the supported single-stream callback shapes."""
    kinds = [nodes[o].kernel.kind for o in path]
    start = 0
    while start < len(path):
        end = start + 1
        if kinds[start] == 'MapOp':
            if kinds[start:end + 2] == ['MapOp', 'FilterOp', 'MapOp']:
                end += 2
            elif (end < len(path) and kinds[end] == 'MapOp'
                  and kinds[end:end + 3] != ['MapOp', 'FilterOp', 'MapOp']):
                end += 1
        else:
            seen_filter = kinds[start] == 'FilterOp'
            while end < len(path) and kinds[end] != 'MapOp':
                if kinds[end] == 'FilterOp':
                    if seen_filter:
                        break
                    seen_filter = True
                end += 1
        if end - start >= 2:
            yield tuple(path[start:end])
        start = end


def _segments(path, nodes, task, sizes):
    """Pack ordinary streams and keep a multi-filter task indivisible."""
    start = i = 0
    filtered = False
    while i < len(path):
        group = task[path[i]]
        if not group:
            i += 1
            continue
        end = i + 1
        while end < len(path) and task[path[end]] == group:
            end += 1
        segment = path[i:end]
        complete = len(segment) == sizes[group] and _complete_filter_task(segment, nodes)
        multiple = sum(nodes[o].kernel.kind == 'FilterOp' for o in segment) > 1
        if not complete or multiple or filtered:
            if i - start >= 2:
                yield tuple(path[start:i])
            start = i
        if not complete or multiple:
            if complete:
                yield tuple(segment)
            start, filtered = end, False
        else:
            filtered = True
        i = end
    if len(path) - start >= 2:
        yield tuple(path[start:])


def _whole_write(kernel):
    """An ordinary whole publication with no separate selection or result projection."""
    c = kernel.configuration
    if (kernel.kind != 'WriteOp' or len(kernel.inputs) != 1
            or kernel.inputs[0].requirement != 'finite_complete'
            or c.get('completion_barrier') != 'authenticated_finite_input'
            or c.get('commit_scope') != 'whole' or c.get('write_selection') is not False
            or c.get('on') or c.get('output_ref') is not None or c.get('request_policy') is not None):
        return False
    if c.get('target_kind') == 'file':
        return (c['target'].get('format') == 'parquet' and c.get('reference_kind') is None
                and c.get('mode') in ('create', 'overwrite'))
    return (c.get('target_kind') == 'lance_whole' and c.get('reference_kind') == 'lance'
            and c.get('mode') in ('create', 'append'))


def _whole_write_prefix(graph, writers, index):
    """Walk backwards to an intact producer. Keep the finite writer independent."""
    from .dataflow_place import _routing

    nodes, owners, outgoing, incoming, channels = index
    if len(writers) != 1 or len(graph.terminals) != 1:
        return set()
    current, = writers
    end, = graph.terminals
    if (not _whole_write(nodes[current].kernel) or nodes[end].kernel.kind != 'run'
            or len(outgoing[current]) != 1 or outgoing[current][0].consumer != end
            or len(incoming[end]) != 1 or len(owners[current].occurrences) != 1):
        return set()
    prefix = set()
    while len(incoming[current]) == 1:
        edge, = incoming[current]
        channel = channels[edge.edge_id]
        prev = edge.producer
        if (edge.input_port != 'main' or edge.output_port != 'main' or len(outgoing[prev]) != 1
                or channel.routing not in ('forward', 'rebalance') or channel.keys
                or len(owners[prev].occurrences) != 1):
            break
        if current == writers[0]:
            if channel.mode != 'finite_sealed':
                break
        elif channel.mode != 'memory_incremental' or _routing(nodes[current], 'main') != ('forward', ()):
            break
        node = nodes[prev]
        if node.kernel.kind in _PROJECT_PRODUCERS:
            prefix.add(prev)  # _projection_head also checks all original producer inputs.
            break
        if (not _local_member(node) or node.kernel.configuration.get('task_group')
                or node.kernel.kind not in _FIELD_OPS and node.kernel.kind != 'MapOp'):
            break
        prefix.add(prev)
        current = prev
    return prefix


class _WriteShift(NamedTuple):
    members: tuple
    before: str
    after: str


def _bucket_order(partitions):
    ordinal = {part: i for i, part in enumerate(partitions)}
    return tuple(ordinal[p] for p in sorted(partitions))


def _write_projection_shift(graph, base, *, index=None):
    """Shift only an implicit fan-out across one exact, ordered projection.

    The Writer still receives the same number of buckets in the same
    ordinal order. No producer callback or requested exchange moves.
    """
    # Keep an existing Map pair together. Adding a third save to its
    # serial path delays the writer even when fewer bytes cross the edge.
    if (len(graph.nodes) != 6 or len(graph.sources) != 1 or len(graph.terminals) != 1
            or graph.jobs or graph.value_edges or base.chunk_policies or not base.operator_checkpoint
            or any(e.routing == 'adaptive' for e in base.exchanges)):
        return None
    index = index or _local_index(graph, base)
    nodes, owners, outgoing, incoming, specs = index
    writers = [o for o, n in nodes.items() if n.kernel.kind == 'WriteOp']
    prefix = _whole_write_prefix(graph, writers, index)
    if len(prefix) != 3:
        return None
    current, = graph.sources
    path = []
    for _ in range(len(prefix)):
        if len(outgoing[current]) != 1 or outgoing[current][0].consumer not in prefix:
            return None
        current = outgoing[current][0].consumer
        path.append(current)
    mapper, select, rename = path
    if (nodes[mapper].kernel.kind != 'MapOp' or len(owners[mapper].partitions) != 1
            or nodes[select].kernel.kind != 'SelectColumnsOp' or not nodes[select].kernel.configuration['columns']
            or nodes[rename].kernel.kind != 'RenameColumnsOp'
            or outgoing[rename][0].consumer != writers[0]
            or any(owners[o].replica_min != 1 or owners[o].replica_target != len(owners[o].partitions)
                   for o in path)):
        return None
    before, after = incoming[select][0].edge_id, outgoing[select][0].edge_id
    left, right = specs[before], specs[after]
    if (left.routing != 'rebalance' or right.routing != 'forward'
            or len(left.producer_partitions) != 1 or len(right.consumer_partitions) <= 1
            or left.consumer_partitions != right.producer_partitions
            or len(left.consumer_partitions) != len(right.consumer_partitions)
            or _bucket_order(left.consumer_partitions) != _bucket_order(right.consumer_partitions)):
        return None
    return _WriteShift((mapper, select), before, after)


def local_segments(graph, base, *, hosts, source_domains):
    """Walk actual one-to-one memory edges. Other branches keep their own placements."""
    from .dataflow_place import _routing

    if (graph.jobs or graph.value_edges or base.chunk_policies or not base.operator_checkpoint
            or any(n.kernel.kind in ('LimitOp', 'take') or n.kernel.configuration.get('shared_actor')
                   or 'graph_route' in n.kernel.configuration
                   or (n.kernel.kind != 'WriteOp' and (n.kernel.configuration.get('ordered_output')
                       or any(p.ordering != 'none' for p in n.kernel.inputs))) for n in graph.nodes)):
        return ()
    index = _local_index(graph, base)
    nodes, owners, outgoing, incoming, channels = index
    task = {o: n.kernel.configuration.get('task_group') for o, n in nodes.items()}
    sizes = Counter(t for t in task.values() if t)
    writes = [o for o, n in nodes.items() if n.kernel.kind == 'WriteOp']
    prefix_allowed = _whole_write_prefix(graph, writes, index) if writes else None
    eligible = set()
    for o, node in nodes.items():
        if (o not in owners or len(owners[o].occurrences) != 1
                or len(incoming[o]) != 1 or len(outgoing[o]) != 1
                or not _local_member(node, task_member=True)
                or (node.kernel.kind not in _FIELD_OPS and (
                    len(owners[o].partitions) != 1 or writes and o not in prefix_allowed))
                or channels[outgoing[o][0].edge_id].routing == 'adaptive'
                or channels[incoming[o][0].edge_id].routing == 'adaptive'):
            continue
        eligible.add(o)
    shift = _write_projection_shift(graph, base, index=index) if writes else None
    if (shift and eligible.issuperset(shift.members)
            and _local_profile(nodes, [owners[o] for o in shift.members], hosts=hosts,
                               source_domains=source_domains, aligned=shift.members[-1:])):
        return (shift.members,)
    groups = []
    tail = _aligned_tail(graph, base, index=index)
    if tail:
        # Include adjacent default maps when they already form one stream.
        head = tail[0]
        preceding = []
        while nodes[head].kernel.kind == 'MapOp' and len(incoming[head]) == 1:
            edge, = incoming[head]
            prev = edge.producer
            channel = channels[edge.edge_id]
            if (prev not in eligible or nodes[prev].kernel.kind != 'MapOp'
                    or channel.mode != 'memory_incremental' or channel.routing != 'forward'):
                break
            preceding.append(prev)
            head = prev
        chain = (*reversed(preceding), *tail)
        if _local_profile(nodes, [owners[o] for o in chain], hosts=hosts, source_domains=source_domains,
                          aligned=frozenset(tail[1:])):
            groups.append(chain)
            eligible.difference_update(chain)
    following = {}
    for o in eligible:
        edge, = outgoing[o]
        nxt = edge.consumer
        if nxt not in eligible:
            continue
        channel = channels[edge.edge_id]
        if (channel.routing == 'forward' and channel.mode == 'memory_incremental'
                and _routing(nodes[nxt], edge.input_port) == ('forward', ())
                and len(owners[o].partitions) == len(owners[nxt].partitions)):
            following[o] = nxt
    starts = eligible - set(following.values())
    for first in nodes:  # stable graph order, independent of edge enumeration
        if first not in starts:
            continue
        path = [first]
        while path[-1] in following:
            path.append(following[path[-1]])
        # A multi-input producer is only a head. Never cross its input
        # boundary, move a projection through a callback, or split a task.
        edge, = incoming[first]
        head = edge.producer
        if ((not writes or head in prefix_allowed) and nodes[first].kernel.kind in _FIELD_OPS and head in owners
                and len(owners[head].occurrences) == len(outgoing[head]) == 1
                and channels[edge.edge_id].mode == 'memory_incremental'
                and channels[edge.edge_id].routing == 'forward'
                and _projection_head(nodes[head], incoming[head], channels)):
            end = 0
            while end < len(path) and nodes[path[end]].kernel.kind in _FIELD_OPS and not task[path[end]]:
                end += 1
            prefix = (head, *path[:end])
            if (any(nodes[o].kernel.kind != 'RenameColumnsOp' for o in prefix[1:])
                    and _local_profile(nodes, [owners[o] for o in prefix], hosts=hosts, source_domains=source_domains)):
                groups.append(prefix)
                path = path[end:]
        for chain in _segments(path, nodes, task, sizes):
            if _local_profile(nodes, [owners[o] for o in chain], hosts=hosts, source_domains=source_domains):
                groups.append(chain)
            elif len(chain) > 2:
                # Static preflight only. Keep smaller proven groups on a
                # constrained host without another whole-plan search.
                for part in _fallback_segments(chain, nodes):
                    inside = Counter(task[o] for o in part if task[o])
                    if all(sizes[t] == count for t, count in inside.items()) and _local_profile(
                            nodes, [owners[o] for o in part], hosts=hosts, source_domains=source_domains):
                        groups.append(part)
    return tuple(groups)


def preserves_boundaries(base, trial, groups, *, graph=None):
    """Compare a verified trial with the reference, which may lack control space."""
    from .dataflow_place import _stage_of_occurrence

    if (not trial.operator_checkpoint or trial.policy != base.policy or trial.recovery != base.recovery
            or trial.sources != base.sources or trial.splits != base.splits
            or trial.operator_checkpoint['schema'] != base.operator_checkpoint['schema']):
        return False
    before = _stage_of_occurrence(base.stages)
    heads = {group[0]: group for group in groups}
    aligned, touched = set(), set()
    shift = None
    if any(len(before[o].partitions) != len(before[g[0]].partitions) for g in groups for o in g):
        tail = _aligned_tail(graph, base) if graph is not None else ()
        if tail and any(g[-len(tail):] == tail for g in groups):
            aligned = set(tail[1:])
        else:
            shift = _write_projection_shift(graph, base) if graph is not None else None
            if not shift or groups != (shift.members,):
                return False
            aligned = {shift.members[-1]}
        touched = {e.edge_id for e in graph.edges if e.producer in aligned or e.consumer in aligned}
    if len(trial.stages) != len(base.stages) - sum(len(group) - 1 for group in groups):
        return False
    for stage in trial.stages:
        head = stage.occurrences[0]
        if (stage.occurrences != heads.get(head, before[head].occurrences)
                or stage.partitions != before[head].partitions
                or any(stage.replica_target != (1 if o in aligned else before[o].replica_target)
                       or len(stage.partitions) != (1 if o in aligned else len(before[o].partitions))
                       for o in stage.occurrences)):
            return False
    # Validation binds each distribution to its ordered partition vector and
    # each checkpoint unit to its original occurrence, inputs, outputs and scope.
    # A merged member now uses its head's partition names at the same ordinals.
    original = {e.edge_id: e for e in base.exchanges}
    after = _stage_of_occurrence(trial.stages)
    edges = {e.edge_id: e for e in graph.edges} if graph is not None else {}
    for e in trial.exchanges:
        old = original[e.edge_id]
        edge = edges.get(e.edge_id)
        if edge and (e.producer_partitions != after[edge.producer].partitions
                     or e.consumer_partitions != after[edge.consumer].partitions):
            return False
        changed = e.edge_id in touched
        external = shift and e.edge_id == shift.after
        routing = 'rebalance' if external else 'forward' if changed else old.routing
        if (e.routing != routing or e.keys != old.keys or e.mode != old.mode
                or e.route_epoch != old.route_epoch or e.scope_id != old.scope_id
                or e.read_domain != old.read_domain or e.storage_bytes != old.storage_bytes
                or e.transport_requirement != old.transport_requirement):
            return False
        if external:
            prior = original[shift.before]
            if (len(e.producer_partitions) != 1 or e.consumer_partitions != old.consumer_partitions
                    or not e.distribution or e.distribution.kind != 'round_robin'
                    or e.credit_rows > min(old.credit_rows, prior.credit_rows)
                    or e.credit_bytes > min(old.credit_bytes, prior.credit_bytes)):
                return False
            continue
        if e.producer_partitions != e.consumer_partitions and (
                e.credit_rows != old.credit_rows or e.credit_bytes != old.credit_bytes):
            return False
        if changed:
            # validate_layouts has independently recomputed lineage. These
            # streams must all now have exactly one producer and one reader.
            if (len(e.producer_partitions) != 1 or len(e.consumer_partitions) != 1
                    or not e.distribution or e.distribution.kind != 'single'):
                return False
        elif e.distribution != old.distribution and (
                not e.distribution or not old.distribution
                or replace(e.distribution, partitions=old.distribution.partitions) != old.distribution):
            return False
    return True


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
