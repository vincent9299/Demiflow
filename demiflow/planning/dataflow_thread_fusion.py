"""Co-locate a bounded incremental suffix DAG in one admitted worker.

Sources stay independent: a blocking source must never starve async completions
or timed batch flushes. Logical state/recovery/effect declarations remain intact.
"""
from dataclasses import replace
from ..resources.contracts import ResourceProfile

_TERMINALS = frozenset({'take', 'take_all', 'iter_rows', 'iter_batches',
    'count', 'columns', 'schema', 'size_bytes', 'materialize', 'run_stream', 'run',
    'write_lance', 'write_file'})


def fuse_thread_suffix(graph, stages, *, policy, bounds, hosts):
    if not policy.fusion:
        return stages
    if any('graph_route' in node.kernel.configuration for node in graph.nodes):
        # Named graph readers are independent physical partitions. The graph
        # adapter owns their explicit exchange boundaries and private tags.
        return stages
    nodes = {n.occurrence_id: n for n in graph.nodes}
    incoming, outgoing = {}, {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge)
        outgoing.setdefault(edge.producer, []).append(edge)
    over_workers = (policy.max_active_workers is not None
        and sum(len(stage.partitions) for stage in stages) > policy.max_active_workers)
    # Ordinary synchronous CPU DAGs execute their kernels serially inside the
    # existing GraphRunner. Keep the source independent, but avoid a durable
    # worker handoff for every tiny map when the declared worker ceiling would
    # otherwise split the graph. Stateful/asynchronous/device/finite kernels
    # retain their existing independent scheduling and resource contracts.
    pure_dag_suffix = (policy.max_active_workers is not None
        and policy.max_active_workers >= 2 and over_workers
        and len(graph.terminals) == 1
        and all(nodes[t].kernel.effect == 'pure' and nodes[t].kernel.state == 'none'
                and nodes[t].kernel.resource_role == 'cpu' for t in graph.terminals)
        and all(n.kind in {'source', 'terminal'} or (
            n.kernel.effect == 'pure' and n.kernel.state == 'none'
            and n.kernel.resource_role == 'cpu'
            and (n.kind == 'transform' and n.kernel.mergeable
                 or n.kind == 'relational' and n.kernel.kind == 'union')
            and all(p.requirement == 'incremental' for p in n.kernel.inputs)
            and n.kernel.configuration.get('concurrency', 1) == 1
            and not n.kernel.configuration.get('streaming_map')
            and not n.kernel.configuration.get('flush_interval')) for n in graph.nodes))
    # A default four-worker linear pipeline must not park every pure map just
    # because it has more than four logical stages. Reuse the already supported
    # source + suffix ownership, preserving every original logical kernel.
    # Broader/shared DAGs retain their existing small-worker/prepend rules.
    linear_suffix = (policy.provider == 'local' and policy.max_active_workers is not None
        and policy.max_active_workers >= 2 and over_workers
        and len(graph.sources) == len(graph.terminals) == 1
        and all(len(incoming.get(n.occurrence_id, ())) <= 1
                and len(outgoing.get(n.occurrence_id, ())) <= 1 for n in graph.nodes)
        and all(n.kernel.effect == 'pure' and n.kernel.resource_role == 'cpu'
                for n in graph.nodes if n.kind not in {'source', 'terminal'}))
    # Small-worker pipelines need the same source + suffix layout for ordinary
    # per-task transforms. Co-location keeps each original kernel's task/state
    # boundaries, including atomic expansion into a downstream batch consumer.
    bounded_suffix = pure_dag_suffix or linear_suffix or (policy.provider == 'local' and policy.max_active_workers == 2
        and over_workers)
    # A shared upstream feeding both prepend ports must run once. Preserve all
    # input owners/ports, but put the prepend and its result consumer together
    # when that removes an otherwise unnecessary worker-budget phase boundary.
    prepend_tail = (policy.provider == 'local' and policy.max_active_workers is not None
        and sum(len(s.partitions) for s in stages) > policy.max_active_workers
        and any(n.kernel.kind == 'StreamPrependOp' for n in graph.nodes))
    # Both providers execute these kernels through the same GraphRunner. Keep
    # the independent source and summed concurrent CPU/memory grant on Ray too;
    # provider choice alone must not force an unparkable queue past its worker
    # ceiling. The per-host and explicit-profile checks below still apply.
    async_suffix = (policy.max_active_workers is not None
        and sum(len(s.partitions) for s in stages) > policy.max_active_workers
        and any(n.kernel.kind in {'AsyncMapOp', 'DeduplicateOp'} for n in graph.nodes))
    if policy.worker_mode != 'thread' and not bounded_suffix and not prepend_tail and not async_suffix:
        return stages
    owner = {occ: stage for stage in stages for occ in stage.occurrences}
    used, replacements = set(), {}
    for terminal in graph.terminals:
        if nodes[terminal].kernel.kind not in _TERMINALS:
            continue
        # Follow every declared input port. A shared branch remains one node
        # owned by one worker; GraphRunner still calls the original kernels and
        # propagates each edge/EOI separately. Source owners are never included.
        selected, pending = {terminal}, [terminal]
        while pending:
            current = pending.pop()
            inputs = incoming.get(current, ())
            if nodes[current].kernel.kind == 'union' and nodes[current].kernel.configuration.get('ordered'):
                continue
            if not bounded_suffix and len(inputs) != 1:
                continue
            for edge in inputs:
                candidate = edge.producer
                if candidate in selected or candidate in used:
                    continue
                node, stage = nodes[candidate], owner[candidate]
                kernel = node.kernel
                native_committing = (kernel.effect == 'committing'
                    and kernel.state in {'adapter', 'auto_json', 'nonrecoverable'}
                    and kernel.kind == 'DeduplicateOp' and kernel.resource_role == 'cpu')
                prepend = (prepend_tail and kernel.kind == 'StreamPrependOp'
                           and {port.name: port.requirement for port in kernel.inputs}
                           == {'main': 'incremental', 'prefix': 'finite_complete'})
                if (not (node.kind == 'transform' or node.kind == 'relational' and kernel.kind == 'union')
                        or not (kernel.effect == 'pure' and kernel.resource_role == 'cpu' or native_committing)
                        or not (prepend or kernel.inputs
                                and all(port.requirement == 'incremental' for port in kernel.inputs))
                        or not bounded_suffix and len(outgoing.get(candidate, ())) != 1
                        or len(stage.occurrences) != 1 or len(stage.partitions) != 1
                        or stage.profile.limits or stage.profile.requirements
                        or set(stage.profile.requests) - {'cpu_millis', 'memory_bytes'}):
                    continue
                selected.add(candidate)
                pending.append(candidate)
        # partition_stages already established topological order. Preserve it
        # so mixed fan-in and per-task callbacks retain original ownership.
        suffix = [o for stage in stages for o in stage.occurrences if o in selected]
        members = [owner[occ] for occ in suffix]
        if (len(suffix) < 2 or any(len(s.partitions) != 1 or len(s.occurrences) != 1
                    or s.profile.limits or s.profile.requirements
                    or set(s.profile.requests) - {'cpu_millis', 'memory_bytes'} for s in members)
                or not (bounded_suffix or any(nodes[o].kernel.configuration.get('streaming_map')
                           or nodes[o].kernel.kind in {'AsyncMapOp', 'DeduplicateOp'}
                           or prepend_tail and nodes[o].kernel.kind == 'StreamPrependOp' for o in suffix))):
            continue
        resident = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in members)
        # GraphRunner passes the very same immutable Record directly into a
        # co-located synchronous consumer. Count that handoff once: upstream
        # already owns it while consumer.push is on the same business stack.
        # Fixed/custom grants, queued calls and finite spools have no such proof.
        discounted_inputs = set()
        for edge in graph.edges:
            if (edge.producer not in selected or edge.consumer not in selected
                    or edge.consumer in discounted_inputs):
                continue
            endpoints = (nodes[edge.producer].kernel, nodes[edge.consumer].kernel)
            if all(k.state == 'none' and k.effect == 'pure' and k.resource_role == 'cpu'
                   and not k.configuration.get('streaming_map')
                   and k.kind != 'AsyncMapOp'
                   and k.configuration.get('concurrency', 1) == 1
                   and 'codec_min_bytes' in k.configuration
                   and k.profile.requests['memory_bytes'] >= bounds.max_row_bytes + bounds.max_batch_bytes
                   for k in endpoints):
                discounted_inputs.add(edge.consumer)
                resident -= min(bounds.max_row_bytes, bounds.max_batch_bytes,
                                endpoints[0].output_bound_bytes)
        if resident > bounds.max_resident_bytes - max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)):
            continue
        # All pure synchronous kernels share one business thread: their CPU
        # time does not overlap. Memory windows still coexist and are summed.
        # Concurrent/stateful suffixes keep the original summed CPU admission.
        cpu = (max if pure_dag_suffix else sum)(s.profile.requests['cpu_millis'] for s in members)
        # Cluster totals do not prove that a single fused owner fits one host.
        # Keep independently placeable stages when no verified host fits.
        if not any(cpu <= host.logical_resources.get('cpu_millis',
                       host.logical_resources.get('cpu', 0) * 1000)
                   and resident <= host.logical_resources.get('memory_bytes', 0)
                   for host in hosts):
            continue
        merged = replace(members[0], occurrences=tuple(suffix),
            profile=ResourceProfile(requests={'cpu_millis': cpu,
                                              'memory_bytes': resident}),
            replica_min=1, replica_target=1, replica_max=1, resident_bytes=resident,
            output_bytes=sum(s.output_bytes for s in members), state_bytes=sum(s.state_bytes for s in members),
            kernel_refs=tuple(dict.fromkeys(ref for s in members for ref in s.kernel_refs)))
        replacements[members[0].stage_id] = merged
        used.update(suffix)
    return tuple(replacements[s.stage_id] if s.stage_id in replacements else s
                 for s in stages if s.stage_id in replacements or not any(o in used for o in s.occurrences))
