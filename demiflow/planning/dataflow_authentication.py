"""Read-only authentication of original physical facts, without execution admission.

The seal owner authenticates references and read budgets. This check preserves
historical bytes and validates graph/placement identity; it never opens a
source, loads a callable, prepares an account or asks a current resource owner.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def validate_physical_identity(graph, physical):
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest, compute_physical_digest, compute_chunk_domain_id
    from .dataflow_training import physical_values, reference_only_sources
    from demiflow.execution.contracts.dataflow import DataflowGraph, PhysicalDataflow

    def require(condition, message):
        if not condition:
            raise DataflowError('INVALID_CONTRACT', message)

    require(type(graph) is DataflowGraph and type(physical) is PhysicalDataflow,
            'Physical authentication requires original typed plans')
    require(physical.dag_id == graph.dag_id == compute_graph_digest(graph),
            'Physical graph identity differs from the original declaration')
    require(compute_physical_digest(physical) == physical.plan_id,
            'plan_id does not match the canonical physical projection')
    from .operator_checkpoints import validate_operator_checkpoint_topology
    validate_operator_checkpoint_topology(graph, physical)
    nodes = {node.occurrence_id: node for node in graph.nodes}
    require(len(nodes) == len(graph.nodes), 'Duplicate original graph occurrence')
    require(len(graph.nodes) + len(graph.jobs) <= physical.bounds.max_nodes
            and len(graph.edges) + len(graph.value_edges) <= physical.bounds.max_edges,
            'Original graph exceeds its declared structural bounds')
    stages, members, partitions = {}, {}, {}
    for stage in physical.stages:
        require(stage.stage_id not in stages and stage.occurrences and stage.partitions,
                'Duplicate or empty original stage')
        stages[stage.stage_id] = stage
        require(len(stage.partitions) <= physical.bounds.max_partitions,
                'Original stage exceeds its declared partition bound')
        for partition in stage.partitions:
            require(partition not in partitions, 'Duplicate original stage partition')
            partitions[partition] = stage.stage_id
        for occurrence in stage.occurrences:
            require(occurrence in nodes and occurrence not in members,
                    'Unknown or multiply owned original occurrence')
            members[occurrence] = stage.stage_id
    refs = reference_only_sources(graph)
    require(set(members) == set(nodes) - refs, 'Original stages do not cover executable occurrences')
    require((physical.jobs, physical.value_edges) == physical_values(graph, physical.stages),
            'Original physical value bindings differ from the graph')
    edges = {edge.edge_id: edge for edge in graph.edges}
    require(len(edges) == len(graph.edges), 'Duplicate original graph edge')
    incoming = {occ: set() for occ in nodes}
    outgoing = {occ: [] for occ in nodes}
    for edge in graph.edges:
        require(edge.producer in members and edge.consumer in members,
                'Original edge names an unknown execution occurrence')
        ports = {port.name for port in nodes[edge.consumer].kernel.inputs}
        require(edge.input_port in ports and edge.input_port not in incoming[edge.consumer],
                'Original edge has an unknown or duplicate input port')
        incoming[edge.consumer].add(edge.input_port)
        outgoing[edge.producer].append(edge.consumer)
    require(all(incoming[occ] == {port.name for port in node.kernel.inputs} for occ, node in nodes.items()),
            'Original graph lacks a declared input')
    require(len(set(graph.sources)) == len(graph.sources) and set(graph.sources) <= nodes.keys()
            and len(set(graph.terminals)) == len(graph.terminals) and set(graph.terminals) <= nodes.keys(),
            'Original graph source or terminal identities are invalid')
    require(all(nodes[key].kind == 'source' for key in graph.sources)
            and all(nodes[key].kind == 'terminal' for key in graph.terminals),
            'Original graph source or terminal kind differs')
    jobs = {job.occurrence_id for job in graph.jobs}
    require(len(jobs) == len(graph.jobs) and not jobs.intersection(nodes),
            'Original training identity is duplicate')
    all_nodes = set(nodes) | jobs
    indegree = {occ: 0 for occ in all_nodes}
    adjacency = {occ: [] for occ in all_nodes}
    for edge in (*graph.edges, *graph.value_edges):
        require(edge.producer in all_nodes and edge.consumer in all_nodes,
                'Original dependency has an unknown member')
        indegree[edge.consumer] += 1
        adjacency[edge.producer].append(edge.consumer)
    ready = [occ for occ, count in indegree.items() if count == 0]
    depth = {occ: 0 for occ in all_nodes}
    visited = 0
    while ready:
        occurrence = ready.pop()
        visited += 1
        require(depth[occurrence] <= physical.bounds.max_depth,
                'Original graph exceeds its declared depth')
        for consumer in adjacency[occurrence]:
            depth[consumer] = max(depth[consumer], depth[occurrence] + 1)
            indegree[consumer] -= 1
            if indegree[consumer] == 0:
                ready.append(consumer)
    require(visited == len(all_nodes), 'Original graph contains a dependency cycle')
    reached, stack = set(), list(graph.sources)
    while stack:
        occurrence = stack.pop()
        if occurrence not in reached:
            reached.add(occurrence)
            stack.extend(outgoing[occurrence])
    require(set(graph.terminals) <= reached and set(members) <= reached,
            'Original execution members are unreachable')
    sources = {source.source_id: source for source in physical.sources}
    require(len(sources) == len(physical.sources) and set(sources) == set(graph.sources),
            'Original source snapshots differ from graph sources')
    split_ids = set()
    for split in physical.splits:
        require(split.source_id in sources and split.source_id not in refs and split.split_id not in split_ids,
                'Original source split identity is missing, duplicated or reference-only')
        split_ids.add(split.split_id)
    selected, channels, finite = {}, set(), {}
    domains = {physical.policy.store_id} | {split.required_domain for split in physical.splits}
    for exchange in physical.exchanges:
        require(exchange.edge_id in edges and exchange.edge_id not in selected and exchange.channel_id not in channels,
                'Unknown or repeated original exchange')
        selected[exchange.edge_id] = exchange
        channels.add(exchange.channel_id)
        edge = edges[exchange.edge_id]
        require(set(exchange.producer_partitions) <= set(stages[members[edge.producer]].partitions)
                and set(exchange.consumer_partitions) <= set(stages[members[edge.consumer]].partitions)
                and exchange.read_domain in domains, 'Original exchange changed its endpoints or read domain')
        if exchange.mode == 'finite_sealed':
            require(exchange.scope_id is not None and exchange.scope_id not in finite,
                    'Original finite exchange lacks a unique scope')
            finite[exchange.scope_id] = exchange
    require(set(selected) == set(edges), 'Original exchanges do not cover the graph')
    scopes = {scope.scope_id: scope for scope in physical.scopes}
    require(len(scopes) == len(physical.scopes) and set(scopes) == set(finite),
            'Original finite scopes differ from their exchanges')
    require(all(scope.membership == finite[key].producer_partitions for key, scope in scopes.items()),
            'Original finite scope changed producer membership')
    cohorts = [key for group in physical.residency.simultaneous_groups for key in group]
    require(len(cohorts) == len(set(cohorts)) and set(cohorts) == set(stages)
            and all(physical.residency.simultaneous_groups), 'Original residency membership is incomplete')
    domain_members = {}
    for domain_id, chunk in physical.chunk_policies.items():
        original_splits = tuple(split.split_id for split in physical.splits if split.source_id in chunk.occurrences)
        require(domain_id == chunk.domain_id == compute_chunk_domain_id(graph.action_id,
                    physical.plan_revision, chunk.occurrences, original_splits)
                and chunk.source_split_ids == original_splits
                and set(chunk.occurrences) <= members.keys()
                and not set(chunk.occurrences).intersection(domain_members),
                'Original chunk domain changed identity or membership')
        domain_members.update((occurrence, domain_id) for occurrence in chunk.occurrences)
    for edge in graph.edges:
        producer, consumer = domain_members.get(edge.producer), domain_members.get(edge.consumer)
        require(producer == consumer == selected[edge.edge_id].chunk_domain_id,
                'Original exchange changed its domain identity')
