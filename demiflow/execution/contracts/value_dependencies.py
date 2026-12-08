"""Passive membership shared by placement and local checkpoint proofs."""


def reference_only_sources(graph):
    """Fixed versions remain in the sealed graph without executing row work."""
    fixed = {edge.producer for edge in graph.value_edges if edge.kind == 'fixed_dataset'}
    row_sources = {edge.producer for edge in graph.edges}
    return (fixed & set(graph.sources)) - row_sources


def row_resource_graph(graph):
    """Project row owners for passive format queries, never for sealing.

    Job/value declarations remain in the original sealed graph and their
    existing admission path. A version-only source has no retained row body.
    """
    from dataclasses import replace
    refs = reference_only_sources(graph)
    if not refs and not graph.jobs:
        return graph
    nodes = tuple(node for node in graph.nodes if node.occurrence_id not in refs)
    return replace(graph, nodes=nodes, sources=tuple(occ for occ in graph.sources if occ not in refs),
        jobs=(), value_edges=(), program_loads=(None if graph.program_loads is None else
            {occ: value for occ, value in graph.program_loads.items() if occ in {node.occurrence_id for node in nodes}}))
