"""D11 restricted transport candidates, proved only from neutral sealed facts.

``any`` stays the first candidate: the ordinary universal-copy proof already
lives in each kernel's input window. A ``same_host_shared`` edge is legal only
when every fact below holds; a missing fact leaves the edge ``any``:

* the producer is an original graph source whose 05 snapshot fact
  ``source_native_output_bound`` proves every row is direct native output with
  one complete backing (never inferred from an operator or format name);
* 11's pure ``buffer_transport_residency`` gives the producer, receiver and
  preparation charges, evaluated for both the universal copy and the shared
  backing with the same arguments;
* the consumer is relieved by the shared candidate. Its in-place materialization
  is not yet a sealed 10 fact, so the receiver conservatively keeps one full
  backing copy: the relief is then zero and no restricted candidate is made;
* the restricted group is placed on a host whose actual ``shared_memory``
  probe proved true (checked by ``_prove_host_groups``). B still validates the
  actual endpoint pair before business starts.

No grant is reduced here; every charge equals the runtime's pure formula.
"""
from __future__ import annotations

from dataclasses import dataclass

from demiflow.execution.contracts.dataflow_errors import DataflowError

SHARED = 'same_host_shared'


def _error(code, message):
    return DataflowError(code, message)


@dataclass(frozen=True)
class TransportCandidate:
    edge_id: str
    producer: str
    consumer: str
    window_rows: int
    universal: object
    shared: object
    consumer_materialization_bytes: int

    @property
    def consumer_relief_bytes(self):
        """Per-window receiver bytes saved by the shared candidate (never negative)."""
        saved = self.universal.receiver_bytes - self.shared.receiver_bytes - self.consumer_materialization_bytes
        return max(0, saved) * self.window_rows


def _cost_function():
    try:
        from demiflow.execution.contracts.buffer_layout import buffer_transport_residency
    except ImportError:
        return None
    return buffer_transport_residency


def _bound_function():
    try:
        from demiflow.execution.sources.native_output import source_native_output_bound
    except ImportError:
        return None
    return source_native_output_bound


def native_source_bound(graph, snapshots, splits, occurrence, *, bounds):
    """The 05 native bound of one original source occurrence, or None."""
    query = _bound_function()
    if query is None or occurrence not in graph.sources:
        return None
    snapshot = next((item for item in snapshots if item.source_id == occurrence), None)
    owned = tuple(split for split in splits if split.source_id == occurrence)
    if snapshot is None or not owned:
        return None
    return query(snapshot, owned, bounds=bounds)


def _input_workspace_function():
    try:
        from demiflow.execution.compiler_support.dataflow_native import native_input_workspace_bound
    except ImportError:
        return None
    return native_input_workspace_bound


def consumer_materialization_bytes(node, bound, *, bounds):
    """Receiver bytes the consuming kernel holds besides the shared backing.

    Only the sealed 10 fact execution_contract.native_input=preserve_backing,
    with its pure native_input_workspace_bound, proves the kernel keeps the
    original backing and needs a bounded metadata workspace instead of a body
    copy. Any missing field, function or bound keeps one full backing copy.
    """
    contract = node.kernel.configuration.get('execution_contract')
    query = _input_workspace_function()
    if (not hasattr(contract, 'get') or contract.get('native_input') != 'preserve_backing'
            or query is None):
        return bound.backing_bytes
    workspace = query(node.kernel, bound, bounds=bounds)
    if type(workspace) is not int or workspace < 0:
        return bound.backing_bytes
    return workspace


def window_rows(exchange, bound):
    per_row = max(1, bound.backing_bytes)
    return max(1, min(exchange.credit_rows, exchange.credit_bytes // per_row))


def _costs(bound):
    cost = _cost_function()
    if cost is None:
        return None
    common = dict(backing_bytes=bound.backing_bytes, layout_encoded_bytes=bound.encoded_bytes,
                  layout_resident_bytes=bound.metadata_bytes, buffer_count=1, direct_output=True)
    return cost(shared_backing=False, **common), cost(shared_backing=True, **common)


def edge_candidate(graph, exchange, *, snapshots, splits, bounds):
    """One restricted candidate for this exchange, or None when any fact is missing."""
    if (exchange.mode != 'memory_incremental' or exchange.distribution is None
            or exchange.chunk_domain_id is not None):
        return None
    edge = next((item for item in graph.edges if item.edge_id == exchange.edge_id), None)
    if edge is None:
        return None
    bound = native_source_bound(graph, snapshots, splits, edge.producer, bounds=bounds)
    if bound is None:
        return None
    costs = _costs(bound)
    if costs is None:
        return None
    node = next(item for item in graph.nodes if item.occurrence_id == edge.consumer)
    return TransportCandidate(exchange.edge_id, edge.producer, edge.consumer, window_rows(exchange, bound),
                              costs[0], costs[1], consumer_materialization_bytes(node, bound, bounds=bounds))


def restricted_candidates(graph, exchanges, *, snapshots, splits, bounds, hosts):
    """Beneficial same_host_shared candidates; empty unless a proved host exists."""
    if not any(getattr(host, 'shared_memory', False) is True for host in hosts):
        return {}
    result = {}
    for exchange in exchanges:
        if exchange.transport_requirement != 'any':
            continue
        candidate = edge_candidate(graph, exchange, snapshots=snapshots, splits=splits, bounds=bounds)
        if candidate is not None and candidate.consumer_relief_bytes > 0:
            result[exchange.edge_id] = candidate
    return result


def relieved_source_edges(graph, *, snapshots, splits, bounds, hosts):
    """Graph edges whose neutral facts give a positive per-row consumer relief."""
    if not any(getattr(host, 'shared_memory', False) is True for host in hosts):
        return ()
    nodes = {node.occurrence_id: node for node in graph.nodes}
    result = []
    for edge in graph.edges:
        bound = native_source_bound(graph, snapshots, splits, edge.producer, bounds=bounds)
        costs = None if bound is None else _costs(bound)
        if costs is None:
            continue
        materialized = consumer_materialization_bytes(nodes[edge.consumer], bound, bounds=bounds)
        if costs[0].receiver_bytes - costs[1].receiver_bytes - materialized > 0:
            result.append(edge.edge_id)
    return tuple(sorted(result))


def shared_stage_ids(stages, exchanges):
    """Stages that own a partition of a sealed same_host_shared edge."""
    owners = {partition: stage.stage_id for stage in stages for partition in stage.partitions}
    return frozenset(owners[partition] for edge in exchanges if edge.transport_requirement == SHARED
                     for partition in (*edge.producer_partitions, *edge.consumer_partitions)
                     if partition in owners)


def validate_transport_requirements(graph, physical):
    """Recompute every sealed restricted edge from the same neutral facts."""
    restricted = tuple(edge for edge in physical.exchanges if edge.transport_requirement != 'any')
    if not restricted:
        return
    owners = {partition: stage for stage in physical.stages for partition in stage.partitions}
    for exchange in restricted:
        if exchange.transport_requirement != SHARED:
            # 04 has no proof source for an actual same-process requirement.
            raise _error('INVALID_CONTRACT', 'Compiler restricted transport supports only a proved shared native edge')
        candidate = edge_candidate(graph, exchange, snapshots=physical.sources,
                                   splits=physical.splits, bounds=physical.bounds)
        if candidate is None:
            raise _error('INVALID_CONTRACT', 'Restricted transport lacks its native source or neutral cost proof')
        if candidate.consumer_relief_bytes <= 0:
            raise _error('INVALID_CONTRACT', 'Restricted transport has no proved relief over the universal candidate')
        producer = owners.get(exchange.producer_partitions[0])
        consumer = owners.get(exchange.consumer_partitions[0])
        if producer is None or consumer is None or producer.work_buffer_bytes is None or consumer.work_buffer_bytes is None:
            raise _error('INVALID_CONTRACT', 'Restricted transport requires bound endpoint work buffers')
        rows = candidate.window_rows
        if (producer.work_buffer_bytes < rows * candidate.shared.preparation_bytes
                or consumer.work_buffer_bytes < rows * (candidate.shared.receiver_bytes
                                                         + candidate.consumer_materialization_bytes)):
            raise _error('RESOURCE_INFEASIBLE', 'Restricted transport window exceeds its endpoint work buffers')
