"""D11 restricted transport candidates, proved only from neutral sealed facts.

``any`` is always proved first. A ``same_host_shared`` edge is selected only
after the universal proof fails, and only when every fact below holds; a fact
that its owner reports as absent (None) keeps the edge ``any``:

* 05 ``source_native_output_bound``: the producer is an original graph source
  whose every row is direct native output with one complete backing;
* 11 ``buffer_transport_residency``: producer, receiver and preparation charges
  for the universal copy and for the shared backing, from the same arguments;
* 10 ``native_input_workspace_bound``: the consumer seals
  native_input=preserve_backing; otherwise it keeps one full backing copy;
* 16/08 ``HostDescriptor.shared_memory``: the restricted group runs only on a
  host whose actual probe proved it (``_prove_host_groups``); B still validates
  the actual endpoint pair before business starts.

The consumer floor removes at most the universal private input body and first
charges every live delivery's receiver shell and pins (``native_floor``).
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
    backing_bytes: int = 0

    @property
    def consumer_relief_bytes(self):
        """Per-window receiver bytes saved by the shared candidate (never negative)."""
        saved = self.universal.receiver_bytes - self.shared.receiver_bytes - self.consumer_materialization_bytes
        return max(0, saved) * self.window_rows


def native_source_bound(graph, snapshots, splits, occurrence, *, bounds):
    """The 05 native bound of one original source occurrence, or None."""
    from demiflow.execution.sources import native_output
    if occurrence not in graph.sources:
        return None
    snapshot = next((item for item in snapshots if item.source_id == occurrence), None)
    owned = tuple(split for split in splits if split.source_id == occurrence)
    if snapshot is None or not owned:
        return None
    return native_output.source_native_output_bound(snapshot, owned, bounds=bounds)


def consumer_materialization_bytes(node, bound, *, bounds):
    """Receiver bytes the consuming kernel holds besides the shared backing.

    Only the sealed 10 fact execution_contract.native_input=preserve_backing,
    whose pure native_input_workspace_bound returns the bounded workspace,
    waives the body copy. Without that fact the consumer keeps a full backing.
    """
    from demiflow.execution.compiler_support import dataflow_native
    workspace = dataflow_native.native_input_workspace_bound(node.kernel, bound, bounds=bounds)
    return bound.backing_bytes if workspace is None else workspace


def window_rows(exchange, bound):
    """Records simultaneously alive at the receiver: the sealed delivery count.

    Every queued/prefetched delivery of the edge may be alive at once, so its
    shell and pins are charged for all of them. Bytes never derive a row count.
    """
    del bound
    return exchange.credit_rows


def _costs(bound):
    from demiflow.execution.contracts.buffer_layout import buffer_transport_residency
    common = dict(backing_bytes=bound.backing_bytes, layout_encoded_bytes=bound.encoded_bytes,
                  layout_resident_bytes=bound.metadata_bytes, buffer_count=1, direct_output=True)
    return (buffer_transport_residency(shared_backing=False, **common),
            buffer_transport_residency(shared_backing=True, **common))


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
    node = next(item for item in graph.nodes if item.occurrence_id == edge.consumer)
    return TransportCandidate(exchange.edge_id, edge.producer, edge.consumer, window_rows(exchange, bound),
                              costs[0], costs[1], consumer_materialization_bytes(node, bound, bounds=bounds),
                              bound.backing_bytes)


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
        if bound is None:
            continue
        costs = _costs(bound)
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
            raise _error('INVALID_CONTRACT', 'Restricted transport lacks its native source proof')
        if candidate.consumer_relief_bytes <= 0:
            raise _error('INVALID_CONTRACT', 'Restricted transport has no proved relief over the universal candidate')
        producer = owners.get(exchange.producer_partitions[0])
        consumer = owners.get(exchange.consumer_partitions[0])
        if producer is None or consumer is None or producer.work_buffer_bytes is None or consumer.work_buffer_bytes is None:
            raise _error('INVALID_CONTRACT', 'Restricted transport requires bound endpoint work buffers')
        # The producer already holds the same body and metadata under any; only a
        # private->shared copy (not direct output) adds a preparation peak. The
        # consumer side is the native window, rechecked by validate_native_windows.
        extra = max(0, candidate.shared.preparation_bytes - candidate.universal.preparation_bytes)
        if producer.work_buffer_bytes < candidate.window_rows * extra:
            raise _error('RESOURCE_INFEASIBLE', 'Restricted transport preparation exceeds its producer work buffer')


def _default_window(graph, bounds):
    """The original plan_exchanges credit ceiling; sealed edges can only be smaller."""
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
    ceilings = sealed_execution_ceilings(graph)
    rows = max(1, min(256, bounds.max_pending_events))
    credit = max(1, min(bounds.max_resident_bytes, bounds.max_batch_bytes * 4))
    return SimpleNamespace(credit_rows=min(rows, ceilings.get('inflight_rows', rows)),
                           credit_bytes=min(credit, ceilings.get('inflight_bytes', credit)))


def native_floor(node, inputs, bounds):
    """The kernel floor proved by its restricted native inputs (root rulings 31/32).

    Only the universal floor's private input body may be removed, and at most
    min(max_batch_bytes, live rows x complete backing). Every live delivery's
    receiver shell, pins, metadata and materialization is charged first, so the
    result is the net floor. Output, state and fixed costs are never removed,
    and the sealed native_input_min_bytes is a hard lower limit.
    """
    config = node.kernel.configuration
    universal = config.get('codec_min_bytes', node.kernel.profile.requests['memory_bytes'])
    removable = min(bounds.max_batch_bytes, sum(item.window_rows * item.backing_bytes for item in inputs))
    shells = sum(item.window_rows * (item.shared.receiver_bytes + item.consumer_materialization_bytes)
                 for item in inputs)
    return max(config['native_input_min_bytes'], universal - removable + shells)


def native_window_graph(graph, edges, *, snapshots, splits, bounds):
    """A selection view whose qualified consumers use their native floor, or None.

    A consumer qualifies only when it seals native_input_min_bytes and every one
    of its inputs is a proved shared edge. Its floor is native_floor over the
    largest original delivery window (sealed edges can only be smaller).
    """
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    selected = set(edges)
    window = _default_window(graph, bounds)
    lowered = {}
    for node in graph.nodes:
        config = node.kernel.configuration
        inputs = [edge for edge in graph.edges if edge.consumer == node.occurrence_id]
        if config.get('native_input_min_bytes') is None or not inputs or any(
                edge.edge_id not in selected for edge in inputs):
            continue
        proved = [edge_candidate(graph, _Probe(edge.edge_id, window.credit_rows, window.credit_bytes),
                                 snapshots=snapshots, splits=splits, bounds=bounds) for edge in inputs]
        if any(item is None for item in proved):
            continue
        floor = native_floor(node, proved, bounds)
        if floor < config.get('codec_min_bytes', node.kernel.profile.requests['memory_bytes']):
            lowered[node.occurrence_id] = floor
    if not lowered:
        return None
    nodes = tuple(replace(node, kernel=replace(node.kernel, configuration={
        **thaw_json(node.kernel.configuration), 'codec_min_bytes': lowered[node.occurrence_id]}))
        if node.occurrence_id in lowered else node for node in graph.nodes)
    return replace(graph, nodes=nodes)


@dataclass(frozen=True)
class _Probe:
    """The original live memory edge shape used before an exchange is sealed."""
    edge_id: str
    credit_rows: int
    credit_bytes: int
    mode: str = 'memory_incremental'
    distribution: object = True
    chunk_domain_id: object = None


def validate_native_windows(graph, physical, windows):
    """Every kernel window below its universal floor must be a proved native window.

    Conversely a sealed restricted edge must enable such a window: when the
    universal candidate already fits, shared transport is not forced.
    """
    exchanges = {edge.edge_id: edge for edge in physical.exchanges}
    consumers = {edge.edge_id: edge.consumer for edge in graph.edges}
    for exchange in physical.exchanges:
        if exchange.transport_requirement != 'any' and consumers.get(exchange.edge_id) not in windows:
            raise _error('INVALID_CONTRACT', 'Restricted transport enables no native kernel window')
    nodes = {node.occurrence_id: node for node in graph.nodes}
    for occ, window in windows.items():
        native = nodes[occ].kernel.configuration.get('native_input_min_bytes')
        inputs = [edge for edge in graph.edges if edge.consumer == occ]
        if native is None or not inputs:
            raise _error('INVALID_CONTRACT', 'Kernel window is below its universal floor without a native input proof')
        proved = []
        for edge in inputs:
            exchange = exchanges.get(edge.edge_id)
            if exchange is None or exchange.transport_requirement != SHARED:
                raise _error('INVALID_CONTRACT', 'A native kernel window requires every input sealed same_host_shared')
            candidate = edge_candidate(graph, exchange, snapshots=physical.sources,
                                       splits=physical.splits, bounds=physical.bounds)
            if candidate is None:
                raise _error('INVALID_CONTRACT', 'Native kernel window lacks its native source proof')
            proved.append(candidate)
        if window < native_floor(nodes[occ], proved, physical.bounds):
            raise _error('RESOURCE_INFEASIBLE', 'Native kernel window cannot hold its receiver shell and pins')
