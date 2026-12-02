"""Real range -> LimitOp graph with stand-ins only for the three not-yet-merged owner facts."""
import sys, types
from dataclasses import dataclass, replace
from demiflow import data
from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.planning import dataflow_place as place
from test_whole_replica_targets import (_host, _constants, lower_action, request, resolve_runtime_policy,
                                        SourceSnapshot, SourceSplit, identity)


@dataclass(frozen=True)
class ProbedHost(HostDescriptor):
    """Stand-in for the frozen 16/08 field HostDescriptor.shared_memory."""
    shared_memory: bool = False


def frozen_cost(*, backing_bytes, layout_encoded_bytes, layout_resident_bytes, buffer_count,
                shared_backing, direct_output, source_backing_bytes=None):
    """Stand-in for 11 buffer_transport_residency, exact frozen formula."""
    metadata = 2 * layout_resident_bytes + 2 * layout_encoded_bytes + 1024 + 256 * buffer_count
    producer = backing_bytes + metadata
    source = backing_bytes if source_backing_bytes is None else source_backing_bytes
    return types.SimpleNamespace(producer_bytes=producer, metadata_bytes=metadata,
        receiver_bytes=metadata + (0 if shared_backing else backing_bytes),
        preparation_bytes=producer + (source if shared_backing and not direct_output else 0))


def install(monkeypatch, bound):
    from demiflow.execution.contracts import buffer_layout
    monkeypatch.setattr(buffer_layout, 'buffer_transport_residency', frozen_cost, raising=False)
    module = types.ModuleType('demiflow.execution.sources.native_output')
    module.source_native_output_bound = lambda snapshot, splits, *, bounds: bound
    monkeypatch.setitem(sys.modules, 'demiflow.execution.sources.native_output', module)


def compile_limit(memory, *, shared, consumer='limit', batch=8192, row=4096, replay='attempt_only'):
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': row, 'max_batch_bytes': batch}, provider='local')
    dataset = data.range(8)
    dataset = dataset.limit(4) if consumer == 'limit' else dataset.select_columns(['id'])
    graph = lower_action(request(dataset), bounds=bounds).graph
    # attempt_only: no replayable store, so no durable parking candidate exists.
    identity_facts = {'count': 8, 'independent_completion': True} if replay == 'seek' else {}
    snap = SourceSnapshot(graph.sources[0], 'range', identity_facts, True, replay, None)
    loc = {'start': 0, 'end': 8}
    splits = (SourceSplit(identity([graph.sources[0], loc]), graph.sources[0], loc, {'next': 0}, None, 'range'),)
    base = replace(_host(), source_domains=('range',))
    host = ProbedHost(**{f: getattr(base, f) for f in base.__dataclass_fields__}, shared_memory=shared)
    physical = place.compile_physical_dataflow(graph, (snap,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: 'range'})
    return graph, physical
