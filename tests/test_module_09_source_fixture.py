"""Declared source fixture using the actual source and physical peer owners."""
from contextlib import contextmanager
from types import SimpleNamespace
from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit, ChunkPolicy, TransportEndpoint
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.snapshots import open_source_reader
from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from test_runtime_v3_x import make_bounds


@contextmanager
def memory_source(count, *, store, rows=2, window=2, bounds=None):
    bounds = bounds or make_bounds(max_row_bytes=128)
    source = 'a' * 64
    snapshot = SourceSnapshot(source, 'range', {'count': count}, True, 'seek', None)
    locator = dict(start=0, end=count)
    split = SourceSplit(identity([source, locator]), source, locator, {'next': 0}, None, 'local')
    cb, rb = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    policy = ChunkPolicy('demiflow.chunk-policy.v1', 'b' * 64, (source,), (split.split_id,),
        rows, bounds.max_resident_bytes, window, 'memory_incremental',
        bounds.max_resident_bytes, 0, bounds.max_control_bytes, cb, rb)
    peer = PeerBuffers(bounds=bounds, serve=False, endpoint=TransportEndpoint(
        'source', None, 'source-boot', 'local', 'test-source-process', None,
        ('local_ref',), ('records',)))
    services = SimpleNamespace(store=store, bounds=bounds, assignment=None, work=None,
        assignment_epoch=1, check_stop=lambda: None, clock_ms=lambda: 0,
        programs={source: SimpleNamespace(value=RangeSource(count))}, host_source_domains=('local',), host_store_domains=(store.store_id,))
    def put(data, **kwargs):
        return peer.put(data, carriers=('local_ref',), deadline_ms=1000, **kwargs)
    openings = []
    try:
        reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                    chunk_policy=policy, put_peer=put, register_opening=openings.append)
        yield reader, peer
    finally:
        for opening in reversed(openings):
            opening.close()
        peer.close(cancelled=True)

