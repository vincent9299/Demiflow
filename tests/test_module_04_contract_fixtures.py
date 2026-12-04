"""Literal passive compiler inputs; no runtime fixture or service authority."""
from demiflow.execution.contracts.dataflow import ChunkPolicy, ExchangeSpec, HostDescriptor, StageSpec
from demiflow.resources.contracts import ResourceProfile


def host(*, isolation=()):
    return HostDescriptor('host', 'local', 'revision', ('run',),
        {'cpu_millis': 10000, 'memory_bytes': 1024**3, 'gpu': 0}, isolation)


def stage(name, occurrence, *, replicas=1, isolation=None):
    return StageSpec(name, (occurrence,), tuple(f'{name}-{i}' for i in range(replicas)),
        ResourceProfile({'cpu_millis': 100, 'memory_bytes': 1024}, requirements=isolation),
        replicas, replicas, replicas, 1024, 0, 0, ())


def edge(first, second, **changes):
    values = dict(channel_id='channel', edge_id='e' * 64,
        producer_partitions=first.partitions, consumer_partitions=second.partitions,
        mode='memory_incremental', routing='forward', keys=(), scope_id=None,
        route_epoch=0, credit_rows=1, credit_bytes=1024, storage_bytes=0,
        read_domain='run', reason='original')
    return ExchangeSpec(**{**values, **changes})


def policy(**changes):
    values = dict(schema='demiflow.chunk-policy.v1', domain_id='a' * 64,
        occurrences=('d' * 64,), source_split_ids=('b' * 64,), max_rows=2,
        max_input_bytes=1024, max_pending_chunks=4, handoff_mode='memory_incremental',
        max_chunk_resident_bytes=4096, max_chunk_spill_bytes=0,
        max_chunk_metadata_bytes=2048, source_cursor_metadata_bytes=1024,
        source_record_metadata_bytes=1024)
    return ChunkPolicy(**{**values, **changes})
