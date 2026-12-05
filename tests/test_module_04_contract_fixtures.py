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


def staged_compilation(compiled, *, bounds):
    """Pure planner fixture with real 06 encoded program/loading facts.

    Only artifact staging uses an in-memory store. No run, physical grant,
    callback, or worker is constructed; runtime tests use the real driver.
    """
    from dataclasses import replace
    import json
    from demiflow.execution.seal.plan import _stage_one_program
    from demiflow.execution.seal.loading import facts_from_manifest
    from demiflow.execution.contracts.dataflow import thaw_json
    from test_runtime_v3_s import FakeStore
    from contextlib import contextmanager
    class PlanningStore(FakeStore):
        @contextmanager
        def scratch(self, *, max_bytes, max_io_bytes):
            class Scratch:
                def __init__(self): self.body = bytearray()
                @property
                def size(self): return len(self.body)
                def append(self, value):
                    assert len(value) <= max_io_bytes and self.size + len(value) <= max_bytes
                    self.body.extend(value)
                def read_at(self, offset, size):
                    assert 0 <= size <= max_io_bytes and offset + size <= self.size
                    return bytes(self.body[offset:offset + size])
            scratch = Scratch()
            try: yield scratch
            finally: scratch.body.clear()
    store = PlanningStore()
    declarations = {d.occurrence_id: d for d in compiled.declarations}
    loads = {}
    def stage(node):
        declaration = declarations.get(node.occurrence_id)
        if declaration is None:
            assert node.program_ref is None
            return node
        ref = _stage_one_program(declaration, store=store, bounds=bounds)
        manifest = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)))
        loads[node.occurrence_id] = facts_from_manifest(ref, manifest, bounds=bounds)
        changes = dict(program_ref=ref)
        if hasattr(node, 'configuration'):
            changes['configuration'] = thaw_json(node.configuration)
        return replace(node, **changes)
    graph = compiled.graph
    nodes = tuple(stage(n) for n in graph.nodes)
    jobs = tuple(stage(n) for n in graph.jobs)
    return replace(compiled, graph=replace(graph, schema='demiflow.dataflow_graph.v5',
        nodes=nodes, jobs=jobs, program_loads=loads))


def lower_staged_action(*args, **kwargs):
    from demiflow.planning.dataflow_compile import lower_action
    return staged_compilation(lower_action(*args, **kwargs), bounds=kwargs['bounds'])


def constants(graph, *, store_id='local'):
    """Exact current empty constants document, for passive nonrandom plans."""
    from hashlib import sha256
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.seal.plan import CONSTANTS_SCHEMA, CONSTANTS_MEDIA
    raw = document(dict(schema=CONSTANTS_SCHEMA, action_id=graph.action_id,
                        dag_id=graph.dag_id, constants={}))
    digest = sha256(raw).hexdigest()
    return ArtifactRef(digest, len(raw), store_id, digest, CONSTANTS_MEDIA)
