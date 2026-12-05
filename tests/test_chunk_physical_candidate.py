"""C1 candidate formats and original resource solver, before chunk activation."""
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import HostDescriptor, StageSpec, ExchangeSpec
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire_document, compute_physical_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import solve_residency
from demiflow.resources.contracts import ResourceProfile
from test_chunk_contract import policy
from test_chunk_checkpoint_bounds import candidate
from test_module_04_runtime_fixtures import prepared, identity_row
from test_runtime_v3_x import make_bounds
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from demiflow.planning.dataflow_place import validate_physical_dataflow, plan_chunk_work

LIMITS = {'max_row_bytes': 128, 'max_scratch_bytes': 512 * 1024**2, 'memory_bytes': 1024**3}


def source_facts(execution, *, online=False):
    """Declared passive test inputs; real provider probing remains C2 work."""
    physical = execution._physical
    domains = {split.source_id: split.required_domain for split in physical.splits}
    hosts = tuple(replace(item, source_domains=tuple(sorted(set(domains.values()))),
        online_reclamation_domains=(physical.policy.store_id,) if online else ())
        for item in execution._services.hosts)
    return dict(hosts=hosts, source_domains=domains)


def host(name='host', *, memory=1024**3, sources=(), stores=('run',), online=(), isolation=()):
    return HostDescriptor(name, 'local', 'revision', stores,
        {'cpu_millis': 10000, 'memory_bytes': memory, 'gpu': 0}, isolation, sources, online)


def stage(name, source, *, memory=1024, replicas=1, isolation=None):
    return StageSpec(name, (source,), tuple(f'{name}-{index}' for index in range(replicas)),
        ResourceProfile({'cpu_millis': 100, 'memory_bytes': memory}, requirements=isolation),
        replicas, replicas, replicas, memory, 0, 0, ())


def edge(first, second, **changes):
    values = dict(channel_id='channel', edge_id='e'*64, producer_partitions=first.partitions,
        consumer_partitions=second.partitions, mode='memory_incremental', routing='forward',
        keys=(), scope_id=None, route_epoch=0, credit_rows=1, credit_bytes=1024,
        storage_bytes=0, read_domain='run', reason='original')
    return ExchangeSpec(**dict(values, **changes))


@pytest.mark.parametrize('fields', [dict(sources=('source-a',)), dict(online=('run',)),
                                   dict(sources=('source-a',), online=('run',))])
def test_host_v6_capabilities_are_separate_closed_facts(fields):
    b = make_bounds()
    old = json.loads(encode_wire(host(), type_name='HostDescriptor', bounds=b))
    assert old['schema'] == 'demiflow.runtime_wire.v3'
    assert not {'source_domains', 'online_reclamation_domains'} & old['payload'].keys()
    value = host(**fields)
    encoded = json.loads(encode_wire(value, type_name='HostDescriptor', bounds=b))
    assert encoded['schema'] == 'demiflow.runtime_wire.v6'
    assert decode_wire_document(encoded, type_name='HostDescriptor', bounds=b) == value
    encoded['schema'] = 'demiflow.runtime_wire.v5'
    with pytest.raises(DataflowError, match='wire schema'):
        decode_wire_document(encoded, type_name='HostDescriptor', bounds=b)
    encoded['schema'] = 'demiflow.runtime_wire.v6'
    del encoded['payload']['source_domains']
    with pytest.raises(DataflowError, match='closed'):
        decode_wire_document(encoded, type_name='HostDescriptor', bounds=b)
    with pytest.raises(DataflowError, match='store domain'):
        host(online=('foreign',))
    with pytest.raises(DataflowError, match='unique'):
        host(sources=('one', 'one'))


def test_physical_v7_closes_nested_policy_and_exchange_versions(tmp_path, monkeypatch):
    from demiflow.planning import dataflow_chunks
    monkeypatch.setattr(dataflow_chunks, 'prefer_chunk_candidate', lambda *args: False)
    with prepared(tmp_path, data.range(8).map(identity_row), limits=LIMITS) as execution:
        original = execution._physical
        cp = candidate(execution)
        exchanges = tuple(replace(ex, chunk_domain_id=cp.domain_id, scope_id=None, storage_bytes=0)
                          for ex in original.exchanges)
        physical = replace(original, schema='demiflow.physical_dataflow.v7',
                           control_layout=None, physical_compositions=None,
                           exchanges=exchanges, chunk_policies={cp.domain_id: cp})
        assert compute_physical_digest(physical) != compute_physical_digest(original)
        frame = json.loads(encode_wire(physical, type_name='PhysicalDataflow', bounds=original.bounds))
        assert frame['schema'] == 'demiflow.runtime_wire.v6'
        assert decode_wire_document(frame, type_name='PhysicalDataflow', bounds=original.bounds) == physical
        for version in (3, 4, 5):
            frame['schema'] = f'demiflow.runtime_wire.v{version}'
            with pytest.raises(DataflowError, match='wire schema'):
                decode_wire_document(frame, type_name='PhysicalDataflow', bounds=original.bounds)
        frame['schema'] = 'demiflow.runtime_wire.v5'
        frame['payload']['schema'] = 'demiflow.physical_dataflow.v6'
        with pytest.raises(DataflowError, match='newer explicit runtime wire version'):
            decode_wire_document(frame, type_name='PhysicalDataflow', bounds=original.bounds)
        # Check the old physical schema independently; current nested values
        # must not be re-labelled as old wire DTOs to reach a later gate.
        with pytest.raises(DataflowError, match='Chunk policies'):
            replace(physical, schema='demiflow.physical_dataflow.v6')
        frame['schema'] = 'demiflow.runtime_wire.v6'
        frame['payload']['schema'] = 'demiflow.physical_dataflow.v7'
        frame['payload']['chunk_policies'] = {}
        with pytest.raises(DataflowError, match='Chunk boundary differs from its original typed domain'):
            decode_wire_document(frame, type_name='PhysicalDataflow', bounds=original.bounds)
        with pytest.raises(DataflowError, match='domain budget'):
            replace(exchanges[0], storage_bytes=1)
        assert not original.chunk_policies


def test_original_solver_does_not_treat_readable_store_as_source_access():
    b = make_bounds()
    first, second = stage('source', 's'*64), stage('map', 'm'*64)
    inputs = (first, second), (edge(first, second),)
    with pytest.raises(DataflowError, match='source/isolation'):
        solve_residency(*inputs, hosts=(host(),), bounds=b, source_domains={'s'*64: 'run'})
    proof = solve_residency(*inputs, hosts=(host(sources=('run',)),), bounds=b,
                            source_domains={'s'*64: 'run'})
    assert proof.simultaneous_groups == (('source', 'map'),)
    # A fused instance must have the intersection, never one host per source.
    fused = replace(first, occurrences=('s'*64, 't'*64))
    with pytest.raises(DataflowError, match='source/isolation'):
        solve_residency((fused,), (), hosts=(host('a', sources=('a',)), host('b', sources=('b',))),
            bounds=b, source_domains={'s'*64: 'a', 't'*64: 'b'})


def test_packing_deducts_actual_host_balance_and_preserves_all_partitions():
    b = make_bounds()
    first, second = stage('first', 's'*64, memory=600), stage('second', 't'*64, memory=600)
    # Cluster total 1400 is ample, each instance fits host a individually,
    # but both require the same host's source capability and cannot coexist.
    hosts = (host('a', memory=1000, sources=('required',)), host('b', memory=400))
    with pytest.raises(DataflowError, match='source/isolation'):
        solve_residency((first, second), (edge(first, second),), hosts=hosts, bounds=b,
                        source_domains={'s'*64: 'required', 't'*64: 'required'})
    with pytest.raises(DataflowError, match='source/isolation'):
        solve_residency((replace(first, resident_bytes=1200),), (), hosts=hosts, bounds=b)
    original = stage('many', 's'*64, replicas=3)
    proof = solve_residency((original,), (), hosts=(host(),), bounds=b)
    assert proof.simultaneous_groups == (('many',),) and len(original.partitions) == 3


@pytest.mark.parametrize('bad', [True, -1, 2**63])
def test_storage_progress_proof_is_strict_integer(bad):
    with pytest.raises(DataflowError, match='bounded nonnegative'):
        solve_residency((stage('a', 'a'*64),), (), hosts=(host(),), bounds=make_bounds(),
                        progress_spill_bytes=bad)


def test_solver_counts_each_domain_once_and_preserves_original_disk_ceiling():
    b = make_bounds()
    first, second = stage('first', 's'*64), stage('second', 't'*64)
    cp = policy(handoff_mode='durable_incremental', max_chunk_spill_bytes=1000, max_pending_chunks=2)
    original = edge(first, second, mode='durable_incremental', storage_bytes=123)
    chunked = replace(original, chunk_domain_id=cp.domain_id, storage_bytes=0)
    kwargs = dict(hosts=(host(),), bounds=b, chunk_policies={cp.domain_id: cp}, progress_spill_bytes=57)
    proof = solve_residency((first, second), (chunked,), **kwargs)
    assert proof.required_spill_bytes == 2057
    proof = solve_residency((first, second), (original,), **kwargs)
    assert proof.required_spill_bytes == 2180
    with pytest.raises(DataflowError, match='spill budget'):
        solve_residency((first, second), (chunked,), **dict(kwargs, bounds=replace(b, max_spill_bytes=2056)))
    with pytest.raises(DataflowError, match='original domain'):
        solve_residency((first, second), (chunked,), **dict(kwargs, chunk_policies={}))


def test_public_graph_candidate_reuses_real_owner_bounds_and_sealed_loader(tmp_path, monkeypatch):
    from demiflow.execution.seal.plan import load_sealed_dataflow, load_worker_programs, PHYSICAL_MEDIA
    from demiflow.execution.compiler_support.capabilities import chunk_requirements
    from demiflow.planning import dataflow_chunks
    # This seam explicitly compares a whole seed with its independently proved
    # chunk. Production may now select the chunk even for a single live phase.
    monkeypatch.setattr(dataflow_chunks, 'prefer_chunk_candidate', lambda *args: False)
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1}) as execution:
        original, graph = execution._physical, execution._graph
        chosen = _compile_chunk_candidate(graph, original, **source_facts(execution))
        assert chosen.schema == 'demiflow.physical_dataflow.v8'
        chunk, = chosen.chunk_policies.values()
        assert chunk.handoff_mode == 'memory_incremental' and chunk.max_chunk_spill_bytes == 0
        assert chunk.max_pending_chunks == 2 and 0 < chunk.max_rows <= 64
        assert all(ex.storage_bytes == 0 and ex.scope_id is None for ex in chosen.exchanges)
        assert [s.partitions for s in chosen.stages] == [s.partitions for s in original.stages]
        assert [ex.routing for ex in chosen.exchanges] == [ex.routing for ex in original.exchanges]
        proof = chunk_requirements(graph, chosen.stages, exchanges=chosen.exchanges,
            snapshots=chosen.sources, splits=chosen.splits, policy=chosen.policy,
            bounds=chosen.bounds, chunk_policy=chunk)
        assert proof and proof[2] == chosen.checkpoint_storage_bytes
        assert chunk.max_input_bytes == proof[1].input_bytes == chunk.max_rows * chosen.bounds.max_row_bytes
        assert chunk.max_chunk_resident_bytes == sum(value for _, value in proof[1].stage_retained_bytes)
        policies, progress = plan_chunk_work(graph, original.stages, original.sources, original.splits,
            original.exchanges, original.residency, plan_revision=original.plan_revision,
            policy=original.policy, bounds=original.bounds, **source_facts(execution))
        assert policies == chosen.chunk_policies and progress == chosen.checkpoint_storage_bytes
        # Real 14 put -> existing 06 loader; no parallel codec or program seal.
        raw = encode_wire(chosen, type_name='PhysicalDataflow', bounds=chosen.bounds)
        ref = execution._services.store.put(iter((raw,)), max_bytes=chosen.bounds.max_control_bytes,
                                             media_type=PHYSICAL_MEDIA)
        sealed = replace(execution._sealed, physical_ref=ref)
        with pytest.raises(DataflowError, match='unavailable bridge'):
            load_sealed_dataflow(sealed, action_id=graph.action_id,
                store=execution._services.store, bounds=chosen.bounds)
        # The passive candidate needs its own explicit unavailable bridge;
        # the original action remains sealed to the original whole plan.
        from demiflow.execution.seal.plan import BRIDGE_MEDIA
        bridge_ref = execution._sealed.identity_bridge_ref
        bridge = json.loads(b''.join(execution._services.store.read(bridge_ref, max_bytes=bridge_ref.size_bytes)))
        assert bridge['schema'] == 'demiflow.identity_bridge_unavailable.v3'
        bridge['plan_id'] = chosen.plan_id
        bridge_raw = json.dumps(bridge).encode()
        bridge_ref = execution._services.store.put(iter((bridge_raw,)),
            max_bytes=len(bridge_raw), media_type=BRIDGE_MEDIA)
        sealed = replace(sealed, identity_bridge_ref=bridge_ref)
        actual_graph, actual_physical, _ = load_sealed_dataflow(sealed, action_id=graph.action_id,
            store=execution._services.store, bounds=chosen.bounds)
        assert actual_graph == graph and actual_physical == chosen
        assert not original.chunk_policies and execution._physical is original
        # Pointing an old empty-policy Assignment at the new physical ref must
        # not activate its program factories or silently execute it as whole.
        from demiflow.execution.contracts.dataflow import RuntimeServices, WorkerLease
        from time import time
        from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
        from demiflow.execution.worker.mailbox import ControlMailbox
        stage = original.stages[0]
        fixture_host = execution._services.hosts[0]
        lease = WorkerLease('reader-test', 'reader-boot', stage.stage_id, stage.partitions,
            fixture_host.provider, fixture_host.host_id, execution._sealed.code_pin_ref, 2**62)
        from test_runtime_v3_c import make
        assignment = make('WorkerAssignment', lease=lease, sealed=sealed,
            plan_id=chosen.plan_id, plan_revision=chosen.plan_revision,
            action_id=graph.action_id, stages=(stage,), bounds=chosen.bounds,
            run_id=execution._action.context.ref.run_id, attempt=execution._action.context.attempt,
            fence=execution._action.context.fence,
            native_call_schema=chosen.native_call_schema)
        # Loading a mismatched sealed policy must fail before any program is
        # installed. This direct loader fixture grants no host source access.
        runtime = RuntimeServices(execution._services.store, execution._services.journal_service,
            chosen.bounds, assignment, lambda: int(time() * 1000), lambda: None, {}, {},
            host_source_domains=(), host_store_domains=fixture_host.store_domains,
            request_bindings=assignment.request_bindings)
        with pytest.raises(DataflowError, match='Chunk .*original sealed'):
            load_worker_programs(assignment, store=execution._services.store, bounds=chosen.bounds,
                loading_bytes=chosen.bounds.max_resident_bytes, deadline=__import__('time').monotonic() + 5)
        worker = DataflowWorkerExecutor(services=runtime,
            mailbox=ControlMailbox(bounds=chosen.bounds, check_stop=lambda: None))
        try:
            # This loader-only fixture has no actual physical admission. The
            # worker must reject it before any installation, independently of
            # the sealed-domain mismatch checked by load_worker_programs above.
            with pytest.raises(DataflowError, match='original actual physical binding'):
                worker.load(assignment)
        finally:
            worker.close()
        with pytest.raises(DataflowError, match='complete owner'):
            validate_physical_dataflow(graph, replace(chosen, chunk_policies={chunk.domain_id:
                replace(chunk, max_input_bytes=chunk.max_input_bytes - 1)}))
        with pytest.raises(DataflowError, match='P or domain storage'):
            validate_physical_dataflow(graph, replace(chosen,
                residency=replace(chosen.residency, required_spill_bytes=chosen.residency.required_spill_bytes - 1)))


def test_durable_candidate_requires_actual_online_capability_and_uses_same_budget(tmp_path, monkeypatch):
    # This test compares both capability inputs against one original whole
    # object. Public selection has separate real parking/activation coverage.
    from demiflow.planning import dataflow_chunks
    monkeypatch.setattr(dataflow_chunks, '_compile_chunk_candidate', lambda graph, whole, **kwargs: whole)
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1, 'max_active_workers': 1}) as execution:
        original, graph = execution._physical, execution._graph
        assert _compile_chunk_candidate(graph, original, **source_facts(execution)) is original
        chosen = _compile_chunk_candidate(graph, original, **source_facts(execution, online=True))
        assert chosen is not original
        chunk, = chosen.chunk_policies.values()
        assert chunk.handoff_mode == 'durable_incremental' and chunk.max_chunk_spill_bytes > 0
        assert chosen.residency.required_spill_bytes == (
            chunk.max_pending_chunks * chunk.max_chunk_spill_bytes + chosen.checkpoint_storage_bytes)
        assert len(chosen.residency.simultaneous_groups) == len(chosen.stages)
        assert [s.partitions for s in chosen.stages] == [s.partitions for s in original.stages]


@pytest.mark.parametrize('kind', ['unknown_udf', 'fixed_batch', 'relation', 'multi_input'])
def test_public_unknown_or_nonindependent_shapes_keep_complete_whole_candidate(tmp_path, kind):
    source = data.range(8)
    dataset = {'unknown_udf': lambda: source.map(identity_row),
        'fixed_batch': lambda: source.map_batches(lambda rows: rows, batch_size=2),
        'relation': lambda: source.sort('id'),
        'multi_input': lambda: source.union(source)}[kind]()
    with prepared(tmp_path, dataset, limits=LIMITS, options={'default_partitions': 1}) as execution:
        original = execution._physical
        before = encode_wire(original, type_name='PhysicalDataflow', bounds=original.bounds)
        assert _compile_chunk_candidate(execution._graph, original, **source_facts(execution, online=True)) is original
        assert encode_wire(original, type_name='PhysicalDataflow', bounds=original.bounds) == before



def test_unknown_source_without_host_binding_is_refused_before_chunk_planning(tmp_path, monkeypatch):
    from demiflow.planning import dataflow_chunks
    def forbidden(*args, **kwargs):
        raise AssertionError('An unbound connector cannot reach chunk planning')
    monkeypatch.setattr(dataflow_chunks, '_compile_chunk_candidate', forbidden)
    dataset = data.from_iter(lambda: iter([{'id': 0}])).select_columns(['id'])
    with pytest.raises(DataflowError, match='Connector has no original deployment access binding'):
        with prepared(tmp_path, dataset, limits=LIMITS, options={'default_partitions': 1}):
            raise AssertionError('Unknown source preparation acquired undeclared host access')


def test_absent_source_access_and_insufficient_original_disk_keep_whole(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']),
                  limits={'max_row_bytes': 128, 'max_scratch_bytes': 16 * 1024**2},
                  options={'default_partitions': 1}) as execution:
        original = execution._physical
        declared = source_facts(execution)
        missing = tuple(replace(host, source_domains=()) for host in execution.services.hosts)
        assert _compile_chunk_candidate(execution._graph, original,
            **dict(declared, hosts=missing)) is original
        assert _compile_chunk_candidate(execution._graph, original, **declared) is original
