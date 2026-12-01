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
from test_checkpoint_work_window import prepared, identity_row
from test_runtime_v3_x import make_bounds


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


def test_physical_v7_closes_nested_policy_and_exchange_versions(tmp_path):
    with prepared(tmp_path, data.range(8).map(identity_row), limits={'max_row_bytes': 128}) as execution:
        original = execution._physical
        cp = candidate(execution)
        exchanges = tuple(replace(ex, chunk_domain_id=cp.domain_id, scope_id=None, storage_bytes=0)
                          for ex in original.exchanges)
        physical = replace(original, schema='demiflow.physical_dataflow.v7',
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
        with pytest.raises(DataflowError, match='Chunk policies'):
            decode_wire_document(frame, type_name='PhysicalDataflow', bounds=original.bounds)
        frame['payload']['chunk_policies'] = {}
        with pytest.raises(DataflowError, match='physical policy'):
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
