"""Original provider declarations and actual passive host I/O, not fake proofs."""
from dataclasses import replace
import json
import multiprocessing as mp
import os
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.hosts.configuration import source_access_domains, verify_host_domain
from demiflow.execution.hosts.store_capabilities import store_reclamation_binding
from demiflow.execution.storage.objects import RunArtifactStore
from test_checkpoint_work_window import prepared
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_remote_host_session import deployed, RUN, deadline


def declaration(tmp_path, *, provider='local', hosts=('local',)):
    path = tmp_path / 'store-provider.json'
    path.write_text(json.dumps(dict(schema='demiflow.store_capabilities.v1', provider_id=provider,
        store_id='local', authorized_root=str(tmp_path), filesystem_id=os.statvfs(tmp_path).f_fsid,
        host_ids=list(hosts), semantics={name: True for name in ('stable_cross_host_identifiers',
            'coherent_flock', 'atomic_link', 'atomic_rename', 'durable_fsync')})))
    return str(path)


def test_absent_declaration_keeps_actual_whole_without_granting_online(tmp_path):
    with prepared(tmp_path, data.range(3)) as execution:
        assert execution.services.store.reclamation_binding is None
        assert all(not h.online_reclamation_domains for h in execution.services.hosts)


def test_real_local_declaration_and_bidirectional_object_lock_challenge(tmp_path):
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with prepared(tmp_path, data.range(3)) as execution:
            store = execution.services.store
            assert store.reclamation_binding['root_identity']['host_ids'] == ('local',)
            assert execution.services.hosts[0].online_reclamation_domains == ('local',)
            assert not list((store.root / 'local' / 'staging').iterdir())


def test_recorded_provider_binding_refuses_reopened_service_authority_change(tmp_path):
    from demiflow.execution.action_driver.services import make_driver_services
    from demiflow.execution.contracts.recovery_contract import identity
    path = declaration(tmp_path)
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=path):
        with prepared(tmp_path, data.range(1)) as execution:
            journal = execution._action.context.journal
            key = identity(['artifact-reclamation-binding-v1', 'local'])
            original = journal.source_binding(key)
            value = json.loads(open(path).read())
            value['host_ids'].append('other-host')
            open(path, 'w').write(json.dumps(value))
            with pytest.raises(DataflowError, match='Original store provider capability declaration changed'):
                make_driver_services(execution._action, policy=execution._policy, bounds=execution._bounds)
            assert journal.source_binding(key) == original


def test_file_manifest_raw_extent_is_admitted_before_actual_read(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.sources.snapshots import snapshot_source
    from demiflow.execution.sources.access import source_access_scope
    path = tmp_path / 'input.csv'
    path.write_text('id\n1\n')
    with store_fixture(tmp_path) as (_, store, _):
        snapshot = snapshot_source(data.read_csv(str(path))._source, action=SimpleNamespace(action_id='source'),
                                   store=store, bounds=store._bounds)
        read, called = store.read_into, []
        def observed(*args):
            called.append(True)
            return read(*args)
        monkeypatch.setattr(store, 'read_into', observed)
        small = replace(store._bounds, max_resident_bytes=snapshot.manifest_ref.size_bytes)
        with pytest.raises(DataflowError, match='raw workspace'):
            source_access_scope(snapshot, store=store, bounds=small)
        assert not called


@pytest.mark.parametrize('change', ['provider_id', 'filesystem_id', 'semantics', 'unknown'])
def test_deployment_conflict_is_explicit_and_not_downgraded(tmp_path, change):
    path = declaration(tmp_path)
    value = json.loads(open(path).read())
    if change == 'semantics':
        value[change]['durable_fsync'] = False
    elif change == 'filesystem_id':
        value[change] += 1
    else:
        value[change] = 'wrong'
    open(path, 'w').write(json.dumps(value))
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=path):
        with store_fixture(tmp_path) as (_, store, _):
            with pytest.raises(DataflowError):
                store_reclamation_binding(store, provider='local')


@pytest.mark.parametrize('kind', ['csv', 'lance'])
def test_real_fixed_source_access_and_missing_path_refusal(tmp_path, kind):
    if kind == 'csv':
        path = tmp_path / 'input.csv'
        path.write_text('id\n1\n2\n')
        dataset = data.read_csv(str(path))
    else:
        import lance
        import pyarrow as pa
        path = tmp_path / 'input.lance'
        lance.write_dataset(pa.table({'id': [1, 2]}), str(path))
        dataset = data.read_lance(str(path), version=1)
    with prepared(tmp_path, dataset) as execution:
        services = execution.services
        original = execution._source_access_domains
        assert original and set(original.values()) <= set(services.hosts[0].source_domains)
        moved = path.with_name(path.name + '.hidden')
        path.rename(moved)
        try:
            with pytest.raises(DataflowError, match='No original host'):
                source_access_domains(services.hosts, execution._physical.sources, store=services.store,
                                      bounds=execution._bounds, deadline_ms=2000)
        finally:
            moved.rename(path)


def test_changed_file_is_reported_from_actual_original_host_probe(tmp_path):
    path = tmp_path / 'input.csv'
    path.write_text('id\n1\n')
    with prepared(tmp_path, data.read_csv(str(path))) as execution:
        path.write_text('id\nchanged\n')
        with pytest.raises(DataflowError) as failed:
            source_access_domains(execution.services.hosts, execution._physical.sources,
                store=execution.services.store, bounds=execution._bounds, deadline_ms=2000)
        assert failed.value.code == 'SOURCE_CHANGED'
        assert failed.value.context['source_id'] == execution._physical.sources[0].source_id


@pytest.mark.parametrize('second', ['SOURCE_CHANGED', 'RESOURCE_INFEASIBLE', None])
def test_changed_source_requires_unanimous_probes_not_missing_access(tmp_path, monkeypatch, second):
    from demiflow.execution.hosts import domain_probe
    path = tmp_path / 'input.csv'
    path.write_text('id\n1\n')
    with prepared(tmp_path, data.read_csv(str(path))) as execution:
        host, = execution.services.hosts
        hosts = (host, replace(host, host_id='second-original-host'))
        called = []
        def probe(actual, *args, **kwargs):
            called.append(actual.host_id)
            return dict(host_id=actual.host_id, complete=False,
                        code='SOURCE_CHANGED' if actual.host_id == host.host_id else second)
        monkeypatch.setattr(domain_probe, 'invoke_probe', probe)
        with pytest.raises(DataflowError) as failed:
            source_access_domains(hosts, execution._physical.sources, store=execution.services.store,
                bounds=execution._bounds, deadline_ms=2000)
        assert failed.value.code == ('SOURCE_CHANGED' if second == 'SOURCE_CHANGED' else 'RESOURCE_INFEASIBLE')
        assert called == [host.host_id, 'second-original-host']


def test_native_original_process_executes_same_object_lock_protocol(deployed, tmp_path):
    from demiflow.execution.hosts.remote_session import open_host_session
    from demiflow.execution.hosts.native_provider import NativeWorkerProvider
    host_ref, bootstrap, children, _ = deployed
    with open_host_session(host_ref, RUN, deadline=deadline()) as session:
        path = declaration(tmp_path, provider='native_remote', hosts=(host_ref.host_id,))
        with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=path):
            binding = store_reclamation_binding(bootstrap, provider='native_remote')
        store = RunArtifactStore(root=bootstrap.root, store_id=bootstrap.store_id, journal=None,
                                 bounds=bootstrap._bounds, readonly=True, reclamation_binding=binding)
        try:
            ref = bootstrap.put(iter((b'original host lock probe',)), max_bytes=24,
                                media_type='application/octet-stream')
            host = HostDescriptor(host_id=host_ref.host_id, provider='native_remote',
                runtime_revision=host_ref.runtime_revision, store_domains=(store.store_id,),
                logical_resources={'cpu_millis': 1000, 'memory_bytes': 1024**3}, isolation_capabilities=())
            provider = NativeWorkerProvider({host.host_id: session}, {}, hosts=(host,), deployment_ref='test',
                                            control_timeout_ms=10000)
            proof = verify_host_domain(host, store=store, challenge=ref, bounds=store._bounds,
                                       deadline=deadline(), provider=provider)
            assert proof.online_reclamation
            assert session.observation.manager_pid == children[0].pid != os.getpid()
        finally:
            store.close()
    assert children[0].poll() is not None


def test_actual_native_permission_failure_removes_only_that_source_host(deployed, tmp_path, monkeypatch):
    if os.geteuid() != 0:
        pytest.skip('This permission isolation fixture drops root DAC capabilities')
    from types import SimpleNamespace
    from demiflow.execution.hosts import remote_session
    from demiflow.execution.hosts.remote_session import open_host_session
    from demiflow.execution.hosts.native_provider import NativeWorkerProvider
    from demiflow.execution.sources.snapshots import snapshot_source
    from demiflow.execution.sources.access import source_access_scope
    host_ref, store, children, start = deployed
    path = tmp_path / 'private.csv'
    path.write_text('id\n1\n')
    snapshot = snapshot_source(data.read_csv(str(path))._source, action=SimpleNamespace(action_id='source'),
                               store=store, bounds=store._bounds)
    domain = source_access_scope(snapshot, store=store, bounds=store._bounds)
    entry = ('-c', '''
import ctypes
from demiflow.execution.hosts import remote_host
class Header(ctypes.Structure):
    _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]
class Data(ctypes.Structure):
    _fields_ = [('effective', ctypes.c_uint32), ('permitted', ctypes.c_uint32), ('inheritable', ctypes.c_uint32)]
libc = ctypes.CDLL(None, use_errno=True)
assert libc.capset(ctypes.byref(Header(0x20080522, 0)), ctypes.byref((Data * 2)())) == 0
raise SystemExit(remote_host.main())
''')
    monkeypatch.setattr(remote_session, '_start_transport', lambda host: start(host, entry=entry))
    original = path.stat().st_mode
    path.chmod(0)
    try:
        with open_host_session(host_ref, RUN, deadline=deadline()) as session:
            native = HostDescriptor(host_id=host_ref.host_id, provider='native_remote',
                runtime_revision=host_ref.runtime_revision, store_domains=(store.store_id,),
                logical_resources={'cpu_millis': 1000, 'memory_bytes': 1024**3}, isolation_capabilities=(),
                source_domains=(domain,))  # An old observation cannot survive a failed refresh.
            local = replace(native, host_id='local', provider='local', source_domains=())
            provider = NativeWorkerProvider({native.host_id: session}, {}, hosts=(native,),
                                            deployment_ref='test', control_timeout_ms=10000)
            hosts, domains = source_access_domains((local, native), (snapshot,), store=store, bounds=store._bounds,
                                                  deadline_ms=10000, provider=provider)
            assert domains[snapshot.source_id] == domain
            assert domain in hosts[0].source_domains and domain not in hosts[1].source_domains
            with pytest.raises(DataflowError, match='No original host'):
                source_access_domains((native,), (snapshot,), store=store, bounds=store._bounds,
                                      deadline_ms=10000, provider=provider)
    finally:
        path.chmod(original)
    assert children[0].poll() is not None


def test_connector_permission_is_closed_to_original_source_and_host(tmp_path):
    from demiflow.execution.contracts.dataflow import SourceSnapshot
    from demiflow.execution.contracts.recovery_contract import identity
    with prepared(tmp_path, data.range(1)) as execution:
        host = execution.services.hosts[0]
        source = SourceSnapshot('a'*64, 'sql', {'kind': 'SqlSource', 'snapshot_id': 'original'}, True, 'seek', None)
        arguments = dict(store=execution.services.store, bounds=execution._bounds, deadline_ms=1000)
        with pytest.raises(DataflowError, match='deployment access binding'):
            source_access_domains((host,), (source,), **arguments)
        claim = dict(domain_id='deployment-sql', host_ids=['local'],
                     binding_digest=identity([source.source_id, 'deployment-sql', ['local']]))
        hosts, domains = source_access_domains((host,), (source,), access_bindings={source.source_id: claim}, **arguments)
        assert domains[source.source_id] == 'deployment-sql' and 'deployment-sql' in hosts[0].source_domains
        with pytest.raises(DataflowError, match='original source and hosts'):
            source_access_domains((host,), (source,), access_bindings={source.source_id:{**claim, 'host_ids':['foreign']}}, **arguments)


def test_probe_budget_and_symlink_declaration_fail_before_access(tmp_path):
    from demiflow.execution.hosts.domain_probe import invoke_probe, request
    with store_fixture(tmp_path) as (_, store, _):
        host = HostDescriptor('local', 'local', 'revision', ('local',),
                              {'cpu_millis':1000, 'memory_bytes':1<<20}, ())
        small = replace(store._bounds, max_resident_bytes=1024)
        with pytest.raises(DataflowError, match='resident budget'):
            invoke_probe(host, request('read', {'unexpected':'x'*2048}, small), store=store,
                         bounds=small, deadline=time.monotonic()+1)
        target = declaration(tmp_path)
        link = tmp_path / 'capability-link.json'
        link.symlink_to(target)
        with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=str(link)):
            with pytest.raises(DataflowError, match='symlink'):
                store_reclamation_binding(store, provider='local')


def _create_foreign_root(path, raw, ref):
    with store_fixture(path) as (_, foreign, _):
        try:
            assert foreign.put(iter((raw,)), max_bytes=len(raw), media_type=ref.media_type) == ref
        finally:
            foreign.close()


def test_native_copied_challenge_does_not_prove_the_original_root(deployed, tmp_path, monkeypatch):
    from demiflow.execution.hosts import remote_session
    from demiflow.execution.hosts.remote_session import open_host_session
    from demiflow.execution.hosts.native_provider import NativeWorkerProvider
    host_ref, store, children, start = deployed
    raw = b'copied same digest under another nonce'
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
    foreign_path = tmp_path / 'other'
    child = mp.get_context('spawn').Process(target=_create_foreign_root, args=(foreign_path, raw, ref))
    child.start()
    child.join(10)
    assert child.exitcode == 0
    monkeypatch.setattr(remote_session, '_start_transport', lambda host: start(
        host, target=foreign_path / 'run' / '.dataflow-store'))
    with open_host_session(host_ref, RUN, deadline=deadline()) as session:
        host = HostDescriptor(host_ref.host_id, 'native_remote', host_ref.runtime_revision,
            ('local',), {'cpu_millis':1000, 'memory_bytes':1<<20}, ())
        provider = NativeWorkerProvider({host.host_id:session}, {}, hosts=(host,), deployment_ref='test', control_timeout_ms=10000)
        with pytest.raises(DataflowError, match='another original artifact root'):
            verify_host_domain(host, store=store, challenge=ref, bounds=store._bounds, provider=provider, deadline=deadline())
    assert children[0].poll() is not None


def test_native_probe_keeps_its_original_controller_budget_and_retires_rejection(deployed, tmp_path):
    from types import SimpleNamespace
    from demiflow.execution.hosts.remote_session import open_host_session
    from demiflow.execution.hosts.native_provider import NativeWorkerProvider
    from demiflow.execution.sources.snapshots import snapshot_source
    paths = []
    for index in range(50):
        path = tmp_path / ('source-' + str(index) + '.csv')
        path.write_text('id\n1\n')
        paths.append(str(path))
    host_ref, store, children, _ = deployed
    snapshot = snapshot_source(data.read_csv(paths)._source, action=SimpleNamespace(action_id='source'),
                               store=store, bounds=store._bounds)
    with open_host_session(host_ref, RUN, deadline=deadline()) as session:
        native = HostDescriptor(host_ref.host_id, 'native_remote', host_ref.runtime_revision,
            ('local',), {'cpu_millis':1000, 'memory_bytes':1<<20}, ())
        local = replace(native, host_id='local', provider='local')
        provider = NativeWorkerProvider({native.host_id:session}, {}, hosts=(native,),
                                        deployment_ref='test', control_timeout_ms=10000)
        original = store.open_file_slots
        hosts, domains = source_access_domains((local, native), (snapshot,), store=store, bounds=store._bounds,
                                              deadline_ms=10000, provider=provider)
        assert domains[snapshot.source_id] in hosts[0].source_domains
        assert not hosts[1].source_domains
        assert store.open_file_slots == original
        assert not any(not item.closed for item in getattr(store, '_pending_host_probes', ()))
        ref = store.put(iter((b'after rejection',)), max_bytes=15, media_type='application/octet-stream')
        assert verify_host_domain(native, store=store, challenge=ref, bounds=store._bounds,
                                  provider=provider, deadline=deadline()).host_id == native.host_id
    assert children[0].poll() is not None
