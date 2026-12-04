"""Resource identity and physical-lifetime regressions for module 08."""
from concurrent.futures import Future
from contextlib import closing
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace

import demiflow
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.hosts.thread import DataflowThreadConnector, _ThreadUnit


@pytest.fixture(autouse=True)
def tree_binding():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


@pytest.mark.parametrize('existing', [False, True])
def test_resource_ddl_preserves_fenced_transaction_and_rollback(tmp_path, existing):
    path = tmp_path / 'journal.sqlite'
    with closing(sqlite3.connect(path)) as db, closing(sqlite3.connect(path)) as reader:
        db.execute('CREATE TABLE owner (fence TEXT)')
        db.execute("INSERT INTO owner VALUES ('old')")
        if existing:
            RunResourceState._ensure_tables(db)
        db.commit()
        db.execute('BEGIN IMMEDIATE')
        db.execute("UPDATE owner SET fence='new'")
        RunResourceState._ensure_tables(db)
        assert reader.execute('SELECT fence FROM owner').fetchone() == ('old',)
        db.execute("INSERT INTO resource_events(scope_id,event_id,document) VALUES ('s','e','{}')")
        db.rollback()
        assert db.execute('SELECT fence FROM owner').fetchone() == ('old',)
        if existing:
            assert db.execute('SELECT COUNT(*) FROM resource_events').fetchone() == (0,)
        else:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='resource_events'").fetchone() is None


def _envelope(tmp_path):
    return {'schema': 'demiflow.allocation_envelope.v2', 'allocation_id': 'allocation',
            'spec_hash': '0' * 64, 'cpu_millis': 1000, 'memory_bytes': 1024,
            'scratch_bytes': 0, 'control_reserved': None, 'resource_directory': str(tmp_path)}


def test_original_allocation_survives_sanitized_process_handoff(tmp_path):
    import json
    import sys
    from demiflow.resources.process_unit import ManagedProcessUnit
    unit = ManagedProcessUnit(tmp_path / 'units')
    grant = _envelope(tmp_path)
    grant['control_reserved'] = {'cpu_millis': 100, 'memory_bytes': 100, 'scratch_bytes': 0}
    result, release = tmp_path / 'result.json', tmp_path / 'release'
    tree = str(Path(__file__).resolve().parents[1])
    grandchild = '''import json,os,sys,time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from demiflow.resources.capacity import inherited_envelope,ENVELOPE_ENV
from demiflow.resources.process_observation import held_unit
fd, = held_unit()
held = os.fstat(fd)
grant = dict(inherited_envelope())
grant['control_reserved'] = dict(grant['control_reserved'])
Path(sys.argv[2]).write_text(json.dumps(dict(grant=grant,
    path=os.environ[ENVELOPE_ENV],inode=held.st_ino,device=held.st_dev)))
end=time.monotonic()+8
while not Path(sys.argv[3]).exists() and time.monotonic()<end: time.sleep(.01)
'''
    parent = '''import subprocess,sys
sys.path.insert(0, sys.argv[1])
from demiflow.resources.capacity import inherited_process_allocation
environment,descriptors=inherited_process_allocation()
child=subprocess.Popen([sys.executable,'-B','-c',sys.argv[4],*sys.argv[1:4]],
    env=environment,pass_fds=descriptors)
assert child.wait(timeout=10)==0
'''
    spawned = unit.spawn('scope', 'allocation', '0' * 64,
        [sys.executable, '-B', '-c', parent, tree, str(result), str(release), grandchild],
        envelope=grant, deadline=time.monotonic() + 3, log_path=tmp_path / 'process.log')
    process = spawned['process']
    try:
        end = time.monotonic() + 3
        while not result.exists() and time.monotonic() < end and process.poll() is None:
            time.sleep(.01)
        assert result.exists(), (tmp_path / 'process.log').read_text()
        observed = json.loads(result.read_text())
        assert observed['grant'] == grant
        assert observed['path'] == str(unit.directory('scope', 'allocation') / 'envelope.json')
        assert {'device': observed['device'], 'inode': observed['inode']} == spawned['identity']['unit']
        assert unit.inspect('scope', 'allocation', process=process)['observation'] == 'FRESH'
    finally:
        release.touch()
        process.wait(timeout=10)
    assert process.returncode == 0
    assert unit.inspect('scope', 'allocation', process=process)['phase'] == 'TERMINATED'


def test_thread_slice_cannot_manufacture_process_allocation(tmp_path, monkeypatch):
    from demiflow.resources.capacity import allocation_envelope, inherited_process_allocation, ENVELOPE_ENV
    from demiflow.resources.process_observation import UNIT_ENV
    from demiflow.resources.contracts import ResourceError
    monkeypatch.delenv(ENVELOPE_ENV, raising=False)
    monkeypatch.delenv(UNIT_ENV, raising=False)
    assert inherited_process_allocation() == ({}, ())
    with allocation_envelope(_envelope(tmp_path)):
        with pytest.raises(ResourceError, match='original unit and envelope file'):
            inherited_process_allocation()


def test_whole_dispatch_refuses_unlicensed_inputs_before_binding_or_send():
    from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    lease = SimpleNamespace(stage_id='stage', partition_ids=('partition',), expires_at_ms=10)
    endpoint = object.__new__(_EndpointBase)
    endpoint._lease = lease
    endpoint._assignment = SimpleNamespace(action_id='action', plan_revision=1,
        lease=lease, source_splits=(), stages=(SimpleNamespace(stage_id='stage',partitions=('partition',)),))
    endpoint._activated = True
    endpoint._cleanup_completed = endpoint._closed_flag = endpoint._stopping = False
    endpoint._work_binding = endpoint._last_released_work = None
    endpoint._services = SimpleNamespace(clock_ms=lambda: 1)
    work = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 1, 'stage', 'partition'), 'stage', 'partition', (),
        (ArtifactRef('0' * 64, 1, 'store', '0' * 64, 'application/octet-stream'),))
    with pytest.raises(DataflowError, match='original sealed action'):
        endpoint.assign_work(work, assignment_epoch=1)
    assert endpoint._work_binding is None


@pytest.mark.parametrize('error_type', [ValueError, TimeoutError])
def test_thread_close_runs_once_and_keeps_original_until_owned_exit(tmp_path, monkeypatch, error_type):
    from demiflow.execution.hosts import dataflow_worker_host
    from demiflow.resources.capacity import track_owned_thread
    release = threading.Event()
    calls = []

    class Shell:
        def __init__(self, *args):
            self.worker = threading.Thread(target=release.wait, daemon=True)
            self.worker.start()
            track_owned_thread(self.worker)

        def close(self):
            calls.append('close')
            raise error_type('original close failure')

    monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', Shell)
    unit = _ThreadUnit({'boot_id': 'boot', 'dataflow_v3': {'bounds': {'max_pending_events': 2}}},
                       spec_hash='0' * 64, envelope=_envelope(tmp_path))
    try:
        unit.ready.result(timeout=2)
        assert not unit.shutdown(timeout_ms=10)
        original = unit._close_future
        assert not unit.shutdown(timeout_ms=10)
        assert unit._close_future is original and calls == ['close']
        assert unit.host.worker.is_alive()
    finally:
        release.set()
        assert unit.shutdown(timeout_ms=2000)
    assert calls == ['close']
    assert isinstance(unit.cleanup_error, error_type)


def test_retire_preserves_identity_after_control_exit_until_owned_exit(tmp_path):
    release = threading.Event()
    worker = threading.Thread(target=release.wait, daemon=True)
    control = threading.Thread(target=lambda: None)
    worker.start()
    control.start()
    control.join(timeout=2)
    connector = DataflowThreadConnector()
    unit = SimpleNamespace(thread=control, owned={worker}, owned_lock=threading.Lock())
    connector.units['allocation'] = unit
    connector._staged['allocation'] = {'original': True}
    try:
        with pytest.raises(DataflowError, match='owned thread'):
            connector.retire('allocation')
        assert connector.units['allocation'] is unit
        assert connector._staged['allocation'] == {'original': True}
    finally:
        release.set()
        worker.join(timeout=2)
    connector.retire('allocation')
    assert 'allocation' not in connector.units and 'allocation' not in connector._staged


def test_start_retransmission_cannot_change_original_resources(tmp_path):
    connector = DataflowThreadConnector()
    envelope = _envelope(tmp_path)
    original = SimpleNamespace(spec_hash='0' * 64, envelope=dict(envelope))
    connector.units['allocation'] = original
    connector.start('allocation', spec_hash='0' * 64, envelope=dict(envelope))
    for spec_hash, changed in [('1' * 64, envelope), ('0' * 64, {**envelope, 'memory_bytes': 2048})]:
        with pytest.raises(DataflowError, match='resources changed'):
            connector.start('allocation', spec_hash=spec_hash, envelope=changed)
    assert connector.units['allocation'] is original


def test_prepare_retries_failed_staging_before_claiming_success():
    endpoint = object.__new__(_EndpointBase)
    endpoint._assignment = None
    endpoint._allocation_id = 'allocation'
    attempts = []

    def stage(allocation, launch):
        attempts.append(launch)
        if len(attempts) == 1:
            raise OSError('staging failed')

    endpoint._connector = SimpleNamespace(stage=stage)
    endpoint._build_launch = lambda assignment, deadline: ({'launch': True}, {'scope_id': 'scope'}, {})
    assignment = object()
    with pytest.raises(OSError, match='staging failed'):
        endpoint.prepare(assignment, deadline_ms=1000)
    assert endpoint._assignment is None
    endpoint.prepare(assignment, deadline_ms=1000)
    endpoint.prepare(assignment, deadline_ms=1000)
    assert len(attempts) == 2 and endpoint._assignment is assignment
    with pytest.raises(DataflowError, match='assignment changed'):
        endpoint.prepare(assignment, deadline_ms=1000, recovery_image=object())


@pytest.mark.parametrize('cleanup,expected', [('CONFIRMED', True), ('UNCONFIRMED', False), (None, False)])
def test_closed_finds_original_allocation_beyond_first_page(cleanup, expected):
    endpoint = object.__new__(_EndpointBase)
    endpoint._scope_id, endpoint._allocation_id = 'scope', 'original'
    endpoint._closed_flag = True  # A transport close is insufficient.
    pages = {None: {'allocations': [{'allocation_id': 'other', 'cleanup': 'CONFIRMED'}],
                    'next_page_token': 'page2'},
             'page2': {'allocations': [] if cleanup is None else [
                 {'allocation_id': 'original', 'cleanup': cleanup}], 'next_page_token': None}}
    endpoint._manager = SimpleNamespace(get=lambda scope, token: pages[token])
    assert endpoint.closed() is expected


def test_discard_after_confirmed_activation_releases_staging():
    endpoint = object.__new__(_EndpointBase)
    endpoint._activated, endpoint._allocation_id, endpoint._lease = True, 'allocation', 'lease'
    calls = []
    endpoint._services = SimpleNamespace(journal_service=SimpleNamespace(
        discard_prepared_worker=lambda lease: calls.append(('grant', lease))))
    endpoint._connector = SimpleNamespace(abort=lambda allocation: calls.append(('abort', allocation)))
    endpoint.closed = lambda: False
    with pytest.raises(DataflowError, match='unretired'):
        endpoint.discard_prepared()
    assert calls == []
    endpoint.closed = lambda: True
    endpoint.discard_prepared()
    assert calls == [('grant', 'lease'), ('abort', 'allocation')]


@pytest.mark.parametrize('resources', [{'CPU': 1}, {'memory': 1024}, {'CPU': float('nan'), 'memory': 1024}])
def test_ray_hosts_refuse_missing_or_invalid_observed_capacity(monkeypatch, resources):
    from demiflow.execution.hosts import configuration
    from demiflow.execution.hosts.configuration import _ray_hosts
    monkeypatch.setattr(configuration, '_ray_nodes', lambda **kwargs:
                        [{'Alive': True, 'NodeID': 'node', 'Resources': resources}])
    with pytest.raises(DataflowError, match='observed CPU or memory'):
        _ray_hosts(SimpleNamespace(store_id='store'), 'revision', deadline=time.monotonic() + 1, bounds=None)


def test_resolved_deployments_keep_original_version_namespace_and_native_object(tmp_path):
    from demiflow.execution.hosts.pipeline_deployment import (
        PipelineWorkerDeployment, pipeline_worker_binding, resolve_run_worker, _LOCAL)
    from demiflow.execution.hosts.native_deployment import (
        NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments)
    from demiflow.execution.hosts.remote_session import RemoteHostRef
    assert resolve_run_worker(None) is _LOCAL
    binding = PipelineWorkerDeployment('ray-installed', 'v17', 'ray_core', namespace='original')
    with pipeline_worker_binding(binding):
        assert resolve_run_worker(binding.reference) is binding
        with pytest.raises(DataflowError, match='admitted Driver binding'):
            resolve_run_worker(None)
    host = NativeWorkerHost(RemoteHostRef('native', 'a' * 64, 'b' * 64,
        'example.invalid', 'test', '/tmp/known-hosts', '/tmp/key'), '/usr/bin/python3')
    native = NativeWorkerDeployment('native', tmp_path, tmp_path / 'bindings', (host,))
    with native_worker_deployments((native,)):
        assert resolve_run_worker('native') is native
    binding = PipelineWorkerDeployment('native', 'v9', 'native_remote', native=native)
    with pipeline_worker_binding(binding):
        assert resolve_run_worker('native') is binding and binding.native is native


def test_launch_requires_explicit_canonical_host_source_evidence():
    from dataclasses import asdict
    from demiflow.execution.hosts.worker_bootstrap import _validate_v3_launch
    endpoint = _stop_endpoint(_EndpointBase, 'allocation', None)
    config = dict(entrypoint='dataflow_worker_v3', code_pin='a' * 64, assignment={},
        store_id='store', reclamation_binding=None, host_id='local', source_domains=['domain'], store_domains=['store'],
        bounds=asdict(endpoint._services.bounds))
    _validate_v3_launch({'dataflow_v3': config})
    for field in ('source_domains', 'store_domains'):
        for domains in (None, ['domain', 'domain'], ['z', 'a'], [True]):
            with pytest.raises(DataflowError, match=field):
                _validate_v3_launch({'dataflow_v3': {**config, field: domains}})
    with pytest.raises(DataflowError, match='no original host domain proof'):
        _validate_v3_launch({'dataflow_v3': {**config, 'store_domains': []}})


def test_explicit_zero_scratch_does_not_invent_or_require_a_positive_domain(tmp_path):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.contracts import ResourceError
    pool = LocalCapacityPool(tmp_path, capacity={'cpu_millis': 1000, 'memory_bytes': 2048})
    profile = {'cpu_millis': 100, 'memory_bytes': 1024, 'scratch_bytes': 0}
    pool.reserve('allocation', 'a' * 64, profile, deadline_ms=1000, deadline=time.monotonic() + 1)
    assert pool.record('allocation')['effective'] == profile
    with pytest.raises(ResourceError, match='no scratch capacity'):
        pool.reserve('positive', 'b' * 64, {**profile, 'scratch_bytes': 1},
                     deadline_ms=1000, deadline=time.monotonic() + 1)


def _collector_binding(tmp_path, *, provider, hosts):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.storage.lease import ObjectLease, record_protocol, protocol_identity
    if protocol_identity(tmp_path) is None:
        with closing(ObjectLease(tmp_path, create=True, exclusive=True)) as lease:
            record_protocol(tmp_path, lease.identity)
    root = dict(schema='demiflow.shared_posix_reclamation.v1', provider_id=provider,
        store_id='store', host_ids=sorted(hosts), root_v2=list(protocol_identity(tmp_path)),
        object_identity='root_nonce_inode_digest_v1', semantics={name: True for name in (
            'stable_cross_host_identifiers', 'coherent_flock', 'atomic_link', 'atomic_rename', 'durable_fsync')})
    protocol = 'shared-posix-object-lease-v1'
    return dict(reclamation_protocol=protocol, root_identity=root, capability_digest=identity([protocol, root]))


def test_collector_observes_actual_native_machine_never_first_declared_host(tmp_path):
    from demiflow.execution.hosts.store_capabilities import collector_host_id
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.resources.process_observation import machine_identity
    actual = identity(['demiflow-native-host-v1', machine_identity()])
    binding = _collector_binding(tmp_path, provider='native_remote', hosts=('a-foreign-host', actual))
    assert collector_host_id(binding, deadline=time.monotonic() + 1) == actual
    absent = _collector_binding(tmp_path, provider='native_remote', hosts=('a-foreign-host',))
    with pytest.raises(DataflowError, match='Actual collector'):
        collector_host_id(absent, deadline=time.monotonic() + 1)
    with pytest.raises(DataflowError, match='deadline'):
        collector_host_id(binding, deadline=time.monotonic() - 1)
    with pytest.raises(DataflowError, match='finite deadline'):
        collector_host_id(binding, deadline=float('nan'))


@pytest.mark.parametrize('change', ['none', 'program', 'profile', 'effective', 'window', 'missing'])
def test_activation_requires_original_program_profile_and_actual_windows(change):
    from demiflow.resources.contracts import ResourceProfile
    from demiflow.execution.contracts.dataflow import ArtifactRef
    endpoint = _stop_endpoint(_EndpointBase, 'allocation', None)
    endpoint._lease.stage_id = 'stage'
    profile = ResourceProfile({'cpu_millis': 100, 'memory_bytes': 1024})
    physical = ArtifactRef('a' * 64, 32, 'store', 'objects/' + 'a' * 64, 'application/json')
    stage = SimpleNamespace(stage_id='stage', profile=profile, resident_bytes=512)
    assignment = SimpleNamespace(stages=(stage,), sealed=SimpleNamespace(physical_ref=physical))
    effective = {'cpu_millis': 100, 'memory_bytes': 1024}
    original = {'spec_hash': 'b' * 64, 'effective': dict(effective), 'request': {
        'allocation_id': 'allocation', 'profile': profile.to_dict(), 'launch': {'artifact_refs': {
            'physical': {'digest': physical.digest, 'location': 'store://store/' + physical.key}}}}}
    observation = dict(phase='RUNNING', observation='FRESH', boot_id='boot', allocation_id='allocation',
                       effective_resources=effective)
    endpoint._state = SimpleNamespace(read_allocation_identity=lambda *args: {
        'spec_hash': 'b' * 64, 'observation': observation}, read_allocation_request=lambda *args: original)
    if change == 'program': original['request']['launch']['artifact_refs']['physical']['digest'] = 'c' * 64
    elif change == 'profile': original['request']['profile']['requests']['memory_bytes'] = 1000
    elif change == 'effective': effective['memory_bytes'] = 2048
    elif change == 'window': stage.resident_bytes = 2048
    elif change == 'missing': original = None
    if change == 'none':
        assert endpoint._running_allocation(assignment)['observation'] is observation
    else:
        with pytest.raises(DataflowError):
            endpoint._running_allocation(assignment)


def test_leaf_cannot_regrant_parent_and_control_slice_keeps_zero_scratch(tmp_path):
    from demiflow.resources.capacity import allocation_envelope, LocalCapacityPool
    from demiflow.resources.contracts import ResourceError
    from demiflow.execution.hosts.capacity import local_capacity, local_capacity_domain
    parent = _envelope(tmp_path)
    with allocation_envelope(parent):
        with pytest.raises(ResourceError, match='leaf'):
            local_capacity()
    parent['control_reserved'] = {'cpu_millis': 100, 'memory_bytes': 128, 'scratch_bytes': 0}
    with allocation_envelope(parent):
        root, capacity = local_capacity()
        assert root == tmp_path / 'dataflow'
        assert capacity == {'cpu_millis': 900, 'memory_bytes': 896, 'scratch_bytes': 0}
        with pytest.raises(ResourceError, match='replace the original'):
            with local_capacity_domain(str(tmp_path / 'elsewhere'), scratch_bytes=0):
                pass
        with local_capacity_domain(str(root), scratch_bytes=0):
            assert local_capacity() == (root, capacity)
        pool = LocalCapacityPool(root / 'capacity', capacity=capacity)
        assert pool.reserve('child', '1' * 64, {'cpu_millis': 1, 'memory_bytes': 1, 'scratch_bytes': 0}, 100)['state'] == 'RESERVED'


@pytest.mark.parametrize('device', [False, True])
def test_resource_lock_respects_original_deadline_without_mutating_reservation(tmp_path, device):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.device_pool import DevicePool
    from demiflow.resources.contracts import ResourceError
    if device:
        pool = DevicePool(tmp_path / 'device', inventory={'devices': [
            {'device_id': 'gpu', 'type': 'gpu', 'memory_bytes': 1024}]})
        reserve = lambda deadline: pool.reserve('allocation', '0' * 64, [{'type': 'gpu', 'count': 1}],
                                               deadline_ms=1000, deadline=deadline)
    else:
        pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 1000, 'memory_bytes': 1024})
        reserve = lambda deadline: pool.reserve('allocation', '0' * 64,
            {'cpu_millis': 100, 'memory_bytes': 100}, 1000, deadline=deadline)
    descriptor = pool._lock()
    before = time.monotonic()
    try:
        with pytest.raises(ResourceError, match='deadline'):
            reserve(before + .03)
    finally:
        import os
        os.close(descriptor)
    assert time.monotonic() - before < .5
    assert pool.reservation_view('allocation') is None
    assert reserve(time.monotonic() + 1)['state'] == 'RESERVED'


@pytest.mark.parametrize('value', [-1, True, 1.5])
def test_capacity_rejects_invalid_effective_before_charging(tmp_path, value):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.contracts import ResourceError
    pool = LocalCapacityPool(tmp_path, capacity={'cpu_millis': 1000, 'memory_bytes': 1024})
    with pytest.raises(ResourceError, match='finite nonnegative'):
        pool.reserve('allocation', '0' * 64, {'cpu_millis': value, 'memory_bytes': 1}, 1000)
    assert pool.reservation_view('allocation') is None


@pytest.mark.parametrize('thread_mode', [False, True])
def test_provider_inventory_pages_are_exclusive_and_ignore_symlinks(tmp_path, thread_mode):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.thread import ThreadResourceProvider
    from demiflow.resources.process_unit import ManagedProcessUnit
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 1000, 'memory_bytes': 1024})
    root = tmp_path / 'units'
    if thread_mode:
        provider = ThreadResourceProvider(pool, root, control=SimpleNamespace(units={}))
    else:
        provider = LocalResourceProvider(pool, ManagedProcessUnit(root))
    for index in range(65):
        (root / 'scope' / f'allocation-{index:03}').mkdir(parents=True)
    (root / 'scope' / 'symlink').symlink_to(root / 'scope' / 'allocation-000', target_is_directory=True)
    first = provider.inspect('scope', None, deadline=time.monotonic() + 2)
    second = provider.inspect('scope', first['next_page_token'], deadline=time.monotonic() + 2)
    names = [item['allocation_id'] for page in (first, second) for item in page['allocations']]
    assert len(names) == len(set(names)) == 65 and 'symlink' not in names
    assert second['next_page_token'] is None


def test_missing_thread_record_cannot_refund_bound_allocation(tmp_path):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.thread import ThreadResourceProvider
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 1000, 'memory_bytes': 1024})
    pool.reserve('allocation', '0' * 64, {'cpu_millis': 100, 'memory_bytes': 100}, 1000)
    pool.bind_identity('allocation', {'pid': 123, 'start': 'original', 'unit': 'thread-allocation'})
    provider = ThreadResourceProvider(pool, tmp_path / 'units', control=SimpleNamespace(units={}))
    result = provider.ensure_absent({'scope_id': 'scope', 'allocation_id': 'allocation'}, 1000)
    assert result['cleanup'] == 'UNCONFIRMED'
    assert pool.reservation_view('allocation')['state'] == 'BOUND'


def test_missing_process_metadata_with_held_unit_lock_is_unknown(tmp_path):
    import fcntl
    import os
    from demiflow.resources.process_unit import ManagedProcessUnit
    unit = ManagedProcessUnit(tmp_path)
    directory = unit.prepare('scope', 'allocation', '0' * 64)
    descriptor = os.open(directory / 'unit.lock', os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        result = unit.inspect('scope', 'allocation')
        assert result['observation'] == 'STALE_UNKNOWN'
    finally:
        os.close(descriptor)
    assert unit.inspect('scope', 'allocation')['observation'] == 'STALE_UNKNOWN'
    import json
    original = json.loads((directory / 'identity.json').read_text())
    info = (directory / 'unit.lock').stat()
    (directory / 'identity.json').write_text(json.dumps({**original, 'unit': {'device': info.st_dev, 'inode': info.st_ino}}))
    assert unit.inspect('scope', 'allocation')['phase'] == 'REQUESTED'


def test_failed_spawn_record_retains_unknown_descendant_unit(tmp_path, monkeypatch):
    import sys
    from demiflow.resources import process_unit
    from demiflow.resources.contracts import ResourceError
    unit = process_unit.ManagedProcessUnit(tmp_path / 'units')
    marker, release = tmp_path / 'child', tmp_path / 'release'
    script = '''import os,sys,time
from pathlib import Path
if os.fork() == 0:
    Path(sys.argv[1]).write_text(str(os.getpid()))
    end = time.monotonic() + 10
    while not Path(sys.argv[2]).exists() and time.monotonic() < end:
        time.sleep(.01)
    os._exit(0)
time.sleep(10)
'''
    original_save = process_unit._save

    def fail_record(path, value):
        if path.name == 'process.json':
            end = time.monotonic() + 3
            while not marker.exists() and time.monotonic() < end:
                time.sleep(.01)
            assert marker.exists()
            raise OSError('original process record write failed')
        return original_save(path, value)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(process_unit, '_save', fail_record)
            with pytest.raises(ResourceError, match='possible live holders'):
                unit.spawn('scope', 'allocation', 'a' * 64,
                    [sys.executable, '-c', script, str(marker), str(release)], deadline=time.monotonic() + 5)
        assert unit.inspect('scope', 'allocation')['observation'] == 'STALE_UNKNOWN'
        assert ('scope', 'allocation') in unit._pending_spawns
    finally:
        release.touch()
        end = time.monotonic() + 3
        while time.monotonic() < end and unit.inspect('scope', 'allocation')['phase'] != 'REQUESTED':
            time.sleep(.01)
    assert unit.inspect('scope', 'allocation')['phase'] == 'REQUESTED'
    assert not unit._pending_spawns


def test_manager_passes_original_spec_and_clips_cleanup_wait():
    from demiflow.resources.manager import ResourceManager
    seen = []
    class Provider:
        def ensure_present(self, allocation, spec, *, deadline):
            seen.append((spec, deadline))
            return {'allocation_id': allocation, 'observation_revision': 0}
        def ensure_absent(self, identity, remaining):
            seen.append(remaining)
            return {'cleanup': 'UNCONFIRMED', 'observed_at_ms': 1}
    manager = ResourceManager(Provider(), SimpleNamespace())
    spec = {'request': {'provision_deadline_ms': 10000}}
    deadline = time.monotonic() + .5
    manager._reconcile_operation({'kind': 'ensure_present', 'allocation_id': 'allocation', 'document': spec}, deadline=deadline)
    assert seen == [(spec, deadline)] and seen[0][0] is spec
    cleanup = {'terminate_deadline_ms': 10000}
    manager._reconcile_operation({'kind': 'ensure_absent', 'scope_id': 'scope', 'allocation_id': 'allocation',
                                  'document': cleanup}, deadline=deadline)
    assert 0 < seen[-1] <= 500 and cleanup == {'terminate_deadline_ms': 10000}


@pytest.mark.parametrize('thread_mode', [False, True])
def test_actual_provider_birth_envelope_and_confirmed_exit(tmp_path, monkeypatch, thread_mode):
    import json
    import sys
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.contracts import ResourceProfile, WorkerRequest, WorkerLaunchSpec, RESOURCE_PROTOCOL_VERSION
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.thread import ThreadResourceProvider
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.execution.hosts import dataflow_worker_host
    pool = LocalCapacityPool(tmp_path / 'domain' / 'capacity', capacity={'cpu_millis': 2000, 'memory_bytes': 4096})
    control = DataflowThreadConnector() if thread_mode else None
    if thread_mode:
        class Shell:
            def __init__(self, *args):
                pass
            def close(self):
                pass
        monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', Shell)
        control._staged['allocation'] = {'boot_id': 'boot', 'dataflow_v3': {'bounds': {'max_pending_events': 2}}}
        from contextvars import Context
        control._contexts['allocation'] = Context()
        provider = ThreadResourceProvider(pool, tmp_path / 'units', control=control)
    else:
        provider = LocalResourceProvider(pool, ManagedProcessUnit(tmp_path / 'units'))
    launch = WorkerLaunchSpec(artifact_refs={'plan': {'digest': '0' * 64, 'location': 'file:///tmp/plan'}}, entrypoint='worker',
        argv=(sys.executable, '-B', '-c', 'import time; time.sleep(30)'), bootstrap_ref='bootstrap',
        access_refs={}, runtime_protocol_version=RESOURCE_PROTOCOL_VERSION)
    request = WorkerRequest('worker', 'allocation', ResourceProfile(requests={
        'cpu_millis': 1000, 'memory_bytes': 1024}), launch, 1000).to_dict()
    binding = {'control_reserved': {'cpu_millis': 100, 'memory_bytes': 128, 'scratch_bytes': 0}}
    normalized = provider.describe_and_normalize(binding, None, request)
    immutable = {'scope_id': 'scope', 'request': request, 'binding': binding,
                 'spec_hash': normalized['spec_hash'], 'effective': normalized['effective']}
    observed = provider.ensure_present('allocation', immutable, deadline=time.monotonic() + 5)
    exact = {'scope_id': 'scope', 'allocation_id': 'allocation', 'provider_uid': observed['provider_uid'],
             'boot_id': observed['boot_id']}
    try:
        assert observed['phase'] == 'RUNNING'
        if thread_mode:
            original = control.units['allocation']
            original.ready.result(timeout=2)
            envelope = original.envelope
        else:
            envelope = json.loads((provider.unit.directory('scope', 'allocation') / 'envelope.json').read_text())
        assert envelope['resource_directory'] == str(tmp_path / 'domain' / 'scratch' / 'allocation')
        assert envelope['control_reserved'] == binding['control_reserved']
        assert provider.ensure_present('allocation', immutable, deadline=time.monotonic() + 1)['provider_uid'] == exact['provider_uid']
        assert pool.reservation_view('allocation')['state'] == 'BOUND'
    finally:
        result = provider.ensure_absent(exact, 3000)
        assert result['cleanup'] == 'CONFIRMED'
    assert pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}


def test_control_deadline_is_shared_with_replies_and_restored_on_error():
    endpoint = object.__new__(_EndpointBase)
    endpoint._transport_deadline = None
    endpoint._services = SimpleNamespace(policy=SimpleNamespace(control_timeout_ms=10000))
    observed = []
    def exchange(kind, payload, *, deadline, progress):
        observed.append(deadline)
        assert endpoint._operation_deadline() == deadline
        raise OSError('wire failed')
    endpoint._send_k3_until = exchange
    before = time.monotonic()
    with pytest.raises(OSError, match='wire failed'):
        endpoint._send_k3('Cancel', {}, timeout_ms=20)
    assert before < observed[0] <= before + .03
    assert endpoint._transport_deadline is None


def test_poll_rejects_other_original_scope_before_exposing_event():
    from demiflow.execution.hosts.thread import ThreadHostEndpoint
    from demiflow.execution.contracts.dataflow import WorkerEvent
    endpoint = object.__new__(ThreadHostEndpoint)
    endpoint._assignment = SimpleNamespace(run_id='run', attempt=1, fence='fence', plan_revision=1)
    endpoint._scope_id, endpoint._allocation_id, endpoint._boot_id = 'original', 'allocation', 'boot'
    endpoint._pending_work_send, endpoint._control_residency = None, None
    from collections import deque
    endpoint._events = deque()
    event = WorkerEvent(schema='demiflow.dataflow_event.v3', kind='ready', operation_id='0' * 64,
        run_id='run', attempt=1, fence='fence', allocation_id='allocation', boot_id='boot',
        plan_revision=1, scope_id='another', controller_epoch=1, payload_ref=None, payload={})
    endpoint._connector = SimpleNamespace(pull=lambda *args, **kwargs: (event,))
    with pytest.raises(DataflowError, match='allocation/attempt'):
        endpoint.poll(max_events=1, deadline_ms=100)


def _stop_endpoint(endpoint_type, allocation, connector):
    from demiflow.execution.contracts.dataflow import Bounds
    bounds = Bounds(max_nodes=8, max_edges=8, max_partitions=8, max_depth=8,
        max_control_bytes=1024**2, max_row_bytes=4096, max_batch_bytes=4096,
        max_resident_bytes=4*1024**2, max_spill_bytes=1024**2, max_state_bytes=4096,
        max_pending_events=16, max_open_files=8, max_output_rows=100, timeout_ms=3000)
    services = SimpleNamespace(bounds=bounds, policy=SimpleNamespace(control_timeout_ms=3000),
        journal_service=SimpleNamespace(control_account_bound=lambda: False,
            poll_worker_replies=lambda **kwargs: ()),
        action=SimpleNamespace(context=SimpleNamespace(ref=SimpleNamespace(run_id='run'), attempt=1)),
        resources=SimpleNamespace(state=None, provider=SimpleNamespace(_control=connector)))
    endpoint = endpoint_type(SimpleNamespace(allocation_id=allocation, boot_id='boot'), services=services)
    endpoint._scope_id, endpoint._grant, endpoint._activated = 'scope', {'grant_id': 'grant'}, True
    endpoint._assignment = SimpleNamespace(run_id='run', attempt=1, fence='fence', plan_revision=1)
    return endpoint


def test_stop_broadcast_precedes_wait_and_sibling_pump_preserves_receipt():
    import socket
    import json
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.hosts.endpoints import LocalHostEndpoint
    from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, recv_message, send_message
    sockets, endpoints, workers = [], [], []
    both_sent = threading.Barrier(2)
    consumed = threading.Event()
    commands, failures = [], []
    for allocation in ('first', 'second'):
        driver, worker = socket.socketpair()
        sockets.extend((driver, worker))
        driver.settimeout(3); worker.settimeout(3)
        endpoint = _stop_endpoint(LocalHostEndpoint, allocation, SimpleNamespace(driver_socks={allocation: driver}))
        endpoint._sock = driver
        endpoint._control_reader = ControlFrameReader(driver, timeout_s=3)
        endpoints.append(endpoint)

        def serve(sock=worker, original=allocation):
            try:
                command = recv_message(sock, deadline=time.monotonic() + 3)
                commands.append(command)
                both_sent.wait(3)
                if original == 'second':
                    event = WorkerEvent(schema='demiflow.dataflow_event.v3', kind='ready', operation_id='0' * 64,
                        run_id='run', attempt=1, fence='fence', allocation_id=original, boot_id='boot',
                        plan_revision=1, scope_id='scope', controller_epoch=1, payload_ref=None, payload={})
                    from demiflow.execution.contracts.dataflow_codec import encode_wire
                    send_message(sock, {'type': 'worker_event', 'event': json.loads(encode_wire(
                        event, type_name='WorkerEvent', bounds=endpoints[1]._services.bounds))['payload']})
                assert consumed.wait(3)
                send_message(sock, {'response_to': command['operation_id'], 'receipt': {'kind': 'DrainProof'}})
            except BaseException as error:
                failures.append(error)
        thread = threading.Thread(target=serve, daemon=True)
        thread.start(); workers.append(thread)
    deadline = time.monotonic() + 3
    try:
        for endpoint in endpoints:
            endpoint.begin_stop(reason='close', cancel=False, deadline=deadline)
        original = [endpoint._stop_pending for endpoint in endpoints]
        for endpoint in endpoints:
            endpoint.begin_stop(reason='close', cancel=False, deadline=deadline)

        def progress(current, deadline):
            for other in endpoints:
                if other is current:
                    continue
                for event in other.poll_received(max_events=4, deadline_ms=20):
                    assert event.allocation_id == 'second' and event.kind == 'ready'
                    consumed.set()

        for endpoint in endpoints:
            endpoint.finish_stop(deadline=deadline, progress=progress)
        assert all(endpoint._cleanup_completed for endpoint in endpoints)
        assert [endpoint._stop_pending for endpoint in endpoints] == original
        assert len(commands) == 2 and consumed.is_set()
    finally:
        consumed.set()
        for worker in workers:
            worker.join(3)
        for sock in sockets:
            sock.close()
    assert not failures


def test_thread_stop_timeout_consumes_original_future_without_resubmission(tmp_path, monkeypatch):
    from demiflow.execution.hosts import dataflow_worker_host
    from demiflow.execution.hosts.thread import ThreadHostEndpoint
    release = threading.Event()
    calls = []
    class Shell:
        def __init__(self, *args):
            pass
        def handle(self, envelope):
            calls.append(envelope)
            assert release.wait(3)
            return {'receipt': {'kind': 'DrainProof'}}
        def pull_events(self, limit, *, admission=None):
            return ()
        def close(self):
            pass
    monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', Shell)
    unit = _ThreadUnit({'boot_id': 'boot', 'dataflow_v3': {'bounds': {'max_pending_events': 2}}},
                       spec_hash='0' * 64, envelope=_envelope(tmp_path))
    unit.ready.result(timeout=2)
    connector = DataflowThreadConnector()
    connector.units['allocation'] = unit
    endpoint = _stop_endpoint(ThreadHostEndpoint, 'allocation', connector)
    try:
        endpoint.begin_stop(reason='close', cancel=False, deadline=time.monotonic() + .02)
        original = endpoint._stop_pending['future']
        with pytest.raises(DataflowError, match='deadline'):
            endpoint.finish_stop(deadline=time.monotonic() + .02)
        endpoint.begin_stop(reason='close', cancel=False, deadline=time.monotonic() + 1)
        assert endpoint._stop_pending['future'] is original and len(calls) == 1
        release.set()
        endpoint.finish_stop(deadline=time.monotonic() + 1)
        assert endpoint._cleanup_completed and len(calls) == 1
    finally:
        release.set()
        assert unit.shutdown(timeout_ms=2000)
