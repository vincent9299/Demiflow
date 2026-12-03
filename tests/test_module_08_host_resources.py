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
    from demiflow.execution.hosts import ray_endpoints
    from demiflow.execution.hosts.configuration import _ray_hosts
    ray = SimpleNamespace(is_initialized=lambda: True,
                          nodes=lambda: [{'Alive': True, 'NodeID': 'node', 'Resources': resources}])
    monkeypatch.setattr(ray_endpoints, 'require_ray_core', lambda: ray)
    with pytest.raises(DataflowError, match='observed CPU or memory'):
        _ray_hosts(SimpleNamespace(store_id='store'), 'revision')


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
