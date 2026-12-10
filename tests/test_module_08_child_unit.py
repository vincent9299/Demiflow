"""Original allocation lifetime when a Thread worker has process descendants."""
from contextvars import Context
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from demiflow.execution.hosts.thread import DataflowThreadConnector, live_thread_units
from demiflow.resources.capacity import LocalCapacityPool, inherited_process_allocation
from demiflow.resources.contracts import ResourceProfile, WorkerRequest, WorkerLaunchSpec, RESOURCE_PROTOCOL_VERSION
from demiflow.resources.thread import ThreadResourceProvider


def _provider(tmp_path, monkeypatch, shell):
    from demiflow.execution.hosts import dataflow_worker_host
    monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', shell)
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 2000, 'memory_bytes': 4096})
    control = DataflowThreadConnector()
    control._staged['allocation'] = {'boot_id': 'boot', 'dataflow_v3': {'bounds': {'max_pending_events': 2}}}
    control._contexts['allocation'] = Context()
    provider = ThreadResourceProvider(pool, tmp_path / 'units', control=control)
    launch = WorkerLaunchSpec(artifact_refs={'plan': {'digest': '0' * 64, 'location': 'file:///tmp/plan'}},
        entrypoint='worker', argv=(sys.executable,), bootstrap_ref='bootstrap', access_refs={},
        runtime_protocol_version=RESOURCE_PROTOCOL_VERSION)
    request = WorkerRequest('worker', 'allocation', ResourceProfile(requests={
        'cpu_millis': 1000, 'memory_bytes': 1024}), launch, 1000).to_dict()
    normalized = provider.describe_and_normalize({}, None, request)
    immutable = {'scope_id': 'scope', 'request': request, 'binding': {},
                 'spec_hash': normalized['spec_hash'], 'effective': normalized['effective']}
    return provider, control, immutable


@pytest.mark.parametrize('replace_lock', [False, True])
def test_thread_exit_retains_allocation_until_original_descendant_unit_exits(tmp_path, monkeypatch, replace_lock):
    ready, release = tmp_path / 'ready', tmp_path / 'release'
    tree = str(Path(__file__).resolve().parents[1])
    child_code = '''import json,os,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from demiflow.resources.capacity import inherited_process_allocation
env,fds=inherited_process_allocation()
info=os.fstat(fds[0])
Path(sys.argv[2]).write_text(json.dumps({'device':info.st_dev,'inode':info.st_ino}))
end=time.monotonic()+10
while not Path(sys.argv[3]).exists() and time.monotonic()<end:time.sleep(.01)
'''
    original_environment = {k: v for k, v in os.environ.items() if k.startswith('DEMIFLOW_')}
    class Shell:
        def __init__(self, *_):
            env, fds = inherited_process_allocation()
            self.child = subprocess.Popen([sys.executable, '-B', '-c', child_code, tree, str(ready), str(release)],
                                          env=env, pass_fds=fds)
        def close(self):
            # A failed domain cleanup does not authorize a physical refund.
            raise RuntimeError('child cleanup unfinished')
    provider, control, immutable = _provider(tmp_path, monkeypatch, Shell)
    observed = provider.ensure_present('allocation', immutable, deadline=time.monotonic()+3)
    unit = control.units['allocation']
    unit.ready.result(timeout=3)
    exact = {'scope_id': 'scope', 'allocation_id': 'allocation', 'provider_uid': observed['provider_uid'],
             'boot_id': observed['boot_id']}
    lock = provider.root / 'scope' / 'allocation' / 'unit.lock'
    saved = lock.with_name('original.lock')
    try:
        end = time.monotonic()+3
        while not ready.exists() and time.monotonic()<end and unit.host.child.poll() is None:
            time.sleep(.01)
        record = provider._read('scope', 'allocation')
        assert json.loads(ready.read_text()) == record['identity']['unit']
        assert provider.pool.reservation_view('allocation')['identity'] == record['identity']
        assert {k: v for k, v in os.environ.items() if k.startswith('DEMIFLOW_')} == original_environment
        assert provider.ensure_absent(exact, 500)['cleanup'] == 'UNCONFIRMED'
        assert not unit.thread.is_alive() and unit.unit_fd is None
        assert unit.host.child.poll() is None and live_thread_units(provider)
        assert provider.pool.reservation_view('allocation')['state'] == 'BOUND'
        if replace_lock:
            lock.rename(saved)
            lock.touch()
        release.touch()
        assert unit.host.child.wait(timeout=5) == 0
        if replace_lock:
            assert provider.ensure_absent(exact, 500)['cleanup'] == 'UNCONFIRMED'
            assert live_thread_units(provider)
            lock.unlink()
            saved.rename(lock)
        assert provider.ensure_absent(exact, 500)['cleanup'] == 'CONFIRMED'
        assert provider.pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}
        assert not live_thread_units(provider)
    finally:
        release.touch()
        unit.host.child.wait(timeout=5)
        if saved.exists():
            lock.unlink(missing_ok=True)
            saved.rename(lock)
        provider.ensure_absent(exact, 1000)


def test_start_failure_keeps_original_unit_reachable_until_physical_cleanup(tmp_path, monkeypatch):
    class Shell:
        def __init__(self, *_):
            pass
        def close(self):
            pass
    provider, control, immutable = _provider(tmp_path, monkeypatch, Shell)
    def failed_start(thread):
        raise RuntimeError('thread did not start')
    with monkeypatch.context() as patch:
        patch.setattr('threading.Thread.start', failed_start)
        with pytest.raises(RuntimeError, match='did not start'):
            provider.ensure_present('allocation', immutable, deadline=time.monotonic()+3)
    assert control.units['allocation'].unit_fd is not None
    assert provider.pool.reservation_view('allocation')['state'] == 'BOUND'
    exact = {'scope_id': 'scope', 'allocation_id': 'allocation'}
    assert provider.ensure_absent(exact, 500)['cleanup'] == 'CONFIRMED'
    assert provider.pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}


@pytest.mark.parametrize('close_fails', [False, True])
def test_registered_unstarted_members_keep_original_allocation(tmp_path, monkeypatch, close_fails):
    import threading
    from demiflow.resources.capacity import track_owned_thread
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    release = threading.Event()
    class Shell:
        def __init__(self, *_):
            self.members = [threading.Thread(target=release.wait, daemon=True) for _ in range(2)]
            for member in self.members:
                track_owned_thread(member)
        def close(self):
            if close_fails:
                raise RuntimeError('cleanup is unfinished')
    provider, control, immutable = _provider(tmp_path, monkeypatch, Shell)
    observed = provider.ensure_present('allocation', immutable, deadline=time.monotonic()+3)
    unit = control.units['allocation']
    unit.ready.result(timeout=3)
    exact = {'scope_id': 'scope', 'allocation_id': 'allocation',
             'provider_uid': observed['provider_uid'], 'boot_id': observed['boot_id']}
    try:
        assert set(unit.host.members) == unit.owned
        assert provider.ensure_absent(exact, 50)['cleanup'] == 'UNCONFIRMED'
        assert live_thread_units(provider)
        assert provider.pool.reservation_view('allocation')['state'] == 'BOUND'
        with pytest.raises(DataflowError, match='cannot retire'):
            control.retire('allocation')
        unit.host.members[0].start()
        assert provider.ensure_absent(exact, 50)['cleanup'] == 'UNCONFIRMED'
        release.set()
        unit.host.members[0].join(timeout=3)
        # One positively finished member cannot prove the other has exited.
        assert provider.ensure_absent(exact, 50)['cleanup'] == 'UNCONFIRMED'
        unit.host.members[1].start()
        unit.host.members[1].join(timeout=3)
        assert provider.ensure_absent(exact, 500)['cleanup'] == 'CONFIRMED'
        assert provider.pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}
        assert not live_thread_units(provider)
    finally:
        release.set()
        for member in unit.host.members:
            if member.ident is None:
                member.start()
            member.join(timeout=3)
        provider.ensure_absent(exact, 1000)


def test_historical_parent_exit_without_original_unit_cannot_confirm_descendants(tmp_path):
    from demiflow.resources.process_unit import _save
    process = subprocess.Popen([sys.executable, '-B', '-c', 'pass'])
    from demiflow.resources.process_unit import process_identity
    original = process_identity(process.pid)
    assert process.wait(timeout=5) == 0
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 2000, 'memory_bytes': 4096})
    provider = ThreadResourceProvider(pool, tmp_path / 'units', control=DataflowThreadConnector())
    identity = {**original, 'unit': 'thread-allocation'}
    effective = {'cpu_millis': 1000, 'memory_bytes': 1024}
    pool.reserve('allocation', '0' * 64, effective, 1000)
    pool.bind_identity('allocation', identity)
    path = provider._path('scope', 'allocation')
    path.parent.mkdir(parents=True)
    record = {'scope_id': 'scope', 'allocation_id': 'allocation', 'spec_hash': '0' * 64,
              'boot_id': 'boot', 'identity': identity, 'effective': effective, 'cleanup': 'NONE'}
    _save(path, record)
    assert provider.observe_unit_exit('scope', 'allocation')['observation'] == 'STALE_UNKNOWN'
    assert provider.ensure_absent({'scope_id': 'scope', 'allocation_id': 'allocation'}, 500)['cleanup'] == 'UNCONFIRMED'
    assert pool.reservation_view('allocation')['state'] == 'BOUND'
    # Already confirmed historical evidence remains readable; the new observer
    # does not reinterpret or revoke a completion previously fixed by its owner.
    _save(path, {**record, 'cleanup': 'CONFIRMED'})
    assert provider.observe_unit_exit('scope', 'allocation')['cleanup'] == 'CONFIRMED'


def test_recovery_requires_whole_unit_after_hosting_process_crashes(tmp_path):
    ready, release = tmp_path / 'ready', tmp_path / 'release'
    child_code = '''import sys,time
from pathlib import Path
Path(sys.argv[1]).touch()
end=time.monotonic()+10
while not Path(sys.argv[2]).exists() and time.monotonic()<end:time.sleep(.01)
'''
    driver = '''import os,sys,time
from pathlib import Path
sys.path[:0]=[sys.argv[1],sys.argv[1]+'/tests']
import pytest,subprocess
from test_module_08_child_unit import _provider
from demiflow.resources.capacity import inherited_process_allocation
root=Path(sys.argv[2])
class Shell:
 def __init__(self,*_):
  env,fds=inherited_process_allocation()
  self.child=subprocess.Popen([sys.executable,'-B','-c',sys.argv[3],str(root/'ready'),str(root/'release')],env=env,pass_fds=fds)
 def close(self):pass
provider,control,spec=_provider(root,pytest.MonkeyPatch(),Shell)
provider.ensure_present('allocation',spec,deadline=time.monotonic()+3)
control.units['allocation'].ready.result(timeout=3)
end=time.monotonic()+3
while not (root/'ready').exists() and time.monotonic()<end:time.sleep(.01)
assert (root/'ready').exists()
os._exit(0)
'''
    process = subprocess.Popen([sys.executable, '-B', '-c', driver,
        str(Path(__file__).resolve().parents[1]), str(tmp_path), child_code])
    provider = ThreadResourceProvider(LocalCapacityPool(tmp_path / 'capacity',
        capacity={'cpu_millis': 2000, 'memory_bytes': 4096}), tmp_path / 'units', control=DataflowThreadConnector())
    exact = {'scope_id': 'scope', 'allocation_id': 'allocation'}
    try:
        assert process.wait(timeout=8) == 0
        assert ready.exists()
        assert provider.observe_unit_exit('scope', 'allocation')['observation'] == 'STALE_UNKNOWN'
        assert provider.ensure_absent(exact, 500)['cleanup'] == 'UNCONFIRMED'
        assert provider.pool.reservation_view('allocation')['state'] == 'BOUND'
        release.touch()
        end = time.monotonic()+5
        while time.monotonic()<end:
            if provider.ensure_absent(exact, 500)['cleanup'] == 'CONFIRMED':
                break
            time.sleep(.01)
        assert provider.pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0}
    finally:
        release.touch()
        process.wait(timeout=8)
