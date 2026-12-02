"""Coordinator DC1/DC2/DC3 fault windows, with real owned fake workers.

Turns run in an in-process worker thread that launches the agent through the warm
pool (`open_author_session`); faults are injected at those seams.
"""
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from demiflow.workbench.conversations import service as module
from demiflow.workbench.conversations import warm_pool
from demiflow.workbench.conversations.common import root_identity
from demiflow.workbench.conversations.service import Service
from demiflow.workbench.conversations.store import StorageUnavailable
from demiflow.workbench.conversations.store import Store
from demiflow.forge.schema import ForgeError
from test_forge_development_chat import configuration, wait_turn


@pytest.fixture(autouse=True)
def private_writer_domain(tmp_path_factory, monkeypatch):
    """Turns left unresolved on purpose keep their writer rows in a private ledger, not the UID's own."""
    from demiflow.forge.development import state
    directory = tmp_path_factory.mktemp('forge-writers')
    monkeypatch.setattr(state, 'writer_domain', lambda: state._private(directory))
    return directory


def wait_running(service, tid):
    until = time.monotonic() + 10
    while time.monotonic() < until:
        if service.store.turn(tid)['state'] == 'running': return
        time.sleep(.03)
    raise AssertionError(service.store.turn(tid))


def wait_released(service, tid):
    """The turn's worker recorded its end and released its unit lease."""
    until = time.monotonic() + 15
    while time.monotonic() < until:
        with service.lock:
            if tid not in service.workers:
                return service.store.turn(tid)
        time.sleep(.03)
    raise AssertionError(service.store.turn(tid))


@pytest.mark.parametrize('boundary', ['directory', 'unit', 'ownership', 'ownership_after', 'thread', 'phase_before', 'phase_after', 'launch'])
def test_unstarted_failure_recovers_same_identity_without_fd_leaks(tmp_path, monkeypatch, boundary):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'create', 'codex')['id']
    before_fds = set(os.listdir('/proc/self/fd'))
    original_open, original_mkdir, original_update = os.open, Path.mkdir, service.store.update
    failure = OSError('injected ' + boundary)
    def fail(*args, **kwargs): raise failure
    def fail_launch(options, callbacks=None, lease_fd=None):
        failure.cleanup = 'complete'  # runtime.session: the failed launch started nothing
        raise failure
    def open_unit(p, *args, **kwargs):
        if str(p).endswith('.unit'): raise failure
        return original_open(p, *args, **kwargs)
    def mkdir(p, *args, **kwargs):
        if p == service.root / sid: raise failure
        return original_mkdir(p, *args, **kwargs)
    def update(tid, **changes):
        if boundary == 'ownership' and 'process' in changes: raise failure
        if boundary == 'ownership_after' and 'process' in changes:
            original_update(tid, **changes)
            raise failure
        if changes.get('launch_phase') == 'spawning':
            if boundary == 'phase_before': raise failure
            if boundary == 'phase_after':
                original_update(tid, **changes)
                raise failure
        return original_update(tid, **changes)
    try:
        with monkeypatch.context() as m:
            if boundary == 'directory': m.setattr(Path, 'mkdir', mkdir)
            elif boundary == 'unit': m.setattr(os, 'open', open_unit)
            elif boundary == 'thread': m.setattr(module.threading.Thread, 'start', fail)
            elif boundary == 'launch': m.setattr(warm_pool, 'open_author_session', fail_launch)
            else: m.setattr(service.store, 'update', update)
            if boundary == 'launch':
                # The turn's worker owns the launch; the failure ends the turn it started.
                wait_released(service, service.start('wfixture', root, sid, 'first', 0, 'normal')['id'])
            else:
                with pytest.raises(OSError, match='injected'):
                    service.start('wfixture', root, sid, 'first', 0, 'normal')
        turn = service.store.submission(sid, 'first')
        assert turn['cleanup'] == 'complete' and turn['state'] == 'failed'
        assert turn['dispatch'] == 'not_sent'
        if boundary == 'launch':
            assert json.loads(turn['result'])['reason'] == 'OSError: injected launch'
        assert service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        assert not service.workers and not service.worker_targets
        assert set(os.listdir('/proc/self/fd')) == before_fds
        replay = service.start('wfixture', root, sid, 'first', 0, 'normal')
        assert (replay['id'], replay['epoch']) == (turn['id'], turn['epoch'])
        assert not service.workers
        next_turn = service.start('wfixture', root, sid, 'second', 1, 'normal')
        assert wait_turn(service, next_turn['id'])['state'] == 'completed'
    finally: service.close()


def test_admitted_failure_with_unavailable_cleanup_recovers_after_restart(tmp_path, monkeypatch):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'create', 'codex')['id']
    original_open = os.open
    def open_unit(p, *args, **kwargs):
        if str(p).endswith('.unit'): raise OSError('injected unit failure')
        return original_open(p, *args, **kwargs)
    with monkeypatch.context() as m:
        m.setattr(os, 'open', open_unit)
        m.setattr(service.store, 'finish_unstarted', lambda *a: (_ for _ in ()).throw(StorageUnavailable('offline', code='busy')))
        with pytest.raises(OSError): service.start('wfixture', root, sid, 'first', 0, 'normal')
    saved = service.store.submission(sid, 'first')
    assert saved['launch_phase'] == 'admitted' and saved['cleanup'] != 'complete' and saved['process'] is None
    service.close()
    service = Service(path)
    try:
        recovered = service.recover('wfixture', root, sid, 1)
        assert recovered['recovery']['can_continue'] and recovered['turn']['id'] == saved['id']
        assert recovered['turn']['state'] == 'failed'
        assert service.start('wfixture', root, sid, 'first', 0, 'normal')['id'] == saved['id']
        assert not service.workers
    finally: service.close()


def test_recovery_rejects_replaced_unit_and_worker_rejects_stale_identity(tmp_path):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'create', 'codex')['id']
    try:
        saved, _ = service.store.submit('wfixture', sid, 'first', 0, 'normal', root_identity(root), service.policy_hash)
        unit = service.root / sid / (saved['id'] + '.unit')
        unit.parent.mkdir(); unit.touch()
        info = unit.stat(); identity = dict(device=info.st_dev, inode=info.st_ino)
        ownership = dict(unit_path=str(unit), unit_identity=identity, nonce=saved['epoch'])
        service.store.update(saved['id'], process=json.dumps(ownership), launch_phase='spawning')
        with pytest.raises(ForgeError, match='identity'):
            service.store.claim_worker(saved['id'], 'wrong-epoch', identity, {'pid':os.getpid()})
        with pytest.raises(ForgeError, match='identity'):
            service.store.claim_worker(saved['id'], saved['epoch'], dict(device=info.st_dev, inode=info.st_ino + 1), {'pid':os.getpid()})
        replacement = unit.with_suffix('.replacement'); replacement.touch(); replacement.replace(unit)
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'second', 1, 'normal')
        assert service.store.turn(saved['id'])['launch_phase'] == 'spawning'
    finally: service.close()


def test_restart_inventory_cannot_overwrite_a_newer_cleanup_receipt(tmp_path, monkeypatch):
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'create', 'codex')['id']
    saved, _ = service.store.submit('wfixture', sid, 'first', 0, 'normal', root_identity(root), service.policy_hash)
    service.close()
    original = Store.unresolved
    def inventory(store):
        rows = original(store)
        store.update(saved['id'], state='failed', cleanup='complete', dispatch='acknowledged')
        return rows
    with monkeypatch.context() as m:
        m.setattr(Store, 'unresolved', inventory)
        service = Service(path)
    try:
        done = service.store.turn(saved['id'])
        assert done['cleanup'] == 'complete' and done['state'] == 'failed'
        assert done['dispatch'] == 'acknowledged'
    finally: service.close()


HOST_SCRIPT = '''import json,sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[3])
from demiflow.forge.development import state
state.writer_domain=lambda:state._private(Path(sys.argv[4]))  # the test's private ledger, as in the test process
from demiflow.workbench.conversations.service import Service
service=Service(sys.argv[1]);root=Path(service.deployment.projects['wfixture']['root'])
sid=service.create('wfixture',root,'create','codex')['id']
tid=service.start('wfixture',root,sid,'first',0,'hang')['id']
while service.store.turn(tid)['state']!='running':time.sleep(.05)
time.sleep(.2)
Path(sys.argv[2]).write_text(json.dumps({'sid':sid,'tid':tid}))
time.sleep(60)
'''


@pytest.mark.parametrize('running', [False, True])
def test_lost_popen_return_keeps_reservation_across_restart_until_actual_drain(tmp_path, monkeypatch, running,
                                                                              private_writer_domain):
    """A turn whose processes the host cannot see drained keeps its reservation, across restarts.

    running=False: the launch started a process and runtime.session could not confirm its
    cleanup. running=True: the host died while the turn ran. Only an observed close proves
    a drain; without one the turn stays unresolved even once the processes are gone. The host
    process admits its writer against this test's private ledger, so the reservation it leaves
    behind on purpose never reaches the UID's own ledger.
    """
    root, path, _ = configuration(tmp_path)
    spawned, host, service = [], None, None
    def launch_then_unconfirmed(options, callbacks=None, lease_fd=None):
        child = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(60)'])
        spawned.append(child)
        child.send_signal(signal.SIGSTOP)
        os.waitpid(child.pid, os.WUNTRACED)
        error = OSError('injected launch lost its process')
        error.cleanup = 'unconfirmed'  # runtime.session could not confirm reaping what it started
        raise error
    try:
        if running:
            marker = tmp_path / 'started.json'
            script = tmp_path / 'host.py'
            script.write_text(HOST_SCRIPT)
            host = subprocess.Popen([sys.executable, '-B', str(script), str(path), str(marker),
                                     str(Path(__file__).resolve().parents[1]), str(private_writer_domain)])
            until = time.monotonic() + 15
            while not marker.exists() and time.monotonic() < until:
                time.sleep(.05)
            ids = json.loads(marker.read_text())
            sid = ids['sid']
            host.kill(); host.wait()
            service = Service(path)
            saved = service.store.turn(ids['tid'])
            # The provider accepted the prompt before the host died: the dispatch was acknowledged.
            assert saved['state'] == 'interrupted' and saved['dispatch'] == 'acknowledged'
        else:
            service = Service(path)
            sid = service.create('wfixture', root, 'create', 'codex')['id']
            before_fds = set(os.listdir('/proc/self/fd'))
            with monkeypatch.context() as m:
                m.setattr(warm_pool, 'open_author_session', launch_then_unconfirmed)
                saved = wait_released(service, service.start('wfixture', root, sid, 'first', 0, 'normal')['id'])
            assert spawned[0].poll() is None
            assert saved['state'] == 'stopping' and saved['dispatch'] == 'not_sent'
            assert set(os.listdir('/proc/self/fd')) == before_fds
        assert saved['cleanup'] == 'unknown'
        assert saved['id'] in {t['id'] for t in service.store.unresolved()}
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        message = 'hang' if running else 'normal'
        assert service.start('wfixture', root, sid, 'first', 0, message)['id'] == saved['id']
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'second', 1, 'normal')
        service.close(); service = Service(path)
        assert service.store.turn(saved['id'])['cleanup'] == 'unknown'
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'second', 1, 'normal')
        for child in spawned:
            child.kill(); child.wait(timeout=10)
        # The processes are gone, but nothing observed their drain: the reservation stays.
        assert service.store.turn(saved['id'])['cleanup'] == 'unknown'
        assert not service.recover('wfixture', root, sid, 1)['recovery']['can_continue']
    finally:
        for child in spawned:
            if child.poll() is None:
                child.kill(); child.wait(timeout=10)
        if host is not None and host.poll() is None:
            host.kill(); host.wait()
        if service is not None:
            service.close()


@pytest.mark.parametrize('when', ['before', 'after'])
def test_worker_identity_commit_failure_does_not_overstate_cleanup(tmp_path, monkeypatch, when):
    """A launched session whose identity cannot be committed is closed; its observed close is recorded."""
    root, path, _ = configuration(tmp_path)
    service = Service(path)
    sid = service.create('wfixture', root, 'create', 'codex')['id']
    original_claim, original_open = Store.claim_worker, warm_pool.open_author_session
    def claim(store, *args):
        if when == 'after': original_claim(store, *args)
        raise OSError('injected worker identity persistence failure')
    def open_unconfirmed(options, callbacks=None, lease_fd=None):
        handle = original_open(options, callbacks=callbacks, lease_fd=lease_fd)
        close = handle.close
        def unconfirmed_close():
            close()
            return 'unconfirmed'  # the supervisor could not confirm reaping its domain
        handle.close = unconfirmed_close
        return handle
    try:
        with monkeypatch.context() as m:
            m.setattr(Store, 'claim_worker', claim)
            done = wait_released(service, service.start('wfixture', root, sid, 'first', 0, 'normal')['id'])
        assert done['state'] == 'failed' and done['dispatch'] == 'not_sent'
        assert done['cleanup'] == 'complete'  # the session's close confirmed reaping
        assert done['launch_phase'] == ('claimed' if when == 'after' else 'launching')
        assert service.recover('wfixture', root, sid, 1)['recovery']['can_continue']

        with monkeypatch.context() as m:
            m.setattr(Store, 'claim_worker', claim)
            m.setattr(warm_pool, 'open_author_session', open_unconfirmed)
            done = wait_released(service, service.start('wfixture', root, sid, 'second', 1, 'normal')['id'])
        assert done['state'] == 'stopping' and done['dispatch'] == 'not_sent'
        assert done['cleanup'] == 'unknown'
        recovered = service.recover('wfixture', root, sid, 2)
        assert not recovered['recovery']['can_continue'] and recovered['turn']['dispatch'] == 'not_sent'
        with pytest.raises(ForgeError, match='writer'):
            service.start('wfixture', root, sid, 'third', 2, 'normal')
    finally: service.close()


def test_wrong_cancel_identity_no_side_effect_and_database_failure_stops_only_confirmed_target(tmp_path, monkeypatch):
    root, path, config = configuration(tmp_path)
    other = tmp_path / 'other'; other.mkdir()
    (other / 'AGENTS.md').write_text('Other project'); (other / 'code.py').write_text('# other')
    config['projects']['other'] = dict(config['projects']['wfixture'], root=str(other))
    path.write_text(json.dumps(config)); service = Service(path)
    try:
        sid = service.create('wfixture', root, 'first', 'codex')['id']
        wrong = service.create('wfixture', root, 'wrong', 'codex')['id']
        other_sid = service.create('other', other, 'other', 'codex')['id']
        tid = service.start('wfixture', root, sid, 'first', 0, 'hang')['id']
        other_tid = service.start('other', other, other_sid, 'first', 0, 'hang')['id']
        wait_running(service, tid); wait_running(service, other_tid)
        pipes = {t:service.workers[t][1] for t in (tid, other_tid)}
        for workspace, project, session, turn in [
                ('wfixture', root, wrong, tid), ('other', other, sid, tid),
                ('wfixture', root, sid, other_tid), ('wfixture', root, sid, 'missing')]:
            with pytest.raises(ForgeError): service.cancel(workspace, project, session, turn, 'bad')
        with monkeypatch.context() as m:
            m.setattr(service.store, 'cancel', lambda *a: (_ for _ in ()).throw(ForgeError('business refusal', code='busy')))
            with pytest.raises(ForgeError, match='business refusal'):
                service.cancel('wfixture', root, sid, tid, 'not-storage')
        for t in pipes:
            assert service.workers[t][1] == pipes[t]; os.fstat(pipes[t])
            assert service.store.turn(t)['stop_at'] is None and service.store.turn(t)['state'] == 'running'
        with monkeypatch.context() as m:
            m.setattr(sqlite3, 'connect', lambda *a, **k: (_ for _ in ()).throw(sqlite3.OperationalError('injected database offline')))
            with pytest.raises(ForgeError, match='does not belong'):
                service.cancel('wfixture', root, wrong, tid, 'bad-offline')
            assert service.workers[tid][1] == pipes[tid]
            with pytest.raises(StorageUnavailable): service.cancel('wfixture', root, sid, tid, 'good-offline')
        assert service.workers[tid][1] == -1
        assert wait_turn(service, tid)['state'] == 'cancelled'
        assert service.store.turn(other_tid)['state'] == 'running'
        assert service.workers[other_tid][1] == pipes[other_tid]
        service.cancel('other', other, other_sid, other_tid, 'stop-other')
        assert wait_turn(service, other_tid)['cleanup'] == 'complete'
    finally: service.close()
