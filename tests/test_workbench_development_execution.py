"""Development execution: launch admission, honest execution facts and the trusted_local exec boundary.

v1.13 launches third-party agents only through `forge.runtime.session` (one dedicated
subreaper per session); Workbench derives its execution facts and start admission from
the sandbox backend's own readiness (`conversations.policy`).
"""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import pytest

from demiflow.forge.runtime.agents import (
    AgentAdapter,
    AgentCapabilities,
    AgentLaunchSpec,
    AgentSessionDriver,
    AgentSettings,
    AgentTurnOutput,
    registry as agents_registry,
)
from demiflow.forge.runtime.sandbox import sandbox as linux_sandbox
from demiflow.forge.runtime.session import SessionOptions, open_session
from demiflow.forge.runtime.session.subreaper import SubreaperSupervisor
from demiflow.forge.schema import ForgeError
from demiflow.resources.process_observation import UNIT_ENV, unit_stopped
from demiflow.forge.development import build_session_reviewer, execution_facts
from demiflow.workbench.conversations.policy import Deployment
from demiflow.workbench.conversations.service import Service


class _Driver(AgentSessionDriver):
    """Binds without speaking to the process, so a test reads the agent's own stdio."""

    session_id = 'fixture-session'

    def start_or_resume(self, *, saved_session_id=None):
        return self.session_id

    def send_turn(self, prompt, *, deadline=None, check_cancel=None):
        raise AssertionError('No turn is sent here')


class _Adapter(AgentAdapter):
    """Records every hook; without a command, preparation must never be reached."""

    name = 'execution_fixture'
    capabilities = AgentCapabilities()
    settings = AgentSettings(label='Execution fixture', efforts=())

    def __init__(self, command=None, env=None, trace=None):
        self.command, self.env, self.trace = command, {} if env is None else env, trace
        self.calls, self.configs, self.processes = [], [], []

    def validate_installation(self, config):
        self.calls.append('validate')
        return {}

    def prepare_launch(self, config, *, home, cwd, role='developer', project_python=None,
                       shim_bin=None, model_boundary=None, proxy_environment=None):
        self.calls.append('prepare')
        if self.command is None:
            self.trace.write_text('must not happen')  # as a profile or credential copy would
            raise AssertionError('Unavailable execution prepared a provider')
        self.configs.append(dict(config))
        return AgentLaunchSpec(agent_name=self.name, command=self.command, env=self.env,
                               cwd=Path(cwd), private_home=Path(home))

    def create_driver(self, process, launch_spec, config, *, saved_session_id=None,
                      on_event=None, on_approval=None):
        self.calls.append('driver')
        self.processes.append(process)
        return _Driver()


def _register(monkeypatch, adapter):
    monkeypatch.setitem(agents_registry._ADAPTERS, adapter.name, adapter)
    return adapter


def _forbid_spawn(monkeypatch):
    spawned = []

    def spawn(*args, **kwargs):
        spawned.append(args)
        raise AssertionError('Unavailable execution spawned a process')

    monkeypatch.setattr(subprocess, 'Popen', spawn)
    monkeypatch.setattr(SubreaperSupervisor, '__init__', spawn)
    return spawned


def _record_launches(monkeypatch):
    """Each dedicated session subreaper started, and each spawn it is asked for."""
    subreapers, spawns = [], []
    real_init, real_spawn = SubreaperSupervisor.__init__, SubreaperSupervisor.spawn

    def init(self, **kwargs):
        real_init(self, **kwargs)
        subreapers.append(self.subreaper_pid)

    def spawn(self, command, **kwargs):
        spawns.append((list(command), kwargs['mode']))
        return real_spawn(self, command, **kwargs)

    monkeypatch.setattr(SubreaperSupervisor, '__init__', init)
    monkeypatch.setattr(SubreaperSupervisor, 'spawn', spawn)
    return subreapers, spawns


def _sandbox_readiness(monkeypatch, *, available):
    """Stand in for the selected backend's own probe, the only source of restricted facts."""
    readiness = dict(available=available, reason='' if available else 'fixture sandbox unavailable',
                     backend='fixture-backend', implementation='fixture-implementation',
                     identity_model='fixture-identity')
    monkeypatch.setenv('DEMIFLOW_SANDBOX_BACKEND', 'linux_landlock')  # the same backend on every host OS
    monkeypatch.setattr(linux_sandbox, 'backend_readiness', lambda: dict(readiness))
    return readiness


def _restricted_deployment(tmp_path, provider):
    root = tmp_path / 'project'
    root.mkdir()
    return root, dict(
        format='demiflow_development_deployment_v1',
        mode='restricted',
        direct_model=True,  # an explicit endpoint: the model channel is not under test
        state_root=str(tmp_path / 'state'),
        projects={'wfixture': dict(root=str(root), kind='platform', phase='implementation',
                                   writes=['code.py'], watch=['code.py'], sources=[], non_goals=[],
                                   authorization='Explicit fixture grant')},
        providers={provider: dict(executable=sys.executable, version='fixture', model='fixture',
                                  base_url='http://127.0.0.1:9/v1')},
        host_budget=dict(memory_bytes=8 * 1024**3, run_memory_bytes=0, other_memory_bytes=1024**3,
                         disk_bytes=4 * 1024**3, run_disk_bytes=0, other_disk_bytes=256 * 1024**2,
                         device_path=str(tmp_path)),
    )


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    return True


def _unit(tmp_path):
    """A turn's unit lease, held as Service._dispatch_turn holds it."""
    path = tmp_path / 'turn.unit'
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    fcntl.flock(fd, fcntl.LOCK_SH)
    info = os.fstat(fd)
    return path, fd, dict(device=info.st_dev, inode=info.st_ino)


def _holds(pid, identity):
    for entry in Path(f'/proc/{pid}/fd').iterdir():
        try:
            info = entry.stat()
        except FileNotFoundError:
            continue
        if dict(device=info.st_dev, inode=info.st_ino) == identity:
            return True
    return False


@pytest.mark.parametrize('mode', ['unknown', None, {}, True])
def test_unavailable_mode_rejects_before_adapter_preparation_or_spawn(tmp_path, monkeypatch, mode):
    root, state = tmp_path / 'project', tmp_path / 'state'
    root.mkdir()
    state.mkdir()
    adapter = _register(monkeypatch, _Adapter(trace=state / 'credential-copy'))
    spawned = _forbid_spawn(monkeypatch)
    monkeypatch.setattr(tempfile, 'tempdir', str(state))  # where session scratch would be created
    with pytest.raises(ValueError, match='Unsupported session mode') as rejected:
        open_session(SessionOptions(
            project_root=root, mode=mode, agent=adapter.name,
            agent_config={'qualified': True, 'sandbox': 'restricted', '_session_home': str(state / 'home')}))
    assert rejected.value.cleanup == 'complete'
    assert adapter.calls == [] and spawned == []
    assert list(state.iterdir()) == [] and list(root.iterdir()) == []


def test_restricted_without_ready_sandbox_fails_closed_before_spawn(tmp_path, monkeypatch):
    # Workbench admission refuses before any lease or launch (the session primitive refuses too, below).
    adapter = _register(monkeypatch, _Adapter(trace=tmp_path / 'credential-copy'))
    _sandbox_readiness(monkeypatch, available=False)
    spawned = _forbid_spawn(monkeypatch)
    root, value = _restricted_deployment(tmp_path, adapter.name)
    config = tmp_path / 'deployment.json'
    config.write_text(json.dumps(value))
    service = Service(config)
    try:
        caps = service.capabilities('wfixture', root)
        assert caps['start'] is False and caps['reason'] == 'fixture sandbox unavailable'
        session = service.create('wfixture', root, 'create-1', adapter.name)
        assert service.prewarm('wfixture', root) == {'status': 'unavailable'}
        with pytest.raises(ValueError, match='unavailable'):
            service.start('wfixture', root, session['id'], 'send-1', 0, 'A small task')
        assert service.store.show('wfixture', session['id'])['turn'] is None
    finally:
        service.close()
    assert spawned == [] and not {'prepare', 'driver'} & set(adapter.calls)
    assert not (tmp_path / 'credential-copy').exists()
    assert list((tmp_path / 'state').rglob('*.unit')) == []


def test_restricted_open_refuses_an_unready_sandbox_before_any_preparation(tmp_path, monkeypatch):
    root, state = tmp_path / 'project', tmp_path / 'state'
    root.mkdir()
    state.mkdir()
    adapter = _register(monkeypatch, _Adapter(trace=state / 'credential-copy'))
    _sandbox_readiness(monkeypatch, available=False)  # the backend selection the launch itself uses
    spawned = _forbid_spawn(monkeypatch)
    monkeypatch.setattr(tempfile, 'tempdir', str(state))  # where session scratch would be created
    with pytest.raises(ForgeError, match='fixture sandbox unavailable') as refused:
        open_session(SessionOptions(project_root=root, mode='restricted', agent=adapter.name,
                                    agent_config={'_session_home': str(state / 'home')}))
    assert refused.value.cleanup == 'complete'
    assert adapter.calls == [] and spawned == []
    assert list(state.iterdir()) == [] and list(root.iterdir()) == []


def test_restricted_projection_follows_sandbox_readiness_not_caller_claims(tmp_path, monkeypatch):
    readiness = _sandbox_readiness(monkeypatch, available=False)
    facts = execution_facts('restricted')
    assert facts == dict(available=False, filesystem_enforcement='unverified', anti_tamper=False,
                         reason='fixture sandbox unavailable', backend='fixture-backend',
                         implementation='fixture-implementation', host_identity='fixture-identity')
    facts.update(available=True, anti_tamper=True, filesystem_enforcement='landlock_seccomp')
    assert execution_facts('restricted')['available'] is False  # each decision re-reads the backend

    adapter = _register(monkeypatch, _Adapter())
    root, value = _restricted_deployment(tmp_path, adapter.name)
    with pytest.raises(ValueError, match='deployment fields'):
        Deployment(dict(value, execution=dict(available=True, anti_tamper=True)))
    provider = value['providers'][adapter.name]
    with pytest.raises(ValueError, match='provider configuration'):
        Deployment(dict(value, providers={adapter.name: dict(provider, available=True)}))
    deployment = Deployment(value)
    caps = deployment.capabilities('wfixture', root)
    caps['start'] = caps['providers'][0]['available'] = True
    caps = deployment.capabilities('wfixture', root)
    assert caps['start'] is False and caps['providers'][0]['available'] is False
    assert (caps['filesystem_enforcement'], caps['reason']) == ('unverified', 'fixture sandbox unavailable')

    readiness.update(available=True, reason='')
    ready = execution_facts('restricted')
    assert ready['available'] is True and ready['anti_tamper'] is True
    assert ready['filesystem_enforcement'] == 'landlock_seccomp'
    caps = deployment.capabilities('wfixture', root)
    assert caps['start'] is True and caps['filesystem_enforcement'] == 'landlock_seccomp'

    trusted = execution_facts('trusted_local')
    assert trusted['available'] is True
    assert trusted['anti_tamper'] is False
    assert trusted['filesystem_enforcement'] == 'unsupported'


_CHILD = r"""
import json, os, sys
def identity(fd):
    try:
        info = os.fstat(fd)
    except OSError:
        return None
    return [info.st_dev, info.st_ino]
table = '/proc/self/fd' if os.path.isdir('/proc/self/fd') else '/dev/fd'
print(json.dumps(dict(descriptors=sorted(fd for fd in map(int, os.listdir(table)) if identity(fd) is not None),
    unrelated=identity(int(sys.argv[1])),
    inherited=[name for name in ('DEMIFLOW_EXECUTION_TEST_SECRET', 'DEMIFLOW_EXECUTION_UNIT_FD') if name in os.environ],
    explicit=os.environ['EXPLICIT'], pid=os.getpid(), session=os.getsid(0), parent=os.getppid(),
    input=sys.stdin.buffer.read().decode(), argument=sys.argv[2])))
sys.stderr.write('provider-stderr')
"""


def test_trusted_local_exec_preserves_stdio_and_inherits_nothing_else(tmp_path, monkeypatch):
    root = tmp_path / 'project'
    root.mkdir()
    source_env = {'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8', 'EXPLICIT': 'kept'}
    subreapers, _ = _record_launches(monkeypatch)
    with (tmp_path / 'unrelated').open('w+b') as unrelated:
        os.set_inheritable(unrelated.fileno(), True)
        unrelated_info = os.fstat(unrelated.fileno())
        monkeypatch.setenv('DEMIFLOW_EXECUTION_TEST_SECRET', 'not-inherited')
        monkeypatch.setenv(UNIT_ENV, str(unrelated.fileno()))  # as if the caller ran inside an execution unit
        adapter = _register(monkeypatch, _Adapter(
            command=[sys.executable, '-I', '-B', '-c', _CHILD, str(unrelated.fileno()), '; echo not-a-shell'],
            env=source_env))
        lease_path, lease, lease_identity = _unit(tmp_path)
        session = open_session(SessionOptions(project_root=root, mode='trusted_local', agent=adapter.name,
                                              agent_config={'model': 'fake'}), lease_fd=lease)
        os.close(lease)  # as a host that dies here: only the dedicated subreaper holds the lease now
        try:
            if Path('/proc/self/fd').is_dir():  # descriptor tables are observable here
                assert _holds(subreapers[0], lease_identity)
            assert not unit_stopped(lease_path, lease_identity)
            process, = adapter.processes
            stdout, stderr = process.communicate(b'provider-input', timeout=10)
        finally:
            cleanup = session.close()
    assert cleanup == 'complete'
    assert unit_stopped(lease_path, lease_identity)  # released by the subreaper's exit, after its tree
    assert process.returncode == 0, stderr.decode()
    assert adapter.configs == [{'model': 'fake'}]
    result = json.loads(stdout)
    # The session launch passes the agent no unit lease: stdio only, owned by its dedicated subreaper.
    assert result['descriptors'] == [0, 1, 2]
    assert result['unrelated'] != [unrelated_info.st_dev, unrelated_info.st_ino]
    assert result['inherited'] == []
    assert result['explicit'] == 'kept'
    assert result['session'] == result['pid'] == process.pid
    assert result['parent'] == subreapers[0] != os.getpid()
    assert result['input'] == 'provider-input'
    assert result['argument'] == '; echo not-a-shell'
    assert stderr == b'provider-stderr'
    assert source_env == {'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8', 'EXPLICIT': 'kept'}  # no UNIT_ENV either


def test_lease_is_released_only_after_the_tree_is_reaped_even_if_its_owner_vanishes(tmp_path):
    lease_path, lease, identity = _unit(tmp_path)
    supervisor = SubreaperSupervisor(lease_fd=lease)
    os.close(lease)
    tree = ('import subprocess,sys,time;child=subprocess.Popen([sys.executable,"-I","-B","-c",'
            '"import os,time;os.setsid();time.sleep(60)"]);print(child.pid,flush=True);time.sleep(60)')
    process = supervisor.spawn([sys.executable, '-I', '-B', '-c', tree], env={'PATH': '/usr/bin:/bin'},
                               cwd=tmp_path, mode='trusted_local')
    tree_pids = [process.pid, int(process.stdout.readline())]
    assert not unit_stopped(lease_path, identity)
    supervisor._sock.close()  # the owner vanishes: its subreaper sees EOF and reaps the whole tree
    deadline = time.monotonic() + 20
    while not unit_stopped(lease_path, identity):
        assert time.monotonic() < deadline
        time.sleep(.01)
    assert not any(_alive(pid) for pid in tree_pids)  # free only once nothing of the tree runs
    process.close_streams()
    supervisor.shutdown()


def test_invalid_lease_descriptor_is_refused_before_launch(tmp_path, monkeypatch):
    root = tmp_path / 'project'
    root.mkdir()
    adapter = _register(monkeypatch, _Adapter(trace=tmp_path / 'credential-copy'))
    spawned = _forbid_spawn(monkeypatch)
    with pytest.raises(ForgeError, match='lease descriptor') as refused:
        open_session(SessionOptions(project_root=root, mode='trusted_local', agent=adapter.name), lease_fd=2)
    assert refused.value.cleanup == 'complete' and adapter.calls == [] and spawned == []


def test_spawn_failure_has_no_retry_or_fallback(tmp_path, monkeypatch):
    root = tmp_path / 'project'
    root.mkdir()
    missing = str(tmp_path / 'missing-agent')
    adapter = _register(monkeypatch, _Adapter(command=[missing]))
    subreapers, spawns = _record_launches(monkeypatch)
    with pytest.raises(ForgeError, match='FileNotFoundError') as failed:
        open_session(SessionOptions(project_root=root, mode='trusted_local', agent=adapter.name))
    assert missing in str(failed.value) and failed.value.code == 'operation_failed'
    assert failed.value.cleanup == 'complete'
    assert adapter.calls == ['validate', 'prepare']
    assert spawns == [([missing], 'trusted_local')]  # one attempt: no retry, other mode, command or agent
    assert len(subreapers) == 1 and not _alive(subreapers[0])


class _ReviewAdapter(_Adapter):
    """Answers one review turn; while it runs, `during` inspects the session's processes."""

    def __init__(self, command, during):
        super().__init__(command=command)
        self.during = during

    def create_driver(self, process, launch_spec, config, *, saved_session_id=None,
                      on_event=None, on_approval=None):
        self.processes.append(process)
        during = self.during

        class Review(_Driver):
            def send_turn(self, prompt, *, deadline=None, check_cancel=None):
                during()
                return AgentTurnOutput(session_id=self.session_id, output_text='{"checks": [], "findings": [], "gaps": []}')

        return Review()


def test_independent_review_runs_inside_the_turn_unit_until_its_tree_is_reaped(tmp_path, monkeypatch):
    """As on main: the turn's unit is released only after its independent review stopped too."""
    root = tmp_path / 'project'
    root.mkdir()
    subreapers, _ = _record_launches(monkeypatch)
    lease_path, lease, lease_identity = _unit(tmp_path)
    held, observable = [], Path('/proc/self/fd').is_dir()  # descriptor tables are observable here
    adapter = _register(monkeypatch, _ReviewAdapter(
        command=[sys.executable, '-I', '-B', '-c', 'import time; time.sleep(60)'],
        during=lambda: held.append(_holds(subreapers[-1], lease_identity) if observable else True)))
    reviewer = build_session_reviewer(root, mode='trusted_local', agent=adapter.name, agent_config={'model': 'fake'})
    try:
        assert reviewer('Review the evidence', lease_fd=lease)['report'] == {'checks': [], 'findings': [], 'gaps': []}
        assert not unit_stopped(lease_path, lease_identity)  # the host still holds the turn
    finally:
        os.close(lease)
    assert held == [True]  # the review's subreaper held the turn's lease while it reviewed
    assert unit_stopped(lease_path, lease_identity)  # released once the review's tree was reaped
    assert len(subreapers) == 1 and not _alive(subreapers[0])
    process, = adapter.processes
    assert process.poll() is not None
