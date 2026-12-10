"""Trusted deployment resolution for the native Worker carrier."""
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
import os
from pathlib import Path
import secrets
import tempfile
import time

from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity as digest_identity
from demiflow.execution.hosts.remote_session import (
    CHALLENGE_MEDIA_TYPE, HostRunIdentity, RemoteHostRef, open_host_session,
)


_DEPLOYMENTS = ContextVar('demiflow_native_worker_deployments', default=None)
_ENTRY = 'demiflow.execution.hosts.worker_bootstrap'


@dataclass(frozen=True)
class NativeWorkerHost:
    reference: RemoteHostRef
    python: str

    def __post_init__(self):
        if (not isinstance(self.reference, RemoteHostRef) or type(self.python) is not str
                or not Path(self.python).is_absolute() or len(self.python) > 1024):
            raise ValueError('Native Worker host requires a fixed interpreter and trusted host reference')


@dataclass(frozen=True)
class NativeWorkerDeployment:
    reference: str
    shared_root: Path
    bindings_root: Path
    hosts: tuple[NativeWorkerHost, ...]

    def __post_init__(self):
        identifier(self.reference)
        for name in ('shared_root', 'bindings_root'):
            path = Path(getattr(self, name))
            if not path.is_absolute() or '..' in path.parts:
                raise ValueError('Native Worker deployment roots must be absolute')
            object.__setattr__(self, name, path)
        if (type(self.hosts) is not tuple or not 1 <= len(self.hosts) <= 64
                or any(not isinstance(host, NativeWorkerHost) or host.reference.deployment_id != self.reference
                       for host in self.hosts)
                or len({host.reference.host_id for host in self.hosts}) != len(self.hosts)):
            raise ValueError('Native Worker deployment requires distinct admitted hosts')

    def _origin_name(self, host_id):
        return 'native-host-origin-' + digest_identity([self.reference, host_id])

    def _bind_run(self, run, identity, store_id):
        from demiflow.execution.storage.objects import _no_symlink

        if not run.directory.is_relative_to(self.shared_root):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'native Worker run directory is outside the shared deployment root')
        _no_symlink(self.bindings_root)
        relative = run.directory.relative_to(self.shared_root).as_posix()
        binding = {'run': asdict(identity), 'relative_run': relative, 'store_id': store_id}
        if run._native_host_admission == 'journal-origin-v1':
            binding['unstarted_hosts'] = sorted(host.reference.host_id for host in self.hosts
                if run.journal.source_binding(self._origin_name(host.reference.host_id)) is None)
        raw = document(binding, 8192)
        target = self.bindings_root / (identity.run_id + '.json')
        with tempfile.NamedTemporaryFile(dir=self.bindings_root, prefix='.run-', delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
                temporary.replace(target)
                directory = os.open(self.bindings_root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            finally:
                temporary.unlink(missing_ok=True)
        run._unstarted_native_hosts = frozenset(binding.get('unstarted_hosts', ()))

    def authorize_host_launch(self, run, host_id, *, store_id):
        if host_id not in run._unstarted_native_hosts:
            return
        name = self._origin_name(host_id)
        # Record the original host before revoking admission without an old
        # controller. The remote knows it can receive a launch only afterwards.
        if run.journal.source_binding(name) is None:
            run.journal.bind_source(run.fence, name, {'schema': 'demiflow.native-host-origin.v1',
                'deployment': self.reference, 'host_id': host_id, 'first_attempt': run.attempt})
        self._bind_run(run, HostRunIdentity(run.ref.run_id, run.attempt, run.fence), store_id)

    def open_run(self, run, *, store, policy, bounds, deadline):
        from demiflow.resources.capacity import _check_deadline
        _check_deadline(deadline, required=True)
        identity = HostRunIdentity(run.ref.run_id, run.attempt, run.fence)
        self._bind_run(run, identity, store.store_id)
        sessions, host_specs, worker_argv = {}, [], {}
        stop = deadline
        with ExitStack() as pending:
            for host in self.hosts:
                run.check_stop()
                session = pending.enter_context(open_host_session(host.reference, identity, deadline=stop))
                challenge = secrets.token_bytes(32)
                reference = store.put(iter((challenge,)), max_bytes=len(challenge), media_type=CHALLENGE_MEDIA_TYPE)
                proof = session.probe_artifact(reference, challenge, deadline=stop)
                observed = session.describe_host(deadline=stop)
                host_id = proof.host_id
                if not observed['data_ipv4']:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'native Worker host lacks a verified peer address')
                host_specs.append(HostDescriptor(
                    host_id=host_id, provider='native_remote', runtime_revision=session.observation.runtime_revision,
                    store_domains=(proof.store_id,), logical_resources={'cpu_millis': observed['cpu_millis'],
                                                                       'memory_bytes': observed['memory_bytes']},
                    isolation_capabilities=('cpu-map', 'stream'),
                ))
                sessions[host_id] = session
                worker_argv[host_id] = (host.python, '-B', '-m', _ENTRY)
            pending.pop_all()
        return sessions, tuple(host_specs), worker_argv

    def open_original_host(self, binding, *, deadline):
        host = next((entry for entry in self.hosts if entry.reference.host_id == binding['host_id']), None)
        if host is None or binding['deployment'] != self.reference:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'original native Worker deployment or host is unavailable')
        original = replace(host.reference, boot_id=binding['host_boot'])
        identity = HostRunIdentity(binding['run_id'], binding['attempt'], binding['fence'])
        return open_host_session(original, identity, deadline=deadline)


@contextmanager
def native_worker_deployments(deployments):
    """Bind trusted platform-supplied deployment references for this driver."""
    deployments = tuple(deployments)
    values = {item.reference: item for item in deployments}
    if len(values) != len(deployments):
        raise ValueError('Duplicate native Worker deployment reference')
    token = _DEPLOYMENTS.set(values)
    try:
        yield
    finally:
        _DEPLOYMENTS.reset(token)


def resolve_native_deployment(reference):
    values = _DEPLOYMENTS.get()
    if values is None or reference not in values:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Worker deployment is unavailable: ' + reference)
    return values[reference]
