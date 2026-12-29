"""Trusted Pipeline Worker selection and its bounded local launch handoff.

Business requests contain only a reference. Binding data comes from the host's
PipelineExecutionEnvironment, travels on an inherited sealed FD, and reuses the
original native deployment registry, Ray connection and physical authorities.
"""
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
import ctypes
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import uuid

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from .native_deployment import NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments
from .remote_session import RemoteHostRef

_SCHEMA = 'demiflow.pipeline-worker-admission.v1'
_PEER_SCHEMA = 'demiflow.pipeline-worker-admission.v2'
_MAX_BYTES = 256 * 1024
_MAX_DEPLOYMENTS = 32
_BINDINGS = ContextVar('demiflow_pipeline_worker_binding', default=None)
# Linux UAPI; supported Python builds may omit the constants and os wrapper.
_ADD_SEALS = getattr(fcntl, 'F_ADD_SEALS', 1033)
_GET_SEALS = getattr(fcntl, 'F_GET_SEALS', 1034)
_SEALS = 0x0008 | 0x0004 | 0x0002 | 0x0001


def _admission_memfd():
    create = getattr(os, 'memfd_create', None)
    if create is not None:
        return create('demiflow-worker-admission', 0x0001 | 0x0002)
    library = ctypes.CDLL(None, use_errno=True)
    create = getattr(library, 'memfd_create', None)
    if create is None:
        raise OSError(errno.ENOSYS, 'Host cannot provide sealed Worker admission')
    create.argtypes, create.restype = (ctypes.c_char_p, ctypes.c_uint), ctypes.c_int
    descriptor = create(b'demiflow-worker-admission', 0x0001 | 0x0002)
    if descriptor < 0:
        raise OSError(ctypes.get_errno(), 'Cannot create sealed Worker admission')
    return descriptor


@dataclass(frozen=True)
class PipelineWorkerDeployment:
    """A host-installed versioned Worker binding, never a business declaration.

    ``reference`` and ``version`` name the exact installed configuration. Native
    hosts reuse their original authenticated deployment. Ray Core has only a
    namespace for an existing cluster; local uses the original local provider.
    No capacity or SSH secret value is manufactured by this binding.
    """
    reference: str
    version: str
    provider: str
    namespace: str = ''
    native: NativeWorkerDeployment | None = None
    # Installation opts the listed hosts into one isolated network allowing
    # bidirectional ephemeral ports. Absent on legacy and local deployments.
    peer_control_network: tuple[str, tuple[tuple[str, str], ...]] | None = None

    def __post_init__(self):
        identifier(self.reference)
        identifier(self.version)
        if self.provider not in ('local', 'native_remote', 'ray_core'):
            raise ValueError('Unsupported installed Worker provider')
        if (type(self.namespace) is not str or len(self.namespace.encode()) > 256
                or self.namespace != self.namespace.strip() or '\x00' in self.namespace):
            raise ValueError('Invalid installed Ray Core namespace')
        if self.provider == 'native_remote':
            if type(self.native) is not NativeWorkerDeployment or self.native.reference != self.reference:
                raise ValueError('Native Worker binding differs from original deployment')
        elif self.native is not None:
            raise ValueError('Only native Workers accept a native deployment')
        if self.provider != 'ray_core' and self.namespace:
            raise ValueError('Only Ray Core Workers accept a connection namespace')
        network = self.peer_control_network
        if network is not None:
            if (self.provider == 'local' or type(network) is not tuple or len(network) != 2
                    or type(network[1]) is not tuple or not 2 <= len(network[1]) <= 64):
                raise ValueError('Invalid installed peer control network')
            domain, entries = network
            identifier(domain)
            from ..contracts.transport import valid_peer_ipv4
            for entry in entries:
                if type(entry) is not tuple or len(entry) != 2 or any(type(s) is not str for s in entry):
                    raise ValueError('Invalid installed peer control host')
                identifier(entry[0])
                if not valid_peer_ipv4(entry[1]):
                    raise ValueError('Peer control requires a specific remote IPv4 address')
            if len(dict(entries)) != len(entries) or len({ip for _, ip in entries}) != len(entries):
                raise ValueError('Repeated peer control host or address')
        document(self.to_dict(), _MAX_BYTES)

    def to_dict(self):
        """Project host connection references only; no credential values or grants."""
        native = None
        if self.native is not None:
            native = dict(reference=self.native.reference, shared_root=str(self.native.shared_root),
                bindings_root=str(self.native.bindings_root), hosts=[
                    dict(reference=asdict(host.reference), python=host.python) for host in self.native.hosts])
        result = dict(reference=self.reference, version=self.version, provider=self.provider,
                      namespace=self.namespace, native=native)
        if self.peer_control_network is not None:
            domain, entries = self.peer_control_network
            result['peer_control_network'] = dict(domain=domain, hosts=[list(pair) for pair in entries])
        return result

    @classmethod
    def from_dict(cls, value):
        """Decode only a trusted host configuration or the sealed inherited FD."""
        document(value, _MAX_BYTES)
        fields = {'reference', 'version', 'provider', 'namespace', 'native'}
        if type(value) is not dict or set(value) not in (fields, fields | {'peer_control_network'}):
            raise ValueError('Invalid installed Worker binding fields')
        values = dict(value)
        if 'peer_control_network' in values:
            network = values['peer_control_network']
            if (type(network) is not dict or set(network) != {'domain', 'hosts'}
                    or type(network['hosts']) is not list or not 2 <= len(network['hosts']) <= 64
                    or any(type(pair) is not list or len(pair) != 2 for pair in network['hosts'])):
                raise ValueError('Invalid peer control installation fields')
            values['peer_control_network'] = network['domain'], tuple(map(tuple, network['hosts']))
        native = values['native']
        if native is not None:
            if (type(native) is not dict or set(native) != {'reference', 'shared_root', 'bindings_root', 'hosts'}
                    or type(native['hosts']) is not list or not 1 <= len(native['hosts']) <= 64):
                raise ValueError('Invalid installed native Worker configuration')
            hosts = []
            for row in native['hosts']:
                if type(row) is not dict or set(row) != {'reference', 'python'} or type(row['reference']) is not dict:
                    raise ValueError('Invalid installed native host')
                hosts.append(NativeWorkerHost(RemoteHostRef(**row['reference']), row['python']))
            values['native'] = NativeWorkerDeployment(native['reference'], Path(native['shared_root']),
                Path(native['bindings_root']), tuple(hosts))
        return cls(**values)

    @property
    def digest(self):
        """The exact reference, version and immutable host configuration identity."""
        return identity(self.to_dict())


_LOCAL = PipelineWorkerDeployment('local-default-v1', 'v1', 'local')


def select_pipeline_worker(environment, execution=None):
    """Resolve only host-installed configuration before environment setup or launch."""
    cfg = execution if execution is not None else getattr(environment, 'execution', None)
    cfg = ExecutionConfig() if cfg is None else cfg
    if type(cfg) is not ExecutionConfig:
        raise TypeError('Pipeline execution must be an ExecutionConfig')
    installed = getattr(environment, 'worker_deployments', ())
    if (type(installed) is not tuple or len(installed) > _MAX_DEPLOYMENTS
            or any(type(item) is not PipelineWorkerDeployment for item in installed)
            or len({item.reference for item in installed}) != len(installed)):
        raise ValueError('Invalid trusted Pipeline Worker deployments')
    document([item.to_dict() for item in installed], _MAX_BYTES)
    reference = cfg.worker_host_ref or getattr(environment, 'default_worker_host_ref', None)
    if reference is None:
        return _LOCAL, cfg
    selected = next((item for item in installed if item.reference == reference), None)
    if selected is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Worker deployment is not installed in the submitting host')
    return selected, replace(cfg, worker_host_ref=reference)


def validate_pipeline_affinity(definition, binding):
    """Apply the original native business constraint to workers, not submission."""
    expected = definition.execution.backend_affinity
    actual = {'local': 'local', 'ray_core': 'ray', 'native_remote': 'native_remote'}[binding.provider]
    if expected and expected != actual:
        raise ValueError('Pipeline native affinity conflicts with its Worker deployment')


@contextmanager
def pipeline_worker_binding(binding):
    """Bind a trusted selected deployment for one Driver; do not allocate workers."""
    if type(binding) is not PipelineWorkerDeployment:
        raise TypeError('A Pipeline Worker binding must be host-installed')
    token = _BINDINGS.set(binding)
    try:
        with native_worker_deployments((binding.native,) if binding.native is not None else ()):
            yield binding
    finally:
        _BINDINGS.reset(token)


def resolve_pipeline_worker(reference):
    """Resolve an exact reference already admitted in this Driver host scope."""
    binding = _BINDINGS.get()
    if binding is not None and reference == binding.reference:
        return binding
    if reference is None and (binding is None or binding == _LOCAL):
        return _LOCAL
    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Worker reference has no admitted Driver binding')


def resolve_run_worker(reference):
    """Return the original installed object, preserving version and namespace."""
    binding = _BINDINGS.get()
    if binding is not None and binding.reference == reference:
        return binding
    if reference is None:
        return resolve_pipeline_worker(None)
    identifier(reference)
    from .native_deployment import resolve_native_deployment
    return resolve_native_deployment(reference)


class _AdmittedWorkerHost:
    def __init__(self, execution_binding, deployment_ref, provider_hint):
        if provider_hint not in (None, 'local', 'ray_core', 'native_remote'):
            raise DataflowError('INVALID_CONTRACT', 'Unsupported Worker host intent')
        self.execution_binding, self.deployment_ref = execution_binding, deployment_ref
        self.provider_hint = provider_hint
        self._entered = False
        self._connection_scope = None
        self.reference = None

    def __enter__(self):
        from demiflow.execution.contracts.dataflow import WorkerHostRef
        from .ray_connection import connect_ray_core, observe_ray_connection
        if self._entered:
            raise DataflowError('FENCED', 'Original Worker host context cannot be entered twice')
        self._entered = True
        if self.deployment_ref is None and self.provider_hint == 'ray_core':
            control = observe_ray_connection()
            provider = 'ray_core'
        else:
            deployment = resolve_run_worker(self.deployment_ref)
            provider = ('native_remote' if type(deployment) is NativeWorkerDeployment else deployment.provider)
            if self.provider_hint is not None and self.provider_hint != provider:
                raise DataflowError('FENCED', 'Worker intent differs from the installed deployment')
            control = deployment
            if provider == 'ray_core':
                self._connection_scope = connect_ray_core(namespace=deployment.namespace, deployment=deployment)
                control = self._connection_scope.__enter__()
        self.reference = WorkerHostRef(provider, self.deployment_ref, self.execution_binding, control)
        return self.reference

    def __exit__(self, exc_type, exc, traceback):
        if self._connection_scope is not None:
            return self._connection_scope.__exit__(exc_type, exc, traceback)
        return False


def admitted_worker_host(*, execution_binding, deployment_ref, provider_hint=None):
    """Return the original explicit host owner; GC never retires its Core job.

    01 holds this context separately through quarantine and unknown cleanup.
    Only after physical owners and material GC settle does 01 call normal exit.
    """
    return _AdmittedWorkerHost(execution_binding, deployment_ref, provider_hint)


def admitted_pipeline_worker(request):
    """Check the exact requested host; old worker intent is checked only here."""
    legacy = request._legacy_worker_backend
    binding = ((_BINDINGS.get() or _LOCAL) if legacy is not None
               else resolve_pipeline_worker(request.worker_host_ref))
    if legacy is not None and binding.provider != {'local': 'local', 'ray': 'ray_core'}[legacy]:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Legacy Driver worker intent lacks its original admitted host')
    return binding


@contextmanager
def driver_worker_scope(request):
    """Check the admitted reference and connect only its selected physical carrier."""
    binding = admitted_pipeline_worker(request)
    with ExitStack() as stack:
        if binding.provider == 'ray_core':
            from .ray_connection import connect_ray_core
            stack.enter_context(connect_ray_core(namespace=binding.namespace))
        yield binding


def pipeline_run_directory(binding):
    """Choose a run location within the existing native shared root when required."""
    return (binding.native.shared_root / 'pipeline-runs' / uuid.uuid4().hex
            if binding.native is not None else None)


@contextmanager
def worker_admission_fd(request, binding):
    """Create, seal and own the one inherited launch FD; never publish credentials."""
    schema = _PEER_SCHEMA if binding.peer_control_network is not None else _SCHEMA
    raw = document(dict(schema=schema, request_digest=hashlib.sha256(document(request, 65536)).hexdigest(),
                        binding=binding.to_dict(), binding_digest=binding.digest), _MAX_BYTES)
    descriptor = _admission_memfd()
    try:
        with os.fdopen(os.dup(descriptor), 'wb') as stream:
            stream.write(raw)
            stream.flush()
        os.lseek(descriptor, 0, os.SEEK_SET)
        fcntl.fcntl(descriptor, _ADD_SEALS, _SEALS)
        yield descriptor
    finally:
        os.close(descriptor)


@contextmanager
def inherited_worker_admission(descriptor, request_value):
    """Consume only the sealed inherited FD bound to these exact request bytes."""
    if descriptor is None:
        yield
        return
    try:
        if type(descriptor) is not int or descriptor < 3:
            raise ValueError('Invalid inherited Worker admission descriptor')
        if fcntl.fcntl(descriptor, _GET_SEALS) & _SEALS != _SEALS:
            raise ValueError('Worker admission must be sealed by the submitting host')
        if os.fstat(descriptor).st_size > _MAX_BYTES:
            raise ValueError('Worker admission exceeds its bound')
        with os.fdopen(os.dup(descriptor), 'rb') as stream:
            raw = stream.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            raise ValueError('Worker admission exceeds its bound')
        value = json.loads(raw)
        document(value, _MAX_BYTES)
        if (type(value) is not dict or set(value) != {'schema', 'request_digest', 'binding', 'binding_digest'}
                or value['schema'] not in (_SCHEMA, _PEER_SCHEMA)
                or value['request_digest'] != hashlib.sha256(document(request_value, 65536)).hexdigest()):
            raise ValueError('Worker admission does not match this Driver request')
        binding = PipelineWorkerDeployment.from_dict(value['binding'])
        if (value['schema'] == _PEER_SCHEMA) != (binding.peer_control_network is not None):
            raise ValueError('Worker network authorization differs from admission version')
        if binding.digest != value['binding_digest']:
            raise ValueError('Worker admission configuration identity differs')
    finally:
        if type(descriptor) is int and descriptor >= 3:
            os.close(descriptor)
    with pipeline_worker_binding(binding):
        yield
