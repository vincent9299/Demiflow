"""Closed, passive host probes over the existing local/native/Ray carriers."""
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, replace
import hashlib
import time
import threading

from ..contracts.dataflow import ArtifactRef, Bounds, HostDescriptor
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document
from ..storage.lease import ObjectFileLease, ObjectLease, protocol_identity
from ..storage.objects import RunArtifactStore


@dataclass(frozen=True, eq=False)
class _OriginalCollectorProbe:
    """Current-process observer only; never an executable host or wire value."""
    descriptor: HostDescriptor
    binding: object

    @property
    def host_id(self):
        return self.descriptor.host_id

    @property
    def provider(self):
        return self.descriptor.provider

    @property
    def store_domains(self):
        return self.descriptor.store_domains


@dataclass(frozen=True, eq=False)
class _OriginalDriverProbe:
    """An actual current Driver observer, without worker or reclamation rights."""
    actual_provider: object
    provider: str
    host_id: str
    origin: tuple
    store_id: str


def _check_driver_probe(host, store, *, deadline):
    from .store_capabilities import _driver_provider_identity, collector_host_id
    if (host.store_id != store.store_id
            or _driver_provider_identity(host.actual_provider, deadline=deadline)
            != (host.provider, host.host_id, host.origin)):
        raise DataflowError('FENCED', 'Publication observer lost its original Driver identity')
    if store.reclamation_binding is not None:
        binding = store.reclamation_binding
        if (binding['root_identity']['provider_id'] != host.provider
                or collector_host_id(binding, deadline=deadline) != host.host_id):
            raise DataflowError('FENCED', 'Publication observer differs from its original collector binding')
    return host.host_id


def _check_collector_probe(host, store, *, deadline):
    from .store_capabilities import collector_host_id
    from ..storage.lease import validate_reclamation_binding
    descriptor = host.descriptor
    if (type(descriptor) is not HostDescriptor or descriptor.logical_resources
            or descriptor.isolation_capabilities or descriptor.store_domains != (store.store_id,)):
        raise DataflowError('FENCED', 'Collector observation cannot carry execution capacity')
    binding = validate_reclamation_binding(host.binding, store_id=store.store_id)
    if (binding is None or binding != store.reclamation_binding
            or binding['root_identity']['provider_id'] != descriptor.provider
            or collector_host_id(binding, deadline=deadline) != descriptor.host_id):
        raise DataflowError('FENCED', 'Collector observation differs from the actual original participant')
    return descriptor.host_id


def remaining(deadline):
    value = int((deadline - time.monotonic()) * 1000)
    if value <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Host proof exhausted its original preparation deadline')
    return value


def execute_probe(request, *, root, store_id, host_id, deadline, limits=None):
    """Run one data-only platform operation and return only after its FDs close."""
    from ..contracts.dataflow_codec import decode_wire_document
    if type(request) is not dict or set(request) != {'kind', 'bounds', 'payload'}:
        raise DataflowError('INVALID_CONTRACT', 'Host probe has an unknown request shape')
    bounds = Bounds(**request['bounds'])
    if limits is not None:
        # The authenticated controller already owns a finite platform window.
        # A driver's larger business bounds cannot enlarge that allocation.
        bounds = replace(bounds,
            max_resident_bytes=min(bounds.max_resident_bytes, limits.max_resident_bytes),
            max_control_bytes=min(bounds.max_control_bytes, limits.max_control_bytes),
            max_open_files=min(bounds.max_open_files, limits.max_open_files))
    from ..contracts.control_memory import json_memory
    retained = json_memory(request, maximum=bounds.max_resident_bytes)
    # Original request and immutable SourceSnapshot reconstruction can coexist
    # with manifest/cache metadata. Reserve both bounded trees first.
    if 2 * retained >= bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Host probe has no original metadata workspace')
    bounds = replace(bounds, max_resident_bytes=bounds.max_resident_bytes - 2 * retained)
    remaining(deadline)
    with closing(RunArtifactStore(root=root, store_id=store_id, journal=None, bounds=bounds, readonly=True)) as store:
        try:
            kind, payload = request['kind'], request['payload']
            if kind == 'runtime':
                if type(payload) is not dict or payload:
                    raise DataflowError('INVALID_CONTRACT', 'Runtime probe accepts no claimed revision')
                from ..seal.program_identity import platform_identity
                result = dict(runtime_revision=platform_identity())
            elif kind == 'browser_network':
                if type(payload) is not dict or payload:
                    raise DataflowError('INVALID_CONTRACT', 'Browser probe accepts no claimed capability')
                from .browser_capability import probe_browser_network
                result = dict(browser_network=probe_browser_network(store=store, bounds=bounds, deadline=deadline))
            elif kind == 'shared_memory':
                if type(payload) is not dict or payload:
                    raise DataflowError('INVALID_CONTRACT', 'Host shared-memory probe accepts no declarations')
                from .shared_capability import probe_shared_memory
                result = dict(shared_memory=probe_shared_memory(store=store, bounds=bounds, deadline=deadline))
            elif kind == 'source':
                from ..sources.access import probe_source_access
                snapshot = decode_wire_document(payload, type_name='SourceSnapshot', bounds=bounds)
                result = probe_source_access(snapshot, store=store, bounds=bounds, deadline=deadline)
            elif kind == 'read':
                ref = ArtifactRef(**payload)
                if ref.size_bytes > min(256, bounds.max_control_bytes):
                    raise DataflowError('INVALID_CONTRACT', 'Host read challenge exceeds original bound')
                raw = b''.join(store.read(ref, max_bytes=256))
                result = dict(digest=hashlib.sha256(raw).hexdigest())
            elif kind == 'host_write':
                from ..storage.staging import execute_host_write_probe
                result = execute_host_write_probe(store, payload, host_id=host_id, deadline=deadline)
            elif kind == 'external_read':
                from demiflow.objects import LocalObjectStore, ObjectRef, inspect_local_content
                from .store_capabilities import external_content_namespace
                if (type(payload) is not dict or set(payload) != {'provider', 'store_identity', 'challenge_ref'}
                        or payload['provider'] != 'local_sha256_v1' or type(payload['challenge_ref']) is not dict
                        or set(payload['challenge_ref']) != {'uri', 'sha256'}):
                    raise DataflowError('INVALID_CONTRACT', 'External host probe has no closed original challenge')
                with store.file_slots(6):
                    namespace = external_content_namespace(payload['store_identity'], deadline=deadline)
                    original = payload['store_identity']
                    external = LocalObjectStore(original['directory'], read_domain=original['read_domain'],
                        domain_id=original['domain_id'], store_id=original['store_id'])
                    if LocalObjectStore.recovery_identity(external) != original:
                        raise DataflowError('FENCED', 'External probe cannot relocate its sealed root')
                    try:
                        challenge = ObjectRef(**payload['challenge_ref'])
                        observed = inspect_local_content(external, challenge, expected_size=32,
                                                         check_stop=lambda: remaining(deadline))
                    except (TypeError, ValueError) as error:
                        raise DataflowError('CORRUPT_ARTIFACT', 'External challenge failed actual full inspection') from error
                    if (observed['size_bytes'] != 32
                            or external_content_namespace(original, deadline=deadline) != namespace):
                        raise DataflowError('FENCED', 'External challenge root changed during inspection')
                result = dict(namespace_digest=namespace, challenge_digest=challenge.sha256)
            elif kind == 'lock':
                if type(payload) is not dict or set(payload) != {'artifact', 'exclusive', 'root_v2', 'object_version'}:
                    raise DataflowError('INVALID_CONTRACT', 'Host lock probe shape differs')
                ref = ArtifactRef(**payload['artifact'])
                if ref.store_id != store_id or ref.size_bytes > 256 or type(payload['exclusive']) is not bool:
                    raise DataflowError('INVALID_CONTRACT', 'Host lock probe extent differs')
                with store.file_slots(2):
                    original = protocol_identity(store.root)
                    if list(original or ()) != payload['root_v2']:
                        raise DataflowError('FENCED', 'Host lock probe root differs')
                    try:
                        with closing(ObjectFileLease(path=store.root / store_id / 'objects' / ref.digest,
                                expected_size=ref.size_bytes, exclusive=payload['exclusive'],
                                expected_object_version=payload['object_version'], content_digest=ref.digest)):
                            acquired = True
                    except DataflowError as error:
                        if error.code != 'CAPACITY_PENDING':
                            raise
                        acquired = False
                result = dict(acquired=acquired, object_version=payload['object_version'])
            else:
                raise DataflowError('INVALID_CONTRACT', 'Unknown passive host probe')
            with store.file_slots(1):
                original = protocol_identity(store.root)
            remaining(deadline)
            return dict(host_id=host_id, root_v2=list(original or ()), complete=True, result=result)
        except (OSError, DataflowError) as error:
            if isinstance(error, DataflowError) and error.code in {'INVALID_CONTRACT', 'FENCED'}:
                raise
            return dict(host_id=host_id, complete=False,
                        code=error.code if isinstance(error, DataflowError) else 'RESOURCE_INFEASIBLE')


def _ray_probe(request, root, store_id, deadline_ms):
    import ray
    return execute_probe(request, root=root, store_id=store_id,
        host_id='ray-' + ray.get_runtime_context().get_node_id(), deadline=time.monotonic() + deadline_ms / 1000)


class _PendingProbe:
    """Keep original physical readers when a remote completion is unobserved."""
    def __init__(self, store, ref):
        self.owned = ExitStack()
        self.closed = False
        self.lock = threading.Lock()
        try:
            self.owned.enter_context(store.file_slots(2 if ref is None else 3))
            root = self.owned.enter_context(closing(ObjectLease(store.root)))
            if ref is not None:
                self.owned.enter_context(closing(ObjectFileLease(
                    path=store.root / store.store_id / 'objects' / ref.digest,
                    expected_size=ref.size_bytes, content_digest=ref.digest, root_lease=root)))
        except BaseException:
            self.owned.close()
            raise
        self.future = None

    def close(self):
        with self.lock:
            if not self.closed:
                self.owned.close()
                self.closed = True


def _retain_unknown(store, owner):
    pending = getattr(store, '_pending_host_probes', None)
    if pending is None:
        store._pending_host_probes = pending = []
    pending[:] = [item for item in pending if not item.closed]
    pending.append(owner)


def invoke_probe(host, request, *, store, bounds, deadline, provider=None, retain_ref=None):
    """One finite carrier call. Ray tasks keep their own CPU/memory until exit.

    Timeout never cancels and refunds an unknown task. Its original reader is
    retained with the future; only an actual normal task return closes it.
    Native probes run synchronously inside the already authenticated controller.
    """
    from ..contracts.control_memory import json_memory
    json_memory(request, maximum=bounds.max_resident_bytes)
    document(request, maximum=bounds.max_control_bytes)
    duration = remaining(deadline)
    if any(not item.closed for item in getattr(store, '_pending_host_probes', ())):
        raise DataflowError('UNKNOWN_EFFECT', 'Original host probe has not actually returned')
    if type(host) is _OriginalCollectorProbe:
        actual = _check_collector_probe(host, store, deadline=deadline)
        reply = execute_probe(request, root=store.root, store_id=store.store_id,
                              host_id=actual, deadline=deadline)
        _check_collector_probe(host, store, deadline=deadline)
    elif type(host) is _OriginalDriverProbe:
        actual = _check_driver_probe(host, store, deadline=deadline)
        reply = execute_probe(request, root=store.root, store_id=store.store_id,
                              host_id=actual, deadline=deadline)
        _check_driver_probe(host, store, deadline=deadline)
    elif host.provider == 'local':
        if host.host_id != 'local':
            raise DataflowError('FENCED', 'Local proof cannot authenticate another host identity')
        reply = execute_probe(request, root=store.root, store_id=store.store_id,
                              host_id=host.host_id, deadline=deadline)
    elif host.provider == 'native_remote':
        from .remote_session import MAX_FRAME_BYTES
        document(request, maximum=min(bounds.max_control_bytes, MAX_FRAME_BYTES - 2048))
        if provider is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Native proof requires its original authenticated provider')
        owner = _PendingProbe(store, retain_ref)
        try:
            reply = provider.probe_domain(host.host_id, request, deadline=deadline)
        except BaseException as error:
            _retain_unknown(store, owner)
            raise DataflowError('UNKNOWN_EFFECT', 'Native host probe has no observed physical completion') from error
        owner.close()
    elif host.provider == 'ray_core':
        from .ray_endpoints import require_ray_core
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        ray = require_ray_core()
        if not host.host_id.startswith('ray-'):
            raise DataflowError('INVALID_CONTRACT', 'Ray host proof lacks original node identity')
        owner = _PendingProbe(store, retain_ref)
        try:
            task = ray.remote(num_cpus=1, memory=bounds.max_resident_bytes, max_retries=0)(_ray_probe).options(
                scheduling_strategy=NodeAffinitySchedulingStrategy(host.host_id[4:], soft=False))
            future = task.remote(request, str(store.root), store.store_id, duration)
            owner.future = future
            def returned(result):
                try:
                    value = result.result()
                    if type(value) is dict and value.get('host_id') == host.host_id:
                        owner.close()
                except BaseException:
                    # Failed/cancelled futures do not prove the remote reader exited.
                    pass
            future.future().add_done_callback(returned)
            reply = ray.get(future, timeout=remaining(deadline) / 1000)
        except BaseException as error:
            if owner.future is None:
                owner.close()
                raise
            # Keep the original handle reachable, including a failed callback.
            _retain_unknown(store, owner)
            raise DataflowError('UNKNOWN_EFFECT', 'Host probe has no observed physical completion') from error
        owner.close()
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unknown host probe provider')
    if type(reply) is not dict or reply.get('host_id') != host.host_id:
        raise DataflowError('FENCED', 'Host probe returned another host identity')
    if reply.get('complete') is False and reply.get('code') in {'INVALID_CONTRACT', 'FENCED'}:
        raise DataflowError(reply['code'], 'Original host rejected its bound probe request')
    if reply.get('complete') is True:
        with store.file_slots(1):
            original = protocol_identity(store.root)
        if reply.get('root_v2') != list(original or ()):
            raise DataflowError('FENCED', 'Host probe read another original artifact root')
    remaining(deadline)
    return reply


def request(kind, payload, bounds):
    return dict(kind=kind, payload=payload, bounds=asdict(bounds))


def verify_host_write(host, *, store, challenge, bounds, deadline, provider=None):
    """Finish an actual target write through the same original staging owner."""
    from ..storage.staging import prepare_host_write_probe, finish_host_write_probe
    remaining(deadline)
    key = (host.host_id, challenge)
    pending = getattr(store, '_pending_domain_write', None)
    if pending is not None and pending['key'] != key:
        raise DataflowError('UNKNOWN_EFFECT', 'Original domain writer has not settled')
    if pending is None:
        # Even an unobserved preparation reply may have admitted bytes. Retain
        # that original attempt; recovery must settle it before another grant.
        pending = dict(key=key, command=None, owner=None, result=None)
        store._pending_domain_write = pending
        command, owner = prepare_host_write_probe(store, host_id=host.host_id,
            challenge_ref=challenge, bounds=bounds, deadline=deadline)
        pending.update(command=command, owner=owner)
    if pending['owner'] is None:
        raise DataflowError('UNKNOWN_EFFECT', 'Original domain writer preparation needs recovery')
    if pending['result'] is None:
        observed = invoke_probe(host, request('host_write', pending['command'], bounds),
            store=store, bounds=bounds, deadline=deadline, provider=provider, retain_ref=challenge)
        if observed.get('complete') is not True:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Host has no completed original write proof')
        pending['result'] = observed.get('result')
    remaining(deadline)
    actual = finish_host_write_probe(pending['owner'], pending['result'], deadline=deadline)
    if actual != challenge:
        raise DataflowError('FENCED', 'Host write settled another original challenge')
    remaining(deadline)
    store._pending_domain_write = None
