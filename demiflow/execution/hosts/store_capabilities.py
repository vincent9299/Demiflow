"""Read a deployment's finite backend declaration, separate from observations."""
import json
import os
from pathlib import Path
import stat
import math

from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity
from ..storage.lease import protocol_identity, validate_reclamation_binding
from ..storage.objects import _no_symlink


def external_content_namespace(store_identity, *, deadline):
    """Observe the original persistent local root; this grants no read access."""
    from demiflow.objects import validate_external_content_declaration
    from .domain_probe import remaining
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
        raise DataflowError('INVALID_CONTRACT', 'External domain needs its original finite deadline')
    remaining(deadline)
    try:
        original = validate_external_content_declaration(dict(provider='local_sha256_v1',
            retention='provider_persistent', store_identity=store_identity))['store_identity']
    except (TypeError, ValueError) as error:
        raise DataflowError('INVALID_CONTRACT', 'External domain has no closed original store') from error
    path = Path(original['directory'])
    if (not path.is_absolute() or '..' in path.parts or len(path.parts) > 64
            or str(path) != original['directory'] or len(str(path).encode()) > 4096):
        raise DataflowError('INVALID_CONTRACT', 'External root is not a bounded canonical path')

    def open_root():
        remaining(deadline)
        parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for part in path.parts[1:]:
                remaining(deadline)
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
                os.close(parent)
                parent = child
            return parent
        except BaseException:
            os.close(parent)
            raise

    descriptor = open_root()
    try:
        held = os.fstat(descriptor)
        filesystem = os.fstatvfs(descriptor).f_fsid
        live = open_root()
        try:
            current = os.fstat(live)
            if ((held.st_dev, held.st_ino) != (current.st_dev, current.st_ino)
                    or os.fstatvfs(live).f_fsid != filesystem):
                raise DataflowError('FENCED', 'Original external root was replaced')
        finally:
            os.close(live)
        remaining(deadline)
        return identity(['local-sha256-domain-v1', dict(original), filesystem, held.st_ino])
    finally:
        os.close(descriptor)


def collector_host_id(binding, *, deadline):
    """Observe this collector's actual host within the original provider claim.

    14/15 still authenticate the persisted domain proof and the physical root,
    version and leases. Membership alone never authorizes reclamation.
    """
    from collections.abc import Mapping
    from .domain_probe import remaining
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Collector observation requires the original finite deadline')
    remaining(deadline)
    if (not isinstance(binding, Mapping) or not isinstance(binding.get('root_identity'), Mapping)
            or 'store_id' not in binding['root_identity']):
        raise DataflowError('INVALID_CONTRACT', 'Collector requires the original reclamation binding')
    original = validate_reclamation_binding(binding, store_id=binding['root_identity']['store_id'])
    root = original['root_identity']
    provider = root['provider_id']
    if provider == 'local':
        host_id = 'local'
    elif provider == 'native_remote':
        from demiflow.resources.process_observation import machine_identity
        try:
            host_id = identity(['demiflow-native-host-v1', machine_identity()])
        except (OSError, ValueError) as error:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Collector machine identity is unavailable') from error
    elif provider == 'ray_core':
        from .ray_connection import observe_ray_connection, validate_ray_connection
        connection = observe_ray_connection()
        import ray
        host_id = 'ray-' + ray.get_runtime_context().get_node_id()
        validate_ray_connection(connection)
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Collector has no installed provider identity observer')
    remaining(deadline)
    if host_id not in root['host_ids']:
        raise DataflowError('FENCED', 'Actual collector host is outside the original proved membership')
    return host_id


def _driver_provider_identity(provider, *, deadline):
    """Observe the installed Driver carrier without requiring a GC capability."""
    from dataclasses import asdict
    from .domain_probe import remaining
    from .native_provider import NativeWorkerProvider
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.thread import ThreadResourceProvider
    from demiflow.resources.process_observation import machine_identity, transport_process_key
    from demiflow.resources.process_unit import process_identity
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Driver observation requires its original finite deadline')
    remaining(deadline)
    process = transport_process_key(process_identity(os.getpid()))
    if type(provider) in (LocalResourceProvider, ThreadResourceProvider):
        result = ('local', 'local', (process, str(provider.pool.root)))
    elif type(provider) is NativeWorkerProvider:
        # The current Driver is not necessarily one of the remote workers.
        # Its existing provider still supplies the original authenticated run.
        from .remote_session import HostSession
        sessions = provider._sessions
        if type(sessions) is not dict or not 1 <= len(sessions) <= 64:
            raise DataflowError('FENCED', 'Native publication has no original host sessions')
        origins = []
        for key, session in sessions.items():
            if (type(session) is not HostSession or session.closed or session.observation is None
                    or session.observation.host_id != key
                    or session.observation.deployment_id != provider.deployment_ref):
                raise DataflowError('FENCED', 'Native publication lost its original authenticated deployment')
            origins.append((key, session.observation.boot_id, tuple(sorted(asdict(session._run).items()))))
        if len({origin[2] for origin in origins}) != 1:
            raise DataflowError('FENCED', 'Native publication sessions belong to different run owners')
        result = ('native_remote', identity(['demiflow-native-host-v1', machine_identity()]),
                  (process, provider.deployment_ref, tuple(sorted(origins))))
    elif type(provider).__module__ == 'demiflow.resources.ray':
        from demiflow.resources.ray import RayResourceProvider
        from .ray_connection import observe_ray_connection, validate_ray_connection
        if type(provider) is not RayResourceProvider:
            raise DataflowError('INVALID_CONTRACT', 'Publication requires the original installed provider')
        connection = observe_ray_connection()
        import ray
        host_id = 'ray-' + ray.get_runtime_context().get_node_id()
        validate_ray_connection(connection)
        result = ('ray_core', host_id,
                  (process, connection.node, connection.cluster_id, connection.job_id, connection.namespace))
    else:
        raise DataflowError('INVALID_CONTRACT', 'Publication requires the original installed provider')
    remaining(deadline)
    return result


def owned_content_namespace(resource, *, deadline):
    """Observe one original run object root and its already charged owner marker.

    This is a physical observation only. The journal must separately authenticate
    the original namespace registration, artifact and current material holders.
    """
    from collections.abc import Mapping
    from .domain_probe import remaining
    from ..storage.object_resources import object_namespace, owner_bytes
    from ..contracts.recovery_contract import identifier
    if type(deadline) not in (int, float) or not math.isfinite(deadline) or deadline <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Owned content needs its original finite deadline')
    remaining(deadline)
    if (not isinstance(resource, Mapping)
            or set(resource) != {'root_id', 'logical_root', 'physical_root', 'run_id'}
            or any(type(value) is not str for value in resource.values())):
        raise DataflowError('INVALID_CONTRACT', 'Owned content requires its original namespace record')
    identifier(resource['run_id'])
    identifier(resource['root_id'])
    path = Path(resource['physical_root'])
    if (not path.is_absolute() or '..' in path.parts or len(path.parts) > 64
            or len(str(path).encode()) > 4096 or str(path) != resource['physical_root']
            or dict(resource) != object_namespace(resource['run_id'], resource['logical_root'])):
        raise DataflowError('INVALID_CONTRACT', 'Owned content namespace differs from its original layout')
    expected = owner_bytes(resource)
    if len(expected) > 1024:
        raise DataflowError('BUDGET_EXCEEDED', 'Owned content marker exceeds its original bound')

    def open_root():
        remaining(deadline)
        parent = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for part in path.parts[1:]:
                remaining(deadline)
                child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
                os.close(parent)
                parent = child
            return parent
        except BaseException:
            os.close(parent)
            raise

    def version(info):
        return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)

    root = open_root()
    try:
        held = os.fstat(root)
        filesystem = os.fstatvfs(root).f_fsid
        marker = os.open('.owner', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
        try:
            before = os.fstat(marker)
            if not stat.S_ISREG(before.st_mode) or before.st_size != len(expected):
                raise DataflowError('FENCED', 'Owned content marker differs from its original owner')
            raw = os.read(marker, len(expected) + 1)
            if raw != expected or version(before) != version(os.fstat(marker)):
                raise DataflowError('FENCED', 'Owned content marker changed during observation')
            live = open_root()
            try:
                current = os.fstat(live)
                named = os.stat('.owner', dir_fd=live, follow_symlinks=False)
                if ((held.st_dev, held.st_ino) != (current.st_dev, current.st_ino)
                        or os.fstatvfs(live).f_fsid != filesystem
                        or not stat.S_ISREG(named.st_mode) or version(named) != version(before)):
                    raise DataflowError('FENCED', 'Owned content namespace changed during observation')
            finally:
                os.close(live)
            remaining(deadline)
            return identity(['run-owned-sha256-domain-v1', dict(resource), filesystem, held.st_ino])
        finally:
            os.close(marker)
    finally:
        os.close(root)


def store_reclamation_binding(store, *, provider):
    """Bind the actual v2 root to an explicit provider authorization.

    The deployment file is a strict demiflow.store_capabilities.v1 document
    with provider_id, store_id, authorized_root, filesystem_id, host_ids and
    the five backend semantics accepted by 14. It is administrator supplied,
    never inferred from successful I/O. Authorization covers descendants of
    authorized_root on exactly that filesystem; each run binds its own nonce.
    """
    from .capacity import store_capabilities_path
    from ..contracts.dataflow_codec import _no_duplicate_keys, _reject_constant
    from ..contracts.record_codec import raw_workspace
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.thread import ThreadResourceProvider
    from .native_provider import NativeWorkerProvider
    if type(provider) in (LocalResourceProvider, ThreadResourceProvider):
        provider_id = 'local'
    elif type(provider) is NativeWorkerProvider:
        provider_id = 'native_remote'
    elif type(provider).__module__ == 'demiflow.resources.ray':
        # Only the already selected Ray carrier may cause this optional import.
        from demiflow.resources.ray import RayResourceProvider
        if type(provider) is not RayResourceProvider:
            raise DataflowError('INVALID_CONTRACT', 'Store binding requires the original installed provider')
        provider_id = 'ray_core'
    else:
        raise DataflowError('INVALID_CONTRACT', 'Store binding requires the original installed provider')
    selected = store_capabilities_path()
    if selected is None:
        return None
    path = Path(selected)
    _no_symlink(path)
    with store.file_slots(1):
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
                raise DataflowError('INVALID_CONTRACT', 'Store capability declaration exceeds its file bound')
            maximum = min(65536, store._bounds.max_resident_bytes // 2)
            if info.st_size > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'Store capability declaration has no original raw workspace')
            raw = os.read(fd, maximum + 1)
            if len(raw) > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'Store capability declaration grew beyond its original allowance')
        finally:
            os.close(fd)
    if len(raw) > 65536 or len(raw) + raw_workspace(raw, typed=False) > store._bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Store capability declaration exceeds its resident allowance')
    try:
        value = json.loads(raw, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
        if type(value) is not dict or set(value) != {'schema', 'provider_id', 'store_id', 'authorized_root',
                                                   'filesystem_id', 'host_ids', 'semantics'}:
            raise ValueError('declaration fields')
        if (value['schema'] != 'demiflow.store_capabilities.v1' or value['provider_id'] != provider_id
                or value['store_id'] != store.store_id or type(value['filesystem_id']) is not int):
            raise ValueError('provider/store identity')
        authorized = Path(value['authorized_root'])
        _no_symlink(authorized)
        if (not authorized.is_absolute() or str(authorized.resolve(strict=True)) != str(authorized)
                or not store.root.is_relative_to(authorized)
                or os.statvfs(authorized).f_fsid != value['filesystem_id']):
            raise ValueError('authorized filesystem root')
        with store.file_slots(1):
            original = protocol_identity(store.root)
        if original is None or len(original) != 5 or original[1] != value['filesystem_id']:
            raise ValueError('actual versioned root')
        root = dict(schema='demiflow.shared_posix_reclamation.v1', provider_id=provider_id,
                    store_id=store.store_id, host_ids=value['host_ids'], root_v2=list(original),
                    object_identity='root_nonce_inode_digest_v1', semantics=value['semantics'])
        protocol = 'shared-posix-object-lease-v1'
        return validate_reclamation_binding(dict(reclamation_protocol=protocol, root_identity=root,
            capability_digest=identity([protocol, root])), store_id=store.store_id)
    except (ValueError, TypeError, KeyError, OSError) as exc:
        raise DataflowError('INVALID_CONTRACT', 'Store provider declaration conflicts with the actual deployment') from exc
