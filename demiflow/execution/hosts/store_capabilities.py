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
