"""Local deployment capacity, shared by runs through the existing allocator.

The default domain is one user/cgroup/host, not one action. Deployments can
select a private domain with DEMIFLOW_RESOURCE_ROOT; tests must use /tmp roots.
This is logical admission, not a claim of hard process RSS/CPU enforcement.
Nested workers consume their parent's envelope instead of the whole machine.
"""
import hashlib
import os
from pathlib import Path
import tempfile
from contextlib import contextmanager
from contextvars import ContextVar

from demiflow.resources.capacity import inherited_envelope
from demiflow.resources.contracts import ResourceError

_DOMAIN = ContextVar('demiflow_local_capacity_domain', default=None)
_STORE_CAPABILITIES = ContextVar('demiflow_store_capabilities', default=None)
_SOURCE_ACCESS = ContextVar('demiflow_source_access_bindings', default=None)
_SCRATCH_CAPACITY = ContextVar('demiflow_local_scratch_capacity', default=None)


_DEVICE_INVENTORY = ContextVar('demiflow_local_device_inventory', default=None)


def original_device_inventory():
    return _DEVICE_INVENTORY.get()


def sample_cgroup_memory(root=Path('/sys/fs/cgroup')):
    """Return cgroup v2 working-set charge and limit, discounting only clean inactive cache."""
    root = Path(root)
    try:
        limit = (root / 'memory.max').read_text().strip()
        if limit == 'max':
            return None
        current = int((root / 'memory.current').read_text())
        limit_bytes = int(limit)
    except (OSError, ValueError):
        return None
    try:
        stats = {key: int(value) for key, value in
                 (line.split() for line in (root / 'memory.stat').read_text().splitlines())}
        reclaimable = max(0, stats['inactive_file'] - stats['file_dirty'] - stats['file_writeback'])
    except (OSError, ValueError, KeyError):
        reclaimable = 0
    return max(0, current - reclaimable), limit_bytes


@contextmanager
def local_capacity_domain(directory, *, device_inventory=None, store_capabilities=None, source_access_bindings=None,
                          scratch_bytes=None):
    """Select a sealed host domain for maintenance without changing process env.

    This selects the existing allocator's directory, never an allocation or
    cleanup authority. Original provider identity and lease checks still apply.
    Child processes must receive the same directory through deployment env.
    """
    if type(directory) is not str or not 1 <= len(directory.encode()) <= 4096:
        raise ValueError('Invalid local capacity domain')
    root = Path(directory)
    if not root.is_absolute() or str(root.resolve()) != directory:
        raise ValueError('Local capacity domain must be canonical and absolute')
    if scratch_bytes is not None and (type(scratch_bytes) is not int or not 0 <= scratch_bytes < 2**63):
        raise ValueError('Deployment scratch capacity must be a finite nonnegative integer')
    parent = inherited_envelope()
    if parent is not None:
        expected = Path(parent['resource_directory']) / 'dataflow'
        reserved = parent['control_reserved']
        if root != expected or reserved is None:
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'Capacity domain cannot replace the original parent grant')
        if scratch_bytes is not None and scratch_bytes > parent['scratch_bytes'] - reserved['scratch_bytes']:
            raise ResourceError('UNSATISFIABLE_CONSTRAINT', 'Scratch domain exceeds the original parent grant')
    token = _DOMAIN.set(root)
    inventory = _DEVICE_INVENTORY.set(device_inventory)
    capabilities = _STORE_CAPABILITIES.set(store_capabilities)
    sources = _SOURCE_ACCESS.set(source_access_bindings)
    scratch = _SCRATCH_CAPACITY.set(scratch_bytes)
    try:
        yield root
    finally:
        _SCRATCH_CAPACITY.reset(scratch)
        _SOURCE_ACCESS.reset(sources)
        _STORE_CAPABILITIES.reset(capabilities)
        _DEVICE_INVENTORY.reset(inventory)
        _DOMAIN.reset(token)


def store_capabilities_path():
    """Original deployment declaration; absence grants no reclamation ability."""
    return _STORE_CAPABILITIES.get() or os.environ.get('DEMIFLOW_STORE_CAPABILITIES')


def source_access_bindings():
    """Trusted deployment's closed source permissions; never a business callback."""
    return _SOURCE_ACCESS.get()


def local_capacity():
    envelope = inherited_envelope()
    if envelope is not None:
        reserved = envelope['control_reserved']
        if reserved is None:
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'A leaf allocation has no control share for child workers')
        capacity = {key: envelope[key] - reserved[key]
                    for key in ('cpu_millis', 'memory_bytes', 'scratch_bytes')}
        if _SCRATCH_CAPACITY.get() is not None:
            capacity['scratch_bytes'] = min(capacity['scratch_bytes'], _SCRATCH_CAPACITY.get())
        return Path(envelope['resource_directory']) / 'dataflow', capacity
    cpus = len(os.sched_getaffinity(0)) * 1000
    memory = os.sysconf('SC_PHYS_PAGES') * os.sysconf('SC_PAGE_SIZE')
    cgroup = Path('/sys/fs/cgroup')
    try:
        quota, period = (cgroup / 'cpu.max').read_text().split()
        if quota != 'max':
            cpus = min(cpus, max(1, int(quota) * 1000 // int(period)))
    except (OSError, ValueError):
        pass
    try:
        limit = (cgroup / 'memory.max').read_text().strip()
        if limit != 'max':
            memory = min(memory, int(limit))
    except (OSError, ValueError):
        pass
    domain = (os.uname().nodename + ':' + str(os.getuid()) + ':' +
              Path('/proc/self/cgroup').read_text())
    default = Path(tempfile.gettempdir()) / ('demiflow-capacity-' +
              hashlib.sha256(domain.encode()).hexdigest()[:24])
    root = _DOMAIN.get() or Path(os.environ.get('DEMIFLOW_RESOURCE_ROOT', default)).resolve()
    capacity = {'cpu_millis': cpus, 'memory_bytes': memory}
    if _SCRATCH_CAPACITY.get() is not None:
        capacity['scratch_bytes'] = _SCRATCH_CAPACITY.get()
    return root, capacity
