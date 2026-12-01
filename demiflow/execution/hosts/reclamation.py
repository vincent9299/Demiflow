"""Actual local provider probe for the existing artifact reclamation protocol.

A readable namespace is insufficient. This probe checks the same v2 root and
filesystem using distinct-process lock contention and durable link/rename I/O.
Remote providers must prove their complete participant set separately.
"""
from __future__ import annotations

import fcntl
import json
import os
from contextlib import closing
import secrets
import subprocess
import sys
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.lease import ObjectLease, validate_reclamation_binding
from demiflow.execution.storage.objects import _no_symlink, _sync_directory

# Fixed program, fixed small response; it neither imports business code nor
# receives executable source from a worker. close_fds excludes parent leases.
_LOCK_PROBE = r'''
import fcntl,json,os,stat,sys
path,root=sys.argv[1:]
fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC)
try:
    obj=os.fstat(fd)
    if not stat.S_ISREG(obj.st_mode): raise RuntimeError('not a regular probe')
    try:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        held=True
    except BlockingIOError:
        held=False
    rootfd=os.open(root+'/.published-objects.lock',os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC)
    try:
        r=os.fstat(rootfd)
        print(json.dumps(dict(held=held,inode=obj.st_ino,fsid=os.fstatvfs(fd).f_fsid,
            root_inode=os.stat(root,follow_symlinks=False).st_ino,lock_inode=r.st_ino,
            nonce=os.pread(rootfd,33,0).decode('ascii'))))
    finally: os.close(rootfd)
finally: os.close(fd)
'''


def _observe_lock(path, root, *, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Reclamation probe exceeded its original deadline')
    try:
        result = subprocess.run([sys.executable, '-I', '-c', _LOCK_PROBE, str(path), str(root)],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            close_fds=True, timeout=remaining, check=True)
    except subprocess.TimeoutExpired as exc:
        raise DataflowError('DEADLINE_EXCEEDED', 'Reclamation probe exceeded its original deadline') from exc
    if len(result.stdout) > 1024 or result.stderr:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Provider returned an invalid lock observation')
    return json.loads(result.stdout)


def local_reclamation_proof(action, host, *, store, bounds, deadline_ms):
    """Return verified local binding, or None when this provider cannot prove it.

    Probe scratch uses the original run byte/file allowances and is removed and
    fsynced before refund. The original root SH stays held throughout. No object
    is collected, and no capability is assigned to any unprobed remote host.
    """
    if host.provider != 'local' or host.host_id != 'local':
        return None
    if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Reclamation probe needs a finite positive deadline')
    deadline = time.monotonic() + deadline_ms / 1000
    run = action.context
    with store.file_slots(4), closing(ObjectLease(store.root)) as root_lease:
        original = root_lease.identity
        if len(original) != 5:
            return None
        cache = getattr(run, '_local_reclamation_observation', None)
        if cache is not None and cache[:3] == (run.fence, store.store_id, original):
            root_lease.check()
            return cache[3]
        scratch = run.directory / 'scratch'
        _no_symlink(scratch)
        scratch.mkdir(exist_ok=True)
        if os.statvfs(scratch).f_fsid != original[1]:
            return None  # A different mount says nothing about the object filesystem.
        token = secrets.token_hex(16)
        paths = tuple(scratch / ('.reclamation-' + token + suffix) for suffix in ('-data', '-link', '-renamed'))
        payload = b'demiflow-local-reclamation-probe-v1'
        descriptor = None
        observed = False
        with run.temporary_artifacts() as allocate:
            for path in paths:
                allocate(path)
                run.reserve_artifact_bytes(path, len(payload))
            try:
                descriptor = os.open(paths[0], os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
                if os.write(descriptor, payload) != len(payload):
                    raise OSError('Incomplete reclamation probe write')
                os.fsync(descriptor)
                _sync_directory(scratch)
                inode = os.fstat(descriptor).st_ino
                os.link(paths[0], paths[1], follow_symlinks=False)
                _sync_directory(scratch)
                if paths[1].lstat().st_ino != inode:
                    raise OSError('Hardlink did not preserve the original object')
                os.replace(paths[1], paths[2])
                _sync_directory(scratch)
                if paths[1].exists() or paths[2].lstat().st_ino != inode:
                    raise OSError('Rename did not preserve the original object')
                with paths[2].open('rb') as stream:
                    if stream.read(len(payload) + 1) != payload:
                        raise OSError('Renamed data differs from original durable bytes')
                fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
                held = _observe_lock(paths[2], store.root, deadline=deadline)
                expected = dict(held=False, inode=inode, fsid=original[1], root_inode=original[2],
                                lock_inode=original[3], nonce=original[4])
                if held != expected:
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Provider did not observe the original shared lease')
                fcntl.flock(descriptor, fcntl.LOCK_UN)
                free = _observe_lock(paths[2], store.root, deadline=deadline)
                if free != dict(expected, held=True):
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Provider did not observe actual lease release')
                root_lease.check()
                observed = True
            except (OSError, subprocess.CalledProcessError, json.JSONDecodeError):
                return None
            finally:
                if descriptor is not None:
                    os.close(descriptor)
                for path in paths:
                    path.unlink(missing_ok=True)
                _sync_directory(scratch)
        if not observed:
            return None
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Reclamation probe exceeded its original deadline')
        root = dict(schema='demiflow.shared_posix_reclamation.v1', provider_id='local',
                    store_id=store.store_id, host_ids=['local'], root_v2=list(original),
                    object_identity='root_nonce_inode_digest_v1', semantics={key: True for key in (
                        'stable_cross_host_identifiers', 'coherent_flock', 'atomic_link', 'atomic_rename', 'durable_fsync')})
        protocol = 'shared-posix-object-lease-v1'
        binding = validate_reclamation_binding(dict(reclamation_protocol=protocol, root_identity=root,
                    capability_digest=identity([protocol, root])), store_id=store.store_id)
        run._local_reclamation_observation = (run.fence, store.store_id, original, binding)
        return binding
