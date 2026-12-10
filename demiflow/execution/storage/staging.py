"""Physical staging leases; durable ownership lives exclusively in RunJournal.

A writer locks before registering its inode and holds the lock until every data
FD is closed and settlement finishes. Recovery never infers writer death from a
fence, PID or timestamp. Missing/replaced/held leases are unknown, not refunds.
The shared artifact filesystem must support coherent POSIX flock/hardlink/fsync.
"""
from __future__ import annotations

from typing import Mapping
from contextlib import contextmanager
from demiflow.execution.contracts.dataflow import ArtifactReply

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded

import fcntl
import os
import stat
from pathlib import Path


from demiflow.execution.contracts.recovery_contract import identifier


_PROGRAM_SCRATCH_OWNER_PREFIX = b'demiflow.program-scratch.v1:'


def program_scratch_owner(original):
    return _PROGRAM_SCRATCH_OWNER_PREFIX + identity(list(original)).encode('ascii')


def staging_paths(root, store_id, reservation_id):
    from demiflow.execution.storage.objects import _no_symlink
    identifier(store_id)
    identifier(reservation_id)
    directory = Path(root) / store_id / 'staging'
    _no_symlink(directory)
    return directory / ('.owner-' + reservation_id), directory / ('.pending-' + reservation_id + '-data')


def closed_staging_bytes(root, store_id, reservation_id, settlement):
    """Use the original settlement plus observed closure of its exact physical paths."""
    if settlement is None:
        return None
    stored_at, device, inode, object_store, digest, size = settlement
    if (stored_at != store_id or type(device) is not int or type(inode) is not int
            or type(size) is not int or size < 0
            or (digest is None and (object_store is not None or size != 0))
            or (digest is not None and object_store != store_id)):
        return None
    try:
        paths = staging_paths(root, store_id, reservation_id)
        if not stat.S_ISDIR(paths[0].parent.lstat().st_mode):
            return None
        for path in paths:
            try:
                path.lstat()
            except FileNotFoundError:
                continue
            return None
    except (OSError, DataflowError):
        return None
    return size


def _same_inode(path, fd):
    current, held = path.lstat(), os.fstat(fd)
    if (not stat.S_ISREG(current.st_mode) or current.st_nlink != 1
            or (current.st_dev, current.st_ino) != (held.st_dev, held.st_ino)
            or held.st_size not in (0, len(_PROGRAM_SCRATCH_OWNER_PREFIX) + 64)):
        raise DataflowError('INVALID_CONTRACT', 'Staging owner lease was replaced or malformed')
    if held.st_size:
        proof = os.pread(fd, held.st_size, 0)
        if (not proof.startswith(_PROGRAM_SCRATCH_OWNER_PREFIX)
                or len(proof) != held.st_size or any(c not in b'0123456789abcdef' for c in proof[-64:])):
            raise DataflowError('INVALID_CONTRACT', 'Invalid program scratch owner lease')
    return held.st_dev, held.st_ino


class StagingLease:
    def __init__(self, path, fd):
        self.path, self.fd = path, fd
        self._root_access = None
        self._claim_key = None
        self.inode = _same_inode(path, fd)

    @classmethod
    def create(cls, path, *, original_program_owner=None):
        from demiflow.execution.storage.objects import _sync_directory
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if original_program_owner is not None:
                marker = program_scratch_owner(original_program_owner)
                if os.write(fd, marker) != len(marker):
                    raise OSError('Program scratch ownership proof was not fully written')
                os.fsync(fd)
            lease = cls(path, fd)
            _sync_directory(path.parent)
            return lease
        except BaseException:
            os.close(fd)
            raise

    @classmethod
    def claim(cls, path, inode, *, physical_proof=None, reclamation_binding=None, collector_host=None):
        """None means the original owner is alive or its exit is unprovable."""
        fd = None
        try:
            path = Path(path)
            if physical_proof is not None:
                from .lease import validate_reclamation_binding, collector_fact_here, _LOCAL
                from types import MappingProxyType
                store_id, root = path.parents[1].name, path.parents[2]
                reservation_id = path.name.removeprefix('.owner-')
                if path.parent.name != 'staging' or not path.name.startswith('.owner-'):
                    return None
                identifier(reservation_id)
                binding = validate_reclamation_binding(reclamation_binding, store_id=store_id)
                if binding is None or collector_host not in binding['root_identity']['host_ids']:
                    return None
                collector_fact_here(root, store_id=store_id, host_id=collector_host)
                lock_domain = identity(['artifact-lock-domain-v1', binding['reclamation_protocol'],
                                        binding['root_identity']['root_v2']])
                proof = physical_proof
                if (type(proof) is not dict or set(proof) != {'schema', 'capability_digest', 'lock_domain',
                        'owner_inode', 'owner_version', 'creator_host'}
                        or proof['schema'] != 'demiflow.staging_owner_proof.v1'
                        or proof['capability_digest'] != binding['capability_digest']
                        or proof['lock_domain'] != lock_domain
                        or proof['creator_host'] not in binding['root_identity']['host_ids']
                        or type(proof['owner_inode']) is not int or not 0 <= proof['owner_inode'] < 2**63
                        or proof['owner_inode'] != inode[1]
                        or proof['owner_version'] != identity(['staging-owner-v1', lock_domain,
                            store_id, reservation_id, proof['owner_inode']])):
                    return None
            fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lease = cls(path, fd)
            if physical_proof is None:
                if lease.inode != inode:
                    return None  # Legacy device identity is local and cannot be upgraded.
            else:
                collector_fact_here(root, store_id=store_id, host_id=collector_host)
                if (lease.inode[1] != physical_proof['owner_inode']
                        or os.fstatvfs(fd).f_fsid != binding['root_identity']['root_v2'][1]):
                    return None
                # The existing collector owns root SH through the caller. Keep
                # only this real owner EX in the same thread's physical scope.
                key = (str(root.absolute()), store_id, reservation_id)
                lease._claim_key = key
                lease._claim_binding = binding
                lease._claim_proof = MappingProxyType(dict(proof, creator_host=collector_host))
                _LOCAL.staging_claims = {**getattr(_LOCAL, 'staging_claims', {}), key: lease}
            fd = None
            return lease
        except (OSError, DataflowError, ValueError):
            return None
        finally:
            if fd is not None:
                os.close(fd)

    def remove(self):
        from demiflow.execution.storage.objects import _sync_directory
        _same_inode(self.path, self.fd)
        self.path.unlink()
        _sync_directory(self.path.parent)

    def close(self):
        if self._claim_key is not None:
            from .lease import _LOCAL
            key, self._claim_key = self._claim_key, None
            claims = getattr(_LOCAL, 'staging_claims', {})
            if claims.get(key) is self:
                _LOCAL.staging_claims = {k: value for k, value in claims.items() if k != key}
        if self.fd is not None:
            fd, self.fd = self.fd, None
            try:
                os.close(fd)
            finally:
                if self._root_access is not None:
                    access, self._root_access = self._root_access, None
                    access.__exit__(None, None, None)


def staging_claim_here(root, *, store_id, reservation_id):
    """Project only this thread's current owner EX and original collector fact."""
    from .lease import _LOCAL, collector_fact_here
    root = Path(root).absolute()
    key = (str(root), store_id, reservation_id)
    lease = getattr(_LOCAL, 'staging_claims', {}).get(key)
    if lease is None or lease.fd is None:
        raise DataflowError('FENCED', 'No original staging owner claim is held here')
    proof, binding = lease._claim_proof, lease._claim_binding
    collector_fact_here(root, store_id=store_id, host_id=proof['creator_host'])
    owner, pending = staging_paths(root, store_id, reservation_id)
    if (lease.path != owner or _same_inode(owner, lease.fd)[1] != proof['owner_inode']
            or os.fstatvfs(lease.fd).f_fsid != binding['root_identity']['root_v2'][1]):
        raise DataflowError('FENCED', 'Original staging owner claim changed its physical identity')
    try:
        pending.lstat()
    except FileNotFoundError:
        return proof
    raise DataflowError('FENCED', 'Original staging claim still has pending bytes')


def inspect_held_owner(path, *, original_program_owner=None):
    """Bind begin to the already locked original inode, never a future lock."""
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        inode = _same_inode(path, fd)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _same_inode(path, fd)
            proof = os.pread(fd, len(_PROGRAM_SCRATCH_OWNER_PREFIX) + 65, 0)
            expected = b'' if original_program_owner is None else program_scratch_owner(original_program_owner)
            if proof != expected:
                raise DataflowError('FENCED', 'Staging lease does not prove the original program scratch owner')
            return inode
        raise DataflowError('INVALID_CONTRACT', 'Staging registration requires a held writer lease')
    finally:
        os.close(fd)


class _HostWriteProbe:
    """One original driver reservation; this handle creates no new authority."""
    def __init__(self, store, command, inode, challenge):
        self.store, self.command, self.inode, self.challenge = store, command, inode, challenge
        self.completed = None


def _probe_deadline(deadline):
    import math
    import time
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'Host write probe requires its original finite deadline')
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Host write probe exhausted its original deadline')


def _probe_command(store, command, *, host_id):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    from demiflow.execution.storage.lease import validate_identity
    fields = {'schema', 'operation_id', 'host_id', 'store_id', 'root_identity', 'owner_inode', 'challenge_ref'}
    if type(command) is not dict or set(command) != fields or command['schema'] != 'demiflow.host_write_probe.v1':
        raise DataflowError('INVALID_CONTRACT', 'Host write probe has an unknown command')
    admit_workspace(2 * metadata_bytes(command) + 4096, store._bounds)
    document(command, store._bounds.max_control_bytes)
    identifier(command['operation_id'])
    identifier(host_id)
    if (command['host_id'] != host_id or command['store_id'] != store.store_id
            or type(command['root_identity']) is not list or len(command['root_identity']) != 5
            or tuple(command['root_identity']) != store._lease_identity
            or type(command['owner_inode']) is not int or not 0 <= command['owner_inode'] < 2**63):
        raise DataflowError('FENCED', 'Host write probe differs from its original host or root')
    try:
        validate_identity(command['root_identity'])
    except ValueError as exc:
        raise DataflowError('FENCED', 'Host write probe requires its original physical root') from exc
    raw = command['challenge_ref']
    if type(raw) is not dict or set(raw) != {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
        raise DataflowError('INVALID_CONTRACT', 'Host write probe requires its original challenge')
    ref = ArtifactRef(**raw)
    if ref.store_id != store.store_id or ref.key != ref.digest or ref.size_bytes != 32 or ref.media_type != 'application/octet-stream':
        raise DataflowError('FENCED', 'Host write probe requires the original 32-byte challenge')
    return ref


def prepare_host_write_probe(store, *, host_id, challenge_ref, bounds, deadline):
    """Admit the original staging inode before handing its lock to a host."""
    from dataclasses import asdict
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.lease import shared_access
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
    _probe_deadline(deadline)
    identifier(host_id)
    if (type(store) is not RunArtifactStore or type(store._journal) is not DriverArtifactPort
            or store._readonly or getattr(store._journal, '_checkpoint_cut_key', None) is not None
            or hasattr(store, '_writer_parent')
            or bounds != store._bounds or len(store._lease_identity or ()) != 5):
        raise DataflowError('FENCED', 'Host write probe requires the original driver store and bounds')
    store._check_writer_open()
    if bounds.max_spill_bytes < 32:
        raise DataflowError('BUDGET_EXCEEDED', 'Host write challenge exceeds original staging capacity')
    operation = store._staging_operation()
    owner_path, _ = staging_paths(store.root, store.store_id, operation)
    with store.file_slots(3), shared_access(store.root, store._lease_identity, require_protocol=True):
        lease = StagingLease.create(owner_path)
        submitted = False
        try:
            command = dict(schema='demiflow.host_write_probe.v1', operation_id=operation,
                host_id=host_id, store_id=store.store_id, root_identity=list(store._lease_identity),
                owner_inode=lease.inode[1], challenge_ref=asdict(challenge_ref))
            challenge = _probe_command(store, command, host_id=host_id)
            document(command, bounds.max_control_bytes)
            _probe_deadline(deadline)
            try:
                submitted = True
                reply = store.artifact(ArtifactCommand(operation, 'begin_staging', None, store.store_id, 32))
            except RecoveryContractError:
                submitted = False  # Definite native rejection; unknown replies retain the inode.
                raise
            if reply.operation_id != operation or reply.charged_bytes != 32:
                raise DataflowError('UNKNOWN_EFFECT', 'Host write probe has no exact original staging grant')
            _probe_deadline(deadline)
            original = _HostWriteProbe(store, dict(command, challenge_ref=dict(command['challenge_ref']),
                                       root_identity=list(command['root_identity'])), lease.inode, challenge)
            return command, original
        finally:
            # The remote writer must acquire this same inode EX. Recovery can
            # remove it first; a delayed writer then cannot recreate the owner.
            try:
                if not submitted:
                    lease.remove()
            finally:
                lease.close()


def _claim_probe_owner(store, command):
    path, pending = staging_paths(store.root, store.store_id, command['operation_id'])
    fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise DataflowError('CAPACITY_PENDING', 'Host write probe still has a physical owner') from exc
        lease = StagingLease(path, fd)
        if lease.inode[1] != command['owner_inode'] or os.fstat(fd).st_size != 0:
            raise DataflowError('FENCED', 'Host write probe owner was replaced')
        return lease, pending
    except BaseException:
        os.close(fd)
        raise


def execute_host_write_probe(store, command, *, host_id, deadline):
    """Write on the authenticated target using the pre-existing real grant."""
    import hashlib
    from demiflow.execution.storage.objects import _sync_directory
    from demiflow.execution.storage.lease import shared_access
    _probe_deadline(deadline)
    challenge = _probe_command(store, command, host_id=host_id)
    raw = b''.join(store.read(challenge, max_bytes=32, chunk_bytes=32))
    _probe_deadline(deadline)
    with store.file_slots(4), shared_access(store.root, store._lease_identity, require_protocol=True) as root:
        lease, pending = _claim_probe_owner(store, command)
        fd = None
        try:
            _probe_deadline(deadline)
            try:
                fd = os.open(pending, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
            except FileExistsError:
                fd = os.open(pending, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            held = os.fstat(fd)
            if (not stat.S_ISREG(held.st_mode) or held.st_nlink != 1 or not 0 <= held.st_size <= 32
                    or os.pread(fd, held.st_size, 0) != raw[:held.st_size]):
                raise DataflowError('CORRUPT_ARTIFACT', 'Host write probe has an unknown partial write')
            offset = held.st_size
            while offset < 32:
                _probe_deadline(deadline)
                count = os.pwrite(fd, raw[offset:], offset)
                if count <= 0:
                    raise OSError('Host write probe made no progress')
                offset += count
            os.fsync(fd)
            _sync_directory(pending.parent)
            _probe_deadline(deadline)
            root.check()
            _same_inode(lease.path, lease.fd)
            visible, current = pending.lstat(), os.fstat(fd)
            if ((visible.st_dev, visible.st_ino) != (current.st_dev, current.st_ino)
                    or current.st_nlink != 1 or current.st_size != 32 or os.pread(fd, 33, 0) != raw):
                raise DataflowError('FENCED', 'Host write probe changed during its actual write')
            return dict(schema='demiflow.host_write_result.v1', operation_id=command['operation_id'],
                host_id=host_id, root_identity=list(store._lease_identity), inode=current.st_ino,
                size_bytes=32, sha256=hashlib.sha256(raw).hexdigest())
        finally:
            if fd is not None:
                os.close(fd)
            lease.close()


def finish_host_write_probe(owner, actual_result, *, deadline):
    """Cross-read the target's bytes, then settle through the original journal."""
    import hashlib
    from demiflow.execution.storage.lease import shared_access
    _probe_deadline(deadline)
    if type(owner) is not _HostWriteProbe:
        raise DataflowError('FENCED', 'Host write probe has no original reservation owner')
    command, store = owner.command, owner.store
    _probe_command(store, command, host_id=command['host_id'])
    fields = {'schema', 'operation_id', 'host_id', 'root_identity', 'inode', 'size_bytes', 'sha256'}
    if (type(actual_result) is not dict or set(actual_result) != fields
            or actual_result['schema'] != 'demiflow.host_write_result.v1'
            or actual_result['operation_id'] != command['operation_id']
            or actual_result['host_id'] != command['host_id']
            or actual_result['root_identity'] != command['root_identity']
            or type(actual_result['inode']) is not int or not 0 <= actual_result['inode'] < 2**63
            or type(actual_result['size_bytes']) is not int or actual_result['size_bytes'] != 32
            or actual_result['sha256'] != owner.challenge.digest):
        raise DataflowError('FENCED', 'Host write result differs from its original challenge')
    if owner.completed is not None:
        if owner.completed != actual_result:
            raise DataflowError('FENCED', 'Host write probe completion changed')
        return owner.challenge
    store._check_writer_open()
    with store.file_slots(store.PUT_FILES), shared_access(store.root, store._lease_identity, require_protocol=True) as root:
        lease, pending = _claim_probe_owner(store, command)
        fd = None
        try:
            if lease.inode != owner.inode:
                raise DataflowError('FENCED', 'Host write probe original driver inode changed')
            fd = os.open(pending, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
            held = os.fstat(fd)
            raw = os.pread(fd, 33, 0)
            visible = pending.lstat()
            if (not stat.S_ISREG(held.st_mode) or held.st_nlink != 1 or held.st_size != 32
                    or held.st_ino != actual_result['inode']
                    or (visible.st_dev, visible.st_ino) != (held.st_dev, held.st_ino)
                    or len(raw) != 32 or hashlib.sha256(raw).hexdigest() != owner.challenge.digest):
                raise DataflowError('CORRUPT_ARTIFACT', 'Target write failed its original cross-host read')
            os.close(fd)
            fd = None
            root.check()
            _probe_deadline(deadline)
            store._publish_staged(command['operation_id'], pending, owner.challenge)
            lease.remove()
            owner.completed = dict(actual_result, root_identity=list(actual_result['root_identity']))
            return owner.challenge
        finally:
            if fd is not None:
                os.close(fd)
            lease.close()


def _command_deadline(action, bounds):
    """Use the original run clocks and sealed command bound, without renewal."""
    import time
    run = action.context
    run.check_stop()
    now = time.monotonic()
    remaining = min(run.deadline - time.time(), run.limits['timeout_s'] - (now - run.started),
                    bounds.timeout_ms / 1000)
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Staging registration exhausted its original deadline')
    return now + remaining


@contextmanager
def inspect_chunk_staging_owner(action, *, store_id, reservation_id, bounds, deadline):
    """Keep the actual original host/root observation through registration.

    The driver observes the existing writer's locked owner. It does not borrow
    that worker's host identity or create a new physical owner on its behalf.
    """
    from .lease import collector_domain
    from ..contracts.errors import UnprovenGC
    try:
        with collector_domain(action.context.journal, store_id=store_id, bounds=bounds,
                              deadline=deadline, action_id=action.action_id) as (store, binding, host):
            original = binding['root_identity']['root_v2']
            with store.file_slots(1):
                owner, _ = staging_paths(store.root, store_id, reservation_id)
                inode = inspect_held_owner(owner)
                if os.statvfs(owner).f_fsid != original[1]:
                    raise DataflowError('FENCED', 'Chunk owner is outside its original lock filesystem')
                lock_domain = identity(['artifact-lock-domain-v1', binding['reclamation_protocol'], list(original)])
                proof = dict(schema='demiflow.staging_owner_proof.v1', capability_digest=binding['capability_digest'],
                             lock_domain=lock_domain, owner_inode=inode[1], creator_host=host,
                             owner_version=identity(['staging-owner-v1', lock_domain, store_id, reservation_id, inode[1]]))
                yield inode, proof
    except UnprovenGC as exc:
        raise DataflowError('FENCED', 'Staging registration lacks an original verified host domain') from exc


@contextmanager
def _staging_recovery_store(journal, *, root, store_id, reservation, proof, bounds, deadline):
    from contextlib import closing
    from dataclasses import fields, replace
    from .gc import _scope_recovery_bounds
    from .lease import collector_domain
    from .objects import RunArtifactStore
    from ..contracts.errors import UnprovenGC
    scope = journal.artifact_staging_scope(reservation, store_id=store_id)
    if scope is None:
        if proof is not None:
            raise UnprovenGC('Staging physical proof has no original scope')
        with closing(RunArtifactStore(root=root, store_id=store_id, journal=None,
                                      bounds=bounds, readonly=True)) as store:
            yield store, None, None
        return
    if proof is None:
        raise UnprovenGC('Scoped staging has no original physical owner proof')
    original = _scope_recovery_bounds(journal,
        dict(store_id=store_id, allocation_scope_id=scope), deadline=deadline)
    # Current admission may tighten an old operation, never grant it a larger
    # budget. Its immutable authority and scope still come from the old seal.
    limits = replace(original, **{field.name: min(getattr(original, field.name), getattr(bounds, field.name))
                                  for field in fields(original)})
    with collector_domain(journal, store_id=store_id, bounds=limits, deadline=deadline,
                          allocation_scope_id=scope) as (store, binding, host):
        yield store, binding, host


def recover_staging(action, *, bounds, max_items=1024, released_work=None, deadline=None):
    """Bounded journal-driven reconciliation; immutable objects are preserved.

    Unpublished files are removed before refund. Published bytes are verified and
    uniquely charged, including objects with historical/committed references.
    Legacy reservations lacking ownership evidence remain conservatively charged.
    The exact released-work path visits only its own unpublished scratch and
    leaves the run's recovery cursor unchanged.
    """
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.objects import _no_symlink, _sync_directory
    from ..contracts.errors import UnprovenGC
    import time
    if type(max_items) is not int or not 0 < max_items <= 4096:
        raise ValueError('Recovery item limit must be in 1..4096')
    import math
    if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise DataflowError('INVALID_CONTRACT', 'Staging recovery requires a finite original deadline')
    run = action.context
    now = time.monotonic()
    original_deadline = now + min(run.deadline - time.time(),
        run.limits['timeout_s'] - (now - run.started), bounds.timeout_ms / 1000)
    deadline = original_deadline if deadline is None else min(deadline, original_deadline)
    # Cleanup may still run after cooperative cancellation, but it may neither
    # renew the original run clocks nor turn an expired caller into more time.
    journal, fence = run.journal, run.fence
    root = action.context.directory / '.dataflow-store'
    cursor = journal.dataflow_recovery_cursor(fence) if released_work is None else ''
    scanned, reclaimed, unknown, inspected_bytes = 0, 0, 0, 0
    wrapped = not bool(cursor)
    expired = False

    def check_time():
        if deadline is not None and time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Staging recovery exhausted its original maintenance deadline')

    while scanned < max_items and not expired:
        if deadline is not None and time.monotonic() >= deadline:
            expired = True
            break
        rows = journal.pending_dataflow_staging(fence, after=cursor, limit=min(128, max_items - scanned),
                                               released_work=released_work)
        if not rows:
            cursor = ''
            if not wrapped and scanned < max_items:
                wrapped = True
                continue
            break
        for row in rows:
            reservation, store_id = row['reservation_id'], row['store_id']
            device, inode, publication = row['device'], row['inode'], row['publication']
            proof = row['physical_proof']
            cursor, scanned = reservation, scanned + 1
            try:
                owner, pending = staging_paths(root, store_id, reservation)
            except (OSError, DataflowError):
                unknown += 1
                continue
            try:
                check_time()
                with _staging_recovery_store(journal, root=root, store_id=store_id, reservation=reservation,
                        proof=proof, bounds=bounds, deadline=deadline) as (store, binding, host), store.file_slots(1):
                    # Collector owns its charged root SH; this slot owns the
                    # original writer's actual owner EX until settlement ends.
                    lease = StagingLease.claim(owner, (device, inode), physical_proof=proof,
                                               reclamation_binding=binding, collector_host=host)
                    if lease is None:
                        unknown += 1
                        continue
                    try:
                        ref = ArtifactRef(**publication) if publication else None
                        if ref is not None:
                            if inspected_bytes + ref.size_bytes > store._bounds.max_spill_bytes:
                                unknown += 1
                                continue
                            inspected_bytes += ref.size_bytes
                            if not store.inspect(ref, deadline=deadline):
                                ref = None
                        # Only the original reservation's fixed pending path.
                        # Actual immutable objects are never removed here.
                        check_time()
                        _no_symlink(pending)
                        pending.unlink(missing_ok=True)
                        with store.file_slots(1):
                            _sync_directory(pending.parent)
                        check_time()
                        journal.settle_dataflow_staging(fence, reservation, ref)
                        with store.file_slots(1):
                            lease.remove()
                        reclaimed += 1
                    finally:
                        lease.close()
            except UnprovenGC:
                unknown += 1
            except DataflowError as exc:
                if exc.code != 'DEADLINE_EXCEEDED':
                    raise
                expired = True
                break
    if released_work is None:
        journal.dataflow_recovery_cursor(fence, value=cursor if scanned == max_items or expired else '')
    return {'scanned': scanned, 'reconciled': reclaimed, 'unknown': unknown,
            'inspected_bytes': inspected_bytes, 'limit_reached': scanned == max_items or expired}


def staging_growth_step(spill_budget):
    """Largest extra staging extent attempted under the original disk grant."""
    return 1 << 20 if spill_budget is None else max(1 << 20, min(8 << 20, spill_budget // 64))


def staging_reservation_bound(required, *, maximum, spill_budget):
    """Bound grow_staging's original charged extent, without acquiring it.

    A positive file starts with at most 64 KiB; later growth can overshoot the
    needed extent by less than one original growth step. Zero creates no inode.
    This bounds reserved credit, not only the bytes already written.
    """
    values = (required, maximum, spill_budget)
    if any(type(value) is not int or not 0 <= value < 2**63 for value in values) or not maximum or not spill_budget:
        raise DataflowError('INVALID_CONTRACT', 'Staging bound requires bounded original sizes')
    if required > maximum or maximum > spill_budget:
        raise DataflowError('BUDGET_EXCEEDED', 'Staging bound exceeds the original storage share')
    if required == 0:
        return 0
    # Before growth the previous extent is strictly below required. The
    # next step is at most that extent (or the 64KiB seed), capped by g.
    # This keeps the exact geometric ceiling for small original tails.
    excess = min(required - 1, staging_growth_step(spill_budget) - 1)
    return min(maximum, max(65536, required + excess))


def grow_staging(journal, operation, *, reserved, required, maximum, spill_budget=None):
    if (any(type(v) is not int or not 0 <= v < 2**63 for v in (reserved, required, maximum))
            or not 0 <= reserved < required <= maximum
            or (spill_budget is not None and (type(spill_budget) is not int
                                             or not 0 < spill_budget < 2**63))):
        raise DataflowError('INVALID_CONTRACT', 'Staging growth requires bounded original extents')
    # Disk reservation only: this does not allocate a resident byte buffer.
    # Start small and grow geometrically. Large disk grants amortize control
    # round-trips in at most 8 MiB steps, also capped at 1/64 of the task grant
    # (with the original 1 MiB step retained for small grants).
    # Every unused byte is charged to the SAME original journal until settlement.
    step = staging_growth_step(spill_budget)
    extent = min(maximum, max(required, reserved + min(max(reserved, 65536), step)))

    def admit(size):
        reply = journal.artifact(ArtifactCommand(identity([operation, 'grow', size]),
            'grow_staging', None, operation, size))
        if type(reply.charged_bytes) is not int or not size <= reply.charged_bytes <= maximum:
            raise DataflowError('INVALID_CONTRACT', 'staging growth reply differs from its byte grant')
        return reply.charged_bytes

    try:
        return admit(extent)
    except ExecutionBudgetExceeded:
        if extent == required:
            raise
        # Only an atomic, definite budget rejection can take this path. The
        # failed transaction changed no charge. A smaller exact request avoids
        # denying a write merely because optional growth headroom did not fit.
        # Unknown/transport/fence failures propagate; they are never retried.
        return admit(required)


def _read_purpose(original, **expected):
    if original is not None and original != expected:
        raise DataflowError('FENCED', 'Storage observation changed its original view purpose')
    return expected


class ChunkArtifactPort:
    """Attach one original durable scope; this wrapper grants no storage budget."""

    def __init__(self, original, *, allocation_scope_id, scope_proposal):
        if allocation_scope_id is None:
            raise DataflowError('FENCED', 'Chunk view requires its original nonempty scope')
        # Freeze through the central command validator, including full start cursor.
        checked = ArtifactCommand(identity(['chunk-view', allocation_scope_id]), 'begin_staging', None,
            'scope-view', 1, allocation_scope_id=allocation_scope_id, scope_proposal=scope_proposal)
        self._original, self._scope = original, allocation_scope_id
        self._proposal = checked.scope_proposal

    def staging_status(self, operation_id, *, bounds, kernel_scope=None, read_purpose=None):
        """Forward the same original work's read-only staging observation."""
        return self._original.staging_status(operation_id, bounds=bounds, kernel_scope=kernel_scope,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=self._scope, checkpoint_id=None,
                              checkpoint_capture_id=None, operator_candidate_id=None))

    def kernel_spill_usage(self, *, kernel_scope, bounds, deadline, read_purpose=None):
        """Keep original kernel attribution across chunk/capture storage views."""
        return self._original.kernel_spill_usage(kernel_scope=kernel_scope, bounds=bounds, deadline=deadline,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=self._scope, checkpoint_id=None,
                              checkpoint_capture_id=None, operator_candidate_id=None))

    def artifact(self, command):
        """Forward the same operation with an immutable, authenticated purpose."""
        from dataclasses import replace, asdict
        from demiflow.execution.contracts.dataflow import thaw_json
        if (command.checkpoint_id is not None or command.allocation_scope_id not in (None, self._scope)
                or command.scope_proposal is not None and thaw_json(command.scope_proposal) != thaw_json(self._proposal)):
            raise DataflowError('FENCED', 'Artifact command differs from its original chunk scope')
        if command.kind == 'reserve_staging':
            raise DataflowError('FENCED', 'Chunk view requires actual held staging owner admission')
        operation = command.operation_id
        if command.kind in {'retain_closure', 'release_closure'}:
            operation = identity([command.kind, asdict(command.ref), command.owner, self._scope])
        return self._original.artifact(replace(command, operation_id=operation,
            allocation_scope_id=self._scope,
            scope_proposal=self._proposal if command.kind == 'begin_staging' else None))


class OperatorCheckpointArtifactPort:
    """Bind one registered local candidate to the original staging authority."""

    def __init__(self, original, *, candidate_id):
        self._original, self._candidate = original, candidate_id

    def staging_status(self, operation_id, *, bounds, kernel_scope=None, read_purpose=None):
        """Read the same original operation; no new save permission is granted."""
        return self._original.staging_status(operation_id, bounds=bounds, kernel_scope=kernel_scope,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=None, checkpoint_id=None,
                              checkpoint_capture_id=None, operator_candidate_id=self._candidate))

    def kernel_spill_usage(self, *, kernel_scope, bounds, deadline, read_purpose=None):
        """Preserve the original kernel's shared spill attribution."""
        return self._original.kernel_spill_usage(kernel_scope=kernel_scope, bounds=bounds, deadline=deadline,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=None, checkpoint_id=None,
                              checkpoint_capture_id=None, operator_candidate_id=self._candidate))

    def artifact(self, command):
        """15 checks candidate, work, fence and bytes in each original transaction."""
        from dataclasses import replace
        if (command.kind not in {'begin_staging', 'grow_staging', 'prepare_staging', 'settle_staging', 'release_staging'}
                or command.operator_candidate_id not in (None, self._candidate)
                or command.checkpoint_id is not None or command.allocation_scope_id is not None
                or command.scope_proposal is not None):
            raise DataflowError('FENCED', 'Operator storage view requires its own original staging purpose')
        return self._original.artifact(replace(command, operator_candidate_id=self._candidate))


class OperatorTransportArtifactPort:
    """Attribute original staging to one live independent physical delivery.

    The purpose protects even deduplicated bytes until actual transport release
    or proved original Worker exit. It grants no checkpoint or replay progress.
    """

    def __init__(self, original, *, delivery_id):
        self._original, self._delivery = original, delivery_id

    def artifact(self, command):
        """Preserve one immutable delivery purpose through physical settlement."""
        from dataclasses import replace
        if (command.operator_delivery_id not in (None, self._delivery)
                or command.kind not in {'begin_staging', 'prepare_staging', 'grow_staging',
                                        'settle_staging', 'release_staging'}):
            raise DataflowError('FENCED', 'Transport storage changed its original delivery purpose')
        return self._original.artifact(replace(command, operator_delivery_id=self._delivery))


class CheckpointArtifactPort:
    """Attach one immutable cut purpose to existing staging commands only."""

    def __init__(self, original, *, allocation_scope_id, checkpoint_id, checkpoint_capture_id):
        self._original = original
        self._scope = allocation_scope_id
        self._cut = checkpoint_id
        self._capture = checkpoint_capture_id

    def staging_status(self, operation_id, *, bounds, kernel_scope=None, read_purpose=None):
        """Forward the same original work's read-only staging observation."""
        return self._original.staging_status(operation_id, bounds=bounds, kernel_scope=kernel_scope,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=self._scope, checkpoint_id=self._cut,
                              checkpoint_capture_id=self._capture, operator_candidate_id=None))

    def kernel_spill_usage(self, *, kernel_scope, bounds, deadline, read_purpose=None):
        """Keep original kernel attribution across chunk/capture storage views."""
        return self._original.kernel_spill_usage(kernel_scope=kernel_scope, bounds=bounds, deadline=deadline,
            read_purpose=_read_purpose(read_purpose, allocation_scope_id=self._scope, checkpoint_id=self._cut,
                              checkpoint_capture_id=self._capture, operator_candidate_id=None))

    def artifact(self, command):
        """Forward through the original work port; 15 authenticates every write."""
        from dataclasses import replace
        if command.kind not in {'begin_staging', 'grow_staging', 'prepare_staging', 'settle_staging', 'release_staging'}:
            raise DataflowError('FENCED', 'Checkpoint storage view only admits original staging operations')
        if (command.allocation_scope_id not in (None, self._scope)
                or command.checkpoint_id not in (None, self._cut)
                or command.checkpoint_capture_id not in (None, self._capture)
                or command.scope_proposal is not None):
            raise DataflowError('FENCED', 'Artifact command differs from its original checkpoint capture')
        return self._original.artifact(replace(command, allocation_scope_id=self._scope,
            checkpoint_id=self._cut, checkpoint_capture_id=self._capture))


def apply_artifact_command(action: "RunAction", command: ArtifactCommand, *, bounds: "Bounds",
                           binding=None, checkpoint_cut_key=None, operator_restore_id=None) -> ArtifactReply:
    """Apply driver and worker artifact operations to the original run journal."""
    from demiflow.execution.storage.objects import ARTIFACT_STAGING_BUDGET
    identifier(command.operation_id)
    identifier(command.owner)
    journal = action.context.journal
    fence = action.context.fence
    checkpoint = (dict(action_id=action.action_id, checkpoint_id=command.checkpoint_id,
                       checkpoint_capture_id=command.checkpoint_capture_id,
                       allocation_scope_id=command.allocation_scope_id, bounds=bounds)
                  if command.checkpoint_id is not None else None)
    if command.operator_candidate_id is not None:
        checkpoint = dict(action_id=action.action_id, operator_candidate_id=command.operator_candidate_id,
                          bounds=bounds)
    if command.operator_delivery_id is not None:
        checkpoint = dict(action_id=action.action_id, operator_delivery_id=command.operator_delivery_id,
                          bounds=bounds)
    if checkpoint_cut_key is not None:
        if binding is not None or checkpoint is not None:
            raise DataflowError('FENCED', 'Driver checkpoint purpose cannot replace worker capture authority')
        checkpoint = dict(driver_cut_key=checkpoint_cut_key, action_id=action.action_id, bounds=bounds)
    if operator_restore_id is not None:
        if (binding is not None or checkpoint is not None or command.allocation_scope_id is not None
                or command.kernel_scope is not None):
            raise DataflowError('FENCED', 'Driver restore purpose cannot replace another writer authority')
        checkpoint = dict(operator_restore_id=operator_restore_id, action_id=action.action_id, bounds=bounds)
    if command.kind == 'retain_closure':
        # The original journal drives typed traversal and authenticates the
        # worker/scope and original chunk descriptor before registering owners.
        return journal.retain_artifact_closure(fence, command.ref, owner=command.owner,
            operation_id=command.operation_id, binding=binding,
            allocation_scope_id=command.allocation_scope_id, bounds=bounds)
    if command.kind == 'retire_scope':
        journal.retire_artifact_scope(fence, command.allocation_scope_id, owner=command.owner,
                                     transfer_operation_id=command.transfer_operation_id, binding=binding)
        return ArtifactReply(command.operation_id, None, 0)
    if command.kind == 'release_closure':
        journal.release_artifact_closure(fence, command.ref, owner=command.owner, operation_id=command.operation_id,
                                         binding=binding)
        return ArtifactReply(command.operation_id, None, 0)
    if command.kind == 'begin_staging':
        # operation_id is the reservation; owner is its store_id. The physical
        # lease must already be held before either ownership or quota is recorded.
        if command.ref is not None or command.size_bytes <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Begin requires a positive size without a ref')

        owner, _ = staging_paths(action.context.directory / '.dataflow-store', command.owner, command.operation_id)
        original = ((action.context.ref.run_id, action.action_id, *binding[:2])
                    if binding is not None and binding[2] is None else None)
        from contextlib import nullcontext
        scoped = command.allocation_scope_id is not None and command.checkpoint_id is None
        observation = (inspect_chunk_staging_owner(action, store_id=command.owner,
                           reservation_id=command.operation_id, bounds=bounds,
                           deadline=_command_deadline(action, bounds)) if scoped else
                       nullcontext((inspect_held_owner(owner, original_program_owner=original), None)))
        with observation as (inode, proof):
            charged = journal.begin_dataflow_staging(fence, command.operation_id, command.owner,
                inode, command.size_bytes, ceiling=bounds.max_spill_bytes, binding=binding, checkpoint=checkpoint,
                driver_action_id=action.action_id if binding is None else None,
                allocation_scope_id=command.allocation_scope_id if scoped else None,
                scope_proposal=command.scope_proposal, physical_proof=proof,
                kernel_scope=command.kernel_scope)
        return ArtifactReply(command.operation_id, None, charged)
    original_scope = command.allocation_scope_id if command.checkpoint_id is None else None
    if command.kind == 'prepare_staging':
        # owner is the original reservation; ref is the exact upcoming object.
        if command.ref is None or command.size_bytes != command.ref.size_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Prepare requires its exact publication ref')
        journal.prepare_dataflow_staging(fence, command.owner, command.ref, binding=binding, checkpoint=checkpoint,
                                         allocation_scope_id=original_scope, kernel_scope=command.kernel_scope)
        return ArtifactReply(command.operation_id, None, command.size_bytes)
    if command.kind == 'grow_staging':
        if command.ref is not None or command.size_bytes <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Growth requires a positive staging size without a ref')
        charged = journal.grow_dataflow_staging(fence, command.owner, command.size_bytes,
            ceiling=bounds.max_spill_bytes, binding=binding, checkpoint=checkpoint,
            driver_action_id=action.action_id if binding is None else None, allocation_scope_id=original_scope, kernel_scope=command.kernel_scope)
        return ArtifactReply(operation_id=command.operation_id, present=None, charged_bytes=charged)
    if command.kind in {'settle_staging', 'release_staging'}:
        ref = command.ref
        owned = journal.dataflow_staging_owner(fence, command.owner)
        if owned is not None:

            from demiflow.execution.storage.objects import _no_symlink
            _, pending = staging_paths(action.context.directory / '.dataflow-store', owned[0], command.owner)
            _no_symlink(pending)
            if pending.exists():
                raise DataflowError('INVALID_CONTRACT', 'Settlement requires deletion of owned staging files')
            if command.kind == 'release_staging' and owned[3] is not None and not owned[4]:
                from demiflow.execution.contracts.dataflow import ArtifactRef
                from demiflow.execution.storage.objects import RunArtifactStore
                proposed = ArtifactRef(**owned[3])
                store = RunArtifactStore(root=action.context.directory / '.dataflow-store',
                    store_id=proposed.store_id, journal=None, bounds=bounds, readonly=True)
                try:
                    if store.inspect(proposed):
                        raise DataflowError('INVALID_CONTRACT', 'Published staging requires artifact settlement')
                finally:
                    store.close()
        if command.kind == 'release_staging' and ref is not None:
            raise DataflowError('INVALID_CONTRACT', 'Release cannot carry an artifact')
        if command.kind == 'release_staging':
            root = action.context.directory / '.dataflow-store'
            if command.size_bytes != 0 or (owned is None and next(root.glob('*/staging/.pending-' + command.owner + '-*'), None) is not None):
                raise DataflowError('INVALID_CONTRACT', 'Release requires deletion of owned staging files')
        if command.kind == 'settle_staging':
            if ref is None:
                raise DataflowError('INVALID_CONTRACT', 'Settlement requires a durable artifact')
            if command.size_bytes != ref.size_bytes:
                raise DataflowError('INVALID_CONTRACT', 'Settlement size differs from its artifact')
            from demiflow.execution.storage.objects import RunArtifactStore
            store = RunArtifactStore(root=action.context.directory / '.dataflow-store',
                store_id=ref.store_id, journal=None, bounds=bounds, readonly=True)
            try:
                import time
                if not store.inspect(ref, deadline=time.monotonic() + bounds.timeout_ms / 1000):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Settlement object is not durable')
            finally:
                store.close()
        charged = journal.settle_dataflow_staging(fence, command.owner, ref, binding=binding, checkpoint=checkpoint,
                                        allocation_scope_id=original_scope, kernel_scope=command.kernel_scope)
        return ArtifactReply(operation_id=command.operation_id, present=ref is not None, charged_bytes=charged)
    if command.kind == "reserve_staging":
        if binding is not None:
            raise DataflowError('FENCED', 'Worker storage requires its original locked staging lease')
        if type(command.size_bytes) is not int or command.size_bytes <= 0:
            raise DataflowError("INVALID_CONTRACT", "reserve_staging needs positive size_bytes")
        if command.size_bytes > bounds.max_spill_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "staging reservation exceeds ceiling")
        journal.reserve_budgets(fence, command.operation_id,
                                {ARTIFACT_STAGING_BUDGET: (command.size_bytes, bounds.max_spill_bytes)})
        return ArtifactReply(operation_id=command.operation_id, present=None, charged_bytes=command.size_bytes)
    if command.kind == 'inspect' and command.ref is None and command.size_bytes == 0:
        present = journal.inspect_dataflow_staging(fence, command.owner, binding=binding)
        return ArtifactReply(command.operation_id, present, 0)
    if command.ref is None:
        raise DataflowError("INVALID_CONTRACT", "artifact command needs a ref")
    ref = command.ref
    if command.kind == "pin":
        journal.bind_artifact_owner(fence, ref, owner=command.owner, operation_id=command.operation_id, binding=binding)
        return ArtifactReply(operation_id=command.operation_id, present=True, charged_bytes=0)
    if command.kind == "unpin":
        journal.release_artifact_owner(fence, ref, owner=command.owner, operation_id=command.operation_id, binding=binding)
        return ArtifactReply(operation_id=command.operation_id, present=None, charged_bytes=0)
    if binding is not None:
        present = journal.inspect_artifact_pin(fence, ref, owner=command.owner, binding=binding)
        return ArtifactReply(command.operation_id, present, 0)
    owners, _ = journal.artifact_owners(ref, limit=1)
    return ArtifactReply(operation_id=command.operation_id, present=bool(owners), charged_bytes=0)

class DriverArtifactPort:
    """Narrow driver artifact port bound to the original action journal (H071-H073).

    Constructed before the store; it never depends on the store or service.
    """

    def __init__(self, action: "RunAction", *, bounds: "Bounds"):
        self._action = action
        self._bounds = bounds
        if action.context.journal.pending_dataflow_gc(mode='run_exclusive'):
            from demiflow.execution.storage.gc import recover_published_gc, _maintenance_deadline
            deadline = _maintenance_deadline(action.context, bounds)
            if deadline is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Pending artifact recovery has insufficient original time')
            result = recover_published_gc(action.context.journal, action.context.fence, deadline=deadline)
            if result['blocked']:
                raise DataflowError('UNKNOWN_EFFECT', result['blocked'])

        self.recovery = recover_staging(action, bounds=bounds)

    def bind_bounds(self, bounds: "Bounds") -> None:
        self._bounds = bounds

    def bind_store_lease(self, inode, *, fresh):
        return self._action.context.journal.bind_dataflow_gc_protocol(
            self._action.context.fence, inode, fresh=fresh)

    def store_protocol(self):
        return self._action.context.journal.dataflow_gc_protocol()

    def reserve(self, operation_id: str, amounts: Mapping[str, int]) -> None:
        from demiflow.execution.storage.objects import ARTIFACT_STAGING_BUDGET
        identifier(operation_id)
        if type(amounts) is not dict or set(amounts) != {ARTIFACT_STAGING_BUDGET}:
            raise DataflowError("INVALID_CONTRACT", "driver port only admits artifact staging budget")
        amount = amounts[ARTIFACT_STAGING_BUDGET]
        if type(amount) is not int or amount <= 0:
            raise DataflowError("INVALID_CONTRACT", "staging amount must be a positive int")
        self._action.context.journal.reserve_budgets(
            self._action.context.fence, operation_id,
            {ARTIFACT_STAGING_BUDGET: (amount, self._bounds.max_spill_bytes)})

    def artifact(self, command: ArtifactCommand) -> ArtifactReply:
        return apply_artifact_command(self._action, command, bounds=self._bounds,
            checkpoint_cut_key=getattr(self, '_checkpoint_cut_key', None),
            operator_restore_id=getattr(self, '_operator_restore_id', None))

    def staging_status(self, operation_id, *, bounds, kernel_scope=None, read_purpose=None):
        """Read the original registered inode/publication, without reopening it."""
        from ..contracts.record_codec import admit_workspace
        identifier(operation_id)
        admit_workspace(32768, bounds)
        if read_purpose is not None:
            # These views are Worker purposes. A trusted Driver observation
            # cannot manufacture the missing original Worker authorization.
            raise DataflowError('FENCED', 'Scoped storage observations require their original Worker port')
        return self._action.context.journal.dataflow_staging_owner(self._action.context.fence, operation_id,
            bounds=bounds, kernel_scope=kernel_scope)

    def kernel_spill_usage(self, *, kernel_scope, bounds, deadline, read_purpose=None):
        """Project the original ledger without granting worker or capture authority."""
        if read_purpose is not None:
            raise DataflowError('FENCED', 'Scoped storage observations require their original Worker port')
        return self._action.context.journal.kernel_spill_usage(self._action.context.fence,
            kernel_scope=kernel_scope, bounds=bounds, deadline=deadline)

    def for_checkpoint(self, cut_key):
        """Fix a trusted driver publication to its original action's existing P."""
        from copy import copy
        identifier(cut_key)
        if getattr(self, '_operator_restore_id', None) is not None:
            raise DataflowError('FENCED', 'A restore writer cannot borrow cut authority')
        self._action.context.journal.validate_checkpoint_publication(
            self._action.context.fence, action_id=self._action.action_id,
            cut_key=cut_key, bounds=self._bounds)
        view = copy(self)
        view._checkpoint_cut_key = cut_key
        return view

    def for_operator_restore(self, owner):
        """Fix original Driver writes to the active selection without reserving P."""
        from copy import copy
        if getattr(self, '_checkpoint_cut_key', None) is not None or getattr(self, '_operator_restore_id', None) is not None:
            raise DataflowError('FENCED', 'A Driver writer purpose cannot be replaced')
        self._action.context.journal.validate_operator_restore_storage(self._action.context.fence,
            action_id=self._action.action_id, owner=owner, bounds=self._bounds)
        view = copy(self)
        view._operator_restore_id = owner
        return view

    def checkpoint_context(self):
        """Return the fixed original driver purpose for native artifact accounting."""
        from types import MappingProxyType
        key = getattr(self, '_checkpoint_cut_key', None)
        if key is None:
            raise DataflowError('FENCED', 'Driver artifact port has no checkpoint publication purpose')
        return MappingProxyType(dict(driver_cut_key=key, action_id=self._action.action_id, bounds=self._bounds))

    def release_materialized(self, ref, *, owner):
        # This method is deliberately absent from the worker RPC vocabulary.
        # Only a driver-created handle retains this port and its random owner.
        import hashlib
        from demiflow.execution.storage.objects import _pin_identity
        prefix = self._action.action_id + '-'
        suffix = owner[len(prefix):] if isinstance(owner, str) and owner.startswith(prefix) else ''
        if len(suffix) != 32 or any(char not in '0123456789abcdef' for char in suffix):
            raise DataflowError('FENCED', 'Only this action\'s materialized handle may release its pin')
        operation = hashlib.sha256(('pin:' + _pin_identity(ref, owner)).encode()).hexdigest()
        self._action.context.journal.release_materialized_owner(ref, owner=owner, pin_operation_id=operation)

    def release_materialized_closure(self, ref, *, owner):
        from dataclasses import asdict
        prefix = self._action.action_id + '-'
        suffix = owner[len(prefix):] if type(owner) is str and owner.startswith(prefix) else ''
        if len(suffix) != 32 or any(char not in '0123456789abcdef' for char in suffix):
            raise DataflowError('FENCED', 'Only this action materialized handle may release its closure')
        operation = identity(['retain_closure', asdict(ref), owner, None])
        self._action.context.journal.release_materialized_closure_owner(
            ref, owner=owner, retain_operation_id=operation)
