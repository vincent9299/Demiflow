"""Content-addressed immutable artifact store (H030-H035, C10).

The store owns only immutable data files under an authenticated shared root.
Pins live in the original RunJournal through the injected ArtifactAuthorityPort;
the store never opens a database or creates a parallel authority. The read-only
factory loads the original journal's bounded root observation. The
persistent key is the content digest, never an absolute path.
"""
from __future__ import annotations

import errno
import hashlib
import os
import secrets
import stat
import threading
import weakref
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Iterator

from ..contracts.dataflow import ArtifactRef, ArtifactCommand, ArtifactFileWindow
from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identifier, identity, RecoveryContractError
from .io_pause import StoreIOGate, store_operation, store_iterator

if TYPE_CHECKING:
    from ..contracts.dataflow import ArtifactAuthorityPort, Bounds

ARTIFACT_STAGING_BUDGET = "artifact_staging_bytes"
_MAX_CHUNK_BYTES = 1 << 20
_OBJECTS = "objects"
_STAGING = "staging"


class _OpenFiles:
    """Live handles of this physical store, shared by its local view objects."""
    def __init__(self):
        self.lock = threading.Lock()
        self.used = 0
        self.limits = {}


_FILE_VIEWS = weakref.WeakValueDictionary()
_FILE_VIEWS_LOCK = threading.Lock()


def _file_count(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Artifact file count must be a nonnegative int63')
    return value


def _open_files(root):
    # Weak values expire after all views and outstanding leases are gone; no
    # run registry, durable reservation or second resource allocator is created.
    key = (os.getpid(), str(Path(root).resolve()))
    with _FILE_VIEWS_LOCK:
        state = _FILE_VIEWS.get(key)
        if state is None:
            state = _OpenFiles()
            _FILE_VIEWS[key] = state
        return state


def _no_symlink(path: Path) -> None:
    for item in (path, *path.parents):
        if item.is_symlink():
            raise DataflowError("INVALID_CONTRACT", "artifact root contains a symlink: " + str(item))


class _RunFileSlots:
    """Cleanup-only view of the run's original physical file allowance."""

    __slots__ = ('_directory', '_identity', '_state', '_limit')

    def __init__(self, directory, bounds):
        self._directory = Path(directory).absolute()
        _no_symlink(self._directory)
        observed = self._directory.lstat()
        if not stat.S_ISDIR(observed.st_mode):
            raise DataflowError('INVALID_CONTRACT', 'Original run directory is required')
        self._identity = (observed.st_dev, observed.st_ino)
        self._limit = _file_count(bounds.max_open_files)
        # resolve() does not create the absent store. This is precisely the
        # key used later by RunArtifactStore, not a synthetic store identity.
        root = self._directory / '.dataflow-store'
        _no_symlink(root)
        self._state = _open_files(root)

    @contextmanager
    def file_slots(self, count):
        """Hold count original FD slots until cleanup, including on failure."""
        _file_count(count)
        _no_symlink(self._directory / '.dataflow-store')
        observed = self._directory.lstat()
        if (not stat.S_ISDIR(observed.st_mode)
                or (observed.st_dev, observed.st_ino) != self._identity):
            raise DataflowError('FENCED', 'Original run directory identity changed')
        state, limit = self._state, self._limit
        with state.lock:
            effective = min(limit, *state.limits) if state.limits else limit
            if count > effective - state.used:
                raise DataflowError('BUDGET_EXCEEDED', 'Run open file budget is insufficient')
            state.used += count
            state.limits[limit] = state.limits.get(limit, 0) + 1
        try:
            yield
        finally:
            _release_files(state, count, limit)


def run_file_slots(directory, *, bounds):
    """Borrow only file_slots(count) before or after the run store exists.

    The existing, non-symlink run directory is authenticated at construction
    and acquisition. No directory, store identity or body capability is made.
    The returned view and active leases retain the same local FD ledger as a
    later RunArtifactStore for this run, using the supplied original bounds.
    """
    return _RunFileSlots(directory, bounds)


def _create_staging(path):
    return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)


def _sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _publish_copy(staging, target, *, size, digest, chunk_bytes=None):
    """Publish a staged object through a copy beside its target.

    Landlock before ABI 2 (Linux before 5.19) refuses every link or rename into
    another directory with EXDEV, as does a staging directory on another mount.
    A link within one directory is not reparenting: the copy is synced under a
    hidden name in the objects directory, checked against the staged digest and
    linked to its content name, so a crash leaves at most that hidden copy and
    never a partial object. The copy reads one bounded window at a time and
    exists only until the link; the caller then removes the staged file.
    """
    copy = target.with_name('.pending-' + secrets.token_hex(16))
    window = min(_MAX_CHUNK_BYTES, chunk_bytes or _MAX_CHUNK_BYTES)
    check, copied = hashlib.sha256(), 0
    try:
        with open(os.open(staging, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), 'rb') as source, \
                open(_create_staging(copy), 'wb') as sink:
            while chunk := source.read(window):
                check.update(chunk)
                copied += len(chunk)
                sink.write(chunk)
            sink.flush()
            os.fsync(sink.fileno())
        if copied != size or check.hexdigest() != digest:
            raise DataflowError('INVALID_CONTRACT', 'staged artifact changed before publication')
        os.link(copy, target)
    finally:
        copy.unlink(missing_ok=True)


class RunArtifactStore:
    def __init__(self, *, root: Path, store_id: str, journal: "ArtifactAuthorityPort", bounds: "Bounds", readonly: bool = False,
                 reclamation_binding=None):
        from .lease import validate_reclamation_binding
        self._reclamation_binding = validate_reclamation_binding(reclamation_binding, store_id=store_id)
        if self._reclamation_binding is not None:
            from ..contracts.recovery_contract import document
            from ..contracts.dataflow import thaw_json
            document(thaw_json(self._reclamation_binding), maximum=bounds.max_control_bytes)
        self._bounds = bounds
        self._io_gate = StoreIOGate()
        self._resumed_storage_facts = None
        self._file_state = _open_files(root)
        self._writer_slot = False
        self._writer_lease = None
        self._writer_access = None
        self._writer_closed = False
        # Initial writer lease plus header/directory fsync; readonly bootstrap
        # only authenticates the header. Transfer the surviving writer slot.
        initial_slots = 2 if not readonly and journal is not None else 1
        initial_limit = self._acquire_files(initial_slots)
        try:
            self._initialize(root=root, store_id=store_id, journal=journal,
                             bounds=bounds, readonly=readonly)
            if (self._reclamation_binding is not None and
                    self._reclamation_binding['root_identity']['root_v2'] != self._lease_identity):
                self.close()
                raise DataflowError('FENCED', 'Artifact reclamation claim differs from the original root')
        except BaseException:
            _release_files(self._file_state,initial_slots,initial_limit)
            raise
        self._writer_slot = self._writer_lease is not None
        self._writer_limit = initial_limit
        _release_files(self._file_state,initial_slots - int(self._writer_slot),initial_limit,final=not self._writer_slot)

    def _initialize(self, *, root, store_id, journal, bounds, readonly):
        identifier(store_id)
        root = Path(root)
        if not root.is_absolute():
            raise DataflowError("INVALID_CONTRACT", "artifact store root must be absolute")
        _no_symlink(root)
        fresh = not root.exists()
        if not readonly:
            root.mkdir(parents=True, exist_ok=True)
        if not root.is_dir():
            raise DataflowError("INVALID_CONTRACT", "artifact store root is not a directory")
        _no_symlink(root)
        self._root = root
        self._readonly = readonly
        self._allocation_scope_id = None
        self.store_id = store_id
        self._journal = journal
        self._bounds = bounds
        self._writer_lease = None
        self._writer_access = None
        self._writer_closed = False
        from .lease import protocol_identity, journal_identity
        self._lease_identity = protocol_identity(root)
        self._protocol_required = self._lease_identity is not None
        original_protocol = getattr(journal, 'store_protocol', lambda: None)()
        if original_protocol is not None:
            original = journal_identity(original_protocol)
            if original_protocol[2] and self._lease_identity != original:
                raise DataflowError('FENCED', 'Published object header differs from original journal')
            self._lease_identity = original
            self._protocol_required = bool(original_protocol[2])
        if not readonly and journal is not None:
            from .lease import ObjectLease, held_exclusive, record_protocol
            # Another Action may be publishing this same original header or
            # briefly collecting proved retired material. Reuse the lease's
            # bounded shared-lock wait; acquiring it still validates the exact
            # original inode/header after waiting. Exclusive GC never waits.
            wait_ms = min(5000, bounds.timeout_ms)
            bind = getattr(journal, 'bind_store_lease', None)
            if bind is not None:
                import fcntl
                created = False
                if self._lease_identity is not None:
                    self._writer_lease = ObjectLease(root, expected=self._lease_identity, wait_ms=wait_ms)
                else:
                    try:
                        self._writer_lease = ObjectLease(root, create=True, exclusive=True,
                                                        protocol_version=2 if fresh else 1)
                        created = True
                    except FileExistsError:
                        self._writer_lease = ObjectLease(root, wait_ms=wait_ms)
                try:
                    if created:
                        with held_exclusive(self._writer_lease):
                            if fresh:
                                record_protocol(root, self._writer_lease.identity)
                            eligible = bind(self._writer_lease.identity, fresh=fresh)
                        fcntl.flock(self._writer_lease.fd, fcntl.LOCK_SH)
                    else:
                        eligible = bind(self._writer_lease.identity, fresh=fresh)
                    if eligible and protocol_identity(root) != self._writer_lease.identity:
                        raise DataflowError('FENCED', 'Registered store protocol header is missing or changed')
                    self._protocol_required = eligible or self._protocol_required
                except BaseException:
                    self.close()
                    raise
            else:
                try:
                    self._writer_lease = ObjectLease(root, expected=self._lease_identity, wait_ms=wait_ms)
                except FileNotFoundError:
                    if self._lease_identity is not None:
                        raise DataflowError('FENCED', 'Registered published object lease is missing')
                    pass  # Historical/non-native test stores are not GC eligible.
            if self._writer_lease is not None:
                if (self._lease_identity is not None and
                        self._lease_identity != self._writer_lease.identity):
                    self.close()
                    raise DataflowError('FENCED', 'Published object lease identity changed')
                self._lease_identity = self._writer_lease.identity
                self._share_writer_lease()
        self._objects = root / store_id / _OBJECTS
        self._staging = root / store_id / _STAGING
        try:
            if not readonly:
                self._objects.mkdir(parents=True, exist_ok=True)
                self._staging.mkdir(parents=True, exist_ok=True)
            _no_symlink(self._objects)
            _no_symlink(self._staging)
        except BaseException:
            self.close()
            raise

    @property
    def readonly(self) -> bool:
        """Return the original construction mode without I/O or new authority."""
        return self._readonly

    @property
    def allocation_scope_id(self) -> str | None:
        """Return this view's original allocation scope, or None for its parent."""
        return self._allocation_scope_id

    def with_journal(self, journal: "ArtifactAuthorityPort") -> "RunArtifactStore":
        """Borrow this physical writer with a fixed logical-work authority.

        The view opens no descriptor and acquires no second file allowance.
        Closing it never closes the original instance writer or program scratch.
        """
        self._check_writer_open()
        if getattr(self, '_writer_parent', None) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Artifact authority views cannot form ownership chains')
        from copy import copy
        view = copy(self)
        view._journal = journal
        view._writer_parent = self
        view._writer_lease = None
        view._writer_access = None
        view._writer_slot = False
        view.__dict__.pop('_arrow_payload_cache', None)
        return view

    def artifact(self, command: ArtifactCommand):
        """Forward through this view's original authority without reopening it.

        Closing a writer stops new growth and ownership. Existing publication
        settlement and cleanup keep their original reservation and may finish;
        the journal still authenticates every phase, owner and fixed purpose.
        """
        if type(command) is not ArtifactCommand:
            raise DataflowError('INVALID_CONTRACT', 'Artifact control needs the original command value')
        if self._readonly:
            raise DataflowError('FENCED', 'Historical artifact store has no mutation authority')
        if command.kind not in {'inspect', 'settle_staging', 'release_staging',
                                'unpin', 'release_closure', 'retire_scope'}:
            self._check_writer_open()
        scope = getattr(self, '_kernel_scope', None)
        if scope is not None and command.kind in {'begin_staging', 'grow_staging', 'prepare_staging', 'settle_staging', 'release_staging'}:
            from dataclasses import replace
            command = replace(command, kernel_scope=scope)
        return self._journal.artifact(command)

    def _check_writer_open(self):
        parent = getattr(self, '_writer_parent', None)
        if self._writer_closed or (parent is not None and parent._writer_closed):
            raise DataflowError('FENCED', 'Artifact writer scope is closed')

    def pause_checkpoint_storage(self, pause_id):
        """Yield this writer's original lease only after its real I/O exits.

        A pending attempt freezes new operations and must be retried or resumed
        with the same pause id. Nothing is closed/refunded on its behalf.
        The original journal separately authenticates the returned facts.
        """
        parent = getattr(self, '_writer_parent', None)
        if parent is not None:
            return parent.pause_checkpoint_storage(pause_id)
        self._check_writer_open()
        if self._readonly or self._lease_identity is None:
            raise DataflowError('FENCED', 'Checkpoint pause requires the original live writer')
        from ..contracts.checkpoint_storage_control import decode_checkpoint_storage_facts
        decode_checkpoint_storage_facts(dict(pause_id=pause_id, store_id=self.store_id,
            lease_identity=list(self._lease_identity), staging=[]), bounds=self._bounds)
        gate = self._io_gate
        gate.begin_pause(pause_id)
        with gate.lock:
            staging = [scratch.checkpoint_pause_identity() for scratch in list(gate.scratches.values())]
            staging.sort(key=lambda item: item['reservation_id'])
            facts = dict(pause_id=pause_id, store_id=self.store_id,
                         lease_identity=list(self._lease_identity), staging=staging)
            decode_checkpoint_storage_facts(facts, bounds=self._bounds)
            lease = self._writer_lease
            if lease is not None:
                lease.check()
                self._release_writer_lease()
                if self._writer_slot:
                    self._writer_slot = False
                    _release_files(self._file_state, 1, self._writer_limit)
            return facts

    def set_checkpoint_storage_wakeup(self, callback):
        """Notify the original control pump when real I/O drains a pending pause.

        A borrowed view uses the same physical gate. Only a weak bound method
        (or None to detach) is retained; this never creates a task or thread.
        The trusted callback only wakes the original work condition.
        """
        self._check_writer_open()
        self._io_gate.set_wakeup(callback)

    def resume_checkpoint_storage(self, pause_id):
        """Reacquire the exact original physical inode before reopening I/O."""
        parent = getattr(self, '_writer_parent', None)
        if parent is not None:
            return parent.resume_checkpoint_storage(pause_id)
        self._check_writer_open()
        gate = self._io_gate
        with gate.lock:
            if gate.pause_id is None and gate.last_resumed == pause_id and self._resumed_storage_facts is not None:
                self._writer_lease.check()
                return self._resumed_storage_facts
            if gate.pause_id != pause_id:
                raise DataflowError('FENCED', 'Checkpoint resume differs from the original pause')
            if self._writer_lease is None:
                from .lease import ObjectLease
                limit = self._acquire_files(1)
                try:
                    lease = ObjectLease(self.root, expected=self._lease_identity)
                except BaseException:
                    _release_files(self._file_state, 1, limit)
                    raise
                self._writer_lease, self._writer_slot, self._writer_limit = lease, True, limit
                try:
                    self._share_writer_lease()
                except BaseException:
                    self._release_writer_lease()
                    self._writer_slot = False
                    _release_files(self._file_state, 1, limit)
                    raise
            self._writer_lease.check()
            staging = sorted((scratch.checkpoint_pause_identity() for scratch in list(gate.scratches.values())),
                             key=lambda item: item['reservation_id'])
            facts = dict(pause_id=pause_id, store_id=self.store_id,
                         lease_identity=list(self._lease_identity), staging=staging)
            from ..contracts.checkpoint_storage_control import decode_checkpoint_storage_facts
            decode_checkpoint_storage_facts(facts, bounds=self._bounds)
            self._resumed_storage_facts = facts
            gate.resume(pause_id)
            return facts

    def scoped(self, allocation_scope_id, *, bounds, scope_proposal=None,
               checkpoint_id=None, checkpoint_capture_id=None, operator_candidate_id=None, operator_delivery_id=None):
        """Borrow the original writer for one fixed chunk or registered capture.

        This view survives release of its earlier logical-work view, while the
        physical parent still fences all writes. Its fixed purpose is validated
        by 15 in each original staging transaction, not granted by this wrapper.
        """
        from copy import copy
        from dataclasses import fields
        from demiflow.execution.contracts.dataflow import Bounds
        from demiflow.execution.storage.staging import (CheckpointArtifactPort, ChunkArtifactPort,
            OperatorCheckpointArtifactPort, OperatorTransportArtifactPort)
        self._check_writer_open()
        if (type(bounds) is not Bounds or any(getattr(bounds, field.name) > getattr(self._bounds, field.name)
                                              for field in fields(Bounds))):
            raise DataflowError('BUDGET_EXCEEDED', 'Artifact view cannot widen its original bounds')
        # Both views carry only a fixed purpose. Actual byte admission still
        # goes through the same 15 transaction with the original worker binding.
        ArtifactCommand(identity(['artifact-scope', allocation_scope_id, checkpoint_id, checkpoint_capture_id]),
            'begin_staging', None, self.store_id, 1, allocation_scope_id=allocation_scope_id,
            scope_proposal=scope_proposal, checkpoint_id=checkpoint_id, checkpoint_capture_id=checkpoint_capture_id,
            operator_candidate_id=operator_candidate_id, operator_delivery_id=operator_delivery_id)
        if operator_candidate_id is not None or operator_delivery_id is not None:
            if self._allocation_scope_id is not None or isinstance(self._journal, (
                    CheckpointArtifactPort, OperatorCheckpointArtifactPort, OperatorTransportArtifactPort)):
                raise DataflowError('FENCED', 'Operator save must borrow its original unscoped work writer')
            port = (OperatorCheckpointArtifactPort(self._journal, candidate_id=operator_candidate_id)
                    if operator_candidate_id is not None else
                    OperatorTransportArtifactPort(self._journal, delivery_id=operator_delivery_id))
        elif checkpoint_id is None:
            port = ChunkArtifactPort(self._journal, allocation_scope_id=allocation_scope_id,
                                     scope_proposal=scope_proposal)
        else:
            if scope_proposal is not None:
                raise DataflowError('INVALID_CONTRACT', 'Checkpoint capture cannot propose a new source scope')
            port = CheckpointArtifactPort(self._journal, allocation_scope_id=allocation_scope_id,
                checkpoint_id=checkpoint_id, checkpoint_capture_id=checkpoint_capture_id)
        view = copy(self)
        view._bounds = bounds
        view._journal = port
        view._allocation_scope_id = allocation_scope_id
        view._writer_parent = getattr(self, '_writer_parent', self)
        view._writer_lease, view._writer_slot = None, False
        view._writer_access = None
        view.__dict__.pop('_arrow_payload_cache', None)
        return view

    def for_kernel_spill(self, scope, *, bounds):
        """Borrow this writer for one sealed, shared kernel spill attribution.

        bounds may only narrow the original view. The original journal still
        authenticates current work/capture and checks both quotas atomically;
        this view creates no reservation, ledger, business authority or FD.
        """
        from copy import copy
        from dataclasses import fields
        from ..contracts.dataflow import Bounds
        from ..contracts.kernel_spill import freeze_kernel_spill_scope
        self._check_writer_open()
        if self._readonly:
            raise DataflowError('FENCED', 'Historical store cannot borrow kernel write authority')
        if type(bounds) is not Bounds or any(getattr(bounds, f.name) > getattr(self._bounds, f.name) for f in fields(Bounds)):
            raise DataflowError('BUDGET_EXCEEDED', 'Kernel view cannot widen original bounds')
        value = freeze_kernel_spill_scope(scope, bounds=bounds)
        old = getattr(self, '_kernel_scope', None)
        if old is not None and old != value:
            raise DataflowError('FENCED', 'Kernel view cannot change original attribution')
        view = copy(self)
        view._bounds, view._kernel_scope = bounds, value
        view._writer_parent = getattr(self, '_writer_parent', self)
        view._writer_lease, view._writer_slot = None, False
        view._writer_access = None
        view.__dict__.pop('_arrow_payload_cache', None)
        return view

    def spill_usage(self, *, bounds, deadline):
        """Read original deduplicated charges; overlapping categories grant no quota."""
        from ..contracts.kernel_spill import freeze_spill_usage
        scope = getattr(self, '_kernel_scope', None)
        if scope is None or bounds != self._bounds:
            raise DataflowError('INVALID_CONTRACT', 'Spill facts require the original kernel view and bounds')
        return freeze_spill_usage(self._journal.kernel_spill_usage(
            kernel_scope=scope, bounds=bounds, deadline=deadline), bounds=bounds)

    def for_checkpoint(self, cut_key):
        """Borrow a trusted driver view of the same candidate reservation."""
        from demiflow.execution.storage.staging import DriverArtifactPort
        if type(self._journal) is not DriverArtifactPort:
            raise DataflowError('FENCED', 'Only the original driver can borrow cut publication storage')
        return self.with_journal(self._journal.for_checkpoint(cut_key))

    def for_operator_restore(self, owner):
        """Borrow the original Driver writer for one active restore selection.

        Writes use existing actual byte admission. Selection retirement and
        typed dispatch custody make obsolete pages eligible for original GC.
        """
        from demiflow.execution.storage.staging import DriverArtifactPort
        if type(self._journal) is not DriverArtifactPort:
            raise DataflowError('FENCED', 'Only the original Driver can write restore material')
        return self.with_journal(self._journal.for_operator_restore(owner))

    def checkpoint_context(self):
        """Expose this fixed driver's internal cut purpose for original native state writes."""
        from demiflow.execution.storage.staging import DriverArtifactPort
        if type(self._journal) is not DriverArtifactPort:
            raise DataflowError('FENCED', 'A worker view cannot supply driver publication authority')
        return self._journal.checkpoint_context()

    def bind_driver_bounds(self, bounds: "Bounds") -> None:
        """Use the admitted action limits for both local files and journal reservations."""
        from demiflow.execution.storage.staging import DriverArtifactPort
        if (self._readonly or getattr(self, '_writer_parent', None) is not None
                or type(self._journal) is not DriverArtifactPort):
            raise DataflowError('FENCED', 'Only the original driver store can bind action bounds')
        self._check_writer_open()
        self._journal.bind_bounds(bounds)
        with self._file_state.lock:
            if self._writer_slot and self._writer_limit != bounds.max_open_files:
                limits = self._file_state.limits
                limits[self._writer_limit] -= 1
                if not limits[self._writer_limit]:
                    del limits[self._writer_limit]
                self._writer_limit = bounds.max_open_files
                limits[self._writer_limit] = limits.get(self._writer_limit, 0) + 1
            self._bounds = bounds

    # Conservative simultaneous artifact FDs, including physical lease and
    # native-journal metadata access while staging is open. Not process RLIMIT:
    # resource-provider sockets/SQLite connections retain their original owner.
    READ_FILES = 2
    PUT_FILES = 5
    SCRATCH_FILES = 3

    @property
    def open_file_slots(self):
        with self._file_state.lock:
            return self._file_state.used

    def _remaining_files_locked(self, maximum):
        maximum = min(maximum,*self._file_state.limits) if self._file_state.limits else maximum
        return maximum - self._file_state.used

    def available_file_slots(self, *, maximum=None):
        """Effective remaining window of every live view; snapshot, not a grant."""
        maximum = self._bounds.max_open_files if maximum is None else min(_file_count(maximum),self._bounds.max_open_files)
        with self._file_state.lock:
            return max(0,self._remaining_files_locked(maximum))

    def file_window(self, *, maximum):
        """Expose file costs and shared remaining slots without granting capacity."""
        if type(maximum) is not int or not 0 <= maximum < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Artifact file maximum must be a finite nonnegative integer')
        return ArtifactFileWindow(self.available_file_slots(maximum=maximum),
                                  self.READ_FILES, self.PUT_FILES, self.SCRATCH_FILES)

    def require_file_slots(self, count, *, maximum=None):
        _file_count(count)
        maximum = self._bounds.max_open_files if maximum is None else min(_file_count(maximum),self._bounds.max_open_files)
        with self._file_state.lock:
            if count > self._remaining_files_locked(maximum):
                raise DataflowError('BUDGET_EXCEEDED', 'Artifact open file budget is insufficient')

    def _acquire_files(self, count):
        _file_count(count)
        with self._file_state.lock:
            limit = self._bounds.max_open_files
            if count > self._remaining_files_locked(limit):
                raise DataflowError('BUDGET_EXCEEDED', 'Artifact open file budget is insufficient')
            self._file_state.used += count
            self._file_state.limits[limit] = self._file_state.limits.get(limit,0)+1
            return limit

    @contextmanager
    def file_slots(self, count):
        limit = self._acquire_files(count)
        try:
            yield
        finally:
            _release_files(self._file_state,count,limit)

    @contextmanager
    def access_scope(self):
        """Share one live root lease during a bounded synchronous operation.

        Nested reads and journal calls still verify the original header and
        live inode. Each object keeps its own byte/lease checks. This borrows
        one existing FD slot and grants no publication or collection authority.
        The caller must finish its nested I/O before leaving this scope.
        """
        from .lease import shared_access
        with self._io_gate.operation(), self.file_slots(1), shared_access(
                self._root, self._lease_identity, require_protocol=self._protocol_required):
            yield

    @store_operation
    def native_owner_lease(self, *, deadline=None):
        """Hold the original root within this store's FD and I/O lifetime.

        A finite monotonic ``deadline`` allows a shared reader to wait at most
        five seconds for maintenance, within the caller's remaining budget.
        Omission retains fail-fast acquisition. Waiting never changes identity.
        """
        import math
        import time
        from .lease import ObjectLease
        wait_ms = 0
        if deadline is not None:
            if type(deadline) not in (int, float) or not math.isfinite(deadline):
                raise DataflowError('INVALID_CONTRACT', 'Root lease needs a finite monotonic deadline')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Root lease deadline expired')
            wait_ms = min(5000, self._bounds.timeout_ms, max(1, int(remaining * 1000)))
        limit = self._acquire_files(1)
        state = self._file_state
        self._io_gate.retain_native_lease()
        def release():
            _release_files(state, 1, limit)
            self._io_gate.release_native_lease()
        try:
            lease = ObjectLease(self.root, expected=self._lease_identity,
                                on_close=release, wait_ms=wait_ms)
        except BlockingIOError as exc:
            release()
            if deadline is not None:
                raise DataflowError('CAPACITY_PENDING',
                    'Published object maintenance exceeded the reader wait budget', retryable=True) from exc
            raise
        except BaseException:
            release()
            raise
        if deadline is not None and time.monotonic() >= deadline:
            lease.close()
            raise DataflowError('DEADLINE_EXCEEDED', 'Root lease deadline expired')
        return lease

    @property
    def root(self) -> Path:
        return self._root

    @property
    def reclamation_binding(self):
        return self._reclamation_binding

    @contextmanager
    def _object_access(self, ref, *, object_lease=None, root_lease=None, deadline=None):
        """Borrow a verified content descriptor within the caller's FD window."""
        from .lease import ObjectFileLease, protocol_identity
        path = self._reference_path(ref)
        if object_lease is not None:
            _no_symlink(path)
            if type(object_lease) is not ObjectFileLease or object_lease.size != ref.size_bytes:
                raise DataflowError('INVALID_CONTRACT', 'Artifact read has a different object lease')
            object_lease.check(path=path)
            yield object_lease
            return
        # Read the actual header under the surrounding root SH. A readonly
        # view created before capability binding must not bypass v2 locks.
        if root_lease is None:
            _no_symlink(path)
        physical = root_lease.identity if root_lease is not None else protocol_identity(self._root)
        if len(physical or ()) != 5:
            if root_lease is not None:
                _no_symlink(path)
            yield None  # v1 retains its original quiescent root protocol.
            return
        import math
        import time
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
            raise DataflowError('INVALID_CONTRACT', 'Object lease needs a finite monotonic deadline')
        delay = .001
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Artifact inspection exceeded its original maintenance deadline')
            try:
                lease = ObjectFileLease(path=path, expected_size=ref.size_bytes,
                                        content_digest=ref.digest, root_lease=root_lease)
                break
            except DataflowError as error:
                if deadline is None or error.code != 'CAPACITY_PENDING' or not error.retryable:
                    raise
                # No read/publication has occurred and the failed probe closed
                # its FD. Only the original finite inspection may wait for GC.
                time.sleep(min(delay, max(0, deadline - time.monotonic())))
                delay = min(.01, delay * 2)
        try:
            yield lease
        finally:
            lease.close()

    def _object_path(self, ref: ArtifactRef) -> Path:
        path = self._reference_path(ref)
        _no_symlink(path)
        return path

    def _reference_path(self, ref: ArtifactRef) -> Path:
        # Pure reference checks precede access. A newly opened ObjectFileLease
        # validates the entire path once, immediately before opening its FD.
        identifier(ref.digest)
        identifier(ref.store_id)
        identifier(ref.key)
        if ref.store_id != self.store_id:
            raise DataflowError("INVALID_CONTRACT", "artifact belongs to another store domain")
        if ref.key != ref.digest:
            raise DataflowError("INVALID_CONTRACT", "artifact key must be its content digest")
        return self._objects / ref.key

    def _staging_operation(self) -> str:
        return secrets.token_hex(32)

    def scratch(self, *, max_bytes, max_io_bytes, stage_id=None, operation_id=None):
        """Borrow bounded random-access scratch from this store's authority."""
        from demiflow.execution.storage.scratch import KernelScratch
        self._check_writer_open()
        if operation_id is None and getattr(self, '_kernel_scope', None) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Kernel scratch requires its original operation_id')
        if operation_id is not None:
            ArtifactCommand(operation_id, 'begin_staging', None, self.store_id, 1)
            if stage_id is not None and stage_id != operation_id:
                raise DataflowError('FENCED', 'Scratch retry changed its original operation')
        return KernelScratch(self, max_bytes=max_bytes, max_io_bytes=max_io_bytes,
                             stage_id=stage_id, operation_id=operation_id)

    def object_uri(self, ref: ArtifactRef) -> str:
        """Local business locator for an already authenticated run artifact."""
        return self._object_path(ref).as_uri()

    @store_operation
    def closed_staging_bytes(self, stage_id, settlement):
        from .lease import shared_access
        from .staging import closed_staging_bytes
        try:
            with shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required):
                return closed_staging_bytes(self._root, self.store_id, stage_id, settlement)
        except (OSError, DataflowError):
            return None

    @store_operation
    def put(self, chunks: Iterator[bytes], *, max_bytes: int, media_type: str, operation_id=None) -> ArtifactRef:
        """Publish bounded immutable bytes; operation_id resumes the same admission.

        A kernel view requires a stable operation_id. Unknown outcomes retain
        its original staging evidence and charge for retry or reconciliation.
        """
        from .lease import shared_access
        self._check_writer_open()
        if self._readonly:
            raise DataflowError('FENCED', 'Historical artifact store is read-only')
        self.require_file_slots(self.PUT_FILES)
        with self.file_slots(1), shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required):
            if operation_id is None and getattr(self, '_kernel_scope', None) is not None:
                raise DataflowError('INVALID_CONTRACT', 'Kernel publication requires its original operation_id')
            if operation_id is not None:
                from .operation_retry import put
                if type(max_bytes) is not int or not 0 < max_bytes <= self._bounds.max_spill_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Retry publication requires its bounded original extent')
                ArtifactCommand(operation_id, 'begin_staging', None, self.store_id, min(max_bytes, 65536))
                with self.file_slots(2):
                    return put(self, chunks, max_bytes=max_bytes, media_type=media_type, operation_id=operation_id)
            return self._put(chunks, max_bytes=max_bytes, media_type=media_type)

    def _put(self, chunks, *, max_bytes, media_type):
        # Owner plus fsync/journal inspection headroom. The data FD is counted
        # only while open, so same-thread settlement inspection is not double
        # charged against a closed staging data descriptor.
        with self.file_slots(2):
            return self._put_owned(chunks,max_bytes=max_bytes,media_type=media_type)

    def _put_owned(self, chunks, *, max_bytes, media_type):
        if self._readonly:
            raise DataflowError("FENCED", "historical artifact store is read-only")
        if type(max_bytes) is not int or max_bytes <= 0:
            raise DataflowError("INVALID_CONTRACT", "max_bytes must be a positive int")
        # A caller's upper bound is not a request to allocate that entire
        # amount. Enforce both ceilings on actual bytes before each write.
        max_bytes = min(max_bytes, self._bounds.max_spill_bytes)
        if type(media_type) is not str or not media_type:
            raise DataflowError("INVALID_CONTRACT", "media_type must be a nonempty string")
        operation_id = self._staging_operation()
        reserved = min(max_bytes, 64 * 1024)
        from .staging import StagingLease, staging_paths
        owner, pending = staging_paths(self._root, self.store_id, operation_id)
        lease = StagingLease.create(owner)
        staging = None
        begun = settled = prepared = False
        digest = hashlib.sha256()
        size = 0
        try:
            try:
                self.artifact(ArtifactCommand(operation_id, 'begin_staging', None, self.store_id, reserved))
            except RecoveryContractError:
                # A native transaction rejection is a definite non-admission.
                # Transport/unknown failures retain the inode for reconciliation.
                lease.remove()
                raise
            begun = True
            with self.file_slots(1):
                descriptor = _create_staging(pending)
                staging = pending
                with os.fdopen(descriptor, "wb") as stream:
                    for chunk in chunks:
                        if type(chunk) is not bytes:
                            raise DataflowError("INVALID_CONTRACT", "artifact chunks must be bytes")
                        size += len(chunk)
                        if size > max_bytes:
                            raise DataflowError("BUDGET_EXCEEDED", "artifact exceeds max_bytes")
                        if size > reserved:
                            # Admission precedes every write beyond the owned extent.
                            # Do not reserve an entire source/spill ceiling up front.
                            from demiflow.execution.storage.staging import grow_staging
                            reserved = grow_staging(self, operation_id,
                                reserved=reserved, required=size, maximum=max_bytes,
                                spill_budget=self._bounds.max_spill_bytes)
                        with memoryview(chunk) as view:
                            for offset in range(0, len(view), _MAX_CHUNK_BYTES):
                                with view[offset:offset + _MAX_CHUNK_BYTES] as part:
                                    digest.update(part)
                                    stream.write(part)
                        # A generator may construct its next bounded image when
                        # advanced. No previous chunk/view may remain resident.
                        del chunk, view
                    stream.flush()
                    os.fsync(stream.fileno())
            hex_digest = digest.hexdigest()
            ref = ArtifactRef(digest=hex_digest, size_bytes=size, store_id=self.store_id,
                              key=hex_digest, media_type=media_type)
            prepared = True  # An unknown prepare/publication reply must keep its charge.
            self._publish_staged(operation_id, staging, ref)
            staging = None
            settled = True
            return ref
        finally:
            try:
                if staging is not None:
                    staging.unlink(missing_ok=True)
                    _sync_directory(self._staging)
                if begun and not prepared:
                    try:
                        self.artifact(ArtifactCommand(identity([operation_id, 'release']),
                            'release_staging', None, operation_id, 0))
                        settled = True
                    except BaseException:
                        # Unknown authority retains its original charge and lease
                        # inode evidence for a later driver reconciliation.
                        pass
                if settled:
                    lease.remove()
            finally:
                lease.close()

    def _publish_staged(self, operation_id, staging, ref, *, chunk_bytes=None):
        """Publish the already fsynced, admitted staged inode through the original authority."""
        from .staging import staging_paths
        if staging != staging_paths(self._root, self.store_id, operation_id)[1]:
            raise DataflowError('FENCED', 'Artifact publication differs from the owned staging path')
        command = ArtifactCommand(identity([operation_id, 'prepare']),
            'prepare_staging', ref, operation_id, ref.size_bytes)
        deadline = None
        delay = .001
        while True:
            try:
                self.artifact(command)
                break
            except DataflowError as error:
                if error.code != 'CAPACITY_PENDING':
                    raise
                # GC won the original claim before this publication. Keep
                # the already fsynced staged inode and its reservation; retry
                # only the same idempotent prepare after retirement/admission.
                # The bounded failure wire carries this code; it does not
                # transport arbitrary context or a retryable attribute.
                import time
                if deadline is None:
                    deadline = time.monotonic() + min(5, self._bounds.timeout_ms / 1000)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DataflowError('DEADLINE_EXCEEDED',
                        'Artifact publication waited beyond its original maintenance budget') from error
                time.sleep(min(delay, remaining))
                delay = min(.01, delay * 2)
        target = self._object_path(ref)
        try:
            try:
                os.link(staging, target)
            except OSError as error:
                if error.errno != errno.EXDEV:
                    raise
                # Reparenting is refused here. A published object needs no copy and is verified like a
                # lost race; otherwise publish through a checked copy beside the target.
                if target.exists():
                    raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(target)) from None
                with self.file_slots(1):
                    _publish_copy(staging, target, size=ref.size_bytes, digest=ref.digest, chunk_bytes=chunk_bytes)
        except FileExistsError:
            _no_symlink(target)
            if (target.stat().st_size != ref.size_bytes
                    or _file_digest(target, max_bytes=ref.size_bytes, chunk_bytes=chunk_bytes) != ref.digest):
                raise DataflowError('INVALID_CONTRACT', 'content digest collision on publish')
        _sync_directory(self._objects)
        staging.unlink()
        _sync_directory(self._staging)
        self.artifact(ArtifactCommand(identity([operation_id, 'settle']),
            'settle_staging', ref, operation_id, ref.size_bytes))

    @store_iterator
    def read(self, ref: ArtifactRef, *, max_bytes: int, chunk_bytes: int | None = None) -> Iterator[bytes]:
        from .lease import shared_access
        # This lease covers the generator's actual FD lifetime, including yield.
        with self.file_slots(self.READ_FILES), shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required) as root_lease:
            yield from self._read(ref, max_bytes=max_bytes, chunk_bytes=chunk_bytes, root_lease=root_lease)

    @store_operation
    def read_into(self, ref: ArtifactRef, destination: bytearray) -> None:
        """Verify one artifact in its caller's admitted buffer, including on resume."""
        from .lease import shared_access
        if type(destination) is not bytearray or len(destination) != ref.size_bytes:
            raise DataflowError("INVALID_CONTRACT", "Artifact destination must match its sealed size")
        with self.file_slots(self.READ_FILES), shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required) as root_lease:
            for _ in self._read(ref, max_bytes=max(1, ref.size_bytes), destination=destination, root_lease=root_lease):
                pass

    def _read(self, ref, *, max_bytes, chunk_bytes=None, destination=None, object_lease=None, root_lease=None):
        if type(max_bytes) is not int or max_bytes <= 0:
            raise DataflowError("INVALID_CONTRACT", "max_bytes must be a positive int")
        if ref.size_bytes > max_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "artifact is larger than max_bytes")
        maximum_chunk = min(_MAX_CHUNK_BYTES, max(1, self._bounds.max_row_bytes))
        if chunk_bytes is None:
            chunk_bytes = maximum_chunk
        elif type(chunk_bytes) is not int or not 1 <= chunk_bytes <= maximum_chunk:
            raise DataflowError('INVALID_CONTRACT', 'read chunk_bytes must be within the original chunk bound')
        try:
            with self._object_access(ref, object_lease=object_lease, root_lease=root_lease) as lease:
                fd = lease.fd if lease is not None else os.open(self._object_path(ref), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
                try:
                    held = os.fstat(fd)
                    if not stat.S_ISREG(held.st_mode):
                        raise DataflowError('INVALID_CONTRACT', 'Artifact object is not a regular file')
                    if held.st_size != ref.size_bytes:
                        raise DataflowError('CORRUPT_ARTIFACT', 'artifact size differs from its reference')
                    os.lseek(fd, 0, os.SEEK_SET)
                    target = memoryview(destination) if destination is not None else None
                    try:
                        with os.fdopen(fd, 'rb', buffering=0, closefd=False) as stream:
                            digest, total = hashlib.sha256(), 0
                            while True:
                                remaining = ref.size_bytes - total
                                count = min(chunk_bytes, remaining) if remaining else 1
                                if target is None or not remaining:
                                    chunk = stream.read(count)
                                else:
                                    part = target[total:total + count]
                                    chunk = part[:stream.readinto(part)]
                                if not chunk:
                                    break
                                total += len(chunk)
                                if total > ref.size_bytes:
                                    raise DataflowError('CORRUPT_ARTIFACT', 'artifact grew beyond its reference')
                                digest.update(chunk)
                                yield chunk
                                del chunk
                            if total != ref.size_bytes or digest.hexdigest() != ref.digest:
                                raise DataflowError('CORRUPT_ARTIFACT', 'artifact bytes do not match its reference')
                            if lease is not None:
                                lease.check()
                    finally:
                        if target is not None:
                            target.release()
                finally:
                    if lease is None:
                        os.close(fd)
        except FileNotFoundError as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'artifact is definitely absent') from exc
        except OSError as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'artifact cannot be inspected: ' + type(exc).__name__) from exc

    @store_operation
    def inspect(self, ref: ArtifactRef, *, deadline=None) -> bool:
        from .lease import shared_access
        with self.file_slots(self.READ_FILES), shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required) as root_lease:
            return self._inspect(ref, root_lease=root_lease, deadline=deadline)

    def _inspect(self, ref, *, object_lease=None, root_lease=None, deadline=None):
        try:
            with self._object_access(ref, object_lease=object_lease, root_lease=root_lease, deadline=deadline) as lease:
                path = lease.path if lease is not None else self._object_path(ref)
                if path.stat().st_size != ref.size_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'artifact size differs from its reference')
                if _file_digest(path, max_bytes=ref.size_bytes, object_lease=lease, deadline=deadline) != ref.digest:
                    raise DataflowError('CORRUPT_ARTIFACT', 'artifact bytes do not match its reference')
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise DataflowError("UNKNOWN_EFFECT", "artifact cannot be inspected: " + type(exc).__name__)
        return True

    @store_operation
    def retain(self, ref: ArtifactRef, *, owner: str) -> None:
        self._check_writer_open()
        from .lease import shared_access
        with self.file_slots(self.READ_FILES), shared_access(self._root, self._lease_identity, require_protocol=self._protocol_required) as root_lease:
            try:
                with self._object_access(ref, root_lease=root_lease) as lease:
                    if not self._inspect(ref, object_lease=lease):
                        raise DataflowError('UNKNOWN_EFFECT', 'Cannot pin an absent artifact')
                    self._retain(ref, owner=owner)
            except FileNotFoundError as exc:
                raise DataflowError('UNKNOWN_EFFECT', 'Cannot pin an absent artifact') from exc

    @store_operation
    def object_signature(self, ref):
        """Identify the current readable local object without opening its payload."""
        from demiflow.execution.storage.artifact_proof import ArtifactProofs
        path = self._object_path(ref)
        try:
            metadata = path.stat()
        except FileNotFoundError:
            return None
        if (not stat.S_ISREG(metadata.st_mode) or metadata.st_size != ref.size_bytes
                or not os.access(path, os.R_OK, effective_ids=True)):
            return None
        return ArtifactProofs.signature(metadata)

    def reusable_signature(self, ref, *, witness):
        """Establish that a later write cannot share the timestamp of the checksum pass."""
        import time
        stamp = self.object_signature(ref)
        if stamp is None:
            return None
        now = time.time_ns()
        # Artifacts precede their publication. A later ctime already observed on the
        # same filesystem proves its clock has advanced past this object's write tick.
        # Otherwise apply the same conservative age window as ArtifactProofs.verify.
        if witness and stamp[0] == witness[0] and stamp[-1] < witness[-1] <= now:
            return stamp
        return stamp if stamp[-1] < now - 2_000_000_000 else None

    @store_operation
    def retain_observed(self, ref, *, owner, observe, chunk_bytes):
        """Share the existing pin's checksum pass with a bounded content observer."""
        self._check_writer_open()
        from .lease import shared_access
        try:
            with self.file_slots(self.READ_FILES), shared_access(self._root, self._lease_identity,
                    require_protocol=self._protocol_required) as root_lease, self._object_access(ref, root_lease=root_lease) as lease:
                verified = False
                def verified_chunks():
                    nonlocal verified
                    yield from self._read(ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=chunk_bytes, object_lease=lease)
                    verified = True
                chunks = verified_chunks()
                try:
                    observe(chunk for chunk in chunks)
                    # A reader may decline its optional proof, but a pin always verifies every byte.
                    for _ in chunks:
                        pass
                finally:
                    chunks.close()
                if not verified:
                    raise DataflowError('INVALID_CONTRACT', 'Cannot pin an unverified artifact')
                self._retain(ref, owner=owner)
        except FileNotFoundError as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'Cannot pin an absent artifact') from exc

    def _retain(self, ref, *, owner):
        if self._readonly:
            raise DataflowError("FENCED", "historical artifact store is read-only")
        from ..contracts.dataflow import ArtifactCommand
        identifier(owner)
        self._object_path(ref)
        operation_id = hashlib.sha256(("pin:" + _pin_identity(ref, owner)).encode()).hexdigest()
        self.artifact(ArtifactCommand(operation_id=operation_id, kind="pin", ref=ref,
                                               owner=owner, size_bytes=ref.size_bytes))

    @store_operation
    def retain_closure(self, ref: ArtifactRef, *, owner: str):
        """Acquire all typed material reachable from the original root."""
        self._check_writer_open()
        return self._closure_command('retain_closure', ref, owner)

    @store_operation
    def release_closure(self, ref: ArtifactRef, *, owner: str):
        """Release this root's membership through its original owner port."""
        return self._closure_command('release_closure', ref, owner)

    def _closure_command(self, kind, ref, owner):
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow import ArtifactCommand
        if self._readonly:
            raise DataflowError('FENCED', 'Historical artifact store is read-only')
        identifier(owner)
        self._object_path(ref)
        operation_id = identity([kind, asdict(ref), owner, None])
        return self.artifact(ArtifactCommand(operation_id, kind, ref, owner, 0))

    @store_operation
    def release(self, ref: ArtifactRef, *, owner: str) -> None:
        if self._readonly:
            raise DataflowError("FENCED", "historical artifact store is read-only")
        from ..contracts.dataflow import ArtifactCommand
        identifier(owner)
        self._object_path(ref)
        operation_id = hashlib.sha256(("unpin:" + _pin_identity(ref, owner)).encode()).hexdigest()
        self.artifact(ArtifactCommand(operation_id=operation_id, kind="unpin", ref=ref,
                                               owner=owner, size_bytes=ref.size_bytes))

    @store_operation
    def release_materialized(self, ref, *, owner):
        if self._readonly:
            raise DataflowError('FENCED', 'Historical artifact store is read-only')
        self._object_path(ref)
        self._journal.release_materialized(ref, owner=owner)

    @store_operation
    def release_materialized_closure(self, ref, *, owner):
        """Retire this result handle's original closure after its action ends."""
        from .staging import DriverArtifactPort
        if self._readonly or type(self._journal) is not DriverArtifactPort:
            raise DataflowError('FENCED', 'Materialized closure release requires its original driver port')
        identifier(owner)
        self._object_path(ref)
        self._journal.release_materialized_closure(ref, owner=owner)

    def _share_writer_lease(self):
        # Bootstrap/resume acquired a real SH descriptor. Let transactions and
        # reads on this thread borrow it instead of rediscovering the remote
        # filesystem for every operation. Existing scopes keep their own shares.
        from .lease import retain_shared_lease
        access = retain_shared_lease(self._writer_lease)
        self._writer_lease = access.__enter__()
        self._writer_access = access

    def _release_writer_lease(self):
        lease, self._writer_lease = self._writer_lease, None
        access, self._writer_access = self._writer_access, None
        if access is not None:
            access.__exit__(None, None, None)
        elif lease is not None:
            lease.close()

    def close(self):
        # Seal publication before cleanup: a failing cache must not leave a
        # live writer or prevent release of its original lease/file charge.
        self._writer_closed = True
        error = None
        cache = getattr(self, '_arrow_payload_cache', None)
        if cache is not None:
            try:
                cache.close()
            except BaseException as exc:
                error = exc
        # Read-only/result handles may still read explicitly rooted history.
        # New publications require a new active store owner.
        try:
            self._release_writer_lease()
        except BaseException as exc:
            if error is None:
                error = exc
        finally:
            if self._writer_slot:
                self._writer_slot = False
                try:
                    _release_files(self._file_state,1,self._writer_limit)
                except BaseException as exc:
                    if error is None:
                        error = exc
        if error is not None:
            raise error

    def __del__(self):
        if getattr(self, '_writer_lease', None) is not None:
            self.close()


def _release_files(state, count, limit, *, final=True):
    with state.lock:
        state.used -= count
        if final:
            state.limits[limit] -= 1
            if not state.limits[limit]:
                del state.limits[limit]
        if state.used < 0:
            raise RuntimeError('Artifact file window released twice')


def _pin_identity(ref: ArtifactRef, owner: str) -> str:
    from demiflow.execution.contracts.recovery_contract import identity
    return identity({"digest": ref.digest, "store_id": ref.store_id, "key": ref.key, "owner": owner})


def _file_digest(path: Path, *, max_bytes: int, object_lease=None, deadline=None, chunk_bytes=None) -> str:
    from .lease import ObjectFileLease
    import time
    if chunk_bytes is not None and (type(chunk_bytes) is not int or chunk_bytes <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Artifact hashing requires a positive chunk window')
    window = min(65536 if deadline is not None else _MAX_CHUNK_BYTES, chunk_bytes or _MAX_CHUNK_BYTES)
    digest, total = hashlib.sha256(), 0
    own = object_lease is None
    if own:
        object_lease = ObjectFileLease(path=path, expected_size=path.lstat().st_size)
    try:
        object_lease.check(path=path)
        fd = object_lease.fd
        os.lseek(fd, 0, os.SEEK_SET)
        with os.fdopen(fd, 'rb', buffering=0, closefd=False) as stream:
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Artifact inspection exceeded its original maintenance deadline')
                chunk = stream.read(min(window, max_bytes - total + 1))
                if deadline is not None and time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Artifact inspection exceeded its original maintenance deadline')
                if not chunk:
                    break
                total += len(chunk)
                if total > max_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Artifact grew beyond its reference')
                digest.update(chunk)
                del chunk
        object_lease.check(path=path)
    finally:
        if own:
            object_lease.close()
    return digest.hexdigest()


def readonly_run_store(directory, *, store_id, bounds, journal=None):
    """Single adjustable v3 read point (W007/W008).

    Builds the run-rooted artifact store and read bounds used to load a v3 sealed
    dataflow. The root is the writer's .dataflow-store directory and the domain
    comes from its authenticated artifact reference. Reading history creates no
    directories, reservations or journal writes.
    A caller already holding the same run journal may borrow its scoped read
    connection. The store still receives no writer authority or journal owner.
    """
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.contracts.record_codec import admit_workspace, decode_metadata, metadata_bytes
    from .lease import journal_identity, validate_reclamation_binding
    class BindingRead:
        # The journal probes SQL byte length before returning text to Python.
        # This uses the caller's original read window, without a new account.
        def reserve_raw(self, size):
            if type(size) is not int or not 0 <= size <= min(65536, bounds.max_control_bytes):
                raise DataflowError('BUDGET_EXCEEDED', 'Historical store binding exceeds original control budget')
            admit_workspace(6 * size + 4096, bounds)
            self.raw_size = size

        def decode(self, raw):
            value = decode_metadata(raw.encode(), bounds, retained=6 * self.raw_size + 4096)
            # The validator freezes and canonicalizes the same bounded claim.
            admit_workspace(3 * metadata_bytes(value) + 6 * self.raw_size + 4096, bounds)
            return value

    if journal is None:
        journal = RunJournal(directory)
    elif type(journal) is not RunJournal or journal.directory.absolute() != Path(directory).absolute():
        raise DataflowError('FENCED', 'Historical store reader requires the same original run journal')
    protocol = journal.dataflow_gc_protocol()
    binding = validate_reclamation_binding(journal.source_binding(
        identity(['artifact-reclamation-binding-v1', store_id]), memory_admission=BindingRead()), store_id=store_id)
    # The durable observation is descriptive, not a new collector permission.
    # Even without a reclamation capability, original v2 reads keep object SH.
    store = RunArtifactStore(root=Path(directory).absolute() / ".dataflow-store", store_id=store_id,
                             journal=None, bounds=bounds, readonly=True, reclamation_binding=binding)
    try:
        if protocol is not None and protocol[2]:
            expected = journal_identity(protocol)
            if store._lease_identity != expected:
                raise DataflowError('FENCED', 'Historical artifact root differs from its original journal')
            store._lease_identity, store._protocol_required = expected, True
        return store
    except BaseException:
        store.close()
        raise
