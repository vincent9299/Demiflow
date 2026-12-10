"""Physical readers/writers and GC share one permanent, journal-bound inode.

The lock is not a liveness database. Only the original RunJournal records the
protocol and reclamation intents. A missing/replaced/legacy lock proves nothing.
"""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import secrets
import stat
import threading
import time
from collections.abc import Mapping
from types import MappingProxyType

from ..contracts.dataflow_errors import DataflowError

_LOCAL = threading.local()
NAME = '.published-objects.lock'
HEADER = '.published-objects.v1'


def validate_reclamation_binding(binding, *, store_id):
    """Freeze a closed provider claim; this does not attest its capabilities."""
    from ..contracts.recovery_contract import identifier, identity, document, RecoveryContractError
    if binding is None:
        return None
    try:
        identifier(store_id)
        if not isinstance(binding, Mapping) or set(binding) != {
                'reclamation_protocol', 'root_identity', 'capability_digest'}:
            raise ValueError('binding fields')
        protocol, root = binding['reclamation_protocol'], binding['root_identity']
        if protocol != 'shared-posix-object-lease-v1' or not isinstance(root, Mapping) or set(root) != {
                'schema', 'provider_id', 'store_id', 'host_ids', 'root_v2', 'object_identity', 'semantics'}:
            raise ValueError('provider protocol or root fields')
        if (root['schema'] != 'demiflow.shared_posix_reclamation.v1' or root['store_id'] != store_id
                or root['object_identity'] != 'root_nonce_inode_digest_v1'):
            raise ValueError('root binding')
        identifier(root['provider_id'])
        hosts = root['host_ids']
        if type(hosts) not in (list, tuple) or not 0 < len(hosts) <= 1024:
            raise ValueError('host count')
        for host in hosts:
            identifier(host)
        if list(hosts) != sorted(set(hosts)):
            raise ValueError('hosts must be ordered and unique')
        original = validate_identity(root['root_v2'])
        if len(original) != 5:
            raise ValueError('root protocol must be v2')
        semantics = root['semantics']
        if not isinstance(semantics, Mapping) or set(semantics) != {
                'stable_cross_host_identifiers', 'coherent_flock', 'atomic_link', 'atomic_rename', 'durable_fsync'}:
            raise ValueError('provider semantics fields')
        if any(value is not True for value in semantics.values()):
            raise ValueError('provider must declare every required semantic')
        root = {**root, 'host_ids': list(hosts), 'root_v2': list(original), 'semantics': dict(semantics)}
        plain = dict(reclamation_protocol=protocol, root_identity=root,
                     capability_digest=binding['capability_digest'])
        document(plain, maximum=65536)  # Closed shape has depth at most four.
        if plain['capability_digest'] != identity([protocol, root]):
            raise ValueError('capability digest')
        root.update(host_ids=tuple(hosts), root_v2=original, semantics=MappingProxyType(dict(semantics)))
        return MappingProxyType({**plain, 'root_identity': MappingProxyType(root)})
    except (KeyError, TypeError, ValueError, RecoveryContractError) as exc:
        raise DataflowError('INVALID_CONTRACT', 'Invalid artifact reclamation binding') from exc


@contextmanager
def collector_domain(journal, *, store_id, bounds, deadline,
                     action_id=None, allocation_scope_id=None):
    """Hold the actual root after authenticating its original host observation.

    The journal selects the original action's fact; 08 observes this process's
    real host. Neither a declaration nor a caller-supplied DomainProof grants
    physical access. The original publication transaction must still validate
    its own scope and fact before any deletion or refund.
    """
    import math
    from contextlib import closing
    from ..contracts.dataflow import ArtifactRef, Bounds, _json_map
    from ..contracts.dataflow_codec import decode_wire_document
    from ..contracts.errors import UnprovenGC
    from ..contracts.record_codec import admit_workspace
    from ..contracts.recovery_contract import identity
    from ..hosts.store_capabilities import collector_host_id
    from .objects import readonly_run_store

    if (type(bounds) is not Bounds or type(deadline) not in (float, int)
            or not math.isfinite(deadline) or deadline <= 0
            or (action_id is None) == (allocation_scope_id is None)):
        raise DataflowError('INVALID_CONTRACT', 'Collector requires original bounds, deadline and action or scope')

    def check_time():
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Collector exhausted its original maintenance deadline')

    check_time()
    with closing(readonly_run_store(journal.directory, store_id=store_id, bounds=bounds)) as store:
        binding = store.reclamation_binding
        if binding is None:
            raise UnprovenGC('Collector lacks an original reclamation binding')
        original = binding['root_identity']['root_v2']
        host = collector_host_id(binding, deadline=deadline)
        maximum = min(65536, bounds.max_control_bytes, bounds.max_resident_bytes // 32)
        # The SQL query caps bytes before decode; retain room for its validated
        # source fact, typed proof and original bounded challenge read together.
        admit_workspace(16 * maximum + 4096, bounds)
        fact = journal.artifact_domain_proof(store_id=store_id, host_id=host,
            action_id=action_id, allocation_scope_id=allocation_scope_id, max_bytes=maximum)
        check_time()
        challenge = ArtifactRef(**fact['challenge_ref'])
        proof = decode_wire_document(fact['proof'], type_name='DomainProof', bounds=bounds)
        if (not proof.durable or not proof.online_reclamation
                or (proof.host_id, proof.store_id, proof.challenge_digest) != (host, store_id, challenge.digest)
                or (challenge.store_id, challenge.key, challenge.size_bytes, challenge.media_type)
                != (store_id, challenge.digest, 32, 'application/octet-stream')
                or proof.namespace_digest != identity([store_id, list(original)])
                or validate_reclamation_binding(dict(reclamation_protocol=proof.reclamation_protocol,
                    root_identity=proof.root_identity, capability_digest=proof.capability_digest),
                    store_id=store_id) != binding):
            raise UnprovenGC('Collector proof differs from its original root and capability')
        with store.file_slots(1), shared_access(store.root, original, require_protocol=True) as lease:
            # read() holds the actual challenge object SH and validates all its
            # bytes. The root's nonce/identity remains locked through the caller.
            with closing(store.read(challenge, max_bytes=32, chunk_bytes=32)) as chunks:
                for _ in chunks:
                    check_time()
            lease.check()
            check_time()
            # This is the existing thread's physical-lease scope, not a second
            # registry of durable facts. SQL consumers re-read their own fact.
            previous = getattr(_LOCAL, 'collectors', {})
            key = (str(store.root), store_id, host)
            fact = _json_map(fact, 'Original collector domain fact')
            _LOCAL.collectors = {**previous, key: (lease, deadline, fact)}
            try:
                yield store, binding, host
            finally:
                _LOCAL.collectors = previous


def collector_fact_here(root, *, store_id, host_id):
    """Project this thread's original verified fact while its root is held.

    Nested JSON is frozen. Journal consumers compare their transaction's
    original document with thaw_json(result); this getter does no SQL or I/O
    discovery and never invents a new observation deadline.
    """
    root = Path(root).absolute()
    entry = getattr(_LOCAL, 'collectors', {}).get((str(root), store_id, host_id))
    if entry is None:
        raise DataflowError('FENCED', 'No original collector observation is held here')
    lease, deadline, fact = entry
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Collector exhausted its original maintenance deadline')
    if not shared_here(root, lease.identity):
        raise DataflowError('FENCED', 'Collector lost its original root lease')
    lease.check()
    return fact


class ObjectFileLease:
    """Lock the actual content descriptor, independent of the run-wide lease.

    EX is a physical observation only. The original journal must separately
    authorize reclamation; owning this descriptor never permits a refund.
    """
    def __init__(self, *, path, expected_size, exclusive=False, expected_inode=None,
                 expected_object_version=None, content_digest=None, root_lease=None):
        from .objects import _no_symlink
        self.fd = None
        if type(expected_size) is not int or expected_size < 0 or type(exclusive) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Invalid artifact object lease extent')
        if expected_inode is not None and (type(expected_inode) is not tuple or len(expected_inode) != 2
                or any(type(value) is not int or value < 0 for value in expected_inode)):
            raise DataflowError('INVALID_CONTRACT', 'Invalid artifact object inode witness')
        if content_digest is not None and (type(content_digest) is not str or len(content_digest) != 64
                or any(c not in '0123456789abcdef' for c in content_digest)):
            raise DataflowError('INVALID_CONTRACT', 'Artifact object digest is not canonical')
        if expected_object_version is not None and content_digest is None:
            raise DataflowError('INVALID_CONTRACT', 'Artifact object version needs its original content digest')
        self.path, self.size, self.exclusive = Path(path), expected_size, exclusive
        self.content_digest, self.object_version = content_digest, None
        self.root_identity = self.root = self.store_id = None
        self._root_lease = root_lease
        _no_symlink(self.path)
        if content_digest is not None:
            from ..contracts.recovery_contract import identifier
            if (self.path.parent.name not in ('objects', 'gc') or
                    self.path.parent.name == 'objects' and self.path.name != content_digest):
                raise DataflowError('FENCED', 'Artifact object path differs from its original content')
            self.root, self.store_id = self.path.parents[2], identifier(self.path.parents[1].name)
            if root_lease is not None:
                if type(root_lease) is not ObjectLease or root_lease.path.parent != self.root or root_lease.fd is None:
                    raise DataflowError('FENCED', 'Artifact object has no matching root lease')
                root_lease.check()
                self.root_identity = root_lease.identity
            else:
                # Standalone physical probes read the bounded header before
                # opening the content descriptor. Store reads borrow root SH.
                self.root_identity = protocol_identity(self.root)
            if self.root_identity is None or len(self.root_identity) != 5:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Artifact object version requires the original v2 root')
        fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        try:
            held = os.fstat(fd)
            if not stat.S_ISREG(held.st_mode):
                raise DataflowError('INVALID_CONTRACT', 'Artifact object is not a regular file')
            try:
                fcntl.flock(fd, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise DataflowError('CAPACITY_PENDING', 'Artifact object has a live physical lease', retryable=True) from exc
            self.fd, self.inode = fd, (held.st_dev, held.st_ino)
            if expected_inode is not None and self.inode != expected_inode:
                raise DataflowError('FENCED', 'Artifact object inode differs from its original witness')
            if self.root_identity is not None:
                # A borrowed root descriptor already pins the authenticated
                # filesystem. Match the content's local device to it; only a
                # standalone probe needs another filesystem observation.
                same_filesystem = (held.st_dev == self._root_lease._root_local[0]
                    if self._root_lease is not None else os.fstatvfs(fd).f_fsid == self.root_identity[1])
                if not same_filesystem:
                    raise DataflowError('FENCED', 'Artifact object shared root version changed')
            if content_digest is not None:
                from ..contracts.recovery_contract import identity
                self.object_version = identity(['artifact-object-v1', self.root_identity,
                    self.store_id, content_digest, held.st_ino, expected_size])
            if expected_object_version is not None and expected_object_version != self.object_version:
                raise DataflowError('FENCED', 'Artifact object version differs from its original witness')
            self.check()
        except BaseException:
            self.fd = None
            os.close(fd)
            raise

    def check(self, *, path=None, require_visible=True):
        if self.fd is None:
            raise DataflowError('FENCED', 'Artifact object lease is closed')
        held = os.fstat(self.fd)
        if not stat.S_ISREG(held.st_mode) or (held.st_dev, held.st_ino) != self.inode:
            raise DataflowError('FENCED', 'Artifact object lease inode changed')
        if held.st_size != self.size:
            raise DataflowError('CORRUPT_ARTIFACT', 'artifact size differs from its reference')
        if self.root_identity is not None:
            if self._root_lease is not None:
                if self._root_lease.fd is None:
                    raise DataflowError('FENCED', 'Artifact object original root lease closed')
                self._root_lease.check()
            else:
                # A borrowed original root check already validates this same
                # directory inode/device. Standalone objects perform it here.
                root_stat = self.root.lstat()
                if (not stat.S_ISDIR(root_stat.st_mode)
                        or root_stat.st_ino != self.root_identity[2]
                        or root_stat.st_dev != self.inode[0]):
                    raise DataflowError('FENCED', 'Artifact object shared root version changed')
        if require_visible:
            try:
                visible = (self.path if path is None else Path(path)).lstat()
            except FileNotFoundError as exc:
                raise DataflowError('FENCED', 'Artifact object lease path disappeared') from exc
            if not stat.S_ISREG(visible.st_mode) or (visible.st_dev, visible.st_ino) != self.inode:
                raise DataflowError('FENCED', 'Artifact object lease path changed')

    def close(self):
        if self.fd is not None:
            fd, self.fd = self.fd, None
            os.close(fd)

    def __del__(self):
        self.close()


@contextmanager
def held_object_exclusive(lease):
    """Expose only this thread's original, still-held content EX to 15."""
    if (type(lease) is not ObjectFileLease or not lease.exclusive or lease.object_version is None
            or lease._root_lease is None):
        raise DataflowError('FENCED', 'Object reconciliation needs its original versioned EX lease')
    lease.check()
    key = (str(lease.root), lease.store_id, lease.content_digest)
    old = getattr(_LOCAL, 'object_exclusive', {})
    if key in old:
        raise DataflowError('FENCED', 'Object reconciliation already has a physical owner')
    _LOCAL.object_exclusive = {**old, key: lease}
    try:
        yield lease
    finally:
        _LOCAL.object_exclusive = old


def exclusive_object_here(root, store_id, digest, object_version, *, path=None, removed=False):
    lease = getattr(_LOCAL, 'object_exclusive', {}).get((str(Path(root)), store_id, digest))
    if lease is None or lease.fd is None or lease.object_version != object_version:
        return False
    lease.check(path=path, require_visible=not removed)
    # Hardlinks could retain physical bytes after unlink; refund only a fully
    # unlinked inode, and take a tombstone only on an original unique object.
    if os.fstat(lease.fd).st_nlink != (0 if removed else 1):
        raise DataflowError('FENCED', 'Artifact object has a different physical link count')
    return True


def object_lease_proof(lease, *, binding, creator_host):
    """Project actual held EX facts under an already authenticated provider claim.

    The caller still verifies the bytes and 08's live domain probe. This does
    not certify a provider, retire a scope, or replace the original GC intent.
    """
    from ..contracts.recovery_contract import identifier, identity
    if type(lease) is not ObjectFileLease or lease.object_version is None:
        raise DataflowError('FENCED', 'Object proof requires its original versioned descriptor')
    binding = validate_reclamation_binding(binding, store_id=lease.store_id)
    identifier(creator_host)
    if (binding is None or binding['root_identity']['root_v2'] != lease.root_identity
            or creator_host not in binding['root_identity']['host_ids']):
        raise DataflowError('FENCED', 'Object proof lacks its actual authenticated host and root')
    if not exclusive_object_here(lease.root, lease.store_id, lease.content_digest, lease.object_version):
        raise DataflowError('FENCED', 'Object proof has no original held EX owner')
    return dict(schema='demiflow.object_lease_proof.v1', capability_digest=binding['capability_digest'],
        lock_domain=identity(['artifact-lock-domain-v1', binding['reclamation_protocol'], lease.root_identity]),
        object_version=lease.object_version, creator_host=creator_host)


def validate_identity(value):
    """v1 is host-local; v2 is a shared filesystem object, never a host dev_t.

    Keep the established header filename so old readers fail closed on v2,
    rather than treating a new store as a legacy namespace with no protocol.
    """
    if type(value) not in (list, tuple):
        raise ValueError('invalid lease identity')
    value = tuple(value)
    if len(value) == 2 and all(type(v) is int and v >= 0 for v in value):
        return value
    if (len(value) == 5 and value[0] == 2 and type(value[0]) is int
            and all(type(v) is int and v >= 0 for v in value[1:4])
            and type(value[4]) is str and len(value[4]) == 32
            and all(c in '0123456789abcdef' for c in value[4])):
        return value
    raise ValueError('unsupported lease identity version or fields')


def journal_identity(protocol):
    """Read the original protocol row without upgrading any historical fact."""
    if len(protocol) == 3:
        return validate_identity(protocol[:2])
    if len(protocol) != 4 or type(protocol[3]) is not str:
        raise DataflowError('FENCED', 'Published object journal protocol is invalid')
    try:
        value = validate_identity(json.loads(protocol[3]))
        if len(value) != 5 or value[3] != protocol[1]:
            raise ValueError('journal inode binding differs')
        return value
    except (ValueError, TypeError) as exc:
        raise DataflowError('FENCED', 'Published object journal identity is invalid') from exc


def _shared_identity(root, fd, local, nonce):
    # f_fsid is the filesystem identity, unlike st_dev's host-local mount number.
    # Both the root and the lock object are pinned: copying a run/header elsewhere
    # cannot turn that copy into the originally journal-bound lock.
    root = Path(root)
    if os.pread(fd, 33, 0) != nonce.encode('ascii'):
        raise DataflowError('FENCED', 'Published object nonce differs from original lock')
    root_stat = root.lstat()
    if not stat.S_ISDIR(root_stat.st_mode):
        raise DataflowError('FENCED', 'Published object root is not a directory')
    fsid = os.fstatvfs(fd).f_fsid
    if fsid != os.statvfs(root).f_fsid:
        raise DataflowError('FENCED', 'Published object lock and root are on different filesystems')
    # This descriptor pins its filesystem until close. Re-observing filesystem
    # statistics on every check can block a journal transaction on remote I/O;
    # subsequent checks need only verify the same local root, descriptor and
    # nonce. Local device numbers never enter the cross-host identity.
    root_local = (root_stat.st_dev, root_stat.st_ino)
    after = root.lstat()
    if root_local != (after.st_dev, after.st_ino) or root_stat.st_dev != local[0]:
        raise DataflowError('FENCED', 'Published object root changed during acquisition')
    return validate_identity((2, fsid, root_stat.st_ino, local[1], nonce)), root_local


def protocol_identity(root):
    path = Path(root) / HEADER
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    try:
        held = os.fstat(fd)
        if not stat.S_ISREG(held.st_mode) or held.st_size > 256:
            raise DataflowError('FENCED', 'Published object protocol header is not bounded regular metadata')
        with os.fdopen(fd, 'rb', closefd=False) as stream:
            raw = stream.read(257)
        visible, after = path.lstat(), os.fstat(fd)
        signature = lambda info: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        if signature(held) != signature(after) or signature(visible) != signature(after):
            raise DataflowError('FENCED', 'Published object protocol header changed while reading')
        value = json.loads(raw)
        if len(raw) > 256 or type(value) is not list:
            raise ValueError('invalid lease header')
        return validate_identity(value)
    except (ValueError, TypeError, OSError) as exc:
        raise DataflowError('FENCED', 'Published object protocol header is invalid') from exc
    finally:
        os.close(fd)


def record_protocol(root, identity):
    """Physical evidence only; the native journal alone decides eligibility."""
    identity = validate_identity(identity)
    old = protocol_identity(root)
    if old is not None:
        if old != tuple(identity):
            raise DataflowError('FENCED', 'Published object protocol identity changed')
        return
    from .objects import _sync_directory
    path = Path(root) / HEADER
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        os.write(fd, json.dumps(list(identity), separators=(',', ':')).encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    _sync_directory(Path(root))


def exclusive_here(root):
    lease = getattr(_LOCAL, 'exclusive', {}).get(str(Path(root)))
    if lease is None:
        return False
    lease.check()
    return True


def inode(path, fd, *, size=0):
    visible, held = path.lstat(), os.fstat(fd)
    if (not stat.S_ISREG(held.st_mode) or held.st_nlink != 1 or held.st_size != size
            or (visible.st_dev, visible.st_ino) != (held.st_dev, held.st_ino)
            or not stat.S_ISREG(visible.st_mode)):
        raise DataflowError('FENCED', 'Published object lease inode changed')
    return held.st_dev, held.st_ino


class ObjectLease:
    def __init__(self, root, *, create=False, exclusive=False, expected=None, on_close=None,
                 wait_ms=0, protocol_version=2):
        from .objects import _no_symlink, _sync_directory
        self.fd = None
        self._on_close = on_close
        if type(wait_ms) is not int or not 0 <= wait_ms <= 5000 or (exclusive and wait_ms):
            raise ValueError('Only shared object leases may wait, for at most 5000 ms')
        if type(protocol_version) is not int or protocol_version not in (1, 2):
            raise ValueError('Unsupported object lease protocol version')
        self.path = Path(root) / NAME
        self.waited = False
        _no_symlink(self.path)
        flags = os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC
        if create:
            flags |= os.O_CREAT | os.O_EXCL
        fd = os.open(self.path, flags, 0o600)
        try:
            deadline = None
            while True:
                try:
                    fcntl.flock(fd, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if not wait_ms:
                        raise
                    self.waited = True
                    now = time.monotonic()
                    if deadline is None:
                        deadline = now + wait_ms / 1000
                    remaining = deadline - now
                    if remaining <= 0:
                        raise
                    time.sleep(min(.005, remaining))
            physical = protocol_identity(root)
            expected = validate_identity(expected) if expected is not None else physical
            if physical is not None and expected is not None and physical != expected:
                reason = ('Published object protocol changed while waiting' if self.waited
                          else 'Published object protocol differs from original journal')
                raise DataflowError('FENCED', reason)
            if create:
                if physical is not None:
                    raise DataflowError('FENCED', 'Cannot recreate a registered published object lease')
                local = inode(self.path, fd)
                if protocol_version == 2:
                    nonce = secrets.token_hex(16)
                    if os.write(fd, nonce.encode('ascii')) != 32:
                        raise OSError('Incomplete published object lock nonce')
                    os.fsync(fd)
                    local = inode(self.path, fd, size=32)
                    self.identity, self._root_local = _shared_identity(root, fd, local, nonce)
                else:
                    self.identity = local
            elif expected is not None and len(expected) == 5:
                if physical != expected:
                    raise DataflowError('FENCED', 'Published object shared protocol header is missing')
                local = inode(self.path, fd, size=32)
                self.identity, self._root_local = _shared_identity(root, fd, local, expected[4])
            else:
                self.identity = inode(self.path, fd)  # Preserve v1's exact, host-local meaning.
            if expected is not None and self.identity != expected:
                raise DataflowError('FENCED', 'Published object lease differs from original journal')
            if create:
                _sync_directory(self.path.parent)
            self.fd = fd
        except BaseException:
            os.close(fd)
            raise

    def check(self):
        local = inode(self.path, self.fd, size=32 if len(self.identity) == 5 else 0)
        if len(self.identity) == 5:
            root = self.path.parent.lstat()
            if (not stat.S_ISDIR(root.st_mode)
                    or (root.st_dev, root.st_ino) != self._root_local
                    or local != (self._root_local[0], self.identity[3])
                    or os.pread(self.fd, 33, 0) != self.identity[4].encode('ascii')):
                raise DataflowError('FENCED', 'Published object lease identity changed')
        elif local != self.identity:
            raise DataflowError('FENCED', 'Published object lease identity changed')

    def close(self):
        if self.fd is not None:
            fd, self.fd = self.fd, None
            try:
                os.close(fd)
            finally:
                if self._on_close is not None:
                    callback,self._on_close = self._on_close,None
                    callback()

    def __del__(self):
        self.close()


@contextmanager
def shared_access(root, expected=None, *, require_protocol=False, wait_ms=0):
    root = Path(root)
    if exclusive_here(root):
        yield _LOCAL.exclusive[str(root)]
        return
    physical = protocol_identity(root)
    if require_protocol and physical is None:
        raise DataflowError('FENCED', 'Registered published object protocol header is missing')
    if expected is not None and physical is not None and tuple(expected) != physical:
        raise DataflowError('FENCED', 'Published object protocol differs from original identity')
    expected = expected if expected is not None else physical
    if not hasattr(_LOCAL, 'shared'):
        _LOCAL.shared = ({}, threading.RLock())
    leases, lock = _LOCAL.shared
    key = str(root)
    with lock:
        entry = leases.get(key)
        if entry is not None and physical is not None and entry[0].identity == physical == tuple(expected):
            entry[0].check()
            entry[1] += 1
        else:
            entry = None
    if entry is not None:
        # Iterators may overlap and exit in either order, including finalization
        # on another thread. Every scope retains the actual FD until its exit.
        try:
            yield entry[0]
        finally:
            _release_shared(leases, lock, key, entry)
        return
    try:
        lease = ObjectLease(root, expected=expected, wait_ms=wait_ms)
    except FileNotFoundError:
        if expected is not None:
            raise DataflowError('FENCED', 'Registered published object lease is missing')
        # Legacy stores remain usable, but their journal is never GC eligible.
        yield None
        return
    except BlockingIOError as exc:
        if wait_ms:
            raise DataflowError('CAPACITY_PENDING',
                'Published object maintenance exceeded the journal wait budget', retryable=True) from exc
        raise DataflowError('FENCED', 'Published objects are being reconciled') from exc
    try:
        if lease.waited:
            current = protocol_identity(root)
            # The first writer registers the header while holding this very
            # inode exclusively. A metadata reader may have observed no header
            # before waiting. Accept only that first registration, verified by
            # ObjectLease against the held inode/root/nonce after acquisition.
            # An existing identity (including an explicit journal identity)
            # can never be replaced or downgraded by this path.
            first_registration = (physical is None and expected is None
                                  and current == lease.identity)
            if current != physical and not first_registration:
                raise DataflowError('FENCED', 'Published object protocol changed while waiting')
    except BaseException:
        lease.close()
        raise
    with retain_shared_lease(lease) as shared:
        yield shared


@contextmanager
def retain_shared_lease(lease):
    """Transfer an already acquired SH descriptor into the existing owners.

    The caller must first finish EX bootstrap and downgrade to SH. Every owner
    retains a reference, so closing a writer cannot close an active reader's
    descriptor, including when its finalizer runs on another thread.
    """
    if not hasattr(_LOCAL, 'shared'):
        _LOCAL.shared = ({}, threading.RLock())
    leases, lock = _LOCAL.shared
    key, entry = str(lease.path.parent), None
    try:
        lease.check()
        with lock:
            previous = leases.get(key)
            if previous is not None and previous[0].identity == lease.identity:
                previous[0].check()
                previous[1] += 1
                entry = previous
                lease.close()
            else:
                entry = [lease, 1]
                leases[key] = entry
        yield entry[0]
    finally:
        if entry is None:
            lease.close()
        else:
            _release_shared(leases, lock, key, entry)


def _release_shared(leases, lock, key, entry):
    with lock:
        entry[1] -= 1
        if not entry[1]:
            if leases.get(key) is entry:
                del leases[key]
            entry[0].close()


def shared_here(root, expected):
    """Observe this thread's actual root SH/EX, never a caller's claim."""
    key = str(Path(root))
    lease = getattr(_LOCAL, 'exclusive', {}).get(key)
    if lease is not None:
        lease.check()
        return lease.identity == tuple(expected)
    state = getattr(_LOCAL, 'shared', None)
    if state is None:
        return False
    leases, lock = state
    with lock:
        entry = leases.get(key)
        if entry is None or entry[0].identity != tuple(expected):
            return False
        entry[0].check()
        return True


@contextmanager
def held_exclusive(lease):
    root = lease.path.parent
    old = getattr(_LOCAL, 'exclusive', {})
    _LOCAL.exclusive = {**old, str(root): lease}
    try:
        yield lease
        lease.check()
    finally:
        _LOCAL.exclusive = old


@contextmanager
def exclusive_access(root, expected):
    root = Path(root)
    physical = protocol_identity(root)
    if physical != tuple(expected):
        raise DataflowError('FENCED', 'GC physical header differs from original journal')
    lease = ObjectLease(root, exclusive=True, expected=expected)
    try:
        with held_exclusive(lease):
            yield lease
    finally:
        lease.close()
