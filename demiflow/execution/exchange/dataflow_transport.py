"""Instance-scoped D11 transports with bounded original-owner lifetimes.

No business code runs on the I/O threads. Admission, borrowed body release and
producer release remain three distinct facts at the original delivery boundary.
"""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import islice
import array
import contextlib
import ctypes
import errno
import fcntl
import hashlib
import json
import mmap
import os
import queue
import secrets
import select
import socket
import struct
import tempfile
import threading
import time
import weakref

from ..contracts.dataflow import BufferBlock, Record, TransportEndpoint, thaw_json
from ..contracts.buffer_layout import (borrow_records, layout_bytes, retained_buffer_bytes,
    validate_buffer_layout, buffer_transport_residency, _shared_backing_owner)
from ..contracts.transport import endpoint_document, endpoint_from_document, validate_peer_locator, validate_probe_descriptor
from ..contracts.record_codec import record_body_facts, retained_records_bytes
from ..contracts.dataflow_errors import DataflowError
from .native_holdings import release_or_defer

MAX_PEER_BATCH = 32
_REGISTRY = weakref.WeakValueDictionary()
_REGISTRY_LOCK = threading.Lock()
_CAPABILITY_CACHE = {}
# Linux UAPI values also support Python builds that omit these names.
_ADD_SEALS = getattr(fcntl, "F_ADD_SEALS", 1033)
_GET_SEALS = getattr(fcntl, "F_GET_SEALS", 1034)
_SEALS = 0x0008 | 0x0004 | 0x0002 | 0x0001
# AF_UNIX names have a small kernel limit, so the descriptor rendezvous lives in the short OS directory.
_RENDEZVOUS_ROOT = '/tmp'


def _memfd(name):
    native = getattr(os, 'memfd_create', None)
    if native is not None:
        return native(name, 0x0001 | 0x0002)
    # Some supported Python builds omit memfd/fcntl names while the host's
    # libc and kernel implement the Linux ABI. This is still the same carrier.
    libc = ctypes.CDLL(None, use_errno=True)
    create = getattr(libc, 'memfd_create', None)
    if create is None:
        raise OSError(errno.ENOSYS, 'host has no memfd implementation')
    create.argtypes, create.restype = (ctypes.c_char_p, ctypes.c_uint), ctypes.c_int
    fd = create(name.encode(), 0x0001 | 0x0002)
    if fd < 0:
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number))
    return fd


def _probe_shared_memory():
    """Probe the real local Linux primitive, closing every temporary resource.

    This capability is not pair authorization; 08 still performs the two-ended
    descriptor transfer under the original capacity reader record.

    Descriptors travel over a private AF_UNIX rendezvous in the short OS
    directory. A sandbox may deny that socket family or that directory (the
    development sandbox does both); such a process offers TCP only.
    """
    fd = mapping = None
    try:
        fd = _memfd('demiflow-capability')
        os.ftruncate(fd, 1)
        mapping = mmap.mmap(fd, 1, access=mmap.ACCESS_WRITE)
        mapping[0] = 17
        mapping.close(); mapping = None
        fcntl.fcntl(fd, _ADD_SEALS, _SEALS)
        mapping = mmap.mmap(fd, 1, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
        if not (mapping[0] == 17 and fcntl.fcntl(fd, _GET_SEALS) & _SEALS == _SEALS):
            return False
        with tempfile.TemporaryDirectory(prefix='demiflow-peer-', dir=_RENDEZVOUS_ROOT) as directory:
            rendezvous = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                rendezvous.bind(os.path.join(directory, 'probe.sock'))
            finally:
                rendezvous.close()
        return True
    except OSError as error:
        if error.errno not in (errno.ENOSYS, errno.EOPNOTSUPP, errno.EPERM, errno.EACCES, errno.EINVAL):
            raise
        return False
    finally:
        if mapping is not None: mapping.close()
        if fd is not None: os.close(fd)


def shared_memory_supported():
    """Cache a fully cleaned local primitive probe for this actual process."""
    pid = os.getpid()
    with _REGISTRY_LOCK:
        if pid not in _CAPABILITY_CACHE:
            result = _probe_shared_memory()
            _CAPABILITY_CACHE.clear()  # A fork must not reuse a parent's result.
            _CAPABILITY_CACHE[pid] = result
        return _CAPABILITY_CACHE[pid]


def _fail(code, message):
    raise DataflowError(code, message)


def _deadline(milliseconds):
    if type(milliseconds) is not int or milliseconds <= 0:
        _fail('INVALID_CONTRACT', 'transport deadline must be a positive duration')
    return time.monotonic() + milliseconds / 1000


def _remaining(deadline):
    value = deadline - time.monotonic()
    if value <= 0:
        _fail('DEADLINE_EXCEEDED', 'transport operation reached its deadline')
    return value


class _PeerDisconnected(ConnectionError):
    """An incomplete immutable transport read, never a business retry."""


def _read(sock, size, *, chunk_bytes=65536, deadline=None):
    # A single admitted backing allocation, without an accumulator/join copy.
    if type(chunk_bytes) is not int or chunk_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'read chunk_bytes must be a positive int')
    if deadline is not None:
        _remaining(deadline)
    body = bytearray(size)
    try:
        offset = 0
        while offset < size:
            if deadline is not None:
                sock.settimeout(_remaining(deadline))
            amount = min(chunk_bytes, size - offset)
            count = sock.recv_into(memoryview(body)[offset:offset + amount], amount)
            if not count:
                raise _PeerDisconnected('peer closed an incomplete data frame')
            offset += count
        if deadline is not None:
            _remaining(deadline)
        return body
    except BaseException:
        # The caller releases the original receive reservation on failure.
        # A retained exception must not keep its unaccounted partial body.
        body = None
        raise


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def _hash(layout, buffers):
    digest = hashlib.sha256()
    if layout is not None:
        digest.update(layout_bytes(layout))
    for view in buffers:
        digest.update(view)
    return digest.hexdigest()


def _packing(layout, sizes):
    offsets, total = [], 0
    for index, size in enumerate(sizes):
        alignment = 1 if layout is None else layout['buffers'][index]['alignment']
        total = (total + alignment - 1) // alignment * alignment
        offsets.append(total)
        total += size
    return tuple(offsets), total


def _native_residency(layout, *, backing_bytes, shared_backing, direct_output):
    from ..contracts.record_codec import metadata_structure_bound
    return buffer_transport_residency(backing_bytes=backing_bytes,
        layout_encoded_bytes=len(layout_bytes(layout)),
        layout_resident_bytes=metadata_structure_bound(layout),
        buffer_count=len(layout['buffers']), shared_backing=shared_backing,
        direct_output=direct_output)


def peer_batch_limit(locator):
    value = locator.get('max_batch_records', 1)
    return value if type(value) is int and 1 <= value <= MAX_PEER_BATCH else 1


def select_transport(*, mode, producer, consumer, format, size_bytes, offers,
                     direct_ready, independent_progress, shared_allowed,
                     shared_budget_fits, tcp_budget_fits, shm_min_bytes, requirement='any'):
    """Choose only from observed endpoints and already admitted preparation."""
    if mode in ('durable_incremental', 'finite_sealed'):
        return 'artifact'
    if consumer is None:
        return 'pending'
    if type(producer) is not TransportEndpoint or type(consumer) is not TransportEndpoint:
        _fail('INVALID_CONTRACT', 'transport selection requires observed endpoints')
    from demiflow.execution.contracts.transport_requirements import validate_transport_pair
    validate_transport_pair(requirement, producer, consumer, shared_allowed=shared_allowed)
    available = set(offers) & set(producer.carriers) & set(consumer.carriers)
    if requirement != 'any':
        available.discard('tcp')
    if format not in producer.formats or format not in consumer.formats:
        return 'pending'
    same_process = producer.host_id == consumer.host_id and producer.process_key == consumer.process_key
    if same_process and shared_allowed:
        if direct_ready and not independent_progress and 'local_ref' in available:
            return 'local_ref'
        if 'local_channel' in available:
            return 'local_channel'
    same_domain = (producer.host_id == consumer.host_id and producer.sharing_domain is not None
                   and producer.sharing_domain == consumer.sharing_domain)
    if (same_domain and shared_allowed and shared_budget_fits
            and (size_bytes >= shm_min_bytes or 'tcp' not in available)
            and 'shm' in available and format != 'records'):
        return 'shm'
    if tcp_budget_fits and 'tcp' in available and format != 'records':
        return 'tcp'
    return 'pending'


@dataclass
class _Stored:
    body: object
    format: str
    layout: object
    views: tuple
    charge: int
    rows: int
    encoded: int
    offers: tuple
    digest: str | None
    fd: int | None = None
    mapping: object = None
    file_grant: object = None
    offsets: tuple = ()
    packed_size: int = 0
    readers: set = None
    sending: int = 0
    retiring: bool = False
    probe_reader: tuple | None = None
    adopted_output: object = None
    snapshot_pins: int = 0

    def __post_init__(self):
        self.readers = set()


@dataclass
class _Borrow:
    producer: tuple
    source_key: str
    core: object
    views: tuple
    charge: int
    callback: object
    cleanup: object
    ready: bool = False
    closed: bool = False
    draining: bool = False
    cleanup_resident_bytes: int = 0
    shared_backing: bool = False
    owner_ref: object = None
    layout: object = None
    format: str | None = None
    snapshot_pins: int = 0
    roots: int = 0
    exported_metadata: int = 0


class _BorrowOwner:
    """The only lifetime root shared by all derived zero-copy views."""
    def __init__(self, entry):
        self.entry = entry


class BorrowedBlock:
    def __init__(self, transport, token, owner, body, format, held_bytes):
        self._transport, self._token, self._owner = transport, token, owner
        self.body, self.format, self.held_bytes = body, format, held_bytes
        with transport._lock:
            owner.entry.roots += 1
            transport._holding_changed()
            try:
                transport._account_native()
            except BaseException:
                owner.entry.roots -= 1
                transport._holding_changed()
                self.body = self._owner = None
                raise
        self._root_finalizer = weakref.finalize(self, release_or_defer, transport, self._release_root, owner.entry)

    @staticmethod
    def _release_root(transport, entry):
        entry.roots -= 1

    def bind_release(self, callback):
        self._transport._bind_release(self._token, callback)

    def retain(self):
        """Take an independent root of this exact borrow, without another read/ACK."""
        with self._transport._lock:
            if self._owner is None or self._owner.entry.closed:
                _fail('FENCED', 'closed borrow cannot acquire another hold')
            return BorrowedBlock(self._transport, self._token, self._owner,
                                 self.body, self.format, self.held_bytes)

    def matches_peer(self, locator):
        """Match original immutable body identity, not the receiver's current work."""
        producer = validate_peer_locator(locator)
        with self._transport._lock:
            owner = self._owner
            return (owner is not None and not owner.entry.closed
                    and owner.entry.producer == producer.identity
                    and owner.entry.source_key == locator['key']
                    and self.format == locator['format'])

    def close(self):
        # Dropping the root is not proof that an extracted array/memoryview died.
        with self._transport._lock:
            changed = self._owner is not None
            self.body = None
            self._owner = None
            if changed:
                self._root_finalizer()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def _record_body_views(records):
    """Only standard validated Record body types expose native backing spans."""
    import numpy as np
    import pyarrow as pa
    from ..contracts.buffer_layout import BufferRowRef
    views, pending, seen = [], [record.inline for record in records], set()
    while pending:
        value = pending.pop()
        if id(value) in seen:
            continue
        seen.add(id(value))
        if type(value) is BufferRowRef:
            # Every row keeps the complete block alive. Its same views need
            # enter this physical union only once, regardless of row count.
            if id(value.block) not in seen:
                seen.add(id(value.block))
                views.extend(value.block.buffers)
        elif type(value) in (bytes, np.ndarray, memoryview):
            if type(value) is not np.ndarray or value.flags.c_contiguous:
                views.append(memoryview(value))
        elif isinstance(value, Mapping):
            pending.extend(value.values())
        elif type(value) in (tuple, list):
            pending.extend(value)
        elif isinstance(value, (pa.Array, pa.ChunkedArray)):
            arrays = value.chunks if isinstance(value, pa.ChunkedArray) else (value,)
            for array in arrays:
                views.extend(memoryview(buffer) for buffer in array.buffers() if buffer is not None)
    return tuple(views)


class PeerBuffers:
    def __init__(self, *, bounds, host='127.0.0.1', store=None, endpoint=None,
                 admitted_peers=None, shared_min_bytes=1 << 20, serve=True, local_receiver=None):
        if type(shared_min_bytes) is not int or shared_min_bytes <= 0:
            _fail('INVALID_CONTRACT', 'shared threshold must be positive')
        if admitted_peers is not None:
            if (not isinstance(admitted_peers, Mapping)
                    or len(admitted_peers) > bounds.max_pending_events
                    or any(type(peer) is not TransportEndpoint or key != peer.identity
                           for key, peer in admitted_peers.items())):
                _fail('INVALID_CONTRACT', 'admitted peers must map original identities to observed endpoints')
        self._bounds, self._store, self._host = bounds, store, host
        self._shared_min_bytes = shared_min_bytes
        self.endpoint = None
        self._buffers, self._borrows, self._allocations = {}, {}, {}
        self._holding_revision = 0
        self._snapshot_bytes = 0
        self._snapshot_metadata_bytes = 0
        self._snapshot_layout_bytes = 0
        self._query_bytes = 0
        self._query_snapshot = None
        # Its small header fits the original fixed transport shell. Each
        # finalized owner keeps its original charge until the release pump
        # applies its single notification under the peer lock.
        self._native_releases = queue.SimpleQueue()
        self._native_account = None
        self._native_dirty = False
        self._receiving = {}
        self._peers, self._retiring_peers = {}, set()
        self._closed_peers = set()
        self._probes = {}
        self._lock = threading.Condition(threading.RLock())
        self._network_lock = threading.Lock()
        self._stopping = threading.Event()
        self._requests = queue.Queue(maxsize=min(4, bounds.max_open_files))
        self._active, self._outgoing = set(), OrderedDict()
        self._files = 0
        self._wakeup = None
        self.control = None
        self._local_receiver = self._local_enqueue = None
        self._token = secrets.token_hex(32)
        self._listeners = []
        self._listener_grants = []
        self._directory = None
        self._address = self._unix = None
        self._thread, self._threads = None, ()
        try:
            if endpoint is not None:
                self.bind_endpoint(endpoint)
            if admitted_peers:
                for peer in admitted_peers.values():
                    self.bind_peer(peer, shared_allowed=False)
            self.set_local_receiver(local_receiver)
            if serve:
                self._listen()
        except BaseException:
            self._close_listeners()
            if self.endpoint is not None:
                with _REGISTRY_LOCK:
                    if _REGISTRY.get(self.endpoint.identity) is self:
                        _REGISTRY.pop(self.endpoint.identity)
            raise

    def _retained_cost(self, *, extra=None, adopted=None, after_published_release=False):
        # Caller holds _lock. Exact parent unions must be measured before an
        # admission as well as afterwards; forwarding a view does not allocate
        # its parent again. Every independently owned shell is still charged.
        entries = (() if after_published_release else tuple(self._buffers.values())) + tuple(
            entry for entry in self._borrows.values()
            if not (after_published_release and entry.ready))
        native, scalar = [], 0
        for entry in entries:
            if type(entry) is _Borrow and entry.shared_backing:
                # The original producer allocation remains charged by the
                # established reader dependency; this instance owns the pin
                # and mapping/layout shells, not a second physical body.
                scalar += entry.charge
                continue
            views = entry.views
            body = entry.body if type(entry) is _Stored else entry.core
            if not views and type(body) is tuple and all(type(value) is Record for value in body):
                views = _record_body_views(body)
            if views:
                native.extend(views)
                scalar += max(0, entry.charge - retained_buffer_bytes(views))
            else:
                scalar += entry.charge
        if extra is not None:
            views, charge = extra
            if views:
                native.extend(views)
                scalar += max(0, charge - retained_buffer_bytes(views))
            else:
                scalar += charge
        # A previous adopted output may remain held by its allocating caller
        # after publication retires. Do not assume that writable owner exits.
        allocated = 0
        for state in self._allocations.values():
            if state is adopted or state.adopted and not after_published_release:
                continue
            if state.body is None:
                allocated += state.size  # Original allocation/seal reservation.
            else:
                native.append(memoryview(state.body))
        return (scalar + retained_buffer_bytes(tuple(native)) + allocated
                + (self.control.charge if self.control is not None else 0)
                + sum(size for _, size in self._receiving.values()) + self._snapshot_bytes)

    @property
    def retained_bytes(self):
        with self._lock:
            return self._retained_cost()

    def native_holdings(self, *, bounds):
        """Return a bounded, briefly pinned snapshot of real native parents.

        Revisions belong to this physical PeerBuffers instance across works.
        The caller admits snapshot metadata in its original FrameWorkspace and
        promptly drops the pins after merging facts; queue exit is not release.
        """
        from .native_holdings import native_holdings
        return native_holdings(self, bounds=bounds)

    def bind_native_accounting(self, account, *, bounds):
        """Bind the original account(owner, snapshot) before exposing new holds.

        09 supplies its existing FrameWorkspace.account_native callback. No
        provider polling or resource grant occurs inside that account. A failed
        addition stays unexposed; a failed removal notification is retried by
        the existing release pump with the same physical owner/revision.
        """
        if bounds != self._bounds or not callable(account):
            _fail('FENCED', 'Native accounting needs original bounds and callback')
        with self._lock:
            if self._native_account is not None and self._native_account != account:
                _fail('FENCED', 'Physical native accounting cannot change owners')
            from .native_holdings import native_holdings
            account(self, native_holdings(self, bounds=bounds, query=False))
            self._native_account = account
            self._native_dirty = False

    def _account_native(self):
        with self._lock:
            self._drain_native_releases()
            if self._native_dirty:
                from .native_holdings import native_holdings
                snapshot = native_holdings(self, bounds=self._bounds, query=False)
                if self._native_account is not None:
                    self._native_account(self, snapshot)
                self._native_dirty = False

    def _drain_native_releases(self):
        """Caller holds the peer lock; finalizers never wait for that lock."""
        if self._native_releases.empty():
            return
        from .native_holdings import drain_native_releases
        if drain_native_releases(self):
            self._holding_changed()
            self._lock.notify_all()

    def _holding_changed(self):
        # Called under the existing owner lock. The wakeup only schedules the
        # original instance pump; it creates no thread or history of changes.
        if self._holding_revision == 2**63 - 1:
            _fail('BUDGET_EXCEEDED', 'Native holding revision is exhausted')
        self._holding_revision += 1
        self._native_dirty = True
        self._wake()

    def pending_record_bytes(self, records):
        """Additional actual holding beside this same peer's native outbox.

        Pending broadcast targets retain the same backing. Their Record and
        descriptor shells remain charged; physical spans already owned here
        are counted once until their last actual holder exits.
        """
        from ..contracts.record_codec import retained_records_bytes
        from ..contracts.buffer_layout import BufferRowRef, buffer_block_resident_charge
        # Original restricted input pins already charge their layout here;
        # adding pending row shells must not reintroduce the producer's body.
        charged = tuple(record for record in records if not (
            type(record.inline) is BufferRowRef
            and buffer_block_resident_charge(record.inline.block) == 0))
        views = _record_body_views(charged)
        charge = retained_records_bytes(records, self._bounds)
        with self._lock:
            return self._retained_cost(extra=(views, charge)) - self._retained_cost()

    def _admit_publication(self, entry):
        # Nothing has been published yet. Only earlier publications and borrows
        # whose last view already exited can return room independently of this
        # invocation. Live inputs, in-flight reads and allocated outputs stay.
        from .peer_residual import full_residency
        proposed = full_residency(self, extra=entry)
        maximum = self._bounds.max_resident_bytes
        if proposed <= maximum and len(self._buffers) < self._bounds.max_pending_events:
            return
        minimum = full_residency(self, extra=entry, after_published_release=True)
        if minimum > maximum:
            raise DataflowError('BUDGET_EXCEEDED',
                'transport publication cannot coexist with original retained input',
                context={'transport_resident_bytes': proposed, 'transport_minimum_bytes': minimum,
                         'resident_limit_bytes': maximum})
        if (proposed > maximum or len(self._buffers) >= self._bounds.max_pending_events):
            raise DataflowError('CAPACITY_PENDING',
                'transport publication awaits original physical output release', retryable=True,
                context={'transport_publication_pending': True,
                         'transport_resident_bytes': proposed, 'transport_minimum_bytes': minimum,
                         'resident_limit_bytes': maximum})

    @property
    def _bytes(self):
        return self.retained_bytes

    def _reserve_bytes(self, amount):
        from .peer_residual import full_residency
        if amount < 0 or full_residency(self) + amount > self._bounds.max_resident_bytes:
            _fail('CAPACITY_PENDING', 'transport body/metadata exceeds original resident grant')

    @contextlib.contextmanager
    def _file_slots(self, count):
        with self._lock:
            if self._files + count > self._bounds.max_open_files:
                _fail('BUDGET_EXCEEDED', 'transport descriptor budget exhausted')
            self._files += count
        grant = None
        try:
            if self._store is not None:
                grant = self._store.file_slots(count)
                grant.__enter__()
            yield
        finally:
            if grant is not None:
                grant.__exit__(None, None, None)
            with self._lock:
                self._files -= count

    def _new_grant(self, count=1):
        grant = self._file_slots(count)
        grant.__enter__()
        return grant

    def bind_endpoint(self, endpoint):
        if type(endpoint) is not TransportEndpoint:
            _fail('INVALID_CONTRACT', 'bind requires observed endpoint')
        with self._lock:
            if self.endpoint is not None and self.endpoint != endpoint:
                _fail('FENCED', 'physical transport endpoint cannot be rebound')
            with _REGISTRY_LOCK:
                existing = _REGISTRY.get(endpoint.identity)
                if existing is not None and existing is not self:
                    _fail('FENCED', 'physical endpoint already has a transport instance')
                _REGISTRY[endpoint.identity] = self
            self.endpoint = endpoint

    def bind_peer(self, peer, *, shared_allowed):
        if type(peer) is not TransportEndpoint or type(shared_allowed) is not bool:
            _fail('INVALID_CONTRACT', 'peer binding requires observed proof')
        with self._lock:
            if peer.identity in self._retiring_peers or peer.identity in self._closed_peers:
                _fail('FENCED', 'retired peer cannot reacquire body ownership')
            previous = self._peers.get(peer.identity)
            if previous is not None and previous[0] != peer:
                _fail('FENCED', 'peer capabilities changed within physical identity')
            self._peers[peer.identity] = peer, shared_allowed

    def _authorize(self, peer, *, shared=False):
        if self.endpoint is None or self._stopping.is_set():
            _fail('FENCED', 'transport instance is not active and bound')
        value = self._peers.get(peer.identity)
        if value is None or value[0] != peer or peer.identity in self._retiring_peers:
            _fail('FENCED', 'transport peer has no original pair binding')
        if shared and not value[1]:
            _fail('FENCED', 'shared transport has no completed two-ended probe')

    def retire_peer(self, identity):
        identity = tuple(identity)
        with self._lock:
            if identity in self._closed_peers: return True
            if (identity not in self._peers and not any(e.probe_reader == identity for e in self._buffers.values())
                    and not any(peer == identity for peer, _ in self._receiving.values())):
                _fail('FENCED', 'retirement names an unknown peer')
            if len(self._closed_peers) >= self._bounds.max_pending_events:
                _fail('CAPACITY_PENDING', 'physical instance closed-pair window exhausted')
            self._retiring_peers.add(identity)
            occupied = any(identity in item.readers or item.probe_reader == identity
                           for item in self._buffers.values())
            occupied |= any(item.producer == identity for item in self._borrows.values())
            occupied |= any(producer == identity for producer, _ in self._receiving.values())
            if occupied:
                return False
            self._peers.pop(identity, None)
            self._closed_peers.add(identity)
            self._retiring_peers.discard(identity)
            return True

    def set_wakeup(self, callback):
        # Bound methods must not keep an old runner alive across work reuse.
        self._wakeup = weakref.WeakMethod(callback) if getattr(callback, '__self__', None) is not None else callback

    def _wake(self):
        callback = self._wakeup() if isinstance(self._wakeup, weakref.WeakMethod) else self._wakeup
        if callback is not None:
            callback()

    def set_local_receiver(self, callback):
        self._local_receiver = self._weak_callback(callback)

    def set_local_enqueue(self, callback):
        self._local_enqueue = self._weak_callback(callback)

    @staticmethod
    def _weak_callback(callback):
        if callback is None:
            return None
        return weakref.WeakMethod(callback) if getattr(callback, '__self__', None) is not None else weakref.ref(callback)

    def _listen(self):
        grant = self._new_grant()
        listener = socket.socket()
        try:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((self._host, 0))
            listener.listen(4)
            self._address = listener.getsockname()
            self._listeners.append(listener)
            self._listener_grants.append(grant)
        except BaseException:
            listener.close(); grant.__exit__(None, None, None)
            raise
        if shared_memory_supported():
            self._listen_descriptors()
        # Otherwise this process has no descriptor carrier (see _probe_shared_memory):
        # its endpoint offers no shm and peers reach it over TCP only.
        self._threads = tuple(threading.Thread(target=self._serve_request, daemon=True,
            name='dataflow-peer-io') for _ in range(min(4, self._bounds.max_open_files)))
        for thread in self._threads: thread.start()
        self._thread = threading.Thread(target=self._accept, daemon=True, name='dataflow-peer-accept')
        self._thread.start()

    def _listen_descriptors(self):
        # AF_UNIX names have a small kernel limit. A managed run may supply a
        # deeply nested TMPDIR for business scratch; only this private socket
        # rendezvous uses the short OS directory. Payload ownership stays with
        # the original store and peer buffers. TemporaryDirectory is mode 0700.
        self._directory = tempfile.TemporaryDirectory(prefix='demiflow-peer-', dir=_RENDEZVOUS_ROOT)
        self._unix = os.path.join(self._directory.name, 'peer.sock')
        grant = self._new_grant()
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(self._unix); listener.listen(4)
            self._listeners.append(listener); self._listener_grants.append(grant)
        except BaseException:
            listener.close(); grant.__exit__(None, None, None)
            raise

    def _control(self):
        from .peer_control import PeerControl
        if self.control is None:
            self.control = PeerControl(self)
        return self.control

    def prepare_peer_control(self):
        return self._control().prepare()

    def bind_control(self, key, address, other, *, sender, route=None, binding=None):
        self._authorize(other)
        local = None
        if address is None:
            with _REGISTRY_LOCK:
                actual = _REGISTRY.get(other.identity)
            if actual is None or actual.endpoint != other:
                _fail('FENCED', 'Local control changed physical instance')
            local = actual._control()
        self._control().install(key, address, sender=sender, local=local, route=route,
                                binding=(other, binding))

    def _accept(self):
        while not self._stopping.is_set():
            try:
                ready = (self.control.poll(self._listeners) if self.control is not None
                         else select.select(self._listeners, (), (), .02)[0])
                for listener in ready:
                    grant = self._new_grant()
                    sock = None
                    try:
                        sock, _ = listener.accept()
                        sock.settimeout(self._bounds.timeout_ms / 1000)
                        self._requests.put_nowait((sock, grant))
                    except BaseException:
                        if sock is not None: sock.close()
                        grant.__exit__(None, None, None)
            except (OSError, ValueError, DataflowError):
                if not self._stopping.is_set():
                    self._stopping.wait(.02)

    def _serve_request(self):
        while not self._stopping.is_set() or not self._requests.empty():
            try: sock, grant = self._requests.get(timeout=.02)
            except queue.Empty: continue
            with self._lock: self._active.add(sock)
            try:
                self._serve_connection(sock)
            except (OSError, ValueError, KeyError, DataflowError):
                pass  # Consumer sees incomplete frame; no synthetic ACK.
            finally:
                sock.close(); grant.__exit__(None, None, None)
                with self._lock: self._active.discard(sock)
                self._requests.task_done()

    def _serve_connection(self, sock):
        for request_index in range(MAX_PEER_BATCH):
            if request_index:
                ready, _, _ = select.select((sock,), (), (), .02)
                if not ready: return
            size = struct.unpack('!I', _read(sock, 4))[0]
            if size > min(self._bounds.max_control_bytes, 8192):
                _fail('BUDGET_EXCEEDED', 'peer request metadata exceeds limit')
            request = json.loads(_read(sock, size))
            if set(request) != {'token', 'reader', 'key', 'carrier'}:
                _fail('INVALID_CONTRACT', 'peer request has unknown fields')
            if not secrets.compare_digest(str(request['token']), self._token):
                _fail('FENCED', 'peer token differs')
            reader = endpoint_from_document(request['reader'])
            with self._lock:
                entry = self._buffers.get(request['key'])
                if entry is None or entry.retiring:
                    _fail('FENCED', 'peer body no longer admits readers')
                probe = request['carrier'] == 'probe'
                if probe:
                    if entry.probe_reader != reader.identity:
                        _fail('FENCED', 'probe belongs to a different candidate')
                else:
                    self._authorize(reader, shared=request['carrier'] == 'shm')
                    if request['carrier'] not in entry.offers:
                        _fail('FENCED', 'peer requested an unprepared carrier')
                entry.sending += 1
                known_reader = reader.identity in entry.readers
                entry.readers.add(reader.identity)
                self._holding_changed()
                try:
                    self._account_native()
                except BaseException:
                    entry.sending -= 1
                    if not known_reader: entry.readers.discard(reader.identity)
                    self._holding_changed()
                    raise
            try:
                if request['carrier'] in ('shm', 'probe'):
                    if sock.family != socket.AF_UNIX or entry.fd is None:
                        _fail('INVALID_CONTRACT', 'shared export requires Unix descriptor transport')
                    header = _json({'bytes': entry.packed_size, 'offsets': entry.offsets})
                    rights = array.array('i', (entry.fd,))
                    payload = struct.pack('!I', len(header)) + header
                    sent = sock.sendmsg((payload,), ((socket.SOL_SOCKET, socket.SCM_RIGHTS, rights),))
                    if sent < len(payload): sock.sendall(memoryview(payload)[sent:])
                else:
                    sock.sendall(struct.pack('!Q', sum(v.nbytes for v in entry.views)))
                    for view in entry.views: sock.sendall(view)
            finally:
                with self._lock:
                    entry.sending -= 1
                    self._lock.notify_all()
                self._wake()

    def put(self, data, *, format, row_count, encoded_bytes, carriers, deadline_ms, before_publish=None):
        _deadline(deadline_ms)
        if before_publish is not None and not callable(before_publish):
            _fail('INVALID_CONTRACT', 'Publication admission must be callable')
        if self.endpoint is None:
            _fail('FENCED', 'body publication precedes observed endpoint binding')
        if type(row_count) is not int or row_count < 0 or type(encoded_bytes) is not int or encoded_bytes < 0:
            _fail('INVALID_CONTRACT', 'body publication has invalid counts')
        offers = tuple(carriers)
        if not offers or not set(offers) <= set(self.endpoint.carriers):
            _fail('INVALID_CONTRACT', 'publication exceeds endpoint carriers')
        layout = None
        if format == 'records':
            if type(data) is not tuple or len(data) != row_count or not all(type(x) is Record for x in data):
                _fail('INVALID_CONTRACT', 'local block must contain original records')
            if not set(offers) <= {'local_ref', 'local_channel'}:
                _fail('INVALID_CONTRACT', 'record references cannot cross process')
            for record in data:
                record_body_facts(record, self._bounds, need='encoded')
            # Original rows may share a native parent and its frozen layout.
            # Keep each Record's metadata, but count those actual holds once,
            # as the pending handoff already does. No reader pin is released.
            views, charge = (), retained_records_bytes(data, self._bounds)
        elif format == 'buffer_views':
            if type(data) is not BufferBlock:
                _fail('INVALID_CONTRACT', 'native publication requires validated BufferBlock')
            validate_buffer_layout(data.layout, data.buffers, bounds=self._bounds, row_count=row_count)
            layout, views = thaw_json(data.layout), data.buffers
            charge = (data.resident_bytes + 3 * len(layout_bytes(layout)) + 256)
            if 'shm' in offers:
                charge = _native_residency(layout, backing_bytes=data.resident_bytes,
                    shared_backing=True, direct_output=False).producer_bytes
        elif format == 'record_frames':
            if type(data) not in (bytes, memoryview) or type(data) is memoryview and not data.readonly:
                _fail('INVALID_CONTRACT', 'frame publication requires immutable bytes')
            views = (memoryview(data),)
            charge = retained_buffer_bytes(views) + 256
        else:
            _fail('INVALID_CONTRACT', 'unknown peer format')
        with self._lock:
            if self._stopping.is_set():
                _fail('CANCELLED', 'peer outbox is closing')
            if any(entry.draining for entry in self._borrows.values()):
                # Physical close runs outside this lock. Until it returns the
                # original native account must retain its previous holdings;
                # do not install another body then fail accounting halfway.
                raise DataflowError('CAPACITY_PENDING',
                    'Original native cleanup must finish before publication',
                    context={'transport_publication_pending': True}, retryable=True)
            output = self._native_output(views, layout) if format == 'buffer_views' else None
            entry = _Stored(data, format, layout, views, charge, row_count, encoded_bytes,
                            offers, None if format == 'records' else _hash(layout, views))
            self._admit_publication(entry)
            if output is not None:
                entry.adopted_output = output
                output.adopted += 1
            key = secrets.token_hex(16)
            self._buffers[key] = entry
            try:
                if 'shm' in offers:
                    try:
                        self._make_shared(entry)
                    except (OSError, DataflowError) as exc:
                        # Only fully cleaned pre-publication refusal can choose
                        # another independently admitted carrier.
                        if entry.fd is not None or entry.mapping is not None or 'tcp' not in offers:
                            raise
                        if isinstance(exc, DataflowError) and exc.code not in ('BUDGET_EXCEEDED', 'CAPACITY_PENDING'):
                            raise
                        entry.offers = tuple(c for c in offers if c != 'shm')
                self._holding_changed()
                self._account_native()
                locator = self._locator(key, entry)
                if before_publish is not None:
                    before_publish(locator)
                return locator
            except BaseException as error:
                entry.retiring = True
                entry.snapshot_value = None
                if not entry.snapshot_pins:
                    self._release_stored(key, entry)
                self._holding_changed()  # Includes an unknown shared allocation that remains held.
                # The original body/credit remain on the caller's stack, but
                # this attempted publication has actually exited. Checkpoint
                # memory can now be released without re-running business code.
                context = error.context if isinstance(error, DataflowError) else {}
                peak, limit = context.get('codec_workspace_bytes'), context.get('resident_limit_bytes')
                checkpoint = context.get('checkpoint_workspace_bytes', 0)
                if (key not in self._buffers and isinstance(error, DataflowError)
                        and error.code == 'BUDGET_EXCEEDED' and checkpoint
                        and type(peak) is int and type(limit) is int and peak - checkpoint <= limit):
                    raise DataflowError('CAPACITY_PENDING', 'Publication awaits original checkpoint memory',
                        retryable=True, context={'transport_publication_pending': True}) from error
                raise

    def _native_output(self, views, layout):
        import pyarrow as pa
        offsets, size = _packing(layout, tuple(view.nbytes for view in views))
        for output in self._allocations.values():
            if not output.sealed or output.size != size:
                continue
            address = pa.py_buffer(output.body).address
            if all(pa.py_buffer(view).address - address == offset for view, offset in zip(views, offsets)):
                return output
        return None

    def _make_shared(self, entry):
        offsets, size = _packing(entry.layout, tuple(v.nbytes for v in entry.views))
        if size == 0:
            entry.offers = tuple(c for c in entry.offers if c != 'shm')
            return
        output = entry.adopted_output
        if output is not None and output.fd is not None:
            grant = self._new_grant()
            try: fd = os.dup(output.fd)
            except BaseException:
                grant.__exit__(None, None, None)
                raise
            entry.fd, entry.file_grant = fd, grant
            entry.offsets, entry.packed_size = offsets, size
            return
        with self._receiving_slot(self.endpoint, size, probe=True):
            grant = self._new_grant()
            fd = None
            writable = None
            try:
                fd = _memfd('demiflow-transfer')
                os.ftruncate(fd, size)
                writable = mmap.mmap(fd, size, access=mmap.ACCESS_WRITE)
                for offset, view in zip(offsets, entry.views):
                    writable[offset:offset + view.nbytes] = view
                writable.close(); writable = None
                fcntl.fcntl(fd, _ADD_SEALS, _SEALS)
                mapping = mmap.mmap(fd, size, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
                lengths = tuple(view.nbytes for view in entry.views)
                entry.snapshot_value = None
                entry.views = tuple(memoryview(mapping)[offset:offset + length] for offset, length in zip(offsets, lengths))
                entry.body = None
                entry.mapping, entry.fd, entry.file_grant = mapping, fd, grant
                entry.offsets, entry.packed_size = offsets, size
                entry.charge = (size + (3 * len(layout_bytes(entry.layout)) if entry.layout else 0) + 256
                    if 'shm' not in entry.offers or entry.layout is None else
                    _native_residency(entry.layout, backing_bytes=size,
                        shared_backing=True, direct_output=False).producer_bytes)
                self._holding_changed()
            except BaseException:
                if writable is not None: writable.close()
                if fd is not None: os.close(fd)
                grant.__exit__(None, None, None)
                raise

    def _locator(self, key, entry):
        body_bytes = sum(view.nbytes for view in entry.views) if entry.format != 'records' else entry.encoded
        locator = dict(schema='demiflow.peer.v2', producer=endpoint_document(self.endpoint), key=key,
            format=entry.format, bytes=body_bytes + (len(layout_bytes(entry.layout)) if entry.layout else 0),
            body_bytes=body_bytes, sha256=entry.digest, layout=entry.layout, offers=entry.offers,
            tcp=None if 'tcp' not in entry.offers else dict(host=self._address[0], port=self._address[1], token=self._token),
            local=None if 'shm' not in entry.offers else dict(path=self._unix, token=self._token), max_batch_records=MAX_PEER_BATCH)
        validate_peer_locator(locator, row_count=entry.rows)
        return locator

    def _borrow(self, producer, *, source_key, body, format, layout, views, charge, callback, cleanup,
                reservation=None, shared_backing=False):
        with self._lock:
            if reservation is None:
                self._authorize(producer)
            elif self._receiving.get(reservation, (None,))[0] != producer.identity:
                _fail('FENCED', 'incoming body lost its original receiving responsibility')
            return self._install_borrow(producer, source_key=source_key, body=body,
                format=format, layout=layout, views=views, charge=charge,
                callback=callback, cleanup=cleanup, reservation=reservation,
                shared_backing=shared_backing)

    def _install_borrow(self, producer, *, source_key, body, format, layout, views,
                        charge, callback, cleanup, reservation=None, shared_backing=False):
        # Caller already holds the original transport lock and has proved
        # either the admitted reader or this producer's own stored object.
        with self._lock:
            if len(self._borrows) + len(self._receiving) - (reservation is not None) >= self._bounds.max_pending_events:
                _fail('CAPACITY_PENDING', 'peer borrow metadata window is full')
            token = secrets.token_hex(16)
            entry = _Borrow(producer.identity, source_key, body, views, charge, callback, cleanup)
            entry.shared_backing = shared_backing
            owner = _BorrowOwner(entry)
            entry.owner_ref, entry.layout, entry.format = weakref.ref(owner), layout, format
            self._borrows[token] = entry
            if reservation is not None: self._receiving.pop(reservation)
            weakref.finalize(owner, release_or_defer, self, PeerBuffers._mark_ready, self._borrows, token)
            try:
                # Admit actual shared parents and ordinary wrapper space on
                # the complete snapshot before constructing exported views.
                from .peer_residual import ordinary_body_bytes
                from ..contracts.record_codec import metadata_structure_bound
                entry.exported_metadata = (ordinary_body_bytes(body, bounds=self._bounds) if body is not None
                    else 256 + 192 * len(views) + (metadata_structure_bound(layout) if layout is not None else 0))
                self._holding_changed()
                self._account_native()
                if format == 'records':
                    value = borrow_records(body, owner=owner)
                elif format == 'buffer_views':
                    import pyarrow as pa
                    owned_views = tuple(memoryview(pa.foreign_buffer(pa.py_buffer(view).address, view.nbytes, base=owner)) for view in views)
                    physical = retained_buffer_bytes(views)
                    view_owner = (_shared_backing_owner(owner, backing_bytes=physical, buffers=views)
                                  if shared_backing else owner)
                    value = BufferBlock(layout, owned_views, view_owner, physical)
                else:
                    import pyarrow as pa
                    raw = pa.py_buffer(views[0])
                    value = memoryview(pa.foreign_buffer(raw.address, raw.size, base=owner))
                from .peer_residual import ordinary_body_bytes
                entry.exported_metadata = ordinary_body_bytes(value, bounds=self._bounds)
                self._holding_changed()
                return BorrowedBlock(self, token, owner, value, format, charge)
            except BaseException:
                # Installation already transferred the original reservation.
                # Its owner/finalizer retains any partially exported views;
                # failure is never a consumption/release acknowledgement.
                entry.callback = None
                entry.snapshot_value = None
                self._holding_changed()
                raise

    def _owns_borrow_cleanup(self, cleanup):
        with self._lock:
            return any(entry.cleanup is cleanup for entry in self._borrows.values())

    def capture_published(self, locator, *, row_count, encoded_bytes):
        """Hold this producer's exact body for its original checkpoint saver.

        This is a local material hold, not a new peer or delivery permission.
        The current publication must still accept holders. Its existing send
        count blocks physical retirement until every extracted view exits;
        this hold emits no consumption or release acknowledgement.
        """
        producer = validate_peer_locator(locator, row_count=row_count)
        with self._lock:
            if (self.endpoint != producer or self._stopping.is_set()
                    or type(row_count) is not int or type(encoded_bytes) is not int):
                _fail('FENCED', 'capture differs from its original physical producer')
            entry = self._buffers.get(locator['key'])
            if (entry is None or entry.retiring or (row_count, encoded_bytes) != (entry.rows, entry.encoded)
                    or thaw_json(locator) != thaw_json(self._locator(locator['key'], entry))):
                _fail('FENCED', 'capture differs from its original published body')
            entry.sending += 1
            def release_capture():
                with self._lock:
                    entry.sending -= 1
                    self._lock.notify_all()
                self._wake()
            try:
                return self._install_borrow(producer, source_key=locator['key'], body=entry.body,
                    format=entry.format, layout=entry.layout, views=entry.views, charge=entry.charge,
                    callback=None, cleanup=release_capture)
            except BaseException:
                if not self._owns_borrow_cleanup(release_capture):
                    release_capture()
                raise

    def acquire(self, key, *, reader, deadline_ms, shared_backing=False,
                bounds=None, frame_call=None):
        deadline = _deadline(deadline_ms)
        with self._lock:
            self._authorize(reader, shared=True)
            entry = self._buffers.get(key)
            if entry is None or entry.retiring:
                _fail('FENCED', 'body no longer accepts local readers')
            if self.endpoint.process_key != reader.process_key or self.endpoint.host_id != reader.host_id:
                _fail('FENCED', 'local borrow crosses an observed process')
            with _REGISTRY_LOCK: receiver = _REGISTRY.get(reader.identity)
            if receiver is None:
                _fail('FENCED', 'receiver instance is not present in observed process')
            entry.sending += 1
            known_reader = reader.identity in entry.readers
            entry.readers.add(reader.identity)
            self._holding_changed()
            try:
                self._account_native()
            except BaseException:
                entry.sending -= 1
                if not known_reader: entry.readers.discard(reader.identity)
                self._holding_changed()
                raise
        # No inverse sender->receiver lock nesting. The sending reference keeps
        # the immutable body alive while the original receiver takes ownership.
        def release_local():
            with self._lock:
                entry.sending -= 1
                entry.readers.discard(reader.identity)
                self._holding_changed()
                self._lock.notify_all()
            self._wake()
        try:
            with receiver._lock:
                receiver._authorize(self.endpoint, shared=True)
                shared_backing = shared_backing and entry.format == 'buffer_views'
                charge = (_native_residency(entry.layout,
                    backing_bytes=retained_buffer_bytes(entry.views), shared_backing=True,
                    direct_output=True).receiver_bytes if shared_backing else entry.charge)
            # Keep the original sender pinned, but never wait for work
            # capacity while holding the peer lock needed by real releases.
            from .peer_residual import ordinary_body_bytes
            from ..contracts.record_codec import metadata_structure_bound
            ordinary = (ordinary_body_bytes(entry.body, bounds=receiver._bounds) if entry.body is not None else
                        256 + 192 * len(entry.views) + (metadata_structure_bound(entry.layout) if entry.layout is not None else 0))
            _admit_peer_read(ordinary, receiver._bounds if bounds is None else bounds, frame_call)
            _remaining(deadline)
            return receiver._borrow(self.endpoint, source_key=key, body=entry.body, format=entry.format,
                layout=entry.layout, views=entry.views, charge=charge,
                callback=None, cleanup=release_local, shared_backing=shared_backing)
        except BaseException:
            if not receiver._owns_borrow_cleanup(release_local):
                release_local()
            raise

    def _bind_release(self, token, callback):
        with self._lock:
            entry = self._borrows.get(token)
            if entry is None or entry.closed:
                _fail('FENCED', 'released borrow cannot acquire a callback')
            if entry.callback is not None and entry.callback != callback:
                _fail('INVALID_CONTRACT', 'borrow callback cannot be rebound')
            entry.callback = callback

    def _mark_ready(self, owners, key):
        # The last exported view can disappear under a codec workspace lock.
        # Only mark it here. The normal drain still checks pins and cleanup.
        entry = owners.get(key)
        if entry is not None:
            entry.ready = True
            entry.snapshot_value = None

    def drain_releases(self, *, limit=64):
        if type(limit) is not int or limit <= 0:
            _fail('INVALID_CONTRACT', 'release drain limit must be a positive int')
        completed = 0
        with self._lock:
            self._drain_native_releases()
            retired = tuple(islice(((key, entry) for key, entry in self._buffers.items()
                if entry.retiring and not entry.sending), limit))
            for key, entry in retired:
                entry.snapshot_value = None
                if not entry.snapshot_pins:
                    self._release_stored(key, entry)
        with self._lock:
            outputs = tuple(islice((key for key, state in self._allocations.items() if state.ready), limit))
        for key in outputs:
            try: self._close_output(key)
            except BufferError:
                continue  # A still exported writable child is actual ownership.
            completed += 1
        with self._lock:
            ready = tuple(islice(((key, entry) for key, entry in self._borrows.items()
                                  if entry.ready and not entry.draining and not entry.snapshot_pins), limit - len(outputs)))
        for key, entry in ready:
            with self._lock:
                if self._borrows.get(key) is not entry or entry.draining or entry.snapshot_pins:
                    continue
                if not entry.closed and not entry.cleanup_resident_bytes:
                    from .peer_residual import borrow_cleanup_residency
                    entry.cleanup_resident_bytes = borrow_cleanup_residency(entry, bounds=self._bounds)
                entry.draining = True
                self._holding_changed()
            try:
                # The original service and close paths may both drain. Only
                # one owns this physical exit; no peer lock spans a callback
                # or the producer's separate lock. A failed ACK retries the
                # callback without decrementing the producer's borrow again.
                if not entry.closed:
                    entry.core = None
                    entry.views = ()
                    entry.cleanup()
                    entry.closed = True
                    entry.cleanup_resident_bytes = 0
                    entry.exported_metadata = 0
                    entry.layout = None
                    with self._lock:
                        self._holding_changed()
                if entry.callback is not None: entry.callback()
                with self._lock:
                    self._borrows.pop(key)
                    self._holding_changed()
                completed += 1
            finally:
                with self._lock: entry.draining = False
        with self._lock:
            if not any(entry.draining for entry in self._borrows.values()):
                self._account_native()
        return completed

    def release(self, key, *, deadline_ms=None):
        deadline = _deadline(self._bounds.timeout_ms if deadline_ms is None else deadline_ms)
        with self._lock:
            self._drain_native_releases()
            entry = self._buffers.get(key)
            if entry is None:
                self._account_native()
                return
            entry.retiring = True
            while entry.sending:
                self._lock.wait(min(.02, _remaining(deadline)))
            entry.snapshot_value = None
            while entry.snapshot_pins:
                self._lock.wait(min(.02, _remaining(deadline)))
                self._drain_native_releases()
            self._release_stored(key, entry)

    def try_release(self, key):
        """Retire an original producer only after its real sends/borrows exit.

        A synchronous controller call must not wait for another reader whose
        exit requires that same controller. The unchanged stored entry retains
        every physical resource until a real owner exit wakes the Worker.
        """
        with self._lock:
            self._drain_native_releases()
            entry = self._buffers.get(key)
            if entry is None:
                self._account_native()
                return True
            entry.retiring = True
            if entry.sending:
                return False
            entry.snapshot_value = None
            if entry.snapshot_pins:
                return False
            self._release_stored(key, entry)
            return True

    def _release_stored(self, key, entry):
        # Caller holds the original transport lock and has proved sending=0.
        entry.body = None
        entry.views = ()
        if entry.mapping is not None:
            entry.mapping.close(); entry.mapping = None
        if entry.fd is not None:
            os.close(entry.fd); entry.fd = None
        if entry.file_grant is not None:
            entry.file_grant.__exit__(None, None, None); entry.file_grant = None
        if entry.adopted_output is not None:
            entry.adopted_output.adopted -= 1
            entry.adopted_output = None
        self._buffers.pop(key)
        self._holding_changed()
        self._account_native()

    def _close_listeners(self):
        for listener in self._listeners: listener.close()
        self._listeners.clear()
        for grant in self._listener_grants: grant.__exit__(None, None, None)
        self._listener_grants.clear()
        if self._directory is not None:
            self._directory.cleanup(); self._directory = None

    def close(self, *, deadline_ms=None, cancelled=False):
        deadline = _deadline(self._bounds.timeout_ms if deadline_ms is None else deadline_ms)
        self.drain_releases(limit=self._bounds.max_pending_events)
        if cancelled:
            # An idle publication may itself retain an upstream borrowed value.
            # Retire that original producer root before checking its incoming
            # borrows. Actual downstream views still keep sending > 0 and the
            # unchanged guard below refuses physical exit; no ACK is invented.
            with self._lock:
                idle_candidates = tuple(self._buffers)
            for key in idle_candidates:
                self.try_release(key)
            self.drain_releases(limit=self._bounds.max_pending_events)
        with self._lock:
            if self._borrows or self._receiving or self._allocations or any(e.sending or e.snapshot_pins for e in self._buffers.values()):
                # This is an observed live owner before any physical close,
                # not an unknown remote effect. A sibling's original drain
                # may release it after this stop response has been consumed.
                raise DataflowError('CAPACITY_PENDING',
                    'transport still owns borrowed views or active transfers', retryable=True)
            if self._buffers and not cancelled:
                _fail('UNKNOWN_EFFECT', 'producer bodies still await original release')
            # A cancelled producer may close its own idle mappings/FDs without
            # a successful consumption ACK. Local derived views still count
            # in sending above; a remote mapping owns its independent FD.
            # This is only local transport exit, never producer_released or
            # remote reader exit: 08 retains the original pair dependency and
            # grant until that reader independently drains or physically exits.
            self._stopping.set()
        for key in tuple(self._buffers):
            self.release(key, deadline_ms=max(1, int(_remaining(deadline) * 1000)))
        for sock in tuple(self._active):
            try: sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        for thread in (self._thread, *self._threads):
            if thread is not None: thread.join(timeout=_remaining(deadline))
        if any(t is not None and t.is_alive() for t in (self._thread, *self._threads)):
            _fail('UNKNOWN_EFFECT', 'transport I/O did not physically exit')
        if self.control is not None:
            self.control.close()
        for sock, grant, _, _ in self._outgoing.values():
            sock.close(); grant.__exit__(None, None, None)
        self._outgoing.clear()
        self._close_listeners()
        if self.endpoint is not None:
            with _REGISTRY_LOCK: _REGISTRY.pop(self.endpoint.identity, None)

    @contextlib.contextmanager
    def _receiving_slot(self, producer, size, *, probe=False, shared=False):
        with self._lock:
            if not probe: self._authorize(producer, shared=shared)
            if len(self._receiving) + len(self._borrows) >= self._bounds.max_pending_events:
                _fail('CAPACITY_PENDING', 'incoming transport window is full')
            self._reserve_bytes(size)
            token = secrets.token_hex(16)
            self._receiving[token] = producer.identity, size
            self._holding_changed()
            try:
                self._account_native()
            except BaseException:
                self._receiving.pop(token)
                self._holding_changed()
                raise
        try:
            yield token
        finally:
            with self._lock:
                if self._receiving.pop(token, None) is not None:
                    self._holding_changed()
                    self._account_native()

    def _connection(self, address, *, unix, deadline):
        key = (unix, address)
        previous = self._outgoing.pop(key, None)
        if previous is not None:
            sock, grant, stamp, requests = previous
            readable, _, _ = select.select((sock,), (), (), 0)
            if requests < MAX_PEER_BATCH and time.monotonic() - stamp < .015 and not readable:
                sock.settimeout(_remaining(deadline))
                return key, sock, grant, requests
            sock.close(); grant.__exit__(None, None, None)
        while len(self._outgoing) >= 4:
            _, (sock, grant, _, _) = self._outgoing.popitem(last=False)
            sock.close(); grant.__exit__(None, None, None)
        grant = self._new_grant()
        sock = socket.socket(socket.AF_UNIX if unix else socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.settimeout(_remaining(deadline)); sock.connect(address)
            if not unix: sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            return key, sock, grant, 0
        except BaseException:
            sock.close(); grant.__exit__(None, None, None)
            raise

    def _fetch(self, locator, *, carrier, deadline, probe=False, reservation=None):
        """Read immutable bytes/descriptors; the caller installs one borrow."""
        producer = endpoint_from_document(locator['producer'])
        if not probe and reservation is None: self._authorize(producer, shared=carrier == 'shm')
        address = locator['local' if carrier in ('shm', 'probe') else 'tcp']
        target = address['path'] if carrier in ('shm', 'probe') else (address['host'], address['port'])
        # A server closes after its bounded request count or idle interval.
        # Readiness checks cannot eliminate a FIN race; one failed immutable
        # read may reconnect within this SAME deadline and body reservation.
        with self._network_lock:
            for attempt in range(2):
                key, sock, grant, requests = self._connection(target, unix=carrier in ('shm', 'probe'), deadline=deadline)
                try:
                    result = self._fetch_body(sock, locator, address=address, carrier=carrier,
                                              reservation=reservation, deadline=deadline)
                    if requests + 1 >= MAX_PEER_BATCH:
                        sock.close(); grant.__exit__(None, None, None)
                    else:
                        self._outgoing[key] = sock, grant, time.monotonic(), requests + 1
                    return result
                except BaseException as error:
                    sock.close(); grant.__exit__(None, None, None)
                    disconnected = isinstance(error, _PeerDisconnected) or (
                        isinstance(error, OSError) and error.errno in
                        (errno.EPIPE, errno.ECONNRESET, errno.ECONNABORTED, errno.ENOTCONN))
                    if disconnected and attempt == 0:
                        _remaining(deadline)
                        # _fetch_body / _receive_fd have actually released all
                        # partial owners before a second allocation is allowed.
                        error.__traceback__ = None
                        continue
                    if disconnected:
                        raise DataflowError('CORRUPT_ARTIFACT', 'peer connection ended before the immutable body completed') from error
                    raise

    def _fetch_body(self, sock, locator, *, address, carrier, reservation, deadline):
        body, views = None, ()
        try:
            request = _json(dict(token=address['token'], reader=endpoint_document(self.endpoint),
                                 key=locator['key'], carrier=carrier))
            if len(request) > min(self._bounds.max_control_bytes, 8192):
                _fail('BUDGET_EXCEEDED', 'peer request exceeds control budget')
            sock.settimeout(_remaining(deadline))
            sock.sendall(struct.pack('!I', len(request)))
            sock.settimeout(_remaining(deadline))
            sock.sendall(request)
            if carrier in ('shm', 'probe'):
                return self._receive_fd(sock, locator, reservation=reservation, deadline=deadline)
            size = struct.unpack('!Q', _read(sock, 8, deadline=deadline))[0]
            if size != locator['body_bytes']:
                _fail('CORRUPT_ARTIFACT', 'peer body differs from declared size')
            if reservation is None:
                with self._lock: self._reserve_bytes(size + 256)
            body = _read(sock, size, deadline=deadline)
            lengths = (size,) if locator['layout'] is None else tuple(b['length'] for b in locator['layout']['buffers'])
            offsets, pos = [], 0
            for length in lengths: offsets.append(pos); pos += length
            views = tuple(memoryview(body)[offset:offset + length].toreadonly() for offset, length in zip(offsets, lengths))
            if _hash(locator['layout'], views) != locator['sha256']:
                _fail('CORRUPT_ARTIFACT', 'peer body checksum differs from locator')
            _remaining(deadline)
            return body, views, lambda: None, size + 256
        except BaseException:
            # Do not retain failed allocations in the exception traceback while
            # the bounded reconnect allocates a replacement body.
            views = (); body = None
            raise

    def _receive_fd(self, sock, locator, *, reservation=None, deadline):
        grant = self._new_grant()
        descriptors, mapping = [], None
        try:
            sock.settimeout(_remaining(deadline))
            header, ancillary, flags, _ = sock.recvmsg(4, socket.CMSG_SPACE(4 * 4))
            if not header and not ancillary:
                raise _PeerDisconnected('peer closed before the original shared descriptor')
            for level, kind, data in ancillary:
                if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                    values = array.array('i')
                    values.frombytes(data[:len(data) - len(data) % values.itemsize])
                    descriptors.extend(values)
            if flags & socket.MSG_CTRUNC or len(descriptors) != 1:
                _fail('CORRUPT_ARTIFACT', 'shared transport requires exactly one sealed descriptor')
            if len(header) < 4: header += _read(sock, 4 - len(header), deadline=deadline)
            size = struct.unpack('!I', header)[0]
            if size > min(self._bounds.max_control_bytes, 65536):
                _fail('BUDGET_EXCEEDED', 'shared layout envelope exceeds control budget')
            observed = json.loads(_read(sock, size, deadline=deadline))
            lengths = ((locator['body_bytes'],) if locator['layout'] is None
                       else tuple(b['length'] for b in locator['layout']['buffers']))
            offsets, expected_size = _packing(locator['layout'], lengths)
            if observed != dict(bytes=expected_size, offsets=list(offsets)):
                _fail('CORRUPT_ARTIFACT', 'shared mapping envelope differs from layout')
            fd = descriptors[0]
            os.set_inheritable(fd, False)
            if os.fstat(fd).st_size != expected_size or fcntl.fcntl(fd, _GET_SEALS) & _SEALS != _SEALS:
                _fail('CORRUPT_ARTIFACT', 'shared mapping is not immutable and exact size')
            if reservation is None:
                with self._lock: self._reserve_bytes(expected_size + 256)
            mapping = mmap.mmap(fd, expected_size, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
            views = tuple(memoryview(mapping)[offset:offset + length] for offset, length in zip(offsets, lengths))
            if _hash(locator['layout'], views) != locator['sha256']:
                views = ()
                _fail('CORRUPT_ARTIFACT', 'shared mapping checksum differs from locator')
            _remaining(deadline)
            def cleanup():
                mapping.close()
                os.close(fd)
                grant.__exit__(None, None, None)
            return mapping, views, cleanup, expected_size + 256
        except BaseException:
            views = ()
            if mapping is not None: mapping.close()
            for fd in descriptors: os.close(fd)
            grant.__exit__(None, None, None)
            raise

    def _export_shared(self, key, *, reader, deadline_ms):
        _deadline(deadline_ms)
        with self._lock:
            self._authorize(reader, shared=True)
            entry = self._buffers.get(key)
            if entry is None or entry.retiring or entry.fd is None:
                _fail('FENCED', 'shared body is not available')
            # Only the bounded socket handler sends rights and owns sending;
            # this projection is intentionally not a new descriptor duplicate.
            return (entry.fd,), dict(bytes=entry.packed_size, offsets=entry.offsets)

    def prepare_shared_probe(self, reader, *, operation_id, deadline_ms):
        _deadline(deadline_ms)
        if type(reader) is not TransportEndpoint or self.endpoint is None:
            _fail('INVALID_CONTRACT', 'probe requires two observed endpoints')
        with self._lock:
            previous = self._probes.get(operation_id)
            if previous is not None:
                if endpoint_from_document(previous['reader']) != reader:
                    _fail('FENCED', 'probe operation belongs to another reader')
                return previous
            if len(self._probes) >= self._bounds.max_pending_events:
                _fail('CAPACITY_PENDING', 'probe window is full')
            if self._unix is None:
                _fail('INVALID_CONTRACT', 'producer has no descriptor endpoint')
            body = secrets.token_bytes(32)
            entry = _Stored(body, 'record_frames', None, (memoryview(body),), 288, 0, 0,
                            ('shm',), hashlib.sha256(body).hexdigest(), probe_reader=reader.identity)
            self._admit_publication(entry)
            key = secrets.token_hex(16)
            self._buffers[key] = entry
            descriptor = dict(schema='demiflow.transport_probe.v1', operation_id=operation_id,
                producer=endpoint_document(self.endpoint), reader=endpoint_document(reader), key=key,
                local=dict(path=self._unix, token=self._token), bytes=32, sha256=entry.digest)
            validate_probe_descriptor(descriptor)
            self._probes[operation_id] = descriptor
            self._holding_changed()
            try:
                self._make_shared(entry)
                self._account_native()
            except BaseException:
                self._probes.pop(operation_id)
                entry.retiring = True
                entry.snapshot_value = None
                if not entry.snapshot_pins:
                    self._release_stored(key, entry)
                self._holding_changed()
                raise
            return descriptor

    def check_shared_probe(self, producer, descriptor, *, deadline_ms):
        validate_probe_descriptor(descriptor)
        if (endpoint_from_document(descriptor['producer']) != producer
                or endpoint_from_document(descriptor['reader']) != self.endpoint):
            _fail('FENCED', 'probe endpoints differ from actual receiver')
        if not hasattr(socket.socket, 'recvmsg'):
            return False
        locator = dict(descriptor, body_bytes=32, layout=None)
        with self._receiving_slot(producer, 288, probe=True) as reservation:
            body, views, cleanup, _ = self._fetch(locator, carrier='probe', deadline=_deadline(deadline_ms), probe=True, reservation=reservation)
            # Receipt proves FD, seals, readonly mapping and exact nonce;
            # cleanup precedes the successful reply, including its reservation.
            views = (); body = None
            cleanup()
            return True

    def finish_shared_probe(self, operation_id, *, deadline_ms):
        _deadline(deadline_ms)
        with self._lock:
            descriptor = self._probes.get(operation_id)
            if descriptor is None: return None
        self.release(descriptor['key'])
        with self._lock:
            self._probes.pop(operation_id, None)
            self._holding_changed()
            self._account_native()
        return None

    def _output_ready(self, key):
        release_or_defer(self, PeerBuffers._mark_ready, self._allocations, key)

    def _close_output(self, key):
        with self._lock:
            self._drain_native_releases()
            state = self._allocations.get(key)
            if state is None: return
            if state.adopted:
                raise BufferError('output is still owned by a published body')
            state.snapshot_value = None
            if state.snapshot_pins or state.view_pins:
                raise BufferError('output is still owned by a native query or derived view pin')
            # close() itself detects exported views before any descriptor grant
            # or accounting is returned. Unknown failure leaves original state.
            if state.mapping is not None:
                state.mapping.close(); state.mapping = None
            if type(state.body) is bytearray:
                # Python's resize guard is the allocator's actual export
                # check; a writable descendant keeps the original slot.
                state.body.append(0); state.body.pop()
            state.body = None
            if state.fd is not None:
                os.close(state.fd); state.fd = None
            if state.grant is not None:
                state.grant.__exit__(None, None, None); state.grant = None
            self._allocations.pop(key)
            self._holding_changed()
            self._account_native()

    def allocate_output(self, size_bytes, *, alignment=64, shared=False, deadline_ms, owner=None):
        _deadline(deadline_ms)
        if owner is not None and (type(owner) is not tuple or len(owner) != 2
                or type(owner[0]) is not str or type(owner[1]) is not int or owner[1] <= 0):
            _fail('INVALID_CONTRACT', 'Output allocation requires its original work identity')
        return WritableOutput(self, size_bytes, alignment=alignment, shared=shared, owner=owner)

    def unpublished_outputs(self, owner):
        with self._lock:
            return any(state.owner == owner and not state.adopted for state in self._allocations.values())


@dataclass
class _OutputState:
    size: int
    owner: tuple | None = None
    mapping: object = None
    fd: int | None = None
    grant: object = None
    body: object = None
    sealed: bool = False
    ready: bool = False
    adopted: int = 0
    snapshot_pins: int = 0
    native_generation: int = 0
    pending_layout: object = None
    view_pins: int = 0


class _OutputViewPin:
    def __init__(self, transport, state):
        self.body = state.body
        state.view_pins += 1
        transport._holding_changed()
        weakref.finalize(self, release_or_defer, transport, self._release, state)

    @staticmethod
    def _release(transport, state):
        state.view_pins -= 1
        if state.ready and not state.view_pins:
            state.snapshot_value = None


class WritableOutput:
    """Original producer allocation; owner finalization only wakes its pump."""
    def __init__(self, transport, size, *, alignment, shared, owner=None):
        if (type(size) is not int or size <= 0 or type(alignment) is not int or alignment <= 0
                or alignment > 4096 or alignment & (alignment - 1) or type(shared) is not bool):
            _fail('INVALID_CONTRACT', 'output allocation requires bounded size/alignment')
        self._transport, self._size = transport, size
        self._key = secrets.token_hex(16)
        state = self._state = _OutputState(size, owner=owner)
        self.buffer = None
        self._seal_pending = None
        with transport._lock:
            transport._reserve_bytes(size)
            if len(transport._allocations) >= transport._bounds.max_pending_events:
                _fail('CAPACITY_PENDING', 'output allocation window exhausted')
            transport._allocations[self._key] = state
            transport._holding_changed()
            try:
                # The original allocation slot reserves the body before any
                # mmap/allocator side effect; rejection restores that slot.
                transport._account_native()
            except BaseException:
                transport._allocations.pop(self._key)
                transport._holding_changed()
                raise
        weakref.finalize(self, transport._output_ready, self._key)
        try:
            # A private output can use the same local sealed primitive without
            # offering a descriptor to another process. No body copy at seal.
            if shared or shared_memory_supported():
                state.grant = transport._new_grant()
                state.fd = _memfd('demiflow-output')
                os.ftruncate(state.fd, size)
                state.mapping = mmap.mmap(state.fd, size, access=mmap.ACCESS_WRITE)
                state.body = state.mapping
            else:
                if alignment != 1:
                    _fail('INVALID_CONTRACT', 'aligned output requires a supported native allocator')
                state.body = bytearray(size)
            self.buffer = memoryview(state.body)
            with transport._lock:
                transport._holding_changed()
                transport._account_native()
        except BaseException:
            transport._output_ready(self._key)
            try:
                self.close()
            except BufferError:
                pass  # A short query pin still owns cleanup; the pump retries.
            raise

    def seal(self, layout):
        """Seal the original allocation after query pins and account its new mapping."""
        with self._transport._lock:
            return self._seal(layout)

    def _seal(self, layout):
        self._transport._drain_native_releases()
        state = self._state
        if state.sealed:
            if self._seal_pending is None or thaw_json(self._seal_pending) != thaw_json(layout):
                _fail('INVALID_CONTRACT', 'output already sealed with another descriptor')
            self._transport._account_native()
            return self._sealed_block()
        state.snapshot_value = None
        if state.snapshot_pins:
            _fail('CAPACITY_PENDING', 'Output seal awaits its original native query pins')
        if self.buffer is None:
            _fail('INVALID_CONTRACT', 'output has no writable allocation to seal')
        # Reject an invalid layout while the caller still owns its original
        # writable allocation. This temporary readonly view never escapes.
        with self.buffer.toreadonly() as view:
            validate_buffer_layout(layout, (view,), bounds=self._transport._bounds, allow_unbound=True)
        if self.buffer is not None:
            self.buffer.release(); self.buffer = None
        if state.fd is not None:
            # Writable child views prevent close/seal and leave the original
            # allocation charged. The caller must actually release them.
            try:
                state.mapping.close()
            except BufferError:
                self.buffer = memoryview(state.body)
                raise
            state.mapping = None
            state.body = None
            fcntl.fcntl(state.fd, _ADD_SEALS, _SEALS)
            state.mapping = mmap.mmap(state.fd, state.size, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
            state.body = state.mapping
        else:
            try:
                # Even without memfd, writable descendants prohibit replacing
                # their original allocation with an untracked private copy.
                state.body.append(0); state.body.pop()
                with self._transport._receiving_slot(self._transport.endpoint, state.size, probe=True):
                    state.snapshot_value = None
                    state.body = bytes(state.body)
                    state.native_generation += 1
                    state.sealed = True
                    from ..contracts.dataflow import _freeze_json
                    self._seal_pending = _freeze_json(thaw_json(layout), 'WritableOutput.layout')
                    state.pending_layout = self._seal_pending
                    self._transport._holding_changed()
            except BaseException:
                if type(state.body) is bytearray and self.buffer is None:
                    self.buffer = memoryview(state.body)
                raise
        state.sealed = True
        if state.fd is not None: state.native_generation += 1
        from ..contracts.dataflow import _freeze_json
        self._seal_pending = _freeze_json(thaw_json(layout), 'WritableOutput.layout')
        state.pending_layout = self._seal_pending
        with self._transport._lock:
            self._transport._holding_changed()
            self._transport._account_native()
        return self._sealed_block()

    def _sealed_block(self):
        import pyarrow as pa
        state = self._state
        raw = pa.py_buffer(state.body)
        # A derived readonly view owns the allocation independently of the
        # writable handle, including the non-mmap allocator path.
        pin = _OutputViewPin(self._transport, state)
        self._transport._account_native()
        views = (memoryview(pa.foreign_buffer(raw.address, raw.size, base=pin)),)
        layout = self._seal_pending
        validate_buffer_layout(layout, views, bounds=self._transport._bounds, allow_unbound=True)
        result = BufferBlock(layout, views, pin, state.size)
        self._seal_pending = None
        state.pending_layout = None
        self._transport._holding_changed()
        return result

    def close(self):
        if self.buffer is not None:
            self.buffer.release(); self.buffer = None
        self._transport._close_output(self._key)


def _read_selection(locator, *, receiver, transport, requirement):
    producer = validate_peer_locator(locator)
    if receiver != transport.endpoint:
        _fail('FENCED', 'read does not belong to bound receiver')
    transport._authorize(producer)
    with transport._lock:
        shared = transport._peers[producer.identity][1]
    carrier = select_transport(mode='memory_incremental', producer=producer, consumer=receiver,
        format=locator['format'], size_bytes=locator['bytes'], offers=locator['offers'],
        direct_ready=False, independent_progress=True, shared_allowed=shared,
        shared_budget_fits=True, tcp_budget_fits=requirement == 'any',
        shm_min_bytes=transport._shared_min_bytes, requirement=requirement)
    return producer, carrier


def _peer_read_cost(locator, carrier, *, shared_backing):
    metadata = 0 if locator['layout'] is None else 3 * len(layout_bytes(locator['layout']))
    size = locator['body_bytes']
    if carrier == 'shm':
        lengths = (size,) if locator['layout'] is None else tuple(b['length'] for b in locator['layout']['buffers'])
        _, size = _packing(locator['layout'], lengths)
    if shared_backing:
        return _native_residency(locator['layout'], backing_bytes=size,
            shared_backing=True, direct_output=True).receiver_bytes
    return size + metadata + 256


def _admit_peer_read(charge, bounds, frame_call):
    from ..contracts.record_codec import admit_workspace
    if frame_call is None:
        admit_workspace(charge, bounds)
    else:
        frame_call(admit_workspace, charge, bounds)


def peer_read_resident_bytes(locator, *, receiver, transport, requirement='any'):
    """Quote this validated pair; actual reading always re-admits its cost.

    The quote opens no connection, adopts no body and grants no capacity.
    Pass frame_call to read_peer for admission against the original work.
    """
    _, carrier = _read_selection(locator, receiver=receiver, transport=transport,
                                 requirement=requirement)
    shared = (requirement == 'same_host_shared' and locator['format'] == 'buffer_views'
              and carrier in ('shm', 'local_channel'))
    return _peer_read_cost(locator, carrier, shared_backing=shared)


def read_peer(locator, *, bounds, receiver, transport, deadline_ms, on_released, requirement='any', frame_call=None):
    deadline = _deadline(deadline_ms)
    producer, carrier = _read_selection(locator, receiver=receiver, transport=transport,
                                       requirement=requirement)
    shared_backing = (requirement == 'same_host_shared' and locator['format'] == 'buffer_views'
                      and carrier in ('shm', 'local_channel'))
    if carrier == 'local_channel':
        with _REGISTRY_LOCK: sender = _REGISTRY.get(producer.identity)
        if sender is None: _fail('FENCED', 'original local sender is absent')
        borrowed = sender.acquire(locator['key'], reader=receiver,
                                  deadline_ms=max(1, int(_remaining(deadline) * 1000)),
                                  shared_backing=shared_backing, bounds=bounds, frame_call=frame_call)
        borrowed.bind_release(on_released)
        return borrowed
    if carrier not in ('tcp', 'shm'):
        _fail('CAPACITY_PENDING', 'no mutually prepared transport is available')
    # Reserve from actual bytes before the network allocation/mapping. Native
    # data stays native; encoded frame decode gets its own original row grant.
    metadata = 0 if locator['layout'] is None else 3 * len(layout_bytes(locator['layout']))
    read_charge = _peer_read_cost(locator, carrier, shared_backing=shared_backing)
    _admit_peer_read(read_charge, bounds, frame_call)
    with transport._receiving_slot(producer, read_charge, shared=carrier == 'shm') as reservation:
        body, views, cleanup, charge = transport._fetch(locator, carrier=carrier, deadline=deadline, reservation=reservation)
        try:
            return transport._borrow(producer, source_key=locator['key'], body=body, format=locator['format'], layout=locator['layout'],
                views=views, charge=read_charge if shared_backing else charge + metadata,
                callback=on_released, cleanup=cleanup, reservation=reservation,
                shared_backing=shared_backing)
        except BaseException:
            views = (); body = None
            if not transport._owns_borrow_cleanup(cleanup):
                cleanup()
            raise


def read_peer_many(locators, *, bounds, receiver, transport, deadline_ms, release_callbacks, requirement='any', frame_call=None):
    if not isinstance(locators, (tuple, list)) or not 1 <= len(locators) <= MAX_PEER_BATCH:
        _fail('BUDGET_EXCEEDED', 'peer read window exceeds original bound')
    if len(release_callbacks) != len(locators):
        _fail('INVALID_CONTRACT', 'peer callbacks differ from read window')
    deadline = _deadline(deadline_ms)
    for locator, callback in zip(locators, release_callbacks):
        yield read_peer(locator, bounds=bounds, receiver=receiver, transport=transport,
                        deadline_ms=max(1, int(_remaining(deadline) * 1000)),
                        on_released=callback, requirement=requirement, frame_call=frame_call)


def deliver_local(payload, *, producer, receiver, deadline_ms, direct=True):
    """Original registered delivery: direct acceptance or the original queue."""
    from ..contracts.transport import transfer_from_document
    block = transfer_from_document(payload['block'])
    if block.peer is None or endpoint_from_document(block.peer['producer']) != producer.endpoint:
        _fail('FENCED', 'direct transfer is not owned by original producer')
    producer._authorize(receiver, shared=True)
    with _REGISTRY_LOCK: target = _REGISTRY.get(receiver.identity)
    if target is None: _fail('FENCED', 'observed local receiver is absent')
    callback = None if target._local_receiver is None else target._local_receiver()
    if direct and callback is not None and 'local_ref' in block.peer['offers']:
        borrowed = producer.acquire(block.peer['key'], reader=receiver, deadline_ms=deadline_ms)
        # The receiver may consume and actually release this borrow before its
        # acceptance returns. Retain the original entry, not its lifetime root;
        # looking it up again would race the legitimate release/ACK removal.
        with target._lock:
            original = target._borrows[borrowed._token]
        try:
            accepted = callback(payload, borrowed)
            if type(accepted) is not bool: _fail('INVALID_CONTRACT', 'direct receiver must return acceptance')
            if accepted:
                with target._lock:
                    if original.callback is None:
                        _fail('INVALID_CONTRACT', 'accepted direct input omitted original release callback')
                return True
        except BaseException:
            borrowed.close(); target.drain_releases()
            raise
        borrowed.close()
        with target._lock:
            entry = target._borrows.get(borrowed._token)
            if entry is not None and (not entry.ready or entry.callback is not None):
                _fail('INVALID_CONTRACT', 'refused direct input retained ownership or acknowledged input')
        target.drain_releases()
    enqueue = None if target._local_enqueue is None else target._local_enqueue()
    if enqueue is None: _fail('FENCED', 'local receiver has no original work queue')
    enqueue(payload)
    return False
