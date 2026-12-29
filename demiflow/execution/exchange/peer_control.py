"""Bounded one-way DATA / reverse receipts on installed Worker pairs.

Only PeerBuffers' existing accept thread touches live network streams. A
Worker service drains complete descriptions, never a socket or a body.
"""
from collections import deque
import json
import select
import socket
import struct
import threading
import time

from ..contracts.dataflow_errors import DataflowError
from ..contracts.transport import decode_peer_frame, encode_peer_frame

MAX_FRAME = 64 << 10
# Two 128-byte partitions, edge digest, epoch, schema and field names.
_ROUTE_BYTES = 640
_HEADER = struct.Struct('!I')


def fits_remote_window(bounds, streams, incoming_rows, upstream):
    # One unresolved descriptor and one tail per logical stream. Prefixes
    # are bounded by row credit. Delayed releases are bounded by each
    # producer's physical publication table, independently of row credit.
    limit = min(bounds.max_control_bytes, bounds.max_resident_bytes // 8)
    replies = incoming_rows + upstream * bounds.max_pending_events + 4 * streams
    # Identifiers are restricted ASCII, the three ACK shapes fit 1 KiB.
    # Use the complete frame ceiling for tails and descriptions.
    return (streams <= bounds.max_pending_events
            and streams * 2 * (MAX_FRAME + _HEADER.size) + replies * 1024 <= limit // 2)


class _Link:
    def __init__(self, sock, grant, expires):
        self.sock, self.grant, self.expires = sock, grant, expires
        self.key = None
        self.buffer = bytearray()
        self.needed = 32
        self.sent = deque()
        self.replaceable = None

    def advance(self, count):
        """Under the control lock, freeze any frame that has begun transmission."""
        part = self.sent[0]
        if count:
            if len(self.sent) == 1:
                self.replaceable = None
            if count == len(part):
                self.sent.popleft()
            else:
                self.sent[0] = part[count:]

    def close(self):
        self.sock.close()
        self.grant.__exit__(None, None, None)


class PeerControl:
    """One bounded mailbox per physical instance. No business callbacks."""
    def __init__(self, peer):
        self.peer = peer
        self.lock = threading.Lock()
        self.listener = self.pulse = None
        self.files = []
        self.links = {}
        self.allowed = {}
        self.installed = {}
        self.routes = {}
        self.inbox = deque()
        self.queued = self.received = self.descriptions = 0
        self.failure = None
        self.limit = min(peer._bounds.max_control_bytes, peer._bounds.max_resident_bytes // 8)
        self.timeout = peer._bounds.timeout_ms / 1000

    @property
    def charge(self):
        return (self.queued + self.received + self.descriptions
                + len(self.links) * (MAX_FRAME + 1024) + max(len(self.allowed), len(self.installed)) * 2048
                + len(self.routes) * 1024)

    @property
    def has_descriptor_room(self):
        # Leave space for one more bounded transport descriptor. Application
        # data and variable-sized attributes never enter this frame.
        return self.descriptions + 2 * MAX_FRAME <= self.limit

    def _start(self):
        if self.pulse is None:
            grant = self.peer._new_grant(2)
            try:
                pair = socket.socketpair()
                for sock in pair:
                    sock.setblocking(False)
                self.pulse = pair
                self.files.append(grant)
            except BaseException:
                grant.__exit__(None, None, None)
                raise

    def prepare(self):
        with self.lock:
            self._start()
            if self.listener is None:
                grant = self.peer._new_grant()
                sock = socket.socket()
                try:
                    sock.bind((self.peer._host, 0))
                    sock.listen()
                    sock.setblocking(False)
                except BaseException:
                    sock.close()
                    grant.__exit__(None, None, None)
                    raise
                self.files.append(grant)
                self.listener = sock
            host, port = self.listener.getsockname()
            return dict(host=host, port=port)

    def install(self, key, address, *, sender, local=None, route=None, binding=None):
        with self.lock:
            endpoint = None if address is None else (address['host'], address['port'])
            installed = (sender, endpoint, binding)
            if key in self.installed:
                if key not in self.allowed or self.installed[key] != installed or self.routes.get(key) != route:
                    raise DataflowError('FENCED', 'Control grant changed its installed route')
                return
            if key in self.routes or (route is not None and address is None):
                raise DataflowError('FENCED', 'Single route needs a fresh socket grant')
            if not self.has_descriptor_room:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Peer lacks a full control descriptor slot')
            if max(len(self.allowed), len(self.routes), len(self.installed)) >= min(128, self.peer._bounds.max_pending_events):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Peer control binding table is full')
            if address is None:
                if local is None:
                    raise DataflowError('FENCED', 'Local control has no authorized peer')
                self.installed[key] = installed
                self.allowed[key] = local
                return
            if not sender and (self.listener is None or self.listener.getsockname() != endpoint):
                raise DataflowError('FENCED', 'Receiver control endpoint changed')
            self._start()
            self.allowed[key] = None
            if route is not None:
                self.routes[key] = route
            if not sender:
                self.installed[key] = installed
                return
            grant = self.peer._new_grant()
            sock = socket.socket()
            try:
                sock.settimeout(min(3., self.timeout))
                sock.connect((address['host'], address['port']))
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.sendall(bytes.fromhex(key))
                # An empty stream can have a reverse EOF receipt before the
                # first DATA. Finish authentication before activation.
                if sock.recv(1) != b'1':
                    raise DataflowError('FENCED', 'Peer did not confirm its installed binding')
                sock.setblocking(False)
            except BaseException:
                sock.close()
                grant.__exit__(None, None, None)
                raise
            link = _Link(sock, grant, None)
            link.key, link.needed = key, _HEADER.size
            self.installed[key] = installed
            self.links[sock] = self.allowed[key] = link
            self._notify()

    def _notify(self):
        try:
            self.pulse[1].send(b'x')
        except BlockingIOError:
            pass

    def send(self, key, payload):
        # Both the business loop and the release service enqueue here.
        with self.lock:
            dest = self.allowed.get(key)
            if dest is None or self.failure:
                raise DataflowError('UNKNOWN_EFFECT', 'Peer control stream is unavailable')
            if isinstance(dest, _Link):
                route = self.routes.get(key)
                raw = (encode_peer_frame(payload, route=route) if route is not None else
                       json.dumps(payload, separators=(',', ':'), allow_nan=False).encode())
                room = self.limit if 'phase' in payload else self.limit // 2
                # Only a real release can subsume an entirely unsent admission.
                # Never wait for it. Queue decisions, gaps and EOF retain FIFO.
                receipt = None
                if payload.get('phase') == 'consumer' and payload.get('admitted') is True:
                    receipt = (payload['delivery_id'], payload['producer_partition'], payload['consumed_rows'])
                replace_tail = (receipt is not None and payload.get('released') is True
                                and dest.replaceable == receipt)
                previous = len(dest.sent[-1]) if replace_tail else 0
                restored = len(raw) + (_ROUTE_BYTES if route is not None else 0)
                if restored > MAX_FRAME or self.queued - previous + len(raw) + _HEADER.size > room:
                    raise DataflowError('BUDGET_EXCEEDED', 'Peer control send window exhausted')
                if not dest.sent:
                    dest.expires = time.monotonic() + self.timeout
                frame = memoryview(_HEADER.pack(len(raw)) + raw)
                if replace_tail:
                    dest.sent[-1] = frame
                else:
                    dest.sent.append(frame)
                dest.replaceable = receipt if payload.get('released') is False else None
                self.queued += len(frame) - previous
                self._notify()
                return
        # Same-process control uses the registered mailbox. Never nest two
        # peer locks, or call a runner from the opposite Worker.
        from ..contracts.record_codec import metadata_bytes
        with dest.lock:
            if dest.allowed.get(key) is not self:
                raise DataflowError('FENCED', 'Local peer control is not installed')
            dest._put(key, payload, metadata_bytes(payload))
        dest.peer._wake()

    def _put(self, key, value, size):
        if self.received + size > self.limit or len(self.inbox) >= self.peer._bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Peer control receive window exhausted')
        self.received += size
        self.inbox.append((key, value, size))

    def take(self):
        with self.lock:
            if self.failure:
                raise DataflowError('UNKNOWN_EFFECT', 'Worker exchange control failed') from self.failure
            if not self.inbox:
                return None
            paused = self.pulse is not None and not self._read_room()
            key, value, size = self.inbox.popleft()
            self.received -= size
            if paused and self._read_room():
                self._notify()
            route = self.routes.pop(key, None) if value is None else self.routes.get(key)
        if type(value) is bytes:
            value = decode_peer_frame(value, route=route) if route is not None else json.loads(value)
        return key, value

    def _read(self, link):
        chunk = link.sock.recv(link.needed - len(link.buffer))
        if not chunk:
            if link.buffer or link.needed != 4 or link.sent:
                raise DataflowError('UNKNOWN_EFFECT', 'Interrupted peer control frame')
            self._put(link.key, None, 0)
            del self.links[link.sock]
            self.allowed.pop(link.key)
            link.close()
            return
        link.buffer.extend(chunk)
        if len(link.buffer) == link.needed:
            if link.key is None:
                key = link.buffer.hex()
                if key not in self.allowed or self.allowed[key] is not None:
                    raise DataflowError('FENCED', 'Control stream lacks a fresh binding')
                link.key, link.needed = key, 4
                self.allowed[key] = link
                if link.sock.send(b'1') != 1:
                    raise DataflowError('UNKNOWN_EFFECT', 'Peer handshake could not finish')
            elif link.needed == 4:
                link.needed, = _HEADER.unpack(link.buffer)
                if not 4 < link.needed <= MAX_FRAME:
                    raise DataflowError('INVALID_CONTRACT', 'Peer control frame length out of bounds')
            else:
                # Reserve restored descriptor space before decode. The raw
                # bytes may be followed by EOF before the Worker drains them.
                size = link.needed + (_ROUTE_BYTES if link.key in self.routes else 0)
                if size > MAX_FRAME:
                    raise DataflowError('INVALID_CONTRACT', 'Restored control frame exceeds descriptor limit')
                self._put(link.key, bytes(link.buffer), size)
                link.needed = 4
            link.buffer.clear()
        link.expires = (None if link.needed == 4 and not link.buffer and not link.sent
                        else time.monotonic() + self.timeout)

    def _read_room(self):
        return (len(self.inbox) < self.peer._bounds.max_pending_events
                and self.received + MAX_FRAME <= self.limit)

    def poll(self, listeners):
        if self.pulse is None or self.failure:
            return select.select(listeners, (), (), .02)[0]
        with self.lock:
            read = [*listeners, self.pulse[0]]
            # Leave complete frames in TCP while the bounded inbox is full.
            # Pending handshakes never depend on business consumption.
            read.extend(sock for sock, link in self.links.items()
                        if link.key is None or self._read_room())
            if self.listener is not None:
                read.append(self.listener)
            write = [sock for sock, link in self.links.items() if link.sent]
        ready, writable, _ = select.select(read, write, (), .02)
        try:
            with self.lock:
                # Only the I/O owner closes a selected socket. Work cleanup
                # has already revoked permission and verified the last write.
                for sock, link in tuple(self.links.items()):
                    if link.key is not None and link.key not in self.allowed:
                        del self.links[sock]
                        link.close()
                for sock in ready:
                    if sock is self.pulse[0]:
                        sock.recv(4096)
                    elif sock is self.listener:
                        if len(self.links) >= len(self.allowed):
                            raise DataflowError('FENCED', 'Unexpected control connection')
                        grant = self.peer._new_grant()
                        stream = None
                        try:
                            stream, _ = sock.accept()
                            stream.setblocking(False)
                            stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                            self.links[stream] = _Link(stream, grant, time.monotonic() + self.timeout)
                        except BaseException:
                            if stream is not None:
                                stream.close()
                            grant.__exit__(None, None, None)
                            raise
                    elif sock in self.links:
                        link = self.links[sock]
                        if link.key is None or self._read_room():
                            self._read(link)
                for sock in writable:
                    link = self.links.get(sock)
                    if link is None:
                        continue  # read may have observed EOF in this poll
                    part = link.sent[0]
                    count = sock.send(part)
                    self.queued -= count
                    link.advance(count)
                    if count and link.sent:
                        link.expires = time.monotonic() + self.timeout
                    elif not link.sent and not link.buffer and link.needed == 4:
                        link.expires = None
                if any(link.expires and link.expires < time.monotonic() for link in self.links.values()):
                    raise DataflowError('DEADLINE_EXCEEDED', 'Peer control stream stalled')
                wake = self.inbox or writable
        except Exception as error:
            self.failure = error
            wake = True
        if wake:
            self.peer._wake()
        return [sock for sock in ready if sock in listeners]

    def retire(self):
        """A physical instance hosts one live Work at a time."""
        with self.lock:
            if self.failure or self.queued or self.descriptions or any(v is not None for _, v, _ in self.inbox):
                raise DataflowError('UNKNOWN_EFFECT', 'Peer control retired before original drain')
            self.allowed.clear()
            self.installed.clear()
            self.routes.clear()
            self.inbox.clear()
            if self.pulse is not None:
                self._notify()

    def close(self):
        with self.lock:
            for link in self.links.values():
                link.close()
            self.links.clear()
            self.allowed.clear()
            self.installed.clear()
            self.routes.clear()
            if self.listener is not None:
                self.listener.close()
            for sock in self.pulse or ():
                sock.close()
            for grant in self.files:
                grant.__exit__(None, None, None)
            self.files.clear()
