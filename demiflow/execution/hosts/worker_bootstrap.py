"""Worker host entry and Local control connector (U2/S3).

Local control channel = an inherited socketpair carrying length-prefixed strict
JSON (``document()``), bounded. Driver->worker frames are K3 command envelopes;
worker->driver frames are K3 events (Register/Ready/Heartbeat) and command
responses correlated by operation_id. The Ray actor-method connector is S5.

The worker reads a private launch spec, builds a WorkerRuntime, registers, then
serves commands until Drain/Quiesce/Cancel. It never constructs a RunContext.
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import asdict
from pathlib import Path

from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
from demiflow.execution.worker.runtime import validate_worker_launch

LAUNCH_ENV = "DEMIFLOW_WORKER_LAUNCH"
CONTROL_FD_ENV = "DEMIFLOW_WORKER_CONTROL_FD"
_MAX_CONTROL_BYTES = 1 << 20
_MAX_LAUNCH_BYTES = 1 << 16
_CONTROL_BATCH_EVENTS = 64
_CONTROL_READ_CHUNK = 1 << 16


def send_message(sock, message):
    raw = document(message)
    if len(raw) > _MAX_CONTROL_BYTES:
        raise RecoveryContractError("Control message exceeds byte budget")
    sock.sendall(len(raw).to_bytes(4, "big") + raw)


def send_messages(sock, messages):
    """Coalesce only already available, unchanged length-prefixed frames.

    The packet payload ceiling is the original single-message ceiling, not
    that ceiling multiplied by the event count. A maximum-size legacy frame
    retains its four-byte header allowance and is sent alone.
    """
    _send_encoded_messages(sock, (document(message) for message in messages))


def _send_encoded_messages(sock, messages):
    """Send frames already encoded by the original strict document validator."""
    packet = bytearray()
    count = 0
    for raw in messages:
        if len(raw) > _MAX_CONTROL_BYTES:
            raise RecoveryContractError("Control message exceeds byte budget")
        size = 4 + len(raw)
        if packet and (len(packet) + size > _MAX_CONTROL_BYTES
                       or count == _CONTROL_BATCH_EVENTS):
            sock.sendall(packet)
            packet.clear()
            count = 0
        packet.extend(len(raw).to_bytes(4, 'big'))
        packet.extend(raw)
        count += 1
        if len(packet) >= _MAX_CONTROL_BYTES:
            sock.sendall(packet)
            packet.clear()
            count = 0
    if packet:
        sock.sendall(packet)


class ControlFrameReader:
    """One socket owner retains partial frames across nonblocking polls.

    Read-ahead is at most 64 KiB. A larger frame is received only up to its
    declared boundary, then decoded from the detached buffer, without copying
    that buffer. Thus pending raw bytes plus an explicit decode slice stay
    within the original frame ceiling (plus its fixed four-byte header).
    """

    def __init__(self, sock, *, timeout_s):
        self.sock = sock
        self.timeout_s = timeout_s
        self._buffer = bytearray()
        self._partial_at = None
        self._eof = False

    def read_ready(self, *, max_messages, admission=None):
        """Decode only an admitted frame; byte backpressure leaves it here.

        An optional trusted driver admission uses acquire(raw)/accept(value,
        hold). It borrows the original control account, not a new transport
        authority. No admission object means the existing Worker/read path.
        The original finite raw window pays its temporary undecoded slice.
        """
        import select
        if type(max_messages) is not int or max_messages < 1:
            raise RecoveryContractError('Control read needs a positive event budget')
        maximum = min(max_messages, _CONTROL_BATCH_EVENTS)
        messages, decoded_bytes, read_bytes = [], 0, 0
        drained = getattr(admission, 'drained', None)
        while len(messages) < maximum:
            length = int.from_bytes(self._buffer[:4], 'big') if len(self._buffer) >= 4 else None
            if length is not None and length > _MAX_CONTROL_BYTES:
                raise RecoveryContractError('Control message exceeds byte budget')
            frame_bytes = None if length is None else length + 4
            if frame_bytes is not None and len(self._buffer) >= frame_bytes:
                if messages and decoded_bytes + frame_bytes > _MAX_CONTROL_BYTES:
                    break
                hold = None
                if admission is not None:
                    before_read = getattr(admission, 'before_read', None)
                    if before_read is not None and not before_read(sys.getsizeof(self._buffer), 0):
                        break
                    # This finite raw slice is covered by the reader's raw
                    # workspace. No JSON tree exists until acquire succeeds.
                    raw = self._buffer[4:frame_bytes]
                    hold = admission.acquire(raw)
                    if hold is None:
                        del raw
                        break
                    del self._buffer[:frame_bytes]
                elif len(self._buffer) == frame_bytes:
                    raw, self._buffer = self._buffer, bytearray()
                    del raw[:4]
                else:
                    # Coalesced bytes fit the read-ahead window; this slice
                    # and the remaining input together remain bounded.
                    raw = self._buffer[4:frame_bytes]
                    del self._buffer[:frame_bytes]
                try:
                    value = json.loads(raw)
                    if admission is not None:
                        admission.accept(value, hold)
                    messages.append(value)
                except BaseException:
                    if hold is not None:
                        hold.release()
                    raise
                del raw
                if drained is not None:
                    drained(sys.getsizeof(self._buffer) if self._buffer else 0)
                decoded_bytes += frame_bytes
                self._partial_at = None
                more_frames = getattr(admission, 'more_frames', None)
                if more_frames is not None and not more_frames():
                    break
                continue
            if self._eof:
                if self._buffer:
                    raise RecoveryContractError('Truncated control message')
                return tuple(messages) if messages else None
            if self._buffer:
                if self._partial_at is None:
                    self._partial_at = time.monotonic()
                elif time.monotonic() - self._partial_at >= self.timeout_s:
                    raise TimeoutError('Partial control message deadline elapsed')
            if read_bytes >= _MAX_CONTROL_BYTES or not select.select([self.sock], [], [], 0)[0]:
                break
            # An admitted reader shares raw storage with the current frame's
            # decode workspace. Do not pin later frames in that lane before
            # the first frame's size and demand are known: read its header,
            # then its body. The unmetered Worker receiver keeps read-ahead.
            header_bytes = 4 - len(self._buffer) if admission is not None else _CONTROL_READ_CHUNK
            needed = (header_bytes if frame_bytes is None
                      else min(_CONTROL_READ_CHUNK, frame_bytes - len(self._buffer)))
            needed = min(needed, _MAX_CONTROL_BYTES - read_bytes)
            read_room = getattr(admission, 'read_room', None)
            if read_room is not None:
                needed = read_room(sys.getsizeof(self._buffer), needed)
                if not needed:
                    break
            before_read = getattr(admission, 'before_read', None)
            if before_read is not None and not before_read(sys.getsizeof(self._buffer), needed):
                break
            chunk = self.sock.recv(needed)
            if not chunk:
                self._eof = True
                del chunk
                if drained is not None:
                    drained(sys.getsizeof(self._buffer) if self._buffer else 0)
                continue
            self._buffer.extend(chunk)
            read_bytes += len(chunk)
            del chunk
            if drained is not None:
                drained(sys.getsizeof(self._buffer))
        if drained is not None:
            drained(sys.getsizeof(self._buffer) if self._buffer else 0)
        return tuple(messages)


def _recv_exactly(sock, count, *, deadline=None):
    chunks = []
    remaining = count
    while remaining:
        if deadline is None:
            chunk = sock.recv(remaining)
        else:
            timeout = deadline - time.monotonic()
            if timeout <= 0:
                raise TimeoutError('Control receive deadline expired')
            original = sock.gettimeout()
            sock.settimeout(timeout if original is None else min(original, timeout))
            try:
                chunk = sock.recv(remaining)
            finally:
                sock.settimeout(original)
            if time.monotonic() >= deadline:
                raise TimeoutError('Control receive deadline expired')
        if not chunk:
            if remaining == count:
                return None
            raise RecoveryContractError("Truncated control message")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_message(sock, *, deadline=None):
    """Read one bounded control frame within an optional absolute deadline.

    Both the header and every payload fragment spend the same monotonic
    deadline; the caller's socket timeout is restored after each read.
    """
    header = _recv_exactly(sock, 4, deadline=deadline)
    if header is None:
        return None
    length = int.from_bytes(header, "big")
    if length > _MAX_CONTROL_BYTES:
        raise RecoveryContractError("Control message exceeds byte budget")
    raw = _recv_exactly(sock, length, deadline=deadline)
    if raw is None:
        raise RecoveryContractError("Truncated control message")
    return json.loads(raw)


def _run_v3_worker(launch_spec, sock):
    """One socket reader serves replies while the command thread verifies/restores.

    A command may need the driver journal port. Reading its reply on the same
    command thread would deadlock or steal another command's frame. The socket
    loop therefore owns all reads and the bounded mailbox correlates replies.
    """
    import queue
    import select
    import socket
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.worker.mailbox import ControlMailbox
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.worker.runtime import WorkerRuntime

    config = dict(launch_spec["dataflow_v3"])
    bounds = Bounds(**config["bounds"])
    stop = threading.Event()
    send_lock = threading.Lock()
    # The business thread can need a journal RPC just after its preceding
    # reply. Wake the single socket reader instead of adding a polling tick
    # to every fenced disk allocation. This carries no payload or authority.
    wake_reader, wake_writer = socket.socketpair()
    wake_reader.setblocking(False)
    wake_writer.setblocking(False)

    def wake_outbox():
        try:
            wake_writer.send(b'\0')
        except BlockingIOError:
            pass  # A wake is already pending in the bounded kernel buffer.
        except OSError:
            if not stop.is_set():
                raise

    def check_stop():
        if stop.is_set():
            raise DataflowError("CANCELLED", "worker host is stopping")

    def send(frame):
        with send_lock:
            send_message(sock, frame)

    mailbox = ControlMailbox(bounds=bounds, check_stop=check_stop, on_outbox=wake_outbox)
    mailbox.check_stop = check_stop
    # The initial store only reads the authenticated grant; RuntimeServices
    # replaces it with the worker journal port before any write is admitted.
    mailbox.store = RunArtifactStore(root=Path(config["store_root"]),
        store_id=config["store_id"], journal=None, bounds=bounds,
        reclamation_binding=config['reclamation_binding'])
    config.update(transport=mailbox, mailbox=mailbox)
    launch_spec = dict(launch_spec, dataflow_v3=config)
    runtime = WorkerRuntime(launch_spec, control=send,
                            peer_bind_host=config.get("peer_bind_host", "127.0.0.1"))
    commands = queue.Queue(maxsize=bounds.max_pending_events)

    def serve_commands():
        try:
            while not stop.is_set():
                try:
                    message = commands.get(timeout=0.05)
                except queue.Empty:
                    continue
                try:
                    if message.get('type') == 'lease_control':
                        from .lease_renewal import application_reply
                        send(application_reply(runtime, message['command'], bounds=bounds))
                    elif runtime.handle_socket_command(message, bounds=bounds, send=send):
                        stop.set()
                finally:
                    commands.task_done()
        finally:
            stop.set()
            wake_outbox()

    runtime.register()
    reader = ControlFrameReader(sock, timeout_s=bounds.timeout_ms / 1000)
    command_thread = threading.Thread(target=serve_commands, name="dataflow-commands", daemon=True)
    command_thread.start()
    try:
        while not stop.is_set():
            messages = reader.read_ready(max_messages=bounds.max_pending_events)
            if messages is None:
                break
            for message in messages:
                if message.get("type") == "control_reply":
                    reply = decode_wire(message["wire"].encode(), type_name="ControlReply", bounds=bounds)
                    mailbox.deliver(reply)
                else:
                    try:
                        commands.put_nowait(message)
                    except queue.Full:
                        raise DataflowError("BUDGET_EXCEEDED", "worker command queue is full")
            events = mailbox.drain(max_events=min(bounds.max_pending_events, _CONTROL_BATCH_EVENTS))
            with send_lock:
                send_messages(sock, ({"type": "worker_event", "event":
                    json.loads(encode_wire(event, type_name="WorkerEvent", bounds=bounds))["payload"]}
                    for event in events))
            if messages or events:
                continue
            ready = select.select([sock, wake_reader], [], [], 0.05)[0]
            if wake_reader in ready:
                try:
                    while wake_reader.recv(4096):
                        pass
                except BlockingIOError:
                    pass
    finally:
        stop.set()
        mailbox.close()
        try:
            command_thread.join(timeout=bounds.timeout_ms / 1000)
            if not command_thread.is_alive():
                runtime.close()
        finally:
            wake_reader.close()
            wake_writer.close()
            sock.close()
    return runtime


def run_worker(launch_spec, sock):
    """Serve only the current sealed Worker through the common socket protocol."""
    validate_worker_launch(launch_spec)
    _validate_v3_launch(launch_spec)
    return _run_v3_worker(launch_spec, sock)


def _validate_v3_launch(launch_spec):
    """Fail before business on a wrong entrypoint or malformed code pin (B019)."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    v3 = launch_spec.get("dataflow_v3")
    if not isinstance(v3, dict):
        raise DataflowError("INVALID_CONTRACT", "v3 launch payload is missing")
    if v3.get("entrypoint") != "dataflow_worker_v3":
        raise DataflowError("INVALID_CONTRACT", "unsupported v3 worker entrypoint",
                            context={"entrypoint": str(v3.get("entrypoint"))})
    pin = v3.get("code_pin")
    if not isinstance(pin, str) or len(pin) != 64 or any(char not in '0123456789abcdef' for char in pin):
        raise DataflowError("CODE_MISMATCH", "v3 code pin must be a 64-hex digest")
    if "assignment" not in v3:
        raise DataflowError("INVALID_CONTRACT", "v3 assignment artifact is missing")
    if 'reclamation_binding' not in v3:
        raise DataflowError('INVALID_CONTRACT', 'v3 launch is missing its original reclamation binding')
    from demiflow.execution.storage.lease import validate_reclamation_binding
    validate_reclamation_binding(v3['reclamation_binding'], store_id=v3['store_id'])
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.recovery_contract import identifier
    bounds = Bounds(**v3['bounds'])
    identifier(v3['host_id'])
    for field in ('source_domains', 'store_domains'):
        domains = v3.get(field)
        if (type(domains) is not list or len(domains) > bounds.max_nodes
                or any(type(domain) is not str for domain in domains)
                or domains != sorted(set(domains))):
            raise DataflowError('INVALID_CONTRACT', 'v3 launch lacks canonical original '+field)
        for domain in domains:
            identifier(domain)
    if v3['store_id'] not in v3['store_domains']:
        raise DataflowError('FENCED', 'v3 launch store has no original host domain proof')


def main():
    launch_path = Path(os.environ[LAUNCH_ENV])
    control_fd = int(os.environ[CONTROL_FD_ENV])
    with socket.socket(fileno=control_fd) as sock:
        try:
            with launch_path.open('rb') as stream:
                raw = stream.read(_MAX_LAUNCH_BYTES + 1)
            if len(raw) > _MAX_LAUNCH_BYTES:
                raise RecoveryContractError("Worker launch spec exceeds byte budget")
            launch_spec = json.loads(raw)
        finally:
            launch_path.unlink(missing_ok=True)
        run_worker(launch_spec, sock)


def spawn_local_worker(launch_spec, *, log_path=None):
    """Driver-side Local connector: private launch spec + inherited socketpair.

    Returns (process, driver_socket, launch_path). The managed process_unit
    spawn (unit lock, owner-alive bootstrap guard, capacity) is wired by chain.py
    in S4; this exercises the real worker process lifecycle over a real channel.
    """
    validate_worker_launch(launch_spec)
    driver_sock, child_sock = socket.socketpair()
    descriptor, launch_path = tempfile.mkstemp(prefix="demiflow-worker-launch-", suffix=".json")
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(document(launch_spec))
        os.chmod(launch_path, 0o600)
        env = dict(os.environ)
        env[LAUNCH_ENV] = launch_path
        env[CONTROL_FD_ENV] = str(child_sock.fileno())
        argv = [sys.executable, "-B", "-m", 'demiflow.execution.hosts.worker_bootstrap']
        stdout = subprocess.DEVNULL if log_path is None else open(log_path, "ab")
        try:
            process = subprocess.Popen(
                argv, env=env, stdin=subprocess.DEVNULL, stdout=stdout,
                stderr=subprocess.STDOUT, pass_fds=(child_sock.fileno(),),
                start_new_session=True)
        finally:
            if log_path is not None:
                stdout.close()
    except BaseException:
        driver_sock.close()
        Path(launch_path).unlink(missing_ok=True)
        raise
    finally:
        child_sock.close()
    return process, driver_sock, launch_path


class LocalControlConnector:
    """Socketpair control connector for the managed Local process unit (S4).

    The chain stages a private worker launch spec per allocation; the resource
    provider asks for the spawn payload (inherited child fd + launch env) just
    before ``process_unit.spawn`` performs the supervised Popen, then confirms
    the spawn so the driver keeps its end and releases the child end. This is the
    Local half of the provider-specific control connector (Ray actor methods are
    S5); the worker bootstrap/runtime/progress code is identical across providers.
    """

    def __init__(self):
        self._staged = {}
        self._pending = {}
        self.driver_socks = {}

    def stage(self, allocation_id, launch_spec):
        validate_worker_launch(launch_spec)
        if allocation_id in self._staged and self._staged[allocation_id] != launch_spec:
            raise ProtocolError('FENCED', 'Original allocation launch changed after staging')
        self._staged[allocation_id] = launch_spec

    def spawn_payload(self, allocation_id):
        launch_spec = self._staged.pop(allocation_id)
        driver_sock, child_sock = socket.socketpair()
        descriptor, launch_path = tempfile.mkstemp(prefix="demiflow-worker-launch-", suffix=".json")
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(document(launch_spec))
            os.chmod(launch_path, 0o600)
        except BaseException:
            driver_sock.close()
            child_sock.close()
            Path(launch_path).unlink(missing_ok=True)
            raise
        self._pending[allocation_id] = (driver_sock, child_sock, launch_path)
        return {"extra_env": {LAUNCH_ENV: launch_path, CONTROL_FD_ENV: str(child_sock.fileno())},
                "extra_pass_fds": (child_sock.fileno(),)}

    def spawned(self, allocation_id):
        driver_sock, child_sock, launch_path = self._pending.pop(allocation_id)
        child_sock.close()
        self.driver_socks[allocation_id] = driver_sock
        return driver_sock

    def abort(self, allocation_id):
        pending = self._pending.pop(allocation_id, None)
        self._staged.pop(allocation_id, None)
        if pending is not None:
            driver_sock, child_sock, launch_path = pending
            driver_sock.close()
            child_sock.close()
            Path(launch_path).unlink(missing_ok=True)

    def close(self, allocation_id):
        sock = self.driver_socks.pop(allocation_id, None)
        if sock is not None:
            sock.close()
        self.abort(allocation_id)


if __name__ == "__main__":
    main()
