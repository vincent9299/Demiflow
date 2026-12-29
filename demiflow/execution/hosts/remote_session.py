"""OpenSSH control for an authenticated native host, before Worker admission."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import ipaddress
import json
import math
import os
import re
import secrets
import select
import subprocess
import threading
import time

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
from demiflow.execution.hosts.worker_bootstrap import _MAX_CONTROL_BYTES as MAX_WORKER_CONTROL_BYTES
from demiflow.execution.contracts.recovery_contract import (
    RecoveryContractError, document, identifier, identity,
)

REMOTE_HOST_COMMAND = "demiflow-remote-host-v1"
CHALLENGE_MEDIA_TYPE = "application/vnd.demiflow.host-read-challenge.v1"
VERSION = 1
MAX_FRAME_BYTES = 16 * 1024
MAX_PROBE_BYTES = 256
MAX_OPERATION_MS = 120_000

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_BOOT = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\Z")
_SSH_HOST = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}\Z")
_SSH_USER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}\Z")
_SSH_PATH = re.compile(r"/[A-Za-z0-9_./-]{1,1023}\Z")
_ERROR_MESSAGES = {
    "BUDGET_EXCEEDED": "Remote host control frame exceeds its bound",
    "CODE_MISMATCH": "Remote host runtime or protocol differs from its deployment",
    "CORRUPT_ARTIFACT": "Remote host could not authenticate the shared artifact challenge",
    "DEADLINE_EXCEEDED": "Remote host control deadline elapsed",
    "FENCED": "Remote host control identity differs from the original binding",
    "INTERNAL_PROTOCOL": "Remote host did not produce a valid control frame",
    "RESOURCE_INFEASIBLE": "Remote host identity or artifact domain is unavailable",
    "INVALID_CONTRACT": "Remote host resource request does not satisfy its contract",
    "UNSUPPORTED_CAPABILITY": "Remote host resource capability is unsupported",
    "UNKNOWN_EFFECT": "Remote host resource outcome remains unknown",
}


def _valid(pattern, value):
    return type(value) is str and pattern.fullmatch(value) is not None


def _identifier(value):
    try:
        return identifier(value)
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT", "Invalid remote host control identity") from exc


def _ssh_host(value):
    if _valid(_SSH_HOST, value):
        return True
    if type(value) is not str or "%" in value or len(value) > 45:
        return False
    try:
        ipaddress.IPv6Address(value)
    except ValueError:
        return False
    return True


def _data_address(value):
    if type(value) is not str:
        raise DataflowError("INVALID_CONTRACT", "Native data address must be a specific IPv4 address")
    try:
        address = ipaddress.IPv4Address(value)
    except ValueError as exc:
        raise DataflowError("INVALID_CONTRACT", "Native data address must be a specific IPv4 address") from exc
    if address.is_unspecified or address.is_multicast or value == "255.255.255.255":
        raise DataflowError("INVALID_CONTRACT", "Native data address must be a specific IPv4 unicast address")
    return str(address)


@dataclass(frozen=True)
class RemoteHostRef:
    """A trusted deployment entry; no shell or process arguments are part of it."""

    deployment_id: str
    host_id: str
    runtime_revision: str
    ssh_host: str
    ssh_user: str
    known_hosts: str
    identity_file: str
    ssh_port: int = 22
    boot_id: str | None = None

    def __post_init__(self):
        _identifier(self.deployment_id)
        if (not _valid(_DIGEST, self.host_id) or not _valid(_DIGEST, self.runtime_revision)
                or (self.boot_id is not None and not _valid(_BOOT, self.boot_id))
                or not _ssh_host(self.ssh_host) or not _valid(_SSH_USER, self.ssh_user)
                or not _valid(_SSH_PATH, self.known_hosts) or not _valid(_SSH_PATH, self.identity_file)
                or type(self.ssh_port) is not int or not 1 <= self.ssh_port <= 65535):
            raise DataflowError("INVALID_CONTRACT", "Invalid fixed OpenSSH deployment entry")


@dataclass(frozen=True)
class HostRunIdentity:
    run_id: str
    attempt: int
    fence: str

    def __post_init__(self):
        _identifier(self.run_id)
        _identifier(self.fence)
        if type(self.attempt) is not int or not 1 <= self.attempt < 2**63:
            raise DataflowError("INVALID_CONTRACT", "Invalid remote host run attempt")


@dataclass(frozen=True)
class HostObservation:
    deployment_id: str
    host_id: str
    boot_id: str
    runtime_revision: str
    protocol_major: int
    protocol_minor: int
    manager_pid: int
    manager_start: int

    def __post_init__(self):
        _identifier(self.deployment_id)
        if (not _valid(_DIGEST, self.host_id) or not _valid(_BOOT, self.boot_id)
                or not _valid(_DIGEST, self.runtime_revision)
                or any(type(value) is not int or not 0 <= value < 2**63 for value in
                       (self.protocol_major, self.protocol_minor, self.manager_pid, self.manager_start))
                or self.manager_pid == 0 or self.manager_start == 0):
            raise DataflowError("INTERNAL_PROTOCOL", "Invalid observed remote host identity")


@dataclass(frozen=True)
class ArtifactReadProof:
    host_id: str
    boot_id: str
    store_id: str
    digest: str
    size_bytes: int
    operation_id: str


def _remaining(deadline):
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise DataflowError("INVALID_CONTRACT", "Remote host control needs a monotonic deadline")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise DataflowError("DEADLINE_EXCEEDED", _ERROR_MESSAGES["DEADLINE_EXCEEDED"])
    return remaining


def _remaining_ms(deadline):
    remaining = min(_remaining(deadline), MAX_OPERATION_MS / 1000)
    milliseconds = int(remaining * 1000)
    if milliseconds < 1:
        raise DataflowError("DEADLINE_EXCEEDED", _ERROR_MESSAGES["DEADLINE_EXCEEDED"])
    return milliseconds


def _peer_deadline(frame, outer):
    remaining_ms = frame["remaining_ms"]
    if type(remaining_ms) is not int or not 1 <= remaining_ms <= MAX_OPERATION_MS:
        raise DataflowError("INTERNAL_PROTOCOL", "Invalid remote host remaining deadline")
    return min(outer, time.monotonic() + remaining_ms / 1000)


def _reject_duplicates(pairs):
    mapping = dict(pairs)
    if len(mapping) != len(pairs):
        raise ValueError("Duplicate keys in a remote host control frame")
    return mapping


class _FramedPipes:
    """One owner, one bounded canonical length-prefix message at a time."""

    def __init__(self, read_fd, write_fd):
        self._read_fd = read_fd
        self._write_fd = write_fd
        os.set_blocking(read_fd, False)
        os.set_blocking(write_fd, False)

    @staticmethod
    def _ready(fd, events, deadline):
        poller = select.poll()
        poller.register(fd, events)
        while not poller.poll(min(120_000, math.ceil(_remaining(deadline) * 1000))):
            _remaining(deadline)
        _remaining(deadline)

    def _read(self, count, deadline, *, before_frame=False, truncated_code="INTERNAL_PROTOCOL"):
        result = bytearray()
        while len(result) < count:
            try:
                self._ready(self._read_fd, select.POLLIN, deadline)
                part = os.read(self._read_fd, count - len(result))
            except BlockingIOError:
                continue
            except OSError as exc:
                raise DataflowError("UNKNOWN_EFFECT", "Remote host control input was lost") from exc
            if not part:
                if before_frame and not result:
                    return None
                raise DataflowError(truncated_code, "Truncated remote host control frame")
            result.extend(part)
        return result

    def receive(self, deadline, *, admission=None):
        header = self._read(4, deadline, before_frame=True)
        if header is None:
            return None
        length = int.from_bytes(header, "big")
        if length == 0 or length > MAX_FRAME_BYTES:
            raise DataflowError("BUDGET_EXCEEDED", _ERROR_MESSAGES["BUDGET_EXCEEDED"])
        raw = self._read(length, deadline)
        def decode(raw):
            try:
                value = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicates)
                document(value, maximum=MAX_FRAME_BYTES)
            except (ValueError, RecursionError, RecoveryContractError) as exc:
                raise DataflowError("INTERNAL_PROTOCOL", _ERROR_MESSAGES["INTERNAL_PROTOCOL"]) from exc
            return value
        return decode(raw) if admission is None else admission.decode_host(raw, decode)

    def send(self, value, deadline):
        try:
            raw = document(value, maximum=MAX_FRAME_BYTES)
        except RecoveryContractError as exc:
            raise DataflowError("BUDGET_EXCEEDED", _ERROR_MESSAGES["BUDGET_EXCEEDED"]) from exc
        self._send_frame(raw, deadline)

    def send_worker(self, raw, deadline):
        if not 1 <= len(raw) <= MAX_WORKER_CONTROL_BYTES:
            raise DataflowError("BUDGET_EXCEEDED", "Worker control sidecar exceeds its original frame bound")
        self._send_frame(raw, deadline)

    def receive_worker(self, metadata, deadline):
        _fields(metadata, ("bytes", "sha256"))
        count = metadata["bytes"]
        if type(count) is not int or not 1 <= count <= MAX_WORKER_CONTROL_BYTES:
            raise DataflowError("BUDGET_EXCEEDED", "Worker control sidecar exceeds its original frame bound")
        if not _valid(_DIGEST, metadata["sha256"]):
            raise DataflowError("INTERNAL_PROTOCOL", "Worker control sidecar digest is invalid")
        header = self._read(4, deadline, truncated_code="UNKNOWN_EFFECT")
        if int.from_bytes(header, "big") != count:
            raise DataflowError("INTERNAL_PROTOCOL", "Worker control sidecar has inconsistent frame length")
        raw = self._read(count, deadline, truncated_code="UNKNOWN_EFFECT")
        if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), metadata["sha256"]):
            raise DataflowError("INTERNAL_PROTOCOL", "Worker control sidecar differs from its frame digest")
        return raw

    def _send_frame(self, raw, deadline):
        for segment in (len(raw).to_bytes(4, "big"), raw):
            remaining = memoryview(segment)
            while remaining:
                try:
                    self._ready(self._write_fd, select.POLLOUT, deadline)
                    count = os.write(self._write_fd, remaining)
                except BlockingIOError:
                    continue
                except OSError as exc:
                    raise DataflowError("UNKNOWN_EFFECT", "Remote host control output was lost") from exc
                remaining = remaining[count:]


def _ssh_argv(host):
    return (
        "/usr/bin/ssh", "-F", "/dev/null", "-T",
        "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oUpdateHostKeys=no", "-oVerifyHostKeyDNS=no",
        "-oGlobalKnownHostsFile=/dev/null", "-oUserKnownHostsFile=" + host.known_hosts,
        "-oIdentitiesOnly=yes", "-oIdentityAgent=none", "-i", host.identity_file,
        "-oPreferredAuthentications=publickey", "-oClearAllForwardings=yes",
        "-oForwardAgent=no", "-oPermitLocalCommand=no", "-oControlPath=none",
        "-p", str(host.ssh_port), "-l", host.ssh_user,
        "--", host.ssh_host, REMOTE_HOST_COMMAND,
    )


def _start_transport(host):
    # Stdout is a binary protocol. The client's diagnostics go to inherited stderr.
    return subprocess.Popen(_ssh_argv(host), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            bufsize=0, close_fds=True)


def _fields(value, keys):
    if type(value) is not dict or set(value) != set(keys):
        raise DataflowError("INTERNAL_PROTOCOL", "Unexpected remote host control fields")


def _frame(kind, nonce, operation_id, body):
    return {"version": VERSION, "kind": kind, "session": nonce,
            "operation_id": operation_id, "body": body}


def _check_frame(frame):
    _fields(frame, ("version", "kind", "session", "operation_id", "body"))
    if type(frame["version"]) is not int or frame["version"] != VERSION:
        raise DataflowError("CODE_MISMATCH", "Incompatible remote host control version")
    if not _valid(_DIGEST, frame["session"]) or not _valid(_DIGEST, frame["operation_id"]):
        raise DataflowError("INTERNAL_PROTOCOL", "Invalid remote host control correlation")


def _expected(host, boot):
    return {"deployment_id": host.deployment_id, "host_id": host.host_id, "boot_id": boot,
            "runtime_revision": host.runtime_revision,
            "protocol_major": WORKER_PROTOCOL_VERSION["major"],
            "protocol_minor": WORKER_PROTOCOL_VERSION["minor"]}


def _check_identity(expected, observed):
    _fields(expected, ("deployment_id", "host_id", "boot_id", "runtime_revision",
                       "protocol_major", "protocol_minor"))
    if (expected["deployment_id"] != observed.deployment_id or expected["host_id"] != observed.host_id
            or (expected["boot_id"] is not None and expected["boot_id"] != observed.boot_id)):
        raise DataflowError("FENCED", _ERROR_MESSAGES["FENCED"])
    if (expected["runtime_revision"] != observed.runtime_revision
            or any(type(expected[key]) is not int or expected[key] != getattr(observed, key)
                   for key in ("protocol_major", "protocol_minor"))):
        raise DataflowError("CODE_MISMATCH", _ERROR_MESSAGES["CODE_MISMATCH"])


def _check_challenge(ref):
    if (type(ref) is not ArtifactRef or ref.key != ref.digest
            or ref.media_type != CHALLENGE_MEDIA_TYPE or not 1 <= ref.size_bytes <= MAX_PROBE_BYTES):
        raise DataflowError("INVALID_CONTRACT", "Invalid remote host artifact challenge")


def _challenge_answer(nonce, operation_id, payload):
    return hashlib.sha256(b"demiflow.remote.read.v1\0"
        + bytes.fromhex(nonce) + bytes.fromhex(operation_id) + payload).hexdigest()


_RESOURCE_OPERATIONS = frozenset((
    "describe_host", "describe_and_normalize", "ensure_present", "inspect", "ensure_absent", "finish_attempt",
    "transport_reader", "verify_child_process", "probe_unit_exit",
))
_WORKER_CONTROL_OPERATIONS = frozenset(("worker_send", "worker_pull"))


def _worker_metadata(raw):
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def _encode_worker(message):
    if type(message) is not dict:
        raise DataflowError("INVALID_CONTRACT", "Worker control message must be an object")
    try:
        return document(message, maximum=MAX_WORKER_CONTROL_BYTES)
    except RecoveryContractError as exc:
        raise DataflowError("BUDGET_EXCEEDED", "Worker control message exceeds its original frame budget") from exc


def _decode_worker(raw):
    try:
        message = json.loads(raw, object_pairs_hook=_reject_duplicates)
        if type(message) is not dict or document(message, maximum=MAX_WORKER_CONTROL_BYTES) != raw:
            raise ValueError("Expected the original canonical Worker control frame")
    except (ValueError, RecursionError, RecoveryContractError) as exc:
        raise DataflowError("INTERNAL_PROTOCOL", "Worker control sidecar is not a canonical frame") from exc
    return message



def _resource_operation_id(operation, run, body):
    return identity(["remote-host-resource-v1", operation, run, body])


class HostSession:
    """Authenticated control only. Closing this process says nothing about remote allocations."""

    def __init__(self, host, run, process):
        self._host = host
        self._run = run
        self._process = process
        self._closed = False
        self._calls = threading.RLock()
        self._nonce = secrets.token_hex(32)
        self._pipes = _FramedPipes(process.stdout.fileno(), process.stdin.fileno())
        self._observation = None
        self._data_network = None

    @property
    def closed(self):
        """The original control stream can no longer admit calls."""
        return self._closed

    @property
    def observation(self):
        return self._observation

    def _exchange(self, kind, operation_id, body, deadline, *, raw=None, consume=None, admission=None):
        duration = min(_remaining(deadline), MAX_OPERATION_MS / 1000)
        deadline = min(deadline, time.monotonic() + duration)
        if not self._calls.acquire(timeout=duration):
            raise DataflowError("DEADLINE_EXCEEDED", _ERROR_MESSAGES["DEADLINE_EXCEEDED"])
        try:
            if self._closed:
                raise DataflowError("CANCELLED", "Remote host control session is closed")
            request = _frame(kind, self._nonce, operation_id,
                             {**body, "remaining_ms": _remaining_ms(deadline)})
            try:
                self._pipes.send(request, deadline)
                if raw is not None:
                    self._pipes.send_worker(raw, deadline)
                response = (self._pipes.receive(deadline) if admission is None
                            else self._pipes.receive(deadline, admission=admission))
                if response is None:
                    raise DataflowError("UNKNOWN_EFFECT", "Remote host control channel closed before its reply")
                _check_frame(response)
                if response["session"] != self._nonce or response["operation_id"] != operation_id:
                    raise DataflowError("FENCED", "Remote host control reply does not match its request")
                if response["kind"] == "error":
                    _fields(response["body"], ("code",))
                    code = response["body"]["code"]
                    if type(code) is not str or code not in _ERROR_MESSAGES:
                        raise DataflowError("INTERNAL_PROTOCOL", "Unknown remote host control error")
                    if (kind in _RESOURCE_OPERATIONS or kind == 'probe_domain'
                            or kind in _WORKER_CONTROL_OPERATIONS and code in ("FENCED", "UNSUPPORTED_CAPABILITY")
                            or code in ("CORRUPT_ARTIFACT", "RESOURCE_INFEASIBLE") and kind == "read_artifact"):
                        # A completed negative read probe preserves framing and the session.
                        return response
                    raise DataflowError(code, _ERROR_MESSAGES[code])
                if response["kind"] != kind + "_ok":
                    raise DataflowError("INTERNAL_PROTOCOL", "Unexpected remote host control reply")
                return response if consume is None else consume(response, deadline)
            except DataflowError as exc:
                self.close()
                if kind in _WORKER_CONTROL_OPERATIONS and exc.code == "DEADLINE_EXCEEDED":
                    raise DataflowError("UNKNOWN_EFFECT", "Worker control completion was not observed") from exc
                raise
        finally:
            self._calls.release()

    def _handshake(self, deadline, expected_boot):
        original = _expected(self._host, expected_boot)
        run = asdict(self._run)
        operation_id = identity(["remote-host-hello-v1", self._nonce, run])
        response = self._exchange("hello", operation_id, {"run": run, "expected": original}, deadline)["body"]
        _fields(response, ("run", "observed"))
        if not _same_run(response["run"], run):
            raise DataflowError("FENCED", "Remote host handshake changed the run identity")
        _fields(response["observed"], HostObservation.__dataclass_fields__)
        observed = HostObservation(**response["observed"])
        _check_identity(original, observed)
        self._observation = observed

    def probe_artifact(self, challenge: ArtifactRef, expected: bytes, *, deadline: float) -> ArtifactReadProof:
        """Read a fresh random challenge the driver wrote and owns in the store.

        Use random payload bytes independent of the known run and session.
        The resulting proof covers shared artifact reads.
        """
        _check_challenge(challenge)
        if (type(expected) is not bytes or len(expected) != challenge.size_bytes
                or hashlib.sha256(expected).hexdigest() != challenge.digest):
            raise DataflowError("INVALID_CONTRACT", "Driver challenge bytes differ from their reference")
        run = asdict(self._run)
        ref = asdict(challenge)
        operation_id = identity(["remote-host-read-v1", run, ref])
        response = self._exchange("read_artifact", operation_id, {"run": run, "artifact": ref}, deadline)
        if response["kind"] == "error":
            code = response["body"]["code"]
            raise DataflowError(code, _ERROR_MESSAGES[code])
        body = response["body"]
        try:
            _fields(body, ("run", "answer"))
            if not _same_run(body["run"], run):
                raise DataflowError("FENCED", "Remote artifact proof changed the run identity")
            if (not _valid(_DIGEST, body["answer"])
                    or not secrets.compare_digest(body["answer"], _challenge_answer(self._nonce, operation_id, expected))):
                raise DataflowError("CORRUPT_ARTIFACT", "Remote artifact proof differs from the challenge bytes")
        except DataflowError:
            self.close()
            raise
        observed = self.observation
        return ArtifactReadProof(observed.host_id, observed.boot_id, challenge.store_id,
                                 challenge.digest, challenge.size_bytes, operation_id)

    def _resource(self, operation, body, deadline):
        run = asdict(self._run)
        correlation = _resource_operation_id(operation, run, body)
        reply = self._exchange(operation, correlation, {"run": run, "resource": body}, deadline)
        return self._bound_result(reply, run)

    def probe_domain(self, request, *, deadline):
        """Run a passive platform probe inside this original host/run session."""
        run = asdict(self._run)
        operation_id = identity(['remote-host-domain-probe-v1', run, request])
        reply = self._exchange('probe_domain', operation_id, {'run': run, 'probe': request}, deadline)
        if reply['kind'] == 'error':
            # _exchange authenticated the original session/operation. The
            # controller sent this only after unwinding the probe's readers;
            # a completed rejection is distinct from a lost response.
            return dict(host_id=self.observation.host_id, complete=False, code=reply['body']['code'])
        return self._bound_result(reply, run)

    def verify_child_process(self, body, *, deadline):
        """Observe one original child through this authenticated run controller."""
        return self._resource('verify_child_process',body,deadline)

    def probe_unit_exit(self, body, *, deadline):
        """Read the original allocation's whole-unit exit on its admitted host."""
        return self._resource('probe_unit_exit',body,deadline)

    def _bound_result(self, reply, run):
        result = reply["body"]
        if reply["kind"] == "error":
            code = result["code"]
            raise DataflowError(code, _ERROR_MESSAGES[code])
        observed = self.observation
        try:
            _fields(result, ("run", "host_id", "host_boot", "result"))
            if (not _same_run(result["run"], run) or result["host_id"] != observed.host_id
                    or result["host_boot"] != observed.boot_id):
                raise DataflowError("FENCED", "Remote resource reply differs from its original host binding")
            if type(result["result"]) is not dict:
                raise DataflowError("INTERNAL_PROTOCOL", "Native resource result must be a document")
            return result["result"]
        except DataflowError:
            self.close()
            raise

    def finish_attempt(self, *, deadline):
        result = self._resource("finish_attempt", {}, deadline)
        try:
            _fields(result, ("closure", "retired"))
            if (not _valid(_DIGEST, result["closure"]) or type(result["retired"]) is not int
                    or result["retired"] < 0):
                raise DataflowError("INTERNAL_PROTOCOL", "Native host returned invalid attempt closure")
        except DataflowError:
            self.close()
            raise
        return result

    @property
    def data_network(self):
        return None if self.closed else self._data_network

    def describe_host(self, *, deadline):
        result = self._resource("describe_host", {}, deadline)
        try:
            _fields(result, ("cpu_millis", "memory_bytes", "data_ipv4", "transport_domain"))
            if any(type(result[key]) is not int or result[key] <= 0 for key in ("cpu_millis", "memory_bytes")):
                raise DataflowError("INTERNAL_PROTOCOL", "Remote host capacity facts are invalid")
            address, domain = result["data_ipv4"], result["transport_domain"]
            if address is not None or domain is not None:
                _data_address(address)
                _identifier(domain)
        except DataflowError:
            self.close()
            raise
        self._data_network = (domain, address) if address else None
        return result

    def describe_and_normalize(self, scope_id, request, *, deadline):
        return self._resource("describe_and_normalize", {"scope_id": scope_id, "request": request}, deadline)

    def ensure_present(self, scope_id, request, *, spec_hash, worker_boot_id, grant_ref,
                       operation_id, launch_context=None, deadline):
        return self._resource("ensure_present", {
            "scope_id": scope_id, "request": request, "spec_hash": spec_hash,
            "worker_boot_id": worker_boot_id, "grant_ref": asdict(grant_ref),
            "operation_id": operation_id, "launch_context": launch_context,
        }, deadline)

    def inspect(self, scope_id, allocation_id, *, deadline):
        return self._resource("inspect", {"scope_id": scope_id, "allocation_id": allocation_id}, deadline)

    def transport_reader(self, scope_id, allocation_id, worker_boot_id, reader, *,
                         reader_scope_id, cleanup_evidence=None, deadline):
        from demiflow.execution.contracts.transport import endpoint_document
        return self._resource('transport_reader', {'scope_id': scope_id, 'allocation_id': allocation_id,
            'worker_boot_id': worker_boot_id, 'reader': endpoint_document(reader),
            'reader_scope_id': reader_scope_id, 'cleanup_evidence': cleanup_evidence}, deadline)

    def ensure_absent(self, scope_id, allocation_id, *, worker_boot_id, provider_uid, operation_id, deadline):
        return self._resource("ensure_absent", {
            "scope_id": scope_id, "allocation_id": allocation_id, "worker_boot_id": worker_boot_id,
            "provider_uid": provider_uid, "operation_id": operation_id,
        }, deadline)

    def _worker_control(self, kind, scope, allocation, boot, deadline, *, raw=None, admission=None):
        run = asdict(self._run)
        target = {"scope_id": _identifier(scope), "allocation_id": _identifier(allocation),
                  "worker_boot_id": _identifier(boot)}
        if raw is not None:
            target["worker_frame"] = _worker_metadata(raw)
        else:
            # Pull consumes a frame, so every poll has its own transport occurrence.
            target["poll_id"] = secrets.token_hex(32)
        correlation = _resource_operation_id(kind, run, target)

        def consume(response, remaining_deadline):
            result = self._bound_result(response, run)
            if kind == "worker_send":
                _fields(result, ("accepted",))
                if result["accepted"] is not True:
                    raise DataflowError("INTERNAL_PROTOCOL", "Worker control did not acknowledge delivery")
                return None
            status = result.get("status")
            if status == "frame":
                _fields(result, ("status", "worker_frame"))
                inbound = self._pipes.receive_worker(result["worker_frame"], remaining_deadline)
                message = (_decode_worker(inbound) if admission is None
                           else admission.decode_frame(inbound, _decode_worker))
                return {"status": status, "message": message}
            _fields(result, ("status",))
            if status not in ("empty", "eof"):
                raise DataflowError("INTERNAL_PROTOCOL", "Unknown Worker control pull status")
            return {"status": status, "message": None}

        reply = self._exchange(kind, correlation, {"run": run, "resource": target}, deadline,
                               raw=raw, consume=consume, admission=admission)
        if type(reply) is dict and reply.get("kind") == "error":
            self._bound_result(reply, run)
        return reply

    def worker_send(self, scope_id, allocation_id, worker_boot_id, message, *, deadline):
        """Deliver the original Worker control frame to its authenticated socket."""
        return self._worker_control("worker_send", scope_id, allocation_id, worker_boot_id, deadline,
                                    raw=_encode_worker(message))

    def worker_pull(self, scope_id, allocation_id, worker_boot_id, *, deadline, admission=None):
        """Drain at most one original Worker frame without waiting for the Worker."""
        return self._worker_control("worker_pull", scope_id, allocation_id, worker_boot_id, deadline,
                                    admission=admission)

    def reconnect(self, *, deadline: float) -> HostSession:
        """Open a fresh channel under the observed boot. No request is replayed."""
        if not self._calls.acquire(timeout=min(_remaining(deadline), MAX_OPERATION_MS / 1000)):
            raise DataflowError("DEADLINE_EXCEEDED", _ERROR_MESSAGES["DEADLINE_EXCEEDED"])
        try:
            self.close()
            return _open(self._host, self._run, deadline, self.observation.boot_id)
        finally:
            self._calls.release()

    def close(self):
        with self._calls:
            if not self._closed:
                self._closed = True
                _close_process(self._process)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def _same_run(value, expected):
    _fields(value, ("run_id", "attempt", "fence"))
    return type(value["attempt"]) is int and value == expected


def _close_process(process):
    if process.stdin is not None:
        process.stdin.close()
    # Give the owned client a small window to forward EOF to its manager.
    try:
        process.wait(timeout=0.075)
    except subprocess.TimeoutExpired:
        if process.poll() is None:
            process.kill()
        try:
            process.wait(timeout=0.25)
        except subprocess.TimeoutExpired:
            pass
    finally:
        if process.stdout is not None:
            process.stdout.close()


def _open(host, run, deadline, boot):
    _remaining(deadline)
    try:
        process = _start_transport(host)
    except OSError as exc:
        raise DataflowError("RESOURCE_INFEASIBLE", "Cannot start the fixed OpenSSH client") from exc
    session = None
    try:
        session = HostSession(host, run, process)
        session._handshake(deadline, boot)
        return session
    except BaseException:
        if session is None:
            _close_process(process)
        else:
            session.close()
        raise


def open_host_session(host_ref: RemoteHostRef, run_identity: HostRunIdentity, *, deadline: float) -> HostSession:
    if type(host_ref) is not RemoteHostRef or type(run_identity) is not HostRunIdentity:
        raise DataflowError("INVALID_CONTRACT", "Remote host session requires trusted deployment and run declarations")
    return _open(host_ref, run_identity, deadline, host_ref.boot_id)
