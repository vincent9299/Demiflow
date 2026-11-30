"""Fixed remote management entry invoked by the authorized OpenSSH account."""

from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict
import os
from pathlib import Path
import re
import sys
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.hosts.remote_session import (
    HostObservation, HostRunIdentity, MAX_FRAME_BYTES, MAX_OPERATION_MS, MAX_PROBE_BYTES,
    _ERROR_MESSAGES, _FramedPipes, _challenge_answer, _check_challenge, _check_frame,
    _check_identity, _fields, _frame, _identifier, _peer_deadline, _remaining, _same_run,
)
from demiflow.resources.contracts import ResourceError

_PROBE_BOUNDS = Bounds(
    max_nodes=1, max_edges=1, max_partitions=1, max_depth=4, max_control_bytes=MAX_FRAME_BYTES,
    max_row_bytes=MAX_PROBE_BYTES, max_batch_bytes=MAX_PROBE_BYTES, max_resident_bytes=65536,
    max_spill_bytes=MAX_PROBE_BYTES, max_state_bytes=MAX_PROBE_BYTES, max_pending_events=1,
    max_open_files=8, max_output_rows=1, timeout_ms=MAX_OPERATION_MS,
)


def observe_host(deployment_id):
    """Inspect the host running this entry. Provisioners use the same host projection."""
    from demiflow.execution.seal.program_identity import platform_identity
    from demiflow.resources.process_observation import _read, visibility
    from demiflow.resources.process_unit import process_identity

    try:
        machine = _read("/etc/machine-id", maximum=64).decode("ascii").strip()
        if not re.fullmatch(r"[0-9a-f]{32}", machine) or machine == "0" * 32:
            raise ValueError("Invalid Linux machine identity")
        process = process_identity(os.getpid())
        return HostObservation(
            deployment_id, identity(["demiflow-native-host-v1", machine]), visibility()["boot_id"],
            platform_identity(), WORKER_PROTOCOL_VERSION["major"], WORKER_PROTOCOL_VERSION["minor"],
            process["pid"], int(process["start"]),
        )
    except (OSError, ValueError, ResourceError, RecoveryContractError) as exc:
        raise DataflowError("RESOURCE_INFEASIBLE", _ERROR_MESSAGES["RESOURCE_INFEASIBLE"]) from exc


def _artifact_answer(root, store_id, artifact, nonce, operation_id, deadline):
    from demiflow.execution.storage.objects import RunArtifactStore

    _fields(artifact, ArtifactRef.__dataclass_fields__)
    ref = ArtifactRef(**artifact)
    _check_challenge(ref)
    if ref.store_id != store_id:
        raise DataflowError("RESOURCE_INFEASIBLE", "Remote host artifact domain differs from the request")
    _remaining(deadline)
    try:
        with closing(RunArtifactStore(root=root, store_id=store_id, journal=None,
                                      bounds=_PROBE_BOUNDS, readonly=True)) as store:
            payload = b"".join(store.read(ref, max_bytes=MAX_PROBE_BYTES))
    except (OSError, DataflowError) as exc:
        raise DataflowError("CORRUPT_ARTIFACT", _ERROR_MESSAGES["CORRUPT_ARTIFACT"]) from exc
    _remaining(deadline)
    return _challenge_answer(nonce, operation_id, payload)


def _reply_error(pipes, request, code, deadline):
    if code not in _ERROR_MESSAGES:
        code = "INTERNAL_PROTOCOL"
    pipes.send(_frame("error", request["session"], request["operation_id"], {"code": code}), deadline)


def serve_host_session(input_fd, output_fd, *, deployment_id, artifact_root, store_id):
    """Serve this connection. A fresh SSH process owns only its own session."""
    _identifier(deployment_id)
    _identifier(store_id)
    if not artifact_root.is_absolute():
        raise DataflowError("INVALID_CONTRACT", "Remote artifact root must be configured as an absolute path")
    pipes = _FramedPipes(input_fd, output_fd)
    outer = time.monotonic() + MAX_OPERATION_MS / 1000
    request = pipes.receive(outer)
    if request is None:
        return
    _check_frame(request)
    try:
        if request["kind"] != "hello":
            raise DataflowError("INTERNAL_PROTOCOL", "Remote host handshake is required")
        body = request["body"]
        _fields(body, ("run", "expected", "remaining_ms"))
        outer = _peer_deadline(body, outer)
        _fields(body["run"], HostRunIdentity.__dataclass_fields__)
        run = asdict(HostRunIdentity(**body["run"]))
        nonce = request["session"]
        operation_id = identity(["remote-host-hello-v1", nonce, run])
        if request["operation_id"] != operation_id:
            raise DataflowError("FENCED", "Remote host handshake correlation differs")
        observed = observe_host(deployment_id)
        _check_identity(body["expected"], observed)
        pipes.send(_frame("hello_ok", nonce, operation_id, {"run": run, "observed": asdict(observed)}), outer)
    except DataflowError as exc:
        _reply_error(pipes, request, exc.code, outer)
        return

    while True:
        outer = time.monotonic() + MAX_OPERATION_MS / 1000
        request = pipes.receive(outer)
        if request is None:
            return
        _check_frame(request)
        try:
            if request["session"] != nonce:
                raise DataflowError("FENCED", "Remote host probe changed its session")
            if request["kind"] != "read_artifact":
                raise DataflowError("INTERNAL_PROTOCOL", "Remote host accepts only artifact probes")
            body = request["body"]
            _fields(body, ("run", "artifact", "remaining_ms"))
            outer = _peer_deadline(body, outer)
            if not _same_run(body["run"], run):
                raise DataflowError("FENCED", "Remote host probe changed its run identity")
            operation_id = identity(["remote-host-read-v1", run, body["artifact"]])
            if request["operation_id"] != operation_id:
                raise DataflowError("FENCED", "Remote host probe correlation differs")
            answer = _artifact_answer(artifact_root, store_id, body["artifact"], nonce, operation_id, outer)
            pipes.send(_frame("read_artifact_ok", nonce, operation_id, {"run": run, "answer": answer}), outer)
        except DataflowError as exc:
            _reply_error(pipes, request, exc.code, outer)
            if exc.code not in ("CORRUPT_ARTIFACT", "RESOURCE_INFEASIBLE"):
                return


def main():
    # Deployment-owned arguments to the preinstalled command. The OpenSSH
    # client's command and all protocol frames carry no path or argv overrides.
    parser = argparse.ArgumentParser()
    parser.add_argument("--deployment-id", required=True)
    parser.add_argument("--artifact-root", required=True, type=Path)
    parser.add_argument("--store-id", required=True)
    args = parser.parse_args()
    try:
        serve_host_session(sys.stdin.fileno(), sys.stdout.fileno(), deployment_id=args.deployment_id,
                            artifact_root=args.artifact_root, store_id=args.store_id)
    except DataflowError as exc:
        print("Native host control closed: " + exc.code, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
