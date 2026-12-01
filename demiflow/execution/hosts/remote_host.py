"""Fixed remote management entry invoked by the authorized OpenSSH account."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
from dataclasses import asdict
from functools import partial
import os
from pathlib import Path
import sys
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.hosts.remote_session import (
    HostObservation, HostRunIdentity, MAX_FRAME_BYTES, MAX_OPERATION_MS, MAX_PROBE_BYTES,
    _DIGEST, _ERROR_MESSAGES, _FramedPipes, _RESOURCE_OPERATIONS, _WORKER_CONTROL_OPERATIONS,
    _challenge_answer, _check_challenge, _check_frame, _check_identity, _decode_worker,
    _encode_worker, _fields, _frame, _identifier, _peer_deadline, _remaining,
    _resource_operation_id, _same_run, _valid, _worker_metadata,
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
    from demiflow.resources.process_observation import machine_identity, visibility
    from demiflow.resources.process_unit import process_identity

    try:
        machine = machine_identity()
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


def _default_resources(roots, run, observed, *, data_ipv4=None, transport_domain=None):
    from demiflow.execution.hosts.remote_resources import RemoteResources
    from demiflow.execution.hosts.worker_bootstrap import LocalControlConnector

    return RemoteResources(roots, run, observed, connector=LocalControlConnector(),
                           data_ipv4=data_ipv4, transport_domain=transport_domain)


def serve_host_session(input_fd, output_fd, *, deployment_id, artifact_root=None, store_id=None,
                       run_roots=None, resource_factory=_default_resources):
    """Serve this connection. A fresh SSH process owns only its own session."""
    _identifier(deployment_id)
    if run_roots is None:
        _identifier(store_id)
        if artifact_root is None or not artifact_root.is_absolute():
            raise DataflowError("INVALID_CONTRACT", "Remote artifact root must be configured as an absolute path")
    pipes = _FramedPipes(input_fd, output_fd)
    outer = time.monotonic() + MAX_OPERATION_MS / 1000
    request = pipes.receive(outer)
    if request is None:
        return
    _check_frame(request)
    with ExitStack() as owned:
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
            resources = None
            if run_roots is not None:
                resources = owned.enter_context(resource_factory(run_roots, run, observed).opened(outer))
                artifact_root, store_id = resources.artifact_root, resources.store_id
            pipes.send(_frame("hello_ok", nonce, operation_id, {"run": run, "observed": asdict(observed)}), outer)
        except DataflowError as exc:
            _reply_error(pipes, request, exc.code, outer)
            return
        _serve_requests(pipes, nonce, run, observed, resources, artifact_root, store_id)


def _worker_request(pipes, operation, target, resources, deadline):
    fields = ("scope_id", "allocation_id", "worker_boot_id")
    outbound = None
    if operation == "worker_send":
        # An announced sidecar must be consumed to its exact boundary before
        # returning a recoverable FENCED result for an unauthorized target.
        try:
            _fields(target, (*fields, "worker_frame"))
            raw = pipes.receive_worker(target["worker_frame"], deadline)
            _decode_worker(raw)
        except DataflowError as exc:
            if exc.code in ("UNKNOWN_EFFECT", "DEADLINE_EXCEEDED", "BUDGET_EXCEEDED"):
                raise
            raise DataflowError("INTERNAL_PROTOCOL", "Invalid incoming Worker control sidecar") from exc
        if resources is None:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "This host entry has no admitted Worker")
        resources.worker_send(*(target[field] for field in fields), raw, deadline=deadline)
        return {"accepted": True}, None
    _fields(target, (*fields, "poll_id"))
    if not _valid(_DIGEST, target["poll_id"]):
        raise DataflowError("INTERNAL_PROTOCOL", "Worker control pull has an invalid occurrence")
    if resources is None:
        raise DataflowError("UNSUPPORTED_CAPABILITY", "This host entry has no admitted Worker")
    status, message = resources.worker_pull(*(target[field] for field in fields), deadline=deadline)
    result = {"status": status}
    if status == "frame":
        outbound = _encode_worker(message)
        result["worker_frame"] = _worker_metadata(outbound)
    return result, outbound


def _serve_requests(pipes, nonce, run, observed, resources, artifact_root, store_id):
    while True:
        outer = time.monotonic() + MAX_OPERATION_MS / 1000
        request = pipes.receive(outer)
        if request is None:
            return
        _check_frame(request)
        operation, body = request["kind"], request["body"]
        if request["session"] != nonce:
            _reply_error(pipes, request, "FENCED", outer)
            return
        outbound = None
        try:
            if operation in _WORKER_CONTROL_OPERATIONS:
                _fields(body, ("run", "resource", "remaining_ms"))
                outer = _peer_deadline(body, outer)
                operation_id = _resource_operation_id(operation, run, body["resource"])
                if request["operation_id"] != operation_id or not _same_run(body["run"], run):
                    # A corrupt envelope gives no trustworthy sidecar boundary.
                    _reply_error(pipes, request, "INTERNAL_PROTOCOL", outer)
                    return
                result, outbound = _worker_request(pipes, operation, body["resource"], resources, outer)
                reply = {"run": run, "host_id": observed.host_id, "host_boot": observed.boot_id, "result": result}
            elif operation in _RESOURCE_OPERATIONS:
                if resources is None:
                    raise DataflowError("UNSUPPORTED_CAPABILITY", "This host entry has no admitted resource domain")
                _fields(body, ("run", "resource", "remaining_ms"))
                outer = _peer_deadline(body, outer)
                operation_id = _resource_operation_id(operation, run, body["resource"])
                if request["operation_id"] != operation_id or not _same_run(body["run"], run):
                    raise DataflowError("FENCED", "Remote resource request differs from the session binding")
                result = resources.invoke(operation, body["resource"], bounds=_PROBE_BOUNDS, deadline=outer)
                reply = {"run": run, "host_id": observed.host_id, "host_boot": observed.boot_id, "result": result}
            elif operation == 'probe_domain':
                from .domain_probe import execute_probe
                _fields(body, ('run', 'probe', 'remaining_ms'))
                outer = _peer_deadline(body, outer)
                operation_id = identity(['remote-host-domain-probe-v1', run, body['probe']])
                if request['operation_id'] != operation_id or not _same_run(body['run'], run):
                    raise DataflowError('FENCED', 'Host probe differs from its original session')
                if resources is not None:
                    resources.check_binding()
                result = execute_probe(body['probe'], root=artifact_root, store_id=store_id,
                                       host_id=observed.host_id, deadline=outer, limits=_PROBE_BOUNDS)
                reply = dict(run=run, host_id=observed.host_id, host_boot=observed.boot_id, result=result)
            elif operation == "read_artifact":
                _fields(body, ("run", "artifact", "remaining_ms"))
                outer = _peer_deadline(body, outer)
                operation_id = identity(["remote-host-read-v1", run, body["artifact"]])
                if request["operation_id"] != operation_id or not _same_run(body["run"], run):
                    raise DataflowError("FENCED", "Remote artifact request differs from the session binding")
                if resources is not None:
                    resources.check_binding()
                answer = _artifact_answer(artifact_root, store_id, body["artifact"], nonce, operation_id, outer)
                reply = {"run": run, "answer": answer}
            else:
                raise DataflowError("INTERNAL_PROTOCOL", "Unknown remote host operation")
            pipes.send(_frame(operation + "_ok", nonce, operation_id, reply), outer)
        except ResourceError as exc:
            code = {"INVALID_SPEC": "INVALID_CONTRACT", "UNSUPPORTED_CAPABILITY": "UNSUPPORTED_CAPABILITY",
                    "UNSATISFIABLE_CONSTRAINT": "RESOURCE_INFEASIBLE",
                    "ARTIFACT_MISMATCH": "FENCED"}.get(exc.code, "UNKNOWN_EFFECT")
            _reply_error(pipes, request, code, outer)
            continue
        except DataflowError as exc:
            _reply_error(pipes, request, exc.code, outer)
            if operation in _WORKER_CONTROL_OPERATIONS:
                if exc.code not in ("FENCED", "UNSUPPORTED_CAPABILITY"):
                    return
            elif operation not in _RESOURCE_OPERATIONS and exc.code not in ("CORRUPT_ARTIFACT", "RESOURCE_INFEASIBLE"):
                return
            continue
        if outbound is not None:
            # After announcing a binary frame, only that frame can follow.
            pipes.send_worker(outbound, outer)


def main(*, resource_factory=_default_resources):
    # Deployment-owned arguments to the preinstalled command. The OpenSSH
    # client's command and all protocol frames carry no path or argv overrides.
    parser = argparse.ArgumentParser()
    parser.add_argument("--deployment-id", required=True)
    parser.add_argument("--artifact-root", type=Path)
    parser.add_argument("--store-id")
    parser.add_argument("--shared-root", type=Path)
    parser.add_argument("--run-bindings-root", type=Path)
    parser.add_argument("--data-ipv4")
    parser.add_argument("--transport-domain")
    args = parser.parse_args()
    bound = args.shared_root is not None and args.run_bindings_root is not None
    direct = args.artifact_root is not None and args.store_id is not None
    if (bound and (args.artifact_root is not None or args.store_id is not None)
            or direct and (args.shared_root is not None or args.run_bindings_root is not None)
            or not (bound or direct)):
        parser.error("Configure either the deployment run roots or one read-only artifact domain")
    network = args.data_ipv4 is not None or args.transport_domain is not None
    if network and (not bound or args.data_ipv4 is None or args.transport_domain is None):
        parser.error("Configure both data IPv4 and transport domain on a deployment run root")
    if network:
        resource_factory = partial(resource_factory, data_ipv4=args.data_ipv4, transport_domain=args.transport_domain)
    try:
        roots = None
        if bound:
            from demiflow.execution.hosts.remote_resources import RemoteRunRoots
            roots = RemoteRunRoots(args.shared_root, args.run_bindings_root)
        serve_host_session(sys.stdin.fileno(), sys.stdout.fileno(), deployment_id=args.deployment_id,
                            artifact_root=args.artifact_root, store_id=args.store_id,
                            run_roots=roots, resource_factory=resource_factory)
    except DataflowError as exc:
        print("Native host control closed: " + exc.code, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
