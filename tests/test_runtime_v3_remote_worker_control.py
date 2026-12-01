"""Original Worker bootstrap and K3 protocol over the native host sidecar."""

from dataclasses import asdict, replace
import hashlib
import json
import os
import secrets
import time
import uuid

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import HostDescriptor, JOURNAL_EVENT_KINDS, WorkerLease
from demiflow.execution.contracts.dataflow_codec import encode_wire, event_from_dict, reply_frame
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.contracts.worker import make_worker_control_assignment
from demiflow.execution.hosts import remote_host, remote_session
from demiflow.execution.hosts.capacity import local_capacity
from demiflow.execution.hosts.configuration import source_access_domains
from demiflow.execution.hosts.remote_session import HostRunIdentity, RemoteHostRef, open_host_session
from demiflow.resources.contracts import WorkerRequest
from test_runtime_v3_real_seams import prepared
from test_runtime_v3_remote_host_session import deadline, launch

ALLOCATION = "remote-k3-allocation"
BOOT = "remote-k3-boot"


class OriginalK3:
    def __init__(self, session, assignment, grant, services):
        self.session = session
        self.assignment = assignment
        self.grant = grant
        self.services = services
        self.events = []
        self.target = (grant["scope_id"], assignment.lease.allocation_id, grant["boot_id"])

    def send(self, message, until):
        self.session.worker_send(*self.target, message, deadline=until)

    def wait(self, condition, until):
        while time.monotonic() < until:
            reply = self.session.worker_pull(*self.target, deadline=until)
            if reply["status"] == "empty":
                time.sleep(.005)
                continue
            assert reply["status"] == "frame", reply
            frame = reply["message"]
            if frame.get("type") == "worker_event":
                event = event_from_dict(frame["event"], bounds=self.assignment.bounds)
                self.events.append(event.kind)
                if event.kind in JOURNAL_EVENT_KINDS:
                    response = self.services.journal_service.dispatch_reply(event)
                    self.send(reply_frame(response, bounds=self.assignment.bounds), until)
                    continue
            if condition(frame):
                return frame
        pytest.fail("No original Worker frame before the test deadline")

    def exchange_command(self, kind, payload, until):
        operation = uuid.uuid4().hex
        command = {"protocol_version": WORKER_PROTOCOL_VERSION, "kind": kind, "payload": payload,
                   "scope_id": self.grant["scope_id"], "run_id": self.assignment.run_id,
                   "operation_id": operation, "controller_epoch": self.assignment.attempt,
                   "authority_ref": self.grant["grant_id"], "allocation_id": self.assignment.lease.allocation_id,
                   "boot_id": self.assignment.lease.boot_id}
        self.send(command, until)
        frame = self.wait(lambda frame: frame.get("response_to") == operation, until)
        return command, frame

    def command(self, kind, payload, until):
        command, frame = self.exchange_command(kind, payload, until)
        assert "error" not in frame, frame
        return command, frame["receipt"]


@pytest.fixture
def remote_worker(tmp_path, monkeypatch):
    actual = remote_host.observe_host("native-worker-control")
    host = RemoteHostRef(actual.deployment_id, actual.host_id, actual.runtime_revision,
                         "worker.example", "engine", "/tmp/public-hosts", "/tmp/identity")
    bindings = tmp_path / "bindings"
    bindings.mkdir()
    monkeypatch.setenv("DEMIFLOW_RESOURCE_ROOT", str(tmp_path / "resource-domain"))
    fault = {"partial": False, "lost_send_reply": False, "data_ipv4": None}
    children = []

    def start(_host):
        options = ("--deployment-id", actual.deployment_id, "--shared-root", str(tmp_path),
                   "--run-bindings-root", str(bindings))
        if fault["data_ipv4"] is not None:
            options += ("--data-ipv4", fault["data_ipv4"], "--transport-domain", "native-test-domain")
        if fault["partial"]:
            cmd = ("-c", """
import os
from demiflow.execution.hosts import remote_host
def lose_tail(self, raw, deadline):
    os.write(self._write_fd, len(raw).to_bytes(4, "big") + raw[:10])
    os._exit(94)
remote_host._FramedPipes.send_worker = lose_tail
raise SystemExit(remote_host.main())
""")
        elif fault["lost_send_reply"]:
            cmd = ("-c", """
import os
from demiflow.execution.hosts import remote_host
original = remote_host._FramedPipes.send
def drop_reply(self, frame, deadline):
    if frame["kind"] == "worker_send_ok":
        os._exit(95)
    original(self, frame, deadline)
remote_host._FramedPipes.send = drop_reply
raise SystemExit(remote_host.main())
""")
        else:
            cmd = ("-m", "demiflow.execution.hosts.remote_host")
        child = launch(*cmd, *options)
        children.append(child)
        return child

    monkeypatch.setattr(remote_session, "_start_transport", start)
    with prepared(tmp_path, data.from_items([{"x": 1}])) as (ex, services):
        run = services.action.context
        run_identity = HostRunIdentity(run.ref.run_id, run.attempt, run.fence)
        (bindings / (run_identity.run_id + ".json")).write_text(json.dumps({
            "run": asdict(run_identity), "relative_run": run.directory.name, "store_id": services.store.store_id,
        }))
        stage = ex._physical.stages[0]
        scheduler = ex._scheduler
        work = ex._initial_work(stage, stage.partitions[0])
        scheduler._grant(ALLOCATION, BOOT, stage, (work.partition_id,),
                         run_identity.run_id, run_identity.attempt, run_identity.fence)
        grant_bytes = scheduler.grants[ALLOCATION]
        grant = json.loads(grant_bytes)
        # K3 prepares a physical shell. Logical work requires the separate
        # assign_work protocol and never enters this instance grant.
        assert grant["stage_id"] == stage.stage_id
        assert grant["partition_ids"] == [work.partition_id]
        assert "work_id" not in grant and "assignment_epoch" not in grant
        ref = services.store.put(iter([grant_bytes]), max_bytes=len(grant_bytes), media_type="application/json")
        request = WorkerRequest("worker-control", ALLOCATION, stage.profile, scheduler._launch_spec(stage),
                                45_000).to_dict()
        lease = WorkerLease(ALLOCATION, BOOT, stage.stage_id, stage.partitions, host.host_id, "remote-control",
                            ref, grant["expires_at_ms"])
        def connect():
            session = open_host_session(host, run_identity, deadline=deadline())
            scope = grant["scope_id"]
            try:
                challenge = secrets.token_bytes(32)
                challenge_ref = services.store.put(iter((challenge,)), max_bytes=len(challenge),
                    media_type=remote_session.CHALLENGE_MEDIA_TYPE)
                proof = session.probe_artifact(challenge_ref, challenge, deadline=deadline())
                observed = session.describe_host(deadline=deadline())
                descriptor = HostDescriptor(
                    host_id=proof.host_id, provider="native_remote",
                    runtime_revision=session.observation.runtime_revision,
                    store_domains=(proof.store_id,),
                    logical_resources={key: observed[key] for key in ("cpu_millis", "memory_bytes")},
                    isolation_capabilities=("cpu-map", "stream"))
                hosts, domains = source_access_domains((descriptor,), ex._physical.sources,
                    store=services.store, bounds=services.bounds, deadline_ms=services.bounds.timeout_ms)
                assert domains == ex._source_access_domains
                ex._services = replace(ex._services, hosts=hosts)
                services.journal_service.register_worker(lease, stage.occurrences,
                    business_enabled=False, program_loading=True)
                assignment = ex._assignment(lease, stage)
                raw = encode_wire(assignment, type_name="WorkerAssignment", bounds=assignment.bounds)
                assignment_ref = services.store.put(iter((raw,)), max_bytes=assignment.bounds.max_control_bytes,
                    media_type="application/x-demiflow-worker-assignment-v3")
                context = {"entrypoint": "dataflow_worker_v3", "bounds": asdict(assignment.bounds),
                    "limits": dict(run.limits), "code_pin": assignment.sealed.code_pin_ref.digest,
                    "assignment": {"ref": asdict(assignment_ref)}}
                spec_hash = session.describe_and_normalize(scope, request, deadline=deadline())["spec_hash"]
                started = session.ensure_present(scope, request, spec_hash=spec_hash, worker_boot_id=BOOT,
                    grant_ref=ref, operation_id="start-k3-worker", launch_context=context, deadline=deadline())
                assert started["phase"] == "RUNNING", started
            except BaseException:
                session.close()
                raise
            return OriginalK3(session, assignment, grant, services), started

        yield connect, fault, children
    for child in children:
        remote_session._close_process(child)


def test_remote_sidecar_preserves_current_physical_k3(remote_worker):
    connect, _, _ = remote_worker
    worker, started = connect()
    assignment, grant = worker.assignment, worker.grant
    until = deadline()
    with worker.session:
        register = worker.wait(lambda frame: frame.get("kind") == "Register", until)
        assert register["allocation_id"] == ALLOCATION and register["boot_id"] == BOOT
        assert worker.session.worker_pull(*worker.target, deadline=until) == {"status": "empty", "message": None}
        with pytest.raises(DataflowError) as wrong:
            worker.session.worker_send(*worker.target[:-1], "wrong-boot", {"kind": "test"}, deadline=until)
        assert wrong.value.code == "FENCED"
        with pytest.raises(DataflowError) as oversized:
            worker.send({"payload": "z" * remote_session.MAX_WORKER_CONTROL_BYTES}, until)
        assert oversized.value.code == "BUDGET_EXCEEDED"
        pin = assignment.sealed.code_pin_ref.digest
        manifest = {"manifest_id": pin, "sha256": pin}
        _, verified = worker.command("VerifyArtifactAndCapabilities", {
            "artifact_manifest_ref": manifest, "required_capabilities": ["cpu-map", "stream"]}, until)
        assert verified["kind"] == "Verified"
        _, restored = worker.command("Restore", {
            "assignment_ref": assignment.action_id, "restore_point": None, "state_refs": []}, until)
        assert restored["kind"] == "Restored" and restored["state_checksums"] == []
        ready = worker.wait(lambda frame: frame.get("kind") == "Ready", until)
        assert ready["payload"]["assignment_id"] == assignment.action_id
        _, wrong_grant = worker.exchange_command("Activate", {
            "grant_ref": "wrong-grant", "controller_epoch": assignment.attempt,
            "operation_id": "k3-reject-grant"}, until)
        assert wrong_grant["error"]["code"] == "GRANT_REVOKED"
        _, activated = worker.command("Activate", {
            "grant_ref": grant["grant_id"], "controller_epoch": assignment.attempt,
            "operation_id": "k3-activate"}, until)
        assert activated["kind"] == "Activated"
        _, assigned = worker.command("Assign", {"assignment": make_worker_control_assignment(
            assignment, grant=grant, manifest_ref=manifest, ready_deadline_ms=30000)}, until)
        assert assigned["kind"] == "Assigned"
        assert "work_started" not in worker.events
        worker.services.journal_service.register_worker(
            assignment.lease, assignment.stages[0].occurrences, business_enabled=False)
        _, drained = worker.command("Drain", {"deadline_ms": 1500, "reason": "test finished"}, until)
        assert drained["kind"] == "DrainProof"
        retired = worker.session.ensure_absent(*worker.target[:2], worker_boot_id=BOOT,
            provider_uid=started["provider_uid"], operation_id="retire-k3-worker", deadline=until)
        assert retired["cleanup"] == "CONFIRMED"


def test_remote_physical_restore_rejects_legacy_business_refs(remote_worker):
    connect, _, _ = remote_worker
    worker, started = connect()
    until = deadline()
    with worker.session:
        worker.wait(lambda frame: frame.get("kind") == "Register", until)
        pin = worker.assignment.sealed.code_pin_ref.digest
        worker.command("VerifyArtifactAndCapabilities", {
            "artifact_manifest_ref": {"manifest_id": pin, "sha256": pin},
            "required_capabilities": ["cpu-map", "stream"]}, until)
        state_refs = [{"state_id": "legacy-" + str(i), "path": "reference", "bytes": 0, "sha256": pin}
                      for i in range(420)]
        original, refused = worker.exchange_command("Restore", {
            "assignment_ref": worker.assignment.action_id, "restore_point": None,
            "state_refs": state_refs}, until)
        assert remote_session.MAX_FRAME_BYTES < len(document(original)) < remote_session.MAX_WORKER_CONTROL_BYTES
        assert refused["error"]["code"] == "INCOMPATIBLE_HISTORY"
        assert "work_started" not in worker.events
        retired = worker.session.ensure_absent(*worker.target[:2], worker_boot_id=BOOT,
            provider_uid=started["provider_uid"], operation_id="retire-refused-restore", deadline=until)
        assert retired["cleanup"] == "CONFIRMED"


def test_original_sidecar_framing_roundtrips_large_data(tmp_path):
    # Transport coverage uses the original framing in a real child, separately
    # from K3 physical Restore, which never accepts business recovery material.
    child = launch("-c", """
import hashlib, sys, time
from demiflow.execution.hosts import remote_session
raw = remote_session._encode_worker({'payload': 'z' * (2 * remote_session.MAX_FRAME_BYTES)})
metadata = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
pipes = remote_session._FramedPipes(sys.stdin.fileno(), sys.stdout.fileno())
until = time.monotonic() + 10
received = pipes.receive_worker(metadata, until)
assert received == raw
pipes.send_worker(received, until)
""")
    raw = remote_session._encode_worker({'payload': 'z' * (2 * remote_session.MAX_FRAME_BYTES)})
    assert remote_session.MAX_FRAME_BYTES < len(raw) < remote_session.MAX_WORKER_CONTROL_BYTES
    metadata = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    pipes = remote_session._FramedPipes(child.stdout.fileno(), child.stdin.fileno())
    until = deadline()
    try:
        with pytest.raises(DataflowError) as oversized:
            pipes.send_worker(b'z' * (remote_session.MAX_WORKER_CONTROL_BYTES + 1), until)
        assert oversized.value.code == 'BUDGET_EXCEEDED'
        pipes.send_worker(raw, until)
        assert pipes.receive_worker(metadata, until) == raw
        assert child.wait(timeout=5) == 0
    finally:
        remote_session._close_process(child)


@pytest.mark.parametrize(("fault_kind", "exit_code"), [("partial", 94), ("lost_send_reply", 95)])
def test_lost_original_control_closes_session_and_reconciles_only_existing_unit(remote_worker, fault_kind, exit_code):
    connect, fault, children = remote_worker
    fault[fault_kind] = True
    worker, started = connect()
    with worker.session:
        if fault_kind == "partial":
            with pytest.raises(DataflowError) as failure:
                worker.wait(lambda frame: frame.get("kind") == "Register", deadline())
            assert failure.value.code == "UNKNOWN_EFFECT"
        else:
            worker.wait(lambda frame: frame.get("kind") == "Register", deadline())
            with pytest.raises(DataflowError) as failure:
                worker.command("Drain", {"deadline_ms": 1500, "reason": "lose reply"}, deadline())
            assert failure.value.code == "UNKNOWN_EFFECT"
        assert children[-1].wait(timeout=5) == exit_code
        assert worker.session.closed
        with pytest.raises(DataflowError) as closed:
            worker.session.worker_pull(*worker.target, deadline=deadline())
        assert closed.value.code == "CANCELLED"
        fault[fault_kind] = False
        with worker.session.reconnect(deadline=deadline()) as recovered:
            existing = recovered.inspect(*worker.target[:2], deadline=deadline())
            assert existing["provider_uid"] == started["provider_uid"]
            with pytest.raises(DataflowError) as old_control:
                recovered.worker_send(*worker.target, {"kind": "test"}, deadline=deadline())
            assert old_control.value.code == "FENCED"
            retired = recovered.ensure_absent(*worker.target[:2], worker_boot_id=BOOT,
                provider_uid=started["provider_uid"], operation_id="retire-k3-worker", deadline=deadline())
            assert retired["cleanup"] == "CONFIRMED"


@pytest.mark.parametrize("ipv4", [None, "127.0.0.1"])
def test_host_description_reports_real_capacity_and_only_deployed_address(remote_worker, ipv4):
    connect, configuration, _ = remote_worker
    configuration["data_ipv4"] = ipv4
    worker, started = connect()
    with worker.session:
        assert not worker.session.closed
        expected = {"data_ipv4": ipv4, "transport_domain": "native-test-domain" if ipv4 else None}
        assert worker.session.describe_host(deadline=deadline()) == {**local_capacity()[1], **expected}
        with pytest.raises(DataflowError) as unsolicited:
            worker.session._resource("describe_host", {"data_ipv4": "192.0.2.1"}, deadline())
        assert unsolicited.value.code == "INTERNAL_PROTOCOL"
        retired = worker.session.ensure_absent(*worker.target[:2], worker_boot_id=BOOT,
            provider_uid=started["provider_uid"], operation_id="retire-k3-worker", deadline=deadline())
        assert retired["cleanup"] == "CONFIRMED"
    assert worker.session.closed


def test_host_description_refuses_data_address_not_assigned_in_target_namespace(remote_worker):
    connect, configuration, _ = remote_worker
    configuration["data_ipv4"] = "192.0.2.129"
    with pytest.raises(DataflowError) as foreign:
        connect()
    assert foreign.value.code == "RESOURCE_INFEASIBLE"
