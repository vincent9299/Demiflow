"""Worker-side lifecycle command executor (U2/S3).

Consumes the frozen E2 contracts (K3 worker messages, K1 manifest, envelope
fencing) without redefining them. The driver owns a WorkerProtocolModel per
worker for receipts/idempotency/fence; this runtime performs the actual side
effects: K1 recheck, read-only state restore, granted-fence authority attach at
Activate, the business-input gate, and drain/cancel. Sealed dataflow workers
run the v3 assignment. Standalone K3 workers only hold their granted authority.
"""

from contextlib import contextmanager
from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.envelope import validate_grant
from demiflow.execution.pipeline.run_context import current_run, run_scope, action_scope, persisting_effect_scope, is_persisting_effect, active_limits
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.contracts.recovery_contract import RunRef

import json
import threading
from typing import Mapping
from demiflow.execution.contracts.dataflow import WorkerEvent, EffectCommand, EffectReply, ArtifactCommand, ArtifactReply, NativeJournalCommand, NativeJournalReply
from demiflow.execution.contracts.recovery_contract import identifier, identity
from demiflow.execution.contracts.dataflow_codec import decode_artifact_reference as _ref_from_json, encode_artifact_reference as _ref_to_json

from demiflow.execution.contracts.dataflow import RuntimeServices, WorkerAssignment
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import RunArtifactStore

from demiflow.execution.seal.plan import load_worker_programs, read_execution_constants
import tempfile
import time
import uuid
from pathlib import Path

from ..contracts.artifact import verify_manifest
from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION, check_boot, check_controller_epoch, check_grant, require_capabilities
from demiflow.execution.worker.control_receipts import OperationReceipts
from ..contracts.errors import ProtocolError
from ..contracts.worker import apply_assignment, next_worker_state, validate_message
from demiflow.execution.contracts.recovery_contract import RecoveryContractError


class _ReadContext:
    """Read-only directory/limits view for state restore before Activate."""

    def __init__(self, directory, limits):
        self.directory, self.limits = directory, limits


def _decode_v3_ref(value, *, type_name, media_type, store, bounds):
    """Consume a typed immutable launch carrier through the original store."""
    from ..contracts.dataflow import ArtifactRef
    from ..contracts.dataflow_codec import decode_wire
    from ..contracts.dataflow_errors import DataflowError
    if type(value) is not dict or set(value) != {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
        raise DataflowError('INVALID_CONTRACT', 'invalid worker launch artifact reference')
    ref = ArtifactRef(**value)
    if ref.media_type != media_type:
        raise DataflowError('INVALID_CONTRACT', 'worker launch artifact type differs')
    if ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'worker launch artifact exceeds control budget')
    if store is None:
        raise DataflowError('INVALID_CONTRACT', 'worker launch reference requires its authenticated store')
    # Exhaust the digest/size-checking read before decoding or constructing an
    # executor. No path or replacement store is accepted from the reference.
    raw = b''.join(store.read(ref, max_bytes=bounds.max_control_bytes))
    return decode_wire(raw, type_name=type_name, bounds=bounds)


def _decode_v3_assignment(config):
    from ..contracts.dataflow import Bounds, WorkerAssignment
    from ..contracts.dataflow_codec import decode_wire
    assignment = config["assignment"]
    if isinstance(assignment, WorkerAssignment):
        return assignment
    bounds = config["bounds"]
    if isinstance(bounds, dict):
        bounds = Bounds(**bounds)
    from ..contracts.dataflow_errors import DataflowError
    if type(assignment) is not dict or set(assignment) not in ({'wire'}, {'ref'}):
        raise DataflowError('INVALID_CONTRACT', 'worker assignment needs exactly one wire or ref')
    if 'ref' in assignment:
        return _decode_v3_ref(assignment['ref'], type_name='WorkerAssignment',
            media_type='application/x-demiflow-worker-assignment-v3',
            store=getattr(config.get('transport'), 'store', None), bounds=bounds)
    raw = assignment["wire"]
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    return decode_wire(raw, type_name="WorkerAssignment", bounds=bounds)


def _build_v3_executor(config, *, control, peer_bind_host):
    """Assemble the unified v3 executor from a sealed launch payload (H027/B001/B002)."""
    from .dataflow_execution import DataflowWorkerExecutor
    assignment = _decode_v3_assignment(config)
    transport = config.get("transport")
    if transport is None:
        transport = control
    cache_value = config.get("cache")
    owned_cache = None
    if cache_value is None:
        owned_cache = tempfile.mkdtemp(prefix="demiflow-worker-cache-")
        cache_value = owned_cache
    cache = Path(cache_value)
    # Every assignment owns its private code cache, including a configured
    # run-local parent. No worker removes another worker's files.
    owned_cache = Path(owned_cache) if owned_cache is not None else cache / assignment.lease.allocation_id
    try:
        services = make_runtime_services(assignment, transport=transport, cache=cache,
                                         peer_bind_host=peer_bind_host)
    except BaseException:
        import shutil
        shutil.rmtree(owned_cache, ignore_errors=True)
        raise
    mailbox = config.get("mailbox")
    if mailbox is None:
        from demiflow.execution.worker.mailbox import ControlMailbox
        mailbox = ControlMailbox(bounds=services.bounds, check_stop=services.check_stop)
    executor = DataflowWorkerExecutor(services=services, mailbox=mailbox)
    executor._owned_services_cache = Path(owned_cache) if owned_cache is not None else None
    executor.load(assignment)
    return executor


def validate_worker_launch(launch_spec):
    """Reject the retired business worker before allocating a host or opening its journal."""
    if "execution" in launch_spec:
        raise ProtocolError("INVALID_SPEC", "pre-v3 worker execution has been retired")


class WorkerRuntime:
    def __init__(self, launch_spec, *, control=None, manifest_loader=None, peer_bind_host="127.0.0.1"):
        validate_worker_launch(launch_spec)
        self.directory = Path(launch_spec["directory"]).absolute()
        self.run_id = launch_spec["run_id"]
        self.scope_id = launch_spec["scope_id"]
        self.allocation_id = launch_spec["allocation_id"]
        self.boot_id = launch_spec["boot_id"]
        self.controller_epoch = launch_spec["controller_epoch"]
        self.capabilities = list(launch_spec.get("capabilities", ()))
        self.grant = launch_spec.get("grant")
        self.state = "REGISTERED"
        self.receipts = OperationReceipts()
        self.plan_revision = 0
        self.assignment = None
        self.authority = None
        self._control = control
        self._peer_bind_host = peer_bind_host
        self._manifest_loader = manifest_loader
        self._restored = {}
        self._admit_open = False
        self._draining = False
        self._v3_config = launch_spec.get("dataflow_v3")
        self._v3 = self._v3_config is not None
        self._v3_executor = None
        if self._v3:
            # v3 workers never open the driver RunJournal database; limits and
            # the code pin come from the sealed launch payload and are mandatory
            # (no silent empty default — finite-resource premise I08 / code-pin).
            from ..contracts.dataflow_errors import DataflowError
            config = self._v3_config or {}
            limits = config.get("limits")
            if type(limits) is not dict or not limits:
                raise DataflowError("INVALID_CONTRACT", "v3 launch payload missing limits")
            self._limits = dict(limits)
            digest = launch_spec.get("artifact_digest_observed") or config.get("code_pin")
            if not digest:
                raise DataflowError("CODE_MISMATCH", "v3 launch payload missing code pin observation")
            self._artifact_digest_observed = digest
        else:
            from demiflow.execution.journal.run_journal import RunJournal
            config = RunJournal(self.directory).recovery_identity()
            if config is None or config["run_id"] != self.run_id:
                raise RecoveryContractError("Worker launch run identity differs")
            self._limits = config["limits"]
            self._artifact_digest_observed = launch_spec.get(
                "artifact_digest_observed", config["platform_revision"])

    # ---- worker->driver events (K3 envelopes; driver model validates) ----
    def _envelope(self, kind, payload):
        return {
            "protocol_version": WORKER_PROTOCOL_VERSION,
            "kind": kind, "scope_id": self.scope_id, "run_id": self.run_id,
            "operation_id": uuid.uuid4().hex, "controller_epoch": self.controller_epoch,
            "authority_ref": self.grant["grant_id"] if self.grant else self.boot_id,
            "allocation_id": self.allocation_id, "boot_id": self.boot_id,
            "payload": payload,
        }

    def _emit(self, kind, payload):
        envelope = self._envelope(kind, payload)
        if self._control is not None:
            self._control(envelope)
        return envelope

    def register(self):
        return self._emit("Register", {
            "boot_id": self.boot_id, "allocation_id": self.allocation_id,
            "scope_id": self.scope_id, "capabilities": self.capabilities,
            "artifact_digest_observed": self._artifact_digest_observed})

    def ready(self, assignment_id):
        return self._emit("Ready", {"boot_id": self.boot_id, "assignment_id": assignment_id})

    def heartbeat(self):
        return self._emit("Heartbeat", {"boot_id": self.boot_id,
                                        "observed_at_ms": int(time.time() * 1000)})

    # ---- driver->worker commands ----
    def handle(self, envelope, *, now_ms):
        validate_message(envelope)
        if envelope["scope_id"] != self.scope_id or envelope["run_id"] != self.run_id:
            raise ProtocolError("FENCED", "message belongs to another scope/run")
        check_controller_epoch(self.controller_epoch, envelope["controller_epoch"])
        kind, payload = envelope["kind"], envelope["payload"]
        check_boot(self.boot_id, envelope["boot_id"])
        return self.receipts.apply(envelope["operation_id"], payload,
                                   lambda: self._execute(kind, payload, now_ms))

    def _execute(self, kind, payload, now_ms):
        if kind == "VerifyArtifactAndCapabilities":
            self._verify(payload["artifact_manifest_ref"])
            require_capabilities(self.capabilities, payload["required_capabilities"])
            self.state = next_worker_state(self.state, "VERIFIED")
            return {"kind": "Verified", "state": self.state}
        if kind == "Restore":
            self.state = next_worker_state(self.state, "RESTORING")
            checksums = self._restore(payload["state_refs"])
            self.state = next_worker_state(self.state, "READY")
            return {"kind": "Restored", "state": self.state, "state_checksums": checksums}
        if kind == "Activate":
            target = next_worker_state(self.state, "ACTIVATED")
            self._activate(payload, now_ms)
            self.state = target
            self._admit_open = True
            return {"kind": "Activated", "state": self.state}
        if kind == "Assign":
            self.plan_revision = apply_assignment(self.plan_revision, payload["assignment"])
            self.assignment = payload["assignment"]
            if self._v3:
                self._v3_ensure_executor().start_work_service()
            return {"kind": "Assigned", "plan_revision": self.plan_revision}
        if kind == "CheckpointRequest":
            if self._v3:
                self._v3_ensure_executor().request_cut(payload["cut"])
            return {"kind": "CheckpointAck", "state_refs": [], "inflight_desc": [],
                    "channel_cuts": []}
        if kind in ("Quiesce", "Drain"):
            self._drain(payload)
            if self.state == "ACTIVATED":
                self.state = next_worker_state(self.state, "DRAINING")
            return {"kind": "DrainProof", "state": self.state, "release_hint": "DRAINED"}
        if kind == "Cancel":
            self._cancel(payload)
            if self.state != "RETIRED":
                self.state = next_worker_state(self.state, "RETIRED")
            return {"kind": "Cancelled", "state": self.state}
        raise ProtocolError("INVALID_SPEC", "unhandled worker command: " + str(kind))

    def _v3_ensure_executor(self):
        if self._v3_executor is None:
            self._v3_executor = _build_v3_executor(self._v3_config or {}, control=self._control,
                                                   peer_bind_host=self._peer_bind_host)
        return self._v3_executor

    def _verify(self, ref):
        if self._v3:
            from ..contracts.dataflow_errors import DataflowError
            assignment = _decode_v3_assignment(self._v3_config)
            if ref.get("sha256") != assignment.sealed.code_pin_ref.digest:
                raise DataflowError("CODE_MISMATCH", "Control manifest differs from sealed assignment")
            # Loads and hashes the original sealed refs, and verifies the installed
            # platform and user programs. This path never opens RunJournal.
            self._v3_ensure_executor()
            return
        # Fail-closed for v2 and v3 alike: VerifyArtifactAndCapabilities runs
        # before Assign/load, so nothing has been verified yet at this point.
        if self._manifest_loader is None:
            raise ProtocolError("INVALID_SPEC", "manifest loader is not wired")
        verify_manifest(self._manifest_loader(ref), ref)

    def _restore(self, state_refs):
        if self._v3:
            config = self._v3_config or {}
            from ..contracts.dataflow_errors import DataflowError
            if state_refs or set(config) & {'recovery_image', 'recovery_image_wire', 'recovery_image_ref'}:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Physical restore cannot open business recovery material')
            self._v3_ensure_executor().restore()
            return []
        from demiflow.execution.storage.state_artifacts import StateArtifacts
        artifacts = StateArtifacts(_ReadContext(self.directory, self._limits))
        checksums = []
        for ref in state_refs:
            self._restored[ref["state_id"]] = artifacts.read(ref)
            checksums.append(ref["sha256"])
        return checksums

    def _activate(self, payload, now_ms):
        if self.grant is None:
            raise ProtocolError("GRANT_REVOKED", "no grant delivered for activation")
        if payload["grant_ref"] != self.grant["grant_id"]:
            raise ProtocolError("GRANT_REVOKED", "activation grant_ref differs from delivered grant")
        check_grant(self.grant, controller_epoch=self.controller_epoch,
                    allocation_id=self.allocation_id, boot_id=self.boot_id, now_ms=now_ms)
        if self._v3:
            # Physical activation never opens readers or starts user code.
            return
        # Attaching verifies journal runtime_owner==(attempt, granted fence); a
        # driver restart that replaced the fence fails here (ExecutionConflict).
        # Bind only after a successful enter so a rejected attach leaves no
        # dangling authority and cannot poison a later activation.

        authority = WorkerAuthority(self.directory, self.grant)
        authority.__enter__()
        self.authority = authority

    def _drain(self, payload):
        self._admit_open = False
        self._draining = True
        if self._v3_executor is not None:
            self._v3_executor.cancel(payload.get("reason", "drain"),
                                     deadline_ms=int(payload.get("deadline_ms", 1000)))

    def _cancel(self, payload):
        self._admit_open = False
        if self._v3_executor is not None:
            self._v3_executor.cancel(payload.get("reason", "cancel"),
                                     deadline_ms=int(payload.get("deadline_ms", 1000)))
        elif self.authority is not None:
            self.authority.cancel_local()
        # In-flight converges under the existing cancel_grace; unconfirmed
        # effects are never declared successful.

    def admit_business_input(self, *, now_ms):
        if self.state != "ACTIVATED" or not self._admit_open:
            raise ProtocolError("FENCED", "business input requires activation")
        check_grant(self.grant, controller_epoch=self.controller_epoch,
                    allocation_id=self.allocation_id, boot_id=self.boot_id, now_ms=now_ms)
        return True

    def close(self):
        self._admit_open = False
        if self._v3:
            if self._v3_executor is not None:
                self._v3_executor.close()
                self._v3_executor = None
            return
        if self.authority is not None:
            self.authority.__exit__(None, None, None)
            self.authority = None


    def activate_assignment(self, assignment: "WorkerAssignment") -> None:
        from demiflow.execution.contracts.worker import make_worker_control_assignment
        grant = self.grant
        if grant is None:
            raise DataflowError("INVALID_CONTRACT", "worker has no delivered grant")
        manifest_ref = {"manifest_id": assignment.sealed.code_pin_ref.digest,
                        "sha256": assignment.sealed.code_pin_ref.digest}
        v3_config = getattr(self, "_v3_config", None)
        if v3_config is not None:
            v3_config["assignment"] = assignment
        control = make_worker_control_assignment(
            assignment, grant=grant, manifest_ref=manifest_ref,
            ready_deadline_ms=int(assignment.bounds.timeout_ms) + 60000)
        now_ms = int(time.time() * 1000)
        self._local_command("VerifyArtifactAndCapabilities",
                      {"artifact_manifest_ref": manifest_ref, "required_capabilities": []}, now_ms)
        self._local_command("Restore", {"assignment_ref": assignment.action_id,
                                  "restore_point": control["restore_point"], "state_refs": []}, now_ms)
        self._local_command("Activate", {"grant_ref": grant["grant_id"],
                                   "controller_epoch": assignment.attempt,
                                   "operation_id": uuid.uuid4().hex}, now_ms)
        self._local_command("Assign", {"assignment": control}, now_ms)

    def _local_command(self, kind: str, payload: dict, now_ms: int) -> dict:
        envelope = {
            "protocol_version": dict(WORKER_PROTOCOL_VERSION), "kind": kind,
            "scope_id": self.scope_id, "run_id": self.run_id,
            "operation_id": uuid.uuid4().hex, "controller_epoch": self.controller_epoch,
            "authority_ref": self.grant["grant_id"] if self.grant else self.boot_id,
            "allocation_id": self.allocation_id, "boot_id": self.boot_id, "payload": payload,
        }
        return self.handle(envelope, now_ms=now_ms)

    def handle_host_command(self, message: dict) -> dict:
        executor = self._v3_executor
        try:
            receipt = self.handle(message, now_ms=int(time.time() * 1000))
            if message["kind"] in ("Drain", "Quiesce", "Cancel"):
                self.close()
        except ProtocolError as exc:
            return {"error": exc.to_dict(), **self._final_observations(message, executor)}
        except Exception as exc:
            from demiflow.execution.contracts.dataflow_failures import failure_payload
            return {"error": failure_payload(exc, builtin_base=True), **self._final_observations(message, executor)}
        if message["kind"] == "Restore":
            self.ready(message["payload"]["assignment_ref"])
        return {"receipt": receipt, **self._final_observations(message, executor)}

    def _final_observations(self, message, executor):
        if message.get('kind') not in ('Drain', 'Quiesce', 'Cancel'):
            return {}
        result = {}
        acknowledgements = getattr(executor, '_final_transport_acks', ())
        if acknowledgements:
            result['final_transport_acks'] = list(acknowledgements)
        return result

    def deliver_receipt(self, receipt: dict) -> None:
        if receipt.get("boot_id") not in (None, self.boot_id):
            raise DataflowError("FENCED", "commit receipt belongs to a different boot")
        executor = self._v3_executor
        if executor is None:
            raise DataflowError("FENCED", "worker executor is not assigned")
        executor.receive(dict(receipt, kind='receipt'))

    def receive(self, command):
        if self.assignment is None or self.state != 'ACTIVATED':
            raise DataflowError("FENCED", "business command before physical assignment")
        if command.get('kind') == 'assign_work':
            self.admit_business_input(now_ms=int(time.time() * 1000))
        return self._v3_ensure_executor().receive(command)

    def request_cut(self, request):
        if self._v3_executor is None:
            raise DataflowError("FENCED", "worker executor is not assigned")
        self._v3_executor.request_cut(request)

    def cancel_execution(self, reason, *, deadline_ms):
        if self._v3_executor is not None:
            self._v3_executor.cancel(reason, deadline_ms=deadline_ms)

    def execution_assigned(self):
        return self._v3_executor is not None

    def execution_closed(self, *, default=False):
        if self._v3_executor is None:
            return default
        return bool(getattr(self._v3_executor, '_closed', False))


    def handle_socket_command(self, message, *, bounds, send):
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        executor = getattr(self, '_v3_executor', None)
        response_to = message.get('operation_id')
        try:
            if message.get("type") == "dataflow_command":
                command = message["command"]
                transport_binding = command.get('kind') == 'bind_transport'
                transport_probe = command.get('kind') in ('prepare_transport_probe',
                    'check_transport_probe', 'finish_transport_probe', 'retire_transport_peer')
                if transport_binding or transport_probe:
                    # This receipt confirms installation, not queue admission.
                    # The original inner operation owns both success and error.
                    response_to = command.get('operation_id')
                value = self.receive(command)
                if transport_binding:
                    send({'response_to': response_to, 'transport_bound': True})
                elif transport_probe:
                    send({'response_to': response_to, 'transport_probe': value})
                return False
            if message.get("type") == "cut_request":
                request = decode_wire(message["wire"].encode(), type_name="CutRequest", bounds=bounds)
                self._v3_ensure_executor().request_cut(request)
                return False
            receipt = self.handle(message, now_ms=int(time.time() * 1000))
            if message["kind"] in ("Drain", "Quiesce", "Cancel"):
                # Acknowledgment means lifecycle cleanup finished. The
                # main socket loop still services journal RPCs meanwhile.
                self.close()
            send({"response_to": message["operation_id"], "receipt": receipt, **self._final_observations(message, executor)})
            if message["kind"] == "Restore":
                self.ready(message["payload"]["assignment_ref"])
            if message["kind"] in ("Drain", "Quiesce", "Cancel"):
                return True
        except (ProtocolError, DataflowError) as exc:
            error = exc.to_dict() if isinstance(exc, ProtocolError) else {"code": exc.code, "message": str(exc)}
            send({"response_to": response_to, "error": error, **self._final_observations(message, executor)})
        except BaseException as exc:
            from demiflow.execution.contracts.dataflow_failures import failure_payload
            send({"response_to": response_to, "error": failure_payload(exc, builtin_base=True),
                  **self._final_observations(message, executor)})
        return False



def _bind_prediction_program(program, binding, configuration):
    """Apply the assignment to both the verified declaration and private tasks."""
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_record_value

    def bind(declaration):
        return replace(declaration, constructor_kwargs={
            'model': thaw_record_value(binding),
            'inputs': thaw_record_value(configuration['predict_inputs']),
            'parameters': thaw_record_value(configuration['predict_parameters'])})

    def load_private():
        return bind(program.load_private())

    return replace(program, value=bind(program.value),
                   load_private=load_private if program.load_private is not None else None)

def make_runtime_services(assignment: WorkerAssignment, *, transport: "ControlTransport",
                          cache: Path, peer_bind_host: str = "127.0.0.1") -> RuntimeServices:
    if not isinstance(assignment, WorkerAssignment):
        raise DataflowError("INVALID_CONTRACT", "assignment must be a WorkerAssignment")
    bounds = assignment.bounds
    cache = Path(cache) / assignment.lease.allocation_id
    journal = WorkerJournalClient(transport=transport, lease=assignment.lease, bounds=bounds,
                                  action_id=assignment.action_id)
    journal.check_grant()
    shared_store = transport.store
    if shared_store is None:
        raise DataflowError("INVALID_CONTRACT", "transport exposes no authenticated shared store")
    store_id = assignment.sealed.code_pin_ref.store_id
    if store_id != shared_store.store_id:
        raise DataflowError("INVALID_CONTRACT", "assignment artifacts belong to another store domain")
    store = RunArtifactStore(root=shared_store.root, store_id=store_id, journal=journal, bounds=bounds)
    diagnostics = None
    try:
        programs = load_worker_programs(assignment, store=store, bounds=bounds, cache=cache)
        journal.bind_request_policy_refs(getattr(programs, 'request_policy_refs', {}))
        for occurrence, (binding, configuration) in programs.prediction_bindings.items():
            programs[occurrence] = _bind_prediction_program(programs[occurrence], binding, configuration)
        constants = read_execution_constants(assignment.sealed.constants_ref, store=store, bounds=bounds)
        from demiflow.execution.hosts.configuration import NativeBudgetGuard
        from demiflow.execution.scheduler.native_limits import intersect_native_limits
        limits = intersect_native_limits(getattr(programs, "native_limits", None), assignment.native_limits)
        if limits is not None:
            constants['native_limits'] = limits
        guard = NativeBudgetGuard(limits)
        def check_stop():
            guard.check()
            transport.check_stop()
            journal.check_lease()
        diagnostics = None
        if assignment.diagnostics:
            from .diagnostics import make_worker_diagnostics
            try:
                diagnostics = make_worker_diagnostics(assignment, getattr(programs, 'diagnostic_plan', None))
            except Exception:
                pass  # Only optional allocation; original grant/program checks ran above.
            if hasattr(programs, 'diagnostic_plan'):
                del programs.diagnostic_plan
        # Runtime kernel/frame allocations lend the diagnostic capacity. The
        # protocol Bounds remain the original assignment's credit contract;
        # narrowing them here would change saved channel credit on resume.
        return RuntimeServices(store=store, journal=journal, bounds=bounds, assignment=assignment,
                               clock_ms=lambda: int(time.time() * 1000), check_stop=check_stop,
                               constants=constants, programs=programs,
                               peer_bind_host=peer_bind_host, diagnostics=diagnostics)
    except BaseException as failure:
        if diagnostics is not None:
            diagnostics.buffer.close()
        try:
            store.close()
        except BaseException as cleanup:
            failure.add_note('Worker store cleanup failed: ' + str(cleanup))
        raise


class WorkerJournalClient:
    """Bounded typed worker journal port; never opens the driver database (H005-H010,
    H037, H057, H070)."""

    def __init__(self, *, transport, lease: "WorkerLease", bounds: "Bounds", action_id=None,
                 work_binding=None, owner=None):
        self._root = self if owner is None else owner
        self._work_binding = work_binding
        self._work_closed = False
        self._capture_purpose = None
        if owner is not None:
            import re

            if (owner._root is not owner or owner._action_id != action_id or action_id is None
                    or owner._transport is not transport or owner._bounds is not bounds
                    or (lease.allocation_id, lease.boot_id) != (owner._lease.allocation_id, owner._lease.boot_id)
                    or type(work_binding) is not tuple or len(work_binding) != 2
                    or type(work_binding[0]) is not str or re.fullmatch('[0-9a-f]{64}', work_binding[0]) is None
                    or type(work_binding[1]) is not int or not 0 < work_binding[1] < 2**63):
                raise DataflowError('INVALID_CONTRACT', 'Journal work view must belong to the original Worker owner')
            self._bounds = bounds
            return
        if work_binding is not None:
            raise DataflowError('INVALID_CONTRACT', 'Physical Worker journal cannot carry work authority')
        if action_id is not None:
            identifier(action_id)
        self._action_id = action_id
        self._transport = transport
        self._physical_lease = lease
        self._bounds = bounds
        self._pending = {}
        self._capture_pending = set()
        self._lock = threading.Lock()
        self._grant_doc = None
        self._sealed_request_policy_refs = None
        self._request_share_receiver = None
        self._request_share_wakeup = None
        self._latest_share_request = 0
        self._latest_share_work = None
        self._seen_share_wakeup = 0
        self._sender_control_setup = threading.Lock()
        self._sender_control = None
        self._active_work = None

    @property
    def _lease(self):
        return self._root._physical_lease

    @property
    def _request_policy_refs(self):
        return self._root._sealed_request_policy_refs

    @property
    def active_work_id(self):
        return self._work_binding[0] if self._work_binding is not None else None

    def bind_work(self, work, *, assignment_epoch):
        from demiflow.execution.contracts.dataflow import PartitionWork

        if (self._root is not self or self._action_id is None or type(work) is not PartitionWork
                or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63
                or work.stage_id != self._lease.stage_id
                or work.partition_id not in self._lease.partition_ids):
            raise DataflowError('FENCED', 'Journal work exceeds its physical lease')
        binding = (work.work_id, assignment_epoch)
        with self._lock:
            if self._active_work not in (None, binding):
                raise DataflowError('FENCED', 'Journal work cannot change before original requests drain')
            if any(owner in (None, binding) for owner, _ in self._pending.values()):
                raise DataflowError('FENCED', 'Program-loading journal requests have not drained')
            view = WorkerJournalClient(transport=self._transport, lease=self._lease, bounds=self._bounds,
                                       action_id=self._action_id, work_binding=binding, owner=self)
            self._active_work = binding
            return view

    def capture_completed_work(self, work, *, assignment_epoch, checkpoint_id, capture_id):
        """Borrow the same physical journal for one immutable material purpose.

        No active-work binding is installed. Every command is restricted here
        and independently rechecked against the original 15 registration.
        """
        from demiflow.execution.contracts.dataflow import PartitionWork
        import re
        root = self._root
        if (root is not self or type(work) is not PartitionWork or work.chunk is None
                or work.stage_id != root._lease.stage_id or work.partition_id not in root._lease.partition_ids
                or any(type(value) is not str or re.fullmatch('[0-9a-f]{64}', value) is None
                       for value in (checkpoint_id, capture_id))):
            raise DataflowError('FENCED', 'Completed capture view differs from its original physical work')
        view = WorkerJournalClient(transport=root._transport, lease=root._lease, bounds=root._bounds,
            action_id=root._action_id, work_binding=(work.work_id, assignment_epoch), owner=root)
        view._work_closed = True
        view._capture_purpose = (checkpoint_id, capture_id)
        return view

    def close_work(self):
        """Retire business admission; registered capture RPCs keep their real owner.

        The shared pending table and its physical bound remain occupied until
        each actual call returns. The old view may only use its original
        registered capture purpose after this business authority has closed.
        """
        root = self._root
        with root._lock:
            if self._work_closed:
                return
            if self._work_binding is None or self._work_binding != root._active_work:
                raise DataflowError('FENCED', 'Journal close differs from the original work')
            if any(binding == self._work_binding and operation not in root._capture_pending
                   for operation, (binding, _) in root._pending.items()):
                raise DataflowError('CAPACITY_PENDING', 'Original work journal RPCs have not drained')
            root._active_work = None
            self._work_closed = True

    def _grant(self):
        if self._root is not self:
            return self._root._grant()
        if self._grant_doc is None:
            store = getattr(self._transport, "store", None)
            if store is None:
                raise DataflowError("INVALID_CONTRACT", "transport exposes no store for the worker grant")
            raw = b"".join(store.read(self._lease.grant_ref, max_bytes=self._bounds.max_control_bytes))
            self._grant_doc = json.loads(raw)
        return self._grant_doc

    def _event(self, kind: str, operation_id: str, payload) -> WorkerEvent:
        grant = self._grant()
        work_id, epoch = self._work_binding or (None, None)
        if self._work_binding is not None:
            from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
            from demiflow.execution.contracts.dataflow_kinds import REQUEST_SHARE_EVENTS, EXECUTION_SHARE_EVENTS

            if kind not in REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS:
                if payload.get('operation_id', operation_id) != operation_id:
                    raise DataflowError('INVALID_CONTRACT', 'Worker journal inner operation differs from its payload')
                payload = {**payload, 'operation_id': operation_id}
            operation_id = worker_rpc_id(run_id=grant['run_id'], action_id=self._root._action_id,
                attempt=grant['attempt'], fence=grant['fence'], allocation_id=self._lease.allocation_id,
                boot_id=self._lease.boot_id, work_id=work_id, assignment_epoch=epoch, kind=kind, payload=payload)
        return WorkerEvent(schema="demiflow.dataflow_event.v4" if work_id else "demiflow.dataflow_event.v3",
                           kind=kind, operation_id=operation_id,
                           run_id=grant["run_id"], attempt=grant["attempt"], fence=grant["fence"],
                           allocation_id=self._lease.allocation_id, boot_id=self._lease.boot_id,
                           plan_revision=grant.get("plan_revision", 0), scope_id=grant["scope_id"],
                           controller_epoch=grant.get("controller_epoch", 0),
                           payload_ref=None, payload=payload, work_id=work_id, assignment_epoch=epoch)

    def _request(self, kind: str, operation_id: str, payload):
        identifier(operation_id)
        capture = kind == 'artifact' and (payload.get('checkpoint_id') is not None
                                              or payload.get('checkpoint_capture_id') is not None)
        if capture:
            from demiflow.execution.contracts.dataflow_codec import decode_artifact_command
            decoded = decode_artifact_command(payload, work_wire=True)
            # Only the registered capture purpose survives logical work release.
            # A legacy cut id alone is still ordinary work-scoped traffic.
            capture = (decoded.checkpoint_id is not None and decoded.checkpoint_capture_id is not None)
        root = self._root
        if self._capture_purpose is not None and (not capture or
                (payload.get('checkpoint_id'), payload.get('checkpoint_capture_id')) != self._capture_purpose):
            raise DataflowError('FENCED', 'Completed capture view only admits its original checkpoint material purpose')
        event = self._event(kind, operation_id, payload)
        wire_id = event.operation_id
        deadline_ms = self._bounds.timeout_ms
        with root._lock:
            if self._work_closed and not capture and kind not in {'request_share_return', 'execution_share_return'}:
                raise DataflowError('FENCED', 'Worker journal work view has closed')
            if root._action_id is not None:
                from demiflow.execution.contracts.dataflow_kinds import (
                    PROGRAM_SCRATCH_CLEANUP_KINDS, PROGRAM_SCRATCH_WRITE_KINDS,
                )

                program_scratch = (kind == 'artifact' and payload.get('kind') in
                                   PROGRAM_SCRATCH_WRITE_KINDS | PROGRAM_SCRATCH_CLEANUP_KINDS)
                if (self._work_binding is None and not program_scratch
                        and kind not in {'check_grant', 'read_configuration'}):
                    raise DataflowError('FENCED', 'Worker journal business needs an original work view')
                if (self._work_binding is not None and self._work_binding != root._active_work and not capture
                        and kind not in {'request_share_return', 'execution_share_return'}):
                    raise DataflowError('FENCED', 'Worker journal work view is no longer active')
            if wire_id in root._pending:
                raise DataflowError('INVALID_CONTRACT', 'Worker journal operation is already pending')
            if len(root._pending) >= self._bounds.max_pending_events:
                raise DataflowError("BUDGET_EXCEEDED", "worker journal pending table is full")
            pending = (self._work_binding, time.monotonic() + deadline_ms / 1000.0)
            root._pending[wire_id] = pending
            if capture:
                root._capture_pending.add(wire_id)
        try:
            reply = root._transport.request(event, deadline_ms=deadline_ms)
            with root._lock:
                if root._pending.get(wire_id) is not pending or reply.operation_id != wire_id:
                    raise DataflowError("INVALID_CONTRACT", "reply operation_id does not match the request")
        finally:
            with root._lock:
                if root._pending.get(wire_id) is pending:
                    del root._pending[wire_id]
                    root._capture_pending.discard(wire_id)
        if reply.status == "error":
            if reply.payload:
                from demiflow.execution.contracts.dataflow_failures import restore_failure
                raise restore_failure(reply.payload)
            raise DataflowError(reply.error_code or "UNKNOWN_EFFECT", "driver rejected the journal command")
        if reply.status != "ok":
            raise DataflowError("UNKNOWN_EFFECT", "journal command did not complete")
        from demiflow.execution.contracts.dataflow import thaw_record_value
        if kind in {'execution_share_return', 'execution_demand'} and reply.payload is None:
            return None
        return thaw_record_value(reply.payload) if reply.payload is not None else {}

    def effect(self, command: EffectCommand) -> EffectReply:
        payload = {"operation_id": command.operation_id, "kind": command.kind, "effect_id": command.effect_id,
                   "actor_id": command.actor_id, "request_digest": command.request_digest,
                   "payload_ref": _ref_to_json(command.payload_ref), "budget": dict(command.budget)}
        value = self._request("effect", command.operation_id, payload)
        return EffectReply(operation_id=value["operation_id"], status=value["status"],
                           result_ref=_ref_from_json(value.get("result_ref")),
                           receipt_ref=_ref_from_json(value.get("receipt_ref")))

    def reserve(self, operation_id: str, amounts: Mapping[str, int]) -> None:
        self._request("reserve", operation_id, {"amounts": dict(amounts)})

    def artifact(self, command: ArtifactCommand) -> ArtifactReply:
        payload = {"operation_id": command.operation_id, "kind": command.kind,
                   "ref": _ref_to_json(command.ref), "owner": command.owner, "size_bytes": command.size_bytes}
        if self._work_binding is not None:
            from demiflow.execution.contracts.dataflow import thaw_record_value

            payload.update(allocation_scope_id=command.allocation_scope_id,
                           scope_proposal=thaw_record_value(command.scope_proposal),
                           transfer_operation_id=command.transfer_operation_id, checkpoint_id=command.checkpoint_id,
                           checkpoint_capture_id=command.checkpoint_capture_id)
        value = self._request("artifact", command.operation_id, payload)
        if command.kind == 'release_closure' and (
                value.keys() != {'operation_id', 'present', 'charged_bytes'}
                or value['operation_id'] != command.operation_id):
            raise DataflowError('UNKNOWN_EFFECT', 'Artifact closure release does not match its original operation')
        return ArtifactReply(operation_id=value["operation_id"], present=value.get("present"),
                             charged_bytes=value.get("charged_bytes", 0))

    def program_scratch_identity(self):
        """Project the original physical birth for a KernelScratch lease."""
        if self._root is not self or self._action_id is None:
            return None
        grant = self._grant()
        return (grant["run_id"], self._action_id, self._lease.allocation_id, self._lease.boot_id)

    def native_request(self, command: NativeJournalCommand) -> NativeJournalReply:
        from demiflow.execution.contracts.dataflow_codec import _thaw_json
        payload = {"operation_id": command.operation_id, "operation": command.operation,
                   "action_id": command.action_id, "node_id": command.node_id, "request_key": command.request_key,
                   "request_ref": _ref_to_json(command.request_ref), "value_ref": _ref_to_json(command.value_ref),
                   "reservation": _thaw_json(command.reservation), "options": _thaw_json(command.options)}
        value = self._request("native_request", command.operation_id, payload)
        return NativeJournalReply(operation_id=value["operation_id"], value=_thaw_json(value.get("value")),
                                  value_ref=_ref_from_json(value.get("value_ref")))

    def bind_request_policy_refs(self, policies):
        """Install only the owned requests named by the verified sealed graph."""
        if not policies:
            return
        if self._root is not self:
            raise DataflowError('FENCED', 'Only the physical journal can bind sealed request policies')
        with self._lock:
            if self._request_policy_refs is not None:
                raise DataflowError('FENCED', 'Worker request policy binding cannot be replaced')
            from demiflow.execution.contracts.request_shares import request_policy_ref_set
            self._sealed_request_policy_refs = {occ: request_policy_ref_set(refs)
                                               for occ, refs in policies.items()}
            self._request_share_control = threading.Lock()

    def execution_control(self, kind, command, *, occurrence_id=None):
        """Send one physical execution-control operation from its original work view."""
        from demiflow.execution.contracts.execution_shares import (
            encode_execution_share_payload, decode_execution_share_reply,
        )
        from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
        if kind not in EXECUTION_SHARE_EVENTS:
            raise DataflowError('INVALID_CONTRACT', 'Unknown execution control operation')
        payload = {'occurrence_id': occurrence_id,
                   'command': encode_execution_share_payload(command, bounds=self._bounds)}
        sequence = getattr(command, 'operation_id', None) or str(command.revision)
        reply = self._request(kind, sequence, payload)
        if kind == 'execution_share_request':
            return decode_execution_share_reply(reply, bounds=self._bounds)
        if reply is not None:
            raise DataflowError('INVALID_CONTRACT', 'Execution control expects an empty success: '
                + kind + ' returned ' + type(reply).__name__ + ' '
                + repr(tuple(reply)[:8] if isinstance(reply, Mapping) else None))
        return None

    def request_share_sender(self):
        """Project the original physical sender from an authorized work view."""
        if self._work_binding is None:
            raise DataflowError('FENCED', 'Worker request sender needs its original work view')
        return self._physical_request_sender()

    def _physical_request_sender(self):
        from demiflow.execution.contracts.request_shares import worker_request_sender_id

        if self._request_policy_refs is None:
            raise DataflowError('FENCED', 'Worker has no sealed request policy')
        grant = self._grant()
        sender = worker_request_sender_id(run_id=grant['run_id'], quota_epoch=grant['attempt'],
                                           scope_id=grant['scope_id'], allocation_id=self._lease.allocation_id,
                                           boot_id=self._lease.boot_id)
        return sender, grant['attempt']

    def bind_request_share_receiver(self, receiver):
        """The original sender installs one nonblocking stop-notification handler."""
        self.request_share_sender()
        if not callable(receiver):
            raise DataflowError('INVALID_CONTRACT', 'Worker request share receiver must be callable')
        root = self._root
        with root._lock:
            if self._work_binding != root._active_work or root._request_share_receiver is not None:
                raise DataflowError('FENCED', 'Worker request share receiver cannot be replaced')
            root._request_share_receiver = receiver

    def bind_request_share_wakeup(self, receiver):
        """Install the sender's nonblocking signal for a waiting control operation."""
        self.request_share_sender()
        if not callable(receiver):
            raise DataflowError('INVALID_CONTRACT', 'Worker request share wakeup receiver must be callable')
        root = self._root
        with root._lock:
            if self._work_binding != root._active_work or root._request_share_wakeup is not None:
                raise DataflowError('FENCED', 'Worker request share wakeup receiver cannot be replaced')
            root._request_share_wakeup = receiver

    def _request_share(self, kind, command, *, occurrence_id=None):
        from demiflow.execution.contracts.request_shares import (
            encode_worker_request_share, request_operation_sequence,
        )

        root = self._root
        sender, epoch = self.request_share_sender()
        if root._request_share_receiver is None or (command.sender_id, command.quota_epoch) != (sender, epoch):
            raise DataflowError('FENCED', 'Request share command has no original sender receiver')
        payload = encode_worker_request_share(command, occurrence_id=occurrence_id, bounds=self._bounds)
        if not root._request_share_control.acquire(blocking=False):
            raise DataflowError('BUDGET_EXCEEDED', 'Worker request sender already has a pending control')
        try:
            if kind == 'request_share_request':
                sequence = request_operation_sequence(command.operation_id)
                with root._lock:
                    if self._work_binding != root._active_work:
                        raise DataflowError('FENCED', 'Request share acquisition needs the current Worker work')
                    if sequence > root._latest_share_request:
                        root._latest_share_request = sequence
                        root._latest_share_work = self._work_binding
            response = self._request(kind, command.operation_id, payload)
        finally:
            root._request_share_control.release()
        if not isinstance(response, Mapping) or response.keys() != {'result'}:
            raise DataflowError('INVALID_CONTRACT', 'Worker request share reply has an unexpected shape')
        return response['result']

    def request_quota_shares(self, occurrence_id, command):
        from demiflow.execution.contracts.request_shares import RequestShareRequest, decode_request_share_reply

        if type(command) is not RequestShareRequest:
            raise DataflowError('INVALID_CONTRACT', 'Expected a Worker request share request')
        self.check_request_share_work(occurrence_id, command.identity.policy_ref)
        reply = self._request_share('request_share_request', command, occurrence_id=occurrence_id)
        result = decode_request_share_reply(reply, bounds=self._bounds)
        holder = (self._lease.allocation_id, self._lease.boot_id)
        if type(result) is tuple and any((grant.sender_id, grant.quota_epoch, grant.holder)
                != (command.sender_id, command.quota_epoch, holder) for grant in result):
            raise DataflowError('FENCED', 'Worker received request shares from another sender or epoch')
        return result

    def check_request_share_work(self, occurrence_id, policy_ref):
        """Check the current local work before starting an actual transport."""
        root = self._root
        with root._lock:
            if self._work_binding is None or self._work_binding != root._active_work:
                raise DataflowError('FENCED', 'Request share acquisition needs the current Worker work')
            if self._request_policy_refs is None or policy_ref not in self._request_policy_refs.get(occurrence_id, ()):
                raise DataflowError('FENCED', 'Worker request policy differs from its sealed occurrence')
            self.check_lease()

    def return_quota_shares(self, command):
        from demiflow.execution.contracts.request_shares import RequestShareReturn

        if type(command) is not RequestShareReturn:
            raise DataflowError('INVALID_CONTRACT', 'Expected a Worker request share return')
        if self._request_share('request_share_return', command) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Worker request share return carried an unexpected result')

    def _verify_request_share_notice(self, message, quota_epoch):
        grant = self._grant()
        sender, epoch = self._physical_request_sender()
        if (message['sender_id'] != sender or quota_epoch != epoch
                or any(message[name] != grant[name] for name in ('run_id', 'fence', 'scope_id'))
                or (message['allocation_id'], message['boot_id']) != (self._lease.allocation_id, self._lease.boot_id)):
            raise DataflowError('FENCED', 'Worker request share notice differs from its original allocation or scope')

    def receive_request_share_reclaim(self, message):
        from demiflow.execution.contracts.request_shares import decode_worker_request_share_reclaim

        reclaim = decode_worker_request_share_reclaim(message, bounds=self._bounds)
        self._verify_request_share_notice(message, reclaim.quota_epoch)
        with self._root._lock:
            receiver = self._root._request_share_receiver
        if receiver is None:
            raise DataflowError('FENCED', 'Worker request share reclaim has no original sender receiver')
        receiver(reclaim)

    def receive_request_share_wakeup(self, message):
        from demiflow.execution.contracts.request_shares import (
            decode_worker_request_share_wakeup, request_operation_sequence,
        )

        wakeup = decode_worker_request_share_wakeup(message, bounds=self._bounds)
        self._verify_request_share_notice(message, wakeup.quota_epoch)
        sequence = request_operation_sequence(wakeup.operation_id)
        root = self._root
        work = (message['work_id'], message['assignment_epoch'])
        with root._lock:
            if work != root._latest_share_work or work != root._active_work:
                return
            if sequence > root._latest_share_request:
                raise DataflowError('FENCED', 'Worker request share wakeup has no original request')
            if sequence < root._latest_share_request or sequence <= root._seen_share_wakeup:
                return
            root._seen_share_wakeup = sequence
            receiver = root._request_share_wakeup
        if receiver is not None:
            receiver(wakeup.operation_id)

    def read_action(self, action_id: str) -> Mapping[str, object]:
        identifier(action_id)
        return self._request("read_action", identity(["read-action-v3", action_id]), {"action_id": action_id})

    def restrict_recovery(self, occurrence_id: str) -> None:
        identifier(occurrence_id)
        self._request('restrict_recovery', identity(['restrict-recovery-v3',
            self._lease.boot_id, occurrence_id]), {'occurrence_id': occurrence_id})

    def read_configuration(self) -> Mapping[str, object]:
        return self._request("read_configuration", identity(["read-configuration-v3", self._lease.boot_id]), {})

    def sender_request_control(self):
        """Create the single trusted sender adapter after the work is authenticated."""
        from demiflow.execution.contracts.request_shares import decode_request_bindings
        from demiflow.services.sender_requests import SenderRequestControl

        root = self._root
        with root._lock:
            if self._work_binding is None or self._work_binding != root._active_work:
                raise DataflowError('FENCED', 'Request sender requires the current work view')
        with root._sender_control_setup:
            if root._sender_control is None:
                sender_facts = self.read_configuration()
                if 'request_bindings' not in sender_facts:
                    raise DataflowError('FENCED', 'Worker has no authenticated sender configuration')
                bindings = decode_request_bindings(sender_facts['request_bindings'], bounds=self._bounds)
                root._sender_control = SenderRequestControl(self, sender_facts['run_id'], bindings, self._bounds)
            return root._sender_control

    def check_grant(self) -> None:
        self.check_lease()
        self._request("check_grant", identity(["check-grant-v3", self._lease.boot_id]), {})

    def check_lease(self):
        if self._lease.expires_at_ms <= int(time.time() * 1000):
            raise DataflowError('FENCED', 'Worker grant has expired')

    def renew_lease(self, command):
        """A fixed control message, never a worker-requested budget extension."""
        from dataclasses import replace
        lease = self._lease
        expected = {'kind', 'run_id', 'attempt', 'fence', 'allocation_id', 'boot_id', 'expires_at_ms'}
        if set(command) != expected:
            raise DataflowError('INVALID_CONTRACT', 'Unsupported lease renewal shape')
        grant = self._grant()
        if any(command[key] != grant[key] for key in ('run_id', 'attempt', 'fence')):
            raise DataflowError('FENCED', 'Lease renewal differs from sealed worker grant')
        expiry = command['expires_at_ms']
        if (command['allocation_id'] != lease.allocation_id or command['boot_id'] != lease.boot_id
                or lease.expires_at_ms <= int(time.time() * 1000) or type(expiry) is not int
                or expiry <= lease.expires_at_ms):
            raise DataflowError('FENCED', 'Stale, foreign or expired lease renewal')
        self._root._physical_lease = replace(lease, expires_at_ms=expiry)


class WorkerAuthority:
    """The fenced subset of RunContext a worker may use; lifecycle stays driver-only."""

    def __init__(self, directory, grant, *, check_stop=None):
        validate_grant(grant)
        self._grant = dict(grant)
        raw = Path(directory).absolute()
        if any(p.is_symlink() for p in (raw, *raw.parents)):
            raise RecoveryContractError("Run directory contains a symlink")
        self.directory = raw
        self.fence = grant["fence"]
        self.attempt = grant["attempt"]
        self.scope_id = grant["scope_id"]
        self.allocation_id = grant["allocation_id"]
        self.boot_id = grant["boot_id"]
        self.controller_epoch = grant["controller_epoch"]
        self.check_stop_callback = check_stop
        self.journal = RunJournal(self.directory, attempt=self.attempt)
        self._object_resource_lock = threading.RLock()
        self._quarantined_workers = []
        self._local_cancel = False
        self._draining = False
        self.active = False
        self.position = 0
        self._connections = None
        self._run_scope = None

    def _verify_owner(self):
        from demiflow.execution.journal.run_reader import read_runtime_owner
        row = read_runtime_owner(self.journal)
        if row is None or tuple(row) != (self.attempt, self.fence):
            raise ExecutionConflict("Worker grant is not the current execution owner")

    def __enter__(self):
        if current_run() is not None:
            raise RecoveryContractError("A worker cannot nest an independent run context")
        configuration = self.journal.recovery_identity()
        if configuration is None:
            raise RecoveryContractError("Worker run has no unified recovery contract")
        if configuration["run_id"] != self._grant["run_id"]:
            raise RecoveryContractError("Worker grant run identity differs")
        self._verify_owner()
        self.ref = RunRef(str(self.directory), configuration["run_id"])
        self._limits = configuration["limits"]
        self.explicit_limits = frozenset(configuration.get("limits_explicit", ()))
        self.deadline = configuration["started_at"] + self._limits["timeout_s"]
        self.started = time.monotonic()
        self._connections = self.journal.connection_scope()
        self._connections.__enter__()
        self.active = True
        self._run_scope = run_scope(self)
        self._run_scope.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.active = False
        try:
            native_journal = getattr(self, "_native_prompt_journal", None)
            if native_journal is not None:
                native_journal.close()
        finally:
            try:
                if self._connections is not None:
                    self._connections.__exit__(exc_type, exc, tb)
            finally:
                if self._run_scope is not None:
                    self._run_scope.__exit__(exc_type, exc, tb)
        return False

    @property
    def limits(self):
        return active_limits(self, self._limits)

    @limits.setter
    def limits(self, value):
        self._limits = value

    def cancel_local(self):
        self._local_cancel = True

    def check_stop(self):
        if not self.active:
            raise RecoveryContractError("Execution context is closed")
        if self._local_cancel:
            raise RecoveryContractError("Worker cancellation requested")
        if int(time.time() * 1000) >= self._grant["expires_at_ms"]:
            raise RecoveryContractError("Worker grant expired")
        if time.time() > self.deadline or time.monotonic() - self.started > self._limits["timeout_s"]:
            raise RecoveryContractError("Execution time budget exhausted")
        if is_persisting_effect(self):
            return
        if self._draining:
            raise RecoveryContractError("Execution is draining an isolated native writer")
        if self.check_stop_callback is not None:
            self.check_stop_callback()
        self._verify_owner()
        state = self.journal.execution_status()
        if state["status"] in {"stopping", "cancelled"}:
            raise RecoveryContractError("Execution cancellation requested")

    @contextmanager
    def persist_admitted_effect(self):
        with persisting_effect_scope(self):
            yield

    @contextmanager
    def action_scope(self, action_id):
        """Bind the driver's pre-bound child action read-only; never bind a new one."""
        record = self.journal.execution_action(action_id)
        if record is None:
            raise RecoveryContractError("Worker action was not bound by the driver")
        action = WorkerAction(self, action_id, record["declaration"])
        action.replaying = record["result"] is not None
        with action_scope(action):
            yield action

    def quarantine_worker(self, worker):
        if worker not in self._quarantined_workers:
            self._quarantined_workers.append(worker)

    def allocate_artifact(self, path, *, commit_id=None, size=0, atomic=True):
        self.journal.allocate_artifact(self.fence,
            self.journal.artifact_name(path), commit_id=commit_id, size=size, atomic=atomic)

    def reserve_artifact_bytes(self, path, size, *, atomic=False):
        self.journal.resize_artifact(self.fence, self.journal.artifact_name(path), size, atomic=atomic)

    def release_temporaries(self, paths):
        names = []
        for path in paths:
            name = self.journal.artifact_name(path)
            names.extend((name, name + ".staging"))
        self.journal.release_temporaries(self.fence, names)

    @contextmanager
    def temporary_artifacts(self):
        paths = []
        def allocate(path):
            if len(paths) >= 64:
                raise RecoveryContractError("Temporary producer allocation count exceeds budget")
            self.allocate_artifact(path, atomic=False)
            paths.append(path)
        try:
            yield allocate
        finally:
            self.release_temporaries(paths)

    def object_namespace(self, logical_root):
        from demiflow.execution.storage.object_resources import bind_namespace
        with self._object_resource_lock:
            return bind_namespace(self, logical_root)

    def publication_guard(self):
        return self.journal.publication_guard(self.fence)

    def reserve(self, name, amount=1, *, reservation_id=None, ceiling=None):
        import uuid
        self.check_stop()
        ceiling = self.limits["max_requests"] if ceiling is None else ceiling
        return self.journal.reserve_budget(self.fence, name,
            reservation_id or uuid.uuid4().hex, amount, ceiling)

    def reserve_output(self, component, amount, *, reservation_id=None, admitted=False):
        import uuid
        self.check_stop()
        if component not in {"row_bytes", "object_bytes"}:
            raise RecoveryContractError("Unknown native output component")
        limit = self.limits["max_output_bytes"]
        charges = {component: (amount, limit), "output_bytes": (amount, limit)}
        if not admitted:
            charges["output_admission_bytes"] = (amount, limit)
        return self.journal.reserve_budgets(self.fence, reservation_id or uuid.uuid4().hex, charges)

class WorkerAction:
    """Read-only proxy of the driver-bound child action; completion stays driver-only."""

    def __init__(self, authority, action_id, declaration):
        self.context = authority
        self.action_id = action_id
        self.declaration = declaration
        self.semantic_id = identity(declaration)
        self.replaying = False
        self.object_sinks = {}
        self.native_image_effects = False
        self._image_replay_checked = False

    @property
    def record(self):
        return self.context.journal.execution_action(self.action_id)
