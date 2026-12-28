"""K3 lifecycle for the common sealed dataflow Worker.

Physical activation verifies the delivered grant but grants no business work.
The original executor owns work activation through authenticated RuntimeServices;
this host never opens a driver RunJournal or restores legacy worker authority.
"""


import json
import threading
from contextlib import contextmanager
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

from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION, check_boot, check_controller_epoch, check_grant, require_capabilities
from demiflow.execution.worker.control_receipts import OperationReceipts
from ..contracts.errors import ProtocolError
from ..contracts.worker import apply_assignment, next_worker_state, validate_message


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


class _WorkerBuildOwner:
    """Cleanup-only custody until the original physical executor exists."""
    def __init__(self):
        self.store = self.diagnostics = self.cache = None
        self.assembling = True

    @property
    def pending(self):
        return any(value is not None for value in (self.store, self.diagnostics, self.cache))

    def transfer_to(self, executor):
        executor._owned_services_cache = self.cache
        self.store = self.diagnostics = self.cache = None
        self.assembling = False

    def close(self):
        if self.assembling:
            raise DataflowError('CAPACITY_PENDING', 'Original physical service assembly has not exited')
        failures = []
        for name in ('diagnostics', 'store'):
            value = getattr(self, name)
            if value is None:
                continue
            try:
                (value.buffer if name == 'diagnostics' else value).close()
            except BaseException as error:
                failures.append(error)
            else:
                setattr(self, name, None)
        # A failed close can still use its original staged program files.
        if not failures and self.cache is not None:
            import shutil
            try:
                shutil.rmtree(self.cache)
            except FileNotFoundError:
                self.cache = None
            else:
                self.cache = None
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original physical service assembly cleanup failed', failures)


def _build_v3_executor(config, *, control, peer_bind_host, retain_executor=None, retain_build=None):
    """Assemble the unified v3 executor from a sealed launch payload (H027/B001/B002)."""
    from .dataflow_execution import DataflowWorkerExecutor
    assignment = _decode_v3_assignment(config)
    transport = config.get("transport")
    if transport is None:
        transport = control
    from demiflow.execution.storage.lease import validate_reclamation_binding
    if 'reclamation_binding' not in config:
        raise DataflowError('INVALID_CONTRACT', 'Worker launch lacks its original reclamation binding')
    shared_store = getattr(transport, 'store', None)
    store_id = config.get('store_id')
    binding = validate_reclamation_binding(config['reclamation_binding'], store_id=store_id)
    if (shared_store is None or shared_store.store_id != store_id
            or shared_store.reclamation_binding != binding):
        raise DataflowError('FENCED', 'Worker launch changed its authenticated store reclamation binding')
    if config.get('host_id') != assignment.lease.host_id:
        raise DataflowError('FENCED', 'Worker launch source domains belong to another host')
    domains = config.get('source_domains')
    if type(domains) is not list:
        raise DataflowError('INVALID_CONTRACT', 'Worker launch requires explicit source domains')
    domains = _validate_host_source_domains(tuple(domains), bounds=assignment.bounds)
    store_domains = config.get('store_domains')
    if type(store_domains) is not list:
        raise DataflowError('INVALID_CONTRACT', 'Worker launch requires explicit store domains')
    store_domains = _validate_host_store_domains(tuple(store_domains), bounds=assignment.bounds)
    if store_id not in store_domains:
        raise DataflowError('FENCED', 'Worker store is absent from its original host domains')
    if not callable(retain_build) or not callable(retain_executor):
        raise DataflowError('INVALID_CONTRACT',
                            'Physical executor assembly requires its original host cleanup owners')
    owner = _WorkerBuildOwner()
    retain_build(owner)
    try:
        cache_value = config.get('cache')
        if cache_value is None:
            cache = Path(tempfile.mkdtemp(prefix='demiflow-worker-cache-'))
            owner.cache = cache
        else:
            cache = Path(cache_value)
            owner.cache = cache / assignment.lease.allocation_id
        services = make_runtime_services(assignment, transport=transport, cache=cache,
            peer_bind_host=peer_bind_host, host_source_domains=domains,
            host_store_domains=store_domains, _build_owner=owner)
        owner.store, owner.diagnostics = services.store, getattr(services, 'diagnostics', None)
        mailbox = config.get('mailbox')
        if mailbox is None:
            from demiflow.execution.worker.mailbox import ControlMailbox
            mailbox = ControlMailbox(bounds=services.bounds, check_stop=services.check_stop)
        executor = DataflowWorkerExecutor(services=services, mailbox=mailbox)
        retain_executor(executor)
        owner.transfer_to(executor)
        executor.load(assignment)
        return executor
    except BaseException as primary:
        owner.assembling = False
        try:
            owner.close()
        except BaseException as cleanup:
            primary.add_note(f'Original physical service assembly cleanup remains pending: {cleanup!r}')
        raise


def validate_worker_launch(launch_spec):
    """Reject the retired business worker before allocating a host or opening its journal."""
    if not isinstance(launch_spec, dict):
        raise ProtocolError("INVALID_SPEC", "worker launch must be a mapping")
    if "execution" in launch_spec or "dataflow_v3" not in launch_spec:
        raise ProtocolError("UNSUPPORTED_CAPABILITY", "pre-v3 worker execution has been retired")
    if type(launch_spec["dataflow_v3"]) is not dict or not launch_spec["dataflow_v3"]:
        raise ProtocolError("INVALID_SPEC", "worker launch requires a sealed dataflow payload")
    config = launch_spec['dataflow_v3']
    if 'reclamation_binding' not in config or type(config.get('store_id')) is not str:
        raise ProtocolError('INVALID_SPEC', 'worker launch requires its original store reclamation binding')
    from demiflow.execution.storage.lease import validate_reclamation_binding
    validate_reclamation_binding(config['reclamation_binding'], store_id=config['store_id'])


class WorkerRuntime:
    def __init__(self, launch_spec, *, control=None, peer_bind_host="127.0.0.1"):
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
        self._control = control
        self._peer_bind_host = peer_bind_host
        self._admit_open = False
        self._draining = False
        self._v3_config = launch_spec.get("dataflow_v3")
        self._v3_executor = None
        self._v3_load_failed = False
        self._v3_build_owner = None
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
        if kind in ('VerifyArtifactAndCapabilities', 'Restore', 'Activate'):
            from .physical_binding import install_physical_binding
            install_physical_binding(self, payload.get('physical_binding'), first=kind == 'VerifyArtifactAndCapabilities')
        if kind == "VerifyArtifactAndCapabilities":
            self._verify(payload["artifact_manifest_ref"])
            require_capabilities(self.capabilities, payload["required_capabilities"])
            self.state = next_worker_state(self.state, "VERIFIED")
            return {"kind": "Verified", "state": self.state}
        if kind == "Restore":
            if self.state != "RESTORING":
                self.state = next_worker_state(self.state, "RESTORING")
            checksums = self._restore(payload.get("state_refs", []), restore_index=payload.get("restore_index"))
            self.state = next_worker_state(self.state, "READY")
            return {"kind": "Restored", "state": self.state, "state_checksums": checksums}
        if kind == "Activate":
            target = next_worker_state(self.state, "ACTIVATED")
            self._activate(payload, now_ms)
            self.state = target
            self._admit_open = True
            return {"kind": "Activated", "state": self.state}
        if kind == "Assign":
            self.admit_business_input(now_ms=now_ms)
            revision = apply_assignment(self.plan_revision, payload["assignment"])
            self._v3_ensure_executor().run()
            self.plan_revision = revision
            self.assignment = payload["assignment"]
            return {"kind": "Assigned", "plan_revision": self.plan_revision}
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
        if getattr(self, '_v3_load_failed', False):
            raise DataflowError('FENCED', 'Original executor load failed; physical cleanup is required')
        if getattr(self, '_v3_build_owner', None) is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original physical service assembly is still owned')
        if self._v3_executor is None:
            def retain_build(owner):
                self._v3_build_owner = owner
            def retain(executor):
                # Publish the actual owner before any fallible load/cleanup.
                # Later host close must still reach a partly loaded instance.
                self._v3_executor = executor
            try:
                self._v3_executor = _build_v3_executor(self._v3_config or {}, control=self._control,
                    peer_bind_host=self._peer_bind_host, retain_executor=retain, retain_build=retain_build)
            except BaseException:
                self._v3_load_failed = True
                raise
            finally:
                owner = getattr(self, '_v3_build_owner', None)
                if owner is not None and not owner.assembling and not owner.pending:
                    self._v3_build_owner = None
        return self._v3_executor

    def _verify(self, ref):
        from ..contracts.dataflow_errors import DataflowError
        assignment = _decode_v3_assignment(self._v3_config)
        pin = assignment.sealed.code_pin_ref.digest
        if ref.get("sha256") != pin or ref.get("manifest_id") != pin:
            raise DataflowError("CODE_MISMATCH", "Control manifest differs from sealed assignment")
        # Load and hash original sealed refs and installed programs, without a DB.
        self._v3_ensure_executor()

    def _restore(self, state_refs, *, restore_index=None):
        config = self._v3_config
        from ..contracts.dataflow_errors import DataflowError
        if state_refs or set(config) & {'recovery_image', 'recovery_image_wire', 'recovery_image_ref'}:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Physical restore cannot open business recovery material')
        return list(self._v3_ensure_executor().restore(restore_index=restore_index))

    def _activate(self, payload, now_ms):
        if self.grant is None:
            raise ProtocolError("GRANT_REVOKED", "no grant delivered for activation")
        if payload["grant_ref"] != self.grant["grant_id"]:
            raise ProtocolError("GRANT_REVOKED", "activation grant_ref differs from delivered grant")
        check_grant(self.grant, controller_epoch=self.controller_epoch,
                    allocation_id=self.allocation_id, boot_id=self.boot_id, now_ms=now_ms)
        # Physical activation never opens readers or starts user code.
        self._v3_ensure_executor().start()

    def _drain(self, payload):
        self._admit_open = False
        self._draining = True
        if self._v3_executor is not None:
            self._v3_executor.cancel(payload.get("reason", "drain"),
                                     deadline_ms=int(payload.get("deadline_ms", 1000)))

    def _cancel(self, payload):
        self._admit_open = False
        if self._v3_executor is not None:
            self._v3_executor.cancel(payload['reason'], deadline_ms=payload['deadline_ms'])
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
        owner = getattr(self, '_v3_build_owner', None)
        if owner is not None and owner.assembling:
            raise DataflowError('CAPACITY_PENDING', 'Original physical service assembly has not exited')
        if self._v3_executor is not None:
            self._v3_executor.close()
            self._v3_executor = None
        if owner is not None:
            owner.close()
            self._v3_build_owner = None

    def activate_assignment(self, assignment: "WorkerAssignment") -> None:
        from demiflow.execution.contracts.worker import make_worker_control_assignment, bind_worker_payload
        deadline = time.monotonic() + assignment.bounds.timeout_ms / 1000
        def remaining_ms():
            remaining = int((deadline - time.monotonic()) * 1000)
            if remaining <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Physical activation exceeded its original deadline')
            return remaining
        def command(kind, payload):
            remaining_ms()
            if assignment.physical_binding is not None and kind in ('VerifyArtifactAndCapabilities', 'Restore', 'Activate'):
                payload = bind_worker_payload(kind, payload, assignment=assignment)
            result = self._local_command(kind, payload, int(time.time() * 1000))
            remaining_ms()
            return result
        grant = self.grant
        if grant is None:
            raise DataflowError("INVALID_CONTRACT", "worker has no delivered grant")
        manifest_ref = {"manifest_id": assignment.sealed.code_pin_ref.digest,
                        "sha256": assignment.sealed.code_pin_ref.digest}
        v3_config = getattr(self, "_v3_config", None)
        if v3_config is not None:
            v3_config["assignment"] = assignment
        command("VerifyArtifactAndCapabilities",
                      {"artifact_manifest_ref": manifest_ref, "required_capabilities": []})
        # Verification already loaded and authenticated the original grant.
        # K3's nine-field launch projection does not carry composition_id.
        control_grant = (self._v3_executor._instance_services.journal._grant()
                         if assignment.physical_binding is not None else grant)
        control = make_worker_control_assignment(
            assignment, grant=control_grant, manifest_ref=manifest_ref,
            ready_deadline_ms=remaining_ms())
        command("Restore", {"assignment_ref": assignment.action_id,
                                  "restore_point": control["restore_point"], "state_refs": []})
        command("Activate", {"grant_ref": grant["grant_id"],
                                   "controller_epoch": assignment.attempt,
                                   "operation_id": uuid.uuid4().hex})
        control = make_worker_control_assignment(assignment, grant=control_grant, manifest_ref=manifest_ref,
                                                  ready_deadline_ms=remaining_ms())
        command("Assign", {"assignment": control})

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
        progress = getattr(executor, '_final_progress', ())
        if progress:
            result['final_progress'] = list(progress)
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
        cleanup = command.get('kind') in {
            'ack', 'receipt', 'work_completion_accepted', 'source_chunk_accepted',
            'source_chunk_consumed', 'share_reclaim', 'retire_transport_peer',
            'finish_transport_probe', 'checkpoint_storage_resume', 'checkpoint_frontier',
        }
        if (self.assignment is None
                or self.state != 'ACTIVATED' and not (self.state == 'DRAINING' and cleanup)):
            raise DataflowError("FENCED", "business command before physical assignment")
        if self.state == 'DRAINING' and self._v3_executor is None:
            raise DataflowError('FENCED', 'Cleanup requires its original physical executor')
        if command.get('kind') == 'assign_work':
            self.admit_business_input(now_ms=int(time.time() * 1000))
        return self._v3_ensure_executor().receive(command)


    def cancel_execution(self, reason, *, deadline_ms):
        if self._v3_executor is not None:
            self._v3_executor.cancel(reason, deadline_ms=deadline_ms)

    def execution_assigned(self):
        return self._v3_executor is not None or getattr(self, '_v3_build_owner', None) is not None

    def execution_closed(self, *, default=False):
        if getattr(self, '_v3_build_owner', None) is not None:
            return False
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
                transport_probe = command.get('kind') in ('prepare_peer_control', 'prepare_transport_probe',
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

def _validate_host_source_domains(domains, *, bounds):
    from demiflow.execution.contracts.dataflow import _ident
    if type(domains) is not tuple or len(domains) > bounds.max_nodes:
        raise DataflowError('INVALID_CONTRACT', 'Worker source domains require a bounded tuple')
    for domain in domains:
        _ident(domain, 'worker host source domain')
    if domains != tuple(sorted(set(domains))):
        raise DataflowError('INVALID_CONTRACT', 'Worker source domains must be unique and sorted')
    return domains


def _validate_host_store_domains(domains, *, bounds):
    from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
    if type(domains) is not tuple or len(domains) > bounds.max_nodes:
        raise DataflowError('INVALID_CONTRACT', 'Worker store domains require a bounded tuple')
    for domain in domains:
        try:
            identifier(domain)
        except RecoveryContractError as error:
            raise DataflowError('INVALID_CONTRACT', 'Invalid original host store domain') from error
    if domains != tuple(sorted(set(domains))):
        raise DataflowError('INVALID_CONTRACT', 'Worker store domains must be unique and sorted')
    return domains


def make_runtime_services(assignment: WorkerAssignment, *, transport: "ControlTransport",
                          cache: Path, host_source_domains: tuple[str, ...], host_store_domains: tuple[str, ...],
                          peer_bind_host: str = "127.0.0.1", _build_owner=None) -> RuntimeServices:
    """Construct services for one authenticated physical assignment.

    Host domains and the shared store come from the original launch. The
    production builder supplies its cleanup owner before this function acquires
    a private store, so failed construction remains reachable by host close.
    The returned services transfer to that same physical executor.
    """
    if not isinstance(assignment, WorkerAssignment):
        raise DataflowError("INVALID_CONTRACT", "assignment must be a WorkerAssignment")
    bounds = assignment.bounds
    loading_deadline = time.monotonic() + bounds.timeout_ms / 1000
    host_source_domains = _validate_host_source_domains(host_source_domains, bounds=bounds)
    host_store_domains = _validate_host_store_domains(host_store_domains, bounds=bounds)
    if assignment.sealed.code_pin_ref.store_id not in host_store_domains:
        raise DataflowError('FENCED', 'Assignment store is absent from its original host domains')
    cache = Path(cache) / assignment.lease.allocation_id
    journal = WorkerJournalClient(transport=transport, lease=assignment.lease, bounds=bounds,
                                  action_id=assignment.action_id, assignment=assignment)
    journal.check_grant()
    shared_store = transport.store
    if shared_store is None:
        raise DataflowError("INVALID_CONTRACT", "transport exposes no authenticated shared store")
    store_id = assignment.sealed.code_pin_ref.store_id
    if store_id != shared_store.store_id:
        raise DataflowError("INVALID_CONTRACT", "assignment artifacts belong to another store domain")
    store = RunArtifactStore(root=shared_store.root, store_id=store_id, journal=journal, bounds=bounds,
                             reclamation_binding=shared_store.reclamation_binding)
    if _build_owner is not None:
        _build_owner.store = store
    diagnostics = None
    try:
        from .program_loading import load_bound_programs_and_constants, check_loading_deadline
        programs, constants = load_bound_programs_and_constants(assignment, store=store, bounds=bounds,
            grant=journal._grant(), deadline=loading_deadline, cache=cache,
            check_stop=transport.check_stop)
        journal.bind_request_policy_refs(getattr(programs, 'request_policy_refs', {}))
        request_control = journal.bind_request_control(assignment)
        for occurrence, (binding, configuration) in programs.prediction_bindings.items():
            programs[occurrence] = _bind_prediction_program(programs[occurrence], binding, configuration)
        check_loading_deadline(loading_deadline, transport.check_stop)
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
                if _build_owner is not None:
                    _build_owner.diagnostics = diagnostics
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
                               host_source_domains=host_source_domains,
                               host_store_domains=host_store_domains,
                               peer_bind_host=peer_bind_host, diagnostics=diagnostics,
                               request_bindings=assignment.request_bindings,
                               request_control=request_control)
    except BaseException as failure:
        if _build_owner is not None:
            # The host registered this owner before acquisition. The outer
            # assembly boundary closes it and preserves failed resources.
            raise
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
                 work_binding=None, owner=None, assignment=None):
        self._root = self if owner is None else owner
        self._work_binding = work_binding
        self._work_closed = False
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
        if assignment is not None and (type(assignment) is not WorkerAssignment
                or assignment.lease != lease or assignment.action_id != action_id
                or assignment.bounds != bounds):
            raise DataflowError('FENCED', 'Journal grant must use its original physical assignment')
        self._action_id = action_id
        self._transport = transport
        self._physical_lease = lease
        self._last_lease_renewal = None
        self._bounds = bounds
        self._pending = {}
        self._capture_pending = set()
        self._lock = threading.Lock()
        self._grant_lock = threading.Lock()
        self._grant_assignment = assignment
        self._grant_doc = None
        self._sealed_request_policy_refs = None
        self._request_share_receiver = None
        self._request_share_wakeup = None
        self._share_waits = {}
        self._share_controls = {}
        self._share_inflight_sender = None
        self._child_share_receivers = {}
        self._child_controls = {}
        self._child_lifecycle_lock = threading.Lock()
        self._sender_control_setup = threading.Lock()
        self._sender_control = None
        self._sender_bindings = None
        self._sender_run_id = None
        self._sender_control_building = False
        self._sender_control_bound = False
        self._sender_control_failure = None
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
                or self._grant_assignment is None):
            raise DataflowError('FENCED', 'Journal work exceeds its physical lease')
        from .physical_composition import original_work_stage
        original_work_stage(self._grant_assignment, work)
        binding = (work.work_id, assignment_epoch)
        with self._lock:
            if self._active_work not in (None, binding):
                raise DataflowError('FENCED', 'Journal work cannot change before original requests drain')
            if any(owner in (None, binding) for owner, _ in self._pending.values()):
                raise DataflowError('FENCED', 'Program-loading journal requests have not drained')
            view = WorkerJournalClient(transport=self._transport, lease=self._lease, bounds=self._bounds,
                                       action_id=self._action_id, work_binding=binding, owner=self)
            self._active_work = binding
            view._work_stage_id = work.stage_id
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
            if any(key[1] == self._work_binding for key in root._share_waits):
                raise DataflowError('CAPACITY_PENDING', 'Original request waits must actually retire before work release')
            root._active_work = None
            self._work_closed = True

    def _grant(self):
        if self._root is not self:
            return self._root._grant()
        with self._grant_lock:
            if self._grant_doc is not None:
                return self._grant_doc
            store = getattr(self._transport, "store", None)
            if store is None:
                raise DataflowError("INVALID_CONTRACT", "transport exposes no store for the worker grant")
            raw = b"".join(store.read(self._lease.grant_ref, max_bytes=self._bounds.max_control_bytes))
            from demiflow.execution.contracts.envelope import validate_grant
            from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
            try:
                grant = json.loads(raw)
                validate_grant({name: grant[name] for name in (
                    'grant_id', 'run_id', 'attempt', 'fence', 'scope_id', 'allocation_id',
                    'boot_id', 'controller_epoch', 'expires_at_ms')})
            except (ValueError, TypeError, KeyError, ProtocolError) as error:
                raise DataflowError('INVALID_CONTRACT', 'Worker grant document is malformed') from error
            lease, assignment = self._lease, self._grant_assignment
            expected = {'allocation_id': lease.allocation_id, 'boot_id': lease.boot_id}
            # The original K3 authority projection does not require the
            # scheduler's extra service-range metadata. When present it must
            # still agree; sealed range validation remains on load/launch.
            extra = {}
            if self._action_id is not None:
                extra.update(action_id=self._action_id, stage_id=lease.stage_id,
                             partition_ids=list(lease.partition_ids))
            if assignment is not None:
                expected.update(run_id=assignment.run_id, attempt=assignment.attempt,
                    fence=assignment.fence,
                    plan_revision=assignment.plan_revision, controller_epoch=assignment.attempt,
                    scope_id=runtime_scope_id(assignment.plan_id, assignment.attempt))
                extra['plan_id'] = assignment.plan_id
            expected.update((name, value) for name, value in extra.items() if name in grant)
            if any(type(grant.get(name)) is not type(value) or grant.get(name) != value
                   for name, value in expected.items()):
                raise DataflowError('FENCED', 'Worker grant differs from its original assignment or lease')
            self._grant_doc = grant
            return grant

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

    def _request(self, kind: str, operation_id: str, payload, *, timeout_ms=None):
        identifier(operation_id)
        capture = kind == 'artifact' and (payload.get('checkpoint_id') is not None
                                              or payload.get('checkpoint_capture_id') is not None
                                              or payload.get('operator_candidate_id') is not None)
        if capture:
            from demiflow.execution.contracts.dataflow_codec import decode_artifact_command
            decoded = decode_artifact_command(payload, work_wire=True)
            # Only the registered capture purpose survives logical work release.
            # A legacy cut id alone is still ordinary work-scoped traffic.
            capture = (decoded.checkpoint_id is not None and decoded.checkpoint_capture_id is not None
                       or decoded.operator_candidate_id is not None)
        if kind == 'artifact_read':
            from ..contracts.artifact_read import decode_artifact_read
            decoded = decode_artifact_read(payload, bounds=self._bounds)
            purpose = decoded['purpose']
            capture = (purpose['operator_candidate_id'] is not None
                       or purpose['checkpoint_id'] is not None and purpose['checkpoint_capture_id'] is not None)
        root = self._root
        event = self._event(kind, operation_id, payload)
        wire_id = event.operation_id
        deadline_ms = self._bounds.timeout_ms if timeout_ms is None else timeout_ms
        if type(deadline_ms) is not int or not 0 < deadline_ms <= self._bounds.timeout_ms:
            raise DataflowError('DEADLINE_EXCEEDED', 'Original journal operation has no remaining time budget')
        with root._lock:
            if self._work_closed and not capture and kind not in {'request_share_return', 'execution_share_return', 'child_process_retired'}:
                raise DataflowError('FENCED', 'Worker journal work view has closed')
            if root._action_id is not None:
                from demiflow.execution.contracts.dataflow_kinds import (
                    PROGRAM_SCRATCH_CLEANUP_KINDS, PROGRAM_SCRATCH_WRITE_KINDS,
                )

                program_scratch = (kind == 'artifact' and payload.get('kind') in
                                   PROGRAM_SCRATCH_WRITE_KINDS | PROGRAM_SCRATCH_CLEANUP_KINDS)
                if (self._work_binding is None and not program_scratch
                        and kind != 'check_grant'):
                    raise DataflowError('FENCED', 'Worker journal business needs an original work view')
                if (self._work_binding is not None and self._work_binding != root._active_work and not capture
                        and kind not in {'request_share_return', 'execution_share_return', 'child_process_retired'}):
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
        if kind in {'execution_share_return', 'execution_demand', 'child_process_retired'} and reply.payload is None:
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
            from demiflow.execution.contracts.dataflow import thaw_json

            payload.update(allocation_scope_id=command.allocation_scope_id,
                           scope_proposal=thaw_json(command.scope_proposal),
                           transfer_operation_id=command.transfer_operation_id, checkpoint_id=command.checkpoint_id,
                           checkpoint_capture_id=command.checkpoint_capture_id)
            if command.operator_candidate_id is not None:
                payload['operator_candidate_id'] = command.operator_candidate_id
            if command.operator_delivery_id is not None:
                payload['operator_delivery_id'] = command.operator_delivery_id
            if command.kernel_scope is not None:
                payload['kernel_scope'] = thaw_json(command.kernel_scope)
        value = self._request("artifact", command.operation_id, payload)
        if command.kind == 'release_closure' and (
                value.keys() != {'operation_id', 'present', 'charged_bytes'}
                or value['operation_id'] != command.operation_id):
            raise DataflowError('UNKNOWN_EFFECT', 'Artifact closure release does not match its original operation')
        return ArtifactReply(operation_id=value["operation_id"], present=value.get("present"),
                             charged_bytes=value.get("charged_bytes", 0))

    def staging_status(self, operation_id, *, bounds, kernel_scope=None, read_purpose=None):
        """Read the original save's inode and publication through the Driver."""
        from .storage_reads import observe
        return observe(self, 'staging_status', bounds=bounds, reservation_id=operation_id,
                       kernel_scope=kernel_scope, purpose=read_purpose)

    def kernel_spill_usage(self, *, kernel_scope, bounds, deadline, read_purpose=None):
        """Read original shared charges within the caller's remaining deadline."""
        from .storage_reads import observe
        return observe(self, 'kernel_spill_usage', bounds=bounds, kernel_scope=kernel_scope,
                       purpose=read_purpose, deadline=deadline)

    def program_scratch_identity(self):
        """Project the original physical birth for a KernelScratch lease."""
        if self._root is not self or self._action_id is None:
            return None
        grant = self._grant()
        return (grant["run_id"], self._action_id, self._lease.allocation_id, self._lease.boot_id)

    def native_request(self, command: NativeJournalCommand) -> NativeJournalReply:
        from demiflow.execution.contracts.dataflow import thaw_json
        payload = {"operation_id": command.operation_id, "operation": command.operation,
                   "action_id": command.action_id, "node_id": command.node_id, "request_key": command.request_key,
                   "request_ref": _ref_to_json(command.request_ref), "value_ref": _ref_to_json(command.value_ref),
                   "reservation": thaw_json(command.reservation), "options": thaw_json(command.options)}
        value = self._request("native_request", command.operation_id, payload)
        return NativeJournalReply(operation_id=value["operation_id"], value=thaw_json(value.get("value")),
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

    def request_share_sender(self, *, child_intent_id=None):
        """Project the original physical sender from an authorized work view."""
        if self._work_binding is None:
            self._check_sender_binding()
        # A retired work may still return its original grant after the real
        # transport closes. Identity projection grants no new request access.
        if child_intent_id is not None:
            epoch = self._grant()['attempt']
            with self._root._lock:
                child = self._root._child_controls.get(child_intent_id)
                if child is None or child['reply'] is None:
                    raise DataflowError('FENCED', 'Child sender has no confirmed original birth')
                return child['reply']['sender_id'], epoch
        return self._physical_request_sender()

    def _child_share_binding(self, intent_id, *, current=False, occurrence_id=None):
        """Read only the ACK installed from the original authenticated birth."""
        root = self._root
        child = root._child_controls.get(intent_id)
        reply = None if child is None else child['reply']
        binding = None if reply is None else reply['request_binding']
        if binding is None:
            raise DataflowError('FENCED', 'Child has no confirmed original request sender scope')
        if current:
            self._check_sender_binding()
            if (child.get('retiring', False) or child['work'] != self._work_binding
                    or occurrence_id is not None and child['occurrence'] != occurrence_id):
                raise DataflowError('FENCED', 'Child sender differs from its current original work occurrence')
        return binding

    def _share_receivers(self, child_intent_id):
        root = self._root
        return ((root._request_share_receiver, root._request_share_wakeup)
                if child_intent_id is None else root._child_share_receivers.get(child_intent_id, (None, None)))

    def _check_sender_binding(self):
        root = self._root
        # Constructing the passive physical sender installs only its identity
        # and notification callbacks. Acquiring or returning a share still
        # uses the original, separately authenticated work access callbacks.
        if self is root and root._sender_control_building and root._sender_bindings is not None:
            return
        if (self._work_binding is None or self._work_binding != root._active_work
                or self._work_closed):
            raise DataflowError('FENCED', 'Worker request sender needs its original work view')

    def _physical_request_sender(self):
        from demiflow.execution.contracts.request_shares import worker_request_sender_id

        if self._request_policy_refs is None:
            raise DataflowError('FENCED', 'Worker has no sealed request policy')
        grant = self._grant()
        sender = worker_request_sender_id(run_id=grant['run_id'], quota_epoch=grant['attempt'],
                                           scope_id=grant['scope_id'], allocation_id=self._lease.allocation_id,
                                           boot_id=self._lease.boot_id)
        return sender, grant['attempt']

    def bind_request_share_receiver(self, receiver, *, child_intent_id=None):
        """Bind the actual sender's one physical, nonblocking reclaim handler."""
        self._bind_share_receiver(receiver, child_intent_id, wakeup=False)

    def bind_request_share_wakeup(self, receiver, *, child_intent_id=None):
        """Bind the actual sender's one physical, nonblocking wait handler."""
        self._bind_share_receiver(receiver, child_intent_id, wakeup=True)

    def _bind_share_receiver(self, receiver, child_intent_id, *, wakeup):
        self.request_share_sender(child_intent_id=child_intent_id)
        if not callable(receiver):
            raise DataflowError('INVALID_CONTRACT', 'Worker request share receiver must be callable')
        root = self._root
        with root._lock:
            self._check_sender_binding()
            if child_intent_id is not None:
                self._child_share_binding(child_intent_id, current=True)
            pair = self._share_receivers(child_intent_id)
            index = int(wakeup)
            if pair[index] is not None:
                raise DataflowError('FENCED', 'Original request share receiver cannot be replaced')
            if child_intent_id is None:
                if wakeup:
                    root._request_share_wakeup = receiver
                else:
                    root._request_share_receiver = receiver
            else:
                candidate = {**root._child_share_receivers,
                    child_intent_id: (pair[0], receiver) if wakeup else (receiver, pair[1])}
                self._admit_share_controls(receivers=candidate)
                root._child_share_receivers = candidate

    def _request_share(self, kind, command, *, occurrence_id=None, child_intent_id=None):
        from demiflow.execution.contracts.request_shares import (
            encode_worker_request_share, request_operation_sequence,
        )

        root = self._root
        sender, epoch = self.request_share_sender(child_intent_id=child_intent_id)
        if self._share_receivers(child_intent_id)[0] is None or (command.sender_id, command.quota_epoch) != (sender, epoch):
            raise DataflowError('FENCED', 'Request share command has no original sender receiver')
        payload = encode_worker_request_share(command, occurrence_id=occurrence_id, bounds=self._bounds,
                                               child_intent_id=child_intent_id)
        if not root._request_share_control.acquire(blocking=False):
            raise DataflowError('BUDGET_EXCEEDED', 'Worker request sender already has a pending control')
        try:
            sequence = request_operation_sequence(command.operation_id)
            with root._lock:
                operation = (kind, self._work_binding, payload)
                if child_intent_id is not None:
                    self._child_share_binding(child_intent_id,
                        current=kind != 'request_share_return', occurrence_id=occurrence_id)
                    if root._child_controls[child_intent_id].get('retiring', False):
                        raise DataflowError('FENCED', 'Actual child exit is awaiting its original retirement ACK')
                prior_sequence, prior_operation = root._share_controls.get(sender, (0, None))
                if sequence < prior_sequence:
                    raise DataflowError('FENCED', 'Request control precedes the original sender sequence')
                if sequence == prior_sequence and operation != prior_operation:
                    raise DataflowError('INVALID_CONTRACT', 'Request control sequence changed its original payload')
                replay = sequence == prior_sequence
                controls = {**root._share_controls, sender: (sequence, operation)}
                if kind in ('request_share_request', 'request_share_cancel'):
                    if self._work_closed or self._work_binding != root._active_work:
                        raise DataflowError('FENCED', 'Request wait belongs to a retired Worker work')
                if kind == 'request_share_request':
                    key = self._share_wait_key(command)
                    previous = root._share_waits.get(key)
                    if command.schema is not None:
                        if previous is None and not replay and command.wait_id != command.operation_id:
                            raise DataflowError('FENCED', 'Original request wait has already retired or never started')
                        if previous is not None and (previous[0].identity != command.identity
                                or previous[1] != occurrence_id):
                            raise DataflowError('FENCED', 'Original request wait changed its identity or occurrence')
                    candidate = dict(root._share_waits)
                    if previous is not None or not replay:
                        candidate[key] = (command, occurrence_id, previous[2] if previous else 0)
                    self._admit_share_controls(waits=candidate, controls=controls)
                    root._share_waits = candidate
                else:
                    self._admit_share_controls(controls=controls)
                root._share_controls = controls
                root._share_inflight_sender = sender
            # Children can issue the same numeric sequence independently. Their
            # outer parent-authenticated journal operations must not collide.
            wire_operation = (command.operation_id if child_intent_id is None else
                identity(['worker-child-request-share-v1', sender, command.operation_id]))
            response = self._request(kind, wire_operation, payload)
        finally:
            with root._lock:
                root._share_inflight_sender = None
            root._request_share_control.release()
        if not isinstance(response, Mapping) or response.keys() != {'result'}:
            raise DataflowError('INVALID_CONTRACT', 'Worker request share reply has an unexpected shape')
        return response['result']

    def request_quota_shares(self, occurrence_id, command, *, child_intent_id=None):
        from demiflow.execution.contracts.request_shares import RequestShareRequest, decode_request_share_reply

        if type(command) is not RequestShareRequest:
            raise DataflowError('INVALID_CONTRACT', 'Expected a Worker request share request')
        self.check_request_share_work(occurrence_id, command.identity.policy_ref)
        reply = self._request_share('request_share_request', command, occurrence_id=occurrence_id,
                                    child_intent_id=child_intent_id)
        result = decode_request_share_reply(reply, bounds=self._bounds)
        holder = (self._lease.allocation_id, self._lease.boot_id)
        if type(result) is tuple and any((grant.sender_id, grant.quota_epoch, grant.holder)
                != (command.sender_id, command.quota_epoch, holder) for grant in result):
            raise DataflowError('FENCED', 'Worker received request shares from another sender or epoch')
        from demiflow.execution.contracts.request_shares import ShareWait
        if type(result) is not ShareWait:
            with self._root._lock:
                key = self._share_wait_key(command)
                pending = self._root._share_waits.get(key)
                if pending is not None and pending[0].operation_id == command.operation_id:
                    self._root._share_waits.pop(key)
        return result

    def _share_wait_key(self, command):
        return (command.sender_id, self._work_binding, command.quota_epoch, command.wait_id)

    def _admit_share_controls(self, *, waits=None, controls=None, children=None, receivers=None):
        from demiflow.execution.contracts.control_memory import owned_control_memory
        root = self._root
        waits = root._share_waits if waits is None else waits
        controls = root._share_controls if controls is None else controls
        children = root._child_controls if children is None else children
        receivers = root._child_share_receivers if receivers is None else receivers
        if (len(waits) > self._bounds.max_pending_events
                or len(children) > self._bounds.max_pending_events
                or len(controls) > len(children) + 1 or not receivers.keys() <= children.keys()):
            raise DataflowError('BUDGET_EXCEEDED', 'Request senders exceed the original pending control bound')
        # Callback objects are borrowed from the physical sender owner. Count
        # the new routing table and two pointer slots, never traverse its actor.
        routes = tuple((key, pair[0] is not None, pair[1] is not None) for key, pair in receivers.items())
        size = owned_control_memory((waits, controls, children, routes), maximum=self._bounds.max_control_bytes,
                                    unique=True, retained_only=True) + 256 * len(routes)
        if size > self._bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request senders exceed the original control memory bound')

    def cancel_quota_wait(self, command, *, child_intent_id=None):
        from demiflow.execution.contracts.request_shares import RequestShareCancel
        if type(command) is not RequestShareCancel:
            raise DataflowError('INVALID_CONTRACT', 'Expected one original request wait cancellation')
        if self._request_share('request_share_cancel', command, child_intent_id=child_intent_id) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Request wait cancellation carried an unexpected result')
        with self._root._lock:
            self._root._share_waits.pop(self._share_wait_key(command), None)

    def check_request_share_work(self, occurrence_id, policy_ref):
        """Check the current local work before starting an actual transport."""
        root = self._root
        with root._lock:
            if self._work_binding is None or self._work_binding != root._active_work:
                raise DataflowError('FENCED', 'Request share acquisition needs the current Worker work')
            if self._request_policy_refs is None or policy_ref not in self._request_policy_refs.get(occurrence_id, ()):
                raise DataflowError('FENCED', 'Worker request policy differs from its sealed occurrence')
            self.check_lease()

    def return_quota_shares(self, command, *, child_intent_id=None):
        from demiflow.execution.contracts.request_shares import RequestShareReturn

        if type(command) is not RequestShareReturn:
            raise DataflowError('INVALID_CONTRACT', 'Expected a Worker request share return')
        if self._request_share('request_share_return', command, child_intent_id=child_intent_id) is not None:
            raise DataflowError('INVALID_CONTRACT', 'Worker request share return carried an unexpected result')

    def _verify_request_share_notice(self, message, quota_epoch):
        grant = self._grant()
        sender, epoch = self._physical_request_sender()
        if (quota_epoch != epoch
                or any(message[name] != grant[name] for name in ('run_id', 'fence', 'scope_id'))
                or (message['allocation_id'], message['boot_id']) != (self._lease.allocation_id, self._lease.boot_id)):
            raise DataflowError('FENCED', 'Worker request share notice differs from its original allocation or scope')
        if message['sender_id'] == sender:
            return None
        root = self._root
        with root._lock:
            for intent, child in root._child_controls.items():
                reply = child['reply']
                if reply is not None and reply['sender_id'] == message['sender_id']:
                    self._child_share_binding(intent)
                    epoch = message['assignment_epoch']
                    if epoch > child['work'][1] or (epoch == child['work'][1]
                            and message['work_id'] != child['work'][0]):
                        raise DataflowError('FENCED', 'Child notice names an unbound future work')
                    return intent
        raise DataflowError('FENCED', 'Notice has no original actual sender')

    def receive_request_share_reclaim(self, message):
        from demiflow.execution.contracts.request_shares import decode_worker_request_share_reclaim

        reclaim = decode_worker_request_share_reclaim(message, bounds=self._bounds)
        child_intent = self._verify_request_share_notice(message, reclaim.quota_epoch)
        with self._root._lock:
            receiver = self._share_receivers(child_intent)[0]
        if receiver is None:
            raise DataflowError('FENCED', 'Worker request share reclaim has no original sender receiver')
        receiver(reclaim)

    def receive_request_share_wakeup(self, message):
        from demiflow.execution.contracts.request_shares import (
            decode_worker_request_share_wakeup, request_operation_sequence,
        )

        wakeup = decode_worker_request_share_wakeup(message, bounds=self._bounds)
        child_intent = self._verify_request_share_notice(message, wakeup.quota_epoch)
        sequence = request_operation_sequence(wakeup.operation_id)
        root = self._root
        work = (message['work_id'], message['assignment_epoch'])
        with root._lock:
            if work != root._active_work:
                raise DataflowError('FENCED', 'Request wakeup belongs to a retired Worker work')
            if child_intent is not None and root._child_controls[child_intent]['work'] != work:
                raise DataflowError('FENCED', 'Child wakeup differs from its currently bound work')
            key = (message['sender_id'], work, wakeup.quota_epoch, wakeup.wait_id)
            pending = root._share_waits.get(key)
            if pending is None:
                if sequence > root._share_controls.get(message['sender_id'], (0, None))[0]:
                    raise DataflowError('FENCED', 'Worker request wakeup has no original request')
                return  # Already confirmed, cancelled or retired; never another wait.
            command, occurrence, seen = pending
            original = request_operation_sequence(command.operation_id)
            if sequence > original:
                raise DataflowError('FENCED', 'Worker request wakeup has no original request')
            if sequence < original or sequence <= seen:
                return
            root._share_waits[key] = (command, occurrence, sequence)
            receiver = self._share_receivers(child_intent)[1]
        if receiver is not None:
            receiver(wakeup if wakeup.schema is not None else wakeup.operation_id)

    def _check_child_work(self, occurrence_id):
        root = self._root
        with root._lock:
            assignment = root._grant_assignment
            if (self._work_binding is None or self._work_binding != root._active_work or self._work_closed
                    or assignment is None or occurrence_id not in {
                        occurrence for stage in assignment.stages
                        if stage.stage_id == self._work_stage_id for occurrence in stage.occurrences}):
                raise DataflowError('FENCED', 'Child lifecycle requires its original current occurrence')
        self.check_lease()

    @contextmanager
    def _child_serial(self):
        lock = self._root._child_lifecycle_lock
        if not lock.acquire(blocking=False):
            raise DataflowError('CAPACITY_PENDING', 'Original child lifecycle control is still pending')
        try:
            yield
        finally:
            lock.release()

    def _child_payload(self, kind, intent_id, **fields):
        from demiflow.execution.contracts.worker_process import (
            encode_child_process_control, validate_child_process_control,
        )
        operation = identity(['worker-child-lifecycle-v1', kind, intent_id, self._work_binding])
        payload = encode_child_process_control(kind, operation_id=operation, intent_id=intent_id,
                                              bounds=self._bounds, **fields)
        grant = self._grant()
        validate_child_process_control(kind, payload, identity={
            **{key: grant[key] for key in ('run_id', 'attempt', 'fence', 'scope_id')},
            'allocation_id': self._lease.allocation_id, 'boot_id': self._lease.boot_id})
        return operation, payload

    def _child_request(self, kind, intent_id, **fields):
        operation, payload = self._child_payload(kind, intent_id, **fields)
        return self._request(kind, operation, payload)

    def _admit_child_controls(self, children):
        self._admit_share_controls(children=children)

    def child_process_intent(self, *, intent_id, occurrence_id):
        """Record one actual creation intent before 08 opens any physical tree."""
        self._check_child_work(occurrence_id)
        operation, payload = self._child_payload('child_process_intent', intent_id, occurrence_id=occurrence_id)
        root = self._root
        with self._child_serial():
            with root._lock:
                prior = root._child_controls.get(intent_id)
                if prior is not None and (prior['origin'], prior['occurrence']) != (
                        self._work_binding, occurrence_id):
                    raise DataflowError('FENCED', 'Child intent changed its original work or occurrence')
                if prior is None:
                    # Validate the closed identifier before retaining a control owner.
                    identifier(intent_id)
                    prior = dict(origin=self._work_binding, work=self._work_binding,
                        occurrence=occurrence_id, intent_ack=False, birth=None, reply=None)
                    candidate = {**root._child_controls, intent_id: prior}
                    self._admit_child_controls(candidate)
                    root._child_controls = candidate
            reply = self._request('child_process_intent', operation, payload)
            if not isinstance(reply, Mapping) or reply != {'intent_id': intent_id}:
                raise DataflowError('UNKNOWN_EFFECT', 'Child creation intent has no matching durable receipt')
            with root._lock:
                root._child_controls[intent_id] = {**prior, 'intent_ack': True}
            from types import MappingProxyType
            return MappingProxyType(payload)

    def _install_child_reply(self, intent_id, reply, *, birth, occurrence_id):
        from demiflow.execution.contracts.worker_process import (
            decode_child_process_reply, child_process_birth_digest, encode_child_process_fact,
        )
        from demiflow.execution.contracts.request_shares import child_request_sender_id
        value = decode_child_process_reply(reply, bounds=self._bounds)
        grant = self._grant()
        sender = child_request_sender_id(run_id=grant['run_id'], quota_epoch=grant['attempt'],
            scope_id=grant['scope_id'], allocation_id=self._lease.allocation_id,
            boot_id=self._lease.boot_id, intent_id=intent_id, birth=birth)
        if (value['intent_id'] != intent_id or value['birth_digest'] != child_process_birth_digest(birth)
                or value['sender_id'] != sender):
            raise DataflowError('FENCED', 'Child ACK differs from its original actual birth')
        binding = value['request_binding']
        if binding is not None:
            expected = dict(run_id=grant['run_id'], quota_epoch=grant['attempt'], fence=grant['fence'],
                scope_id=grant['scope_id'], action_id=self._root._action_id, sender_id=sender,
                work_id=self._work_binding[0], assignment_epoch=self._work_binding[1])
            refs = self._request_policy_refs
            if (any(binding[key] != item for key, item in expected.items())
                    or tuple(binding['holder']) != (self._lease.allocation_id, self._lease.boot_id)
                    or refs is None or set(binding['policy_refs']) != set(refs.get(occurrence_id, ()))):
                raise DataflowError('FENCED', 'Child ACK changed its original sealed work request scope')
        root = self._root
        with root._lock:
            prior = root._child_controls[intent_id]
            candidate = {**root._child_controls, intent_id: {**prior, 'work': self._work_binding,
                'occurrence': occurrence_id, 'birth': encode_child_process_fact(birth, bounds=self._bounds), 'reply': value}}
            self._admit_child_controls(candidate)
            root._child_controls = candidate
        return value

    def child_process_birth(self, *, intent_id, birth):
        from demiflow.execution.contracts.worker_process import ChildProcessBirth, encode_child_process_fact
        if type(birth) is not ChildProcessBirth or birth.intent_id != intent_id:
            raise DataflowError('INVALID_CONTRACT', 'Child birth requires its original typed fact')
        self._child_payload('child_process_birth', intent_id, birth=birth)
        fact = encode_child_process_fact(birth, bounds=self._bounds)
        root = self._root
        with self._child_serial():
            with root._lock:
                prior = root._child_controls.get(intent_id)
                if (prior is None or prior.get('retiring', False) or not prior['intent_ack'] or prior['origin'] != self._work_binding
                        or prior['birth'] is not None and prior['birth'] != fact):
                    raise DataflowError('FENCED', 'Child birth lacks its original confirmed creation intent')
                occurrence = prior['occurrence']
            self._check_child_work(occurrence)
            with root._lock:
                candidate = {**root._child_controls, intent_id: {**prior, 'birth': fact}}
                self._admit_child_controls(candidate)
                root._child_controls = candidate
            reply = self._child_request('child_process_birth', intent_id, birth=birth)
            return self._install_child_reply(intent_id, reply, birth=birth, occurrence_id=occurrence)

    def bind_child_request_scope(self, *, intent_id, occurrence_id):
        self._check_child_work(occurrence_id)
        from demiflow.execution.contracts.worker_process import decode_child_process_fact
        root = self._root
        with self._child_serial():
            with root._lock:
                prior = root._child_controls.get(intent_id)
                if prior is None or prior.get('retiring', False) or prior['birth'] is None or prior['reply'] is None:
                    raise DataflowError('FENCED', 'Child rebind lacks its original physical birth')
                if prior['work'] != self._work_binding and prior['work'][1] >= self._work_binding[1]:
                    raise DataflowError('FENCED', 'Child rebind cannot reopen an earlier work')
                if (root._share_inflight_sender == prior['reply']['sender_id']
                        or any(key[0] == prior['reply']['sender_id'] for key in root._share_waits)):
                    raise DataflowError('CAPACITY_PENDING', 'Original child request waits have not drained')
            # 15 verifies actual old-request drain before issuing this new binding.
            reply = self._child_request('bind_child_request_scope', intent_id, occurrence_id=occurrence_id)
            return self._install_child_reply(intent_id, reply,
                birth=decode_child_process_fact(prior['birth'], bounds=self._bounds),
                                             occurrence_id=occurrence_id)

    def child_process_retired(self, *, intent_id, exit_proof):
        """The exact original child retains cleanup authority after work revocation."""
        from demiflow.execution.contracts.worker_process import (
            ChildExitProof, child_process_birth_digest, decode_child_process_fact)
        if type(exit_proof) is not ChildExitProof:
            raise DataflowError('INVALID_CONTRACT', 'Child retirement requires its original typed exit proof')
        root = self._root
        with self._child_serial():
            with root._lock:
                prior = root._child_controls.get(intent_id)
                if (prior is None or exit_proof.intent_id != intent_id
                        or prior['birth'] is not None and exit_proof.birth_digest !=
                           child_process_birth_digest(decode_child_process_fact(prior['birth'], bounds=self._bounds))):
                    raise DataflowError('FENCED', 'Child retirement differs from its original owner')
                sender = None if prior['reply'] is None else prior['reply']['sender_id']
                if sender is not None and root._share_inflight_sender == sender:
                    raise DataflowError('CAPACITY_PENDING', 'Original child request control has not returned')
                candidate = {**root._child_controls, intent_id: {**prior, 'retiring': True}}
                self._admit_child_controls(candidate)
                root._child_controls = candidate
            result = self._child_request('child_process_retired', intent_id, exit_proof=exit_proof)
            if result is not None:
                raise DataflowError('UNKNOWN_EFFECT', 'Child retirement has no matching empty receipt')
            with root._lock:
                root._child_controls.pop(intent_id)
                root._child_share_receivers.pop(intent_id, None)
                root._share_controls.pop(sender, None)
                root._share_waits = {key: value for key, value in root._share_waits.items() if key[0] != sender}

    def read_action(self, action_id: str) -> Mapping[str, object]:
        identifier(action_id)
        return self._request("read_action", identity(["read-action-v3", action_id]), {"action_id": action_id})

    def restrict_recovery(self, occurrence_id: str) -> None:
        identifier(occurrence_id)
        self._request('restrict_recovery', identity(['restrict-recovery-v3',
            self._lease.boot_id, occurrence_id]), {'occurrence_id': occurrence_id})

    def bind_request_control(self, assignment):
        """Install the original v10 stage bindings and one passive physical sender.

        This cold binding does not acquire quotas or authorize a business call.
        Every request retains its current work's original access callbacks.
        Historical assignments carry no inferred replacement configuration.
        """
        from demiflow.services.sender_requests import SenderRequestControl

        if (self._root is not self or type(assignment) is not WorkerAssignment
                or assignment.lease != self._lease or assignment.bounds != self._bounds
                or assignment.action_id != self._action_id or self._active_work is not None):
            raise DataflowError('FENCED', 'Request bindings differ from the original physical assignment')
        if assignment.schema != 'demiflow.dataflow_assignment.v10':
            return None
        bindings = assignment.request_bindings
        refs = {ref for values in (self._request_policy_refs or {}).values() for ref in values}
        if set(bindings.policies) != refs:
            raise DataflowError('FENCED', 'Request bindings differ from the verified stage policy closure')
        with self._sender_control_setup:
            if self._sender_control_bound:
                if bindings != self._sender_bindings or assignment.run_id != self._sender_run_id:
                    raise DataflowError('FENCED', 'Physical request bindings cannot be replaced')
                if self._sender_control_failure is not None:
                    raise DataflowError('FENCED', 'Original request sender construction failed') from self._sender_control_failure
                return self._sender_control
            self._sender_bindings, self._sender_run_id = bindings, assignment.run_id
            self._sender_control_bound = True
            has_quota = (any(policy.quotas for policy in bindings.policies.values())
                         or any(resource.limit is not None for resource in bindings.resources.values()))
            if has_quota:
                self._sender_control_building = True
                try:
                    self._sender_control = SenderRequestControl(self, assignment.run_id, bindings, self._bounds)
                except BaseException as exc:
                    self._sender_control_failure = exc
                    raise
                finally:
                    self._sender_control_building = False
            return self._sender_control

    def sender_request_control(self):
        """Return the same sealed physical sender to the current work only."""
        root = self._root
        with root._lock:
            self._check_sender_binding()
        with root._sender_control_setup:
            if not root._sender_control_bound or root._sender_control_failure is not None:
                raise DataflowError('FENCED', 'Worker has no original assignment request bindings')
            return root._sender_control

    def check_grant(self) -> None:
        self.check_lease()
        self._request("check_grant", identity(["check-grant-v3", self._lease.boot_id]), {})

    def check_restore_index(self, binding):
        """Authenticate the one physical index purpose through the original RPC."""
        from ..contracts.restore_index import freeze_restore_index_binding
        from ..contracts.dataflow import thaw_json
        from ..contracts.dataflow_codec import worker_rpc_id
        if self._work_binding is not None or self._root._active_work is not None:
            raise DataflowError('FENCED', 'Index loading cannot use business work authority')
        value = freeze_restore_index_binding(binding, bounds=self._bounds)
        if self._grant_assignment is None or value != self._grant_assignment.restore_index:
            raise DataflowError('FENCED', 'Index loading differs from the original assignment')
        self.check_lease()
        grant = self._grant()
        payload = dict(purpose='restore_index', restore_index=thaw_json(value))
        operation = worker_rpc_id(run_id=grant['run_id'], action_id=self._action_id,
            attempt=grant['attempt'], fence=grant['fence'], allocation_id=self._lease.allocation_id,
            boot_id=self._lease.boot_id, work_id=None, assignment_epoch=None,
            kind='check_grant', payload=payload)
        self._request('check_grant', operation, payload)

    def check_lease(self):
        if self._lease.expires_at_ms <= int(time.time() * 1000):
            raise DataflowError('FENCED', 'Worker grant has expired')

    def renew_lease(self, command):
        """Atomically apply one original target and return only its actual ACK."""
        from dataclasses import replace
        from demiflow.execution.contracts.lease_control import decode_lease_renewal, encode_lease_renewed
        command = decode_lease_renewal(command, bounds=self._bounds)
        grant = self._grant()
        if any(command[key] != grant[key] for key in ('run_id', 'attempt', 'fence')):
            raise DataflowError('FENCED', 'Lease renewal differs from sealed worker grant')
        root = self._root
        with root._lock:
            lease = root._physical_lease
            if (command['allocation_id'] != lease.allocation_id or command['boot_id'] != lease.boot_id
                    or lease.expires_at_ms <= int(time.time() * 1000)):
                raise DataflowError('FENCED', 'Stale, foreign or expired lease renewal')
            previous = root._last_lease_renewal
            if previous is not None and previous['operation_id'] == command['operation_id']:
                if previous != command or lease.expires_at_ms != command['expires_at_ms']:
                    raise DataflowError('FENCED', 'Repeated renewal changed its original target')
                return encode_lease_renewed(command, applied_expires_at_ms=lease.expires_at_ms, bounds=self._bounds)
            if command['previous_expires_at_ms'] != lease.expires_at_ms:
                raise DataflowError('FENCED', 'Lease renewal no longer names the original expiry')
            renewed = replace(lease, expires_at_ms=command['expires_at_ms'])
            reply = encode_lease_renewed(command, applied_expires_at_ms=renewed.expires_at_ms, bounds=self._bounds)
            root._physical_lease, root._last_lease_renewal = renewed, command
            return reply
