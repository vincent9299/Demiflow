"""Local and Ray endpoints, actual process connections and bounded transport."""
from __future__ import annotations

from demiflow.execution.contracts.worker import COORD_COMMANDS, next_worker_state, apply_assignment, validate_message
from demiflow.execution.contracts.envelope import check_boot, check_controller_epoch, check_grant
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.worker.control_receipts import OperationReceipts

import importlib.util
import json
import sys
import time
import uuid
from collections import deque
from contextlib import contextmanager, ExitStack
from dataclasses import asdict, replace
from typing import TYPE_CHECKING

from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, event_from_dict as _event_from_dict, reply_frame as _reply_frame
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.hosts.worker_bootstrap import LocalControlConnector
from demiflow.execution.hosts.transport_identity import control_transport_endpoint

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import Bounds, ControlReply, CutRequest, DriverServices, WorkerAssignment, WorkerEvent, WorkerLease

_RAY_AVAILABLE = importlib.util.find_spec("ray") is not None


class DataflowLocalConnector(LocalControlConnector):
    """Local socketpair connector for the v3 dataflow worker (H055).

    Reuses the existing bounded socket/FD staging and launch protocol; the v3
    entrypoint is dispatched by the existing bootstrap version switch. A failed
    spawn runs the inherited abort cleanup so no scope or fd is leaked.
    """

    def __init__(self):
        super().__init__()
        self._bounds_by_allocation = {}
        self._authenticated_births = {}

    def stage(self, allocation_id, launch_spec):
        from demiflow.execution.contracts.dataflow import Bounds
        config = launch_spec.get("dataflow_v3")
        if not isinstance(config, dict) or not isinstance(config.get("bounds"), dict):
            raise DataflowError("INVALID_CONTRACT", "v3 launch requires explicit bounds")
        self._bounds_by_allocation[allocation_id] = Bounds(**config["bounds"])
        super().stage(allocation_id, launch_spec)

    def abort(self, allocation_id):
        try:
            super().abort(allocation_id)
        finally:
            # Inherited close() also calls abort after physical retirement.
            # Do not retain one Bounds object per parked worker generation.
            self._bounds_by_allocation.pop(allocation_id, None)
            self._authenticated_births.pop(allocation_id, None)

    def verifies_running_observation(self, provider, scope_id, allocation_id, boot_id, observation, *,
                                     work_authority):
        """Use the connected process birth before K3 and the authenticated peer afterward."""
        socket = self.driver_socks.get(allocation_id)
        if (socket is None or socket.fileno() < 0
                or not provider.owns_running_process(scope_id, allocation_id, observation)):
            return False
        if not work_authority:
            return True
        return self._authenticated_births.get(allocation_id) == (boot_id, observation['provider_uid'], socket)

    def confirm_worker_birth(self, provider, scope_id, allocation_id, boot_id, observation):
        """Record the result of K3 on the same inherited socket and provider birth."""
        if not self.verifies_running_observation(provider, scope_id, allocation_id, boot_id, observation,
                                                 work_authority=False):
            raise DataflowError('FENCED', 'Worker registration has no original managed process evidence')
        birth = (boot_id, observation['provider_uid'], self.driver_socks[allocation_id])
        if self._authenticated_births.setdefault(allocation_id, birth) != birth:
            raise DataflowError('FENCED', 'Local registration changed its original worker birth')

    def spawn_payload(self, allocation_id: str) -> dict:
        launch_spec = self._staged[allocation_id]
        v3 = launch_spec.get("dataflow_v3")
        if type(v3) is not dict or v3.get("entrypoint") != "dataflow_worker_v3":
            raise DataflowError("INVALID_CONTRACT", "v3 local launch requires the dataflow_worker_v3 entrypoint")
        payload = super().spawn_payload(allocation_id)
        # A workbench driver runs from a sealed snapshot under Python -I.
        # sys.path edits are not inherited by subprocesses: pin the exact
        # loaded runtime ahead of editable installs or the caller's PYTHONPATH.
        import os
        from pathlib import Path
        root = str(Path(__file__).resolve().parents[3])
        inherited = os.environ.get("PYTHONPATH", "")
        payload["extra_env"]["PYTHONPATH"] = root + (os.pathsep + inherited if inherited else "")
        return payload

    def request_cut(self, allocation_id: str, request: "CutRequest") -> None:
        from demiflow.execution.hosts.worker_bootstrap import send_message
        bounds = self._bounds_by_allocation[allocation_id]
        send_message(self.driver_socks[allocation_id], {"type": "cut_request", "wire":
            encode_wire(request, type_name="CutRequest", bounds=bounds).decode()})

    def deliver_control_reply(self, allocation_id: str, reply: "ControlReply") -> None:
        from demiflow.execution.hosts.worker_bootstrap import send_message
        bounds = self._bounds_by_allocation[allocation_id]
        send_message(self.driver_socks[allocation_id], _reply_frame(reply, bounds=bounds))


@contextmanager
def batch_business_commands(endpoints):
    """Flush already-ready commands before the original driver advances cuts."""
    with ExitStack() as stack:
        for endpoint in endpoints:
            scope = getattr(endpoint, 'batch_business', None)
            if scope is not None:
                stack.enter_context(scope())
        yield


class _EndpointBase:
    def __init__(self, lease: "WorkerLease", *, services: "DriverServices"):
        self._lease = lease
        self._services = services
        self._pending: dict[str, "CutRequest"] = {}
        self._cuts: dict[str, "CutRequest"] = {}
        self._checkpoint_captures = {}
        self._checkpoint_capture_sizes = {}
        self._last_checkpoint_release = None
        self._last_completed_capture = None
        from .checkpoint_storage import StoragePauseRoute
        self._checkpoint_storage_route = StoragePauseRoute(services.bounds)
        self._scope_id = None
        self._allocation_id = lease.allocation_id
        self._boot_id = lease.boot_id
        self._activated = False
        self._closed_flag = False
        self._cleanup_completed = False
        self._grant = None
        self._model = None
        self._manager = services.resources
        self._state = self._manager.state
        self._provider = self._manager.provider
        self._connector = self._provider._control
        self._assignment = None
        self._events = deque()
        self._business_batch = None
        self._business_bytes = 0
        self._activity_generation = 0
        self._work_binding = None
        self._work_dispatch = None
        self._last_released_work = None
        self._work_started = False
        self._pending_work_send = None
        self._transport_endpoint = None
        self._transport_readers = {}
        self._transport_close_receipt = None

    @property
    def worker_identity(self) -> tuple[str, str]:
        return self._allocation_id, self._boot_id

    def _transport_rpc(self, command, *, deadline):
        raise NotImplementedError('the actual host control transport must acknowledge installation')

    def _transport_exit_observation(self, *, deadline):
        # Threads and actor shells need their own actual close receipt. An
        # allocation's desired state or lost connection never proves an exit.
        return None

    def _transport_birth(self, *, deadline):
        from demiflow.execution.hosts.transport_identity import observed_transport_facts
        pool = getattr(self._provider, 'pool', None)
        if pool is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'host has no observed transport birth adapter')
        record = pool.record(self._allocation_id, deadline=deadline)
        if record is None or record['state'] != 'BOUND' or record.get('identity') is None:
            raise DataflowError('FENCED', 'transport endpoint has no original bound physical allocation')
        return observed_transport_facts(record['identity'])

    def _retain_transport_reader(self, reader, *, reader_scope_id, deadline):
        pool = getattr(self._provider, 'pool', None)
        if pool is None:
            return None
        pool.bind_transport_reader(self._allocation_id, reader, deadline=deadline)
        return pool.record(self._allocation_id, deadline=deadline)['identity']

    def _release_transport_reader(self, reader, *, cleanup_evidence, deadline):
        self._provider.pool.release_transport_reader(self._allocation_id, reader,
            cleanup_evidence=cleanup_evidence, deadline=deadline)

    def bind_transport_reader(self, reader, *, reader_endpoint=None, reader_peer=None, deadline_ms):
        from .transport_control import bind_reader
        return bind_reader(self, reader, reader_endpoint=reader_endpoint,
                           reader_peer=reader_peer, deadline_ms=deadline_ms)

    def retire_transport_readers(self, *, deadline_ms, readers=None):
        from .transport_control import retire_readers
        return retire_readers(self, deadline_ms=deadline_ms, readers=readers)

    def _record_transport_close(self, receipt):
        if self._transport_endpoint is not None:
            if type(receipt) is not dict or not receipt:
                raise DataflowError('UNKNOWN_EFFECT', 'Physical cleanup has no original completion receipt')
            from demiflow.execution.contracts.recovery_contract import identity
            self._transport_close_receipt = identity(['physical-transport-close-v1',
                self._transport_endpoint.identity, self._assignment.attempt, receipt])

    def transport_endpoint(self, *, deadline_ms):
        """Observe and install this actual instance before publishing any peer locator."""
        from demiflow.execution.contracts.transport import TransportEndpoint
        if self._transport_endpoint is not None:
            return self._transport_endpoint
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'transport birth has no remaining deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        facts = self._transport_birth(deadline=deadline)
        endpoint = TransportEndpoint(self._allocation_id, None, self._boot_id,
                                     self._lease.host_id, **facts)
        remaining = int((deadline - time.monotonic()) * 1000)
        self.bind_transport(endpoint, None, shared_allowed=False, deadline_ms=remaining)
        self._transport_endpoint = endpoint
        return endpoint

    def _transport_command(self, command, *, deadline_ms):
        """Use the original authenticated connection and a single absolute deadline."""
        from demiflow.execution.contracts.transport import (
            decode_transport_binding, decode_transport_instance_command)
        from demiflow.execution.contracts.recovery_contract import document
        if not self._activated or self._closed_flag or self._cleanup_completed:
            raise DataflowError('FENCED', 'transport control requires an active original physical shell')
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'transport control has no remaining deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        if command.get('kind') == 'bind_transport':
            decode_transport_binding(command)
        else:
            decode_transport_instance_command(command)
        document(command, self._services.bounds.max_control_bytes)
        self.flush_business()
        return self._transport_rpc(command, deadline=deadline)

    def bind_transport(self, producer, receiver, *, shared_allowed, routes=(), deadline_ms):
        """Install one observed endpoint/pair and return only after actual acceptance."""
        from demiflow.execution.contracts.transport import endpoint_document
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.contracts.dataflow import thaw_json
        if self.worker_identity not in ((producer.allocation_id, producer.boot_id),
                (receiver.allocation_id, receiver.boot_id) if receiver is not None else (None, None)):
            raise DataflowError('FENCED', 'transport installation names another physical worker')
        body = {'producer': endpoint_document(producer),
                'receiver': endpoint_document(receiver) if receiver is not None else None,
                'shared_allowed': shared_allowed, 'routes': [thaw_json(route) for route in routes]}
        operation = identity(['transport-bind-v1', self._assignment.attempt,
                              self._allocation_id, self._boot_id, body])
        self._transport_command({'kind': 'bind_transport', 'operation_id': operation, **body},
                                deadline_ms=deadline_ms)

    @property
    def logical_worker_identity(self):
        """Identify the exact logical work on this physical worker connection."""
        return self.worker_identity, self._work_binding

    def update_lease(self, lease) -> None:
        """Record successful renewal of the same physical lease for subsequent dispatch."""
        original = self._lease
        if (type(lease) is not type(original) or lease.expires_at_ms <= original.expires_at_ms
                or replace(lease, expires_at_ms=original.expires_at_ms) != original):
            raise DataflowError('FENCED', 'Worker renewal changed the original physical lease')
        self._lease = lease

    def _build_launch(self, assignment: "WorkerAssignment") -> tuple[dict, dict, dict]:
        run = self._services.action.context
        lease = self._lease
        from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
        scope_id = runtime_scope_id(assignment.plan_id, assignment.attempt)
        raw = b"".join(self._services.store.read(lease.grant_ref,
                        max_bytes=assignment.bounds.max_control_bytes))
        grant = json.loads(raw)
        if (grant["scope_id"] != scope_id or grant["allocation_id"] != lease.allocation_id
                or grant["boot_id"] != lease.boot_id):
            raise DataflowError("FENCED", "worker grant differs from staged allocation")
        if (grant.get("action_id"), grant.get("plan_id"), grant.get("plan_revision"),
                grant.get("stage_id"), grant.get("partition_ids")) != (
                assignment.action_id, assignment.plan_id, assignment.plan_revision,
                lease.stage_id, list(lease.partition_ids)):
            raise DataflowError("FENCED", "worker grant differs from its sealed service range")
        # The v3 grant artifact also carries scheduling metadata; K3 consumes
        # its frozen nine-field authority projection, not those extra fields.
        grant = {key: grant[key] for key in ("grant_id", "run_id", "attempt", "fence",
                 "scope_id", "allocation_id", "boot_id", "controller_epoch", "expires_at_ms")}
        code_pin = assignment.sealed.code_pin_ref.digest
        manifest_ref = {"manifest_id": code_pin, "sha256": code_pin}
        def wire_ref(value, type_name, media_type):
            raw = encode_wire(value, type_name=type_name, bounds=assignment.bounds)
            # The driver's existing writer lease protects these immutable
            # carriers through worker startup. Historical state refs keep
            # their original journal roots; launch carriers can be collected
            # after physical worker cleanup like other unrooted metadata.
            return asdict(self._services.store.put(iter([raw]),
                max_bytes=assignment.bounds.max_control_bytes, media_type=media_type))
        launch_spec = {
            "directory": str(run.directory), "run_id": run.ref.run_id, "scope_id": scope_id,
            "allocation_id": lease.allocation_id, "boot_id": lease.boot_id,
            "controller_epoch": run.attempt, "capabilities": ["cpu-map", "stream"], "grant": grant,
            "artifact_digest_observed": code_pin,
            "dataflow_v3": {"entrypoint": "dataflow_worker_v3", "bounds": asdict(assignment.bounds),
                            "limits": dict(run.limits), "code_pin": code_pin,
                            "host_id": lease.host_id,
                            "cache": str(run.directory / "worker-cache"),
                            "store_root": str(self._services.store.root), "store_id": self._services.store.store_id,
                            "assignment": {"ref": wire_ref(assignment, "WorkerAssignment",
                                "application/x-demiflow-worker-assignment-v3")}},
        }
        if getattr(self, "_recovery_image", None) is not None:
            launch_spec["dataflow_v3"]["recovery_image_ref"] = wire_ref(self._recovery_image,
                "RecoveryImage", "application/x-demiflow-recovery-image-v3")
        return launch_spec, grant, manifest_ref

    def prepare(self, assignment: "WorkerAssignment", *, recovery_image=None) -> None:
        if self._assignment is not None:
            if self._assignment != assignment:
                raise DataflowError("FENCED", "allocation assignment changed after staging")
            return
        self._recovery_image = recovery_image
        launch, grant, _ = self._build_launch(assignment)
        self._grant = grant
        self._scope_id = grant["scope_id"]
        self._assignment = assignment
        self._connector.stage(self._allocation_id, launch)

    def discard_prepared(self) -> None:
        """Release staged launch data before apply or after confirmed scope cleanup."""
        if not self._activated:
            self._services.journal_service.discard_prepared_worker(self._lease)
            self._connector.abort(self._allocation_id)

    def _check_event_identity(self, event):
        assignment = self._assignment
        if (event.run_id != assignment.run_id or event.attempt != assignment.attempt
                or event.fence != assignment.fence or event.allocation_id != self._allocation_id
                or event.boot_id != self._boot_id or event.plan_revision != assignment.plan_revision):
            raise DataflowError("FENCED", "Worker event differs from its allocation/attempt")
        from demiflow.execution.contracts.checkpoint_kinds import CHECKPOINT_EVENTS
        from demiflow.execution.contracts.checkpoint_storage_control import STORAGE_CHECKPOINT_EVENTS
        if event.kind in STORAGE_CHECKPOINT_EVENTS:
            self._checkpoint_storage_route.observe(event)
            return
        if event.kind in CHECKPOINT_EVENTS:
            self._check_capture_event(event)
            return
        binding = (event.work_id, event.assignment_epoch)
        if event.kind == 'work_started':
            if binding != self._work_binding or self._work_binding is None:
                raise DataflowError('FENCED', 'Work startup differs from the original dispatch')
            if (event.payload is None or set(event.payload) != {'worker_process_id', 'runner_thread_id'}
                    or any(type(value) is not int or not 0 < value < 2**63 for value in event.payload.values())):
                raise DataflowError('INVALID_CONTRACT', 'Work startup requires the observed physical PID and TID')
            self._work_started = True
            return
        if (self._work_binding is not None or event.work_id is not None) and binding != self._work_binding:
            previous = self._last_released_work
            if (event.kind == 'work_released' and previous is not None
                    and (event.work_id, event.assignment_epoch) == previous[:2]
                    and event.payload is not None and set(event.payload) == {'completion_ref'}
                    and ArtifactRef(**dict(event.payload['completion_ref'])) == previous[2]):
                return
            if event.work_id is None and event.kind in {'read_configuration', 'check_grant'}:
                return
            if event.work_id is None and event.kind == 'artifact' and event.payload is not None:
                from demiflow.execution.contracts.dataflow_kinds import PROGRAM_SCRATCH_CLEANUP_KINDS

                if event.payload.get('kind') in PROGRAM_SCRATCH_CLEANUP_KINDS:
                    return  # The original program scratch owner is checked by 15.
            if event.kind in {'request_share_return', 'execution_share_return'} and event.work_id is not None:
                # The original authority checks the exact held grant, including
                # while the physical shell is between work assignments.
                return
            if event.kind == 'ack' and event.work_id is not None and event.payload is not None:
                from demiflow.execution.contracts.transport import validate_transport_ack
                if event.payload.get('phase') in ('consumer', 'producer_released'):
                    validate_transport_ack(event.payload)
                    return  # 11 rechecks the exact original delivery owner.
            if (event.kind == 'artifact' and event.work_id is not None and event.payload is not None
                    and event.payload.get('checkpoint_id') is not None):
                from demiflow.execution.contracts.dataflow_codec import decode_artifact_command, _thaw_json
                decode_artifact_command(_thaw_json(event.payload), work_wire=True)
                return  # 15 authenticates the original registered capture in its transaction.
            raise DataflowError("FENCED", "Worker event differs from the dispatched work")

    def assign_work(self, work, *, assignment_epoch, restore_ref=None):
        """Send one authorized work through the original channel without waiting for startup."""
        from demiflow.execution.contracts.dataflow import PartitionWork

        assignment = self._assignment
        if not self._activated or self._cleanup_completed or self._closed_flag:
            raise DataflowError('FENCED', 'Work dispatch requires an active physical shell')
        if (type(work) is not PartitionWork or type(assignment_epoch) is not int
                or not 0 < assignment_epoch < 2**63
                or restore_ref is not None and type(restore_ref) is not ArtifactRef):
            raise DataflowError('INVALID_CONTRACT', 'Invalid authorized work dispatch')
        binding = (work.work_id, assignment_epoch)
        dispatch = (work, assignment_epoch, restore_ref)
        if self._work_binding == binding:
            if self._work_dispatch != dispatch:
                raise DataflowError('INVALID_CONTRACT', 'Original work dispatch changed its payload')
            if self._work_started:
                return
        elif self._work_binding is not None:
            if assignment_epoch <= self._work_binding[1]:
                raise DataflowError('FENCED', 'Work dispatch has a stale assignment epoch')
            raise DataflowError('CAPACITY_PENDING', 'Physical shell still owns an outstanding work', retryable=True)
        if self._last_released_work is not None and assignment_epoch <= self._last_released_work[1]:
            raise DataflowError('FENCED', 'Work dispatch cannot reopen a released assignment')
        if self._lease.expires_at_ms <= self._services.clock_ms():
            raise DataflowError('FENCED', 'Physical worker lease has expired')
        if (work.stage_id != assignment.lease.stage_id
                or work.partition_id not in assignment.lease.partition_ids
                or not set(work.source_split_ids) <= {split.split_id for split in assignment.source_splits}):
            raise DataflowError('FENCED', 'Work dispatch exceeds the original physical assignment')
        wire = encode_wire(work, type_name='PartitionWork', bounds=assignment.bounds).decode()
        self._work_binding = binding
        self._work_dispatch = dispatch
        self.send_business({'kind': 'assign_work', 'work': wire, 'assignment_epoch': assignment_epoch,
            'restore_ref': asdict(restore_ref) if restore_ref is not None else None,
            'run_id': assignment.run_id, 'attempt': assignment.attempt, 'fence': assignment.fence,
            'allocation_id': self._allocation_id, 'boot_id': self._boot_id, 'scope_id': self._scope_id,
            'plan_revision': assignment.plan_revision, 'controller_epoch': assignment.attempt})

    def release_work(self, work_id, *, assignment_epoch, completion_ref):
        """Forget only the exact logical binding already released by the worker."""
        released = (work_id, assignment_epoch, completion_ref)
        if self._last_released_work == released:
            return
        if self._work_binding != released[:2] or not isinstance(completion_ref, ArtifactRef):
            raise DataflowError('FENCED', 'Logical release differs from this endpoint work')
        self._last_released_work = released
        self._work_binding = None
        self._work_dispatch = None
        self._work_started = False

    def _k3_envelope(self, kind: str, payload: dict) -> dict:
        from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
        run = self._services.action.context
        return {"protocol_version": dict(WORKER_PROTOCOL_VERSION), "kind": kind,
                "scope_id": self._scope_id, "run_id": run.ref.run_id, "operation_id": uuid.uuid4().hex,
                "controller_epoch": run.attempt, "authority_ref": self._grant["grant_id"],
                "allocation_id": self._allocation_id, "boot_id": self._boot_id, "payload": payload}

    def _activate_assignment(self, assignment, grant, manifest_ref):
        from demiflow.execution.contracts.worker import make_worker_control_assignment

        control = make_worker_control_assignment(assignment, grant=grant, manifest_ref=manifest_ref,
                                                 ready_deadline_ms=60000)
        self._send_k3("VerifyArtifactAndCapabilities",
                      {"artifact_manifest_ref": manifest_ref, "required_capabilities": ["cpu-map", "stream"]})
        self._send_k3("Restore", {"assignment_ref": assignment.action_id,
                                  "restore_point": control["restore_point"], "state_refs": []})
        self._send_k3("Activate", {"grant_ref": grant["grant_id"], "controller_epoch": assignment.attempt,
                                   "operation_id": uuid.uuid4().hex})
        self._send_k3("Assign", {"assignment": control})
        self._activated = True

    @contextmanager
    def batch_business(self):
        if self._business_batch is not None:
            yield
            return
        self._business_batch = []
        try:
            yield
        finally:
            try:
                self.flush_business()
            finally:
                self._business_batch = None
                self._business_bytes = 0

    def flush_business(self):
        pending = getattr(self, '_business_batch', None)
        if not pending:
            return
        # A failed/unknown send is never retried as if it were unsent. The
        # original execution failure/recovery path owns that outcome.
        self._business_batch = []
        self._business_bytes = 0
        self._send_business_frames(pending, batch=True)

    def _activity_command(self, command):
        # This is a live, per-boot control watermark, never a data identity or
        # durable frontier. ACK/receipt/lease traffic does not admit work and
        # must not repeatedly invalidate an otherwise current idle report.
        kind = command.get('kind')
        binding = getattr(self, '_work_binding', None)
        if kind in ('ack', 'receipt', 'work_completion_accepted', 'parked_delivery_custody'):
            work_id, epoch = command.get('work_id'), command.get('assignment_epoch')
            if (type(work_id) is not str or len(work_id) != 64
                    or any(char not in '0123456789abcdef' for char in work_id)
                    or type(epoch) is not int or not 0 < epoch < 2**63):
                raise DataflowError('FENCED', 'Work cleanup command requires its original logical owner')
            if kind in ('work_completion_accepted', 'parked_delivery_custody'):
                if (work_id, epoch) != binding:
                    raise DataflowError('FENCED', 'Completion control differs from the current work')
            elif kind == 'receipt':
                cut = self._cuts.get(command.get('cut_id'))
                legacy = cut is not None and (cut.work_assignments or {}).get(work_id) == (
                    self._allocation_id, self._boot_id, epoch)
                capture = self._checkpoint_captures.get(command.get('capture_id'))
                original = (capture is not None and capture.cut.cut_id == command.get('cut_id')
                            and (capture.work_id, capture.assignment_epoch) == (work_id, epoch))
                if not legacy and not original:
                    raise DataflowError('FENCED', 'Receipt differs from the original worker cut')
            return command
        if kind not in ('data', 'finite_input', 'edge_eoi', 'input_drained',
                'close_output', 'satisfy', 'pause', 'park', 'resume', 'park_policy'):
            return command
        if binding is None and getattr(self, '_assignment', None) is not None:
            raise DataflowError('FENCED', 'Business input requires a started work')
        if binding is not None:
            if not self._work_started:
                raise DataflowError('CAPACITY_PENDING', 'Work startup still has no receipt', retryable=True)
            if (command.get('work_id', binding[0]), command.get('assignment_epoch', binding[1])) != binding:
                raise DataflowError('FENCED', 'Business command differs from the current work')
            command = dict(command, work_id=binding[0], assignment_epoch=binding[1])
        generation = getattr(self, '_activity_generation', 0) + 1
        if generation >= 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'worker activity generation exhausted')
        return dict(command, activity_generation=generation)

    def send_business(self, command):
        from demiflow.execution.hosts.worker_bootstrap import _MAX_CONTROL_BYTES, _CONTROL_BATCH_EVENTS
        from demiflow.execution.contracts.recovery_contract import document
        if command.get('kind') == 'assign_work':
            self.flush_business()
        command = self._activity_command(command)
        from demiflow.execution.contracts.transport import validate_transport_business_command
        validate_transport_business_command(command, bounds=self._services.bounds)
        raw = document({"type": "dataflow_command", "command": command})
        if getattr(self, '_business_batch', None) is None:
            self._activity_generation = command.get('activity_generation', getattr(self, '_activity_generation', 0))
            self._send_business_frames(((command, raw),), batch=False)
            return
        size = len(raw) + 4
        if (self._business_batch and self._business_bytes + size > _MAX_CONTROL_BYTES
                or len(self._business_batch) >= min(_CONTROL_BATCH_EVENTS, self._services.bounds.max_pending_events)):
            self.flush_business()
        self._business_batch.append((command, raw))
        self._activity_generation = command.get('activity_generation', getattr(self, '_activity_generation', 0))
        self._business_bytes += size
        if command.get('kind') not in ('data', 'ack') or self._business_bytes >= _MAX_CONTROL_BYTES:
            self.flush_business()

    def _early_event(self, event):
        self._check_event_identity(event)
        from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
        from demiflow.execution.contracts.checkpoint_kinds import CHECKPOINT_EVENTS
        from demiflow.execution.contracts.checkpoint_storage_control import STORAGE_CHECKPOINT_EVENTS
        if event.kind in EXECUTION_SHARE_EVENTS | CHECKPOINT_EVENTS | STORAGE_CHECKPOINT_EVENTS or event.kind in ("ready", "work_started", "work_finished", "work_released", "data", "ack", "idle", "terminal", "eoi", "cut", "failure", "closed", "progress", "checkpoint_wait", "checkpoint_pressure"):
            if len(self._events) >= self._services.bounds.max_pending_events:
                raise DataflowError("BUDGET_EXCEEDED", "activation event queue exceeds bound")
            self._events.append(event)
        else:
            self.deliver_reply(self._services.journal_service.dispatch_reply(event))

    def _accept_final_observations(self, result):
        raw = result.get('final_progress', [])
        from demiflow.execution.contracts.recovery_contract import document
        document(raw, self._services.bounds.max_control_bytes)
        if type(raw) is not list:
            raise DataflowError('INVALID_CONTRACT', 'final observations must be a bounded list')
        for item in raw:
            event = _event_from_dict(item, bounds=self._services.bounds)
            if event.kind != 'progress' or not any(event.payload.get(field) is not None
                    for field in ('actor_lifecycle', 'callback_observations', 'output_handoff',
                                  'call_concurrency', 'prompt_usage', 'model_observations')):
                raise DataflowError('INVALID_CONTRACT', 'cleanup only carries actual worker progress')
            self._early_event(event)
        transport = result.get('final_transport_acks', [])
        document(transport, self._services.bounds.max_control_bytes)
        if type(transport) is not list or len(transport) > self._services.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Final transport receipts exceed their original window')
        from demiflow.execution.contracts.transport import validate_transport_ack
        for item in transport:
            event = _event_from_dict(item, bounds=self._services.bounds)
            if event.kind != 'ack':
                raise DataflowError('INVALID_CONTRACT', 'Final transport receipts must be original acknowledgements')
            validate_transport_ack(event.payload)
            self._early_event(event)

    def take_cleanup_observations(self):
        # Preserve unrelated events: cleanup does not manufacture their ACKs.
        remaining = deque()
        observed = []
        while self._events:
            event = self._events.popleft()
            (observed if event.kind == 'progress' or event.kind == 'ack'
                and event.payload.get('phase') in ('consumer', 'producer_released') else remaining).append(event)
        self._events = remaining
        return tuple(observed)

    def request_cut(self, request: "CutRequest") -> None:
        self.flush_business()
        if not self._activated:
            raise DataflowError("FENCED", "cut requested before activation")
        existing = self._cuts.get(request.cut_id)
        if existing is not None:
            if existing != request:
                raise DataflowError("INVALID_CONTRACT", "conflicting cut identity")
            return
        binding = self._work_binding
        if (not self._work_started or binding is None
                or (request.work_assignments or {}).get(binding[0]) != (
                    self._allocation_id, self._boot_id, binding[1])):
            raise DataflowError('FENCED', 'Cut does not own this worker\'s original active work')
        self._cuts[request.cut_id] = request
        self._connector.request_cut(self._allocation_id, request)

    def request_capture(self, command) -> None:
        """Send only a registered immutable capture on this original connection."""
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_capture_command, validate_checkpoint_capture_owner)
        from demiflow.execution.contracts.recovery_contract import document
        value = decode_checkpoint_capture_command(command, bounds=self._services.bounds)
        if not self._activated or self._closed_flag or self._cleanup_completed:
            raise DataflowError('FENCED', 'Capture requires its active original physical Worker')
        validate_checkpoint_capture_owner(value, assignment=self._assignment,
            work=value.cut.work_specs[value.work_id], assignment_epoch=value.assignment_epoch)
        old = self._checkpoint_captures.get(value.capture_id)
        if old is not None:
            if old != value:
                raise DataflowError('FENCED', 'Capture retry changed its original command or deadline')
        else:
            current = self._work_started and self._work_binding == (value.work_id, value.assignment_epoch)
            previous = value.role == 'material_only' and any(
                (item.cut.cut_id, item.work_id, item.assignment_epoch) ==
                (value.cut.cut_id, value.work_id, value.assignment_epoch)
                for item in self._checkpoint_captures.values())
            if not current and not previous:
                raise DataflowError('FENCED', 'Capture has neither current work nor its original retained handle')
            if len(self._checkpoint_captures) >= self._services.bounds.max_pending_events:
                raise DataflowError('CAPACITY_PENDING', 'Original capture routing window is full', retryable=True)
            # CutRequest and endpoint facts are retained as original values;
            # no second durable identity or authorization is created here.
            size = len(document(command, self._services.bounds.max_control_bytes))
            if sum(self._checkpoint_capture_sizes.values()) + size > self._services.bounds.max_control_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Capture routes exceed original control metadata allowance', retryable=True)
            self._checkpoint_captures[value.capture_id] = value
            self._checkpoint_capture_sizes[value.capture_id] = size
        self.send_business(command)
        self.flush_business()

    def send_checkpoint_frontier(self, command) -> None:
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_frontier_command
        from demiflow.execution.contracts.dataflow import thaw_json
        value = decode_checkpoint_frontier_command(command, bounds=self._services.bounds)
        capture = self._checkpoint_captures.get(value['capture_id'])
        if (capture is None or (capture.cut.cut_id, capture.work_id, capture.assignment_epoch) !=
                (value['cut_id'], value['work_id'], value['assignment_epoch'])):
            raise DataflowError('FENCED', 'Frontier has no original registered receiver capture')
        self.send_business(thaw_json(value))
        self.flush_business()

    def _check_capture_event(self, event):
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_captured, decode_checkpoint_saved,
            decode_checkpoint_gap_saved, decode_checkpoint_released, decode_checkpoint_completed)
        decoders = {'checkpoint_captured': decode_checkpoint_captured, 'checkpoint_saved': decode_checkpoint_saved,
                    'checkpoint_gap_saved': decode_checkpoint_gap_saved, 'checkpoint_released': decode_checkpoint_released,
                    'checkpoint_completed': decode_checkpoint_completed}
        decoded = decoders[event.kind](event, bounds=self._services.bounds)
        payload = event.payload
        identity = (payload['cut_id'], payload['capture_id'], event.work_id, event.assignment_epoch)
        if event.kind == 'checkpoint_released' and identity == self._last_checkpoint_release:
            return
        if event.kind == 'checkpoint_completed' and (identity, decoded) == self._last_completed_capture:
            return
        capture = self._checkpoint_captures.get(payload['capture_id'])
        if (capture is None or (capture.cut.cut_id, capture.capture_id, capture.work_id,
                               capture.assignment_epoch) != identity):
            raise DataflowError('FENCED', 'Checkpoint observation has no original capture route')
        if (event.kind in {'checkpoint_captured', 'checkpoint_saved', 'checkpoint_completed'} and capture.role != 'business'
                or event.kind == 'checkpoint_gap_saved' and capture.role != 'material_only'):
            raise DataflowError('FENCED', 'Checkpoint event exceeds its registered capture role')

    def acknowledge_checkpoint_release(self, event) -> None:
        """Retire routing only after the original Worker reports actual release."""
        if event.kind != 'checkpoint_released':
            raise DataflowError('INVALID_CONTRACT', 'Capture retirement needs its original released event')
        self._check_event_identity(event)
        payload = event.payload
        self._last_checkpoint_release = (payload['cut_id'], payload['capture_id'], event.work_id, event.assignment_epoch)
        self._checkpoint_captures.pop(payload['capture_id'], None)
        self._checkpoint_capture_sizes.pop(payload['capture_id'], None)

    def acknowledge_completed_capture(self, event, *, completion_ref):
        """Retire unused capture routing after 13 authenticates natural completion."""
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_completed
        ref = decode_checkpoint_completed(event, bounds=self._services.bounds)
        self._check_event_identity(event)
        if ref != completion_ref:
            raise DataflowError('FENCED', 'Unused capture differs from the adopted natural completion')
        payload = event.payload
        identity = (payload['cut_id'], payload['capture_id'], event.work_id, event.assignment_epoch)
        self._last_completed_capture = identity, ref
        self._checkpoint_captures.pop(payload['capture_id'], None)
        self._checkpoint_capture_sizes.pop(payload['capture_id'], None)

    def request_checkpoint_storage(self, command):
        """Route original pause/resume; neither command is a quiescence proof."""
        from demiflow.execution.contracts.dataflow import thaw_json
        if not self._activated or self._closed_flag or self._cleanup_completed:
            raise DataflowError('FENCED', 'Storage pause requires its original active physical Worker')
        value = self._checkpoint_storage_route.request(command, current_work=self._work_binding)
        self.send_business(thaw_json(value))
        self.flush_business()

    def acknowledge_checkpoint_storage_resumed(self, event):
        """03 calls only after 15 accepts the actual original resume fact."""
        self._check_event_identity(event)
        self._checkpoint_storage_route.acknowledge_resumed(event)

    def _deliver_pending_journal_replies(self):
        # Normal pump may have submitted a paid response just before stopping.
        # Its async reply still belongs to the same original service queue.
        # K3 cleanup consumes only this endpoint's boot; other workers keep
        # their original replies and readiness notification in place.
        control = self._services.journal_service
        for completed in control.poll_worker_replies(
                max_replies=self._services.bounds.max_pending_events,
                allocation_id=self._allocation_id, boot_id=self._boot_id):
            self.deliver_reply(completed.reply)
            control.acknowledge_reply(completed)

    def drain(self, *, deadline_ms: int) -> None:
        if self._cleanup_completed or not self._activated:
            return
        self._send_k3("Drain", {"reason": "execution_close",
                                "deadline_ms": deadline_ms})

    def cancel(self, reason: str, *, deadline_ms: int) -> None:
        try:
            self._send_k3("Cancel", {"operation_id": uuid.uuid4().hex, "reason": reason})
        except DataflowError:
            pass

    def closed(self) -> bool:
        if self._scope_id is None:
            return self._closed_flag
        snapshot = self._manager.get(self._scope_id)
        allocations = snapshot.get("allocations") or []
        if not allocations:
            return self._closed_flag
        return any(a["allocation_id"] == self._allocation_id and a.get("cleanup") == "CONFIRMED"
                   for a in allocations)


class LocalHostEndpoint(_EndpointBase):
    _entrypoint = "demiflow-worker"

    def __init__(self, lease: "WorkerLease", *, services: "DriverServices"):
        super().__init__(lease, services=services)
        self._sock = None
        self._argv = (sys.executable, "-B", "-m", 'demiflow.execution.hosts.worker_bootstrap')

    def _transport_exit_observation(self, *, deadline):
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Transport exit observation deadline expired')
        # The original unit checks both the exact process birth and inherited
        # unit lock. This observes no future producer access; capacity release
        # still needs every reader's drain and the provider's own exit proof.
        found = self._provider.unit.inspect(self._scope_id, self._allocation_id,
            process=self._provider._spawned.get(self._allocation_id))
        return {**found, 'physical_identity': found['identity'], 'worker_boot_id': self._boot_id}

    def _open_process_control(self):
        from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader

        self._sock = self._connector.driver_socks[self._allocation_id]
        timeout = self._services.policy.control_timeout_ms / 1000
        self._sock.settimeout(timeout)
        self._control_reader = ControlFrameReader(self._sock, timeout_s=timeout)

    def _send_business_frames(self, frames, *, batch):
        from demiflow.execution.hosts.worker_bootstrap import _send_encoded_messages

        _send_encoded_messages(self._sock, (raw for _, raw in frames))

    def _transport_rpc(self, command, *, deadline):
        self._write_process_control({'type': 'dataflow_command', 'command': command}, deadline=deadline)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError('UNKNOWN_EFFECT', 'transport installation reply was not confirmed')
            self._deliver_pending_journal_replies()
            messages = self._read_control(max_messages=self._services.bounds.max_pending_events,
                                           deadline=deadline)
            if messages is None:
                raise DataflowError('UNKNOWN_EFFECT', 'worker closed before transport acknowledgement')
            response = None
            for message in messages:
                if message.get('response_to') == command['operation_id']:
                    if response is not None:
                        raise DataflowError('INVALID_CONTRACT', 'duplicate transport response in one frame batch')
                    response = message
                elif message.get('type') == 'worker_event':
                    self._early_event(_event_from_dict(message['event'], bounds=self._services.bounds))
                elif message.get('kind') in ('Register', 'Ready', 'Heartbeat'):
                    self._model.handle(message, now_ms=int(time.time() * 1000))
                elif message.get('response_to') is not None:
                    raise DataflowError('FENCED', 'transport reply belongs to another original command')
            if response is not None:
                if 'error' in response:
                    from demiflow.execution.contracts.dataflow_failures import restore_failure
                    raise restore_failure(response['error'])
                field = 'transport_bound' if command['kind'] == 'bind_transport' else 'transport_probe'
                if set(response) != {'response_to', field}:
                    raise DataflowError('INVALID_CONTRACT', 'transport acknowledgement has unexpected fields')
                if field == 'transport_bound' and response[field] is not True:
                    raise DataflowError('UNKNOWN_EFFECT', 'transport binding was not installed')
                return response[field]
            if not messages:
                self._wait_for_process_control(remaining)

    def activate(self, assignment: "WorkerAssignment") -> None:
        if self._assignment != assignment:
            raise DataflowError("FENCED", "worker assignment was not staged before allocation")
        _, grant, manifest_ref = self._build_launch(assignment)
        self._open_process_control()
        run = self._services.action.context
        self._model = WorkerProtocolModel(
            scope_id=self._scope_id, run_id=run.ref.run_id, allocation_id=self._allocation_id,
            boot_id=self._boot_id, controller_epoch=run.attempt, grant=grant, plan_revision=0,
            capabilities=["cpu-map", "stream"])
        register = self._receive_registration()
        self._model.handle(register, now_ms=int(time.time() * 1000))
        self._activate_assignment(assignment, grant, manifest_ref)
        confirm = getattr(self._connector, 'confirm_worker_birth', None)
        if confirm is not None:
            observation = self._services.resources.state.read_allocation(self._scope_id, self._allocation_id)
            confirm(self._provider, self._scope_id, self._allocation_id, self._boot_id, observation or {})

    def _receive_registration(self):
        from demiflow.execution.hosts.worker_bootstrap import recv_message
        context = {"allocation_id": self._allocation_id, "boot_id": self._boot_id}

        def lost_registration():
            process = getattr(self._provider, '_spawned', {}).get(self._allocation_id)
            if process is not None:
                # Preserve observed exit evidence only. EOF may precede process
                # exit; it must not manufacture a signal or automatically retry.
                context['worker_exit_code'] = process.poll()
            return DataflowError("UNKNOWN_EFFECT", "local worker connection closed before registration",
                                 context=context)

        try:
            register = recv_message(self._sock)
        except (ConnectionResetError, ConnectionAbortedError) as exc:
            raise lost_registration() from exc
        except TimeoutError as exc:
            raise DataflowError("DEADLINE_EXCEEDED", "local worker registration deadline elapsed",
                                context=context) from exc
        if register is None:
            raise lost_registration()
        if not isinstance(register, dict) or register.get("kind") != "Register":
            raise DataflowError("INTERNAL_PROTOCOL", "local worker sent an invalid registration frame",
                                context=context)
        return register

    def _read_control(self, *, max_messages, deadline, polling=False):
        try:
            return self._control_reader.read_ready(max_messages=max_messages)
        except (ConnectionResetError, ConnectionAbortedError) as exc:
            # A killed worker can terminate with a reset instead of EOF. Neither
            # proves whether its last operation completed; retain original
            # journal/ACK authority and never retry the unconfirmed command.
            # Framing, JSON, budget and timeout errors remain their own errors.
            raise DataflowError("UNKNOWN_EFFECT", "worker control connection terminated before confirmation") from exc

    def _write_process_control(self, message, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import send_message
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'worker control send deadline expired')
        original = self._sock.gettimeout()
        self._sock.settimeout(remaining if original is None else min(remaining, original))
        try:
            send_message(self._sock, message)
        finally:
            self._sock.settimeout(original)

    def _wait_for_process_control(self, remaining):
        import select

        select.select([self._sock], [], [], min(.05, remaining))

    def _send_k3(self, kind: str, payload: dict) -> dict:
        self.flush_business()
        envelope = self._k3_envelope(kind, payload)
        deadline = time.monotonic() + self._services.policy.control_timeout_ms / 1000
        self._write_process_control(envelope, deadline=deadline)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError("DEADLINE_EXCEEDED", "Local worker control command timed out")
            self._deliver_pending_journal_replies()
            messages = self._read_control(max_messages=self._services.bounds.max_pending_events, deadline=deadline)
            if messages is None:
                raise DataflowError("UNKNOWN_EFFECT", "local worker closed before responding")
            response = None
            for message in messages:
                if message.get("response_to") == envelope["operation_id"]:
                    response = message
                if message.get("type") == "worker_event":
                    event = _event_from_dict(message["event"], bounds=self._services.bounds)
                    self._early_event(event)
                if message.get("kind") in ("Register", "Ready", "Heartbeat"):
                    self._model.handle(message, now_ms=int(time.time() * 1000))
            if response is not None:
                self._accept_final_observations(response)
                if "error" in response:
                    from demiflow.execution.contracts.dataflow_failures import restore_failure
                    raise restore_failure(response["error"])
                if kind in ("Drain", "Quiesce", "Cancel"):
                    self._record_transport_close(response['receipt'])
                    self._cleanup_completed = True
                return response["receipt"]
            if not messages:
                self._wait_for_process_control(remaining)

    def poll(self, *, max_events: int, deadline_ms: int):
        events = []
        while self._events and len(events) < max_events:
            events.append(self._events.popleft())
        if len(events) < max_events:
            frames = self._read_control(max_messages=max_events - len(events),
                                        deadline=time.monotonic() + deadline_ms / 1000, polling=True)
            if frames is None:
                raise DataflowError("UNKNOWN_EFFECT", "worker connection closed during execution")
            for frame in frames:
                if frame.get("type") == "worker_event":
                    events.append(_event_from_dict(frame["event"], bounds=self._services.bounds))
                elif "error" in frame:
                    raise DataflowError("INTERNAL_PROTOCOL", "worker control failed: " + str(frame["error"]))
        return tuple(events)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        self._connector.deliver_control_reply(self._allocation_id, reply)


class NativeHostEndpoint(LocalHostEndpoint):
    """Use the same process Worker through an authenticated host session."""

    def _transport_exit_observation(self, *, deadline):
        prepared, session = self._provider._allocation(self._allocation_id)
        return session.inspect(prepared.scope_id, self._allocation_id, deadline=deadline)

    def _retain_transport_reader(self, reader, *, reader_scope_id, deadline):
        prepared, session = self._provider._allocation(self._allocation_id)
        result = session.transport_reader(prepared.scope_id, self._allocation_id, self._boot_id,
            reader, reader_scope_id=reader_scope_id, deadline=deadline)
        if type(result) is not dict or set(result) != {'physical_identity'} or result['physical_identity'] is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original remote reader retention is unconfirmed')
        return result['physical_identity']

    def _release_transport_reader(self, reader, *, cleanup_evidence, deadline):
        prepared, session = self._provider._allocation(self._allocation_id)
        state = self._transport_readers[reader.identity]
        remote = state['reader_endpoint']
        result = session.transport_reader(prepared.scope_id, self._allocation_id, self._boot_id,
            reader, reader_scope_id=remote._scope_id if remote is not None else None,
            cleanup_evidence=cleanup_evidence, deadline=deadline)
        if result != {'physical_identity': state['physical']}:
            raise DataflowError('UNKNOWN_EFFECT', 'Original remote reader release is unconfirmed')

    def _transport_birth(self, *, deadline):
        from demiflow.execution.hosts.transport_identity import validate_observed_transport_facts
        prepared, session = self._provider._allocation(self._allocation_id)
        report = session.inspect(prepared.scope_id, self._allocation_id, deadline=deadline)
        if (report.get('phase') != 'RUNNING' or report.get('observation') != 'FRESH'
                or report.get('worker_boot_id') != self._boot_id
                or report.get('physical_identity') is None):
            raise DataflowError('FENCED', 'native transport birth differs from its original live Worker')
        return validate_observed_transport_facts(report.get('transport_facts'),
                                                 physical=report['physical_identity'])

    def prepare(self, assignment: "WorkerAssignment", *, recovery_image=None) -> None:
        from demiflow.execution.hosts.native_provider import allocation_binding_name

        self._connector.offer_lease(self._lease)
        super().prepare(assignment, recovery_image=recovery_image)
        run = self._services.action.context
        deployment, host, host_boot = self._connector.original_host(self._lease.host_id)
        run._native_worker_deployment.authorize_host_launch(run, host, store_id=self._services.store.store_id)
        run.journal.bind_source(run.fence, allocation_binding_name(self._allocation_id), {
            'schema': 'demiflow.native-allocation-binding.v1',
            'deployment': deployment, 'host_id': host, 'host_boot': host_boot,
            'run_id': run.ref.run_id, 'attempt': run.attempt, 'fence': run.fence,
            'scope': self._scope_id, 'allocation': self._allocation_id, 'worker_boot': self._boot_id,
        })

    def _open_process_control(self):
        # The remote host owns the already staged socketpair and its reader.
        if self._scope_id is None:
            raise DataflowError('FENCED', 'native worker control has no admitted scope')

    def _operation_deadline(self):
        return time.monotonic() + self._services.policy.control_timeout_ms / 1000

    def _receive_registration(self):
        deadline = self._operation_deadline()
        while time.monotonic() < deadline:
            frames = self._read_control(max_messages=1, deadline=deadline)
            if frames is None:
                raise DataflowError('UNKNOWN_EFFECT', 'native worker closed before registration')
            if frames:
                register = frames[0]
                if register.get('kind') != 'Register':
                    raise DataflowError('INTERNAL_PROTOCOL', 'native worker control must begin with registration')
                return register
            self._wait_for_process_control(max(0, deadline - time.monotonic()))
        raise DataflowError('DEADLINE_EXCEEDED', 'native worker registration exceeded its deadline')

    def _read_control(self, *, max_messages, deadline, polling=False):
        from demiflow.execution.hosts.worker_bootstrap import _CONTROL_BATCH_EVENTS

        request_deadline = deadline
        if polling:
            # The driver pump's time slice controls when to start another read.
            # This RPC consumes a frame, so its reply needs the configured control
            # deadline even when the pump only has a few milliseconds left.
            run = self._services.action.context
            run_deadline = time.monotonic() + max(0, run.deadline - time.time())
            request_deadline = min(self._operation_deadline(), run_deadline)
            deadline = min(deadline, request_deadline)
        messages = []
        for _ in range(min(max_messages, _CONTROL_BATCH_EVENTS)):
            # Leave partially read messages with the remote socket reader.
            # A received prefix remains owned by this endpoint.
            if time.monotonic() >= deadline:
                break
            result = self._connector.pull(self._allocation_id, deadline=request_deadline)
            if result['status'] == 'empty':
                break
            if result['status'] == 'eof':
                return messages or None
            messages.append(result['message'])
        return messages

    def _write_process_control(self, message, *, deadline):
        self._connector.send(self._allocation_id, message, deadline=deadline)

    def _wait_for_process_control(self, remaining):
        time.sleep(min(.01, max(0, remaining)))

    def _send_business_frames(self, frames, *, batch):
        deadline = self._operation_deadline()
        for command, _ in frames:
            self._write_process_control({'type': 'dataflow_command', 'command': command}, deadline=deadline)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        message = _reply_frame(reply, bounds=self._assignment.bounds)
        self._write_process_control(message, deadline=self._operation_deadline())


def make_host_endpoint(lease: "WorkerLease", *, services: "DriverServices"):
    host = next((h for h in services.hosts if h.host_id == lease.host_id), None)
    if host is None:
        raise DataflowError("INVALID_CONTRACT", "lease host is not a declared driver host")
    if host.provider == "local":
        if services.policy.worker_mode == "thread":
            from demiflow.execution.hosts.thread import ThreadHostEndpoint
            return ThreadHostEndpoint(lease, services=services)
        return LocalHostEndpoint(lease, services=services)
    if host.provider == "native_remote":
        return NativeHostEndpoint(lease, services=services)
    if host.provider == "ray_core":
        if not _RAY_AVAILABLE:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core provider requires the ray package")
        return RayHostEndpoint(lease, services=services)
    raise DataflowError("INVALID_CONTRACT", "unsupported host provider: " + str(host.provider))


if _RAY_AVAILABLE:
    import ray
    from ray.exceptions import GetTimeoutError, RayActorError
    from demiflow.execution.hosts.ray_worker_host import RayControlConnector as _RayControlConnector
else:
    _RayControlConnector = object


class DataflowRayConnector(_RayControlConnector):
    """Ray actor connector hosting the v3 dataflow worker (H054)."""

    def __init__(self, *, device_topology=None, **kwargs):
        if not _RAY_AVAILABLE:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core provider requires the ray package")
        super().__init__(**kwargs)
        self._environments = {}
        self._device_topology = device_topology

    def device_host_capacity(self, host_id):
        return 0 if self._device_topology is None else self._device_topology.capacity(host_id)

    def device_host_feasible(self, host_id, profile):
        if not profile.requests.get('accelerators'):
            return True
        return self._device_topology is not None and self._device_topology.feasible(host_id, profile)

    def validate_device_binding(self, allocation_id, identity, *, accelerators,
                                device_memory_bytes=None):
        host_id = self.launch_spec(allocation_id)['dataflow_v3']['host_id']
        binding = identity.get('accelerator_binding')
        if self._device_topology is None:
            if (accelerators or type(binding) is not dict or binding.get('devices') != []
                    or binding.get('node_id') != host_id.removeprefix('ray-')):
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Worker has no verified GPU deployment grant')
            return ()
        return self._device_topology.verify(binding, host_id=host_id,
            accelerators=accelerators, device_memory_bytes=device_memory_bytes)

    def stage_environment(self, allocation_id, environment):
        self._environments[allocation_id] = dict(environment)

    def adopt(self, allocation_id, actor):
        super().adopt(allocation_id, actor)
        self._environments.pop(allocation_id, None)

    def abort(self, allocation_id):
        try:
            super().abort(allocation_id)
        finally:
            self._environments.pop(allocation_id, None)

    def close(self, allocation_id):
        try:
            super().close(allocation_id)
        finally:
            self._environments.pop(allocation_id, None)

    def host_class(self):
        from demiflow.execution.hosts.dataflow_worker_host import HostedDataflowWorker
        return ray.remote(max_restarts=0, max_task_retries=0, max_concurrency=8)(HostedDataflowWorker)

    def placement_options(self, allocation_id):
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        host_id = self.launch_spec(allocation_id)['dataflow_v3']['host_id']
        if not host_id.startswith('ray-'):
            raise DataflowError('INVALID_CONTRACT', 'Worker lacks a verified Ray host')
        options = {'scheduling_strategy': NodeAffinitySchedulingStrategy(host_id[4:], soft=False)}
        environment = self._environments.get(allocation_id)
        if environment:
            options['runtime_env'] = {'env_vars': dict(environment)}
        return options

    def request_cut(self, allocation_id: str, request: "CutRequest") -> None:
        ray.get(self._actor(allocation_id).request_cut.remote(request),
                timeout=self._command_timeout_s)

    def deliver_control_reply(self, allocation_id: str, reply: "ControlReply") -> None:
        ray.get(self._actor(allocation_id).deliver_control_reply.remote(reply),
                timeout=self._command_timeout_s)

class RayHostEndpoint(_EndpointBase):
    _entrypoint = "demiflow-worker-actor"

    def __init__(self, lease: "WorkerLease", *, services: "DriverServices"):
        if not _RAY_AVAILABLE:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core provider requires the ray package")
        super().__init__(lease, services=services)
        self._argv = (sys.executable, "-B", "-m", 'demiflow.execution.hosts.dataflow_worker_host')
        self._pending_pull = None
        self._pull_limit = 0
        self._pull_started = 0.0

    def _transport_rpc(self, command, *, deadline):
        pending = self._connector._actor(self._allocation_id).receive.remote(command)
        try:
            return ray.get(pending, timeout=max(.001, deadline - time.monotonic()))
        except (RayActorError, GetTimeoutError) as error:
            raise DataflowError('UNKNOWN_EFFECT', 'Ray transport installation is not confirmed') from error

    def _transport_birth(self, *, deadline):
        from demiflow.execution.hosts.transport_identity import validate_observed_transport_facts
        try:
            facts = ray.get(self._connector._actor(self._allocation_id).transport_facts.remote(),
                            timeout=max(.001, deadline - time.monotonic()))
        except (RayActorError, GetTimeoutError) as error:
            raise DataflowError('UNKNOWN_EFFECT', 'Ray transport birth is not confirmed') from error
        if type(facts) is not dict or set(facts) != {'allocation_id', 'boot_id', 'facts'} or (
                facts['allocation_id'], facts['boot_id']) != self.worker_identity:
            raise DataflowError('FENCED', 'Ray transport birth belongs to another original actor')
        return validate_observed_transport_facts(facts['facts'])

    def _pull_ready(self, *, limit, wait_s=0.0, start=True):
        """One bounded, non-retried mailbox read shared by pump and K3.

        An empty/remote mailbox must not serialize every other worker behind
        a round trip. The outstanding read owns the drained events until this
        endpoint consumes them; it is never replaced by a second reader.
        """
        if self._pending_pull is None:
            if not start:
                return ()
            self._pull_limit = min(limit, self._services.bounds.max_pending_events)
            if self._pull_limit < 1:
                raise DataflowError('BUDGET_EXCEEDED', 'Ray event read has no remaining credit')
            self._pull_started = time.monotonic()
            try:
                self._pending_pull = self._connector._actor(self._allocation_id).pull_events.remote(self._pull_limit)
            except (RayActorError, GetTimeoutError) as exc:
                raise DataflowError('UNKNOWN_EFFECT', 'Ray worker became unreachable') from exc
        timeout = self._services.policy.control_timeout_ms / 1000
        remaining = timeout - (time.monotonic() - self._pull_started)
        if remaining <= 0:
            raise DataflowError('UNKNOWN_EFFECT', 'Ray worker event read exceeded its deadline')
        try:
            ready, _ = ray.wait([self._pending_pull], timeout=min(wait_s, remaining))
            if not ready:
                if time.monotonic() - self._pull_started >= timeout:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray worker event read exceeded its deadline')
                return ()
            pending, self._pending_pull = self._pending_pull, None
            events = ray.get(pending)
        except (RayActorError, GetTimeoutError) as exc:
            raise DataflowError('UNKNOWN_EFFECT', 'Ray worker became unreachable') from exc
        if type(events) not in (tuple, list) or len(events) > self._pull_limit:
            raise DataflowError('INVALID_CONTRACT', 'Ray mailbox exceeded its requested event credit')
        return tuple(events)

    def _send_business_frames(self, frames, *, batch):
        actor = self._connector._actor(self._allocation_id)
        if len(frames) == 1 and frames[0][0].get('kind') == 'assign_work':
            if self._pending_work_send is None:
                pending = actor.receive.remote(frames[0][0])
                self._pending_work_send = (pending, time.monotonic())
            return
        if batch:
            pending = actor.receive_many.remote(tuple(command for command, _ in frames))
        else:
            pending = actor.receive.remote(frames[0][0])
        ray.get(pending, timeout=self._services.policy.control_timeout_ms / 1000)

    def prepare(self, assignment: "WorkerAssignment", *, recovery_image=None) -> None:
        if self._assignment is None:
            from demiflow.execution.hosts.environment import allocation_environment
            environment = allocation_environment(assignment, store=self._services.store,
                                                 bounds=self._services.bounds)
            self._connector.stage_environment(self._allocation_id, environment)
        try:
            super().prepare(assignment, recovery_image=recovery_image)
        except BaseException:
            self._connector.abort(self._allocation_id)
            raise

    def activate(self, assignment: "WorkerAssignment") -> None:
        if self._assignment != assignment:
            raise DataflowError("FENCED", "worker assignment was not staged before allocation")
        binding = self._services.resources.state.read_allocation_identity(self._scope_id, self._allocation_id)
        observed = binding['observation'] if binding is not None else None
        if (observed is None or observed.get('phase') != 'RUNNING'
                or observed.get('boot_id') != self._boot_id
                or observed.get('allocation_id') != self._allocation_id):
            raise DataflowError('FENCED', 'Ray worker lacks its original running allocation')
        effective = observed['effective_resources']
        self._allocation_envelope = {'allocation_id': self._allocation_id,
            'spec_hash': binding['spec_hash'], 'cpu_millis': effective['cpu_millis'],
            'memory_bytes': effective['memory_bytes'],
            'resource_directory': str(self._services.action.context.directory / 'worker-cache' / self._allocation_id)}
        _, grant, manifest_ref = self._build_launch(assignment)
        self._activate_assignment(assignment, grant, manifest_ref)

    def _send_k3(self, kind: str, payload: dict) -> dict:
        self.flush_business()
        actor = self._connector._actor(self._allocation_id)
        command = actor.handle.remote(self._k3_envelope(kind, payload),
            resource_envelope=getattr(self, '_allocation_envelope', None))
        deadline = time.monotonic() + self._services.policy.control_timeout_ms / 1000
        while True:
            self._deliver_pending_journal_replies()
            ready, _ = ray.wait([command], timeout=0.01)
            if ready:
                result = ray.get(command)
                # A previous nonblocking poll may already own the final events.
                # Resolve it before declaring cleanup complete or dropping the
                # endpoint. Do not issue another mailbox read on this path.
                for event in self._pull_ready(limit=self._services.bounds.max_pending_events,
                        wait_s=max(0.0, deadline - time.monotonic()), start=False):
                    self._early_event(event)
                if self._pending_pull is not None:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray mailbox read did not settle before control completion')
                break
            if time.monotonic() >= deadline:
                raise DataflowError("DEADLINE_EXCEEDED", "Ray worker control command timed out")
            for event in self._pull_ready(limit=self._services.bounds.max_pending_events - len(self._events)):
                self._early_event(event)
        self._accept_final_observations(result)
        if "error" in result:
            from demiflow.execution.contracts.dataflow_failures import restore_failure
            raise restore_failure(result["error"])
        if kind in ("Drain", "Quiesce", "Cancel"):
            self._record_transport_close(result.get('receipt'))
            self._cleanup_completed = True
        return result.get("receipt")

    def poll(self, *, max_events: int, deadline_ms: int):
        if self._pending_work_send is not None:
            pending, started = self._pending_work_send
            try:
                ready, _ = ray.wait([pending], timeout=0)
                if ready:
                    self._pending_work_send = None
                    ray.get(pending)
                elif time.monotonic() - started >= self._services.policy.control_timeout_ms / 1000:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray work dispatch exceeded its deadline')
            except (RayActorError, GetTimeoutError) as exc:
                raise DataflowError('UNKNOWN_EFFECT', 'Ray work dispatch became unreachable') from exc
        events = []
        while self._events and len(events) < max_events:
            events.append(self._events.popleft())
        if len(events) < max_events:
            room = max_events - len(events)
            batch = self._pull_ready(limit=room)
            events.extend(batch[:room])
            # The caller can shrink its window while a read is in flight.
            # Retain the bounded remainder in this same endpoint, in order.
            self._events.extend(batch[room:])
        return tuple(events)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        self._connector.deliver_control_reply(self._allocation_id, reply)


class WorkerProtocolModel:
    """Pure conformance model: one worker boot, no transport or scheduling.

    Commands are fenced by controller epoch/boot/grant, deduplicated by
    operation_id, and gated by the inherited state machine. Business input is
    admitted only after activate with a live grant (resource v1 activation rule).
    """

    def __init__(self, *, scope_id, run_id, allocation_id, boot_id,
                 controller_epoch, grant, plan_revision=0, capabilities=()):
        self.scope_id, self.run_id = scope_id, run_id
        self.allocation_id, self.boot_id = allocation_id, boot_id
        self.controller_epoch = controller_epoch
        self.grant = grant
        self.plan_revision = plan_revision
        self.capabilities = list(capabilities)
        self.state = "REGISTERED"
        self.receipts = OperationReceipts()
        self.assignment = None

    def handle(self, envelope, *, now_ms):
        validate_message(envelope)
        if envelope["scope_id"] != self.scope_id or envelope["run_id"] != self.run_id:
            raise ProtocolError("FENCED", "message belongs to another scope/run")
        check_controller_epoch(self.controller_epoch, envelope["controller_epoch"])
        kind, payload = envelope["kind"], envelope["payload"]
        if kind in COORD_COMMANDS or kind in ("Ready", "Heartbeat"):
            check_boot(self.boot_id, envelope["boot_id"])
        if kind in ("Register", "Ready", "Heartbeat"):
            check_boot(self.boot_id, payload["boot_id"])
        if kind == "Register":
            if payload["boot_id"] != self.boot_id or payload["allocation_id"] != self.allocation_id:
                raise ProtocolError("BOOT_FENCED", "registration boot/allocation mismatch")

        def execute():
            return self._apply(kind, payload, now_ms)

        return self.receipts.apply(envelope["operation_id"], payload, execute)

    def _apply(self, kind, payload, now_ms):
        if kind == "Register":
            return {"kind": "Registered", "state": self.state}
        if kind == "VerifyArtifactAndCapabilities":
            from demiflow.execution.contracts.envelope import require_capabilities
            require_capabilities(self.capabilities, payload["required_capabilities"])
            self.state = next_worker_state(self.state, "VERIFIED")
            return {"kind": "Verified", "state": self.state}
        if kind == "Restore":
            self.state = next_worker_state(self.state, "RESTORING")
            self.state = next_worker_state(self.state, "READY")
            return {"kind": "Restored", "state": self.state, "state_checksums": []}
        if kind == "Ready":
            if self.state == "VERIFIED":
                self.state = next_worker_state(self.state, "READY")
            return {"kind": "ReadyAck", "state": self.state}
        if kind == "Activate":
            check_grant(self.grant, controller_epoch=self.controller_epoch,
                        allocation_id=self.allocation_id, boot_id=self.boot_id, now_ms=now_ms)
            self.state = next_worker_state(self.state, "ACTIVATED")
            return {"kind": "Activated", "state": self.state}
        if kind == "Assign":
            self.plan_revision = apply_assignment(self.plan_revision, payload["assignment"])
            self.assignment = payload["assignment"]
            return {"kind": "Assigned", "plan_revision": self.plan_revision}
        if kind == "CheckpointRequest":
            return {"kind": "CheckpointAck", "state_refs": [], "inflight_desc": [],
                    "channel_cuts": []}
        if kind in ("Quiesce", "Drain"):
            if self.state == "ACTIVATED":
                self.state = next_worker_state(self.state, "DRAINING")
            return {"kind": "DrainProof", "state": self.state, "release_hint": "DRAINED"}
        if kind == "Cancel":
            if self.state != "RETIRED":
                self.state = next_worker_state(self.state, "RETIRED")
            return {"kind": "Cancelled", "state": self.state}
        if kind == "Heartbeat":
            # Liveness only: never extends control leases or admits input.
            return {"kind": "HeartbeatAck", "state": self.state}
        raise ProtocolError("INVALID_SPEC", "unhandled kind")

    def admit_business_input(self, *, now_ms):
        if self.state != "ACTIVATED":
            raise ProtocolError("FENCED", "business input requires activation")
        check_grant(self.grant, controller_epoch=self.controller_epoch,
                    allocation_id=self.allocation_id, boot_id=self.boot_id, now_ms=now_ms)
        return True
