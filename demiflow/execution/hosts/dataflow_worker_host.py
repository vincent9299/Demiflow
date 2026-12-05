"""Hosted dataflow worker shell for Local process and Ray actor (H038-H053, H060).

The same shell hosts the v3 WorkerRuntime + DataflowWorkerExecutor + bounded
ControlMailbox in both providers. The constructor opens no driver database and
runs no user actor code; the executor is assembled by the runtime on Assign from
the sealed launch payload. K3 lifecycle commands flow through WorkerRuntime
without bypassing its state machine; worker->driver events flow through the
bounded mailbox the driver drains and answers. A lost effect confirmation stays
UNKNOWN_EFFECT and is never silently replayed.
"""
from __future__ import annotations



import threading


from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING

from demiflow.execution.contracts.dataflow_errors import DataflowError



from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.runtime import WorkerRuntime

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import ControlReply, WorkerAssignment, WorkerEvent

_MAX_CONTROL_OUTBOX = 4096





class HostedDataflowWorker:
    def __init__(self, launch_spec: dict, spec_hash: str, boot_id: str):
        from .worker_bootstrap import _validate_v3_launch
        _validate_v3_launch(launch_spec)
        self._spec_hash = spec_hash
        self._boot_id = boot_id
        self._resource_envelope = None
        self._closed = False
        self._activated = False
        self._cancel_event = threading.Event()
        self._lock = threading.Lock()
        self._control_outbox: deque = deque()
        config = dict(launch_spec.get("dataflow_v3") or {})
        self._ray_host = str(config.get('host_id', '')).startswith('ray-')
        self._ray_unit = None
        self._unit_files = None
        self._resource_directory = (str(Path(config['cache']) / launch_spec['allocation_id'])
                                    if self._ray_host else None)
        peer_bind_host = "127.0.0.1"
        if self._ray_host:
            import ray
            import os
            peer_bind_host = ray.util.get_node_ip_address()
            if not ray.get_runtime_context().get_accelerator_ids().get('GPU'):
                # Ray may leave visibility unset for a zero-GPU actor. Narrow
                # this owned shell before any business import or activation.
                os.environ['CUDA_VISIBLE_DEVICES'] = ''
        from demiflow.execution.contracts.dataflow import Bounds
        bounds = Bounds(**config["bounds"])

        def check_stop():
            if self._cancel_event.is_set():
                raise DataflowError("CANCELLED", "worker has been cancelled")

        self._mailbox = ControlMailbox(bounds=bounds, check_stop=check_stop)
        from demiflow.execution.storage.objects import RunArtifactStore
        self._mailbox.check_stop = check_stop
        self._mailbox.store = RunArtifactStore(root=Path(config["store_root"]),
            store_id=config["store_id"], journal=None, bounds=bounds,
            reclamation_binding=config['reclamation_binding'])
        if self._ray_host:
            import time
            from .ray_unit import RayAllocationUnit
            # Charge the original instance file account before opening the
            # persistent unit FD plus transient evidence/directory descriptors.
            self._unit_files=self._mailbox.store.file_slots(1)
            self._unit_files.__enter__()
            try:
                with self._mailbox.store.file_slots(2):
                    self._ray_unit=RayAllocationUnit(launch_spec,spec_hash,boot_id,
                        deadline=time.monotonic()+max(0,(launch_spec['grant']['expires_at_ms']-int(time.time()*1000))/1000))
            except BaseException:
                self._unit_files.__exit__(*__import__('sys').exc_info())
                self._unit_files=None
                raise
        config["mailbox"] = self._mailbox
        config["transport"] = self._mailbox
        launch_spec = dict(launch_spec)
        launch_spec["dataflow_v3"] = config
        def control(envelope):
            with self._lock:
                if len(self._control_outbox) >= _MAX_CONTROL_OUTBOX:
                    raise DataflowError("BUDGET_EXCEEDED", "worker control outbox exceeded its budget")
                self._control_outbox.append(envelope)

        self._runtime = WorkerRuntime(launch_spec, control=control,
                                      peer_bind_host=peer_bind_host)
        self._runtime.register()



    def identity(self) -> dict:
        result = {"spec_hash": self._spec_hash, "boot_id": self._boot_id}
        if self._ray_host:
            from demiflow.execution.hosts.ray_devices import worker_device_binding
            result['accelerator_binding'] = worker_device_binding()
            import ray
            result['process_unit']=dict(self._ray_unit.fact)
            result['node_id']=ray.get_runtime_context().get_node_id()
        return result

    def transport_facts(self, *, encoded=False):
        """Observe this original actor process without exposing Ray handles to the Worker."""
        if encoded:
            from demiflow.execution.contracts.transport import validate_transport_birth_result
            return self._encoded_transport_reply(lambda: validate_transport_birth_result(self.transport_facts()))
        import os
        from demiflow.execution.hosts.transport_identity import observed_transport_facts
        from demiflow.resources.process_unit import process_identity
        return {'allocation_id': self._runtime.allocation_id, 'boot_id': self._boot_id,
                'facts': observed_transport_facts(process_identity(os.getpid()))}

    def activate(self, assignment: "WorkerAssignment") -> None:
        self._runtime.activate_assignment(assignment)
        self._activated = True





    def _bind_resource_envelope(self, value):
        """Project the existing allocation; this grants no new resources."""
        from demiflow.resources.capacity import allocation_envelope
        if not self._ray_host:
            raise DataflowError('FENCED', 'only the Ray host borrows a delivered resource envelope')
        from demiflow.resources.contracts import decode_allocation_envelope, ResourceError
        try:
            decode_allocation_envelope(value)
        except ResourceError as error:
            raise DataflowError('FENCED', 'Ray envelope differs from its original allocation contract') from error
        if value['scratch_bytes'] != 0 or value['control_reserved'] is not None:
            raise DataflowError('FENCED', 'Ray envelope has no original local scratch authority')
        if (value['allocation_id'] != self._runtime.allocation_id
                or value['spec_hash'] != self._spec_hash
                or value['resource_directory'] != self._resource_directory):
            raise DataflowError('FENCED', 'Ray envelope differs from original allocation identity')
        import ray
        actual = ray.get_runtime_context().get_assigned_resources()
        if (type(value['cpu_millis']) is not int or value['cpu_millis'] <= 0
                or type(value['memory_bytes']) is not int or value['memory_bytes'] <= 0
                or value['cpu_millis'] != round(actual.get('CPU', 0) * 1000)
                or value['memory_bytes'] != actual.get('memory', 0)):
            raise DataflowError('FENCED', 'Ray envelope differs from actual assigned CPU or memory')
        with self._lock:
            if self._closed:
                raise DataflowError('FENCED', 'Ray resource envelope belongs to a closed worker')
            if self._resource_envelope is not None and self._resource_envelope != value:
                raise DataflowError('FENCED', 'Ray resource envelope changed after binding')
            self._resource_envelope = dict(value)

    def _allocation_context(self):
        from contextlib import ExitStack
        from demiflow.resources.capacity import allocation_envelope
        from demiflow.resources.process_observation import allocation_unit
        stack=ExitStack()
        try:
            if self._resource_envelope is not None:
                stack.enter_context(allocation_envelope(self._resource_envelope))
            if self._ray_unit is not None:
                stack.enter_context(allocation_unit(self._ray_unit.fd))
        except BaseException:
            stack.close()
            raise
        return stack

    def handle(self, message: dict, *, resource_envelope=None, encoded=False):
        if resource_envelope is not None:
            self._bind_resource_envelope(resource_envelope)
        if (self._ray_host and self._resource_envelope is None
                and message.get('kind') in {'VerifyArtifactAndCapabilities', 'Restore', 'Activate', 'Assign'}):
            raise DataflowError('FENCED', 'Ray business activation requires its original resource envelope')
        # GraphRunner copies this context into its business thread. Ray's actor
        # pool threads return to their previous context after each command.
        with self._allocation_context():
            result = self._handle(message)
        if encoded:
            from demiflow.execution.contracts.recovery_contract import document
            return document(result)
        return result

    def _handle(self, message: dict) -> dict:
        if message.get("response_to") is not None:
            self._runtime.deliver_receipt(message.get("receipt", {}))
            return {"receipt": None}
        result = self._runtime.handle_host_command(message)
        if 'error' not in result and message['kind'] == 'Assign':
            self._activated = True
        return result

    def poll(self, *, max_events: int, deadline_ms: int) -> tuple["WorkerEvent", ...]:
        return self.pull_events(max_events)

    def wait_control(self, *, deadline_ms: int) -> bool:
        """Wait for original mailbox readiness; leave receipt admission to pull."""
        return self._mailbox.wait_ready(deadline_ms=deadline_ms)

    def pull_events(self, limit: int, *, admission=None, encoded=False):
        # K3 Register/Ready are lifecycle envelopes, never scheduling ReadyWork.
        if encoded:
            from demiflow.execution.contracts.dataflow_codec import encode_wire
            from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
            return self._mailbox.drain_encoded(max_events=limit, maximum=MAX_DOCUMENT_BYTES,
                encode=lambda event: encode_wire(event, type_name='WorkerEvent', bounds=self._mailbox._bounds))
        return self._mailbox.drain(max_events=limit, admission=admission)

    def pull_control(self, limit: int) -> tuple[dict, ...]:
        if type(limit) is not int or limit < 1:
            raise DataflowError("INVALID_CONTRACT", "pull limit must be positive")
        with self._lock:
            batch = []
            while self._control_outbox and len(batch) < limit:
                batch.append(self._control_outbox.popleft())
        return tuple(batch)


    def renew_control(self, command):
        """Use the original instance and bounded application reply for renewal."""
        from .lease_renewal import application_reply
        from ..contracts.recovery_contract import document
        return document(application_reply(self._runtime, command, bounds=self._mailbox._bounds),
                        maximum=self._mailbox._bounds.max_control_bytes)

    def receive(self, command, *, encoded=False):
        if encoded:
            from demiflow.execution.contracts.transport import validate_transport_result
            return self._encoded_transport_reply(lambda: validate_transport_result(
                command.get('kind'), self.receive(command)))
        if command.get('kind') == 'assign_work':
            with self._allocation_context():
                return self._runtime.receive(command)
        else:
            return self._runtime.receive(command)

    @staticmethod
    def _encoded_transport_reply(call):
        """Bound one original reply, including its original failure, before Ray gets it."""
        from demiflow.execution.contracts.dataflow_failures import failure_payload
        from demiflow.execution.contracts.recovery_contract import document
        try:
            return document({'result': call()})
        except BaseException as error:
            return document({'error': failure_payload(error)})

    def receive_many(self, commands):
        """One transport RPC; every original command retains its own receive."""
        from demiflow.execution.hosts.worker_bootstrap import _CONTROL_BATCH_EVENTS, _MAX_CONTROL_BYTES
        from demiflow.execution.contracts.recovery_contract import document
        if type(commands) not in (tuple, list) or not 1 <= len(commands) <= min(
                _CONTROL_BATCH_EVENTS, self._mailbox._bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'control batch exceeds event budget')
        total = 0
        for command in commands:
            raw = document({'type': 'dataflow_command', 'command': command})
            total += len(raw) + 4
            if total > _MAX_CONTROL_BYTES and len(commands) != 1:
                raise DataflowError('BUDGET_EXCEEDED', 'control batch exceeds byte budget')
        for command in commands:
            self.receive(command)

    def deliver_receipt(self, receipt: dict) -> None:
        self._runtime.deliver_receipt(receipt)

    def deliver_control_reply(self, reply: "ControlReply") -> None:
        self._mailbox.deliver(reply)

    def cancel(self, reason: str, *, deadline_ms: int) -> None:
        self._cancel_event.set()
        self._runtime.cancel_execution(reason, deadline_ms=deadline_ms)
        self._mailbox.close()

    def assigned(self) -> bool:
        return self._runtime.execution_assigned()

    def closed(self) -> bool:
        return self._runtime.execution_closed(default=self._closed)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
        self._cancel_event.set()
        self._mailbox.cancel_pending()
        with self._allocation_context():
            self._runtime.close()
        self._mailbox.close()
        with self._lock:
            self._closed = True
            self._control_outbox.clear()
            self._resource_envelope = None
            if self._ray_unit is not None:
                self._ray_unit.close()
                self._unit_files.__exit__(None,None,None)
                self._unit_files=None
