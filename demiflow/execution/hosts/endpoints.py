"""Carrier-neutral endpoints and actual local/native process connections."""
from __future__ import annotations

from demiflow.execution.contracts.worker import COORD_COMMANDS, next_worker_state, apply_assignment, validate_message
from demiflow.execution.contracts.envelope import check_boot, check_controller_epoch, check_grant
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.worker.control_receipts import OperationReceipts

import json
import sys
import time
import uuid
from collections import deque
from contextlib import contextmanager, ExitStack
from dataclasses import asdict, replace
from typing import TYPE_CHECKING

from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, event_from_dict as _event_from_dict, reply_frame as _reply_frame
from demiflow.execution.contracts.dataflow_errors import DataflowError, _WorkerConnectionLost
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.hosts.worker_bootstrap import LocalControlConnector
from demiflow.execution.hosts.transport_identity import control_transport_endpoint

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import Bounds, ControlReply, DriverServices, WorkerAssignment, WorkerEvent, WorkerLease


def _startup_deadline(deadline_ms):
    if type(deadline_ms) is not int or deadline_ms <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Worker startup has no positive remaining deadline')
    return time.monotonic() + deadline_ms / 1000


def _startup_remaining(deadline):
    remaining = int((deadline - time.monotonic()) * 1000)
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Worker startup exceeded its original admission deadline')
    return remaining


@contextmanager
def _socket_deadline(sock, deadline):
    remaining = _startup_remaining(deadline) / 1000
    original = sock.gettimeout()
    sock.settimeout(remaining if original is None else min(remaining, original))
    try:
        yield
    finally:
        sock.settimeout(original)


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
        self._expected_boots = {}

    def stage(self, allocation_id, launch_spec):
        from demiflow.execution.contracts.dataflow import Bounds
        config = launch_spec.get("dataflow_v3")
        if not isinstance(config, dict) or not isinstance(config.get("bounds"), dict):
            raise DataflowError("INVALID_CONTRACT", "v3 launch requires explicit bounds")
        bounds = Bounds(**config['bounds'])
        super().stage(allocation_id, launch_spec)
        self._bounds_by_allocation[allocation_id] = bounds
        self._expected_boots[allocation_id] = launch_spec['boot_id']

    def abort(self, allocation_id):
        try:
            super().abort(allocation_id)
        finally:
            # Inherited close() also calls abort after physical retirement.
            # Do not retain one Bounds object per parked worker generation.
            self._bounds_by_allocation.pop(allocation_id, None)
            self._authenticated_births.pop(allocation_id, None)
            self._expected_boots.pop(allocation_id, None)

    def verifies_running_observation(self, provider, scope_id, allocation_id, boot_id, observation, *,
                                     work_authority):
        """Use the connected process birth before K3 and the authenticated peer afterward."""
        socket = self.driver_socks.get(allocation_id)
        expected_boot = self._expected_boots.get(allocation_id)
        if expected_boot is None:
            return False
        if expected_boot != boot_id:
            raise DataflowError('FENCED', 'Local peer differs from its original staged Worker boot')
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


    def deliver_control_reply(self, allocation_id: str, reply: "ControlReply", *, deadline) -> None:
        from demiflow.execution.hosts.worker_bootstrap import send_message
        bounds = self._bounds_by_allocation[allocation_id]
        try:
            with _socket_deadline(self.driver_socks[allocation_id], deadline):
                send_message(self.driver_socks[allocation_id], _reply_frame(reply, bounds=bounds))
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            raise _WorkerConnectionLost('worker closed before receiving its original control reply') from exc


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
        self._lease_renewal = None
        self._services = services
        self._control_residency = getattr(services.journal_service, '_control_ingress', None)
        self._frame_admission = (None if self._control_residency is None
                                 else self._control_residency.frame_admission(self))
        self._checkpoint_captures = {}
        self._capture_confirmations = {}
        self._checkpoint_capture_sizes = {}
        self._checkpoint_capture_releases = {}
        self._last_checkpoint_bundle_release = frozenset()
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
        self._receive_buffers_retired = False
        self._grant = None
        self._original_grant = None
        self._physical_binding = None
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
        self._sent_activity_generation = 0
        self._activity_send_unknown = False
        self._work_binding = None
        self._work_dispatch = None
        self._work_whole_inputs = None
        self._work_inputs_hold = None
        self._last_released_work = None
        self._work_started = False
        self._pending_work_send = None
        self._dispatching_work = None
        self._transport_deadline = None
        self._transport_endpoint = None
        self._transport_readers = {}
        self._transport_close_receipt = None
        self._stop_pending = None
        self._stopping = False
        self._stopped_business = None
        self._late_k3 = set()

    @property
    def physical_binding(self):
        """Original admitted fact, also delivered unchanged before Worker loading."""
        return self._physical_binding

    @property
    def worker_identity(self) -> tuple[str, str]:
        return self._allocation_id, self._boot_id

    def _transport_rpc(self, command, *, deadline):
        raise NotImplementedError('the actual host control transport must acknowledge installation')

    @contextmanager
    def _transport_scope(self, deadline):
        original = self._transport_deadline
        self._transport_deadline = deadline if original is None else min(original, deadline)
        try:
            yield self._transport_deadline
        finally:
            self._transport_deadline = original

    def _operation_deadline(self):
        deadline = time.monotonic() + self._services.policy.control_timeout_ms / 1000
        if self._transport_deadline is not None:
            deadline = min(deadline, self._transport_deadline)
        return deadline

    def _send_k3(self, kind, payload, *, timeout_ms=None, progress=None):
        if getattr(self, '_stopping', False) and kind not in ('Drain', 'Quiesce', 'Cancel'):
            raise DataflowError('FENCED', 'A stopping Worker cannot resume activation')
        timeout_ms = min(self._services.policy.control_timeout_ms,
            timeout_ms if timeout_ms is not None else payload.get('deadline_ms', self._services.policy.control_timeout_ms))
        with self._transport_scope(_startup_deadline(timeout_ms)) as deadline:
            return self._send_k3_until(kind, payload, deadline=deadline, progress=progress)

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

    def retire_transport_readers(self, *, deadline_ms, readers=None, exited_only=False):
        from .transport_control import retire_readers
        return retire_readers(self, deadline_ms=deadline_ms, readers=readers, exited_only=exited_only)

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
        with self._transport_scope(deadline):
            self.flush_business()
            return self._transport_rpc(command, deadline=deadline)

    def peer_control_host(self, view):
        self.validate_execution_view(view)
        host_id = view.assignment.lease.host_id
        peer = next((p for p in self._services.peer_control_hosts if p.host_id == host_id), None)
        if peer is not None:
            if self._services.policy.provider == 'native_remote':
                if self._services.resources.provider.peer_control_host(host_id) != peer:
                    raise DataflowError('FENCED', 'Native peer control observation expired')
            elif self._services.policy.provider == 'ray_core':
                from .ray_connection import validate_ray_connection
                validate_ray_connection(self._services.action.context.worker_host.control)
                if host_id != 'ray-' + peer.host_birth:
                    raise DataflowError('FENCED', 'Ray peer control node changed')
            else:
                return None
        return peer

    def prepare_peer_control(self, *, deadline):
        from .transport_control import _command
        return _command(self, 'prepare_peer_control', deadline=deadline)[0]

    def bind_transport(self, producer, receiver, *, shared_allowed, routes=(), deadline_ms,
                       binding_schema=None, peer_control=None):
        """Install one observed pair and wait for actual acceptance.

        The actual current driver lanes travel in the existing v3 bind.
        Route fields retain their original partitioned/unpartitioned meaning.
        """
        from demiflow.execution.contracts.transport import endpoint_document
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.contracts.dataflow import thaw_json
        if self.worker_identity not in ((producer.allocation_id, producer.boot_id),
                (receiver.allocation_id, receiver.boot_id) if receiver is not None else (None, None)):
            raise DataflowError('FENCED', 'transport installation names another physical worker')
        body = {'producer': endpoint_document(producer),
                'receiver': endpoint_document(receiver) if receiver is not None else None,
                'shared_allowed': shared_allowed, 'routes': [thaw_json(route) for route in routes]}
        residency = self._control_residency
        if residency is None:
            raise DataflowError('FENCED', 'Transport binding requires the actual driver control owner')
        from .configuration import driver_control_raw_window
        policy = self._services.policy
        carrier = ('thread' if policy.provider == 'local' and policy.worker_mode == 'thread'
                   else 'wire' if policy.provider == 'ray_core' else 'socket')
        body.update(schema='demiflow.transport_binding.v3', control_limits={
            'control_bytes': residency.budget.capacities['control'],
            'ingress_bytes': residency.budget.capacities['ingress'],
            'raw_window_bytes': driver_control_raw_window(policy), 'carrier': carrier})
        if peer_control is not None:
            address, grant = peer_control
            from ..contracts.transport import SINGLE_ROUTE_BINDING
            compact = (policy.provider == 'local' and policy.worker_mode == 'process'
                       and address is not None and len(body['routes']) == 1
                       and producer.host_id == receiver.host_id and producer.process_key != receiver.process_key)
            body.update(schema=SINGLE_ROUTE_BINDING if compact else 'demiflow.transport_binding.v4',
                        peer_address=address, peer_grant=grant)
        operation = identity(['transport-bind-v1', self._assignment.attempt,
                              self._allocation_id, self._boot_id, body])
        self._transport_command({'kind': 'bind_transport', 'operation_id': operation, **body},
                                deadline_ms=deadline_ms)

    @property
    def logical_worker_identity(self):
        """Identify the exact logical work on this physical worker connection."""
        return self.worker_identity, self._work_binding

    def binding_snapshot(self):
        """Read original installed transport and actual work/start facts without IO.

        Dispatch pending or sent is not started. The partition comes only from
        the original dispatched work. Inconsistent concurrent change is fenced.
        """
        from ..contracts.transport import EndpointBindingSnapshot
        def current():
            return (self.worker_identity, self._transport_endpoint, self._work_binding,
                    self._work_dispatch, self._work_started)
        original = current()
        worker, installed, binding, dispatch, started = original
        if binding is None:
            if dispatch is not None or started:
                raise DataflowError('FENCED', 'Endpoint work is changing during observation')
            work = None
        else:
            if dispatch is None or (dispatch[0].work_id, dispatch[1]) != binding:
                raise DataflowError('FENCED', 'Endpoint binding has no original dispatched partition')
            work = (*binding, dispatch[0].partition_id)
        result = EndpointBindingSnapshot(worker, installed, work, started)
        if current() != original:
            raise DataflowError('FENCED', 'Endpoint changed during binding observation')
        return result

    def execution_view(self):
        """Return a frozen view valid only while this exact endpoint state remains."""
        from .endpoint_views import EndpointExecutionView
        if self._activity_send_unknown:
            raise DataflowError('UNKNOWN_EFFECT', 'Original activity send has no observed transport completion')
        original = (self._lease, self._assignment, self._activated, self._sent_activity_generation)
        result = EndpointExecutionView(self.binding_snapshot(), *original)
        if original != (self._lease, self._assignment, self._activated, self._sent_activity_generation):
            raise DataflowError('FENCED', 'Endpoint execution changed during observation')
        return result

    def validate_execution_view(self, view):
        """Reject a saved view after any original lease/binding/activation change."""
        from .endpoint_views import EndpointExecutionView
        if type(view) is not EndpointExecutionView or self.execution_view() != view:
            raise DataflowError('FENCED', 'Execution view no longer describes this original endpoint')

    def validate_event_identity(self, event):
        """Authenticate the original event, including work/start and capture rules."""
        self._check_event_identity(event)

    def reader_relations(self):
        """Read bounded immutable reader facts without returning control objects."""
        from .endpoint_views import EndpointReaderRelation
        if len(self._transport_readers) > self._services.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Original transport reader inventory exceeds its bound')
        try:
            def read():
                return tuple(EndpointReaderRelation(state['reader'], state['shared_allowed'], state['closed'])
                             for state in self._transport_readers.values())
            original = read()
            if original != read():
                raise DataflowError('FENCED', 'Original transport reader relation changed during observation')
            return original
        except RuntimeError as error:
            raise DataflowError('FENCED', 'Original transport readers changed during observation') from error

    def reader_relation(self, reader):
        """Return this exact observed reader's relation; absent is not a grant."""
        from ..contracts.transport import TransportEndpoint
        if type(reader) is not TransportEndpoint:
            raise DataflowError('INVALID_CONTRACT', 'Reader query requires the original TransportEndpoint')
        for relation in self.reader_relations():
            if relation.reader.identity == reader.identity:
                if relation.reader != reader:
                    raise DataflowError('FENCED', 'Reader query changed its original transport facts')
                return relation
        return None

    def renew_lease(self, renewed, *, deadline_ms) -> None:
        """Advance authority only after the original instance confirms application."""
        from .lease_renewal import renew
        return renew(self, renewed, deadline_ms=deadline_ms)

    def update_lease(self, lease) -> None:
        """Confirm local synchronization after renew_lease; never grant an expiry."""
        if lease != self._lease or self._lease_renewal is None or not self._lease_renewal['confirmed']:
            raise DataflowError('FENCED', 'Local renewal requires its original actual-application receipt')

    def wait_control(self, *, deadline_ms):
        """Wait within this remaining duration without reading or starting IO.

        The result is only a readiness hint. The original bounded poll owns
        decoding and admission; this method never installs a transport/pull.
        """
        deadline=_startup_deadline(deadline_ms)
        if (self._events or getattr(self, '_pending_control_bytes', None) is not None
                or getattr(getattr(self, '_reader', None), '_buffer', None)):
            return True
        sock=getattr(self,'_sock',None)
        if sock is not None and sock.fileno()>=0:
            import select
            return bool(select.select([sock],[],[],max(0,deadline-time.monotonic()))[0])
        pending=getattr(self,'_pending_pull',None)
        if pending is not None:
            from .ray_endpoints import require_ray_core
            ready,_=require_ray_core().wait([pending],timeout=max(0,deadline-time.monotonic()))
            return bool(ready)
        time.sleep(min(.01,max(0,deadline-time.monotonic())))
        return bool(self._events)

    def retire_receive_buffers(self, *, deadline_ms):
        """Drop only this endpoint's buffers after original physical cleanup.

        In-flight K3/work/pull ownership must already be settled. A killed local
        process cannot send a cooperative stop receipt; its independently
        confirmed physical exit still retires these local receive buffers.
        Events still queued here are discarded through 03's original public
        admission owner. Transferred events/holds stay with that owner; this
        endpoint never clears its maps or closes the shared receive budget.
        """
        deadline = _startup_deadline(deadline_ms)
        if self._receive_buffers_retired:
            return
        if any(getattr(self,name,None) is not None for name in
                ('_pending_k3_command','_pending_work_send','_pending_pull')):
            raise DataflowError('UNKNOWN_EFFECT','Original endpoint receive work remains in flight')
        observed=self._state.read_allocation(self._scope_id,self._allocation_id)
        if observed is None or observed.get('cleanup')!='CONFIRMED' or observed.get('boot_id') not in (None,self._boot_id):
            raise DataflowError('UNKNOWN_EFFECT','Receive retirement requires original physical exit confirmation')
        from .lease_renewal import retire
        retire(self, deadline=deadline)
        while self._events:
            event=self._events.popleft()
            if self._control_residency is not None:
                try:
                    self._control_residency.discard_event(event)
                except BaseException:
                    self._events.appendleft(event)
                    raise
        if hasattr(self,'_pending_control_bytes'):
            self._pending_control_bytes=None
        reader=getattr(self,'_control_reader',None)
        if reader is not None:
            reader._buffer.clear()
        if self._frame_admission is not None:
            self._frame_admission.drained(0)
        from .physical_binding import retire_binding
        retire_binding(self)
        from .capture_route import retire as retire_capture
        for capture_id in tuple(self._capture_confirmations):
            retire_capture(self, capture_id)
        self._retire_work_inputs()
        self._receive_buffers_retired=True

    def _build_launch(self, assignment: "WorkerAssignment", *, deadline) -> tuple[dict, dict, dict]:
        from demiflow.execution.contracts.dataflow import thaw_json
        from demiflow.execution.storage.lease import validate_reclamation_binding
        run = self._services.action.context
        lease = self._lease
        hosts = tuple(host for host in self._services.hosts if host.host_id == lease.host_id)
        if len(hosts) != 1:
            raise DataflowError('FENCED', 'Worker lease has no unique original host evidence')
        domains = hosts[0].source_domains
        store_domains = hosts[0].store_domains
        from demiflow.execution.contracts.recovery_contract import identifier
        for name, values in (('source', domains), ('store', store_domains)):
            if (type(values) is not tuple or len(values) > assignment.bounds.max_nodes
                    or any(type(value) is not str for value in values)
                    or values != tuple(sorted(set(values)))):
                raise DataflowError('INVALID_CONTRACT', 'Original host '+name+' domains are not canonical')
            for domain in values:
                identifier(domain)
        if self._services.store.store_id not in store_domains:
            raise DataflowError('FENCED', 'Original host has no proof for the launch artifact store')
        from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
        scope_id = runtime_scope_id(assignment.plan_id, assignment.attempt)
        _startup_remaining(deadline)
        raw = b"".join(self._services.store.read(lease.grant_ref,
                        max_bytes=assignment.bounds.max_control_bytes))
        _startup_remaining(deadline)
        grant = json.loads(raw)
        if (grant["scope_id"] != scope_id or grant["allocation_id"] != lease.allocation_id
                or grant["boot_id"] != lease.boot_id):
            raise DataflowError("FENCED", "worker grant differs from staged allocation")
        if ((grant.get('run_id'), grant.get('attempt'), grant.get('fence'), grant.get('controller_epoch'))
                != (assignment.run_id, assignment.attempt, assignment.fence, assignment.attempt)
                or (assignment.run_id, assignment.attempt, assignment.fence)
                != (run.ref.run_id, run.attempt, run.fence)):
            raise DataflowError('FENCED', 'Worker grant differs from the original run owner')
        if (grant.get("action_id"), grant.get("plan_id"), grant.get("plan_revision"),
                grant.get("stage_id"), grant.get("partition_ids")) != (
                assignment.action_id, assignment.plan_id, assignment.plan_revision,
                lease.stage_id, list(lease.partition_ids)):
            raise DataflowError("FENCED", "worker grant differs from its sealed service range")
        stages = tuple(stage for stage in assignment.stages if stage.stage_id == lease.stage_id)
        if (len(stages) != 1 or grant.get('physical_ref') != asdict(assignment.sealed.physical_ref)
                or 'composition_id' not in grant and grant.get('resource_profile') != stages[0].profile.to_dict()):
            raise DataflowError('FENCED', 'Worker grant differs from its sealed program root or resource profile')
        from .physical_binding import original_grant
        original_grant(self, assignment, grant, raw)
        # The v3 grant artifact also carries scheduling metadata; K3 consumes
        # its frozen nine-field authority projection, not those extra fields.
        grant = {key: grant[key] for key in ("grant_id", "run_id", "attempt", "fence",
                 "scope_id", "allocation_id", "boot_id", "controller_epoch", "expires_at_ms")}
        code_pin = assignment.sealed.code_pin_ref.digest
        manifest_ref = {"manifest_id": code_pin, "sha256": code_pin}
        def wire_ref(value, type_name, media_type):
            _startup_remaining(deadline)
            raw = encode_wire(value, type_name=type_name, bounds=assignment.bounds)
            # The driver's existing writer lease protects these immutable
            # carriers through worker startup. Historical state refs keep
            # their original journal roots; launch carriers can be collected
            # after physical worker cleanup like other unrooted metadata.
            _startup_remaining(deadline)
            ref = self._services.store.put(iter([raw]),
                max_bytes=assignment.bounds.max_control_bytes, media_type=media_type)
            _startup_remaining(deadline)
            return asdict(ref)
        launch_spec = {
            "directory": str(run.directory), "run_id": run.ref.run_id, "scope_id": scope_id,
            "allocation_id": lease.allocation_id, "boot_id": lease.boot_id,
            "controller_epoch": run.attempt, "capabilities": ["cpu-map", "stream"], "grant": grant,
            "artifact_digest_observed": code_pin,
            "dataflow_v3": {"entrypoint": "dataflow_worker_v3", "bounds": asdict(assignment.bounds),
                            "limits": dict(run.limits), "code_pin": code_pin,
                            "host_id": lease.host_id,
                            "source_domains": list(domains),
                            "store_domains": list(store_domains),
                            "cache": str(run.directory / "worker-cache"),
                            "store_root": str(self._services.store.root), "store_id": self._services.store.store_id,
                            "reclamation_binding": thaw_json(validate_reclamation_binding(
                                self._services.store.reclamation_binding, store_id=self._services.store.store_id)),
                            "assignment": {"ref": wire_ref(assignment, "WorkerAssignment",
                                "application/x-demiflow-worker-assignment-v3")}},
        }
        from .restore_binding import validate_physical_restore
        validate_physical_restore(assignment, recovery_image=getattr(self, '_recovery_image', None))
        # The assignment carrier already contains the authenticated read-only
        # index. Never publish a second recovery image/loading authority here.
        return launch_spec, grant, manifest_ref

    def prepare(self, assignment: "WorkerAssignment", *, deadline_ms, recovery_image=None) -> None:
        deadline = _startup_deadline(deadline_ms)
        if self._assignment is not None:
            if self._assignment != assignment or self._recovery_image != recovery_image:
                raise DataflowError("FENCED", "allocation assignment changed after staging")
            return
        self._recovery_image = recovery_image
        launch, grant, _ = self._build_launch(assignment, deadline=deadline)
        self._grant = grant
        self._scope_id = grant["scope_id"]
        _startup_remaining(deadline)
        self._connector.stage(self._allocation_id, launch)
        _startup_remaining(deadline)
        self._assignment = assignment

    def discard_prepared(self) -> None:
        """Release staged launch data before apply or after confirmed scope cleanup."""
        if self._activated and not self.closed():
            raise DataflowError('FENCED', 'Cannot discard an unretired worker')
        # The journal also rejects submitted but not yet activated workers.
        self._services.journal_service.discard_prepared_worker(self._lease)
        self._connector.abort(self._allocation_id)
        from .physical_binding import retire_binding
        retire_binding(self)

    def _check_event_identity(self, event):
        assignment = self._assignment
        if (assignment is None or event.run_id != assignment.run_id or event.attempt != assignment.attempt
                or event.fence != assignment.fence or event.allocation_id != self._allocation_id
                or event.boot_id != self._boot_id or event.plan_revision != assignment.plan_revision
                or event.scope_id != self._scope_id or event.controller_epoch != assignment.attempt):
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
                    and event.payload is not None):
                from ..contracts.chunk_control import CHUNK_EVENT_SCHEMA
                completion = previous[2]
                if event.schema == CHUNK_EVENT_SCHEMA:
                    expected = ({'completion_ref': None, 'completion_digest': completion}
                                if type(completion) is str else
                                {'completion_ref': asdict(completion), 'completion_digest': None})
                elif event.schema == 'demiflow.dataflow_event.v4' and type(completion) is ArtifactRef:
                    expected = {'completion_ref': asdict(completion)}
                else:
                    expected = None
                if event.payload == expected:
                    return  # An exact retry never binds or releases the next work.
            if event.work_id is None and event.kind in {'read_configuration', 'check_grant'}:
                return
            if event.work_id is None and event.kind == 'artifact' and event.payload is not None:
                from demiflow.execution.contracts.dataflow_kinds import PROGRAM_SCRATCH_CLEANUP_KINDS

                if event.payload.get('kind') in PROGRAM_SCRATCH_CLEANUP_KINDS:
                    return  # The original program scratch owner is checked by 15.
            if event.kind in {'request_share_return', 'execution_share_return', 'child_process_retired'} and event.work_id is not None:
                # The original authority checks the exact grant or observed child
                # exit proof, including between work assignments. Retirement
                # grants no admission to a new child or logical work.
                return
            if event.kind == 'ack' and event.work_id is not None and event.payload is not None:
                from demiflow.execution.contracts.transport import validate_transport_ack
                if event.payload.get('phase') in ('consumer', 'producer_released'):
                    validate_transport_ack(event.payload)
                    return  # 11 rechecks the exact original delivery owner.
            if (event.kind == 'artifact' and event.work_id is not None and event.payload is not None
                    and event.payload.get('checkpoint_id') is not None):
                from demiflow.execution.contracts.dataflow_codec import decode_artifact_command
                from demiflow.execution.contracts.dataflow import thaw_json
                decode_artifact_command(thaw_json(event.payload), work_wire=True)
                return  # 15 authenticates the original registered capture in its transaction.
            raise DataflowError("FENCED", "Worker event differs from the dispatched work")

    def assign_work(self, work, *, assignment_epoch, restore_ref=None, whole_inputs=None, wait_routes=False):
        """Send one authorized work through the original channel without waiting for startup."""
        from demiflow.execution.contracts.dataflow import PartitionWork

        assignment = self._assignment
        if not self._activated or self._cleanup_completed or self._closed_flag or self._stopping:
            raise DataflowError('FENCED', 'Work dispatch requires an active physical shell')
        if (type(work) is not PartitionWork or type(assignment_epoch) is not int
                or not 0 < assignment_epoch < 2**63
                or restore_ref is not None and type(restore_ref) is not ArtifactRef):
            raise DataflowError('INVALID_CONTRACT', 'Invalid authorized work dispatch')
        registration = None
        if whole_inputs is not None:
            from ..contracts.whole_registration import validate_whole_input_registration
            registration = validate_whole_input_registration(whole_inputs, assignment=assignment,
                work=work, assignment_epoch=assignment_epoch, bounds=assignment.bounds)
        elif work.chunk is None and work.input_refs:
            raise DataflowError('FENCED', 'Whole fixed inputs differ from the original sealed action without their pending registration')
        binding = (work.work_id, assignment_epoch)
        dispatch = (work, assignment_epoch, restore_ref)
        if self._work_binding == binding:
            if (self._work_dispatch != dispatch or self._work_whole_inputs != registration
                    or self._wait_routes != wait_routes):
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
        stage = next((s for s in assignment.stages if s.stage_id == work.stage_id), None)
        if (stage is None or work.partition_id not in stage.partitions
                or work.partition_id not in assignment.lease.partition_ids
                or not set(work.source_split_ids) <= {split.split_id for split in assignment.source_splits}):
            raise DataflowError('FENCED', 'Work dispatch exceeds the original physical assignment')
        if work.chunk is not None:
            from ..contracts.chunk_work import validate_chunk_work
            if assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
                raise DataflowError('FENCED', 'Chunk dispatch requires its explicit deployed domain')
            validate_chunk_work(work, action_id=assignment.action_id, plan_revision=assignment.plan_revision,
                stages=assignment.stages, splits=assignment.source_splits, policies=assignment.chunk_policies,
                bounds=assignment.bounds)
        else:
            from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
            if (work.work_id != compute_whole_work_id(assignment.action_id,
                    assignment.plan_revision, work.stage_id, work.partition_id)):
                raise DataflowError('FENCED', 'Whole work differs from the original sealed action')
        wire = encode_wire(work, type_name='PartitionWork', bounds=assignment.bounds).decode()
        if self._work_binding is None and registration is not None and self._control_residency is not None:
            from ..contracts.control_memory import owned_control_memory
            size = owned_control_memory(registration, maximum=assignment.bounds.max_control_bytes)
            held = self._control_residency.acquire(size, lane='control')
            if held is None:
                raise DataflowError('CAPACITY_PENDING', 'Whole registration awaits original control credit', retryable=True)
            self._work_inputs_hold = held
        self._work_binding = binding
        self._wait_routes = wait_routes
        self._work_dispatch = dispatch
        self._work_whole_inputs = registration
        command = {'kind': 'assign_work', 'work': wire, 'assignment_epoch': assignment_epoch,
            'restore_ref': asdict(restore_ref) if restore_ref is not None else None,
            'run_id': assignment.run_id, 'attempt': assignment.attempt, 'fence': assignment.fence,
            'allocation_id': self._allocation_id, 'boot_id': self._boot_id, 'scope_id': self._scope_id,
            'plan_revision': assignment.plan_revision, 'controller_epoch': assignment.attempt}
        if registration is not None:
            from ..contracts.dataflow import thaw_json
            command['whole_inputs'] = thaw_json(registration)
        if wait_routes:
            command['wait_routes'] = True
        self._dispatching_work = command
        try:
            self.send_business(command)
        finally:
            self._dispatching_work = None

    def request_work_frontier(self, work_id, assignment_epoch, request_id):
        """Send the original common-boundary request; poll returns the real event.

        Exact retries keep the same command and09's original pending request.
        Sending grants no frontier/stop authority and does not advance activity.
        """
        if (not self._activated or self._cleanup_completed or self._closed_flag or self._stopping
                or self._work_binding != (work_id, assignment_epoch)):
            raise DataflowError('FENCED', 'Frontier request differs from the original active work')
        if not self._work_started:
            raise DataflowError('CAPACITY_PENDING', 'Frontier waits for the original work_started', retryable=True)
        if self._lease.expires_at_ms <= self._services.clock_ms():
            raise DataflowError('FENCED', 'Physical worker lease has expired')
        from ..contracts.work_satisfaction import request_work_frontier
        from ..contracts.dataflow import thaw_json
        command = request_work_frontier(run_id=self._assignment.run_id,
            allocation_id=self._allocation_id, boot_id=self._boot_id, work_id=work_id,
            assignment_epoch=assignment_epoch, request_id=request_id, bounds=self._services.bounds)
        self.send_business(thaw_json(command))

    def _retire_work_inputs(self):
        held = self._work_inputs_hold
        if held is not None:
            held.release()
            self._work_inputs_hold = None
        self._work_whole_inputs = None

    def release_work(self, work_id, *, assignment_epoch, completion_ref):
        """Forget only the exact logical binding already released by the worker."""
        released = (work_id, assignment_epoch, completion_ref)
        if self._last_released_work == released:
            return
        if self._work_binding != released[:2] or self._work_dispatch is None:
            raise DataflowError('FENCED', 'Logical release differs from this endpoint work')
        from ..contracts.chunk_work import validate_chunk_work, validate_work_completion_identity
        work, _, _ = self._work_dispatch
        assignment = self._assignment
        policy = (validate_chunk_work(work, action_id=assignment.action_id, plan_revision=assignment.plan_revision,
            stages=assignment.stages, splits=assignment.source_splits, policies=assignment.chunk_policies,
            bounds=assignment.bounds)
            if work.chunk is not None else None)
        validate_work_completion_identity(completion_ref, chunk_policy=policy)
        self._last_released_work = released
        self._work_binding = None
        self._work_dispatch = None
        self._retire_work_inputs()
        self._work_started = False

    def _k3_envelope(self, kind: str, payload: dict) -> dict:
        from demiflow.execution.contracts.envelope import WORKER_PROTOCOL_VERSION
        run = self._services.action.context
        return {"protocol_version": dict(WORKER_PROTOCOL_VERSION), "kind": kind,
                "scope_id": self._scope_id, "run_id": run.ref.run_id, "operation_id": uuid.uuid4().hex,
                "controller_epoch": run.attempt, "authority_ref": self._grant["grant_id"],
                "allocation_id": self._allocation_id, "boot_id": self._boot_id, "payload": payload}

    def _activate_assignment(self, assignment, grant, manifest_ref, *, deadline):
        from demiflow.execution.contracts.worker import make_worker_control_assignment, bind_worker_payload
        from demiflow.execution.contracts.dataflow import thaw_json
        if self._physical_binding is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Business loading requires the original admitted physical binding')
        # The original DTO freezes nested Json. Rebinding physical admission
        # must pass those same declarations through the closed Json constructor.
        changes = {'physical_binding': self._physical_binding}
        if assignment.model_bindings is not None:
            changes['model_bindings'] = thaw_json(assignment.model_bindings)
        if assignment.chunk_policies is not None and assignment.schema not in (
                'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            changes['chunk_policies'] = thaw_json(assignment.chunk_policies)
        assignment = replace(assignment, **changes)
        def bound(kind, payload):
            return bind_worker_payload(kind, payload, assignment=assignment)
        control = make_worker_control_assignment(assignment, grant=self._original_grant or grant, manifest_ref=manifest_ref,
                                                 ready_deadline_ms=_startup_remaining(deadline))
        self._send_k3("VerifyArtifactAndCapabilities",
            bound("VerifyArtifactAndCapabilities", {"artifact_manifest_ref": manifest_ref, "required_capabilities": ["cpu-map", "stream"]}),
            timeout_ms=_startup_remaining(deadline))
        from .restore_binding import physical_restore_payload, verify_restore_receipt
        restored = self._send_k3("Restore", bound("Restore", physical_restore_payload(assignment)),
            timeout_ms=_startup_remaining(deadline))
        verify_restore_receipt(assignment, restored)
        self._send_k3("Activate", bound("Activate", {"grant_ref": grant["grant_id"], "controller_epoch": assignment.attempt,
            "operation_id": uuid.uuid4().hex}), timeout_ms=_startup_remaining(deadline))
        control['ready_deadline_ms'] = _startup_remaining(deadline)
        self._send_k3("Assign", {"assignment": control}, timeout_ms=_startup_remaining(deadline))
        _startup_remaining(deadline)
        observed = self._state.read_allocation(self._scope_id, self._allocation_id)
        self._provider.confirm_running_observation(self._scope_id, self._allocation_id,
                                                   self._boot_id, observed or {})
        _startup_remaining(deadline)
        # This is the exact admitted assignment sent to the Worker. Expose
        # it to03/07 only after the actual activation/observation succeeds.
        self._assignment = assignment
        self._activated = True

    def _running_allocation(self, assignment):
        binding = self._state.read_allocation_identity(self._scope_id, self._allocation_id)
        observed = None if binding is None else binding['observation']
        birth_matches = observed is not None and observed.get('boot_id') == self._boot_id
        if observed is not None and observed.get('boot_id') is None:
            from demiflow.resources.local import LocalResourceProvider
            # Local's physical provider reports its real process birth before
            # the inherited K3 socket authenticates the Worker boot. It never
            # fabricates a Worker boot in the physical observation.
            birth_matches = (type(self._provider) is LocalResourceProvider
                and type(self._connector) is DataflowLocalConnector
                and self._connector.verifies_running_observation(self._provider, self._scope_id,
                    self._allocation_id, self._boot_id, observed, work_authority=False))
        if (observed is None or observed.get('phase') != 'RUNNING'
                or observed.get('observation') != 'FRESH'
                or not birth_matches
                or observed.get('allocation_id') != self._allocation_id):
            raise DataflowError('FENCED', 'Worker lacks its original running allocation')
        stage = next((stage for stage in assignment.stages if stage.stage_id == self._lease.stage_id), None)
        effective = observed.get('effective_resources')
        if stage is None or effective is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Worker lacks its original stage or actual resource mapping')
        selected = (getattr(self, '_original_grant', None) or {}).get('composition_id')
        if selected is None:
            if any(effective.get(key, 0) < stage.profile.requests[key] for key in ('cpu_millis','memory_bytes')):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Worker allocation is smaller than its sealed resource profile')
            if (effective['memory_bytes'] < stage.resident_bytes
                    or effective.get('scratch_bytes', 0) < stage.profile.requests.get('scratch_bytes', 0)):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Worker allocation lacks its sealed instance and work windows')
        original = self._state.read_allocation_request(self._scope_id, self._allocation_id)
        physical = assignment.sealed.physical_ref
        expected_root = {'digest': physical.digest, 'location': 'store://' + physical.store_id + '/' + physical.key}
        request = None if original is None else original.get('request')
        profile = (getattr(self, '_original_grant', None) or {}).get('resource_profile', stage.profile.to_dict())
        if (original is None or original['spec_hash'] != binding['spec_hash'] or type(request) is not dict
                or request.get('allocation_id') != self._allocation_id
                or request.get('profile') != profile
                or request.get('launch', {}).get('artifact_refs', {}).get('physical') != expected_root):
            raise DataflowError('FENCED', 'Worker allocation request differs from its sealed program or profile')
        if original.get('effective') != effective:
            raise DataflowError('FENCED', 'Worker observation changed its originally admitted resource mapping')
        from .physical_binding import bind_observation
        bind_observation(self, assignment, binding, profile)
        return binding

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
        self._send_observed_frames(pending, batch=True)

    def _send_observed_frames(self, frames, *, batch):
        """Publish only an actually submitted activity generation in passive views."""
        prior_unknown = self._activity_send_unknown
        changes_activity = any(command.get('kind') == 'assign_work' or 'activity_generation' in command
                               for command, _ in frames)
        if changes_activity:
            self._activity_send_unknown = True
        self._send_business_frames(frames, batch=batch)
        published = False
        for command, _ in frames:
            if command.get('kind') == 'assign_work':
                self._sent_activity_generation = self._activity_generation
                published = True
            elif 'activity_generation' in command:
                self._sent_activity_generation = command['activity_generation']
                published = True
        self._activity_send_unknown = prior_unknown and not published

    def input_dispatch_ready(self, command):
        """Project the original capture-install gate without IO or admission.

        A false result leaves the exact offer in 11's original delivery ledger;
        03 retries its registered gap after the actual installation receipt.
        Other work/start/identity checks remain at the original send boundary.
        """
        kind = command.get('kind')
        if kind == 'data':
            binding = getattr(self, '_work_binding', None)
            for key, capture in getattr(self, '_checkpoint_captures', {}).items():
                # Selected material must be installed before its delivery.
                # A business capture fixes its actual safe point on 09's
                # original lock; ordinary traffic before that point remains
                # in its processed/pending frontier and must keep progressing.
                if (capture.role != 'material_only'
                        or (capture.work_id, capture.assignment_epoch) != binding
                        or self._capture_confirmations[key]['installed']):
                    continue
                gap = capture.gap_binding
                if (all(command.get(name) == gap[name] for name in
                        ('edge_id', 'producer_partition', 'target_partition', 'route_epoch'))
                        and any(block['delivery_id'] == command.get('delivery_id')
                                for block in gap['start_range']['blocks'])):
                    return False
        return True

    def _activity_command(self, command):
        # ACK/receipt/lease traffic must continue during capture installation.
        kind = command.get('kind')
        if not self.input_dispatch_ready(command):
            raise DataflowError('CAPACITY_PENDING', 'Input waits for its original capture installation', retryable=True)
        if getattr(self, '_stopping', False) and kind in (
                'assign_work', 'data', 'finite_input', 'edge_eoi', 'input_drained',
                'close_output', 'satisfy', 'pause', 'park', 'resume', 'park_policy', 'terminal_satisfied'):
            raise DataflowError('FENCED', 'Worker has stopped accepting business input')
        binding = getattr(self, '_work_binding', None)
        if kind == 'assign_work':
            if command != self._dispatching_work or self._dispatching_work is None:
                raise DataflowError('FENCED', 'Work dispatch must use the original pending assignment')
            if getattr(self, '_work_activity_binding', None) != binding:
                generation = self._activity_generation + 1
                if generation >= 2**63:
                    raise DataflowError('BUDGET_EXCEEDED', 'worker activity generation exhausted')
                self._activity_generation = generation
                self._work_activity_binding = binding
            return command
        if kind == 'activate_routes':
            if (command.get('work_id'), command.get('assignment_epoch')) != binding or not self._wait_routes:
                raise DataflowError('FENCED', 'Route activation changed its original work')
            return command
        if kind in ('ack', 'receipt', 'work_completion_accepted', 'parked_delivery_custody', 'operator_delivery_custody'):
            work_id, epoch = command.get('work_id'), command.get('assignment_epoch')
            if (type(work_id) is not str or len(work_id) != 64
                    or any(char not in '0123456789abcdef' for char in work_id)
                    or type(epoch) is not int or not 0 < epoch < 2**63):
                raise DataflowError('FENCED', 'Work cleanup command requires its original logical owner')
            if kind in ('work_completion_accepted', 'parked_delivery_custody', 'operator_delivery_custody'):
                if (work_id, epoch) != binding:
                    raise DataflowError('FENCED', 'Completion control differs from the current work')
            elif kind == 'receipt':
                capture = self._checkpoint_captures.get(command.get('capture_id'))
                original = (capture is not None and capture.cut_id == command.get('cut_id')
                            and (capture.work_id, capture.assignment_epoch) == (work_id, epoch))
                if not original:
                    raise DataflowError('FENCED', 'Receipt differs from the original worker cut')
            return command
        if kind not in ('data', 'finite_input', 'edge_eoi', 'input_drained',
                'close_output', 'satisfy', 'pause', 'park', 'resume', 'park_policy', 'terminal_satisfied'):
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

    def preflight_receipt(self, command):
        """Admit the exact existing receipt frame without sending or mutating it."""
        from demiflow.execution.hosts.worker_bootstrap import _MAX_CONTROL_BYTES
        from demiflow.execution.contracts.recovery_contract import document
        from demiflow.execution.contracts.transport import validate_transport_business_command
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_receipt, decode_restored_output_holds,
        )
        if command.get('kind') != 'receipt':
            raise DataflowError('INVALID_CONTRACT', 'Receipt preflight accepts only an original receipt')
        command = self._activity_command(command)  # Receipt validation has no activity side effect.
        bounds = self._services.bounds
        validate_transport_business_command(command, bounds=bounds)
        if 'capture_id' in command:
            decode_checkpoint_receipt(command, bounds=bounds)
        elif 'restored_output_holds' in command:
            decode_restored_output_holds(command['restored_output_holds'], bounds=bounds)
        return document({'type': 'dataflow_command', 'command': command},
                        min(_MAX_CONTROL_BYTES, bounds.max_control_bytes))

    def send_business(self, command):
        from demiflow.execution.hosts.worker_bootstrap import _MAX_CONTROL_BYTES, _CONTROL_BATCH_EVENTS
        from demiflow.execution.contracts.recovery_contract import document
        if command.get('kind') == 'assign_work':
            self.flush_business()
        command = self._activity_command(command)
        from demiflow.execution.contracts.transport import validate_transport_business_command
        validate_transport_business_command(command, bounds=self._services.bounds)
        raw = (self.preflight_receipt(command) if command.get('kind') == 'receipt'
               else document({"type": "dataflow_command", "command": command}))
        if getattr(self, '_business_batch', None) is None:
            self._activity_generation = command.get('activity_generation', getattr(self, '_activity_generation', 0))
            self._send_observed_frames(((command, raw),), batch=False)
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

    def _event_from_control_frame(self, frame):
        event = _event_from_dict(frame['event'], bounds=self._services.bounds)
        self._check_event_identity(event)
        if getattr(self, '_control_residency', None) is not None:
            self._control_residency.event_from_frame(frame, event)
        return event

    def _finish_control_frame(self, frame):
        if getattr(self, '_control_residency', None) is not None:
            self._control_residency.finish_frame(frame)

    def _consume_control_failure(self, frame):
        """Consume an authenticated terminal reply before propagating its error.

        Callers establish the original command/transport identity first. Bad
        failure data keeps the frame, just like an unconfirmed response.
        """
        from demiflow.execution.contracts.dataflow_failures import restore_failure
        if type(frame) is not dict or set(frame) - {
                'response_to', 'error', 'final_transport_acks', 'final_progress'}:
            raise DataflowError('INVALID_CONTRACT', 'Control failure has unexpected fields')
        failure = restore_failure(frame['error'])
        self._finish_control_frame(frame)
        return failure

    def take_received_events(self, *, max_events):
        """Transfer only already received events; never read a pending K3 reply."""
        return tuple(self._events.popleft() for _ in range(min(max_events, len(self._events))))

    def poll_received(self, *, max_events, deadline_ms):
        """Continue only original received events, without another host read."""
        return self.take_received_events(max_events=max_events)

    def _consume_host_confirmation(self, event):
        if event.kind not in ('checkpoint_capture_installed', 'checkpoint_gap_adopted'):
            return False
        self._check_event_identity(event)
        if getattr(self, '_control_residency', None) is not None:
            self._control_residency.discard_event(event)
        return True

    def _early_event(self, event):
        self._check_event_identity(event)
        if self._consume_host_confirmation(event):
            return
        from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
        from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS
        # Activation/capture can receive any ordinary driver observation,
        # including frontier and local-Limit reports. Only the journal's
        # declared command kinds may enter its RPC queue.
        if event.kind in EXECUTION_SHARE_EVENTS or event.kind not in JOURNAL_EVENT_KINDS:
            if len(self._events) >= self._services.bounds.max_pending_events:
                raise DataflowError("BUDGET_EXCEEDED", "activation event queue exceeds bound")
            self._events.append(event)
        else:
            control = self._services.journal_service
            if control.control_account_bound():
                if not control.submit(event):
                    if len(self._events) >= self._services.bounds.max_pending_events:
                        raise DataflowError('BUDGET_EXCEEDED', 'activation event queue exceeds bound')
                    self._events.append(event)
            else:
                self.deliver_reply(control.dispatch_reply(event))
                control.acknowledge_inline_reply(event)

    def _accept_final_observations(self, result):
        from demiflow.execution.contracts.recovery_contract import document
        transport = result.get('final_transport_acks', [])
        progress = result.get('final_progress', [])
        document([progress, transport], self._services.bounds.max_control_bytes)
        if (type(transport) is not list or type(progress) is not list
                or len(transport) + len(progress) > self._services.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Final transport receipts exceed their original window')
        observations = progress + transport
        residency = getattr(self, '_control_residency', None)
        if observations and residency is not None:
            residency.prepare_frame_events(result, observations)
        from demiflow.execution.contracts.transport import validate_transport_ack
        for index, item in enumerate(observations):
            event = _event_from_dict(item, bounds=self._services.bounds)
            if event.kind != ('progress' if index < len(progress) else 'ack'):
                raise DataflowError('INVALID_CONTRACT', 'Final transport receipts must be original acknowledgements')
            if event.kind == 'ack':
                validate_transport_ack(event.payload)
            if residency is not None:
                residency.event_from_shared_frame(result, event)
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


    def request_capture(self, command) -> None:
        """Send only a registered immutable capture on this original connection."""
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_capture_command, validate_checkpoint_capture_owner)
        from demiflow.execution.contracts.recovery_contract import document
        value = decode_checkpoint_capture_command(command, bounds=self._services.bounds)
        if not self._activated or self._closed_flag or self._cleanup_completed:
            raise DataflowError('FENCED', 'Capture requires its active original physical Worker')
        work = None
        if value.cut is not None:
            work = value.cut.work_specs[value.work_id]
        elif value.capture_id in self._capture_confirmations:
            work = self._capture_confirmations[value.capture_id]['work']
        elif self._work_dispatch is not None and self._work_binding == (value.work_id, value.assignment_epoch):
            work = self._work_dispatch[0]
        else:
            for original in self._checkpoint_captures.values():
                if (original.cut is not None and original.cut_id == value.cut_id
                        and (original.work_id, original.assignment_epoch) == (value.work_id, value.assignment_epoch)):
                    work = original.cut.work_specs[value.work_id]
                    break
        if work is None:
            raise DataflowError('FENCED', 'Material capture has no original retained work identity')
        validate_checkpoint_capture_owner(value, assignment=self._assignment,
            work=work, assignment_epoch=value.assignment_epoch)
        old = self._checkpoint_captures.get(value.capture_id)
        if old is not None:
            if old != value:
                raise DataflowError('FENCED', 'Capture retry changed its original command or deadline')
        else:
            current = self._work_started and self._work_binding == (value.work_id, value.assignment_epoch)
            previous = value.role == 'material_only' and any(
                (item.cut_id, item.work_id, item.assignment_epoch) ==
                (value.cut_id, value.work_id, value.assignment_epoch)
                for item in self._checkpoint_captures.values())
            from ..contracts.chunk_checkpoint import CUT_SCHEMA
            from ..contracts.dataflow import WorkCompletion
            from ..contracts.chunk_boundary import completed_identity
            completed = None if value.cut is None else value.cut.handoff_completions.get(value.work_id)
            historical = False
            if value.cut is not None and value.cut.schema == CUT_SCHEMA and type(completed) is WorkCompletion:
                digest = completed_identity(value.cut.work_specs[value.work_id], completed, bounds=self._services.bounds)
                last = self._last_released_work
                historical = (last is not None and last[1] >= value.assignment_epoch and
                    (last[1] != value.assignment_epoch or last == (value.work_id, value.assignment_epoch, digest)))
            if not current and not previous and not historical:
                raise DataflowError('FENCED', 'Capture has neither current work nor its original retained handle')
            if len(self._checkpoint_captures) >= self._services.bounds.max_pending_events:
                raise DataflowError('CAPACITY_PENDING', 'Original capture routing window is full', retryable=True)
            # CutRequest and endpoint facts are retained as original values;
            # no second durable identity or authorization is created here.
            from ..contracts.checkpoint_control import checkpoint_bundle_members
            members = checkpoint_bundle_members(value, bounds=self._services.bounds)
            size = 4096 + 8 * len(document(command, self._services.bounds.max_control_bytes)) + 128 * len(members)
            if sum(self._checkpoint_capture_sizes.values()) + size > self._services.bounds.max_control_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Capture routes exceed original control metadata allowance', retryable=True)
            self._checkpoint_captures[value.capture_id] = value
            self._checkpoint_capture_sizes[value.capture_id] = size
            self._checkpoint_capture_releases[value.capture_id] = set()
            self._capture_confirmations[value.capture_id] = dict(installed=False,
                deadline=_startup_deadline(value.deadline_ms), adoptions={}, work=work)
        state = self._capture_confirmations[value.capture_id]
        if state['installed'] or state.get('completed'):
            return
        _startup_remaining(state['deadline'])
        self.send_business(command)
        self.flush_business()
        from .capture_route import await_installed
        await_installed(self, value.capture_id)

    def adopt_checkpoint_gap(self, command, *, deadline_ms):
        """Return the original authenticated adoption event; exact retries replay it."""
        from .capture_route import adopt
        return adopt(self, command, deadline_ms=deadline_ms)

    def send_checkpoint_frontier(self, command) -> None:
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_frontier_command
        from demiflow.execution.contracts.dataflow import thaw_json
        value = decode_checkpoint_frontier_command(command, bounds=self._services.bounds)
        capture = self._checkpoint_captures.get(value['capture_id'])
        if (capture is None or (capture.cut_id, capture.work_id, capture.assignment_epoch) !=
                (value['cut_id'], value['work_id'], value['assignment_epoch'])):
            raise DataflowError('FENCED', 'Frontier has no original registered receiver capture')
        state = self._capture_confirmations[capture.capture_id]
        if not state['installed'] or any(not item['confirmed'] for item in state['adoptions'].values()):
            raise DataflowError('CAPACITY_PENDING', 'Original capture installation or gap adoption remains unconfirmed', retryable=True)
        self.send_business(thaw_json(value))
        self.flush_business()

    def _check_capture_event(self, event):
        from .capture_route import observe
        if observe(self, event):
            return
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_captured, decode_checkpoint_saved,
            decode_checkpoint_gap_saved, decode_checkpoint_released, decode_checkpoint_completed)
        decoders = {'checkpoint_captured': decode_checkpoint_captured, 'checkpoint_saved': decode_checkpoint_saved,
                    'checkpoint_gap_saved': decode_checkpoint_gap_saved, 'checkpoint_released': decode_checkpoint_released,
                    'checkpoint_completed': decode_checkpoint_completed}
        decoded = decoders[event.kind](event, bounds=self._services.bounds)
        payload = event.payload
        identity = (payload['cut_id'], payload['capture_id'], event.work_id, event.assignment_epoch)
        if event.kind == 'checkpoint_released' and (identity == self._last_checkpoint_release
                or identity in self._last_checkpoint_bundle_release):
            return
        if event.kind == 'checkpoint_completed' and (identity, decoded) == self._last_completed_capture:
            return
        capture = self._checkpoint_captures.get(payload['capture_id'])
        from ..contracts.checkpoint_control import checkpoint_bundle_members
        members = {} if capture is None else checkpoint_bundle_members(capture, bounds=self._services.bounds)
        if (capture is None or (capture.cut_id, capture.capture_id) != identity[:2]
                or members.get(event.work_id) != event.assignment_epoch):
            raise DataflowError('FENCED', 'Checkpoint observation has no original capture route')
        if (event.kind in {'checkpoint_captured', 'checkpoint_saved', 'checkpoint_completed'} and capture.role != 'business'
                or event.kind == 'checkpoint_gap_saved' and capture.role != 'material_only'):
            raise DataflowError('FENCED', 'Checkpoint event exceeds its registered capture role')
        if event.kind == 'checkpoint_completed':
            # The typed original completion is validated above. Preserve the
            # event for03 adoption; it resolves this request without inventing
            # a newly installed capture or a gap-saver authority.
            self._capture_confirmations[capture.capture_id]['completed'] = True

    def acknowledge_checkpoint_release(self, event) -> None:
        """Retire routing only after the original Worker reports actual release."""
        if event.kind != 'checkpoint_released':
            raise DataflowError('INVALID_CONTRACT', 'Capture retirement needs its original released event')
        self._check_event_identity(event)
        payload = event.payload
        identity = (payload['cut_id'], payload['capture_id'], event.work_id, event.assignment_epoch)
        if identity in self._last_checkpoint_bundle_release:
            return
        self._last_checkpoint_release = identity
        capture = self._checkpoint_captures[payload['capture_id']]
        from ..contracts.checkpoint_control import checkpoint_bundle_members
        expected = checkpoint_bundle_members(capture, bounds=self._services.bounds)
        released = self._checkpoint_capture_releases[payload['capture_id']]
        released.add(event.work_id)
        if released != expected.keys():
            return  # Actual other member holders have not reported exit.
        self._last_checkpoint_bundle_release = frozenset((payload['cut_id'], payload['capture_id'], key, epoch)
                                                        for key, epoch in expected.items())
        self._checkpoint_captures.pop(payload['capture_id'], None)
        self._checkpoint_capture_sizes.pop(payload['capture_id'], None)
        self._checkpoint_capture_releases.pop(payload['capture_id'], None)
        from .capture_route import retire
        retire(self, payload['capture_id'])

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
        self._checkpoint_capture_releases.pop(payload['capture_id'], None)
        from .capture_route import retire
        retire(self, payload['capture_id'])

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

    def deliver_pending_journal_replies(self):
        # Normal pump may have submitted a paid response just before stopping.
        # Its async reply still belongs to the same original service queue.
        # K3 cleanup consumes only this endpoint's boot; other workers keep
        # their original replies and readiness notification in place.
        control = self._services.journal_service
        if control.control_account_bound():
            from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS
            from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
            # Reuse the original retained endpoint queue. Do not consume K3
            # replies or business events, and allow returns behind a full lane.
            for _ in range(len(self._events)):
                event = self._events.popleft()
                if (event.kind in EXECUTION_SHARE_EVENTS or event.kind not in JOURNAL_EVENT_KINDS
                        or not control.submit(event)):
                    self._events.append(event)
        for completed in control.poll_worker_replies(
                max_replies=self._services.bounds.max_pending_events,
                allocation_id=self._allocation_id, boot_id=self._boot_id):
            self.deliver_reply(completed.reply)
            control.acknowledge_reply(completed)

    def begin_stop(self, *, reason: str, cancel: bool, deadline: float) -> None:
        """Submit one original stop without waiting for its cleanup receipt."""
        import math
        if (type(deadline) not in (int, float) or not math.isfinite(deadline)
                or type(cancel) is not bool or type(reason) is not str or not reason
                or len(reason.encode()) > 4096):
            raise DataflowError('INVALID_CONTRACT', 'Invalid original Worker stop request')
        pending = self._stop_pending
        if (pending is not None and pending.get('observations_accepted')
                and pending.get('result') is None and pending.get('future') is None):
            from ..contracts.control_errors import is_physical_cleanup_pending
            if is_physical_cleanup_pending(pending.get('failure')):
                # The original response/frame was consumed. Its known busy
                # owner may now have drained; retry close on the same shell.
                # In-flight responses and unknown effects keep their owner.
                self._stop_pending = None
        if self._cleanup_completed or self._stop_pending is not None:
            return
        _startup_remaining(deadline)
        self._stopping = True
        # These frames were never sent. Keep their original ownership until
        # cleanup settles, and leave the channel available for original ACKs.
        if self._business_batch:
            self._stopped_business, self._business_batch = self._business_batch, None
            self._business_bytes = 0
        if self._grant is None:
            return  # No accepted control authority; provider still proves exit.
        kind = 'Cancel' if cancel or not self._activated else 'Drain'
        payload = {'reason': reason, 'deadline_ms': _startup_remaining(deadline)}
        if kind == 'Cancel':
            payload['operation_id'] = uuid.uuid4().hex
        with self._transport_scope(deadline):
            self._begin_stop_until(kind, payload, deadline=deadline)

    def finish_stop(self, *, deadline: float, progress=None) -> None:
        if self._stop_pending is None or self._cleanup_completed or self._receive_buffers_retired:
            return
        with self._transport_scope(deadline):
            self._finish_stop_until(self._stop_pending, deadline=deadline, progress=progress)

    def _finish_stop_result(self, pending):
        if pending.get('failure') is not None:
            raise pending['failure']
        result = pending['result']
        if not pending.get('observations_accepted'):
            self._accept_final_observations(result)
            pending['observations_accepted'] = True
        if 'error' in result:
            from demiflow.execution.contracts.dataflow_failures import restore_failure
            pending['failure'] = restore_failure(result['error'])
            self._finish_control_frame(result)
            pending['result'] = pending['future'] = None
            raise pending['failure']
        self._record_transport_close(result.get('receipt'))
        self._cleanup_completed = True
        self._stopped_business = None
        self._finish_control_frame(result)
        pending['result'] = pending['future'] = None

    def drain(self, *, deadline_ms: int, progress=None) -> None:
        deadline = _startup_deadline(deadline_ms)
        self.begin_stop(reason='execution_close', cancel=False, deadline=deadline)
        self.finish_stop(deadline=deadline, progress=progress)

    def cancel(self, reason: str, *, deadline_ms: int, progress=None) -> None:
        deadline = _startup_deadline(deadline_ms)
        self.begin_stop(reason=reason, cancel=True, deadline=deadline)
        self.finish_stop(deadline=deadline, progress=progress)

    def transport_cleanup_confirmed(self) -> bool:
        """Whether the original K3 receipt confirms transport cleanup.

        This permits omitting a redundant notice to the closed transport. It
        does not acknowledge consumption or prove physical allocation release.
        """
        return self._cleanup_completed and self._transport_close_receipt is not None

    def closed(self) -> bool:
        if self._scope_id is None:
            return self._closed_flag
        token = None
        while True:
            snapshot = self._manager.get(self._scope_id, token)
            for allocation in snapshot['allocations']:
                if allocation['allocation_id'] == self._allocation_id:
                    return allocation.get('cleanup') == 'CONFIRMED'
            token = snapshot['next_page_token']
            if token is None:
                # Neither an absent row nor a transport close proves exit.
                return False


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

    def _open_process_control(self, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader

        self._sock = self._connector.driver_socks[self._allocation_id]
        _startup_remaining(deadline)
        # Startup reads/writes take the remaining deadline themselves. Retain
        # the original frame timeout for subsequent business and cleanup.
        timeout = self._services.policy.control_timeout_ms / 1000
        self._sock.settimeout(timeout)
        self._control_reader = ControlFrameReader(self._sock, timeout_s=timeout)

    def _send_business_frames(self, frames, *, batch):
        from demiflow.execution.hosts.worker_bootstrap import _send_encoded_messages

        try:
            with _socket_deadline(self._sock, self._operation_deadline()):
                _send_encoded_messages(self._sock, (raw for _, raw in frames))
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            raise _WorkerConnectionLost('worker business connection closed before confirmation') from exc

    def _transport_rpc(self, command, *, deadline):
        self._write_process_control({'type': 'dataflow_command', 'command': command}, deadline=deadline)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError('UNKNOWN_EFFECT', 'transport installation reply was not confirmed')
            self.deliver_pending_journal_replies()
            messages = self._read_control(max_messages=self._services.bounds.max_pending_events,
                                           deadline=deadline)
            if messages is None:
                raise _WorkerConnectionLost('worker closed before transport acknowledgement')
            response = None
            for message in messages:
                if message.get('response_to') == command['operation_id']:
                    if response is not None:
                        raise DataflowError('INVALID_CONTRACT', 'duplicate transport response in one frame batch')
                    response = message
                elif message.get('type') == 'worker_event':
                    self._early_event(self._event_from_control_frame(message))
                elif self._capture_stop_reply(message):
                    continue
                elif message.get('kind') in ('Register', 'Ready', 'Heartbeat'):
                    self._model.handle(message, now_ms=int(time.time() * 1000))
                    self._finish_control_frame(message)
                elif message.get('response_to') is not None:
                    raise DataflowError('FENCED', 'transport reply belongs to another original command')
            if response is not None:
                if 'error' in response:
                    raise self._consume_control_failure(response)
                field = 'transport_bound' if command['kind'] == 'bind_transport' else 'transport_probe'
                if set(response) != {'response_to', field}:
                    raise DataflowError('INVALID_CONTRACT', 'transport acknowledgement has unexpected fields')
                if field == 'transport_bound' and response[field] is not True:
                    raise DataflowError('UNKNOWN_EFFECT', 'transport binding was not installed')
                self._finish_control_frame(response)
                return response[field]
            if not messages:
                self._wait_for_process_control(remaining)

    def activate(self, assignment: "WorkerAssignment", *, deadline_ms) -> None:
        deadline = _startup_deadline(deadline_ms)
        if self._assignment != assignment:
            raise DataflowError("FENCED", "worker assignment was not staged before allocation")
        self._running_allocation(assignment)
        _, grant, manifest_ref = self._build_launch(assignment, deadline=deadline)
        self._open_process_control(deadline=deadline)
        run = self._services.action.context
        self._model = WorkerProtocolModel(
            scope_id=self._scope_id, run_id=run.ref.run_id, allocation_id=self._allocation_id,
            boot_id=self._boot_id, controller_epoch=run.attempt, grant=grant, plan_revision=0,
            capabilities=["cpu-map", "stream"])
        register = self._receive_registration(deadline=deadline)
        self._model.handle(register, now_ms=int(time.time() * 1000))
        self._finish_control_frame(register)
        self._activate_assignment(assignment, grant, manifest_ref, deadline=deadline)
        _startup_remaining(deadline)
        confirm = getattr(self._connector, 'confirm_worker_birth', None)
        if confirm is not None:
            observation = self._services.resources.state.read_allocation(self._scope_id, self._allocation_id)
            confirm(self._provider, self._scope_id, self._allocation_id, self._boot_id, observation or {})
            # K3 is complete. Missing local authority cannot become ready
            # by waiting for an idle slot on the same connection.
            if not self._connector.verifies_running_observation(
                    self._provider, self._scope_id, self._allocation_id, self._boot_id,
                    observation or {}, work_authority=True):
                raise DataflowError('FENCED', 'Worker has no current running physical allocation for this connection')
        _startup_remaining(deadline)

    def _receive_registration(self, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import recv_message
        context = {"allocation_id": self._allocation_id, "boot_id": self._boot_id}

        def lost_registration():
            process = getattr(self._provider, '_spawned', {}).get(self._allocation_id)
            if process is not None:
                # Preserve observed exit evidence only. EOF may precede process
                # exit; it must not manufacture a signal or automatically retry.
                context['worker_exit_code'] = process.poll()
            return _WorkerConnectionLost("local worker connection closed before registration",
                                 context=context)

        try:
            if self._frame_admission is None:
                register = recv_message(self._sock, deadline=deadline)
            else:
                register = None
                while time.monotonic() < deadline:
                    frames = self._read_control(max_messages=1, deadline=deadline)
                    if frames is None:
                        break
                    if frames:
                        register = frames[0]
                        break
                    self._wait_for_process_control(deadline - time.monotonic())
        except (ConnectionResetError, ConnectionAbortedError) as exc:
            raise lost_registration() from exc
        except TimeoutError as exc:
            raise DataflowError("DEADLINE_EXCEEDED", "local worker registration deadline elapsed",
                                context=context) from exc
        _startup_remaining(deadline)
        if register is None:
            raise lost_registration()
        if not isinstance(register, dict) or register.get("kind") != "Register":
            raise DataflowError("INTERNAL_PROTOCOL", "local worker sent an invalid registration frame",
                                context=context)
        return register

    def _read_control(self, *, max_messages, deadline, polling=False):
        try:
            return self._control_reader.read_ready(max_messages=max_messages,
                admission=self._frame_admission)
        except (ConnectionResetError, ConnectionAbortedError) as exc:
            # A killed worker can terminate with a reset instead of EOF. Neither
            # proves whether its last operation completed; retain original
            # journal/ACK authority and never retry the unconfirmed command.
            # Framing, JSON, budget and timeout errors remain their own errors.
            raise _WorkerConnectionLost("worker control connection terminated before confirmation") from exc

    def _write_process_control(self, message, *, deadline):
        from demiflow.execution.hosts.worker_bootstrap import send_message
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'worker control send deadline expired')
        original = self._sock.gettimeout()
        self._sock.settimeout(remaining if original is None else min(remaining, original))
        try:
            send_message(self._sock, message)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as exc:
            raise _WorkerConnectionLost('worker control connection closed while sending') from exc
        finally:
            self._sock.settimeout(original)

    def _wait_for_process_control(self, remaining):
        import select

        select.select([self._sock], [], [], min(.05, remaining))

    def _prepare_stop_control(self, *, deadline):
        if self._sock is None:
            if self._allocation_id not in self._connector.driver_socks:
                return False
            self._open_process_control(deadline=deadline)
        if self._model is None:
            # Allocation may have spawned its original process before K3
            # activation begins. Authenticate its queued Register while
            # stopping; this does not assign, restore or enable any work.
            if self._assignment is None or self._grant is None:
                raise DataflowError('FENCED', 'Stopping process has no original staged authority')
            run = self._services.action.context
            self._model = WorkerProtocolModel(
                scope_id=self._scope_id, run_id=run.ref.run_id, allocation_id=self._allocation_id,
                boot_id=self._boot_id, controller_epoch=run.attempt, grant=self._grant,
                plan_revision=0, capabilities=["cpu-map", "stream"])
        return True

    def _begin_stop_until(self, kind, payload, *, deadline):
        if not self._prepare_stop_control(deadline=deadline):
            return
        payload = dict(payload, deadline_ms=min(payload['deadline_ms'], _startup_remaining(deadline)))
        envelope = self._k3_envelope(kind, payload)
        # Publish ownership before send: a partial write has an unknown outcome
        # and must never be replaced by a second command on the same stream.
        self._stop_pending = {'envelope': envelope, 'result': None, 'future': None}
        self._write_process_control(envelope, deadline=deadline)

    def _capture_stop_reply(self, message):
        from .lease_renewal import capture_reply
        if capture_reply(self, message):
            return True
        correlation = message.get('response_to')
        pending = self._stop_pending
        if pending is not None and correlation == pending['envelope']['operation_id']:
            if pending['result'] is not None:
                if pending['result'] != message:
                    raise DataflowError('FENCED', 'Original stop returned conflicting receipts')
                self._finish_control_frame(message)
            elif pending.get('failure') is not None or self._cleanup_completed:
                self._finish_control_frame(message)
            else:
                pending['result'] = message
            return True
        if correlation is not None and correlation in self._late_k3:
            # The original startup already failed. A late response settles its
            # receive ownership; it cannot authorize a later activation step.
            self._accept_final_observations(message)
            if 'error' in message:
                self._consume_control_failure(message)
            elif 'receipt' in message:
                self._finish_control_frame(message)
            else:
                raise DataflowError('INVALID_CONTRACT', 'Late K3 response has no original result')
            self._late_k3.remove(correlation)
            return True
        return False

    def _finish_stop_until(self, pending, *, deadline, progress=None):
        while pending['result'] is None and pending.get('failure') is None:
            _startup_remaining(deadline)
            try:
                self.deliver_pending_journal_replies()
            except (BrokenPipeError, ConnectionResetError, _WorkerConnectionLost):
                # A cancelled worker can send its stop receipt and exit before
                # an already completed journal reply is delivered. Keep that
                # reply with the original service until physical retirement,
                # but still read/authenticate the stop receipt on this socket.
                # EOF without that receipt remains UNKNOWN_EFFECT below.
                pass
            if progress is not None:
                progress(self, deadline)
            messages = self._read_control(max_messages=self._services.bounds.max_pending_events,
                                           deadline=deadline)
            if messages is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Worker closed before its original stop receipt')
            for message in messages:
                if self._capture_stop_reply(message):
                    continue
                if message.get('type') == 'worker_event':
                    self._early_event(self._event_from_control_frame(message))
                elif message.get('kind') in ('Register', 'Ready', 'Heartbeat') and self._model is not None:
                    self._model.handle(message, now_ms=int(time.time() * 1000))
                    self._finish_control_frame(message)
                else:
                    raise DataflowError('FENCED', 'Stop read received an unrelated control response')
            if not messages:
                self._wait_for_process_control(max(0, deadline - time.monotonic()))
        if progress is not None:
            progress(self, deadline)
        self._finish_stop_result(pending)

    def poll_received(self, *, max_events, deadline_ms):
        if self._stop_pending is not None and not self._cleanup_completed:
            # The normal pump is the sole reader; it stores a stop receipt with
            # its original owner and can still return siblings' journal calls.
            return self.poll(max_events=max_events, deadline_ms=deadline_ms)
        return super().poll_received(max_events=max_events, deadline_ms=deadline_ms)

    def _renewal_roundtrip(self, pending, *, deadline):
        from .lease_renewal import socket_roundtrip
        return socket_roundtrip(self, pending, deadline=deadline)

    def _send_k3_until(self, kind: str, payload: dict, *, deadline, progress=None) -> dict:
        self.flush_business()
        envelope = self._k3_envelope(kind, payload)
        self._late_k3.add(envelope['operation_id'])
        self._write_process_control(envelope, deadline=deadline)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError("DEADLINE_EXCEEDED", "Local worker control command timed out")
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            messages = self._read_control(max_messages=self._services.bounds.max_pending_events, deadline=deadline)
            if messages is None:
                raise _WorkerConnectionLost("local worker closed before responding")
            response = None
            for message in messages:
                from .lease_renewal import capture_reply
                if capture_reply(self, message):
                    continue
                if message.get("response_to") == envelope["operation_id"]:
                    if response is not None:
                        raise DataflowError('INVALID_CONTRACT', 'duplicate K3 response in one frame batch')
                    response = message
                elif message.get("type") == "worker_event":
                    event = self._event_from_control_frame(message)
                    self._early_event(event)
                elif self._capture_stop_reply(message):
                    continue
                elif message.get("kind") in ("Register", "Ready", "Heartbeat") and self._model is not None:
                    self._model.handle(message, now_ms=int(time.time() * 1000))
                else:
                    raise DataflowError('FENCED', 'K3 reply belongs to another original command')
                if message is not response:
                    self._finish_control_frame(message)
            if response is not None:
                if progress is not None:
                    progress(self, deadline)
                self._accept_final_observations(response)
                if "error" in response:
                    failure = self._consume_control_failure(response)
                    self._late_k3.discard(envelope['operation_id'])
                    raise failure
                if kind in ("Drain", "Quiesce", "Cancel"):
                    self._record_transport_close(response['receipt'])
                    self._cleanup_completed = True
                receipt = response['receipt']
                self._finish_control_frame(response)
                self._late_k3.discard(envelope['operation_id'])
                return receipt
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
                raise _WorkerConnectionLost("worker connection closed during execution")
            for frame in frames:
                if self._capture_stop_reply(frame):
                    continue
                if frame.get("type") == "worker_event":
                    event = self._event_from_control_frame(frame)
                    if not self._consume_host_confirmation(event):
                        events.append(event)
                elif "error" in frame:
                    self._finish_control_frame(frame)
                    raise DataflowError("INTERNAL_PROTOCOL", "worker control failed: " + str(frame["error"]))
                else:
                    self._finish_control_frame(frame)
        return tuple(events)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        self._connector.deliver_control_reply(self._allocation_id, reply, deadline=self._operation_deadline())


class NativeHostEndpoint(LocalHostEndpoint):
    """Use the same process Worker through an authenticated host session."""

    def _prepare_stop_control(self, *, deadline):
        self._open_process_control(deadline=deadline)
        return True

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

    def prepare(self, assignment: "WorkerAssignment", *, deadline_ms, recovery_image=None) -> None:
        from demiflow.execution.hosts.native_provider import allocation_binding_name

        deadline = _startup_deadline(deadline_ms)
        self._connector.offer_lease(self._lease)
        super().prepare(assignment, deadline_ms=_startup_remaining(deadline), recovery_image=recovery_image)
        _startup_remaining(deadline)
        run = self._services.action.context
        deployment, host, host_boot = self._connector.original_host(self._lease.host_id)
        from .pipeline_deployment import PipelineWorkerDeployment
        from .native_deployment import NativeWorkerDeployment
        original = run.worker_host
        control = original.control
        if type(control) is PipelineWorkerDeployment:
            control = control.native
        if (original.provider != 'native_remote' or original.execution_binding != run.execution_binding
                or type(control) is not NativeWorkerDeployment or control.reference != deployment):
            raise DataflowError('FENCED', 'Native launch differs from the original admitted host')
        control.authorize_host_launch(run, host, store_id=self._services.store.store_id)
        run.journal.bind_source(run.fence, allocation_binding_name(self._allocation_id), {
            'schema': 'demiflow.native-allocation-binding.v1',
            'deployment': deployment, 'host_id': host, 'host_boot': host_boot,
            'run_id': run.ref.run_id, 'attempt': run.attempt, 'fence': run.fence,
            'scope': self._scope_id, 'allocation': self._allocation_id, 'worker_boot': self._boot_id,
        })
        _startup_remaining(deadline)

    def _open_process_control(self, *, deadline):
        # The remote host owns the already staged socketpair and its reader.
        _startup_remaining(deadline)
        if self._scope_id is None:
            raise DataflowError('FENCED', 'native worker control has no admitted scope')

    def _operation_deadline(self):
        return super()._operation_deadline()

    def _receive_registration(self, *, deadline):
        _startup_remaining(deadline)
        while time.monotonic() < deadline:
            frames = self._read_control(max_messages=1, deadline=deadline)
            if frames is None:
                raise _WorkerConnectionLost('native worker closed before registration')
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
            admission = self._frame_admission
            if admission is not None:
                from .remote_session import MAX_FRAME_BYTES, MAX_WORKER_CONTROL_BYTES
                if not admission.reserve_pull(MAX_FRAME_BYTES + MAX_WORKER_CONTROL_BYTES):
                    break
            result = self._connector.pull(self._allocation_id, deadline=request_deadline, admission=admission)
            if admission is not None:
                admission.drained(0)
            if result['status'] == 'empty':
                break
            if result['status'] == 'eof':
                return messages or None
            messages.append(result['message'])
            if admission is not None and not admission.more_frames():
                break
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
        from .ray_endpoints import RayHostEndpoint
        return RayHostEndpoint(lease, services=services)
    raise DataflowError("INVALID_CONTRACT", "unsupported host provider: " + str(host.provider))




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
