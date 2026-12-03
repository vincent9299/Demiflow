"""Optional Ray Core carrier for the same native Worker and original authorities.

Imported only when the Ray provider is selected. Local and native remote hosts
must not inspect or import Ray, even when an unrelated namespace is named ray.
"""
from __future__ import annotations

import time
import sys
from .endpoints import _EndpointBase, _startup_deadline, _startup_remaining
from demiflow.execution.contracts.dataflow_errors import DataflowError

try:
    import ray
    from ray.exceptions import GetTimeoutError, RayActorError
except ModuleNotFoundError as error:
    if error.name not in {'ray', 'ray.exceptions'}:
        raise
    _RAY_AVAILABLE = False
    _RayControlConnector = object
else:
    from demiflow.execution.hosts.ray_worker_host import RayControlConnector as _RayControlConnector
    _RAY_AVAILABLE = True


def require_ray_core():
    """Load a valid optional carrier only at an explicit Ray deployment boundary."""
    if not _RAY_AVAILABLE:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Ray Core provider requires the ray package')
    return ray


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

    def request_cut(self, allocation_id: str, request: "CutRequest", *, deadline) -> None:
        _startup_remaining(deadline)
        ray.get(self._actor(allocation_id).request_cut.remote(request),
                timeout=_startup_remaining(deadline) / 1000)

    def deliver_control_reply(self, allocation_id: str, reply: "ControlReply", *, deadline) -> None:
        _startup_remaining(deadline)
        ray.get(self._actor(allocation_id).deliver_control_reply.remote(reply),
                timeout=_startup_remaining(deadline) / 1000)

class RayHostEndpoint(_EndpointBase):
    _entrypoint = "demiflow-worker-actor"

    def __init__(self, lease: "WorkerLease", *, services: "DriverServices"):
        if not _RAY_AVAILABLE:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core provider requires the ray package")
        super().__init__(lease, services=services)
        self._argv = (sys.executable, "-B", "-m", 'demiflow.execution.hosts.dataflow_worker_host')
        self._pending_pull = None
        self._pending_control_bytes = None
        self._pull_limit = 0
        self._pull_started = 0.0

    def _transport_rpc(self, command, *, deadline):
        from demiflow.execution.contracts.transport import validate_transport_result
        actor = self._connector._actor(self._allocation_id)
        result = self._transport_response(actor.receive, command, deadline=deadline)
        return validate_transport_result(command['kind'], result)

    def _transport_response(self, method, *args, deadline):
        """Use the original raw/decode owner before remote materialization.

        Scalars have no retained payload. A birth or probe description stays
        with this original receive owner until physical control retirement;
        its strings are still borrowed by the original endpoint/reader facts.
        """
        residency = getattr(self, '_control_residency', None)
        if residency is None:
            try:
                return ray.get(method.remote(*args), timeout=max(.001, deadline - time.monotonic()))
            except (RayActorError, GetTimeoutError) as error:
                raise DataflowError('UNKNOWN_EFFECT', 'Ray transport response is not confirmed') from error
        import json
        from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, document
        from demiflow.execution.contracts.dataflow_failures import restore_failure
        admission = residency.frame_admission(object())
        if not admission.reserve_pull(MAX_DOCUMENT_BYTES):
            raise DataflowError('BUDGET_EXCEEDED', 'Ray transport response lacks original receive room')
        try:
            pending = method.remote(*args, encoded=True)
            raw = ray.get(pending, timeout=max(.001, deadline - time.monotonic()))
        except (RayActorError, GetTimeoutError) as error:
            # The submitted original operation may have taken effect. Keep
            # its pending receive hold for actual control cleanup; never retry.
            raise DataflowError('UNKNOWN_EFFECT', 'Ray transport response is not confirmed') from error
        if type(raw) is not bytes or len(raw) > MAX_DOCUMENT_BYTES:
            raise DataflowError('INVALID_CONTRACT', 'Ray transport response exceeded its original raw window')
        del pending
        admission.drained(len(raw))
        response = admission.decode_frame(raw, json.loads)
        if document(response) != raw or type(response) is not dict or set(response) not in (
                {'result'}, {'error'}):
            raise DataflowError('INVALID_CONTRACT', 'Ray transport response is not original canonical control data')
        del raw
        admission.drained(0)
        if 'error' in response:
            raise restore_failure(response['error'])
        result = response['result']
        if result is None or type(result) is bool:
            residency.finish_frame(response)
        else:
            hold = residency._frames[id(response)]
            # Canonical validation and all raw/decode temporaries have returned.
            # The original receive owner still keeps the complete result graph
            # alive for endpoint/reader borrowers, but its completed parse peak
            # cannot accumulate across every new work's transport birth.
            from demiflow.execution.contracts.control_memory import owned_control_memory
            retained = owned_control_memory(response,
                maximum=residency.budget.capacity_bytes, unique=True)
            hold.shrink_to(retained)
            if not residency.budget.transfer(hold, lane='control', size=hold.size):
                raise DataflowError('UNKNOWN_EFFECT', 'Original transport result has no retained control room')
        return result

    def _transport_birth(self, *, deadline):
        from demiflow.execution.hosts.transport_identity import validate_observed_transport_facts
        from demiflow.execution.contracts.transport import validate_transport_birth_result
        facts = self._transport_response(self._connector._actor(self._allocation_id).transport_facts,
                                         deadline=deadline)
        validate_transport_birth_result(facts)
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
        if getattr(self, '_pending_control_bytes', None) is not None:
            return self._decode_control_pull(limit)
        if self._pending_pull is None:
            if not start:
                return ()
            self._pull_limit = min(limit, self._services.bounds.max_pending_events)
            if self._pull_limit < 1:
                raise DataflowError('BUDGET_EXCEEDED', 'Ray event read has no remaining credit')
            admission = getattr(self, '_frame_admission', None)
            if admission is not None:
                from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
                if not admission.reserve_pull(MAX_DOCUMENT_BYTES):
                    return ()
            self._pull_started = time.monotonic()
            try:
                options = {'encoded': True} if admission is not None else {}
                self._pending_pull = self._connector._actor(self._allocation_id).pull_events.remote(
                    self._pull_limit, **options)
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
        if getattr(self, '_frame_admission', None) is not None:
            from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
            if type(events) is not bytes or len(events) > MAX_DOCUMENT_BYTES:
                raise DataflowError('INVALID_CONTRACT', 'Ray control pull exceeded its aggregate raw reservation')
            self._pending_control_bytes = (events, 0, self._pull_limit)
            # ray.get has returned its actual bounded bytes. The irreversible
            # pull's maximum no longer coexists as another receive allocation.
            del pending
            self._frame_admission.drained(len(events))
            return self._decode_control_pull(limit)
        if type(events) not in (tuple, list) or len(events) > self._pull_limit:
            raise DataflowError('INVALID_CONTRACT', 'Ray mailbox exceeded its requested event credit')
        for event in events:
            self._check_event_identity(event)
        return tuple(events)

    def _decode_control_pull(self, limit):
        """Consume the same already charged bounded pull, never a new queue."""
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        events, offset, remaining = self._pending_control_bytes
        decoded = []
        while offset < len(events) and len(decoded) < limit:
            if offset + 4 > len(events):
                raise DataflowError('INVALID_CONTRACT', 'Truncated Ray control frame')
            size = int.from_bytes(events[offset:offset + 4], 'big')
            if size < 1 or offset + 4 + size > len(events) or remaining < 1:
                raise DataflowError('INVALID_CONTRACT', 'Ray control frame exceeds its original event credit')
            raw = events[offset + 4:offset + 4 + size]
            event = self._frame_admission.decode_event(raw,
                lambda value: decode_wire(value, type_name='WorkerEvent', bounds=self._services.bounds), defer=True)
            del raw
            if event is None:
                break  # Temporary occupancy; leave the exact frame and offset.
            self._check_event_identity(event)
            decoded.append(event)
            offset += 4 + size
            remaining -= 1
            self._pending_control_bytes = (events, offset, remaining)
            if not self._frame_admission.more_frames():
                break  # Deliver original refusal/ACK before another ordinary input.
        if offset == len(events):
            self._pending_control_bytes = None
            del events
            self._frame_admission.drained(0)
        return tuple(decoded)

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
        ray.get(pending, timeout=_startup_remaining(self._operation_deadline()) / 1000)

    def prepare(self, assignment: "WorkerAssignment", *, deadline_ms, recovery_image=None) -> None:
        deadline = _startup_deadline(deadline_ms)
        original = self._assignment
        if self._assignment is None:
            from demiflow.execution.hosts.environment import allocation_environment
            environment = allocation_environment(assignment, store=self._services.store,
                                                 bounds=self._services.bounds)
            _startup_remaining(deadline)
            self._connector.stage_environment(self._allocation_id, environment)
        try:
            super().prepare(assignment, deadline_ms=_startup_remaining(deadline), recovery_image=recovery_image)
        except BaseException:
            if original is None:
                self._connector.abort(self._allocation_id)
            raise

    def activate(self, assignment: "WorkerAssignment", *, deadline_ms) -> None:
        deadline = _startup_deadline(deadline_ms)
        if self._assignment != assignment:
            raise DataflowError("FENCED", "worker assignment was not staged before allocation")
        binding = self._running_allocation(assignment)
        observed = binding['observation']
        effective = observed['effective_resources']
        self._allocation_envelope = {'schema': 'demiflow.allocation_envelope.v2',
            'scratch_bytes': 0, 'control_reserved': None, 'allocation_id': self._allocation_id,
            'spec_hash': binding['spec_hash'], 'cpu_millis': effective['cpu_millis'],
            'memory_bytes': effective['memory_bytes'],
            'resource_directory': str(self._services.action.context.directory / 'worker-cache' / self._allocation_id)}
        _, grant, manifest_ref = self._build_launch(assignment, deadline=deadline)
        self._activate_assignment(assignment, grant, manifest_ref, deadline=deadline)

    def _send_k3_until(self, kind: str, payload: dict, *, deadline, progress=None) -> dict:
        self.flush_business()
        actor = self._connector._actor(self._allocation_id)
        _startup_remaining(deadline)
        reply_admission = (None if getattr(self, '_control_residency', None) is None else
                           self._control_residency.frame_admission(object()))
        if reply_admission is not None:
            from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
            while not reply_admission.reserve_pull(MAX_DOCUMENT_BYTES):
                # The command has not been sent. Settle existing irreversible
                # pulls before reserving its response; never rearm another
                # empty mailbox pull while waiting for this original room.
                self.deliver_pending_journal_replies()
                for event in self._pull_ready(limit=self._services.bounds.max_pending_events,
                        wait_s=min(.01, max(0.0, deadline - time.monotonic())), start=False):
                    self._early_event(event)
                if progress is not None:
                    progress(self, deadline, received_only=True)
                if time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Original Ray K3 receive room did not settle')
                if progress is None and self._pending_pull is None and self._pending_control_bytes is None:
                    raise DataflowError('BUDGET_EXCEEDED', 'Ray K3 response lacks original receive room')
        if time.monotonic() >= deadline:
            if reply_admission is not None:
                reply_admission.drained(0)
            raise DataflowError('DEADLINE_EXCEEDED', 'Original Ray K3 send deadline elapsed')
        payload = dict(payload)
        for name in ('deadline_ms', 'ready_deadline_ms'):
            if name in payload:
                payload[name] = min(payload[name], _startup_remaining(deadline))
        if kind == 'Assign':
            payload['assignment'] = dict(payload['assignment'], ready_deadline_ms=_startup_remaining(deadline))
        command = actor.handle.remote(self._k3_envelope(kind, payload),
            resource_envelope=getattr(self, '_allocation_envelope', None),
            encoded=reply_admission is not None)
        while True:
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError("DEADLINE_EXCEEDED", "Ray worker control command timed out")
            ready, _ = ray.wait([command], timeout=min(.01, remaining))
            if ready:
                result = ray.get(command)
                if reply_admission is not None:
                    from demiflow.execution.contracts.recovery_contract import document
                    import json
                    if type(result) is not bytes or len(result) > MAX_DOCUMENT_BYTES:
                        raise DataflowError('INVALID_CONTRACT', 'Ray K3 response exceeded its original raw window')
                    raw = result
                    reply_admission.drained(len(raw))
                    result = reply_admission.decode_frame(raw, json.loads)
                    if document(result) != raw:
                        raise DataflowError('INVALID_CONTRACT', 'Ray K3 response is not canonical original control data')
                    del raw
                    reply_admission.drained(0)
                # A previous nonblocking poll may already own the final events.
                # Resolve it before declaring cleanup complete or dropping the
                # endpoint. Do not issue another mailbox read on this path.
                for event in self._pull_ready(limit=self._services.bounds.max_pending_events,
                        wait_s=max(0.0, deadline - time.monotonic()), start=False):
                    self._early_event(event)
                while getattr(self, '_pending_control_bytes', None) is not None:
                    self.deliver_pending_journal_replies()
                    if progress is not None:
                        progress(self, deadline)
                    if time.monotonic() >= deadline:
                        raise DataflowError('UNKNOWN_EFFECT', 'Original Ray received frames did not settle before cleanup')
                    for event in self._pull_ready(limit=self._services.bounds.max_pending_events, start=False):
                        self._early_event(event)
                if self._pending_pull is not None:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray mailbox read did not settle before control completion')
                break
            if time.monotonic() >= deadline:
                raise DataflowError("DEADLINE_EXCEEDED", "Ray worker control command timed out")
            for event in self._pull_ready(limit=self._services.bounds.max_pending_events - len(self._events)):
                self._early_event(event)
        if progress is not None:
            progress(self, deadline)
        self._accept_final_observations(result)
        if "error" in result:
            from demiflow.execution.contracts.dataflow_failures import restore_failure
            raise restore_failure(result["error"])
        if kind in ("Drain", "Quiesce", "Cancel"):
            self._record_transport_close(result.get('receipt'))
            self._cleanup_completed = True
        receipt = result.get('receipt')
        self._finish_control_frame(result)
        return receipt

    def poll(self, *, max_events: int, deadline_ms: int):
        return self._poll_received(max_events=max_events, start=not self._cleanup_completed)

    def poll_received(self, *, max_events, deadline_ms):
        return self._poll_received(max_events=max_events, start=False)

    def _poll_received(self, *, max_events, start):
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
            batch = self._pull_ready(limit=room, start=start)
            events.extend(batch[:room])
            # The caller can shrink its window while a read is in flight.
            # Retain the bounded remainder in this same endpoint, in order.
            self._events.extend(batch[room:])
        return tuple(events)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        self._connector.deliver_control_reply(self._allocation_id, reply, deadline=self._operation_deadline())

