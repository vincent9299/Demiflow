"""Optional Ray Core carrier for the same native Worker and original authorities.

Imported only when the Ray provider is selected. Local and native remote hosts
must not inspect or import Ray, even when an unrelated namespace is named ray.
"""
from __future__ import annotations

import time
import sys
from .endpoints import _EndpointBase, _startup_deadline, _startup_remaining
from demiflow.execution.contracts.dataflow_errors import DataflowError, _WorkerConnectionLost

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
        self._physical_probes = {}
        self._probe_accounts = None
        import threading
        self._physical_probe_lock = threading.RLock()

    def bind_probe_accounts(self, *, file_slots, control_memory, max_bytes):
        """Borrow the original active driver's accounts without granting capacity."""
        from .physical_probe import ProbeAccounts
        accounts = ProbeAccounts(file_slots, control_memory, max_bytes)
        if (type(max_bytes) is not int or not 0 < max_bytes < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Physical probe requires finite available control bytes')
        prior = self._probe_accounts
        if prior is not None and (prior.file_slots != file_slots or prior.control_memory != control_memory):
            raise DataflowError('FENCED', 'Physical probe cannot replace its original accounts')
        # Availability changes while this same account retains an unknown
        # future. Refresh only the admission ceiling; never replace its hold.
        self._probe_accounts = accounts

    def _physical_probe(self, allocation_id, operation, args, kwargs, *, node_id, deadline):
        """Keep one exact task and its original accounts through unknown results."""
        from .domain_probe import remaining
        if not self._physical_probe_lock.acquire(timeout=remaining(deadline) / 1000):
            raise DataflowError('DEADLINE_EXCEEDED', 'Original physical observation is still owned')
        try:
            return self._physical_probe_until(allocation_id, operation, args, kwargs, node_id=node_id, deadline=deadline)
        finally:
            self._physical_probe_lock.release()

    def _physical_probe_until(self, allocation_id, operation, args, kwargs, *, node_id, deadline):
        """Serialize submissions so concurrent child verification keeps one owner."""
        import json
        from ..contracts.recovery_contract import identity, document
        from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
        from .domain_probe import remaining
        from .physical_probe import reserve, observe, WIRE_BYTES, REPLY_BYTES
        from ..contracts.control_memory import json_memory
        remaining(deadline)
        value = [operation, args, kwargs, node_id]
        prior = self._physical_probes.get(allocation_id)
        if prior is None:
            held, peak = reserve(self._probe_accounts, value)
            try:
                raw = document(value, maximum=WIRE_BYTES)
                key = identity(value)
                pending = dict(key=key, future=None, held=held)
                self._physical_probes[allocation_id] = pending
                pending['future'] = ray.remote(num_cpus=0, memory=peak, max_retries=0)(observe).options(
                    scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=node_id, soft=False)).remote(
                        raw, request_id=key, node_id=node_id, deadline_ms=remaining(deadline))
                prior = pending
            except BaseException:
                # A missing returned ObjectRef does not prove submission had
                # no effect. Keep that owner; only pre-submission failures refund.
                if allocation_id not in self._physical_probes:
                    held.close()
                raise
        if prior['future'] is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original physical probe submission is unconfirmed')
        try:
            raw = ray.get(prior['future'], timeout=remaining(deadline) / 1000)
        except GetTimeoutError:
            return None
        except Exception:
            return None  # No normal reader-close proof; no replacement task.
        if type(raw) is not bytes or len(raw) > REPLY_BYTES:
            raise DataflowError('INVALID_CONTRACT', 'Physical observation reply exceeds its original bound')
        result = json.loads(raw)
        if (type(result) is not dict or result.keys() != {'request_id', 'closed', 'result'}
                or result['request_id'] != prior['key'] or result['closed'] is not True):
            raise DataflowError('FENCED', 'Physical observation reply differs from its original task')
        json_memory(value, maximum=self._probe_accounts.max_bytes)
        same = prior['key'] == identity(value)
        observation = result['result'] if same else None
        # Drop the ObjectRef, raw envelope and decoded wrapper before returning
        # their receive credit or recursively starting a different observation.
        prior['future'] = None
        del raw, result
        held = prior.pop('held')
        del self._physical_probes[allocation_id]
        del prior
        held.close()
        if not same:
            return self._physical_probe_until(allocation_id, operation, args, kwargs, node_id=node_id, deadline=deadline)
        return observation

    def observe_process_unit(self, allocation_id, original, *, deadline):
        """Require actual original-node unit release, even after the actor died."""
        value=self._physical_probe(allocation_id,'unit',[original['fact']],
            dict(spec_hash=original['spec_hash'],boot_id=original['boot_id']),node_id=original['node_id'],deadline=deadline)
        return value is not None and value.get('released') is True

    def verify_child_process_fact(self, allocation, *, original, intent_id, birth=None, exit_proof=None, bounds, deadline):
        """Read physical child evidence on the same original Ray node."""
        from dataclasses import asdict
        from ..contracts.worker_process import encode_child_process_fact
        from .domain_probe import remaining
        body=dict(intent_id=intent_id,birth=encode_child_process_fact(birth,bounds=bounds) if birth is not None else None,
            exit_proof=encode_child_process_fact(exit_proof,bounds=bounds) if exit_proof is not None else None,
            remaining_s=remaining(deadline) / 1000)
        # Only the original allocation identity projection travels to the node.
        original_allocation={k:allocation[k] for k in ('scope_id','allocation_id','document')}
        result=self._physical_probe(allocation['allocation_id'],'child',
            [original['fact'],original_allocation,body,asdict(bounds)],{},node_id=original['node_id'],deadline=deadline)
        if result!={'verified':True}:
            raise DataflowError('UNKNOWN_EFFECT','Original Ray child physical evidence is unconfirmed')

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


    def deliver_control_reply(self, allocation_id: str, reply: "ControlReply", *, deadline) -> None:
        _startup_remaining(deadline)
        try:
            ray.get(self._actor(allocation_id).deliver_control_reply.remote(reply),
                    timeout=_startup_remaining(deadline) / 1000)
        except RayActorError as error:
            raise _WorkerConnectionLost('Ray worker lost before receiving its original control reply') from error

class RayHostEndpoint(_EndpointBase):
    _entrypoint = "demiflow-worker-actor"

    def __init__(self, lease: "WorkerLease", *, services: "DriverServices"):
        if not _RAY_AVAILABLE:
            raise DataflowError("UNSUPPORTED_CAPABILITY", "Ray Core provider requires the ray package")
        super().__init__(lease, services=services)
        if self._control_residency is not None:
            self._connector.bind_probe_accounts(file_slots=services.store.file_slots,
                control_memory=self._control_residency.acquire,
                max_bytes=services.bounds.max_resident_bytes)
        self._argv = (sys.executable, "-B", "-m", 'demiflow.execution.hosts.dataflow_worker_host')
        self._pending_pull = None
        self._pending_control_bytes = None
        self._pull_limit = 0
        self._pull_started = 0.0
        self._pending_k3_command = None

    def _transport_exit_observation(self, *, deadline):
        """Reuse the provider's original actor/unit cleanup proof, without RPC."""
        _startup_remaining(deadline)
        found = self._state.read_allocation(self._scope_id, self._allocation_id)
        if found is None or found.get('cleanup') != 'CONFIRMED':
            return None
        original = self._transport_endpoint
        placement = found.get('placement') or {}
        unit = placement.get('process_unit') or {}
        from demiflow.resources.process_observation import transport_process_identity
        birth, visible = transport_process_identity(original.process_key)
        if (found.get('boot_id') != original.boot_id or original.boot_id != self._boot_id
                or unit.get('process') != birth or unit.get('host_id') != original.host_id
                or unit.get('host_boot_id') != visible['boot_id']
                or unit.get('pid_namespace') != visible['pid_namespace']
                or not found.get('evidence_ref')):
            raise DataflowError('FENCED', 'Ray cleanup differs from its original transport birth')
        return dict(phase='TERMINATED', observation='FRESH', physical_identity=birth,
                    worker_boot_id=self._boot_id, evidence_ref=found['evidence_ref'])

    def retire_receive_buffers(self, *, deadline_ms):
        """Retire terminal original receives after independently proved exit.

        A dead actor has no cooperative stop ACK. Its completed RPC references
        (including errors) may be dropped after physical cleanup, without
        fetching new payloads, inventing results or replaying any command.
        """
        if self._receive_buffers_retired:
            return
        deadline = _startup_deadline(deadline_ms)
        stop = self._stop_pending
        if (self._pending_pull is not None or self._pending_work_send is not None
                or self._pending_k3_command is not None or stop is not None and stop.get('future') is not None):
            observed = self._state.read_allocation(self._scope_id, self._allocation_id)
            if (observed is None or observed.get('cleanup') != 'CONFIRMED'
                    or observed.get('boot_id') not in (None, self._boot_id)):
                raise DataflowError('UNKNOWN_EFFECT', 'Original Ray receives require confirmed physical exit')
            def settle(future):
                if future is not None:
                    ready, unfinished = ray.wait([future], timeout=_startup_remaining(deadline) / 1000)
                    if not ready:
                        raise DataflowError('UNKNOWN_EFFECT', 'Original Ray receive has not actually ended')
            settle(self._pending_pull)
            self._pending_pull = None
            if self._pending_work_send is not None:
                settle(self._pending_work_send[0])
                self._pending_work_send = None
            for pending in (self._pending_k3_command, stop):
                if pending is not None:
                    settle(pending.get('future'))
                    pending['future'] = None
                    if pending.get('result') is not None:
                        self._finish_control_frame(pending['result'])
                        pending['result'] = None
                    if pending.get('admission') is not None:
                        pending['admission'].drained(0)
            self._pending_k3_command = None
        super().retire_receive_buffers(deadline_ms=_startup_remaining(deadline))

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
                raise (_WorkerConnectionLost('Ray transport response is not confirmed') if isinstance(error, RayActorError)
                    else DataflowError('UNKNOWN_EFFECT', 'Ray transport response is not confirmed')) from error
        import json
        from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, document
        admission = residency.frame_admission(object())
        if not admission.reserve_pull(MAX_DOCUMENT_BYTES):
            raise DataflowError('BUDGET_EXCEEDED', 'Ray transport response lacks original receive room')
        try:
            pending = method.remote(*args, encoded=True)
            raw = ray.get(pending, timeout=max(.001, deadline - time.monotonic()))
        except (RayActorError, GetTimeoutError) as error:
            # The submitted original operation may have taken effect. Keep
            # its pending receive hold for actual control cleanup; never retry.
            raise (_WorkerConnectionLost('Ray transport response is not confirmed') if isinstance(error, RayActorError)
                    else DataflowError('UNKNOWN_EFFECT', 'Ray transport response is not confirmed')) from error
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
            raise self._consume_control_failure(response)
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

    def _pull_ready(self, *, limit, wait_s=0.0, start=True, deadline=None):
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
            if deadline is not None:
                _startup_remaining(deadline)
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
                raise (_WorkerConnectionLost('Ray worker became unreachable') if isinstance(exc, RayActorError)
                    else DataflowError('UNKNOWN_EFFECT', 'Ray worker became unreachable')) from exc
        timeout = self._services.policy.control_timeout_ms / 1000
        remaining = timeout - (time.monotonic() - self._pull_started)
        if deadline is not None:
            remaining = min(remaining, deadline - time.monotonic())
        try:
            ready, _ = ray.wait([self._pending_pull], timeout=max(0, min(wait_s, remaining)))
            if not ready:
                if remaining <= 0 or time.monotonic() - self._pull_started >= timeout:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray worker event read exceeded its deadline')
                return ()
            pending = self._pending_pull
            events = ray.get(pending, timeout=max(0, remaining))
            self._pending_pull = None
        except (RayActorError, GetTimeoutError) as exc:
            raise (_WorkerConnectionLost('Ray worker became unreachable') if isinstance(exc, RayActorError)
                    else DataflowError('UNKNOWN_EFFECT', 'Ray worker became unreachable')) from exc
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
            if self._control_residency is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Environment preflight has no original control account')
            environment = allocation_environment(assignment, store=self._services.store,
                bounds=self._services.bounds, deadline=deadline,
                control_memory=lambda size: self._control_residency.acquire(size, lane='control'))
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

    def _renewal_roundtrip(self, pending, *, deadline):
        from .lease_renewal import future_roundtrip
        return future_roundtrip(self, pending, deadline=deadline, ray_backend=True)

    def _send_k3_until(self, kind: str, payload: dict, *, deadline, progress=None) -> dict:
        if self._pending_k3_command is not None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original Ray control operation still owns its receive result')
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
                        wait_s=min(.01, max(0.0, deadline - time.monotonic())), start=False, deadline=deadline):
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
        pending = self._pending_k3_command = {'envelope': self._k3_envelope(kind, payload),
            'future': None, 'admission': reply_admission, 'result': None}
        command = actor.handle.remote(pending['envelope'],
            resource_envelope=getattr(self, '_allocation_envelope', None),
            encoded=reply_admission is not None)
        pending['future'] = command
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
                pending['result'] = result
                # A previous nonblocking poll may already own the final events.
                # Resolve it before declaring cleanup complete or dropping the
                # endpoint. Do not issue another mailbox read on this path.
                for event in self._pull_ready(limit=self._services.bounds.max_pending_events,
                        wait_s=max(0.0, deadline - time.monotonic()), start=False, deadline=deadline):
                    self._early_event(event)
                while getattr(self, '_pending_control_bytes', None) is not None:
                    self.deliver_pending_journal_replies()
                    if progress is not None:
                        progress(self, deadline)
                    if time.monotonic() >= deadline:
                        raise DataflowError('UNKNOWN_EFFECT', 'Original Ray received frames did not settle before cleanup')
                    for event in self._pull_ready(limit=self._services.bounds.max_pending_events, start=False, deadline=deadline):
                        self._early_event(event)
                if self._pending_pull is not None:
                    raise DataflowError('UNKNOWN_EFFECT', 'Ray mailbox read did not settle before control completion')
                break
            if time.monotonic() >= deadline:
                raise DataflowError("DEADLINE_EXCEEDED", "Ray worker control command timed out")
            for event in self._pull_ready(limit=self._services.bounds.max_pending_events - len(self._events), deadline=deadline):
                self._early_event(event)
        if progress is not None:
            progress(self, deadline)
        self._accept_final_observations(result)
        if "error" in result:
            failure = self._consume_control_failure(result)
            self._pending_k3_command = None
            raise failure
        if kind in ("Drain", "Quiesce", "Cancel"):
            self._record_transport_close(result.get('receipt'))
            self._cleanup_completed = True
        receipt = result.get('receipt')
        self._finish_control_frame(result)
        self._pending_k3_command = None
        return receipt

    def _retire_late_k3(self):
        """Consume an actually completed original response without activation.

        A caller's timeout ended that startup step. Its late receipt settles
        only the retained receive owner; it never grants the next K3 step.
        """
        pending = self._pending_k3_command
        if pending is None or pending['future'] is None:
            return
        if pending['result'] is None:
            ready, _ = ray.wait([pending['future']], timeout=0)
            if not ready:
                return
            try:
                result = ray.get(pending['future'], timeout=0)
            except (RayActorError, GetTimeoutError):
                return  # No actual response: retain the original responsibility.
            admission = pending['admission']
            if admission is not None:
                import json
                from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, document
                if type(result) is not bytes or len(result) > MAX_DOCUMENT_BYTES:
                    raise DataflowError('INVALID_CONTRACT', 'Late Ray K3 response exceeded its original window')
                raw = result
                admission.drained(len(raw))
                result = admission.decode_frame(raw, json.loads)
                if document(result) != raw:
                    raise DataflowError('INVALID_CONTRACT', 'Late Ray K3 response is not canonical')
                del raw
                admission.drained(0)
            pending['result'] = result
        self._accept_final_observations(pending['result'])
        if 'error' in pending['result']:
            self._consume_control_failure(pending['result'])
        elif 'receipt' in pending['result']:
            self._finish_control_frame(pending['result'])
        else:
            raise DataflowError('INVALID_CONTRACT', 'Late Ray K3 response has no original result')
        self._pending_k3_command = None

    def _begin_stop_until(self, kind, payload, *, deadline):
        _startup_remaining(deadline)
        self._retire_late_k3()
        admission = (None if self._control_residency is None else
                     self._control_residency.frame_admission(object()))
        if admission is not None:
            from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
            if not admission.reserve_pull(MAX_DOCUMENT_BYTES):
                # Nothing has been submitted. The original driver can drain
                # its already-owned mailbox reads before retrying this stop.
                raise DataflowError('CAPACITY_PENDING', 'Original Ray stop awaits receive room', retryable=True)
            # Closing the original runner can still require a journal reply.
            # Its existing mailbox must remain readable beside the stop reply;
            # admitting several stops into that last window deadlocks cleanup.
            if not self._frame_admission.reserve_pull(MAX_DOCUMENT_BYTES):
                admission.drained(0)  # Neither stop nor mailbox RPC was submitted.
                raise DataflowError('CAPACITY_PENDING', 'Original Ray stop awaits mailbox receive room', retryable=True)
        payload = dict(payload)
        if 'deadline_ms' in payload:
            payload['deadline_ms'] = min(payload['deadline_ms'], _startup_remaining(deadline))
        pending = self._stop_pending = {'envelope': self._k3_envelope(kind, payload),
            'result': None, 'future': None, 'admission': admission}
        try:
            pending['future'] = self._connector._actor(self._allocation_id).handle.remote(
                pending['envelope'], resource_envelope=getattr(self, '_allocation_envelope', None),
                encoded=admission is not None)
        except BaseException as error:
            # Submission may already have escaped; retain its original receive
            # reservation and never issue a replacement cleanup command.
            pending['failure'] = DataflowError('UNKNOWN_EFFECT', 'Original Ray stop submission is unconfirmed')
            raise pending['failure'] from error

    def _finish_stop_until(self, pending, *, deadline, progress=None):
        if pending.get('failure') is not None:
            raise pending['failure']
        while pending['result'] is None:
            _startup_remaining(deadline)
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            try:
                ready, _ = ray.wait([pending['future']], timeout=min(.01, _startup_remaining(deadline) / 1000))
                if ready:
                    result = ray.get(pending['future'], timeout=_startup_remaining(deadline) / 1000)
                    admission = pending['admission']
                    if admission is not None:
                        import json
                        from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, document
                        if type(result) is not bytes or len(result) > MAX_DOCUMENT_BYTES:
                            raise DataflowError('INVALID_CONTRACT', 'Ray stop response exceeded its receive window')
                        raw = result
                        admission.drained(len(raw))
                        result = admission.decode_frame(raw, json.loads)
                        if document(result) != raw:
                            raise DataflowError('INVALID_CONTRACT', 'Ray stop response is not canonical')
                        del raw
                        admission.drained(0)
                    pending['result'] = result
                    break
            except (RayActorError, GetTimeoutError) as error:
                raise DataflowError('UNKNOWN_EFFECT', 'Original Ray stop receipt is unconfirmed') from error
            room = self._services.bounds.max_pending_events - len(self._events)
            if room > 0:
                for event in self._pull_ready(limit=room, deadline=deadline):
                    self._early_event(event)
        # Consume the same already submitted mailbox read before retiring any
        # receive owner. A ready K3 Future alone does not settle that read.
        while self._pending_pull is not None or self._pending_control_bytes is not None:
            _startup_remaining(deadline)
            self.deliver_pending_journal_replies()
            if progress is not None:
                progress(self, deadline)
            room = self._services.bounds.max_pending_events - len(self._events)
            if room <= 0:
                raise DataflowError('BUDGET_EXCEEDED', 'Original Ray cleanup events have not been consumed')
            for event in self._pull_ready(limit=room, start=False, wait_s=.01, deadline=deadline):
                self._early_event(event)
        if progress is not None:
            progress(self, deadline)
        if self._frame_admission is not None:
            # A fast stop may finish without using the pre-admitted mailbox
            # window. All actual reads above have already been consumed.
            self._frame_admission.drained(0)
        self._retire_late_k3()
        if self._pending_k3_command is not None:
            raise DataflowError('UNKNOWN_EFFECT', 'Original Ray control response is still unconfirmed')
        self._finish_stop_result(pending)

    def poll(self, *, max_events: int, deadline_ms: int):
        return self._poll_received(max_events=max_events, start=not self._cleanup_completed)

    def poll_received(self, *, max_events, deadline_ms):
        if self._stopping:
            self._retire_late_k3()
        pending = self._stop_pending
        # A stop deferred before submission still needs its original journal
        # requests serviced while a sibling consumes the available stop slot.
        start = self._stopping and pending is None and not self._cleanup_completed
        if pending is not None and not self._cleanup_completed and pending.get('future') is not None:
            ready, _ = ray.wait([pending['future']], timeout=0)
            start = not ready
        return self._poll_received(max_events=max_events, start=start)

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
                raise (_WorkerConnectionLost('Ray work dispatch became unreachable') if isinstance(exc, RayActorError)
                    else DataflowError('UNKNOWN_EFFECT', 'Ray work dispatch became unreachable')) from exc
        events = []
        while self._events and len(events) < max_events:
            events.append(self._events.popleft())
        if len(events) < max_events:
            room = max_events - len(events)
            batch = tuple(event for event in self._pull_ready(limit=room, start=start)
                          if not self._consume_host_confirmation(event))
            events.extend(batch[:room])
            # The caller can shrink its window while a read is in flight.
            # Retain the bounded remainder in this same endpoint, in order.
            self._events.extend(batch[room:])
        return tuple(events)

    def deliver_reply(self, reply: "ControlReply") -> None:
        self.flush_business()
        self._connector.deliver_control_reply(self._allocation_id, reply, deadline=self._operation_deadline())
