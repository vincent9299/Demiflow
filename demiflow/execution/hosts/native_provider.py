"""Project original driver allocations onto authenticated native host sessions."""
from dataclasses import dataclass
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.resources.contracts import ResourceError, spec_hash


def allocation_binding_name(allocation_id):
    return 'native-worker-' + allocation_id


def claim_operation_id(operation):
    return identity([operation['scope_id'], operation['allocation_id'],
                     operation['kind'], operation['sequence']])


@dataclass
class _PreparedWorker:
    lease: object
    scope_id: str | None = None
    launch_context: dict | None = None
    normalization_key: str | None = None
    normalization: dict | None = None


class NativeWorkerProvider:
    def __init__(self, sessions, worker_argv, *, hosts, deployment_ref, control_timeout_ms):
        self._sessions = sessions
        self._argv = worker_argv
        self._timeout = control_timeout_ms / 1000
        self._prepared = {}
        self.hosts = hosts
        self.deployment_ref = deployment_ref
        # The existing endpoint uses the provider's connector for its staged
        # carrier and owner-side control. SSH and its session stay in 08.
        self._control = self

    def worker_argv(self, host_id):
        return self._argv[host_id]

    def original_host(self, host_id):
        observed = self._sessions[host_id].observation
        return observed.deployment_id, observed.host_id, observed.boot_id

    def probe_domain(self, host_id, request, *, deadline):
        """Use the original authenticated controller; no business Worker launch."""
        if host_id not in self._sessions:
            raise DataflowError('FENCED', 'Host probe is outside the original deployment')
        return self._sessions[host_id].probe_domain(request, deadline=deadline)

    def offer_lease(self, lease):
        if lease.host_id not in self._sessions:
            raise DataflowError('INVALID_CONTRACT', 'native worker host is outside the bound deployment')
        prior = self._prepared.get(lease.allocation_id)
        if prior is None:
            self._prepared[lease.allocation_id] = _PreparedWorker(lease)
        elif prior.lease != lease:
            raise DataflowError('FENCED', 'native worker lease changed after admission')

    def stage(self, allocation_id, launch):
        from .worker_bootstrap import _validate_v3_launch
        _validate_v3_launch(launch)
        prepared = self._prepared[allocation_id]
        carrier = launch['dataflow_v3']
        projection = {key: carrier[key] for key in (
            'entrypoint', 'bounds', 'limits', 'code_pin', 'assignment', 'recovery_image_ref',
            'source_domains', 'reclamation_binding',
        ) if key in carrier}
        if prepared.launch_context is not None and (
                prepared.scope_id != launch['scope_id'] or prepared.launch_context != projection):
            raise DataflowError('FENCED', 'Native worker launch changed after staging')
        prepared.scope_id = launch['scope_id']
        prepared.launch_context = projection

    def abort(self, allocation_id):
        self._prepared.pop(allocation_id, None)

    def _allocation(self, allocation_id):
        prepared = self._prepared.get(allocation_id)
        if prepared is None or prepared.scope_id is None:
            raise ResourceError('INVALID_SPEC', 'native worker has no staged original scope', allocation_id=allocation_id)
        return prepared, self._sessions[prepared.lease.host_id]

    def describe_and_normalize(self, binding, requirements, spec):
        prepared, session = self._allocation(spec.get('allocation_id'))
        key = spec_hash(spec)
        if prepared.normalization_key != key:
            prepared.normalization = session.describe_and_normalize(
                prepared.scope_id, spec, deadline=time.monotonic() + self._timeout)
            prepared.normalization_key = key
        return prepared.normalization

    def reconcile_claim(self, operation, *, deadline):
        allocation = operation['allocation_id']
        prepared, session = self._allocation(allocation)
        lease = prepared.lease
        scope = operation['scope_id']
        if scope != prepared.scope_id:
            raise ResourceError('FENCED', 'native operation differs from original staged scope', allocation_id=allocation)
        document = operation['document']
        action = operation['kind']
        # The existing operation record supplies the stable retry identity.
        # Connection nonces and changing waiting times never enter the key.
        operation_id = claim_operation_id(operation)
        if action == 'ensure_present':
            report = session.ensure_present(
                scope, document['request'], spec_hash=document['spec_hash'], worker_boot_id=lease.boot_id,
                grant_ref=lease.grant_ref, operation_id=operation_id, launch_context=prepared.launch_context,
                deadline=deadline,
            )
            if report.get('boot_id') != lease.boot_id or report.get('allocation_id') != allocation:
                raise ResourceError('FENCED', 'native launch observation differs from original grant', allocation_id=allocation)
            return {key: value for key, value in report.items()
                    if key not in ('physical_identity', 'worker_boot_id', 'transport_facts')}
        # A lost response can be reconciled on the original boot. Opening a
        # fresh control channel never grants authority to create new work.
        if session.closed:
            session = session.reconnect(deadline=deadline)
            self._sessions[lease.host_id] = session
        return session.ensure_absent(
            scope, allocation, worker_boot_id=lease.boot_id, provider_uid=document.get('provider_uid'),
            operation_id=operation_id,
            deadline=min(deadline, time.monotonic() + document['terminate_deadline_ms'] / 1000),
        )

    def send(self, allocation, message, *, deadline):
        prepared, session = self._allocation(allocation)
        session.worker_send(prepared.scope_id, allocation, prepared.lease.boot_id, message, deadline=deadline)

    def pull(self, allocation, *, deadline, admission=None):
        prepared, session = self._allocation(allocation)
        if admission is None:
            return session.worker_pull(prepared.scope_id, allocation, prepared.lease.boot_id, deadline=deadline)
        return session.worker_pull(prepared.scope_id, allocation, prepared.lease.boot_id, deadline=deadline,
                                   admission=admission)
