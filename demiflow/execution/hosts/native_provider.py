"""Project original driver allocations onto authenticated native host sessions."""
from dataclasses import dataclass
import time

from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.resources.contracts import ResourceError, spec_hash
from demiflow.resources.placement_facts import WorkerAuthorityFacts, running_observation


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
    observed: dict | None = None


class NativeWorkerProvider(WorkerAuthorityFacts):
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
        self._work_authorities = {}

    def peer_control_host(self, host_id):
        from ..contracts.transport import PeerControlHost, valid_peer_ipv4
        session = self._sessions.get(host_id)
        if session is None or session.closed or not session.data_network:
            return None
        birth = session.observation
        if birth.host_id != host_id:
            raise DataflowError('FENCED', 'Native control session changed host')
        domain, address = session.data_network
        if not valid_peer_ipv4(address):
            return None
        return PeerControlHost(host_id, domain, address, birth.boot_id, birth.runtime_revision)

    def verifies_running_observation(self, scope_id, allocation_id, boot_id, observation, *, work_authority):
        """Use the same authenticated native session and original launch report."""
        if not running_observation(allocation_id, boot_id, observation, work_authority=work_authority):
            return False
        prepared, session = self._allocation(allocation_id)
        if prepared.scope_id != scope_id or prepared.lease.boot_id != boot_id:
            raise ResourceError('FENCED', 'Native observation differs from its original worker birth')
        original = prepared.observed
        if (session.closed or original is None or original.get('cleanup') == 'CONFIRMED'
                or prepared.normalization is None):
            return False
        if observation.get('provider_uid') != original.get('provider_uid'):
            raise ResourceError('FENCED', 'Native observation differs from its original provider birth')
        if (observation['effective_resources'] != prepared.normalization['effective']
                or original.get('phase') != 'RUNNING' or original.get('observation') != 'FRESH'):
            return False
        return not work_authority or self._work_authorized(scope_id, allocation_id, boot_id, observation)

    def device_host_feasible(self, host_id, profile):
        """Native currently admits CPU workers only on its authenticated hosts."""
        if host_id not in self._sessions:
            raise ResourceError('FENCED', 'Device host is outside the original native deployment')
        return not profile.requests.get('accelerators')

    def worker_argv(self, host_id):
        """Return the existing authenticated deployment's argv, never shell text."""
        if host_id not in self._sessions or host_id not in self._argv:
            raise ResourceError('FENCED', 'Worker host is outside the original native deployment')
        return self._argv[host_id]

    def original_host(self, host_id):
        observed = self._sessions[host_id].observation
        return observed.deployment_id, observed.host_id, observed.boot_id

    def verify_child_process_fact(self, allocation, *, intent_id, birth=None, exit_proof=None, bounds, deadline):
        """Use the original authenticated controller, never a driver-local path."""
        from dataclasses import asdict
        from ..contracts.worker_process import encode_child_process_fact, child_process_birth_digest
        prepared,session=self._allocation(allocation['allocation_id'])
        if prepared.scope_id!=allocation['scope_id']:
            raise DataflowError('FENCED','Native child probe differs from original allocation scope')
        result=session.verify_child_process(dict(scope_id=allocation['scope_id'],allocation_id=allocation['allocation_id'],
            worker_boot_id=prepared.lease.boot_id,provider_uid=allocation['document']['provider_uid'],intent_id=intent_id,
            birth=encode_child_process_fact(birth,bounds=bounds) if birth is not None else None,
            exit_proof=encode_child_process_fact(exit_proof,bounds=bounds) if exit_proof is not None else None,
            bounds=asdict(bounds)),deadline=deadline)
        expected=dict(verified=True,intent_id=intent_id,birth_digest=child_process_birth_digest(birth) if birth is not None else None)
        if result!=expected:
            raise DataflowError('FENCED','Native child verification reply differs from original request')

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
            'source_domains', 'store_domains', 'reclamation_binding',
        ) if key in carrier}
        if prepared.launch_context is not None and (
                prepared.scope_id != launch['scope_id'] or prepared.launch_context != projection):
            raise DataflowError('FENCED', 'Native worker launch changed after staging')
        prepared.scope_id = launch['scope_id']
        prepared.launch_context = projection

    def abort(self, allocation_id):
        self._prepared.pop(allocation_id, None)
        self._work_authorities.pop(allocation_id, None)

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
            prepared.observed = report
            return {key: value for key, value in report.items()
                    if key not in ('physical_identity', 'worker_boot_id', 'transport_facts')}
        # A lost response can be reconciled on the original boot. Opening a
        # fresh control channel never grants authority to create new work.
        if session.closed:
            session = session.reconnect(deadline=deadline)
            self._sessions[lease.host_id] = session
        result = session.ensure_absent(
            scope, allocation, worker_boot_id=lease.boot_id, provider_uid=document.get('provider_uid'),
            operation_id=operation_id,
            deadline=min(deadline, time.monotonic() + document['terminate_deadline_ms'] / 1000),
        )
        if result.get('cleanup') == 'CONFIRMED':
            prepared.observed = result
            self._work_authorities.pop(allocation, None)
        return result

    def send(self, allocation, message, *, deadline):
        prepared, session = self._allocation(allocation)
        session.worker_send(prepared.scope_id, allocation, prepared.lease.boot_id, message, deadline=deadline)

    def pull(self, allocation, *, deadline, admission=None):
        prepared, session = self._allocation(allocation)
        if admission is None:
            return session.worker_pull(prepared.scope_id, allocation, prepared.lease.boot_id, deadline=deadline)
        return session.worker_pull(prepared.scope_id, allocation, prepared.lease.boot_id, deadline=deadline,
                                   admission=admission)
