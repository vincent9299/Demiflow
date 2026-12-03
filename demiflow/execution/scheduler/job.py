"""One sealed job occupies one whole resource group until the provider proves exit."""
import time

from demiflow.resources.contracts import RESOURCE_PROTOCOL_VERSION, MutationContext, ResourcePlan, ResourceScope, WorkerRequest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.training_provider_io import verify_job_authority, job_provider_binding, released_gpu_seconds, observe_job_phase


class JobAllocation:
    def __init__(self, run, key, manager):
        self.run = run
        self.key = key
        self.scope_id = 'fit-' + key
        self.manager = manager
        scope = manager.state.scope(self.scope_id)
        if scope is not None:
            verify_job_authority(manager, scope, run, key)



    def _context(self, operation, revision):
        return MutationContext(RESOURCE_PROTOCOL_VERSION, self.scope_id, self.run.attempt,
                               self.run.fence, operation + '-' + self.key, revision)

    def admit(self, scheduler, occurrence, profile, launch, *, authority, timeout_ms):
        if type(timeout_ms) is not int or timeout_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Job admission requires a positive remaining deadline')
        scratch = profile.requests.get('scratch_bytes', 0)
        if scratch:
            from demiflow.execution.hosts.training_provider_io import job_scratch_capacity
            capacity = job_scratch_capacity(self.manager)
            if capacity is None:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Managed job deployment declares no scratch capacity')
            if type(capacity) is not int or not 0 <= capacity < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'Job scratch capacity must be finite nonnegative bytes')
            if scratch > capacity or scratch > self.run.limits['max_scratch_bytes']:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Managed job scratch exceeds original deployment or run capacity')
        host, budget = scheduler.place_job(occurrence, profile, self.key, provider=self.manager.provider)
        if 'scratch_bytes' in profile.requests:
            budget = {**budget, 'scratch_bytes': min(profile.requests['scratch_bytes'], self.run.limits['max_scratch_bytes'])}
        if host != 'local':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'The managed process carrier needs one local resource host')
        binding = job_provider_binding(self.manager, profile, authority)
        self.manager.state.open_scope(self.run.fence, ResourceScope(self.scope_id, self.run.ref.run_id,
                                      binding, self.scope_id, budget))
        request = WorkerRequest(self.key, self.key, profile, launch, provision_deadline_ms=timeout_ms)
        self.manager.apply(self._context('launch', 0), ResourcePlan(self.scope_id, (request,), ()))

    def accepted(self):
        if self.manager.state.scope(self.scope_id) is None:
            return False
        return self.manager.state.read_allocation(self.scope_id, self.key) is not None

    def allocated_gpu_seconds(self):
        if not self.manager.state.cleanup_complete(self.scope_id):
            return None
        row = self.manager.state.read_cleanup_allocation(self.scope_id, self.key)
        if not row['effective'].get('accelerators'):
            return 0.0
        return released_gpu_seconds(self.manager.provider, self.key, row['spec_hash'])

    def refresh(self, *, deadline, observe_only=False):
        if not observe_only:
            self.manager.reconcile_once(self.run.fence, deadline, 1)
        status = self.manager.state.read_allocation(self.scope_id, self.key)
        return observe_job_phase(self.manager.provider, self.scope_id, self.key, status, deadline=deadline)

    def retire(self, *, cancelled, timeout_ms):
        if type(timeout_ms) is not int or timeout_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Job retirement requires a positive remaining deadline')
        deadline = time.monotonic() + timeout_ms / 1000
        scope = self.manager.state.scope(self.scope_id)
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if scope['state'] == 'OPEN' and remaining_ms > 0:
            self.manager.close(self._context('release', scope['desired_revision']),
                dict(mode='ABANDON' if cancelled else 'DRAINED', engine_receipt_ref=self.key,
                     terminate_deadline_ms=remaining_ms, reason='job_cancelled' if cancelled else 'job_ended'))
        if time.monotonic() < deadline:
            self.manager.reconcile_once(self.run.fence, deadline, 1)
        return self.manager.state.cleanup_complete(self.scope_id)
