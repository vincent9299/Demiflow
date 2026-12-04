"""One borrowed original artifact view for all spool ports and their algorithm."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


class KernelSpillServices:
    __slots__ = ('_original', 'store', 'kernel_spill_scope')

    def __init__(self, original, store, scope):
        self._original, self.store, self.kernel_spill_scope = original, store, scope

    def __getattr__(self, name):
        return getattr(self._original, name)


def bind_kernel_spill(services, *, occurrence):
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope, validate_kernel_spill_scope
    assignment, work = services.assignment, services.work
    stage = next((s for s in assignment.stages if s.stage_id == work.stage_id), None)
    if stage is None or occurrence not in stage.occurrences:
        raise DataflowError('FENCED', 'Kernel spill lacks its original sealed stage occurrence')
    shares = stage.kernel_spill_bytes
    if shares is None or occurrence not in shares:
        return services, False
    maximum = shares[occurrence]
    value = dict(schema='demiflow.kernel_spill_scope.v1',
        **{key: getattr(assignment, key) for key in ('run_id','action_id','plan_id','plan_revision')},
        allocation_id=assignment.lease.allocation_id, boot_id=assignment.lease.boot_id,
        work_id=work.work_id, assignment_epoch=services.assignment_epoch,
        stage_id=stage.stage_id, occurrence_id=occurrence, kernel_spill_bytes=maximum)
    scope = make_kernel_spill_scope(value, bounds=services.bounds)
    validate_kernel_spill_scope(scope, assignment=assignment, work=work,
        assignment_epoch=services.assignment_epoch, occurrence_id=occurrence,
        kernel_spill_bytes=maximum, bounds=services.bounds)
    store = services.store.for_kernel_spill(scope, bounds=services.bounds)
    return KernelSpillServices(services, store, scope), bool(maximum)


def spool_operation_id(services, *, port, segment):
    from demiflow.execution.contracts.recovery_contract import identity
    scope = services.kernel_spill_scope
    # The original slot, not a fresh UUID or body hash, is the retry identity.
    # 14/15 compare immutable operation contents and retain unknown staging.
    return identity(['kernel-input-spool-v1', scope['scope_id'], port, segment])
