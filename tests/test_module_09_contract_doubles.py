"""Test-only14 kernel view under the frozen shared-spill v1 contract.

No production fallback. The real backing store still writes/authenticates files;
this double models the absent14/15 scope wire, quota and unknown-operation port.
It must never be reported as real shared-journal integration evidence.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.kernel_spill import freeze_kernel_spill_scope


class KernelStore:
    def __init__(self, original, scope, bounds):
        self.original = original
        self.scope = freeze_kernel_spill_scope(scope, bounds=bounds)
        self.operations = {}
        self.charged = 0
        self.fail_after_write = False
        self.revision = 0

    def for_kernel_spill(self, scope, *, bounds):
        if freeze_kernel_spill_scope(scope, bounds=bounds) != self.scope:
            raise DataflowError('FENCED', 'Changed original kernel scope')
        return self

    def put(self, chunks, *, max_bytes, media_type, operation_id):
        if not operation_id:
            raise DataflowError('INVALID_CONTRACT', 'Original kernel operation is required')
        raw = b''.join(chunks)
        if len(raw) > max_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Original operation exceeded its bound')
        before = self.operations.get(operation_id)
        if before is not None:
            if before[:3] != (raw, max_bytes, media_type):
                raise DataflowError('FENCED', 'Original retry changed immutable content')
            return before[3]
        if self.charged + max_bytes > self.scope['kernel_spill_bytes']:
            raise DataflowError('BUDGET_EXCEEDED', 'Original shared kernel spill cap')
        self.charged += max_bytes
        self.revision += 1
        ref = self.original.put(iter((raw,)), max_bytes=max_bytes, media_type=media_type)
        self.operations[operation_id] = (raw, max_bytes, media_type, ref)
        if self.fail_after_write:
            self.fail_after_write = False
            raise TimeoutError('Original publication reply lost')
        return ref

    def close(self):
        self.closed=True

    def retain_closure(self, ref, *, owner):
        from types import SimpleNamespace
        method=getattr(self.original,'retain_closure',None)
        if method is not None:return method(ref,owner=owner)
        self.original.retain(ref,owner=owner)
        return SimpleNamespace(present=True)

    def release_closure(self, ref, *, owner):
        from types import SimpleNamespace
        method=getattr(self.original,'release_closure',None)
        if method is not None:return method(ref,owner=owner)
        self.original.release(ref,owner=owner)
        return SimpleNamespace(present=None)

    def __getattr__(self, name):
        return getattr(self.original, name)


def spill_services(store, bounds, maximum):
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
    from demiflow.execution.worker.kernel_spill import KernelSpillServices
    scope = make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',
        run_id='run', action_id='action', plan_id='f'*64, plan_revision=1,
        allocation_id='allocation', boot_id='boot', work_id='e'*64, assignment_epoch=1,
        stage_id='stage', occurrence_id='d'*64, kernel_spill_bytes=maximum), bounds=bounds)
    view = KernelStore(store, scope, bounds)
    return KernelSpillServices(NS(bounds=bounds, check_stop=lambda:None), view, scope)


def bind_spill_fixture(services, occurrence, maximum):
    """Supply the original sealed scope to a09 consumer test, never production."""
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
    assignment=services.assignment;stage=assignment.stages[0]
    stage.kernel_spill_bytes={occurrence:maximum}
    assignment.run_id='run';assignment.action_id='action';assignment.plan_id='f'*64
    assignment.plan_revision=1;assignment.lease=NS(allocation_id='allocation',boot_id='boot')
    scope=make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',
        run_id='run',action_id='action',plan_id='f'*64,plan_revision=1,
        allocation_id='allocation',boot_id='boot',work_id=services.work.work_id,
        assignment_epoch=services.assignment_epoch,stage_id=services.work.stage_id,
        occurrence_id=occurrence,kernel_spill_bytes=maximum),bounds=services.bounds)
    services.store=KernelStore(services.store,scope,services.bounds)
    return services
