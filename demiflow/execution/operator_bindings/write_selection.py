"""Write selection belongs to the ordinary operator semantic state owner."""
from demiflow.execution.contracts.dataflow_errors import DataflowError


class WriteSelection:
    def __init__(self, *, when, target):
        from demiflow.data.plan import CallableSpec
        # target stays a cold declaration in the sealed program. Only 12 binds it.
        self.when = CallableSpec.create(when).instantiate()
        self.state = None

    def bind_state(self, binding, maximum):
        from .predicate_state import PredicateState, predicate_policy
        if predicate_policy(self.when)[1] == 'function_slots_v1':
            from demiflow.execution.kernels.task_scope import clone_resident_function
            self.when = clone_resident_function(self.when, max_bytes=maximum)
        self.state = PredicateState(self.when, binding, maximum=maximum,
                                   schema='demiflow.write_predicate_state.v1')

    async def __call__(self, row):
        import inspect
        value = self.when(row)
        if inspect.isawaitable(value):
            value = await value
        if type(value) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Write selection must return bool')
        return value

    async def snapshot_state(self):
        return await self.state.snapshot()

    async def restore_state(self, image):
        await self.state.restore(image)


def write_declaration(operation, *, custom_target):
    from demiflow.data.plan import CallableSpec
    # Built-in targets already have their complete cold declaration in12's
    # sealed kernel configuration. A selector Worker never needs that target
    # class. Custom targets still use this original program as12's carrier.
    target = operation.target if custom_target else None
    return (None if operation.when is None else CallableSpec.create(WriteSelection,
            fn_constructor_kwargs={'when': operation.when, 'target': target}))


def write_state(operation):
    from .predicate_state import predicate_policy
    _, mode, _ = predicate_policy(operation.when)
    return mode if mode in ('none', 'nonrecoverable') else 'adapter'
