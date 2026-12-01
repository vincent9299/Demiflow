"""Search predicate state, adapted through the original operator state hooks."""
import functools
import inspect

from demiflow.execution.contracts.dataflow_errors import DataflowError


def predicate_policy(value):
    from demiflow.execution.compiler_support.operator_policy import (
        classify_operator_state, function_residency_kind, _resident_slots,
    )
    if value is None:
        return None, 'none', None
    owner = value
    while isinstance(owner, functools.partial):
        if vars(owner):
            return owner, 'nonrecoverable', 'Search predicate partial has unadapted wrapper state'
        owner = owner.func
    owner = owner.__self__ if inspect.ismethod(owner) else owner
    policy = classify_operator_state(owner, phase='declaration')
    if policy.mode == 'function':
        kind = function_residency_kind(value)
        if kind == 'nonrecoverable':
            return owner, kind, _resident_slots(value)[2]
        return owner, 'function_slots_v1' if kind == 'adapter' else 'none', None
    partial = value
    while isinstance(partial, functools.partial):
        if function_residency_kind(lambda: None, call_args=partial.args, call_kwargs=partial.keywords) != 'none':
            return owner, 'nonrecoverable', 'Search predicate actor has unadapted bound arguments'
        partial = partial.func
    if policy.mode in ('hooks', 'auto_json'):
        return owner, policy.mode, None
    return owner, 'nonrecoverable', policy.reason or 'Search predicate requires a semantic state adapter'


def semantic_state(actor):
    _, mode, _ = predicate_policy(actor.when)
    return mode if mode in ('none', 'nonrecoverable') else 'adapter'


class SearchPredicateState:
    def __init__(self, predicate, binding, *, maximum):
        self.predicate, self.binding, self.maximum = predicate, binding, maximum
        _, mode, reason = predicate_policy(predicate)
        if mode == 'nonrecoverable':
            binding.mark_restriction(reason)

    async def snapshot(self):
        owner, mode, reason = predicate_policy(self.predicate)
        if mode == 'nonrecoverable':
            raise DataflowError('INCOMPATIBLE_HISTORY', reason)
        value = None
        if mode == 'function_slots_v1':
            value = self.binding.snapshot_function(self.predicate, max_bytes=self.maximum)
        elif mode == 'auto_json':
            value = self.binding.snapshot_instance(owner, max_bytes=self.maximum)
        elif mode == 'hooks':
            value = owner.snapshot_state()
            if inspect.isawaitable(value):
                value = await value
        return {'schema': 'demiflow.search_predicate_state.v1', 'mode': mode, 'value': value}

    async def restore(self, image):
        owner, mode, reason = predicate_policy(self.predicate)
        if mode == 'nonrecoverable':
            raise DataflowError('INCOMPATIBLE_HISTORY', reason)
        if (type(image) is not dict or set(image) != {'schema', 'mode', 'value'}
                or image['schema'] != 'demiflow.search_predicate_state.v1' or image['mode'] != mode
                or mode == 'none' and image['value'] is not None):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Search predicate state owner or adapter differs')
        if mode == 'function_slots_v1':
            self.binding.restore_function(self.predicate, image['value'], max_bytes=self.maximum)
        elif mode == 'auto_json':
            self.binding.restore_instance(owner, image['value'], max_bytes=self.maximum)
        elif mode == 'hooks':
            value = owner.restore_state(image['value'])
            if inspect.isawaitable(value):
                await value
