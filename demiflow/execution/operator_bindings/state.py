"""Semantic state at the common operator boundary, without checkpoint authority.

The worker retains its invocation window, original owner loop and encoded image.
These functions interpret the operator's state only; they neither save a cut nor
obtain a run, journal, artifact store or execution grant.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError


def snapshot_ready(state_owner, *, spec, pending=False):
    """Whether the original semantic owner can be frozen at this call boundary.

    The caller has already checked actual instance lifecycle. Pending calls need
    the existing trusted row-local recovery adapter; arbitrary mutable owners
    must drain. This query never calls a business snapshot hook or performs I/O.
    """
    facts = spec.configuration.get('execution_contract', {})
    mode = facts.get('snapshot_mode')
    if mode in {'versioned', 'unsupported'}:
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                           'Operator has no registered stable snapshot for ' + mode)
    if mode not in {'none', 'quiescent'}:
        raise DataflowError('INVALID_CONTRACT', 'Operator lacks its sealed snapshot mode')
    if not pending:
        return True
    if mode == 'quiescent':
        return False
    from .checkpoint import pending_image_capability
    fact = pending_image_capability(spec)
    if fact is None:
        # This proves semantic state only. The worker separately requires a
        # complete original pending-input image before capturing active calls.
        return True
    if not fact['snapshot_pending']:
        return False
    if state_owner is None:
        return True  # An unused slot has no live mutable semantic owner.
    from demiflow.embeddings.runtime import EmbeddingActor
    from demiflow.operator_llm.runtime import PromptActor, AsyncOperatorLLMRuntime
    from .dataflow_model_journal import RemoteEmbeddingRecovery, RemotePromptRecovery
    # Only the exact bound platform adapter can prove an active call is
    # row-local. An arbitrary owner property is neither a passive query nor a
    # recovery capability, even if it has a familiar attribute name.
    if type(state_owner) is EmbeddingActor:
        recovery = state_owner._native_recovery
        expected = RemoteEmbeddingRecovery
    elif type(state_owner) is PromptActor and type(state_owner._runtime) is AsyncOperatorLLMRuntime:
        recovery = vars(state_owner._runtime).get('native_recovery')
        expected = RemotePromptRecovery
    else:
        return False
    return (type(recovery) is expected and recovery.actor is state_owner
            and recovery.row_local is True)


def _shared_state_member(shared_adapter, shared_binding, occurrence, max_bytes):
    """Validate the original local adapter/binding before any semantic hook."""
    from collections.abc import Mapping
    from .shared_cache_state import SharedCacheState
    if shared_binding is None:
        if shared_adapter is not None:
            raise DataflowError('INVALID_CONTRACT', 'Shared adapter requires its original binding')
        return None
    if (not isinstance(shared_binding, Mapping)
            or occurrence not in shared_binding.get('members', ())
            or shared_binding.get('owner') not in shared_binding['members']
            or shared_binding.get('state_owner') not in shared_binding['members']):
        raise DataflowError('INVALID_CONTRACT', 'Shared state requires its original member binding')
    if shared_adapter is not None and (
            type(shared_adapter) is not SharedCacheState or shared_adapter.binding != shared_binding
            or shared_adapter.maximum is None or shared_adapter.maximum > max_bytes):
        raise DataflowError('INVALID_CONTRACT', 'Shared state adapter or original window differs')
    return shared_binding['state_owner']


def freeze_state(state_owner, *, max_bytes, occurrence, resolve,
                 function_slots, mark_restriction, shared_adapter=None, shared_binding=None,
                 require_recoverable=False, detach=True):
    """Return the original bounded semantic image, invoking a hook only once.

    ``resolve`` runs on the owner's existing loop. The worker keeps the safe
    boundary until the returned value and its own progress are encoded together;
    a hook's mutable return value is not a detached background checkpoint.
    ``require_recoverable`` rejects missing or reserved adapters before calling
    a hook. The caller separately reserves and measures the complete image.
    ``detach=False`` borrows plain fields only until the caller encodes the
    complete immutable image under that same safe boundary.
    """
    if type(require_recoverable) is not bool or type(detach) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Recovery requirement must be boolean')
    shared_owner = _shared_state_member(shared_adapter, shared_binding, occurrence, max_bytes)
    if shared_owner is not None and occurrence != shared_owner:
        return {'mode': 'shared_owner', 'owner': shared_owner}
    if shared_adapter is not None:
        return resolve(shared_adapter.snapshot())
    from demiflow.execution.compiler_support.operator_policy import classify_operator_state
    from demiflow.execution.kernels.operator_state import snapshot_auto_state
    policy = classify_operator_state(state_owner, phase='instance')
    if require_recoverable:
        from demiflow.execution.compiler_support.operator_policy import _passive_attribute
        if policy.mode not in ('function', 'hooks', 'auto_json') or any(
                _passive_attribute(state_owner, name) is not None
                for name in ('__demiflow_snapshot__', '__demiflow_restore__')):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent state requires its original semantic adapter')
    snapshot = getattr(state_owner, '__demiflow_snapshot__', None)
    if snapshot is not None:
        return {'mode': 'adapter', 'value': resolve(snapshot())}
    if policy.mode == 'function':
        from demiflow.execution.kernels.task_scope import snapshot_resident_function
        target, args, kwargs = function_slots()
        state = snapshot_resident_function(target, call_args=args, call_kwargs=kwargs,
                                            max_bytes=max_bytes, occurrence=occurrence, detach=detach)
        if state['mode'] == 'nonrecoverable':
            if require_recoverable:
                raise DataflowError('UNSUPPORTED_CAPABILITY', state['reason'])
            mark_restriction(state['reason'])
        return state
    if policy.mode == 'hooks':
        from demiflow.data.result_cache import CacheCall
        if isinstance(state_owner, CacheCall):
            restriction = state_owner.validate_runtime_state()
            if restriction is not None:
                mark_restriction(restriction)
        return {'mode': 'hooks', 'value': resolve(state_owner.snapshot_state())}
    if policy.mode == 'auto_json':
        return {'mode': 'plain_json', 'value': snapshot_auto_state(
            state_owner, max_bytes=max_bytes, occurrence=occurrence, detach=detach)}
    reason = policy.reason or 'state adapter missing'
    mark_restriction(reason)
    return {'mode': 'nonrecoverable', 'reason': reason}


def validate_state_image(state_owner, state, *, spec, progressed):
    """Reject an old missing domain snapshot without granting replay or writing it."""
    if spec.kind != 'prompt' or state is not None or not progressed:
        return
    recovery = getattr(getattr(state_owner, '_runtime', None), 'native_recovery', None)
    if any(callable(getattr(predicate, 'snapshot_state', None))
           for predicate in getattr(recovery, 'semantic_owners', ())):
        raise DataflowError('INCOMPATIBLE_HISTORY',
                           'Original checkpoint lacks prompt predicate state. Start a new run.')


def restore_state(state_owner, value, *, max_bytes, occurrence, resolve,
                  function_slots, task_rows=False, shared_adapter=None, shared_binding=None, adopt=False):
    """Restore only semantic state on the original owner after image validation.

    The caller admits simultaneous restore memory first and restores invocation
    ordinals and input/output windows separately. This port cannot restart work,
    reconstruct a bill, or turn an unsupported old state into a fresh run.
    ``adopt=True`` consumes fields from the caller's private decoded image;
    no live callback or external observer may still own that tree.
    """
    if type(adopt) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'State adoption must be boolean')
    shared_owner = _shared_state_member(shared_adapter, shared_binding, occurrence, max_bytes)
    if shared_owner is not None and occurrence != shared_owner:
        if value != {'mode': 'shared_owner', 'owner': shared_owner}:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Shared non-owner image differs')
        return
    if shared_adapter is not None:
        return resolve(shared_adapter.restore(value))
    mode = value['mode']
    if mode == 'nonrecoverable':
        raise DataflowError('INCOMPATIBLE_HISTORY', 'actor state cannot resume: ' + value['reason'])
    if mode == 'plain_json':
        from demiflow.execution.kernels.operator_state import restore_auto_state
        restore_auto_state(state_owner, value['value'], max_bytes=max_bytes, occurrence=occurrence, adopt=adopt)
    elif mode == 'function_slots_v1':
        from demiflow.execution.kernels.task_scope import restore_resident_function
        target, args, kwargs = function_slots()
        restore_resident_function(target, value, call_args=args, call_kwargs=kwargs,
                                  max_bytes=max_bytes, occurrence=occurrence, adopt=adopt)
    elif mode == 'task_function' and task_rows:
        from demiflow.execution.kernels.task_scope import restore_function
        restore_function(state_owner, value, max_bytes=max_bytes, occurrence=occurrence)
    elif mode in ('adapter', 'hooks', 'auto_json'):
        name = 'restore_state' if mode == 'hooks' else '__demiflow_restore__'
        restore = getattr(state_owner, name, None)
        if restore is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'actor restore adapter is absent')
        resolve(restore(value['value']))
    else:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'unknown actor state image mode')
