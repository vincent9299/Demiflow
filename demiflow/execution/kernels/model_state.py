"""Model state implementation."""
from __future__ import annotations

import json
from demiflow.execution.contracts.dataflow import ArtifactRef, CallableInstance, RuntimeServices
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import _json_config
from demiflow.operator_llm.journal import canonical


def _state_hooks(instance):
    snapshot = getattr(instance, 'snapshot_state', None)
    restore = getattr(instance, 'restore_state', None)
    if (snapshot is None) != (restore is None):
        raise DataflowError('INVALID_CONTRACT', 'Actor state hooks must be paired (snapshot_state/restore_state)')
    return snapshot, restore

def _business_state(instance):
    # Public business attributes only; private runtime resources (locks/pools/
    # clients/astart Tasks) are rebuilt locally and never sealed or erased.
    state = {}
    for name, value in vars(instance).items():
        if name.startswith('_') or callable(value):
            continue
        state[name] = _json_config(value)
    return state

def _read_state(ref: ArtifactRef, services: RuntimeServices):
    data = b''.join(services.store.read(ref, max_bytes=services.bounds.max_state_bytes))
    if len(data) > services.bounds.max_state_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Actor state exceeds the state byte budget')
    return json.loads(data)

def restore_actor_state(instance: CallableInstance, *, ref: ArtifactRef | None, services: RuntimeServices) -> None:
    _snapshot, restore = _state_hooks(instance)
    if ref is None:
        return
    state = _read_state(ref, services)
    if restore is not None:
        restore(state)
        return
    for name, value in state.items():
        setattr(instance, name, value)

def snapshot_actor_state(instance: CallableInstance, *, services: RuntimeServices) -> ArtifactRef:
    snapshot, _restore = _state_hooks(instance)
    # Post-construction check of the real instance, not a class exemption.
    state = snapshot() if snapshot is not None else _business_state(instance)
    encoded = canonical(state).encode('utf-8')
    if len(encoded) > services.bounds.max_state_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Actor state exceeds the state byte budget')
    return services.store.put(iter([encoded]), max_bytes=services.bounds.max_state_bytes,
                              media_type='application/json')
