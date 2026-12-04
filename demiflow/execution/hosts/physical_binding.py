"""08 authenticates an actual allocation; the sealed composition stays 04/07's."""
import hashlib
from dataclasses import asdict, replace

from ..contracts.dataflow_errors import DataflowError


def original_grant(endpoint, assignment, grant, raw):
    ref = assignment.lease.grant_ref
    if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
        raise DataflowError('FENCED', 'Original resource grant bytes changed')
    if 'composition_id' in grant:
        from demiflow.resources.contracts import ResourceProfile
        value = grant['composition_id']
        if type(value) is not str or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
            raise DataflowError('INVALID_CONTRACT', 'Original grant has an invalid composition identity')
        ResourceProfile(**grant['resource_profile'])
        if getattr(endpoint, '_binding_hold', None) is None:
            account = getattr(endpoint, '_control_residency', None)
            if account is None:
                raise DataflowError('UNKNOWN_EFFECT', 'Physical binding lacks its original control account')
            # Admit the actual original grant and fixed binding shell now.
            # The observed resource vector is unknown until K1; its exact
            # neutral-format peak grows this same hold before any frozen copy.
            from ..contracts.control_memory import owned_control_memory
            size = 65536 + len(raw) + 4 * owned_control_memory(grant,
                maximum=assignment.bounds.max_resident_bytes)
            held = account.acquire(size, lane='control')
            if held is None:
                raise DataflowError('CAPACITY_PENDING', 'Physical binding awaits original control credit', retryable=True)
            endpoint._binding_hold = held
            endpoint._binding_grant_bytes = size
    previous = endpoint._original_grant
    if previous is not None and grant != previous:
        raise DataflowError('FENCED', 'Original resource grant changed after staging')
    # This is the original artifact, never rewritten to the observed size.
    endpoint._original_grant = grant if 'composition_id' in grant else None


def retire_binding(endpoint):
    """Caller has proved no launch or actual physical retirement."""
    endpoint._original_grant = endpoint._physical_binding = None
    held = getattr(endpoint, '_binding_hold', None)
    if held is not None:
        held.release()
        endpoint._binding_hold = None


def bind_observation(endpoint, assignment, original, profile):
    grant = getattr(endpoint, '_original_grant', None)
    if grant is None or 'composition_id' not in grant:
        return  # Historical metadata is not promoted to an actual binding.
    from ..contracts.physical_composition import validate_assignment_physical_binding, physical_binding_format_bound
    observed = original['observation']
    actual = observed['effective_resources']
    required = profile['requests']
    sufficient = all(actual.get(k, 0) >= v for k, v in required.items() if k not in ('accelerators', 'custom'))
    devices = {v['type']: v['count'] for v in actual.get('accelerators', ())}
    sufficient &= all(devices.get(v['type'], 0) >= v['count'] for v in required.get('accelerators', ()))
    custom = actual.get('custom', {})
    sufficient &= all(k in custom and custom[k]['unit'] == v['unit'] and custom[k]['amount'] >= v['amount']
                      for k, v in required.get('custom', {}).items())
    if not sufficient:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Actual allocation is smaller than the original composition request')
    value = dict(schema='demiflow.physical_binding.v1',
        **{k: getattr(assignment, k) for k in ('run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'plan_revision')},
        controller_epoch=assignment.attempt, scope_id=endpoint._scope_id,
        allocation_id=endpoint._allocation_id, boot_id=endpoint._boot_id,
        grant_ref=asdict(assignment.lease.grant_ref), spec_hash=original['spec_hash'],
        observation_revision=observed['observation_revision'], composition_id=grant['composition_id'],
        effective_resources=actual)
    held = endpoint._binding_hold
    fee = physical_binding_format_bound(value, bounds=assignment.bounds)
    from ..contracts.control_memory import owned_control_memory
    previous = getattr(endpoint, '_physical_binding', None)
    old_bytes = (0 if previous is None else owned_control_memory(previous,
        maximum=assignment.bounds.max_resident_bytes))
    required_bytes = endpoint._binding_grant_bytes + old_bytes + fee['peak_bytes']
    if required_bytes > held.size and not held.grow(required_bytes - held.size):
        raise DataflowError('CAPACITY_PENDING', 'Actual binding awaits original control credit', retryable=True)
    # 16 proves its full copy/codec peak before constructing the frozen value.
    # The validation ceiling is the actual held account, not global Bounds.
    admitted = replace(assignment.bounds, max_resident_bytes=min(assignment.bounds.max_resident_bytes, held.size))
    value = validate_assignment_physical_binding(value, assignment=assignment, bounds=admitted)
    if previous is not None:
        # A fresh observation can advance while the same original admission is
        # retried. Preserve the original fact and its revision for equal replay.
        if any(value[k] != v for k, v in previous.items() if k != 'observation_revision') or value['observation_revision'] < previous['observation_revision']:
            raise DataflowError('FENCED', 'Physical binding changed without original retirement')
        return
    endpoint._physical_binding = value
