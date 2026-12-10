"""Observed browser isolation binding; command flags alone grant no capability."""
import hashlib
from .bounded_values import copied,encoded
from .local_boundary import _fields,_id,_uint,_digest,_freeze
from .dataflow_errors import DataflowError

CAPABILITY='isolated_http_v1'
POLICY='deny_external_v1'
SCHEMA='demiflow.browser_network_binding.v1'


def browser_network_policy_digest(*, bounds):
    """Stable policy identity, distinct from observed namespace/process evidence."""
    return hashlib.sha256(encoded(dict(policy=POLICY),bounds=bounds)).hexdigest()


def freeze_network_binding(value, *, bounds):
    """Freeze original intent/control metadata; 08 owns actual pre-exec isolation."""
    from .worker_process import validate_child_process_control
    value=copied(value,bounds=bounds)
    _fields(value,{'schema','child_intent','allocation_id','boot_id','policy','policy_digest','isolation_id','observation_revision'})
    if value['schema']!=SCHEMA or value['policy']!=POLICY:
        raise DataflowError('INVALID_CONTRACT','Unknown browser network policy/binding')
    for k in ('allocation_id','boot_id','isolation_id'):_id(value[k])
    _uint(value['observation_revision']);_digest(value['policy_digest'])
    validate_child_process_control('child_process_intent',value['child_intent'])
    if value['policy_digest']!=browser_network_policy_digest(bounds=bounds):
        raise DataflowError('FENCED','Browser binding changed its original network policy')
    return _freeze(value)


def validate_network_binding(value, *, birth, occurrence_id, bounds):
    """Bind an observed isolation fact to the same physical child and occurrence."""
    from .worker_process import ChildProcessBirth
    if type(birth) is not ChildProcessBirth:
        raise DataflowError('INVALID_CONTRACT','Network binding requires its original typed physical birth')
    value=freeze_network_binding(value,bounds=bounds)
    if (value['allocation_id']!=birth.allocation_id or value['boot_id']!=birth.boot_id
            or value['child_intent']['intent_id']!=birth.intent_id
            or value['child_intent']['occurrence_id']!=occurrence_id):
        raise DataflowError('FENCED','Browser network binding belongs to another original child')
    return value
