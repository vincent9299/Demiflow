"""Passive lease renewal request and actual-application reply on original K3."""
from .dataflow_errors import DataflowError

RENEW_SCHEMA = 'demiflow.worker_lease_renew.v1'
RENEWED_SCHEMA = 'demiflow.worker_lease_renewed.v1'
_IDENTITY = ('operation_id', 'run_id', 'attempt', 'fence', 'allocation_id', 'boot_id')
_REQUEST = frozenset(('schema', 'kind', *_IDENTITY, 'previous_expires_at_ms', 'expires_at_ms'))


def _validate(value, *, reply):
    from demiflow.resources.contracts import _plain_mapping
    from .dataflow import _ident, _int, CONTROL_INT_MAX
    expected = _REQUEST | ({'applied_expires_at_ms'} if reply else set())
    if (_plain_mapping(value) is None or value.keys() != expected
            or value['schema'] != (RENEWED_SCHEMA if reply else RENEW_SCHEMA)
            or value['kind'] != ('lease_renewed' if reply else 'renew_lease')):
        raise DataflowError('INVALID_CONTRACT', 'Unknown or missing original lease renewal field')
    for name in _IDENTITY:
        if name == 'attempt':
            _int(value[name], 'Lease attempt', maximum=CONTROL_INT_MAX)
        else:
            _ident(value[name], 'Lease ' + name)
    for name in ('previous_expires_at_ms', 'expires_at_ms'):
        _int(value[name], 'Lease ' + name, maximum=CONTROL_INT_MAX)
    if value['expires_at_ms'] <= value['previous_expires_at_ms']:
        raise DataflowError('INVALID_CONTRACT', 'Lease renewal must name a strictly later original target')
    if reply:
        _int(value['applied_expires_at_ms'], 'Applied lease expiry', maximum=CONTROL_INT_MAX)
        if value['applied_expires_at_ms'] != value['expires_at_ms']:
            raise DataflowError('FENCED', 'Lease reply did not actually apply the requested target')


def decode_lease_renewal(value, *, bounds):
    """Freeze an original renewal; the worker must still prove unexpired grant."""
    from .local_boundary import _Budget, _freeze
    value = _Budget(bounds, durable=False).copy(value)
    _validate(value, reply=False)
    return _freeze(value)


def encode_lease_renewal(*, operation_id, run_id, attempt, fence, allocation_id, boot_id,
                         previous_expires_at_ms, expires_at_ms, bounds):
    """Encode the exact old/target expiry once, without extending any authority."""
    from .dataflow import thaw_json
    value = dict(schema=RENEW_SCHEMA, kind='renew_lease', operation_id=operation_id,
        run_id=run_id, attempt=attempt, fence=fence, allocation_id=allocation_id, boot_id=boot_id,
        previous_expires_at_ms=previous_expires_at_ms, expires_at_ms=expires_at_ms)
    return thaw_json(decode_lease_renewal(value, bounds=bounds))


def encode_lease_renewed(command, *, applied_expires_at_ms, bounds):
    """Describe the actual result for that same operation; sending is not ACK."""
    from .dataflow import thaw_json
    value = thaw_json(decode_lease_renewal(command, bounds=bounds))
    value.update(schema=RENEWED_SCHEMA, kind='lease_renewed', applied_expires_at_ms=applied_expires_at_ms)
    _validate(value, reply=True)
    from .recovery_contract import document
    document(value, maximum=bounds.max_control_bytes)
    return value


def decode_lease_renewed(value, *, command, bounds):
    """Authenticate reply fields against the exact request, including old expiry."""
    from .local_boundary import _Budget, _freeze
    request = decode_lease_renewal(command, bounds=bounds)
    value = _Budget(bounds, durable=False).copy(value)
    _validate(value, reply=True)
    if any(value[name] != request[name] for name in (*_IDENTITY, 'previous_expires_at_ms', 'expires_at_ms')):
        raise DataflowError('FENCED', 'Lease reply belongs to a different original renewal')
    return _freeze(value)
