"""Closed read-only storage observations on the original Worker journal RPC."""
from demiflow.resources.contracts import _plain_mapping

from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _id, _digest, _uint

SCHEMA = 'demiflow.artifact_read.v1'
PURPOSE_FIELDS = ('allocation_scope_id', 'checkpoint_id', 'checkpoint_capture_id', 'operator_candidate_id')


def validate_artifact_read(value, *, identity=None):
    """Validate fixed query fields; this conveys no write or refund authority."""
    if _plain_mapping(value) is None:
        raise DataflowError('INVALID_CONTRACT', 'Artifact observation requires an inline mapping')
    if set(value) != {'schema', 'operation_id', 'kind', 'reservation_id', 'kernel_scope', 'purpose', 'timeout_ms'}:
        raise DataflowError('INVALID_CONTRACT', 'Artifact observation has unexpected fields')
    if value['schema'] != SCHEMA or value['kind'] not in ('staging_status', 'kernel_spill_usage'):
        raise DataflowError('INVALID_CONTRACT', 'Unknown original artifact observation')
    _digest(value['operation_id']); _uint(value['timeout_ms'], positive=True)
    purpose = value['purpose']
    if _plain_mapping(purpose) is None:
        raise DataflowError('INVALID_CONTRACT', 'Artifact observation requires its original purpose')
    if set(purpose) != set(PURPOSE_FIELDS):
        raise DataflowError('INVALID_CONTRACT', 'Artifact observation purpose has unexpected fields')
    for name in PURPOSE_FIELDS:
        if purpose[name] is not None:
            (_id if name == 'checkpoint_id' else _digest)(purpose[name])
    if (purpose['checkpoint_capture_id'] is not None and purpose['checkpoint_id'] is None
            or purpose['operator_candidate_id'] is not None and any(purpose[k] is not None
                for k in PURPOSE_FIELDS if k != 'operator_candidate_id')):
        raise DataflowError('FENCED', 'Artifact observation mixed original storage purposes')
    if value['kind'] == 'staging_status':
        _id(value['reservation_id'])
    elif value['reservation_id'] is not None or value['kernel_scope'] is None:
        raise DataflowError('INVALID_CONTRACT', 'Kernel usage needs its original scope only')
    if identity is not None and (identity.get('schema') != 'demiflow.dataflow_event.v4'
            or identity.get('payload_ref') is not None):
        raise DataflowError('FENCED', 'Artifact observation requires its original inline work event')


def decode_artifact_read(value, *, bounds, identity=None):
    """Detach the bounded request and authenticate nested scope coordinates."""
    value = _Budget(bounds, durable=False).copy(value)
    validate_artifact_read(value, identity=identity)
    if value['timeout_ms'] > bounds.timeout_ms:
        raise DataflowError('FENCED', 'Artifact observation enlarged the original time budget')
    if value['kernel_scope'] is not None:
        from .kernel_spill import freeze_kernel_spill_scope
        scope = freeze_kernel_spill_scope(value['kernel_scope'], bounds=bounds)
        if identity is not None and any(scope[name] != identity.get(name) for name in (
                'run_id', 'plan_revision', 'allocation_id', 'boot_id', 'work_id', 'assignment_epoch')):
            raise DataflowError('FENCED', 'Artifact observation changed original kernel ownership')
    return _freeze(value)


def checkpoint_purpose(value, *, action_id, bounds):
    """Project the same immutable capture coordinates for 15's original checks."""
    purpose = value['purpose']
    if purpose['operator_candidate_id'] is not None:
        return dict(action_id=action_id, operator_candidate_id=purpose['operator_candidate_id'], bounds=bounds)
    if purpose['checkpoint_id'] is not None:
        return dict(action_id=action_id, checkpoint_id=purpose['checkpoint_id'],
            checkpoint_capture_id=purpose['checkpoint_capture_id'],
            allocation_scope_id=purpose['allocation_scope_id'], bounds=bounds)
    return None


def decode_artifact_read_reply(value, request, *, bounds):
    """Validate the exact observation, including original inode or charge fields."""
    value = _Budget(bounds, durable=False).copy(value)
    _fields(value, ('operation_id', 'value'))
    if value['operation_id'] != request['operation_id']:
        raise DataflowError('FENCED', 'Artifact observation reply changed its original request')
    observed = value['value']
    if request['kind'] == 'kernel_spill_usage':
        from .kernel_spill import freeze_spill_usage
        return freeze_spill_usage(observed, bounds=bounds)
    if observed is None:
        return None
    if type(observed) not in (list, tuple) or len(observed) != 5 or type(observed[4]) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Staging observation requires its original fixed tuple')
    _id(observed[0]); _uint(observed[1]); _uint(observed[2])
    if observed[3] is not None:
        from .dataflow import ArtifactRef
        _fields(observed[3], ('digest', 'size_bytes', 'store_id', 'key', 'media_type'))
        if ArtifactRef(**observed[3]).store_id != observed[0]:
            raise DataflowError('FENCED', 'Staging publication changed original storage domain')
    return tuple(observed)
