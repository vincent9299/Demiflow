"""Closed, reference-free kernel counters sharing their local head's lifetime."""
from .dataflow_errors import DataflowError
from .local_boundary import _fields, _id, _digest, _uint


PURE_SCHEMA = 'demiflow-kernel-image-pure-drained-v1'
PURE_BYTES = 8192
_FIELDS = ('schema_version', 'kind', 'occurrence_id', 'partition_id', 'native_work_id',
           'config_digest', 'output_cursor', 'batch_ordinal', 'call_ordinal', 'operator_inputs')


def validate_compact_kernel(image, *, candidate):
    """Validate exact drained counters, with no state, Records or hidden roots.

    The containing manifest already admitted and detached this JSON tree.
    Task state, active calls, partial batches and all other kernel images keep
    their original typed artifact format.
    """
    _fields(image, _FIELDS)
    if image['schema_version'] != PURE_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Inline kernel requires its original drained format')
    for name in ('kind', 'occurrence_id', 'partition_id', 'native_work_id'):
        _id(image[name])
    _digest(image['config_digest'])
    for name in ('output_cursor', 'batch_ordinal', 'call_ordinal'):
        _uint(image[name])
    inputs = image['operator_inputs']
    _fields(inputs, ('version', 'batch'))
    if type(inputs['version']) is not int or inputs['version'] != 1 or inputs['batch'] not in ([], ()):
        raise DataflowError('INVALID_CONTRACT', 'Inline kernel cannot omit original pending inputs')
    unit, origin = candidate['unit'], candidate['origin']
    if (unit['scope_kind'] != 'partition' or image['occurrence_id'] != unit['occurrence_id']
            or image['partition_id'] != unit['partition_id'] or image['native_work_id'] != origin['work_id']):
        raise DataflowError('FENCED', 'Inline kernel differs from its original unit or work')
    return image


def compact_kernel_image(raw, *, candidate, bounds):
    """Project an already captured small pure image, or keep its old format.

    The caller admits the original state-codec decode workspace before this
    operation. Only the closed reference-free format can join a manifest.
    """
    if len(raw) > min(PURE_BYTES, bounds.max_state_bytes):
        return None
    from .state_codec import loads
    image = loads(raw, max_bytes=min(PURE_BYTES, bounds.max_state_bytes))
    if type(image) is not dict or image.get('schema_version') != PURE_SCHEMA or set(image) != set(_FIELDS):
        return None
    return validate_compact_kernel(image, candidate=candidate)
