"""Neutral confirmed material references projected by the common WriteOp."""
from .dataflow import ArtifactRef
from .dataflow_errors import DataflowError
from .recovery_contract import identifier

MATERIAL_SCHEMA = 'demiflow.write-material.v1'
ROW_SCHEMA = 'demiflow.write-material-row.v1'
FIELDS = frozenset({'schema', 'material_ref', 'rows', 'origin', 'run_id', 'action_id', 'sink_id'})


def material_reference(value, *, row=False):
    """Validate only identity/format; this does not confer storage or ACK authority."""
    fields = FIELDS | {'index'} if row else FIELDS
    if (type(value) is not dict or set(value) != fields
            or value['schema'] != (ROW_SCHEMA if row else MATERIAL_SCHEMA)
            or type(value['rows']) is not int or not 0 < value['rows'] <= 65536
            or type(value['material_ref']) is not dict):
        raise DataflowError('CORRUPT_ARTIFACT', 'Write material has an unknown closed reference shape')
    for field in ('origin', 'run_id', 'action_id', 'sink_id'):
        identifier(value[field])
    try:
        ref = ArtifactRef(**value['material_ref'])
    except (TypeError, ValueError) as error:
        raise DataflowError('CORRUPT_ARTIFACT', 'Write material has an invalid artifact reference') from error
    if ref.media_type not in {'application/x-demiflow-records-v3',
                              'application/x-demiflow-material-records.v1'}:
        raise DataflowError('CORRUPT_ARTIFACT', 'Write material differs from its original Record carrier')
    if row and (type(value['index']) is not int or not 0 <= value['index'] < value['rows']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Write material ordinal is outside selected members')
    return ref


def selected_material_reference(value, index):
    """Fix one selected member ordinal without copying the material body."""
    material_reference(value)
    result = dict(value, schema=ROW_SCHEMA, index=index)
    material_reference(result, row=True)
    return result
