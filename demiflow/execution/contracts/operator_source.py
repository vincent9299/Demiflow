"""Source unit grants carried by the original work-bound resume command."""
from .dataflow_errors import DataflowError
from .execution_shares import decode_source_window_grant
from .local_boundary import _Budget, _digest, _fields, _freeze

SCHEMA = 'demiflow.operator_source_credits.v1'


def decode_operator_source_credits(value, *, bounds):
    """Detach a bounded grant list without authenticating or funding any unit.

    The enclosing original work command supplies execution identity. 09 must
    additionally match every occurrence/split to its sealed source owner.
    Empty means no new permission; it never revokes an existing live grant.
    """
    budget = _Budget(bounds, durable=False)
    value = budget.copy(value)
    _fields(value, ('schema', 'units'))
    if value['schema'] != SCHEMA:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown operator source credit protocol')
    units = budget.items(value['units'])
    if len(units) > bounds.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source credits exceed the sealed unit envelope')
    seen = set()
    for item in units:
        _fields(item, ('occurrence_id', 'split_id', 'grant'))
        _digest(item['occurrence_id']); _digest(item['split_id'])
        key = item['occurrence_id'], item['split_id']
        if key in seen:
            raise DataflowError('FENCED', 'Source credits repeat an original unit')
        seen.add(key)
        decode_source_window_grant(item['grant'], bounds=bounds)
    return _freeze(value)
