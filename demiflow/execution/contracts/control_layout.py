"""Frozen original driver-C partition; 07 alone computes its actual lane formula."""
from .bounded_values import copied
from .local_boundary import _fields,_uint,_freeze
from .dataflow_errors import DataflowError

SCHEMA='demiflow.control_budget_layout.v2'
_FIELDS={'schema','capacity_bytes','raw_window_bytes','operation_bytes','completion_peak_bytes',
         'control_retained_bytes','completion_bytes','failure_bytes','ingress_bytes','optional_bytes'}


def freeze_control_layout(value, *, bounds):
    """Admit the sealed exact lanes, never infer a physical resource grant."""
    value=copied(value,bounds=bounds);_fields(value,_FIELDS)
    if value['schema']!=SCHEMA:raise DataflowError('INVALID_CONTRACT','Unknown control layout')
    for k in _FIELDS-{'schema'}:_uint(value[k])
    used=sum(value[k] for k in ('operation_bytes','completion_bytes','failure_bytes','ingress_bytes','optional_bytes'))
    if (value['capacity_bytes']>bounds.max_resident_bytes or used>value['capacity_bytes']
            or value['completion_bytes']<value['completion_peak_bytes']
            or value['capacity_bytes']-used<value['control_retained_bytes']):
        raise DataflowError('BUDGET_EXCEEDED','Control layout does not fit its original total or proven peaks')
    return _freeze(value)
