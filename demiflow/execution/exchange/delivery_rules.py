"""Pure cumulative receipt checks for Driver and Worker owned deliveries."""
from ..contracts.dataflow_errors import DataflowError


def check_prefix(previous, rows, was_admitted, was_released, consumed_rows, admitted, released):
    if (type(consumed_rows) is not int or not previous <= consumed_rows <= rows
            or type(admitted) is not bool or type(released) is not bool
            or released and not admitted or was_admitted and not admitted
            or was_released and not released):
        raise DataflowError('INVALID_CONTRACT', 'delivery acknowledgement is not a monotonic prefix')
