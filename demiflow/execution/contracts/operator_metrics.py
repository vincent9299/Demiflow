"""Bounded additive operator observations; never billing or recovery authority."""
import math
import re

from .dataflow_errors import DataflowError


def validated_operator_metrics(value):
    """Copy at most 32 finite nonnegative counters from a trusted adapter."""
    if (type(value) is not dict or len(value) > 32 or any(
            type(key) is not str or re.fullmatch(r'[a-z][a-z0-9_.]{0,63}', key) is None
            or type(number) not in (int, float) or not 0 <= number <= 2**63 - 1
            or not math.isfinite(number) for key, number in value.items())):
        raise DataflowError('INVALID_CONTRACT', 'Invalid bounded operator metrics')
    return dict(value)
