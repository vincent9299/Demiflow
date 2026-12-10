"""Passive declaration checks shared by batch APIs and static inspection."""
from __future__ import annotations

import math

from .execution_contract import normalize_batch_format


def validate_request_policy(reference):
    """Check a passive policy name; controlled request capability is compiled."""
    if reference is not None and (type(reference) is not str or not 1 <= len(reference) <= 256
                                  or reference.strip() != reference):
        raise ValueError('request_policy must be a nonempty bounded name or None')


def batch_options(arguments, *, described_catch=False):
    """Validate bounded batch policy without invoking the callback or a source.

    ``rows`` retains the former batch_map row-list input. Other formats keep
    the existing column batch conversion. Fixed members may never be split to
    make an over-budget batch fit; row_independent permits, but does not demand,
    regrouping. A request policy is a name, not an adaptive-control dictionary.
    """
    from .plan import _validate_execution_limits
    values = dict(arguments)
    size = values.get('batch_size')
    if size is not None and (type(size) is not int or size <= 0):
        raise ValueError('map_batches batch_size must be a positive integer or None')
    values['batch_format'] = ('rows' if values.get('batch_format') == 'rows' else
                              normalize_batch_format(values.get('batch_format')))
    if type(values.get('zero_copy_batch', False)) is not bool:
        raise TypeError('map_batches zero_copy_batch must be boolean')
    if values.get('batch_semantics', 'batch_dependent') not in ('batch_dependent', 'row_independent'):
        raise ValueError('map_batches batch_semantics must be batch_dependent or row_independent')
    _validate_execution_limits(values.get('concurrency', 1), values.get('node_concurrency'),
                               values.get('concurrency_group'))
    depth = values.get('queue_depth')
    if depth is not None and (type(depth) is not int or depth < 1):
        raise ValueError('map_batches queue_depth must be a positive integer or None')
    for name in ('flush_interval', 'hard_timeout'):
        value = values.get(name)
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= (2**63 - 1) / 1000):
            raise ValueError('map_batches ' + name + ' must be finite and positive')
    label = values.get('label')
    if label is not None and (type(label) is not str or not label.strip()):
        raise ValueError('map_batches label must be a nonempty string or None')
    catches = values.get('catch', ())
    if described_catch:
        valid = type(catches) in (list, tuple) and all(type(item) is dict and set(item) == {'symbol'}
                and type(item['symbol']) is str and item['symbol'] for item in catches)
    else:
        valid = type(catches) is tuple and all(isinstance(error, type) and issubclass(error, Exception)
                                              for error in catches)
    if not valid:
        raise TypeError('map_batches catch requires Exception classes; cancellation is never caught')
    validate_request_policy(values.get('request_policy'))
    return values
