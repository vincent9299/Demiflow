"""Closed runner state saved beside one original operator's semantic image."""
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _id, _uint

SCHEMA = 'demiflow.operator_runtime.v1'
MEDIA = 'application/vnd.demiflow.operator_runtime.v1'
_PORTS = ('closed_inputs', 'closed_outputs', 'emitted_eoi', 'finished_ports')
_PAIRS = ('input_eoi', 'input_drained')


def compact_operator_runtime(value, *, finished, bounds):
    """Project a checked runtime into its same-version manifest.

    The manifest supplies completion and the format version. Empty port
    memberships have explicit defaults; source grant usage keeps its presence
    even when empty, since absence would mean an unsupported source owner.
    """
    from .dataflow import thaw_json
    value = decode_operator_runtime(value, bounds=bounds)
    if type(finished) is not bool or value['finished'] != finished:
        raise DataflowError('FENCED', 'Inline runtime changed its original completion boundary')
    result = {name: thaw_json(value[name]) for name in ('output_positions', 'metrics')}
    result.update((name, thaw_json(value[name])) for name in (*_PORTS, *_PAIRS) if value[name])
    if 'source_window_usage' in value:
        result['source_window_usage'] = thaw_json(value['source_window_usage'])
    return _freeze(result)


def expand_operator_runtime(value, *, finished, bounds):
    """Validate compact facts and restore only schema-defined empty defaults.

    Counts and output positions remain mandatory. Completion comes from the
    enclosing checked manifest; this projection grants no durable authority.
    """
    value = _Budget(bounds).copy(value)
    required = {'output_positions', 'metrics'}
    optional = {*_PORTS, *_PAIRS, 'source_window_usage'}
    if type(value) is not dict or not required <= value.keys() or value.keys() - required - optional:
        raise DataflowError('INVALID_CONTRACT', 'Inline runtime omits counts or contains unknown fields')
    return decode_operator_runtime({'schema': SCHEMA, 'finished': finished,
        **{name: [] for name in (*_PORTS, *_PAIRS)}, **value}, bounds=bounds)


def decode_operator_runtime(value, *, bounds):
    """Detach only this unit's counters and exact end-of-input memberships.

    These flags carry no completion or demand authority. 13/15 must validate
    the containing manifest and original completion evidence before restore.
    Output ordinals are independent of business Record IDs and sequence fields.
    """
    budget = _Budget(bounds)
    value = budget.copy(value)
    source_fields = ('source_window_usage',) if 'source_window_usage' in value else ()
    _fields(value, ('schema', 'output_positions', 'metrics', 'finished', *_PORTS, *_PAIRS, *source_fields))
    if value['schema'] != SCHEMA or type(value['finished']) is not bool:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown operator runner state')
    if source_fields:
        from .execution_shares import decode_source_window_usage
        uses = decode_source_window_usage(value['source_window_usage'], bounds=bounds)
        if len(uses) > 2 or [int(use.grant.grant_id) for use in uses] != sorted(int(use.grant.grant_id) for use in uses):
            raise DataflowError('INVALID_CONTRACT', 'Source unit usage must be an ordered bounded grant window')
    positions = value['output_positions']
    if type(positions) is not dict or len(positions) > bounds.max_nodes:
        raise DataflowError('BUDGET_EXCEEDED', 'Operator output counters exceed their original bound')
    for port, ordinal in positions.items():
        _id(port); _uint(ordinal)
    _fields(value['metrics'], ('rows_input', 'rows_output'))
    for number in value['metrics'].values():
        _uint(number)
    for field in _PORTS:
        values = budget.items(value[field])
        for port in values:
            _id(port)
        if values != sorted(set(values)):
            raise DataflowError('INVALID_CONTRACT', 'Operator port state must be sorted and unique')
    for field in _PAIRS:
        values = budget.items(value[field])
        for pair in values:
            if type(pair) is not list or len(pair) != 2:
                raise DataflowError('INVALID_CONTRACT', 'Operator input completion requires edge and producer')
            _id(pair[0]); _id(pair[1])
        if [tuple(pair) for pair in values] != sorted({tuple(pair) for pair in values}):
            raise DataflowError('INVALID_CONTRACT', 'Operator input completion must be sorted and unique')
    return _freeze(value)


def validate_operator_runtime_head(runtime, manifest, *, bounds, previous=None):
    """Cross-check exact output counters and monotone local runner facts."""
    runtime = decode_operator_runtime(runtime, bounds=bounds)
    if 'source_window_usage' in runtime and manifest['candidate']['unit']['scope_kind'] != 'source':
        raise DataflowError('FENCED', 'A source-free operator cannot carry source grant use')
    if runtime['finished'] != (manifest['completion'] is not None):
        raise DataflowError('CORRUPT_ARTIFACT', 'Operator runtime completion differs from its manifest')
    for output in manifest['outputs']:
        port = output['stream']['output_port']
        next_position = runtime['output_positions'].get(port)
        if next_position is None or any(end > next_position for _, end in output['coverage']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Operator output coverage exceeds its original runtime counter')
    if previous is not None:
        previous = decode_operator_runtime(previous, bounds=bounds)
        if (any(runtime['output_positions'].get(port, -1) < count
                for port, count in previous['output_positions'].items())
                or previous['finished'] and not runtime['finished']
                or any(not set(previous[field]) <= set(runtime[field]) for field in (*_PORTS, *_PAIRS))):
            raise DataflowError('FENCED', 'Operator runtime facts regressed from their original confirmed version')
    return runtime
