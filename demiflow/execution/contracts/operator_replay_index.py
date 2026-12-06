"""Typed, bounded pages of exact original output selections for one stream.

These are immutable dispatch descriptions, never business records or a new
recovery authority. Their original typed closures protect the saved outputs.
"""
from .dataflow import ArtifactRef
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _uint
from .operator_checkpoint import decode_operator_output, decode_operator_ranges, operator_ranges_contain

SCHEMA = 'demiflow.operator_replay_index.v1'
MEDIA = 'application/vnd.demiflow.operator_replay_index.v1'
PAGE_ITEMS = 8
MAX_INTERVALS = 16384
MAX_ROOTS = MAX_INTERVALS.bit_length()


def replay_entry(value, *, stream, bounds):
    """Validate one ordered interval against its original material selection."""
    _fields(value, ('descriptor', 'missing'))
    output = decode_operator_output(dict(stream=stream, coverage=value['descriptor']['coverage'],
        segments=[value['descriptor']]), bounds=bounds)
    missing = decode_operator_ranges(value['missing'], bounds=bounds)
    if len(missing) != 1 or not operator_ranges_contain(output['coverage'], missing, bounds=bounds):
        raise DataflowError('FENCED', 'Replay page requires one exact original interval')
    return missing[0]


def replay_branch(value, *, bounds):
    """Validate one finite child summary without opening its material."""
    from .dataflow_codec import _validate_payload
    _fields(value, ('reference', 'start', 'end', 'count', 'height'))
    _validate_payload(value['reference'], 'ArtifactRef')
    for key in ('start', 'end', 'count', 'height'):
        _uint(value[key], positive=key in ('end', 'count'))
    if (value['reference']['media_type'] != MEDIA or value['start'] >= value['end']
            or value['count'] > MAX_INTERVALS or value['height'] >= min(MAX_ROOTS, bounds.max_depth)
            or not 2 ** value['height'] <= value['count'] <= PAGE_ITEMS * 2 ** value['height']):
        raise DataflowError('FENCED', 'Replay branch lost its bounded original summary')
    return value


def replay_forest(values, *, bounds):
    """Validate disjoint ordered binary roots with at most one per height."""
    if not isinstance(values, (tuple, list)) or len(values) > min(MAX_ROOTS, bounds.max_depth):
        raise DataflowError('BUDGET_EXCEEDED', 'Replay forest exceeds its original depth window')
    prior, height, count = -1, 33, 0
    for item in values:
        replay_branch(item, bounds=bounds)
        if item['start'] < prior or item['height'] >= height:
            raise DataflowError('FENCED', 'Replay forest repeats or reorders original intervals')
        prior, height = item['end'], item['height']
        count += item['count']
    if count > MAX_INTERVALS:
        raise DataflowError('BUDGET_EXCEEDED', 'Replay forest exceeds the original index ceiling')


def decode_replay_page(value, *, bounds):
    """Detach one leaf or binary branch with a closed bounded grammar."""
    value = _Budget(bounds).copy(value)
    _fields(value, ('schema', 'stream', 'entries', 'children'))
    if value['schema'] != SCHEMA:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown original replay page')
    decode_operator_output(dict(stream=value['stream'], coverage=[], segments=[]), bounds=bounds)
    entries, children = value['entries'], value['children']
    if type(entries) is not list or type(children) is not list or bool(entries) == bool(children):
        raise DataflowError('INVALID_CONTRACT', 'Replay page requires entries or children')
    prior = -1
    if entries:
        if len(entries) > min(PAGE_ITEMS, bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Replay leaf exceeds its original page window')
        for item in entries:
            start, end = replay_entry(item, stream=value['stream'], bounds=bounds)
            if start < prior:
                raise DataflowError('FENCED', 'Replay leaf repeats or reorders original intervals')
            prior = end
    else:
        if len(children) != 2:
            raise DataflowError('INVALID_CONTRACT', 'Replay index requires two original children')
        for item in children:
            replay_branch(item, bounds=bounds)
        if children[0]['end'] > children[1]['start'] or children[0]['height'] != children[1]['height']:
            raise DataflowError('FENCED', 'Replay children changed their original order or level')
    summary = replay_page_summary(value)
    if summary['count'] > MAX_INTERVALS or summary['height'] >= min(MAX_ROOTS, bounds.max_depth):
        raise DataflowError('BUDGET_EXCEEDED', 'Replay page exceeds the original index ceiling')
    return _freeze(value)


def replay_page_summary(value):
    """Describe a validated page so its parent can verify the saved bytes."""
    if value['entries']:
        return dict(start=value['entries'][0]['missing'][0][0], end=value['entries'][-1]['missing'][0][1],
                    count=len(value['entries']), height=0)
    return dict(start=value['children'][0]['start'], end=value['children'][-1]['end'],
        count=sum(child['count'] for child in value['children']), height=value['children'][0]['height'] + 1)


def replay_page_roots(value, *, bounds):
    """Expose typed page children or original outputs to the existing GC."""
    value = decode_replay_page(value, bounds=bounds)
    return tuple(ArtifactRef(**dict(item['reference'])) for item in value['children']) + tuple(
        ArtifactRef(**dict(item['descriptor']['material'])) for item in value['entries'])
