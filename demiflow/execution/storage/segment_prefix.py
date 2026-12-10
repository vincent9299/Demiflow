"""Compare immutable segment prefixes by subtree digest, with bounded metadata.

Only a boundary leaf may need row-format interpretation by its caller. This
module knows neither sinks nor commits and grants no publication authority.
"""
from .segments import SEGMENTS_MEDIA, _LEAF_MEDIA
from .segments import _read, _ref, _entry, _fail
from demiflow.execution.contracts.dataflow_errors import DataflowError


def verify_segment_head(store, root, bounds, *, rows, size):
    if root.media_type == SEGMENTS_MEDIA:
        node = _read(store, root, bounds)
        if node['rows'] != rows or node['bytes'] != size:
            _fail('Segment root counters differ from the original output descriptor')
        return _entry(root, rows=rows, size=size, height=node['height'])
    if root.media_type not in _LEAF_MEDIA:
        _fail('Output root is not an original record segment')
    if root.size_bytes != size:
        _fail('Output leaf bytes differ from its original descriptor')
    return _entry(root, rows=rows, size=size, height=0)


def _children(store, entry, bounds):
    root = _ref(entry)
    node = _read(store, root, bounds)
    if any(node[name] != entry[name] for name in ('rows', 'bytes', 'height')):
        _fail('Segment prefix counters differ from their parent')
    children = node['children']
    for child in children:
        _ref(child)
    if (sum(item['rows'] for item in children) != node['rows']
            or sum(item['bytes'] for item in children) != node['bytes']
            or node['height'] <= max(item['height'] for item in children)):
        _fail('Segment prefix has inconsistent children')
    return children


def verify_segment_prefix(store, previous, current, bounds, *, previous_rows,
                          previous_bytes, current_rows, current_bytes, compare_boundary,
                          compare_reblocked=None):
    """Prove unchanged old bytes; ask 12 only about a partially extended leaf.

    Binary append forests preserve all old complete subtrees. Expand only the
    two bounded spines until their digests match. Never walk every old leaf or
    accept a different immutable complete leaf merely because its rows match.
    A caller owning row semantics may explicitly prove a reblocked prefix by
    comparing all original records; storage cannot infer that equivalence.
    """
    if current_rows < previous_rows:
        _fail('Confirmed output prefix moved backwards')
    left = [verify_segment_head(store, previous, bounds, rows=previous_rows, size=previous_bytes)]
    right = [verify_segment_head(store, current, bounds, rows=current_rows, size=current_bytes)]
    steps = 0
    while left:
        steps += 1
        if steps > 8 * (bounds.max_depth + 1)**2:
            _fail('Output prefix no longer has the original append-tree topology')
        if len(left) + len(right) > 4 * (bounds.max_depth + 1):
            raise DataflowError('BUDGET_EXCEEDED', 'Output prefix exceeds its bounded tree frontier')
        a = left[0]
        if not a['rows']:
            left.pop(0)
            continue
        if not right:
            _fail('Current output is missing an already confirmed prefix')
        b = right[0]
        if not b['rows']:
            right.pop(0)
            continue
        if a['ref'] == b['ref']:
            if any(a[key] != b[key] for key in ('rows', 'bytes', 'height')):
                _fail('Identical prefix root has conflicting counters')
            left.pop(0)
            right.pop(0)
            continue
        if a['height'] == b['height'] == 0:
            if len(left) != 1 or a['rows'] >= b['rows']:
                if compare_reblocked is not None:
                    # Drop traversal metadata before the caller admits two
                    # original readers. Counts alone never establish equality.
                    left.clear()
                    right.clear()
                    a = b = children = entry = target = None
                    compare_reblocked(previous, previous_rows, current, current_rows)
                    return
                _fail('Confirmed immutable output leaf changed')
            compare_boundary(_ref(a), a['rows'], _ref(b), b['rows'])
            left.pop(0)
            continue
        target = left if a['height'] and (not b['height'] or a['rows'] >= b['rows']) else right
        entry = target.pop(0)
        children = _children(store, entry, bounds)
        # Admit both old and new metadata before extending a frontier.
        from demiflow.execution.contracts.record_codec import metadata_bytes
        if metadata_bytes((left, right, children)) > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Output prefix metadata exceeds its original window')
        target[:0] = children
