"""Compact saved output descriptors on the original physical Saver."""
from dataclasses import asdict

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    INDEXED_DESCRIPTOR_SCHEMA, decode_operator_outputs, operator_output_index,
)
from ..contracts.operator_replay_index import (
    SCHEMA, MEDIA, PAGE_ITEMS, MAX_INTERVALS, decode_replay_page,
    replay_page_summary, replay_forest,
)
from ..contracts.record_codec import metadata_bytes
from ..contracts.recovery_contract import document


def compact_output_descriptors(outputs, *, unit_id, store, bounds, admit, check):
    """Append original windows to a bounded forest, preserving every answer.

    At most one page and a logarithmic forest coexist per stream. Pages use
    the candidate's existing staging port and typed closure; no extra writer,
    progress authority or Record payload copy is introduced. Short tails stay
    inline and incur no index write. Only dense route ordinals are supported.
    """
    result = []
    for output in outputs:
        parts = sorted(output['segments'], key=lambda part: part['coverage'][0][0])
        roots, tail = [], []
        cursor = parts[0]['coverage'][0][0] if parts else 0
        for part in parts:
            start, end = part['coverage'][0]
            if len(part['coverage']) != 1 or start != cursor or part.get('route_start') != start:
                raise DataflowError('FENCED', 'Output spool lost its continuous original route')
            cursor = end
            root = operator_output_index(part)
            if root is not None:
                if tail:
                    raise DataflowError('FENCED', 'Output spool reordered its original indexed prefix')
                roots.append(root)
            else:
                tail.append(part)
        replay_forest(roots, bounds=bounds)
        if sum(root['count'] for root in roots) + len(tail) > MAX_INTERVALS:
            raise DataflowError('BUDGET_EXCEEDED', 'Output spool exceeds its original index capacity')

        def save(*, entries=(), children=()):
            check()
            value = dict(schema=SCHEMA, stream=output['stream'], entries=entries, children=children)
            admit(4096 + 6 * metadata_bytes((outputs, result, roots, tail, value)))
            value = decode_replay_page(value, bounds=bounds)
            raw = document(thaw_json(value), min(bounds.max_state_bytes, bounds.max_control_bytes))
            admit(4096 + 6 * metadata_bytes((outputs, result, roots, tail, value)) + 3 * len(raw))
            reference = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
            return dict(reference=asdict(reference), **replay_page_summary(value))

        while len(tail) >= PAGE_ITEMS:
            node = save(entries=[dict(descriptor=part, missing=part['coverage']) for part in tail[:PAGE_ITEMS]])
            del tail[:PAGE_ITEMS]
            while roots and roots[-1]['height'] == node['height']:
                node = save(children=(roots[-1], node))
                roots.pop()
            roots.append(node)
        replay_forest(roots, bounds=bounds)
        descriptors = [dict(schema=INDEXED_DESCRIPTOR_SCHEMA, segment_id=root['reference']['digest'],
            coverage=[[root['start'], root['end']]], selection=[[0, root['end'] - root['start']]],
            route_start=root['start'], material=root['reference'],
            index={key: root[key] for key in ('start', 'end', 'count', 'height')}) for root in roots]
        result.append(dict(stream=output['stream'], coverage=output['coverage'],
            segments=sorted((*descriptors, *tail), key=lambda part: part['segment_id'])))
    admit(4096 + 6 * metadata_bytes((outputs, result)))
    return decode_operator_outputs(result, unit_id=unit_id, bounds=bounds)
