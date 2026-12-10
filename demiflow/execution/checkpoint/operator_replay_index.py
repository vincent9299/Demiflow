"""Build a logarithmic original restore index under the existing selection."""
from dataclasses import asdict

from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_replay_index import (
    SCHEMA, MEDIA, PAGE_ITEMS, decode_replay_page, replay_page_summary, replay_forest,
)
from ..contracts.record_codec import metadata_bytes
from ..contracts.recovery_contract import document


def build_replay_index(selection, *, stream, represented, store, workspace):
    """Page exact missing intervals and transfer child custody to each parent.

    Only a leaf and a logarithmic forest coexist. Every parent is protected by
    the existing typed closure transaction before child pins are released.
    Unknown replies remain registered in the original selection's cleanup.
    """
    from ..contracts.operator_checkpoint import operator_stream_id
    roots, entries = [], []
    bounds = selection.bounds

    def save(*, items=(), children=()):
        value = dict(schema=SCHEMA, stream=stream, entries=items, children=children)
        workspace.admit(6 * metadata_bytes(value) + 4096)
        value = decode_replay_page(value, bounds=bounds)
        with workspace.holding(value):
            raw = document(thaw_json(value), min(bounds.max_control_bytes, bounds.max_state_bytes))
            workspace.admit(3 * len(raw) + 4096)
            reference = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
            selection.pin_replay_page(reference)
        result = dict(reference=asdict(reference), **replay_page_summary(value))
        if result['height'] >= min(32, bounds.max_depth):
            raise DataflowError('BUDGET_EXCEEDED', 'Replay tree exceeds its original depth window')
        for child in children:
            selection.release_replay_page(ArtifactRef(**child['reference']))
        return result

    def flush():
        with workspace.holding(roots):
            node = save(items=entries)
        entries.clear()
        while roots and roots[-1]['height'] == node['height']:
            with workspace.holding(roots):
                parent = save(children=(roots[-1], node))
            roots.pop()
            node = parent
        roots.append(node)

    iterator = selection.replay_intervals(operator_stream_id(stream), represented=represented)
    try:
        for item in iterator:
            workspace.admit(6 * metadata_bytes((roots, entries, item)) + 4096)
            # A wide descriptor can occupy a whole page. Split before encoding
            # the next page instead of making history size a decode limit.
            proposal = dict(schema=SCHEMA, stream=stream, entries=(*entries, item), children=())
            try:
                decode_replay_page(proposal, bounds=bounds)
            except DataflowError as error:
                if error.code != 'BUDGET_EXCEEDED' or not entries:
                    raise
                flush()
            entries.append(item)
            if len(entries) == PAGE_ITEMS:
                flush()
        if entries:
            flush()
    finally:
        iterator.close()
    replay_forest(roots, bounds=bounds)
    return dict(stream=stream, roots=roots)
