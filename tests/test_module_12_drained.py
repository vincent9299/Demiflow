"""Original prefix equality for a terminal stop; stop authority stays with 13."""
from contextlib import nullcontext
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import _project_payload
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.outputs.drained_validation import verify
from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.storage.reading import read_sink_json
from _checkpoint_protocol_fixtures import prepared_cut_storage as plan
from test_checkpoint_plan_storage import root_for
from test_chunk_contract import chunk, work
from test_drained_terminal_output import prepare_args, qualified_prefix
from test_output_combine_v4 import blocks, add, prepared


def publication(store, bounds, ordinal, values):
    current = work(chunk(ordinal))
    writer = blocks(store, bounds)
    try:
        add(writer, values, bounds)
        ref = prepared(writer, current, store, bounds)
        value = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        return dict(work_id=current.work_id, chunk=_project_payload(current.chunk, 'WorkChunk', bounds=bounds),
                    manifest=value)
    finally:
        writer.close()


def save_manifest(value, store, bounds):
    raw = document(value['manifest'], bounds.max_control_bytes)
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)


@pytest.mark.parametrize('prior', [0, 1])
def test_terminal_stop_checks_actual_prefix_after_original_confirmed_rows(tmp_path, prior):
    with plan(tmp_path, data.range(4)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-actual-range')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            original = publication(store, bounds, 0, [0, 1, 2])
            current = work(chunk(0))
            facts = ((current, save_manifest(original, store, bounds)),)
            confirmed = ({current.work_id: save_manifest(publication(store, bounds, 0, [0]), store, bounds)}
                         if prior else {})
            sub.append_publication(original, work=current, action_id='action-1', sink_id='sink')
            sub.read_admitted(max_records=3, deadline_ms=1000)
            sub.mark_consumed(prior + 1)
            args = prepare_args(root, 1, completion='terminal_satisfied')
            args['end_cursors'] = dict(args['start_cursors'])
            args['terminal_prefix'] = qualified_prefix(original, args, store, bounds,
                start=prior, end=prior + 1, confirmed_work=confirmed)
            output = sub.prepare_drained_output(**args, confirmed_work=confirmed)
            kwargs = dict(confirmed_work=confirmed, store=store, bounds=bounds, action_id='action-1')
            assert verify(output, facts, **kwargs) == {current.work_id}
            # A terminal prefix must not become a full drain or an inferred
            # ACKed suffix. Original 13 must supply/authenticate its old roots.
            with pytest.raises(DataflowError):
                verify(replace(output, completion='prefix'), facts, **kwargs)
            with pytest.raises(DataflowError, match='original prefix roots'):
                verify(output, facts, **dict(kwargs, confirmed_work=None))
            changed = publication(store, bounds, 0, [0, 9, 2] if prior else [9, 1, 2])
            with pytest.raises(DataflowError, match='differs'):
                verify(output, ((current, save_manifest(changed, store, bounds)),), **kwargs)
        finally:
            sub.close()
            journal.close_checkpoint_storage(run.fence, cut_key=key, bounds=bounds)
