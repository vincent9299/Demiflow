"""The ACKed current window is matched to real cumulative tail materials."""
from contextlib import nullcontext
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.outputs.manifests import PUBLICATION_SCHEMA
from test_runtime_v3_artifact_accounting import store_fixture
from test_output_combine_v4 import blocks, add, prepared, combine
from test_chunk_contract import chunk, work, done


def history(store, bounds, groups):
    works, refs, facts = [], [], []
    for ordinal, values in enumerate(groups):
        w = work(chunk(ordinal))
        writer = blocks(store, bounds)
        try:
            add(writer, values, bounds)
            ref = prepared(writer, w, store, bounds)
        finally:
            writer.close()
        completed = done(w.chunk, channels={}, sinks={'sink': ref})
        works.append(w)
        refs.append(ref)
        facts.append((w, ref, completed))
    value = combine(refs, works, store, bounds)
    return dict(schema=PUBLICATION_SCHEMA, commit_id='commit-1', sink_id='sink', manifest=value), tuple(facts)


def sub(store, bounds, publication, facts):
    value = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
    value.restore(publication, store=store, work_outputs=facts)
    return value


def read(value, n=100):
    return [row.inline['id'] for row in value.read_admitted(max_records=n, deadline_ms=1000)]


def test_history_and_multiple_current_work_boundaries_do_not_mix_consumption(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        publication, facts = history(store, port._bounds, [[0, 1], [2, 3], [4, 5]])
        value = sub(store, port._bounds, publication, facts[1:])
        try:
            assert read(value) == [0, 1]
            assert value.publication_progress() is None
            assert read(value) == []  # Prior read is not yet consumed.
            value.mark_consumed(2)
            assert read(value) == [2, 3]  # Cross-boundary request stops at work EOF.
            value.mark_consumed(1)
            assert value.poll_drained_work() is None
            assert read(value) == []
            value.mark_consumed(1)
            assert value.poll_drained_work() == facts[1][0].work_id
            assert read(value) == [4, 5]
            assert value.poll_drained_work() is None
            value.mark_consumed(2)
            assert value.poll_drained_work() == facts[2][0].work_id
            assert value._replay is None
            assert read(value) == []
        finally:
            value.close()


def test_zero_output_keeps_original_completed_fact_and_requires_actual_read_boundary(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        publication, facts = history(store, port._bounds, [[0], [], [1]])
        value = sub(store, port._bounds, publication, facts[1:])
        try:
            assert value.poll_drained_work() is None
            assert read(value) == [0]
            value.mark_consumed(1)
            assert value.poll_drained_work() is None
            assert read(value) == []
            assert value.poll_drained_work() == facts[1][0].work_id
            assert read(value) == [1]
            value.mark_consumed(1)
            assert value.poll_drained_work() == facts[2][0].work_id
        finally:
            value.close()


@pytest.mark.parametrize('fault', ['order', 'duplicate', 'gap', 'root', 'completion', 'tail', 'unfinished'])
def test_current_tail_rejects_forged_work_or_same_count_other_material(tmp_path, fault):
    with store_fixture(tmp_path) as (_, store, port):
        publication, facts = history(store, port._bounds, [[0, 1], [2, 3], [4, 5]])
        selected = facts[1:]
        if fault == 'order': selected = tuple(reversed(selected))
        if fault == 'duplicate': selected = (facts[1], facts[1])
        if fault == 'gap': selected = (facts[0], facts[2])
        if fault == 'tail': selected = (facts[1],)
        if fault == 'completion': selected = ((facts[1][0], facts[1][1], facts[2][2]), facts[2])
        if fault == 'unfinished': selected = ((*facts[1][:2], None), facts[2])
        if fault == 'root':
            other, changed = history(store, port._bounds, [[0, 1], [2, 88], [4, 5]])
            selected = (changed[1], facts[2])  # Valid v4 work/root/completion, different real body.
        with pytest.raises(DataflowError, match='original|overlapping|predecessor|unfinished'):
            sub(store, port._bounds, publication, selected)


def test_partial_work_has_no_completion_marker_even_after_consumption(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        publication, facts = history(store, port._bounds, [[0, 1], [2]])
        value = sub(store, port._bounds, publication, ((*facts[1][:2], None),))
        try:
            assert read(value) == [0, 1]
            value.mark_consumed(2)
            assert read(value) == [2]
            value.mark_consumed(1)
            assert value.publication_progress() == (facts[1][0].work_id, 1)
            assert value.poll_drained_work() is None
        finally:
            value.close()


def test_active_confirmed_prefix_continues_the_same_original_work(tmp_path):
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.storage.reading import read_sink_json
    with store_fixture(tmp_path) as (_, store, port):
        publication, facts = history(store, port._bounds, [[0, 1], [2]])
        value = sub(store, port._bounds, publication, ((*facts[1][:2], None),))
        writer = blocks(store, port._bounds)
        try:
            assert read(value) == [0, 1]
            value.mark_consumed(2)
            assert read(value) == [2]
            value.mark_consumed(1)
            assert value.continuation_pending() and value.poll_drained_work() is None
            add(writer, [2, 3], port._bounds)
            ref = prepared(writer, facts[1][0], store, port._bounds)
            manifest = read_sink_json(store, ref, max_bytes=port._bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
            current = dict(work_id=facts[1][0].work_id, chunk=_project_payload(facts[1][0].chunk, 'WorkChunk'), manifest=manifest)
            with pytest.raises(DataflowError, match='active work prefix'):
                value.append_publication(current, work=facts[1][0], action_id='action-1', sink_id='sink', start_row=0)
            value.append_publication(current, work=facts[1][0], action_id='action-1', sink_id='sink', start_row=1)
            assert read(value) == [3]
            value.mark_consumed(1)
            assert value.poll_drained_work() == facts[1][0].work_id
            assert value._accepted_outputs[-1]['range_start'] == 1
        finally:
            value.close()
            writer.close()
