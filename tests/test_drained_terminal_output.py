"""Real terminal consumption compacts under the original registered P purpose."""
from contextlib import nullcontext
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_codec import _project_payload
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.outputs.combine import combine_prepared_sinks
from demiflow.execution.outputs.drained import read_output
from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
from demiflow.execution.storage.reading import read_sink_json
from test_checkpoint_plan_storage import prepared as plan, root_for
from test_output_combine_v4 import blocks, add, prepared, rows
from test_chunk_contract import chunk, work


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # These cases exercise the historical coordinator/chunk custody contract.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def publication(store, bounds, ordinal, values):
    w = work(chunk(ordinal))
    writer = blocks(store, bounds)
    try:
        add(writer, values, bounds)
        ref = prepared(writer, w, store, bounds)
        manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        return dict(work_id=w.work_id, chunk=_project_payload(w.chunk, 'WorkChunk', bounds=bounds), manifest=manifest)
    finally:
        writer.close()


def prepare_args(root, count=2, completion='prefix'):
    return dict(domain_id=chunk().domain_id, sink_id='sink', cut_id=root['cut_id'],
        start_cursors={'b' * 64: chunk().start_cursor},
        end_cursors={'b' * 64: chunk(count-1).end_cursor}, completion=completion)


def qualified_prefix(value, args, store, bounds, *, start, end, confirmed_work=None):
    from dataclasses import asdict
    from demiflow.execution.contracts import terminal_prefix
    from demiflow.execution.contracts.recovery_contract import document, identity
    from test_chunk_contract import done
    raw = document(value['manifest'], bounds.max_control_bytes)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    w = work(chunk(value['manifest']['chunk']['chunk_ordinal']))
    finished = done(w.chunk, sinks={'sink': ref})
    binding = {name: getattr(finished, name) for name in ('allocation_id', 'boot_id', 'assignment_epoch')}
    proof = terminal_prefix.terminal_member_proof(w, finished, terminal_binding=binding,
                                                 kind='current', bounds=bounds)
    consumption = dict(schema=terminal_prefix.CONSUMPTION_SCHEMA_V2, action_id=finished.action_id,
        plan_id=finished.plan_id, plan_revision=finished.plan_revision, domain_id=w.chunk.domain_id,
        sink_id='sink', terminal_id='terminal', action_kind='take', limit=end, accepted_rows=end,
        satisfied=True, cut_id=args['cut_id'], ranges=[dict(work_id=w.work_id,
            split_ordinal=w.chunk.split_ordinal, chunk_ordinal=w.chunk.chunk_ordinal,
            last_in_split=w.chunk.last_in_split, start=start, end=end,
            total_rows=value['manifest']['rows'], data_ref=asdict(ref))])
    prior = (dict(commit_id=identity('prior-commit'), cut_id=identity('prior-cut'), sequence=1)
             if confirmed_work else None)
    return terminal_prefix.qualify_terminal_prefix(consumption, prior_ack=prior,
        confirmed_work={key: asdict(ref) for key, ref in (confirmed_work or {}).items()},
        bounds=bounds, member_proofs={w.work_id: proof})


def test_actual_drained_range_keeps_empty_chunk_and_acks_only_consumed_window(tmp_path):
    with plan(tmp_path, data.range(4)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-drain')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            for ordinal, values in enumerate(([0, 1], [])):
                value = publication(store, bounds, ordinal, values)
                sub.append_publication(value, work=work(chunk(value['manifest']['chunk']['chunk_ordinal'])),
                action_id='action-1', sink_id='sink')
                result = sub.read_admitted(max_records=16, deadline_ms=1000)
                sub.mark_consumed(len(result))
                assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
                assert sub.poll_drained_work() == value['work_id']
            output = sub.prepare_drained_output(**prepare_args(root))
            assert output.row_count == 2
            assert output == sub.prepare_drained_output(**prepare_args(root))
            value = read_output(output, store=store.for_checkpoint(key), bounds=bounds, sink_id='sink')
            assert rows(value, store, bounds) == [0, 1]
            assert value['partitions'][0]['frontier'] == dict(work_id=None, stage_id=None, chunk=None)
            combined = combine_prepared_sinks((), sink_id='sink', store=store.for_checkpoint(key),
                bounds=bounds, expected_work={}, confirmed_prefix=None, drained_outputs=(output,))
            assert rows(combined, store, bounds) == [0, 1]
            with pytest.raises(DataflowError, match='repeats'):
                combine_prepared_sinks((), sink_id='sink', store=store.for_checkpoint(key),
                    bounds=bounds, expected_work={}, confirmed_prefix=None, drained_outputs=(output, output))
            with pytest.raises(DataflowError, match='different original cut'):
                read_output(replace(output, cut_id='f' * 64), store=store.for_checkpoint(key), bounds=bounds, sink_id='sink')
            sub.acknowledge_drained_output(output)
            assert sub._accepted_outputs == [] and sub._prepared_outputs == {}
        finally:
            sub.close()
            journal.close_checkpoint_storage(run.fence, cut_key=key, bounds=bounds)


def test_prefetch_is_not_drain_and_take_range_uses_only_real_consumption(tmp_path):
    with plan(tmp_path, data.range(4)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-prefix')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            value = publication(store, bounds, 0, [0, 1, 2])
            sub.append_publication(value, work=work(chunk(value['manifest']['chunk']['chunk_ordinal'])),
                action_id='action-1', sink_id='sink')
            assert len(sub.read_admitted(max_records=16, deadline_ms=1000)) == 3
            with pytest.raises(DataflowError, match='truly drained'):
                sub.prepare_drained_output(**prepare_args(root, 1))
            sub.mark_consumed(1)
            args = prepare_args(root, 1, completion='terminal_satisfied')
            args['end_cursors'] = dict(args['start_cursors'])  # No inferred safe source advance.
            args['terminal_prefix'] = qualified_prefix(value, args, store, bounds, start=0, end=1)
            output = sub.prepare_drained_output(**args)
            assert output.row_count == 1
            assert rows(read_output(output, store=store.for_checkpoint(key), bounds=bounds, sink_id='sink'), store, bounds) == [0]
            with pytest.raises(DataflowError, match='cannot change'):
                sub.prepare_drained_output(**dict(args, completion='source_exhausted', terminal_prefix=None))
            sub.acknowledge_drained_output(output)
            assert sub._publication['range_start'] == 1
            assert sub.poll_drained_work() is None
        finally:
            sub.close()
            journal.close_checkpoint_storage(run.fence, cut_key=key, bounds=bounds)


def test_ordinary_cut_ack_retires_the_same_local_metadata_without_requiring_domain_drain(tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, port):
        sub = TerminalSubscription(port._bounds, None, batch_commands=nullcontext, store=store)
        try:
            value = publication(store, port._bounds, 0, [0, 1])
            sub.append_publication(value, work=work(chunk(value['manifest']['chunk']['chunk_ordinal'])),
                action_id='action-1', sink_id='sink')
            sub.read_admitted(max_records=16, deadline_ms=1000)
            with pytest.raises(DataflowError, match='consumed range'):
                sub.acknowledge_publication_range(value['work_id'], end_row=1)
            sub.mark_consumed(1)
            sub.acknowledge_publication_range(value['work_id'], end_row=1)
            assert sub._publication['range_start'] == 1
            sub.mark_consumed(1)
            assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
            assert sub.poll_drained_work() == value['work_id']
            assert len(sub._accepted_outputs) == 1
            sub.acknowledge_publication_range(value['work_id'], end_row=2)
            assert not sub._accepted_outputs
            with pytest.raises(DataflowError, match='consumed range'):
                sub.acknowledge_publication_range('a' * 64, end_row=2)
        finally:
            sub.close()


def test_live_confirmed_prefix_is_not_compacted_twice_or_before_consumption(tmp_path):
    from demiflow.execution.contracts.recovery_contract import document
    with plan(tmp_path, data.range(4)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-confirmed-prefix')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            old = publication(store, bounds, 0, [0])
            raw = document(old['manifest'], bounds.max_control_bytes)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            value = publication(store, bounds, 0, [0, 1, 2])
            sub.append_publication(value, work=work(chunk(0)), action_id='action-1', sink_id='sink')
            records = sub.read_admitted(max_records=3, deadline_ms=1000)
            assert len(records) == 3
            args = prepare_args(root, 1, 'terminal_satisfied')
            args['end_cursors'] = dict(args['start_cursors'])
            args['confirmed_work'] = {value['work_id']: ref}
            args['terminal_prefix'] = qualified_prefix(value, args, store, bounds, start=1, end=2,
                                                       confirmed_work=args['confirmed_work'])
            with pytest.raises(DataflowError, match='not yet actually consumed'):
                sub.prepare_drained_output(**args)
            assert sub._publication['consumed'] == 0 and sub._prepared_outputs == {}
            sub.mark_consumed(2)
            output = sub.prepare_drained_output(**args)
            assert output.row_count == 1
            assert rows(read_output(output, store=store.for_checkpoint(key), bounds=bounds, sink_id='sink'), store, bounds) == [1]
            assert sub.prepare_drained_output(**args) == output
            with pytest.raises(DataflowError, match='Terminal prefix and confirmed output roots differ'):
                sub.prepare_drained_output(**dict(args, confirmed_work={}))
            sub.acknowledge_drained_output(output)
            assert sub._publication['range_start'] == 2 and sub._publication['consumed'] == 2
            assert sub._publication['read'] == 3 and sub.poll_drained_work() is None
        finally:
            sub.close()
            journal.close_checkpoint_storage(run.fence, cut_key=key, bounds=bounds)
