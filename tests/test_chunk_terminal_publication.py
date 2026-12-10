"""Actual terminal files separate prefetch, adapter consumption and work drain."""
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, SourceCursor, WorkChunk, PartitionWork
from demiflow.execution.contracts.dataflow_codec import _project_payload, decode_wire_document
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_record_materials import record


def publication(store, bounds, *, rows=3, ordinal=0):
    services = SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None)
    blocks = TerminalBlocks(services, 'partition', partitioned=False)
    try:
        for index in range(rows):
            from demiflow.execution.contracts.record_codec import encode_frame
            item = replace(record({'id': index}, bounds), sequence=index)
            blocks.append(item, encode_frame(item, bounds))
        parts = blocks.manifest_partitions()
        start = SourceCursor('f' * 64, {'next': 0}, 0, False, None, ())
        chunk = WorkChunk('demiflow.work_chunk.v1', 'a' * 64, 0, ordinal,
            ArtifactRef(**parts[0]['data_ref']), start,
            replace(start, offset={'next': rows}, next_sequence=rows, end_of_input=True),
            rows, sum(p['bytes'] for p in parts), True)
        from demiflow.execution.outputs.manifests import build_work_manifest
        work = PartitionWork('demiflow.partition_work.v1', identity(['terminal-test', ordinal]),
            'terminal-stage', 'partition', (chunk.start_cursor.split_id,), (chunk.input_ref,), chunk)
        manifest = build_work_manifest(action_id='action-1', sink_id='take', work=work,
            partitions=parts, columns=['id'], schema_ref=None, non_mapping_values=False, bounds=bounds)
        return dict(work_id=identity(['terminal-test', ordinal]),
                    chunk=_project_payload(chunk, 'WorkChunk', bounds=bounds), manifest=manifest)
    finally:
        blocks.close()


def authenticated_work(value, bounds):
    chunk = decode_wire_document(dict(schema='demiflow.runtime_wire.v6', type='WorkChunk', payload=value['chunk']),
                                 type_name='WorkChunk', bounds=bounds)
    return PartitionWork('demiflow.partition_work.v1', value['work_id'], 'terminal-stage', 'partition',
                         (chunk.start_cursor.split_id,), (chunk.input_ref,), chunk)


def subscription(store, bounds):
    return TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)


def read(sub, maximum=64):
    return sub.read_admitted(max_records=maximum, deadline_ms=1000)


def test_prefetch_eof_does_not_confirm_or_overwrite_unconsumed_work(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        original = publication(store, port._bounds)
        sub = subscription(store, port._bounds)
        try:
            sub.append_publication(original, work=authenticated_work(original, port._bounds), action_id='action-1', sink_id='take')
            rows = read(sub)
            assert [row.inline['id'] for row in rows] == [0, 1, 2]
            assert sub.publication_progress() == (original['work_id'], 0)
            assert sub.poll_drained_work() is None
            with pytest.raises(DataflowError, match='previous'):
                sub.append_publication(original, work=authenticated_work(original, port._bounds), action_id='action-1', sink_id='take')
            for count in (-1, True, 4):
                with pytest.raises(DataflowError):
                    sub.mark_consumed(count)
            sub.mark_consumed(2)
            assert sub.publication_progress() == (original['work_id'], 2)
            assert sub.poll_drained_work() is None
            sub.mark_consumed(1)
            assert read(sub) == ()  # Cross actual body EOF after the last returned row.
            assert sub.poll_drained_work() == original['work_id']
            assert sub.poll_drained_work() is None and sub.publication_progress() is None
            with pytest.raises(DataflowError):
                sub.mark_consumed(1)
            empty = publication(store, port._bounds, rows=0, ordinal=1)
            sub.append_publication(empty, work=authenticated_work(empty, port._bounds), action_id='action-1', sink_id='take')
            assert sub.poll_drained_work() is None
            assert read(sub) == ()
            assert sub.poll_drained_work() == empty['work_id']
        finally:
            sub.close()


def test_confirmed_prefix_skips_only_original_rows_and_close_preserves_partial_progress(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        original = publication(store, port._bounds)
        sub = subscription(store, port._bounds)
        sub.append_publication(original, work=authenticated_work(original, port._bounds), action_id='action-1', sink_id='take', start_row=1)
        rows = read(sub)
        assert [row.inline['id'] for row in rows] == [1, 2]
        sub.mark_consumed(1)
        sub.close()
        assert sub.publication_progress() == (original['work_id'], 2)
        assert sub.poll_drained_work() is None
        with pytest.raises(DataflowError, match='Closed'):
            sub.mark_consumed(1)


@pytest.mark.parametrize('fault', ['work', 'count', 'extra', 'chunk', 'short', 'long', 'stage_id', 'partition_id', 'action_id', 'sink_id', 'legacy'])
def test_work_manifest_rejects_mismatched_identity_counts_and_actual_body(tmp_path, fault):
    with store_fixture(tmp_path) as (_, store, port):
        original = publication(store, port._bounds)
        altered = deepcopy(original)
        if fault in ('stage_id', 'partition_id', 'action_id', 'sink_id'):
            altered['manifest'][fault] = 'foreign'
        if fault == 'legacy': altered['manifest']['schema'] = 'demiflow.dataflow_sink_manifest.v3'
        if fault == 'work': altered['work_id'] = 'b' * 64
        if fault == 'count': altered['manifest']['rows'] = True
        if fault == 'extra': altered['commit_id'] = 'invented'
        if fault == 'chunk': altered['chunk']['row_count'] += 1
        if fault in ('short', 'long'):
            altered['manifest']['rows'] = altered['manifest']['partitions'][0]['rows'] = 2 if fault == 'short' else 4
        sub = subscription(store, port._bounds)
        try:
            with pytest.raises((DataflowError, ValueError)):
                sub.append_publication(altered, work=authenticated_work(original, port._bounds), action_id='action-1', sink_id='take')
                for _ in range(2):
                    rows = read(sub)
                    sub.mark_consumed(len(rows))
            assert sub.poll_drained_work() is None
        finally:
            sub.close()


@pytest.mark.parametrize('kind', ['rows', 'collect', 'batches', 'drop', 'conversion_error'])
def test_public_adapters_confirm_only_successful_conversion_or_declared_drop(tmp_path, monkeypatch, kind):
    from demiflow.execution.outputs import terminals
    marked = []
    mark = TerminalSubscription.mark_consumed
    def observe(sub, count):
        mark(sub, count)
        marked.append(count)
    monkeypatch.setattr(TerminalSubscription, 'mark_consumed', observe)
    if kind == 'conversion_error':
        def fail(*args, **kwargs):
            raise ValueError('conversion failed before consumption')
        monkeypatch.setattr(terminals, '_convert_batch', fail)
    def execute():
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
            dataset = data.range(3)
            if kind == 'rows':
                values = dataset.iter_rows()
                assert next(values) == {'id': 0}
                values.close()
            elif kind == 'collect':
                assert dataset.take(2) == [{'id': 0}, {'id': 1}]
            else:
                values = list(dataset.iter_batches(batch_size=2, batch_format='pyarrow', drop_last=kind == 'drop'))
                assert [batch.num_rows for batch in values] == ([2] if kind == 'drop' else [2, 1])
    if kind == 'conversion_error':
        with pytest.raises(ValueError, match='conversion failed'):
            execute()
        assert marked == []
    else:
        execute()
        assert sum(marked) == {'rows': 1, 'collect': 2, 'batches': 3, 'drop': 3}[kind]
