"""Verified reading uses the same local checkpoint and original child lifecycle."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_agentmap_async import resource, api_call
from test_common_document_read import actor
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize(('mode', 'pool', 'selected'), [
    ('thread', 0, False), ('process', 1, False), ('process', 0, True)])
def test_confirmed_document_results_restore_without_reopening_reader(
        tmp_path, monkeypatch, resource, operator_store_capability, mode, pool, selected):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Document recovery requested a common cut or recompiled its original plan')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    request = api_call(resource)['arguments']['request']
    def pipeline():
        return data.from_items([{'id': n, 'request': request} for n in range(3)]).map(
            actor(reuse_workers=pool, reuse_worker_max_tasks=1,
                when=(lambda row: row['id'] != 1) if selected else None), concurrency=1).take_all(
                max_rows=3, max_bytes=1 << 20)
    def interrupt(execution, heads, capacity):
        raise RuntimeError('interrupt after confirmed document results')
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed document results'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 65536, 'max_batch_bytes': 131072, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 1, 'checkpoint_unconfirmed_bytes': 65536},
                execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert run._lease is None
    # Move the exact private fixture store. Recovery must read the already
    # confirmed result, without reconstructing the finished document reader.
    (tmp_path / 'docs').rename(tmp_path / 'saved-docs')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        rows = pipeline()
        assert [row['id'] for row in rows] == list(range(3))
        assert all(row['reading']['materials'] and row['reading']['readings']
                   for row in rows if not selected or row['id'] != 1)
        if selected:
            assert rows[1] == {'id': 1, 'request': request}
        assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'


def test_confirmed_receipt_read_retains_original_publication_and_materials(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.collect import document_receipts
    from demiflow.collect.document_receipts import ReadDocumentReceipt
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_operator_checkpoint_write import declaration, limits, pipeline
    from test_operator_checkpoint_remote import independent_unfused
    reads, read = [], document_receipts.read_record_leaf
    def observe(*args, **kwargs):
        reads.append(args[2].digest)
        return read(*args, **kwargs)
    monkeypatch.setattr(document_receipts, 'read_record_leaf', observe)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Receipt recovery requested a global cut or recompiled history')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    target = declaration(tmp_path)
    def action():
        return pipeline(target, rows=3).map(ReadDocumentReceipt(column='receipt_ref',
            output='receipt', max_receipt_bytes=2048), concurrency=1).take_all(
                max_rows=3, max_bytes=1 << 20)
    def interrupt(execution, heads, capacity):
        raise RuntimeError('interrupt after confirmed receipt reads')
    execution = ExecutionConfig(workers=5, partitions=1, worker_mode='thread')
    with pytest.raises(RuntimeError, match='confirmed receipt reads'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupt)
                action()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert run._lease is None and len(reads) == 3
    original_reads = list(reads)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        rows = action()
        assert [row['id'] for row in rows] == list(range(3))
        assert all(row['receipt']['status'] == 'ok' for row in rows)
        assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert reads == original_reads
