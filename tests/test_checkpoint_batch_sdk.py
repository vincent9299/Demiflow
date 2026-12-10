"""Original complete business batches and their partial image survive local cuts."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import threading

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_expansion_sdk import EXPANSION_LIMITS, assert_released
from test_checkpoint_window_sdk import separated
from test_checkpoint_work_window import prepared, query
from test_whole_work_sdk_recovery import InterruptedAfterAcknowledgement


def batch_shape(rows):
    return {'members': [[int(value) for value in rows['id']]]}


def pipeline(*, controlled=False):
    options = {'node_concurrency': 1} if controlled else {}
    return data.range(11).map_batches(batch_shape, batch_size=3, **options)


def test_partial_fixed_batch_has_complete_image_and_callback_output_proof(tmp_path):
    with prepared(tmp_path, pipeline(), limits=EXPANSION_LIMITS) as execution:
        from demiflow.execution.worker.checkpoint_budget import checkpoint_kernel_image_bounds
        physical = execution._physical
        windows = query(execution)
        assert physical.checkpoint_storage_bytes > 0 and windows
        node = next(node for node in execution._graph.nodes if node.kernel.kind == 'MapBatchesOp')
        stage = next(stage for stage in physical.stages if node.occurrence_id in stage.occurrences)
        entry = windows[stage.stage_id].entries[(node.occurrence_id, 'main')]
        assert entry.outputs[0].rows == EXPANSION_LIMITS['max_output_rows']
        images = checkpoint_kernel_image_bounds(execution._graph, stage, exchanges=physical.exchanges,
            policy=physical.policy, bounds=physical.bounds)
        assert 8192 < images[node.occurrence_id] < physical.bounds.max_state_bytes


def test_batch_larger_than_original_upstream_body_window_keeps_ordinary_execution(tmp_path):
    with prepared(tmp_path, data.range(11).map_batches(batch_shape, batch_size=9),
                  limits=EXPANSION_LIMITS) as execution:
        assert query(execution) is None
        assert execution._physical.checkpoint_storage_bytes is None


@pytest.mark.parametrize('worker_mode,durability,controlled', [
    ('thread', 'ephemeral', False), ('process', 'durable', False), ('thread', 'ephemeral', True)])
def test_partial_batch_cold_restore_preserves_full_membership_and_one_final_tail(
        tmp_path, monkeypatch, worker_mode, durability, controlled):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.storage.streams import read_kernel_image
    from demiflow.execution.worker.checkpoint_budget import checkpoint_kernel_image_bounds
    separated(monkeypatch, durability)
    finish, saved = DataflowExecution._finish_publication, []
    def interrupt(execution, image):
        if not image.cut.final:
            node = next(node for node in execution._graph.nodes if node.kernel.kind == 'MapBatchesOp')
            physical = execution._physical
            stage = next(stage for stage in physical.stages if node.occurrence_id in stage.occurrences)
            for contribution in image.contributions:
                ref = contribution.operator_states.get(node.occurrence_id)
                if ref is None:
                    continue
                raw = read_kernel_image(execution._store, ref, physical.bounds,
                    occurrence=node.occurrence_id, partition=stage.partitions[0])
                value = state_codec.loads(raw, max_bytes=physical.bounds.max_state_bytes)
                bound = checkpoint_kernel_image_bounds(execution._graph, stage,
                    exchanges=physical.exchanges, policy=physical.policy, bounds=physical.bounds)
                assert len(raw) <= bound[node.occurrence_id]
                if value['batch']:
                    assert value['schema_version'] == 'demiflow-kernel-image-v3'
                    assert len(value['batch']) < 3
                    saved.append(([record.inline['id'] for record in value['batch']], value['batch_ordinal']))
                    raise InterruptedAfterAcknowledgement()
        return finish(execution, image)
    with pytest.raises(InterruptedAfterAcknowledgement):
        with RunContext.start(tmp_path / 'run', limits=EXPANSION_LIMITS) as run, _local_execution(
                workers=4, partitions=1, worker_mode=worker_mode):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_finish_publication', interrupt)
                pipeline(controlled=controlled).take_all(max_rows=24, max_bytes=65536)
    assert len(saved) == 1
    members, ordinal = saved[0]
    assert members == list(range(3 * ordinal, 3 * ordinal + len(members)))
    with RunContext.resume(ref) as run, _local_execution(workers=4, partitions=1, worker_mode=worker_mode):
        prior = run.journal.execution_commits('action-1')
        assert pipeline(controlled=controlled).take_all(max_rows=24, max_bytes=65536) == [
            {'members': [0, 1, 2]}, {'members': [3, 4, 5]}, {'members': [6, 7, 8]}, {'members': [9, 10]}]
        assert run.journal.execution_commits('action-1')[:len(prior)] == prior
        assert_released(run)


def test_original_batch_finishes_beside_slow_save_without_splitting_members(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import CheckpointArtifactPort
    separated(monkeypatch, 'ephemeral')
    entered, unblock, returned = threading.Event(), threading.Event(), threading.Event()
    put, handle = RunArtifactStore.put, DataflowExecution._handle_event
    outputs, pressure = [], []
    def save(store, chunks, **kwargs):
        if isinstance(store._journal, CheckpointArtifactPort) and not entered.is_set():
            entered.set()
            assert unblock.wait(4), 'original complete batch could not progress beside its saver'
            result = put(store, chunks, **kwargs)
            returned.set()
            return result
        return put(store, chunks, **kwargs)
    def observe(execution, event):
        result = handle(execution, event)
        if entered.is_set() and not returned.is_set():
            if event.kind == 'terminal':
                outputs.append(event.payload['block']['row_count'])
            if event.kind == 'checkpoint_pressure':
                pressure.append(event.work_id)
            if outputs and pressure:
                unblock.set()
        return result
    monkeypatch.setattr(RunArtifactStore, 'put', save)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    try:
        # The unchanged hard window derives from the complete output ceiling.
        # A 24-result ceiling admits only one input before a receipt, so a
        # 3-member batch cannot yet run beside that first save. This tighter
        # declared ceiling proves four admitted inputs without increasing RAM,
        # event limits, storage or the checkpoint timeout.
        limits = {**EXPANSION_LIMITS, 'max_output_rows': 4}
        with RunContext.start(tmp_path / 'run', limits=limits) as run, _local_execution(
                workers=4, partitions=1, worker_mode='thread'):
            assert pipeline().take_all(max_rows=24, max_bytes=65536) == [
                {'members': [0, 1, 2]}, {'members': [3, 4, 5]}, {'members': [6, 7, 8]}, {'members': [9, 10]}]
            assert_released(run)
        assert entered.is_set() and returned.is_set() and outputs and pressure
    finally:
        unblock.set()
