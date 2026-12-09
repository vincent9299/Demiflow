"""Natural whole execution fixes real state before the original work can close."""
import pytest


@pytest.mark.parametrize('count', [0, 3])
@pytest.mark.parametrize('defer_native', [False, True])
def test_actual_whole_completion_binds_its_original_state_and_terminal(tmp_path, monkeypatch, count, defer_native):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)  # This test authenticates the original WorkCompletion v5.
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.storage.streams import read_kernel_image
    from demiflow.execution.exchange.local_capture import _completed_boundary_facts
    from demiflow.execution.contracts.dataflow import WorkCompletion
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.worker import snapshot

    original_persist = snapshot.persist_work_completion
    pending = {}
    def persist(runner, capture):
        if defer_native and runner not in pending:
            pending[runner] = capture
            raise DataflowError('CAPACITY_PENDING', 'Original checkpoint overlap', retryable=True,
                context={'native_workspace_bytes': 4097, 'resident_limit_bytes': 4096,
                         'checkpoint_workspace_bytes': 512})
        if defer_native:
            assert pending[runner] is capture  # Never snapshot the business a second time.
        return original_persist(runner, capture)
    monkeypatch.setattr(snapshot, 'persist_work_completion', persist)

    captured = []
    original = WorkerGraphRunner.capture_work_completion
    def completed(runner, *, reason):
        ref = original(runner, reason=reason)
        value = ref if type(ref) is WorkCompletion else decode_wire(
            b''.join(runner.services.store.read(ref, max_bytes=runner.bounds.max_state_bytes)),
            type_name='WorkCompletion', bounds=runner.bounds)
        assert value.schema == 'demiflow.work_completion.v5'
        assert type(value.source_window_usage) is tuple
        assert runner._completion_capture is None  # Actual closure has taken custody.
        boundary, digests = _completed_boundary_facts(value, work=runner.services.work,
            graph=runner.e._graph, physical=runner.e._physical, store=runner.services.store, bounds=runner.bounds)
        assert not boundary['pending_inputs'] and not boundary['gaps']
        for occurrence, state in value.operator_states.items():
            raw = read_kernel_image(runner.services.store, state, runner.bounds,
                                    occurrence=occurrence, partition=runner.partition)
            image = state_codec.loads(raw, max_bytes=runner.bounds.max_state_bytes)
            assert image['output_cursor'] == count
            assert occurrence in digests
        captured.append((value, boundary))
        return ref
    monkeypatch.setattr(WorkerGraphRunner, 'capture_work_completion', completed)
    def identity_row(row):
        return row
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'),
            limits={'timeout_s': 10, 'checkpoint_rows': 1000,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    # Positive runs declare full completion capacity before preparation.
                    'max_state_bytes': 32*1024**2, 'max_control_bytes': 64*1024**2,
                    'max_scratch_bytes': 64*1024**2}):
        assert data.range(count).map(identity_row, concurrency=1, node_concurrency=1).take_all(
            max_rows=8, max_bytes=65536) == [{'id': i} for i in range(count)]
    assert captured and any(value.operator_states for value, _ in captured)
    assert any(output['rows'] == count for _, boundary in captured for output in boundary['outputs'])
    if count:
        assert any(output['data_ref'] is not None for _, boundary in captured for output in boundary['outputs'])
