"""Original default positive R4 flow uses every real owner implementation."""

import pytest

@pytest.mark.parametrize("checkpoint_rows", [None, 2])
def test_default_range_limit_executes_with_original_budget(tmp_path, monkeypatch, checkpoint_rows):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    init, windows = WorkerGraphRunner.__init__, []
    def initialized(runner, *args, **kwargs):
        init(runner, *args, **kwargs)
        assert runner.e._physical.checkpoint_storage_bytes is None
        assert not runner.e._physical.chunk_policies
        windows.append(runner._checkpoint_window)
    monkeypatch.setattr(WorkerGraphRunner, '__init__', initialized)
    limits = {'timeout_s': 30}
    if checkpoint_rows is not None:
        limits['checkpoint_rows'] = checkpoint_rows
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread', partitions=1),
                          limits=limits):
        assert data.range(12).limit(3).take_all(max_rows=20, max_bytes=65536) == [
            {'id': i} for i in range(3)]
    assert len(windows) >= 2 and all(window is not None for window in windows)
