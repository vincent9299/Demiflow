"""The actual Dataset action delivers the journal's passive facts through its SDK owner."""
import pytest

from demiflow import data
from demiflow.data.stats import ExecutionMetadata
from demiflow.execution.executors import dataflow_api
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


@pytest.mark.parametrize('count', [0, 3])
def test_real_dataset_action_delivers_one_sdk_metadata_value(tmp_path, monkeypatch, count):
    delivered = []
    original = dataflow_api._retain_observation

    def observe(executor, value):
        assert type(value) is ExecutionMetadata
        original(executor, value)
        assert executor._last_metadata is value
        delivered.append(value)

    monkeypatch.setattr(dataflow_api, '_retain_observation', observe)
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'),
            limits={'timeout_s': 10, 'checkpoint_rows': 1000,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096,
                    'max_state_bytes': 1024**2, 'max_control_bytes': 4*1024**2,
                    'max_scratch_bytes': 64*1024**2}) as run:
        assert data.range(count).take_all(max_rows=8, max_bytes=65536) == [
            {'id': i} for i in range(count)]
        assert len(delivered) == 1
        assert delivered[0].rows_output == count
        assert delivered[0].run_ref == run.ref
        assert delivered[0].diagnostics['action_id'] == 'action-1'
        assert delivered[0].diagnostics['status'] == 'complete'
