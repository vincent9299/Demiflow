"""The public execution entry owns settings without a second local SDK scope."""
import os

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import ExecutionConfig
from demiflow.execution.seal.sealed_plans import load_execution_plan


def test_local_execution_facade_is_absent_and_configuration_is_the_original_class():
    from demiflow.execution.pipeline.execution_config import ExecutionConfig as Original
    assert ExecutionConfig is Original
    assert 'local_execution' not in data.__all__
    with pytest.raises(AttributeError):
        getattr(data, 'local_execution')
    with pytest.raises(TypeError):
        ExecutionConfig(temp_directory='/unused-old-setting')


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_no_path_settings_reach_real_actions_and_original_plan(tmp_path, monkeypatch, mode):
    from demiflow.execution.executors import dataflow_api
    config = ExecutionConfig(workers=1, partitions=2, worker_mode=mode,
        batch_rows=2, block_size=3, memory_bytes=128 << 20,
        native_resources={'threads': 1})
    projected = []
    original = dataflow_api.action_execution_inputs

    def observe(executor, run=None):
        inputs = original(executor, run)
        projected.append(inputs)
        return inputs

    monkeypatch.setattr(dataflow_api, 'action_execution_inputs', observe)
    with RunContext.start(tmp_path / mode, execution=config,
            limits={'max_row_bytes': 8192, 'max_batch_bytes': 65536}) as run:
        rows = data.range(5).map_batches(lambda batch: [{'members': len(batch), 'pid': os.getpid()}],
            batch_size=None, batch_format="rows").take_all(max_rows=3, max_bytes=65536)
        assert [row['members'] for row in rows] == [2, 2, 1]
        assert all((row['pid'] == os.getpid()) == (mode == 'thread') for row in rows)
        assert data.range(1).take(1) == [{'id': 0}]
        assert len(projected) == 2
        for value in projected:
            assert (value.workers, value.partitions, value.batch_rows, value.block_size) == (1, 2, 2, 3)
            assert value.worker_mode == mode and value.worker_mode_explicit
            assert value.memory_bytes == 128 << 20 and value.native_resources == {'threads': 1}
        physical = load_execution_plan(run.directory, 'action-1')['physical']
        assert physical.policy.max_active_workers == 1
        assert physical.policy.default_partitions == 2
        assert physical.bounds.max_resident_bytes == 128 << 20
        assert run.journal.recovery_identity()['execution'] == config.durable_value()
    assert run.journal.execution_status()['status'] == 'succeeded'
