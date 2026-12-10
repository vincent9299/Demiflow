"""Real Ray workers use the same fixed training inputs and model receipts."""
import pytest

from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_operator_checkpoint_training import (
    test_derived_training_cold_resume_reuses_original_input_and_model as resume_training,
)


@pytest.mark.parametrize('boundary', ['fixed_input', 'final_heads'])
def test_ray_training_recovers_original_values_without_retraining(tmp_path, monkeypatch, ray_store, boundary):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Ray training requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    resume_training(tmp_path, monkeypatch, boundary,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))
