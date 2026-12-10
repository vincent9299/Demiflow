"""Real Ray workers preserve private task reset boundaries after continuation."""
import pytest

from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_operator_checkpoint_tasks import (
    test_private_task_resumes_partial_owner_or_completed_boundary as restore_task,
)


@pytest.mark.parametrize('form', ['class', 'closure'])
@pytest.mark.parametrize('prefix', [2, 3])
def test_ray_private_task_restores_original_partial_state(tmp_path, monkeypatch, ray_store, form, prefix):
    restore_task(tmp_path, monkeypatch, None, form, prefix,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1, batch_rows=3))
