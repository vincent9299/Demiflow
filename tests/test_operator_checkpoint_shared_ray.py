"""The same shared-state crash boundaries on real Ray Core workers."""
import pytest
from demiflow.execution.pipeline.execution_config import ExecutionConfig

from test_operator_checkpoint_ray import private_ray, ray_store
from test_operator_checkpoint_shared import (
    test_shared_original_and_intermediate_node_restore_one_atomic_version as run_shared_recovery,
)


@pytest.mark.parametrize(('fault', 'default_resources'), [
    ('saved', False), ('confirmed', False), ('saved', True), ('confirmed', True),
])
def test_shared_atomic_state_on_original_ray_workers(tmp_path, monkeypatch, ray_store, fault, default_resources):
    run_shared_recovery(tmp_path, monkeypatch, ray_store, mode='process', fault=fault,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1),
        control_bytes=24 << 20, default_resources=default_resources)
