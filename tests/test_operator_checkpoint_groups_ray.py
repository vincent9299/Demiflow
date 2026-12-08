"""Actual Ray Core workers restore original pending groups without a cut."""
from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_operator_checkpoint_groups import (
    test_confirmed_pending_groups_resume_original_members_and_consumed_prefix as restore_groups,
)


def test_ray_pending_group_state_and_absorbed_prefix_restore_together(tmp_path, monkeypatch, ray_store):
    restore_groups(tmp_path, monkeypatch, None, mode='process',
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))
