"""Actual Ray workers restore independently saved indexed fold answers."""
from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_operator_checkpoint_spooled_reduce import (
    test_indexed_fold_restores_original_random_answers_before_downstream_completion as restore_fold,
)


def test_ray_indexed_fold_keeps_original_answers_and_lagging_consumer(tmp_path, monkeypatch, ray_store):
    restore_fold(tmp_path, monkeypatch, None, 'ray',
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))
