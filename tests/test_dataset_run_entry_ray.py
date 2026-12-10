"""Public Dataset.run resumes original results using actual Ray Core workers."""
from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_dataset_run_entry import test_public_resume_uses_original_confirmed_rows_and_configuration as resume_public


def test_public_ray_resume_preserves_identity_and_original_results(tmp_path, monkeypatch, ray_store):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbid_cuts(monkeypatch)
    resume_public(tmp_path, monkeypatch, None, mode='process', selection='reference',
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))
