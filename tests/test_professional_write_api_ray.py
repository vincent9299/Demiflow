"""Professional entrypoints retain the original Ray workers and write recovery."""
import pytest

from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_ray import private_ray, ray_store
from test_professional_write_api import (
    test_process_professional_write_uses_one_run_and_original_receipt as write_once,
    test_public_resume_reconciles_original_publication_once as resume_write,
)


def enable(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbid_cuts(monkeypatch)
    return ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1, batch_rows=1)


def test_professional_batch_lance_uses_ray(tmp_path, monkeypatch, ray_store):
    write_once(tmp_path, None, 'lance_batch', execution=enable(monkeypatch))


@pytest.mark.parametrize('kind', ['parquet', 'datasink'])
def test_professional_write_recovers_original_publication_with_ray(tmp_path, monkeypatch, ray_store, kind):
    resume_write(tmp_path, monkeypatch, None, kind, execution=enable(monkeypatch))


def test_mutable_whole_selection_recovers_original_publication_with_ray(tmp_path, monkeypatch, ray_store):
    from test_write_selection_projection import test_mutable_predicate_confirmed_recovery_keeps_exact_selection
    test_mutable_predicate_confirmed_recovery_keeps_exact_selection(tmp_path, 'whole', None,
        execution=enable(monkeypatch))
