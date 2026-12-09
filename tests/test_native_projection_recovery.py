"""An identity native projection retains original independent recovery facts."""
from demiflow.execution import ExecutionConfig
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_ray import private_ray, ray_store


def _restore_projected_native_source(tmp_path, monkeypatch, execution):
    import test_operator_checkpoint_file_sources as fixture

    original = fixture.file_source

    def projected_source(*args, **kwargs):
        source = original(*args, **kwargs)
        return lambda: source().select_columns(['id', 'text'])

    monkeypatch.setattr(fixture, 'file_source', projected_source)
    # Four real unfused stages: native source, identity projection, paid map,
    # terminal. The existing fixture checks original random answers, exact
    # confirmed inputs, no repeated paid calls and no common cut on recovery.
    fixture.test_native_file_cold_resume_reuses_confirmed_paid_rows(
        tmp_path, monkeypatch, None, 'lance', True, execution=execution)


def test_identity_native_projection_recovers_across_local_processes(
        tmp_path, monkeypatch, operator_store_capability):
    _restore_projected_native_source(tmp_path, monkeypatch,
        ExecutionConfig(workers=4, partitions=1, worker_mode='process'))


def test_identity_native_projection_recovers_across_ray_workers(
        tmp_path, monkeypatch, ray_store):
    _restore_projected_native_source(tmp_path, monkeypatch,
        ExecutionConfig(worker_host_ref='operator-test-ray', workers=4, partitions=1))
