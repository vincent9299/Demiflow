"""Run-owned host identity and connection lifetime follow actual cleanup."""
import threading
import tempfile
from pathlib import Path

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.hosts.pipeline_deployment import (
    PipelineWorkerDeployment, pipeline_worker_binding, resolve_run_worker,
)
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from test_module_01_run_context import private_resources


def test_run_lends_one_original_host_only_after_admission(tmp_path):
    context = RunContext.start(tmp_path / 'default')
    with pytest.raises(RecoveryContractError, match='active run'):
        context.worker_host
    with context as run:
        host = run.worker_host
        assert run.worker_host is host
        assert host.control is resolve_run_worker(None)
        assert host.execution_binding == run.execution_binding
        with pytest.raises(AttributeError):
            run.worker_host = host
    assert run._worker_host_scope is None
    with pytest.raises(RecoveryContractError, match='active run'):
        run.worker_host

    original = PipelineWorkerDeployment('installed-local', 'v23', 'local')
    with pipeline_worker_binding(original):
        with RunContext.start(tmp_path / 'named',
                execution=ExecutionConfig(worker_host_ref=original.reference)) as run:
            assert run.worker_host.control is original
            assert run.worker_host.deployment_ref == original.reference


@pytest.mark.ray
def test_run_retains_original_ray_job_until_real_drain_and_gc(tmp_path, monkeypatch):
    ray = pytest.importorskip('ray')
    from ray.cluster_utils import Cluster
    from demiflow.execution.hosts import execution_recovery
    from demiflow.execution.storage import gc

    assert not ray.is_initialized()
    cluster_root = tempfile.TemporaryDirectory(prefix='df-m01-ray-', dir='/tmp')
    # Ray's address registry follows RAY_TMPDIR independently of temp_dir.
    # Keep both in this test's private directory, including partial startup.
    monkeypatch.setenv('RAY_TMPDIR', cluster_root.name)
    (Path(cluster_root.name) / 'ray').mkdir()
    cluster = Cluster(initialize_head=False, shutdown_at_exit=False)
    original = PipelineWorkerDeployment('installed-ray', 'v8', 'ray_core', 'm01-original-job')
    config = ExecutionConfig(worker_host_ref=original.reference, workers=1)

    @ray.remote(num_cpus=.1, max_restarts=0, max_task_retries=0)
    class Witness:
        def ping(self):
            return 'original-job-alive'

    real_recovery = execution_recovery.recover_execution_resources
    recovered = []
    def observe_recovery(journal, configuration, fence, *, preserve_jobs, deadline,
                         file_slots, control_memory, max_bytes):
        # Connection admission precedes original Ray recovery, while no action
        # is authorized yet. Real recovery still receives the original deadline.
        assert ray.is_initialized()
        recovered.append(ray.get_runtime_context().get_job_id())
        return real_recovery(journal, configuration, fence,
                             preserve_jobs=preserve_jobs, deadline=deadline,
                             file_slots=file_slots, control_memory=control_memory, max_bytes=max_bytes)
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', observe_recovery)
    try:
        cluster.add_node(num_cpus=1, include_dashboard=False,
                         object_store_memory=80 * 1024**2, temp_dir=cluster_root.name)
        monkeypatch.setenv('RAY_ADDRESS', cluster.address)
        with pipeline_worker_binding(original):
            # Both physical-owner and material-GC uncertainty retain the actual
            # job, even though the original entry lock must be released.
            for stage in ('owner', 'gc'):
                with monkeypatch.context() as patch:
                    if stage == 'gc':
                        def failed_gc(journal, fence, *, bounds, deadline):
                            raise RuntimeError('material GC unconfirmed')
                        patch.setattr(gc, 'finish_run_gc', failed_gc)
                    with pytest.raises((RecoveryContractError, RuntimeError), match='unconfirmed'):
                        with RunContext.start(tmp_path / stage, execution=config) as run:
                            host = run.worker_host
                            assert host.control.deployment is original
                            witness = Witness.remote()
                            assert ray.get(witness.ping.remote(), timeout=5) == 'original-job-alive'
                            run.request_material_gc(run._run_control_bounds)
                            if stage == 'owner':
                                done = threading.Thread(target=lambda: None)
                                done.start()
                                done.join(5)
                                def unconfirmed():
                                    raise RecoveryContractError('Original owner unconfirmed')
                                run.quarantine_worker(done, check_complete=unconfirmed)
                    assert run._lease is None and run._worker_host_scope is not None
                    assert ray.get_runtime_context().get_job_id() == host.control.job_id
                    assert ray.get(witness.ping.remote(), timeout=2) == 'original-job-alive'
                    ray.kill(witness, no_restart=True)
                    ray.shutdown()  # Explicit test cleanup of this test's own job.

            release = threading.Event()
            worker = threading.Thread(target=release.wait)
            worker.start()
            try:
                with pytest.raises(RecoveryContractError, match='isolated while draining'):
                    with RunContext.start(tmp_path / 'draining', execution=config) as run:
                        job = run.worker_host.control.job_id
                        run.quarantine_worker(worker)
                assert run._lease is not None and run._worker_host_scope is not None
                assert ray.is_initialized() and ray.get_runtime_context().get_job_id() == job
            finally:
                release.set()
                worker.join(5)
                run._drain_finalizer.join(10)
            assert not run._drain_finalizer.is_alive()
            assert run._lease is None and run._worker_host_scope is None
            assert not ray.is_initialized()
        assert len(recovered) == 3
    finally:
        ray.shutdown()
        cluster.shutdown()
        cluster_root.cleanup()
