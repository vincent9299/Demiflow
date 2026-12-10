"""08 producer with the original 16 WorkerHostRef definition, merged together."""
from dataclasses import replace
from pathlib import Path
import tempfile
import uuid

import pytest

from demiflow.execution.contracts.dataflow import WorkerHostRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.pipeline_deployment import (
    _LOCAL, PipelineWorkerDeployment, admitted_worker_host, pipeline_worker_binding)

BINDING = ('original-run', 1, 'original-fence', 'a' * 64)


def test_default_host_uses_original_local_control_and_neutral_identity():
    with admitted_worker_host(execution_binding=BINDING, deployment_ref=None) as host:
        assert type(host) is WorkerHostRef
        assert host.provider == 'local' and host.control is _LOCAL
        assert host.execution_binding is BINDING and host.deployment_ref is None
        copied = replace(host)
        assert copied is not host and copied != host


def test_named_host_retains_exact_original_installed_version():
    original = PipelineWorkerDeployment('installed-local', 'v23', 'local')
    with pipeline_worker_binding(original):
        with admitted_worker_host(execution_binding=BINDING, deployment_ref=original.reference) as host:
            assert host.control is original and host.control.version == 'v23'
            assert host.deployment_ref == original.reference
        with pytest.raises(DataflowError, match='differs'):
            with admitted_worker_host(execution_binding=BINDING, deployment_ref=original.reference,
                                      provider_hint='ray_core'):
                pytest.fail('conflicting provider was admitted')


@pytest.mark.ray
def test_legacy_ray_requires_actual_connection_and_keeps_original_owner():
    ray = pytest.importorskip('ray')
    assert not ray.is_initialized()
    with pytest.raises(DataflowError, match='original connected driver'):
        with admitted_worker_host(execution_binding=BINDING, deployment_ref=None, provider_hint='ray_core'):
            pytest.fail('unconnected Ray intent was admitted')
    with tempfile.TemporaryDirectory(prefix='df-m08-hostref-', dir='/tmp') as root:
        namespace = 'm08-host-' + uuid.uuid4().hex
        ray.init(num_cpus=1, include_dashboard=False, logging_level='ERROR',
                 object_store_memory=80 * 1024**2, namespace=namespace, _temp_dir=root)
        try:
            job = ray.get_runtime_context().get_job_id()
            with admitted_worker_host(execution_binding=BINDING, deployment_ref=None,
                                      provider_hint='ray_core') as host:
                assert type(host) is WorkerHostRef and host.provider == 'ray_core'
                assert host.control.job_id == job and host.control.namespace == namespace
                assert host.control.node is ray._private.worker.global_worker.node
                assert host.control.deployment is None
            assert ray.is_initialized() and ray.get_runtime_context().get_job_id() == job
            original = PipelineWorkerDeployment('installed-ray', 'v8', 'ray_core', namespace)
            with pipeline_worker_binding(original):
                with admitted_worker_host(execution_binding=BINDING, deployment_ref=original.reference) as host:
                    assert host.control.deployment is original and host.control.job_id == job
            assert ray.is_initialized()
        finally:
            ray.shutdown()


@pytest.mark.ray
def test_owned_ray_job_survives_failed_exit_and_context_gc(monkeypatch):
    import gc
    import weakref
    ray = pytest.importorskip('ray')
    from ray.cluster_utils import Cluster
    from demiflow.execution.hosts.ray_connection import connect_ray_core
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='df-m08-owned-', dir='/tmp') as root:
        # Cluster writes its discovery file separately from the head's temp_dir.
        # Both locations belong to this fixture, including on a fresh TMPDIR.
        monkeypatch.setenv('RAY_TMPDIR', root)
        (Path(root) / 'ray').mkdir()
        cluster = Cluster(shutdown_at_exit=False)
        try:
            cluster.add_node(num_cpus=1, include_dashboard=False,
                object_store_memory=80 * 1024**2, temp_dir=root)
            monkeypatch.setenv('RAY_ADDRESS', cluster.address)
            owner = connect_ray_core(namespace='original-owned')
            connection = owner.__enter__()
            assert owner._owned

            @ray.remote(num_cpus=.1, max_restarts=0, max_task_retries=0)
            class Witness:
                def ping(self):
                    return 'original-owner-alive'

            witness = Witness.remote()
            assert ray.get(witness.ping.remote(), timeout=5) == 'original-owner-alive'
            failure = RuntimeError('physical cleanup unconfirmed')
            assert owner.__exit__(type(failure), failure, None) is False
            assert ray.get(witness.ping.remote(), timeout=2) == 'original-owner-alive'
            assert ray.get_runtime_context().get_job_id() == connection.job_id
            ray.kill(witness, no_restart=True)
            owner.__exit__(None, None, None)
            assert not ray.is_initialized()

            original = PipelineWorkerDeployment('owned-ray', 'v7', 'ray_core', 'gc-retained')
            with pipeline_worker_binding(original):
                owner = admitted_worker_host(execution_binding=BINDING, deployment_ref=original.reference)
                host = owner.__enter__()
                assert owner._connection_scope._owned
                witness = Witness.remote()
                assert ray.get(witness.ping.remote(), timeout=5) == 'original-owner-alive'
                weak = weakref.ref(owner)
                del owner
                gc.collect()
                assert weak() is None
                assert ray.get_runtime_context().get_job_id() == host.control.job_id
                assert ray.get(witness.ping.remote(), timeout=2) == 'original-owner-alive'
                ray.kill(witness, no_restart=True)
        finally:
            ray.shutdown()
            cluster.shutdown()
