"""Original14 staging custody consumed by the actual08 host probe carrier."""
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import domain_probe
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_local_domain_write_uses_actual_original_grant_and_settles(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        challenge = store.put(iter([bytes(range(32))]), max_bytes=32,
                              media_type='application/octet-stream')
        host = SimpleNamespace(provider='local', host_id='local')
        domain_probe.verify_host_write(host, store=store, challenge=challenge,
            bounds=store._bounds, deadline=time.monotonic() + 5)
        assert consumed(run) == 32
        assert not list(store._staging.iterdir())
        assert store._pending_domain_write is None
        assert b''.join(store.read(challenge, max_bytes=32)) == bytes(range(32))
        store.close()


def test_unknown_domain_write_reuses_original_command_owner_and_charge(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, _):
        challenge = store.put(iter([bytes(range(32))]), max_bytes=32,
                              media_type='application/octet-stream')
        host = SimpleNamespace(provider='local', host_id='local')
        invoke = domain_probe.invoke_probe
        commands = []
        def lost_reply(*args, **kwargs):
            commands.append(args[1]['payload'])
            invoke(*args, **kwargs)  # Real physical write completed; caller has no reply.
            raise DataflowError('UNKNOWN_EFFECT', 'Original write reply lost')
        with monkeypatch.context() as patch:
            patch.setattr(domain_probe, 'invoke_probe', lost_reply)
            with pytest.raises(DataflowError, match='reply lost'):
                domain_probe.verify_host_write(host, store=store, challenge=challenge,
                    bounds=store._bounds, deadline=time.monotonic() + 5)
        pending = store._pending_domain_write
        assert consumed(run) == 64
        assert pending['command'] == commands[0]
        def replay(*args, **kwargs):
            assert args[1]['payload'] == commands[0]
            assert store._pending_domain_write is pending
            return invoke(*args, **kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(domain_probe, 'invoke_probe', replay)
            domain_probe.verify_host_write(host, store=store, challenge=challenge,
                bounds=store._bounds, deadline=time.monotonic() + 5)
        assert store._pending_domain_write is None
        assert consumed(run) == 32 and not list(store._staging.iterdir())
        store.close()


@pytest.mark.ray
def test_actual_ray_target_writes_before_driver_accepts_domain(tmp_path):
    import tempfile
    import uuid
    from demiflow.execution.contracts.dataflow import HostDescriptor
    from demiflow.execution.hosts.configuration import verify_host_domain
    ray = pytest.importorskip('ray')
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='df-m08-write-', dir='/tmp') as directory:
        ray.init(num_cpus=2, include_dashboard=False, logging_level='ERROR',
                 object_store_memory=80 * 1024**2, namespace='m08-write-' + uuid.uuid4().hex,
                 _temp_dir=directory)
        try:
            with store_fixture(tmp_path) as (run, store, _):
                challenge = store.put(iter([bytes(range(32))]), max_bytes=32,
                                      media_type='application/octet-stream')
                host = HostDescriptor(host_id='ray-' + ray.get_runtime_context().get_node_id(),
                    provider='ray_core', runtime_revision='0' * 64, store_domains=(store.store_id,),
                    logical_resources={'cpu_millis': 2000, 'memory_bytes': 128 * 1024**2},
                    isolation_capabilities=('cpu-map', 'stream'))
                proof = verify_host_domain(host, store=store, challenge=challenge,
                    bounds=store._bounds, deadline=time.monotonic() + 15)
                assert proof.host_id == host.host_id and proof.challenge_digest == challenge.digest
                assert proof.durable and consumed(run) == 32
                assert store._pending_domain_write is None and not list(store._staging.iterdir())
                store.close()
        finally:
            ray.shutdown()
