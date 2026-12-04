"""Original14 staging custody consumed by the actual08 host probe carrier."""
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import domain_probe
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def _declared_binding(store, provider, hosts):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.storage.lease import protocol_identity
    root = dict(schema='demiflow.shared_posix_reclamation.v1', provider_id=provider,
        store_id=store.store_id, host_ids=sorted(hosts), root_v2=list(protocol_identity(store.root)),
        object_identity='root_nonce_inode_digest_v1', semantics={name: True for name in (
            'stable_cross_host_identifiers', 'coherent_flock', 'atomic_link', 'atomic_rename', 'durable_fsync')})
    protocol = 'shared-posix-object-lease-v1'
    return dict(reclamation_protocol=protocol, root_identity=root, capability_digest=identity([protocol, root]))


def test_actual_native_collector_proves_local_participation_without_execution_capacity(tmp_path):
    from contextlib import closing
    from demiflow.execution.contracts.dataflow import HostDescriptor
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.action_driver.services import _domain_proof_callbacks
    from demiflow.execution.hosts.configuration import _prepare_host_domain
    from demiflow.execution.hosts.domain_probe import _OriginalCollectorProbe
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.resources.process_observation import machine_identity
    actual = identity(['demiflow-native-host-v1', machine_identity()])
    with store_fixture(tmp_path) as (run, base, port):
        binding = _declared_binding(base, 'native_remote', (actual,))
        with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                bounds=base._bounds, reclamation_binding=binding)) as store:
            host = HostDescriptor(actual, 'native_remote', '0' * 64, (store.store_id,), {}, ())
            deadline = time.monotonic() + 5
            read, record = _domain_proof_callbacks(port._action, store, store._bounds, deadline=deadline)
            verified = _prepare_host_domain(host, probe=_OriginalCollectorProbe(host, store.reclamation_binding),
                store=store, bounds=store._bounds, deadline=deadline, provider=None,
                read_domain_proof=read, record_domain_proof=record, shared_memory=False)
            challenge, proof = read(host)
            assert proof.host_id == actual and proof.online_reclamation
            assert proof.root_identity == store.reclamation_binding['root_identity']
            assert not verified.logical_resources and not verified.isolation_capabilities
            assert not verified.shared_memory and consumed(run) == challenge.size_bytes == 32
            assert not list(store._staging.iterdir())
        base.close()


def test_declared_reclamation_refuses_missing_actual_collector_before_any_probe(tmp_path):
    from contextlib import closing
    from demiflow.execution.hosts.configuration import driver_hosts
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    with store_fixture(tmp_path) as (run, base, port):
        binding = _declared_binding(base, 'local', ('another-declared-host',))
        policy, _ = resolve_runtime_policy({}, run.limits, provider='local')
        with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                bounds=base._bounds, reclamation_binding=binding)) as store:
            def uncalled(*args):
                pytest.fail('No proof/challenge may precede original collector membership')
            with pytest.raises(DataflowError, match='Actual collector'):
                driver_hosts(port._action, policy, store, store._bounds, deadline_ms=2000,
                             read_domain_proof=uncalled, record_domain_proof=uncalled)
            with run.journal._connection() as db:
                assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone() is None
            assert not list(store._staging.iterdir())
        base.close()


def test_driver_reuses_durable_original_host_fact_after_unknown_record_reply(tmp_path):
    from dataclasses import replace
    from demiflow.execution.action_driver.services import _domain_proof_callbacks
    from demiflow.execution.hosts.configuration import driver_hosts
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    with store_fixture(tmp_path) as (run, store, port):
        policy, _ = resolve_runtime_policy({}, run.limits, provider='local')
        deadline = time.monotonic() + 10
        read, record = _domain_proof_callbacks(port._action, store, store._bounds, deadline=deadline)
        recorded = []
        def lost(host, challenge, proof):
            record(host, challenge, proof)
            recorded.append((host, challenge, proof))
            raise DataflowError('UNKNOWN_EFFECT', 'Original proof record reply lost')
        with pytest.raises(DataflowError, match='reply lost'):
            driver_hosts(port._action, policy, store, store._bounds,
                         deadline_ms=int((deadline-time.monotonic())*1000),
                         read_domain_proof=read, record_domain_proof=lost)
        host, challenge, proof = recorded[0]
        assert read(host) == (challenge, proof) and consumed(run) == 32
        hosts = driver_hosts(port._action, policy, store, store._bounds,
            deadline_ms=int((deadline-time.monotonic())*1000), read_domain_proof=read,
            record_domain_proof=record)
        assert len(hosts) == 1 and read(hosts[0]) == (challenge, proof)
        assert hosts[0].browser_network == 'isolated_http_v1'
        assert consumed(run) == 32 and not store._preparing_host_challenges
        assert not list(store._staging.iterdir())
        def wrong_root(host):
            ref, original = read(host)
            return ref, replace(original, namespace_digest='f' * 64)
        with pytest.raises(DataflowError, match='host, root or challenge'):
            driver_hosts(port._action, policy, store, store._bounds,
                deadline_ms=int((deadline-time.monotonic())*1000), read_domain_proof=wrong_root,
                record_domain_proof=record)
        assert consumed(run) == 32 and not list(store._staging.iterdir())
        store.close()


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
