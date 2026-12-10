"""Actual external roots/nonces; no fake main artifact root capability."""
from contextlib import closing
from pathlib import Path
import shutil
import time
from types import SimpleNamespace

import pytest

from demiflow.objects import LocalObjectStore, ObjectRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.configuration import verify_external_content_domain
from demiflow.execution.hosts.store_capabilities import external_content_namespace
from demiflow.execution.storage.lease import ObjectLease, record_protocol
from demiflow.execution.storage.objects import RunArtifactStore
from test_module_08_host_resources import _stop_endpoint
from demiflow.execution.hosts.endpoints import _EndpointBase


def _external(tmp_path):
    external = LocalObjectStore(tmp_path / 'external', read_domain='shared', domain_id='original', store_id='raw')
    # The test explicitly owns this persistent provider challenge. The08 prober
    # consumes it; production preparation/retention remains14/15's authority.
    challenge = external.put(bytes(range(32)), max_bytes=32)
    declaration = dict(provider='local_sha256_v1', retention='provider_persistent',
                       store_identity=external.recovery_identity())
    return external, challenge, declaration


def test_external_namespace_survives_normal_writes_but_rejects_replacement_and_alias(tmp_path):
    external, _, declaration = _external(tmp_path)
    original = declaration['store_identity']
    namespace = external_content_namespace(original, deadline=time.monotonic() + 2)
    external.put(b'normal immutable provider output')
    assert external_content_namespace(original, deadline=time.monotonic() + 2) == namespace
    prior = tmp_path / 'prior'
    external.directory.rename(prior)
    shutil.copytree(prior, external.directory)
    assert external_content_namespace(original, deadline=time.monotonic() + 2) != namespace
    alias = tmp_path / 'alias'
    alias.symlink_to(external.directory, target_is_directory=True)
    with pytest.raises(OSError):
        external_content_namespace(dict(original, directory=str(alias)), deadline=time.monotonic() + 2)
    with pytest.raises(DataflowError, match='deadline'):
        external_content_namespace(original, deadline=time.monotonic() - 1)


@pytest.mark.parametrize('provider', ['local', 'ray_core'])
def test_external_probe_reads_actual_full_nonce_and_never_grants_reclamation(tmp_path, provider):
    from contextlib import ExitStack
    import tempfile
    import uuid
    with ExitStack() as stack:
        if provider == 'ray_core':
            ray = pytest.importorskip('ray')
            assert not ray.is_initialized()
            directory = stack.enter_context(tempfile.TemporaryDirectory(prefix='df-m08-ext-', dir='/tmp'))
            ray.init(num_cpus=2, include_dashboard=False, logging_level='ERROR',
                     object_store_memory=80 * 1024**2, namespace='m08-ext-' + uuid.uuid4().hex,
                     _temp_dir=directory)
            stack.callback(ray.shutdown)
            host = SimpleNamespace(provider=provider, host_id='ray-' + ray.get_runtime_context().get_node_id())
        else:
            host = SimpleNamespace(provider=provider, host_id='local')
        external, challenge, declaration = _external(tmp_path)
        root = tmp_path / 'artifact'
        root.mkdir()
        bounds = _stop_endpoint(_EndpointBase, 'allocation', None)._services.bounds
        with closing(ObjectLease(root, create=True, exclusive=True)) as lease:
            record_protocol(root, lease.identity)
        with closing(RunArtifactStore(root=root, store_id='store', journal=None, bounds=bounds)) as store:
            original_slots = store.open_file_slots
            proof = verify_external_content_domain(host, declaration=declaration, challenge_ref=challenge,
                store=store, bounds=bounds, deadline=time.monotonic() + 10)
            assert proof.host_id == host.host_id and proof.store_id == 'raw'
            assert proof.challenge_digest == challenge.sha256 and proof.durable
            assert not proof.online_reclamation and proof.root_identity is None
            assert store.open_file_slots == original_slots
            (external.directory / challenge.sha256[:2] / challenge.sha256).write_bytes(b'x' * 32)
            with pytest.raises(DataflowError, match='original external content domain'):
                verify_external_content_domain(host, declaration=declaration, challenge_ref=challenge,
                    store=store, bounds=bounds, deadline=time.monotonic() + 5)
            assert store.open_file_slots == original_slots


@pytest.mark.parametrize('provider', ['local', 'native_remote'])
def test_publication_probes_actual_driver_without_worker_capacity(tmp_path, provider):
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.hosts.configuration import verify_external_publication_domain
    from demiflow.resources.process_observation import machine_identity
    from test_module_08_domain_proofs import _declared_binding
    from test_runtime_v3_artifact_accounting import store_fixture
    actual = 'local' if provider == 'local' else identity(['demiflow-native-host-v1', machine_identity()])
    external, challenge, declaration = _external(tmp_path)
    with store_fixture(tmp_path) as (_, base, port):
        binding = _declared_binding(base, provider, (actual,))
        with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                bounds=base._bounds, reclamation_binding=binding)) as store:
            before = store.open_file_slots
            proof = verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                store=store, bounds=store._bounds, deadline=time.monotonic() + 5)
            assert proof.host_id == actual and proof.store_id == 'raw'
            assert proof.challenge_digest == challenge.sha256
            assert proof.namespace_digest == external_content_namespace(
                declaration['store_identity'], deadline=time.monotonic() + 5)
            assert proof.durable and not proof.online_reclamation and proof.root_identity is None
            assert store.open_file_slots == before
            (external.directory / challenge.sha256[:2] / challenge.sha256).write_bytes(b'x' * 32)
            with pytest.raises(DataflowError, match='original external content domain'):
                verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                    store=store, bounds=store._bounds, deadline=time.monotonic() + 5)
            assert store.open_file_slots == before
        with pytest.raises(DataflowError, match='original reclamation binding'):
            verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                store=base, bounds=base._bounds, deadline=time.monotonic() + 5)
        base.close()


@pytest.mark.parametrize('use_worker_host', [False, True])
def test_owned_domain_uses_original_registered_owner_and_detects_changes(tmp_path, use_worker_host):
    import hashlib
    from demiflow.execution.hosts.configuration import verify_owned_content_domain
    from demiflow.execution.hosts.store_capabilities import owned_content_namespace
    from demiflow.execution.storage.object_resources import object_namespace, owner_bytes
    from test_module_08_domain_proofs import _declared_binding
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (run, base, port):
        logical = tmp_path / 'objects'
        namespace = run.object_namespace(logical)
        resource = object_namespace(run.ref.run_id, logical)
        assert resource in run.journal.object_roots()
        binding = None if use_worker_host else _declared_binding(base, 'local', ('local',))
        authority = {'worker_host': run.worker_host} if use_worker_host else {}
        with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                bounds=base._bounds, reclamation_binding=binding)) as store:
            before = store.open_file_slots
            proof = verify_owned_content_domain(resource=resource, store=store,
                bounds=store._bounds, deadline=time.monotonic() + 5, **authority)
            assert proof.host_id == 'local' and proof.store_id == resource['root_id']
            assert proof.challenge_digest == hashlib.sha256(owner_bytes(resource)).hexdigest()
            assert not proof.online_reclamation and proof.root_identity is None
            assert store.open_file_slots == before
            (namespace / 'normal-file').write_bytes(b'ordinary output')
            assert verify_owned_content_domain(resource=resource, store=store,
                bounds=store._bounds, deadline=time.monotonic() + 5, **authority) == proof
            marker = namespace / '.owner'
            marker.write_bytes(b'x' * len(owner_bytes(resource)))
            with pytest.raises(DataflowError, match='marker changed'):
                verify_owned_content_domain(resource=resource, store=store,
                    bounds=store._bounds, deadline=time.monotonic() + 5, **authority)
            marker.write_bytes(owner_bytes(resource))
            prior = namespace.with_name('original-root')
            namespace.rename(prior)
            shutil.copytree(prior, namespace)
            assert owned_content_namespace(resource, deadline=time.monotonic() + 5) != proof.namespace_digest
            shutil.rmtree(namespace)
            namespace.symlink_to(prior, target_is_directory=True)
            with pytest.raises(OSError):
                verify_owned_content_domain(resource=resource, store=store,
                    bounds=store._bounds, deadline=time.monotonic() + 5, **authority)
            namespace.unlink()
            prior.rename(namespace)
            assert store.open_file_slots == before
        base.close()


def test_owned_domain_worker_host_rejects_conflicts_and_keeps_original_binding(tmp_path):
    from dataclasses import replace
    from demiflow.execution.hosts.configuration import verify_owned_content_domain
    from demiflow.execution.storage.object_resources import object_namespace
    from test_module_08_domain_proofs import _declared_binding
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (run, base, port):
        logical = tmp_path / 'output'
        run.object_namespace(logical)
        resource = object_namespace(run.ref.run_id, logical)
        host = run.worker_host
        args = dict(resource=resource, store=base, bounds=base._bounds)
        before = base.open_file_slots
        with pytest.raises(DataflowError, match='one original host authority'):
            verify_owned_content_domain(**args, worker_host=host, provider=object(), deadline=time.monotonic()+5)
        with pytest.raises(DataflowError, match='original installed Worker host'):
            verify_owned_content_domain(**args, worker_host=replace(host, control=replace(host.control)),
                                        deadline=time.monotonic()+5)
        for deadline in (time.monotonic()-1, float('inf')):
            with pytest.raises(DataflowError, match='deadline'):
                verify_owned_content_domain(**args, worker_host=host, deadline=deadline)
        for members in (('local',), ('foreign-host',)):
            binding = _declared_binding(base, 'local', members)
            with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                    bounds=base._bounds, reclamation_binding=binding)) as store:
                original_slots = store.open_file_slots
                if members == ('local',):
                    proof = verify_owned_content_domain(resource=resource, store=store, bounds=base._bounds,
                        worker_host=host, deadline=time.monotonic()+5)
                    assert proof.host_id == 'local' and not proof.online_reclamation
                else:
                    with pytest.raises(DataflowError, match='outside the original proved membership'):
                        verify_owned_content_domain(resource=resource, store=store, bounds=base._bounds,
                            worker_host=host, deadline=time.monotonic()+5)
                assert store.open_file_slots == original_slots
        assert base.open_file_slots == before
        assert not run.directory.with_name(run.directory.name + '-driver-resources').exists()
        base.close()


@pytest.mark.parametrize('worker_mode', [None, 'thread'])
def test_original_driver_publication_needs_no_artifact_reclamation_capability(tmp_path, worker_mode):
    from dataclasses import replace
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from demiflow.execution.hosts.configuration import (
        driver_resources, verify_external_publication_domain, verify_owned_content_domain,
    )
    from demiflow.execution.storage.object_resources import object_namespace
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from test_module_08_domain_proofs import _declared_binding
    from test_runtime_v3_artifact_accounting import store_fixture
    external, challenge, declaration = _external(tmp_path)
    with local_capacity_domain(str(tmp_path / 'capacity')):
        with store_fixture(tmp_path) as (run, store, port):
            assert store.reclamation_binding is None
            policy, _ = resolve_runtime_policy({}, run.limits, provider='local')
            policy = replace(policy, worker_mode=worker_mode)
            resources, _, _ = driver_resources(port._action, policy,
                deployment=run.worker_host.control, store=store, bounds=store._bounds,
                deadline=time.monotonic() + 5)
            proof = verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                store=store, bounds=store._bounds, deadline=time.monotonic() + 5, provider=resources.provider)
            assert proof.host_id == 'local' and proof.store_id == 'raw' and not proof.online_reclamation
            logical = tmp_path / 'output'
            run.object_namespace(logical)
            resource = object_namespace(run.ref.run_id, logical)
            owned = verify_owned_content_domain(resource=resource, store=store, bounds=store._bounds,
                deadline=time.monotonic() + 5, provider=resources.provider)
            assert owned.host_id == 'local' and owned.store_id == resource['root_id']
            assert not owned.online_reclamation
            with pytest.raises(DataflowError, match='original installed provider'):
                verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                    store=store, bounds=store._bounds, deadline=time.monotonic() + 5,
                    provider=SimpleNamespace(provider='local', host_id='local'))
            # A supplied original GC binding is checked, never silently ignored.
            binding = _declared_binding(store, 'local', ('foreign-host',))
            with closing(RunArtifactStore(root=store.root, store_id=store.store_id, journal=port,
                    bounds=store._bounds, reclamation_binding=binding)) as foreign:
                with pytest.raises(DataflowError, match='outside the original proved membership'):
                    verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                        store=foreign, bounds=store._bounds, deadline=time.monotonic() + 5,
                        provider=resources.provider)
            store.close()


def test_publication_host_uses_live_run_admission_without_building_resources(tmp_path):
    from dataclasses import replace
    from demiflow.execution.hosts.configuration import current_publication_host
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError

    with RunContext.start(tmp_path / 'run') as run:
        host = run.worker_host
        assert current_publication_host(worker_host=host, deadline=time.monotonic() + 5) == 'local'
        with pytest.raises(DataflowError, match='original installed Worker host'):
            current_publication_host(worker_host=replace(host, control=replace(host.control)),
                                     deadline=time.monotonic() + 5)
        with pytest.raises(DataflowError, match='original admitted Worker host'):
            current_publication_host(worker_host=SimpleNamespace(**vars(host)), deadline=time.monotonic() + 5)
        with pytest.raises(DataflowError, match='deadline'):
            current_publication_host(worker_host=host, deadline=float('inf'))
        with pytest.raises(DataflowError, match='deadline'):
            current_publication_host(worker_host=host, deadline=time.monotonic() - 1)
        assert not run.directory.with_name(run.directory.name + '-driver-resources').exists()
    with pytest.raises(RecoveryContractError):
        _ = run.worker_host


@pytest.mark.parametrize('wrapped', [False, True])
def test_publication_host_native_observes_driver_not_remote_worker(tmp_path, wrapped):
    from dataclasses import replace
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.hosts.configuration import current_publication_host
    from demiflow.execution.hosts.native_deployment import (
        NativeWorkerDeployment, NativeWorkerHost, native_worker_deployments,
    )
    from demiflow.execution.hosts.pipeline_deployment import (
        PipelineWorkerDeployment, admitted_worker_host, pipeline_worker_binding,
    )
    from demiflow.execution.hosts.remote_session import RemoteHostRef
    from demiflow.resources.process_observation import machine_identity

    remote = NativeWorkerHost(RemoteHostRef('native', 'a' * 64, 'b' * 64,
        'example.invalid', 'test', '/tmp/known-hosts', '/tmp/key'), '/usr/bin/python3')
    native = NativeWorkerDeployment('native', tmp_path, tmp_path / 'bindings', (remote,))
    binding = PipelineWorkerDeployment('native', 'v1', 'native_remote', native=native)
    installed = pipeline_worker_binding(binding) if wrapped else native_worker_deployments((native,))
    execution = ('original-run', 1, 'original-fence', 'c' * 64)
    with installed:
        with admitted_worker_host(execution_binding=execution, deployment_ref='native',
                                  provider_hint='native_remote') as host:
            actual = current_publication_host(worker_host=host, deadline=time.monotonic() + 5)
            assert actual == identity(['demiflow-native-host-v1', machine_identity()])
            assert actual != remote.reference.host_id
            with pytest.raises(DataflowError, match='original installed Worker host'):
                current_publication_host(worker_host=replace(host, control=replace(host.control)),
                                         deadline=time.monotonic() + 5)
    with pytest.raises(DataflowError):
        current_publication_host(worker_host=host, deadline=time.monotonic() + 5)
    # Observation never opens SSH or creates native run/controller state.
    assert not native.bindings_root.exists()
