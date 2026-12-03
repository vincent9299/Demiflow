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
