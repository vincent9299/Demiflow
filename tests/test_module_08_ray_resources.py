"""Original Ray actor identity, temporary outages, and partial cleanup."""
from pathlib import Path
import tempfile
import time
import uuid
import threading

import demiflow
import pytest

ray = pytest.importorskip('ray')
from ray.exceptions import ActorUnavailableError
from _ray_resource_shell import ResourceShellConnector
from test_u4_resources_ray_device import _plain_request, _immutable
from demiflow.resources.contracts import ResourceError
from demiflow.resources.ray import RayResourceProvider

pytestmark = pytest.mark.ray


@pytest.fixture(scope='module', autouse=True)
def cluster():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='df-m08-ray-', dir='/tmp') as root:
        ray.init(num_cpus=2, include_dashboard=False, logging_level='ERROR',
                 object_store_memory=80 * 1024**2, namespace='m08-' + uuid.uuid4().hex, _temp_dir=root)
        try:
            yield
        finally:
            ray.shutdown()


@pytest.fixture
def actor():
    allocation, scope, boot = uuid.uuid4().hex, 'scope', uuid.uuid4().hex
    connector = ResourceShellConnector()
    connector.stage(allocation, {'boot_id': boot})
    provider = RayResourceProvider(connector, provision_timeout_s=10)
    immutable = _immutable(provider, scope, allocation, _plain_request(allocation))
    observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 15)
    assert observed['phase'] == 'RUNNING'
    exact = {'allocation_id': allocation, 'scope_id': scope, 'boot_id': boot,
             'provider_uid': observed['provider_uid']}
    try:
        yield provider, immutable, exact
    finally:
        assert provider.ensure_absent(exact, 10000)['cleanup'] == 'CONFIRMED'


def test_temporary_actor_unavailability_never_forgets_or_refunds(actor, monkeypatch):
    provider, immutable, exact = actor
    allocation = exact['allocation_id']
    original = provider._actors[allocation]
    def unavailable(*args, **kwargs):
        raise ActorUnavailableError('temporary transport loss', original[0]._actor_id.binary())
    with monkeypatch.context() as patch:
        patch.setattr(ray, 'get', unavailable)
        patch.setattr(ray, 'kill', lambda *args, **kwargs: None)
        observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 1)
        assert observed['observation'] == 'STALE_UNKNOWN'
        assert provider.inspect(exact['scope_id'], None, deadline=time.monotonic() + 1)['allocations'][0]['observation'] == 'STALE_UNKNOWN'
        assert provider.ensure_absent(exact, 100)['cleanup'] == 'UNCONFIRMED'
    assert provider._actors[allocation] == original
    assert allocation in provider._owned and allocation in provider._validated
    assert allocation not in provider._deaths
    assert ray.get(original[0].identity.remote(), timeout=2)['boot_id'] == exact['boot_id']


def test_partial_device_cleanup_retains_exact_death_proof_and_handle(actor, monkeypatch):
    provider, immutable, exact = actor
    allocation = exact['allocation_id']
    original = provider._actors[allocation]
    def unsettled(*args, **kwargs):
        raise ResourceError('CLEANUP_UNCONFIRMED', 'device ledger lock expired')
    with monkeypatch.context() as patch:
        patch.setattr(provider, '_release_devices', unsettled)
        with pytest.raises(ResourceError, match='device ledger'):
            provider.ensure_absent(exact, 10000)
    proof = provider._deaths[allocation]['proof']
    assert provider._actors[allocation] == original
    assert allocation in provider._owned and allocation in provider._validated
    assert provider.ensure_absent({**exact, 'boot_id': 'another'}, 1000)['cleanup'] == 'UNCONFIRMED'
    result = provider.ensure_absent(exact, 1000)
    assert result['cleanup'] == 'CONFIRMED' and result['evidence_ref'] == proof
    assert allocation not in provider._actors and allocation not in provider._owned


def test_name_lookup_timeout_retains_one_original_operation(monkeypatch):
    allocation, boot = uuid.uuid4().hex, uuid.uuid4().hex
    connector = ResourceShellConnector()
    connector.stage(allocation, {'boot_id': boot})
    provider = RayResourceProvider(connector, provision_timeout_s=10)
    immutable = _immutable(provider, 'scope', allocation, _plain_request(allocation))
    actual_get_actor = ray.get_actor
    release, entered = threading.Event(), threading.Event()
    calls = []

    def delayed(name, *, namespace):
        calls.append((name, namespace))
        entered.set()
        assert release.wait(5)
        return actual_get_actor(name, namespace=namespace)

    with monkeypatch.context() as patch:
        patch.setattr(ray, 'get_actor', delayed)
        started = time.monotonic()
        try:
            with pytest.raises(ResourceError, match='still outstanding'):
                provider.ensure_present(allocation, immutable, deadline=started + .05)
            assert time.monotonic() - started < .5 and entered.is_set()
            pending = provider._pending_lookup
            with pytest.raises(ResourceError, match='still outstanding'):
                provider.ensure_present(allocation, immutable, deadline=time.monotonic() + .02)
            with pytest.raises(ResourceError, match='not been consumed'):
                provider._lookup_actor('another', namespace=ray.get_runtime_context().namespace,
                                       deadline=time.monotonic() + .02)
            assert provider._pending_lookup is pending and len(calls) == 1
            assert allocation not in provider._actors and allocation not in provider._never_created
        finally:
            release.set()
            provider._pending_lookup[2].join(5)
    observed = provider.ensure_present(allocation, immutable, deadline=time.monotonic() + 10)
    assert observed['phase'] == 'RUNNING' and len(calls) == 1 and provider._pending_lookup is None
    assert provider.ensure_absent({'scope_id': 'scope', 'allocation_id': allocation,
        'boot_id': boot, 'provider_uid': observed['provider_uid']}, 10000)['cleanup'] == 'CONFIRMED'
