"""Stopped cleanup requires the original actor, cluster and allocation facts."""
from copy import deepcopy
import time
import tempfile
from types import SimpleNamespace
import uuid

import pytest

ray = pytest.importorskip('ray')

from _ray_resource_shell import OwnedResourceShell
from demiflow.execution.hosts.execution_recovery import _OriginalRayExit
from demiflow.resources.contracts import ResourceError

pytestmark = pytest.mark.ray


@pytest.fixture(scope='module', autouse=True)
def cluster():
    assert not ray.is_initialized()
    with tempfile.TemporaryDirectory(prefix='df-ray-exit-', dir='/tmp') as directory:
        ray.init(num_cpus=1, include_dashboard=False, logging_level='ERROR',
                 object_store_memory=80 * 1024**2, namespace='stopped-' + uuid.uuid4().hex,
                 _temp_dir=directory)
        try:
            yield
        finally:
            ray.shutdown()


@pytest.fixture
def allocation():
    allocation, scope, boot, digest = uuid.uuid4().hex, 'original-scope', uuid.uuid4().hex, 'd' * 64
    actor = OwnedResourceShell.options(name='demiflow-worker-' + allocation, num_cpus=.1).remote({}, digest, boot)
    assert ray.get(actor.identity.remote(), timeout=15) == dict(spec_hash=digest, boot_id=boot)
    placement = dict(actor_id=actor._actor_id.hex(), ray_namespace=ray.get_runtime_context().namespace,
        ray_cluster_id=ray._private.worker.global_worker.node.cluster_id.hex(),
        expected_boot_id=boot, expected_spec_hash=digest)
    original = dict(spec_hash=digest, observation=dict(placement=placement, boot_id=boot))

    def read(scope_id, allocation_id):
        assert (scope_id, allocation_id) == (scope, allocation)
        return deepcopy(original)

    def cleanup(scope_id, allocation_id):
        read(scope_id, allocation_id)
        return dict(spec_hash=digest, effective={})

    state = SimpleNamespace(read_allocation_identity=read, read_cleanup_allocation=cleanup)
    try:
        yield actor, state, original, dict(scope_id=scope, allocation_id=allocation, boot_id=boot)
    finally:
        ray.kill(actor, no_restart=True)


@pytest.mark.parametrize('already_dead', [False, True])
def test_original_actor_is_retired_only_after_actual_death(allocation, already_dead):
    actor, state, original, exact = allocation
    if already_dead:
        ray.kill(actor, no_restart=True)
        deadline = time.monotonic() + 10
        while ray._private.state.actors(actor._actor_id.hex()).get('State') != 'DEAD':
            assert time.monotonic() < deadline
            time.sleep(.01)
    provider = _OriginalRayExit(state, {'provider': 'ray_core'}, time.monotonic() + 15)
    result = provider.ensure_absent(exact, 10000)
    assert result['cleanup'] == 'CONFIRMED' and result['allocation_id'] == exact['allocation_id']
    assert ray._private.state.actors(actor._actor_id.hex())['State'] == 'DEAD'


@pytest.mark.parametrize('field', ['ray_cluster_id', 'expected_spec_hash', 'expected_boot_id'])
def test_changed_original_identity_cannot_kill_the_named_actor(allocation, field):
    actor, state, original, exact = allocation
    original['observation']['placement'][field] = 'f' * 64
    provider = _OriginalRayExit(state, {'provider': 'ray_core'}, time.monotonic() + 15)
    with pytest.raises(ResourceError) as error:
        provider.ensure_absent(exact, 10000)
    assert error.value.code == 'ARTIFACT_MISMATCH'
    assert ray.get(actor.identity.remote(), timeout=5)['boot_id'] == exact['boot_id']


def test_missing_original_actor_state_is_not_death_evidence(allocation):
    actor, state, original, exact = allocation
    original['observation']['placement']['actor_id'] = '0' * len(actor._actor_id.hex())
    provider = _OriginalRayExit(state, {'provider': 'ray_core'}, time.monotonic() + 15)
    assert provider.ensure_absent(exact, 10000)['cleanup'] == 'UNCONFIRMED'
    assert ray.get(actor.identity.remote(), timeout=5)['boot_id'] == exact['boot_id']


def test_missing_original_cluster_coordinates_cannot_fall_back_to_a_name(allocation):
    actor, state, original, exact = allocation
    del original['observation']['placement']['ray_cluster_id']
    provider = _OriginalRayExit(state, {'provider': 'ray_core'}, time.monotonic() + 15)
    with pytest.raises(ResourceError) as error:
        provider.ensure_absent(exact, 10000)
    assert error.value.code == 'CLEANUP_UNCONFIRMED'
    assert ray.get(actor.identity.remote(), timeout=5)['boot_id'] == exact['boot_id']
