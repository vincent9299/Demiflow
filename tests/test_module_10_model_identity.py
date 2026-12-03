"""Cache identity uses the fixed model selection; stale effects never cross work."""
from types import SimpleNamespace

import pytest

from demiflow.data.result_cache import CacheCall
from demiflow.execution.contracts.dataflow import EffectCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_models import make_effect_transport
from demiflow.execution.operator_bindings.work import _cache_model_identity


def bind(cache, model):
    cache.bind_checkpoint_cache('owner', program_digest='a' * 64, model_identity=model,
        snapshot_function=lambda *a: None, restore_function=lambda *a: None,
        snapshot_instance=lambda *a: None, restore_instance=lambda *a: None)


def test_fixed_manifest_step_and_predictor_separate_cache_keys(tmp_path):
    original = dict(manifest_digest='b' * 64, step=1, predictor_digest='a' * 64)
    keys = []
    for index, model in enumerate([original, original | {'step': 2},
            original | {'manifest_digest': 'c' * 64}, original | {'predictor_digest': 'd' * 64}]):
        cache = CacheCall(lambda row: row, tmp_path / str(index), 'v1')
        bind(cache, model)
        keys.append(cache.prepare({'input': 1})[1])
    assert len(set(keys)) == 4
    cache = CacheCall(lambda row: row, tmp_path / 'stable', 'v1')
    bind(cache, original)
    original['step'] = 9
    assert cache.prepare({'input': 1})[1] == keys[0]
    with pytest.raises(ValueError, match='identity differs'):
        bind(cache, original)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('change', [dict(step=True), dict(step=0), dict(step=2**63),
    dict(manifest_digest='unproved'), dict(epoch=2), dict(uri='file:///temporary')])
def test_cache_rejects_unproven_or_scheduling_identity(tmp_path, change):
    cache = CacheCall(lambda row: row, tmp_path / 'cache', 'v1')
    with pytest.raises(ValueError, match='fixed manifest'):
        bind(cache, dict(manifest_digest='b' * 64, step=1, predictor_digest='a' * 64) | change)
    with pytest.raises(DataflowError, match='authenticated program'):
        cache.prepare({'input': 1})


def test_original_assignment_projection_excludes_paths_and_epoch():
    model = dict(manifest_digest='b' * 64, step=1, predictor_digest='a' * 64,
        snapshot={'model_uri': 'file:///first'}, allocation='first', epoch=1)
    spec = SimpleNamespace(configuration={'predict_step': 1, 'program': 'node'})
    services = SimpleNamespace(assignment=SimpleNamespace(model_bindings={'node': model}),
        programs={'node': SimpleNamespace(digest='a' * 64)})
    first = _cache_model_identity(spec, services=services, occurrence='node')
    model.update(snapshot={'model_uri': 'file:///relocated'}, allocation='next', epoch=2)
    assert _cache_model_identity(spec, services=services, occurrence='node') == first
    model['step'] = 2
    with pytest.raises(DataflowError, match='original sealed predictor'):
        _cache_model_identity(spec, services=services, occurrence='node')


def test_stopped_effect_does_not_dispatch_and_late_response_stays_fenced():
    stopped, sent = [True], []
    def check():
        if stopped[0]:
            raise DataflowError('FENCED', 'original work stopped')
    def effect(command):
        sent.append(command)
        stopped[0] = True
        return SimpleNamespace(operation_id=command.operation_id)
    transport = make_effect_transport(SimpleNamespace(effect=effect), actor_id='node',
        bounds=None, check_active=check)
    command = EffectCommand(operation_id='a'*64, kind='lookup', effect_id='effect',
        actor_id='node', request_digest='b'*64, payload_ref=None, budget={})
    with pytest.raises(DataflowError, match='original work stopped'):
        transport.lookup(command)
    assert not sent
    stopped[0] = False
    with pytest.raises(DataflowError, match='original work stopped'):
        transport.lookup(command)
    assert sent == [command]
