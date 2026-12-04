"""Exact native callback paths in passive Forge inspection (M10-C-MODEL-CACHE).

Run with the M02 path declaration/normalizer from its actual branch. Project
functions are parsed, never imported; no model or cache is constructed here.
"""
import copy
import json
import sys
from pathlib import Path

import demiflow
import pytest

from demiflow.forge.platform import discover_catalog, native_handlers
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.schema import ForgeError


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


@pytest.fixture(scope='module')
def catalog():
    return discover_catalog(['demiflow.data'])


def model_flow(tmp_path, catalog, *, conditions='"when": keep, "cache_when": keep',
               predicate='def keep(value):\n    return True\n'):
    path = tmp_path / 'cached_model.py'
    path.write_text('''from demiflow import data

def trainer(request, context):
    raise AssertionError("training must not run")

class Predictor:
    def __init__(self, *, model, inputs, parameters):
        raise AssertionError("model must not be constructed")
    def __call__(self, batch):
        raise AssertionError("model must not run")

''' + predicate + '''
def run(*, source, cache_dir):
    rows = data.read_lance(source, version=1)
    predictor = data.PredictorSpec(factory=Predictor, inputs={"x":"x"}, input_schema={"x":"int64"}, output_schema={"score":"int64"}, batch_size=3, output_cardinality="one_to_one")
    recipe = data.TrainingRecipe(trainer=trainer, predictor=predictor, train_schema={"x":"int64"}, base_model_digest="''' + 'a' * 64 + '''", environment_digest="''' + 'b' * 64 + '''", model_format="native.test", budget={"optimizer_updates":3}, save_steps=[1,3], topology={"nodes":1,"world_size":1,"gpus_per_node":0})
    selected = rows.fit(recipe=recipe).select(steps=[1])
    return rows.map(selected, cache={"cache_dir":cache_dir, "version":"v1", ''' + conditions + '''}).take_all(max_rows=8,max_bytes=65536)
''')
    from demiflow.data.flow_contract import arrow_fields
    import pyarrow as pa
    source = str(tmp_path / 'input.lance')
    checker = FlowChecker(tmp_path, catalog, {'input': {
        'uri': source, 'version': 1, 'fields': arrow_fields(pa.schema({'x': pa.int64()}))}}, [])
    report = checker.inspect('cached_model.py:run', {'source': source, 'cache_dir': str(tmp_path / 'cache')})
    assert 'cached_model' not in sys.modules
    assert not (tmp_path / 'cache').exists()
    return report


def test_model_cache_paths_survive_json_catalog_and_keep_all_siblings(tmp_path, catalog):
    report = model_flow(tmp_path, json.loads(json.dumps(catalog)))
    assert report['status'] == 'checked', report['diagnostics']
    mapped, = [node for node in report['nodes'] if node['kind'] == 'map']
    assert set(mapped['callbacks']) == {'cache.when', 'cache.cache_when'}
    cache = mapped['analysis']['stream_arguments']['cache']
    assert cache['when'] == cache['cache_when'] == {'callable': 'cached_model:keep'}
    assert cache['version'] == 'v1' and mapped['analysis']['stream_arguments']['batch_size'] == 3
    assert cache['cache_dir'] == str(tmp_path / 'cache')


@pytest.mark.parametrize('predicate', [
    'async def keep(value):\n    return True\n',
    'def keep(value):\n    return 1\n',
    'def keep(value=True):\n    return value\n',
    'def keep(value):\n    yield True\n',
    'def keep(value, required):\n    return True\n',
    'class keep:\n    def __call__(self, value):\n        return True\n',
])
def test_native_predicate_still_requires_real_sync_boolean_function(tmp_path, catalog, predicate):
    report = model_flow(tmp_path, catalog, predicate=predicate)
    assert report['status'] != 'checked'
    assert report['diagnostics']


@pytest.mark.parametrize('conditions', [
    '"when": keep, "unknown_callback": keep',
    '"when": keep, "namespace": {"callback": keep}',
    '"when": {"nested": keep}',
    '"when": [keep]',
    '"when": {"callable": "cached_model:keep"}',
])
def test_declared_leaf_does_not_exempt_the_entire_cache(tmp_path, catalog, conditions):
    report = model_flow(tmp_path, catalog, conditions=conditions)
    assert report['status'] != 'checked'
    assert any(item.get('rule') == 'OP-02' for item in report['diagnostics']), report['diagnostics']


def test_tampered_catalogue_cannot_authorize_another_path(catalog):
    record = copy.deepcopy(next(item for item in catalog['objects'] if item['id'] == 'demiflow.data:Dataset.map'))
    paths = record['native_semantics']['callable_ports']
    assert len(paths) == 3
    paths[-1]['path'] = ('cache', 'unknown_callback')
    with pytest.raises(ForgeError, match='differs'):
        native_handlers(record)


def test_legacy_projection_keeps_original_direct_transform():
    record = next(item for item in discover_catalog(['demiflow.data'], version=2)['objects']
                  if item['id'] == 'demiflow.data:Dataset.map')
    assert record['native_semantics']['callable'] == 'fn'


def test_predicate_code_changes_original_source_binding(tmp_path, catalog):
    first = model_flow(tmp_path, catalog)
    changed = model_flow(tmp_path, catalog, predicate='def keep(value):\n    return False\n')
    assert first['status'] == changed['status'] == 'checked'
    assert first['binding']['sources']['cached_model.py'] != changed['binding']['sources']['cached_model.py']


def test_ordinary_map_keeps_direct_transform_and_native_row_result_conditions(tmp_path, catalog):
    (tmp_path / 'ordinary.py').write_text('''from demiflow import data
def increment(x: int) -> int:
    return x + 1
def keep_input(value):
    return value['id'] >= 0
def keep_result(value):
    return value > 0
def run(*, cache_dir):
    return data.range(3).map(increment, inputs={"x":"id"}, output="value", cache={
        "cache_dir":cache_dir, "version":"v1", "when":keep_input, "cache_when":keep_result
    }).take_all(max_rows=3, max_bytes=65536)
''')
    checker = FlowChecker(tmp_path, catalog, {}, [])
    report = checker.inspect('ordinary.py:run', {'cache_dir': str(tmp_path / 'cache')})
    assert report['status'] == 'checked', report['diagnostics']
    mapped, = [node for node in report['nodes'] if node['kind'] == 'map']
    assert mapped['operator']['name'] == 'increment'
    assert set(mapped['callbacks']) == {'cache.when', 'cache.cache_when'}
    assert not (tmp_path / 'cache').exists()
