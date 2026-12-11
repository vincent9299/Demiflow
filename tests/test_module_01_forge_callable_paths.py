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
