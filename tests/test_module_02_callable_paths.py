"""The original native declaration owns each exact nested predicate path."""
import copy
import json
from pathlib import Path

import pytest

import demiflow
from demiflow.data.dataset import Dataset
from demiflow.data.flow_contract import flow_api, validate_semantics, normalize_arguments


PARAMETERS = [{'name': name} for name in ('self', 'fn', 'cache')]


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def test_map_declares_only_two_exact_optional_cache_predicates():
    semantics = Dataset.map.__demiflow_flow__
    ports = semantics['callable_ports']
    assert ports == [
        {'name': 'fn', 'role': 'transform', 'optional': False},
        {'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True},
        {'name': 'cache', 'path': ('cache', 'cache_when'), 'role': 'predicate', 'optional': True},
    ]
    assert validate_semantics(semantics, PARAMETERS) == semantics
    # Catalogue transport must have exactly the same interpretation as the
    # original live declaration; this does not relax the host's equality check.
    wire = json.loads(json.dumps(semantics))
    assert validate_semantics(wire, PARAMETERS) == semantics
    assert type(wire['callable_ports'][1]['path']) is list


def test_old_single_port_and_historical_declarations_keep_their_shape():
    @flow_api('map', datasets=('self',), callable='fn')
    def old(self, fn):
        pass
    declaration = old.__demiflow_flow__
    assert declaration['callable_ports'] == [{'name': 'fn', 'role': 'transform', 'optional': False}]
    assert validate_semantics(json.loads(json.dumps(declaration)), PARAMETERS) == declaration
    legacy = {'format': 'demiflow_api_flow_v1', 'kind': 'map', 'datasets': ['self'],
              'effects': [], 'execution': 'lazy', 'callable': 'fn'}
    assert validate_semantics(legacy, PARAMETERS, historical=True) == legacy


def test_paths_are_detached_from_the_authoring_container():
    path = ['cache', 'when']
    port = {'name': 'cache', 'path': path, 'role': 'predicate', 'optional': True}
    decorated = flow_api('map', datasets=('self',), callable_ports=[
        {'name': 'fn', 'role': 'transform', 'optional': False}, port])(lambda self, fn, cache: None)
    path.append('undeclared')
    port['optional'] = False
    assert decorated.__demiflow_flow__['callable_ports'][1] == {
        'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True}


@pytest.mark.parametrize('path', [None, (), [], 'cache.when', {'cache': 'when'},
    ('other', 'when'), ('cache', ''), ('cache', 1), ('cache', True), ('cache',) + ('x',) * 16])
def test_invalid_paths_are_rejected_by_both_authoring_and_catalogue(path):
    ports = [{'name': 'cache', 'path': path, 'role': 'predicate', 'optional': True}]
    with pytest.raises(ValueError, match='callable port'):
        flow_api('map', datasets=('self',), callable_ports=ports)
    semantics = copy.deepcopy(Dataset.map.__demiflow_flow__)
    semantics['callable_ports'] = ports
    with pytest.raises(ValueError, match='callable port'):
        validate_semantics(semantics, PARAMETERS)


@pytest.mark.parametrize('ports', [
    [{'name': 'fn', 'role': 'transform', 'optional': False},
     {'name': 'fn', 'path': ('fn',), 'role': 'predicate', 'optional': True}],
    [{'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True}] * 2,
    [{'name': 'cache', 'role': 'predicate', 'optional': True},
     {'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True}],
    [{'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True},
     {'name': 'cache', 'role': 'predicate', 'optional': True}],
    [{'name': 'fn', 'role': 'transform', 'optional': False},
     {'name': 'cache', 'path': ('cache', 'when'), 'role': 'transform', 'optional': True}],
    [{'name': 'cache', 'path': ('cache', 'when'), 'role': 'transform', 'optional': False}],
    [{'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': False}],
    [{'name': 'cache', 'path': ('cache', str(i)), 'role': 'predicate', 'optional': True} for i in range(17)],
    [{'name': 'cache', 'path': ('cache', 'when'), 'role': 'predicate', 'optional': True, 'wildcard': True}],
])
def test_duplicate_overlapping_or_oversized_port_sets_are_not_authority(ports):
    with pytest.raises(ValueError, match='callable port'):
        flow_api('map', datasets=('self',), callable_ports=ports)
    semantics = copy.deepcopy(Dataset.map.__demiflow_flow__)
    semantics['callable_ports'] = ports
    with pytest.raises(ValueError, match='callable port'):
        validate_semantics(semantics, PARAMETERS)


def test_catalogue_still_requires_original_parameter_and_declaration_byte_bound():
    semantics = copy.deepcopy(Dataset.map.__demiflow_flow__)
    with pytest.raises(ValueError, match='absent parameters'):
        validate_semantics(semantics, [{'name': 'self'}, {'name': 'fn'}])
    semantics['callable_ports'][1]['path'] = ('cache', 'x' * 16384)
    with pytest.raises(ValueError, match='exceeds budget'):
        validate_semantics(semantics, PARAMETERS)


def test_map_normalization_keeps_original_cache_predicate_facts():
    cache = {'cache_dir': '/tmp/demiflow-m02-declaration-only', 'version': 'v1',
             'when': {'callable': 'project:keep'}, 'cache_when': {'callable': 'project:save'}}
    normalized = normalize_arguments('map', 'lazy', {'cache': cache})
    assert normalized['cache'] == cache
