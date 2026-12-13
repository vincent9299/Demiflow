"""Sequential admission reads source/permissions without running later actions."""
from copy import deepcopy
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution.contracts.pipeline import validate_action_permissions
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import inspect_modules, LIMITS
from demiflow.forge.runs.sequence_permissions import action_permissions, permitted_outputs, pin_passive_sources
from demiflow.forge.runtime.env import PythonSources
from demiflow.forge.schema import ForgeError


@pytest.fixture(scope='module')
def catalog():
    result = inspect_modules(['demiflow.data', 'demiflow.lance', 'demiflow.collect.raw_contract'],
                             Path(data.__file__).resolve().parents[1], LIMITS)
    assert result['inspection_complete'], result['diagnostics']
    return result


def inspect_flow(root, catalog, body):
    (root / 'flows').mkdir(exist_ok=True)
    (root / 'flows/main.py').write_text('from demiflow import data\n'
        'from demiflow.lance import LanceWriteSpec\n'
        'from demiflow.collect.raw_contract import FetchPolicy, LocalSource\n'
        'def run(*, target, minimum):\n' + body)
    target = str(root / 'output.lance')
    return FlowChecker(root, catalog, {}, {target: {'mode': 'create', 'expected_version': None}}).inspect(
        'flows/main.py:run', dict(target=target, minimum=2))


BODY = '''    rows = data.range(3)
    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]['count']
    if total < minimum:
        raise ValueError('incomplete input')
    return rows.write(LanceWriteSpec(target, mode='create'), mode='create').run()
'''


def test_count_validation_write_is_two_consumptions_and_a_target_permission(tmp_path, catalog):
    report = inspect_flow(tmp_path, catalog, BODY)
    assert report['status'] == 'checked', report['diagnostics']
    permission = action_permissions(report)
    assert [(row['ordinal'], row['action_id'], row['kind']) for row in permission['actions']] == [
        (1, 'action-1', 'take_all'), (2, 'action-2', 'run')]
    assert permission['actions'][0]['target_refs'] == []
    assert len(permission['actions'][1]['target_refs']) == 1
    outputs = permitted_outputs(permission)
    assert outputs[0]['parent_action_id'] == 'action-2'
    assert outputs[0]['mode'] == 'create' and outputs[0]['expected_version'] is None
    assert 'occurrence_id' not in outputs[0] and 'node_id' not in outputs[0]
    assert not Path(outputs[0]['uri']).exists()


@pytest.mark.parametrize('expression,kind', [
    ('take(1)', 'take'), ('take_all(max_rows=3, max_bytes=65536)', 'take_all'),
    ('iter_rows()', 'iter_rows'), ('iter_batches(batch_size=2)', 'iter_batches'),
    ('materialize()', 'materialize'), ('run()', 'run')])
def test_only_six_real_consumptions_count_literal_construction_is_passive(tmp_path, catalog, expression, kind):
    report = inspect_flow(tmp_path, catalog, '    return data.from_items([{"x": 1}]).' + expression + '\n')
    assert report['status'] == 'checked', report['diagnostics']
    permission = action_permissions(report)
    assert len(permission['actions']) == 1 and permission['actions'][0]['kind'] == kind
    assert next(row for row in permission['declarations'] if row['kind'] == 'from_items')['role'] == 'source'
    assert len(permission['actions'][0]['source_refs']) == 1


def test_native_fetch_values_are_passive_including_the_default_http_factory(tmp_path, catalog):
    report = inspect_flow(tmp_path, catalog,
        "    policy = FetchPolicy(local=LocalSource('/passive-only-root'))\n    return data.range(1).run()\n")
    assert report['status'] == 'checked', report['diagnostics']
    declared = next(row for row in report['nodes'] if row['kind'] == 'declare_fetch_policy')
    assert declared['normalized_parameters']['value']['local']['root'] == '/passive-only-root'
    assert not Path('/passive-only-root').exists()


@pytest.mark.parametrize('replacement', [
    "    if total < minimum:\n        return rows.run()\n",
    "    if total < minimum:\n        raise ValueError(rows.run())\n",
    "    rows = rows.limit(total)\n",
])
def test_runtime_values_may_stop_but_cannot_choose_a_graph_or_hide_consumption(tmp_path, catalog, replacement):
    report = inspect_flow(tmp_path, catalog, BODY.replace(
        "    if total < minimum:\n        raise ValueError('incomplete input')\n", replacement))
    assert report['status'] != 'checked'
    with pytest.raises(ForgeError, match='complete passive'):
        action_permissions(report)


@pytest.mark.parametrize('mutation', ['ordinal', 'source', 'target', 'future_value', 'extra_field'])
def test_permission_references_are_closed_and_verified_against_passive_facts(tmp_path, catalog, mutation):
    permission = deepcopy(action_permissions(inspect_flow(tmp_path, catalog, BODY)))
    first, second = permission['actions']
    if mutation == 'ordinal':
        second['ordinal'] = 3
    elif mutation == 'source':
        second['source_refs'] = []
    elif mutation == 'target':
        second['target_refs'] = []
    elif mutation == 'future_value':
        first['value_refs'] = [second['declaration_ref']]
    else:
        second['graph'] = {}
    with pytest.raises(ValueError):
        validate_action_permissions(permission)


def test_later_helper_is_passively_sealed_and_changed_bytes_rejected(tmp_path, catalog):
    (tmp_path / 'later.py').write_text('from demiflow import data\ndef tail():\n    return data.range(2).run()\n')
    report = inspect_flow(tmp_path, catalog,
        '    data.range(1).run()\n    from later import tail\n    return tail()\n')
    assert report['status'] == 'checked', report['diagnostics']
    assert len(action_permissions(report)['actions']) == 2
    sources = PythonSources(tmp_path)
    pin_passive_sources(sources, report)
    assert 'later.py' in sources.digests
    (tmp_path / 'later.py').write_text('raise RuntimeError("changed after inspection")\n')
    with pytest.raises(ForgeError, match='changed'):
        pin_passive_sources(sources, report)


def test_materialized_boundary_is_an_original_prior_action_not_reexecution(tmp_path, catalog):
    report = inspect_flow(tmp_path, catalog,
        '    saved = data.range(3).materialize()\n    return saved.run()\n')
    assert report['status'] == 'checked', report['diagnostics']
    permissions = action_permissions(report)
    first, second = permissions['actions']
    assert first['source_refs'] and second['source_refs'] == []
    assert second['value_refs'] == [first['declaration_ref']]
    # A later result cannot become available by changing action order, and its
    # original inputs cannot be relabelled as new sources of this consumption.
    future = deepcopy(permissions)
    future['actions'].reverse()
    for ordinal, action in enumerate(future['actions'], 1):
        action.update(ordinal=ordinal, action_id='action-' + str(ordinal))
    with pytest.raises(ValueError, match='earlier|owner'):
        validate_action_permissions(future)
    replay = deepcopy(permissions)
    replay['actions'][1]['source_refs'] = first['source_refs']
    with pytest.raises(ValueError, match='closure'):
        validate_action_permissions(replay)


def test_readonly_native_inspection_captures_first_graph_and_pins_later_permission(tmp_path):
    import json
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.project import initialize_project
    from demiflow.forge import project_workspace as ws
    from demiflow.forge.runs.inspector import run_operation
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    from demiflow.execution.contracts.pipeline import NATIVE_SEQUENCE_SUBMISSION_FORMAT

    root = tmp_path / 'workspace'
    initialize_project(root)
    (root / 'flows').mkdir()
    (root / 'data').mkdir()
    _, control = ws.load_workspace_control(root)
    expected = ws.content_digest(control)
    control['locations']['local'] = {'root': 'data', 'writable': True}
    ws.save_workspace_control(root, control, expected=expected)
    (root / 'flows/sequential.py').write_text('from demiflow import data\n'
        'def run(*, target):\n'
        '    rows = data.range(3)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < 2:\n'
        '        raise ValueError("incomplete input")\n'
        '    from flows.later import finish\n'
        '    return finish(rows=rows, target=target)\n')
    (root / 'flows/later.py').write_text('from demiflow.lance import LanceWriteSpec\n'
        'def finish(*, rows, target):\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()\n')
    entry = 'flows/sequential.py:run'
    parameters = {'format': 'demiflow_forge_flow_parameters_v1', 'arguments': {
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'sequential.lance'}}}
    (root / 'flows/sequential.json').write_text(json.dumps(parameters))
    declare_existing_flow(root, entry, params='flows/sequential.json')
    report = run_operation('native_submission_inspect', root, entry=entry, parameters=parameters,
        limits=DEFAULT_LIMITS)
    contract = report['native_contract']
    assert contract['format'] == NATIVE_SEQUENCE_SUBMISSION_FORMAT
    assert contract['kind'] == 'take_all' and contract['outputs'] == []
    assert [row['kind'] for row in contract['permissions']['actions']] == ['take_all', 'run']
    assert report['coverage']['remaining_actions'] == 'passive_permissions_only'
    assert 'flows/later.py' in report['binding']['sources']
    assert not (root / 'data/sequential.lance').exists()
    from demiflow.forge.runs.native_submission import prepare
    prepared, outputs = prepare(root, entry, parameters=parameters, limits=DEFAULT_LIMITS,
        metadata={}, inspector_op=lambda *args, **kwargs: deepcopy(report))
    output = next(iter(outputs.values()))
    assert output['publication'] == 'graph_write_permission_v1'
    assert output['parent_action_id'] == 'action-2' and output['action_id'] == output['permission_ref']
    assert 'occurrence_id' not in output
    grant = prepared['binding']['targets'][output['uri']]
    assert grant['baseline'] is None and grant['output']['permission_ref'] == output['permission_ref']
    assert not Path(output['uri']).exists()

    # The passive language is intentionally narrower than native construction.
    # A legal single-action entry keeps its original exact-graph admission.
    (root / 'flows/single.py').write_text('from demiflow import data\n'
        'def run():\n    marker = object()\n    return data.range(2).take(1)\n')
    (root / 'flows/single.json').write_text('{}')
    declare_existing_flow(root, 'flows/single.py:run', params='flows/single.json')
    single = run_operation('native_submission_inspect', root, entry='flows/single.py:run',
                       parameters={}, limits=DEFAULT_LIMITS)
    from demiflow.execution.contracts.pipeline import NATIVE_SUBMISSION_FORMAT
    assert single['native_contract']['format'] == NATIVE_SUBMISSION_FORMAT
    assert single['native_contract']['kind'] == 'take'
    assert 'permissions' not in single['native_contract']
