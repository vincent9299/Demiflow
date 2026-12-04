"""The sealed worker can count with a custom local encoding, fully offline."""
import pytest

from demiflow.forge.runs import manager as runs

from demiflow.workbench.projects import workspace as ws
from test_forge_runs import base, root, custom, execute, rows
from test_map_prompt_async import server
from test_operator_foundation_models import model_files
from test_local_token_resource import declaration


def test_sealed_local_token_resource_and_model_execution(root, server):
    model_files(root)
    budget = declaration(root)
    text = (root / 'flows/model.py').read_text().replace('max_requests=2, options=', 'max_requests=2, token_budget=' + repr(budget) + ', options=')
    text = text.replace('data.read_lance(source, version=1)',
        "data.read_lance(source['uri'], version=source['version'], columns=['case_id']).limit(2).rename_columns({'case_id': 'item'}).materialize()")
    text = text.replace('LanceWriteSpec(target,', "LanceWriteSpec(target['uri'],")
    # A dependency outside the bound environment cannot silently participate.
    with pytest.raises(ValueError, match='dependencies.*snapshot'):
        custom(root, text.removeprefix('from demiflow import data\n'))
    assert server['requests'] == []
    _, workspace, _ = ws.load_workspace(root)
    ws.bind_platform(root, expected=workspace['platform']['digest'], extras=['llm', 'tokens'])
    prepared = custom(root, text.removeprefix('from demiflow import data\n'))
    directory = runs.directory(root, prepared['run_id'])
    sealed = directory / 'source/flows/bytes.bpe'
    assert sealed.read_bytes() == (root / 'flows/bytes.bpe').read_bytes()
    original = sealed.read_bytes()
    sealed.write_bytes(b'changed')
    with pytest.raises(ValueError, match='Sealed resource'):
        runs.verify_seal(directory, runs._load(root, prepared['run_id'])[1]['manifest'])
    sealed.write_bytes(original)
    (root / 'flows/bytes.bpe').write_bytes(b'changed')
    with pytest.raises(ValueError, match='stale|changed'):
        runs.start(root, prepared['run_id'], expected=prepared['digest'])
    (root / 'flows/bytes.bpe').write_bytes(original)
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    assert len(server['requests']) == len(rows(root, result)) == 2
    assert all(row['answer'] == 'ok' for row in rows(root, result))


def test_dependency_preflight_uses_consumed_passive_facts_and_bound_snapshot():
    from demiflow.forge.runs.native_submission import _require_bound_dependencies
    from demiflow.forge.schema import ForgeError
    report = dict(actions=['consume'], edges=[{'from': 'operator', 'to': 'consume'}], value_edges=[],
        nodes=[{'id': 'operator', 'analysis': {'required_distributions': ['Example_Package']}},
               {'id': 'unused', 'analysis': {'required_distributions': ['not-in-this-run']}},
               {'id': 'consume', 'analysis': {}}])
    _require_bound_dependencies(report, {'dependencies': [{'name': 'example-package', 'status': 'installed'}]})
    with pytest.raises(ForgeError, match='dependencies.*snapshot'):
        _require_bound_dependencies(report, {'dependencies': [{'name': 'example-package', 'status': 'missing'}]})


def test_incomplete_inspection_still_checks_actual_first_graph_dependencies(root, server):
    """A legal construction loop cannot hide a native optional dependency."""
    import json
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.runs.sequence_permissions import inspect_permissions
    from demiflow.forge.project import location_root
    model_files(root)
    budget = declaration(root)
    text = (root / 'flows/model.py').read_text()
    text = text.replace('    schema =', '    for unused in range(1):\n        pass\n    schema =')
    text = text.replace('max_requests=2, options=', 'max_requests=2, token_budget=' + repr(budget) + ', options=')
    text = text.replace('data.read_lance(source, version=1)',
        "data.read_lance(source['uri'], version=source['version'], columns=['case_id']).rename_columns({'case_id': 'item'})")
    # One actual graph: no preceding materialize or unproved second action.
    text = text.replace('.materialize()', '').replace('LanceWriteSpec(target,', "LanceWriteSpec(target['uri'],")
    (root / 'flows/custom.py').write_text(text)
    parameters = {'format': 'demiflow_forge_flow_parameters_v1', 'arguments': {
        'source': {'kind': 'table', 'alias': 'candidates'},
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'custom.lance'}}}
    (root / 'flows/custom.json').write_text(json.dumps(parameters))
    entry = 'flows/custom.py:run'
    declare_existing_flow(root, entry, params='flows/custom.json')
    _, control, _ = ws.load_workspace(root)
    _, reference, source = ws.table_binding(root, control, 'candidates')
    arguments = {'source': {'uri': str(source), 'version': reference.lance_version},
        'target': {'uri': str(location_root(root, control['locations']['local']) / 'custom.lance')}}
    # The unsupported construction loop precedes all Dataset operations, so
    # static inspection cannot reach any table metadata. Real preparation
    # below resolves and verifies those same bindings in its isolated worker.
    permissions, passive = inspect_permissions(root, entry, arguments, {}, {}, control=control)
    assert permissions is None and passive['status'] != 'checked'
    with pytest.raises(ValueError, match='dependencies.*snapshot'):
        runs.prepare(root, entry, params='flows/custom.json')
    assert server['requests'] == []
    _, workspace, _ = ws.load_workspace(root)
    ws.bind_platform(root, expected=workspace['platform']['digest'], extras=['llm', 'tokens'])
    prepared = runs.prepare(root, entry, params='flows/custom.json')
    assert prepared['status'] == 'prepared'
    assert prepared['report']['coverage']['execution'] == 'not_run'
    prompt = next(node for node in prepared['report']['nodes'] if node['kind'] == 'prompt')
    assert 'tiktoken' in prompt['analysis']['required_distributions']
    assert server['requests'] == []
