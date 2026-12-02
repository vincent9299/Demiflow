"""Public fetch declarations retain passive inspection and sequential grants."""
from pathlib import Path

import demiflow
import demiflow.collect as collect

from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import PUBLIC_MODULES, LIMITS, inspect_modules
from demiflow.forge.runs.sequence_permissions import action_permissions, permitted_outputs


def test_public_fetch_catalog_does_not_invoke_lazy_getters(monkeypatch):
    def forbidden(name):
        raise AssertionError('catalog invoked a runtime lazy getter: ' + name)
    monkeypatch.setattr(collect, '__getattr__', forbidden)
    catalog = inspect_modules(('demiflow.collect',), Path(demiflow.__file__).parent, LIMITS)
    assert catalog['inspection_complete'], catalog['diagnostics']
    declarations = {row['id']: row for row in catalog['objects']}
    for name in ('FetchPolicy', 'LocalSource', 'HttpSource', 'CosSource'):
        record = declarations['demiflow.collect:' + name]
        assert record['origin']['module'] == 'demiflow.collect.raw_contract'
        assert record['native_semantics']['role'] == 'value'


def test_public_fetch_catalog_rejects_foreign_export_targets(monkeypatch):
    monkeypatch.setattr(collect, '_EXPORTS', {**collect._EXPORTS, 'FetchPolicy': ('os', 'system')})
    catalog = inspect_modules(('demiflow.collect',), Path(demiflow.__file__).parent, LIMITS)
    assert not catalog['inspection_complete']
    assert any('outside the platform' in str(row) for row in catalog['diagnostics'])


def test_public_fetch_materialize_and_write_have_both_original_permissions(tmp_path):
    from demiflow.forge.project import initialize_project
    from demiflow.forge.project_bindings import resolve_flow_resources
    from demiflow.workbench.projects import workspace as ws

    initialize_project(tmp_path)
    source_root, target = tmp_path / 'raw', tmp_path / 'out.lance'
    source_root.mkdir()
    control = ws.read_control(tmp_path / 'workspace.json')
    previous = ws.content_digest(control)
    control['locations']['local'] = {'root': 'raw', 'writable': False}
    ws.write_control(tmp_path / 'workspace.json', control, expected=previous)
    flows = tmp_path / 'flows'
    flows.mkdir()
    (flows / 'run.py').write_text('''from demiflow import data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.lance import LanceWriteSpec

def run(*, target):
    rows = data.from_items([{'raw': 'body.bin'}]).map_fetch(
        request='raw', output='fetched',
        policy=FetchPolicy(local=LocalSource(''' + repr(str(source_root)) + ''')),
        layout='bytes', max_bytes=4096, concurrency=1).materialize()
    return rows.write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()
''')
    catalog = inspect_modules(PUBLIC_MODULES, Path(demiflow.__file__).parent, LIMITS)
    assert catalog['inspection_complete'], catalog['diagnostics']
    report = FlowChecker(tmp_path, catalog, {}, {str(target): {'mode': 'create', 'expected_version': None}},
        resource_resolver=lambda tree, refs, bindings: resolve_flow_resources(
            tmp_path, tree, refs, bindings, control=control)).inspect(
        'flows/run.py:run', {'target': {'uri': str(target)}})
    assert report['status'] == 'checked', report['diagnostics']
    permissions = action_permissions(report)
    assert [action['kind'] for action in permissions['actions']] == ['materialize', 'run']
    assert [action['action_id'] for action in permissions['actions']] == ['action-1', 'action-2']
    output, = permitted_outputs(permissions)
    assert output['uri'] == str(target) and output['parent_action_id'] == 'action-2'
    assert not list(source_root.iterdir()) and not target.exists()
