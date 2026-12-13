"""demiflow.forge.testing.bind returns the arguments the platform passes to run() (development guide DF-08)."""
import importlib.util
import json
from pathlib import Path

import pytest

from demiflow.forge.development.check import register_flow
from demiflow.forge.project import initialize_project
from demiflow.forge.testing import bind

ENTRY = 'flows/generate.py:run'
PARAMS = 'configs/generate.json'
# A platform-owned location check the static rules cannot recognize: it fails once the output is bound.
GUARD = '    if output_table["uri"].split("/")[0] != "data":\n        raise ValueError("Answers must be written under data/")\n'


def _project(tmp_path, *, guarded=False):
    tmp_path.mkdir(parents=True, exist_ok=True)
    root = tmp_path / 'proj'
    initialize_project(root, name='bind-helper')
    for name in ('flows', 'configs', 'data'):
        (root / name).mkdir()
    (root / 'flows' / 'generate.py').write_text(
        'from demiflow import data\n'
        'def run(*, output_table, multiplier=2):\n'
        '    rows = [{"id": i, "value": i * multiplier} for i in range(1, 5)]\n'
        '    return data.from_items(rows).write_lance(output_table["uri"], mode=output_table["mode"]).run()\n',
        encoding='utf-8')
    (root / PARAMS).write_text(
        json.dumps({'output_table': {'kind': 'output', 'uri': 'data/gen.lance'}, 'multiplier': 2}), encoding='utf-8')
    register_flow(root, ENTRY, params=PARAMS)
    if guarded:
        source = root / 'flows/generate.py'
        source.write_text(source.read_text().replace('    rows =', GUARD + '    rows ='))
    return root.resolve()


def _run(root):
    spec = importlib.util.spec_from_file_location(f'bind_flow_{abs(hash(root))}', root / 'flows' / 'generate.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.run


def test_bind_returns_the_shape_run_receives(tmp_path):
    root = _project(tmp_path)
    arguments = bind(ENTRY, PARAMS, root=root)
    assert arguments == {'output_table': {'uri': str(root / 'data' / 'gen.lance'), 'mode': 'create',
                                          'expected_version': None}, 'multiplier': 2}
    assert bind(ENTRY, root=root) == arguments  # the entry's only registered parameter file
    out = (tmp_path / 'out').resolve()
    document = {'output_table': {'kind': 'output', 'uri': 'data/x/other.lance', 'mode': 'overwrite',
                                 'expected_version': 3}, 'multiplier': 5}
    assert bind(ENTRY, document, root=root)['output_table'] == {
        'uri': str(root / 'data' / 'x' / 'other.lance'), 'mode': 'overwrite', 'expected_version': 3}
    assert bind(ENTRY, document, root=root, outputs=out) == {
        'output_table': {'uri': str(out / 'data' / 'x' / 'other.lance'), 'mode': 'create', 'expected_version': None},
        'multiplier': 5}
    assert (out / 'data' / 'x').is_dir() and not (out / 'data' / 'x' / 'other.lance').exists()


def test_project_tests_may_import_the_helpers_flows_and_operators_may_not(tmp_path):
    from demiflow.forge.project_rules import check_source_import_boundaries

    root = _project(tmp_path)
    for rel in ('tests/test_generate.py', 'tests/test_other.py', 'flows/helper.py', 'operators/helper.py'):
        (root / rel).parent.mkdir(exist_ok=True)
    (root / 'tests' / 'test_generate.py').write_text('from demiflow.forge.testing import bind\n', encoding='utf-8')
    (root / 'tests' / 'test_other.py').write_text('import demiflow.forge.testing\nfrom demiflow.forge import testing\n',
                                                 encoding='utf-8')
    for rel in ('flows/helper.py', 'operators/helper.py'):
        (root / rel).write_text('from demiflow.forge.testing import bind\n', encoding='utf-8')
    (root / 'tests' / 'test_internal.py').write_text('from demiflow.forge.development.plan import check_plan\n', encoding='utf-8')
    _, issues = check_source_import_boundaries(root, ['tests/test_generate.py', 'tests/test_other.py',
                                                      'tests/test_internal.py', 'flows/helper.py', 'operators/helper.py'])
    assert sorted(d['path'] for d in issues if d['rule'] == 'DF-02') == [
        'flows/helper.py', 'operators/helper.py', 'tests/test_internal.py']


def test_bind_finds_the_project_and_refuses_unregistered_entries(tmp_path, monkeypatch):
    root = _project(tmp_path)
    monkeypatch.chdir(root / 'flows')
    assert bind(ENTRY)['output_table']['uri'] == str(root / 'data' / 'gen.lance')
    with pytest.raises(ValueError, match='未在 workspace.json 登记'):
        bind('flows/other.py:run')
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match='workspace.json'):
        bind(ENTRY)


def test_explicit_params_bind_an_entry_before_its_registration(tmp_path):
    root = _project(tmp_path)
    (root / 'flows' / 'draft.py').write_text((root / 'flows' / 'generate.py').read_text(encoding='utf-8'),
                                             encoding='utf-8')
    document = {'output_table': {'kind': 'output', 'uri': 'data/draft.lance'}, 'multiplier': 3}
    assert bind('flows/draft.py:run', document, root=root) == {
        'output_table': {'uri': str(root / 'data' / 'draft.lance'), 'mode': 'create', 'expected_version': None},
        'multiplier': 3}
    assert bind('flows/draft.py:run', PARAMS, root=root) == bind(ENTRY, PARAMS, root=root)
    with pytest.raises(ValueError, match='未在 workspace.json 登记'):
        bind('flows/draft.py:run', root=root)  # no registered parameter file to default to
    with pytest.raises(ValueError, match='does not exist'):
        bind('flows/missing.py:run', PARAMS, root=root)


def test_a_test_through_bind_runs_the_flow_as_the_platform_does(tmp_path):
    root = _project(tmp_path)
    out = (tmp_path / 'out').resolve()
    _run(root)(**bind(ENTRY, PARAMS, root=root, outputs=out))
    assert (out / 'data' / 'gen.lance').is_dir() and not (root / 'data' / 'gen.lance').exists()
    _run(root)(**bind(ENTRY, PARAMS, root=root))
    assert bind(ENTRY, {'source': {'uri': 'data/gen.lance'}}, root=root)['source'] == {
        'uri': str(root / 'data' / 'gen.lance'), 'version': 1}
    guarded = _project(tmp_path / 'guarded', guarded=True)
    with pytest.raises(ValueError, match='Answers must be written under data/'):
        _run(guarded)(**bind(ENTRY, PARAMS, root=guarded, outputs=out / 'guarded'))
    assert Path(guarded / PARAMS).is_file()
