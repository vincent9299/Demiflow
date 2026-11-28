"""Regression tests for the 2026-11-25 consolidated Forge/workbench gap fixes."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from demiflow.forge.api_reference import build_reference
from demiflow.forge.pipeline_check import check_project
from demiflow.forge.project import initialize_project, load_project
from demiflow.forge.development.check import register_flow
from demiflow.forge.project_rules import _stale_operator_example_docs, check_project_hygiene
from demiflow.forge.development import build_rework_prompt
from demiflow.forge.project_guard import capture_protected_files, enforce_protected_files


@pytest.fixture(scope='module')
def reference():
    return build_reference()


def _project(tmp_path, name='gap-proj'):
    proj = tmp_path / name
    initialize_project(proj, name=name)
    (proj / 'packages' / 'viewpkg').mkdir(parents=True)
    (proj / 'packages' / 'viewpkg' / '__init__.py').write_text('def view(rows):\n    """查看样本。"""\n    return rows\n', encoding='utf-8')
    return proj


def test_hook_guards_packages_and_workspace_json(tmp_path):
    proj = _project(tmp_path)
    ws_before = (proj / 'workspace.json').read_text(encoding='utf-8')
    snap = capture_protected_files(proj)
    assert 'workspace.json' in snap and 'packages/viewpkg/__init__.py' in snap

    (proj / 'packages' / 'viewpkg' / '__init__.py').write_text('def view(rows):\n    return []\n', encoding='utf-8')
    (proj / 'packages' / 'new_tool.py').write_text('def t():\n    return 1\n', encoding='utf-8')
    (proj / 'packages' / 'pkg').mkdir()
    (proj / 'packages' / 'pkg' / 'x.py').write_text('X = 1\n', encoding='utf-8')
    (proj / 'workspace.json').write_text('{"name": "x", "entries": {}, "locations": {"a": {}}}', encoding='utf-8')

    violations = enforce_protected_files(proj, snap)
    assert set(violations) == {'packages/viewpkg/__init__.py', 'packages/new_tool.py', 'packages/pkg/x.py', 'workspace.json'}
    assert '查看样本' in (proj / 'packages' / 'viewpkg' / '__init__.py').read_text(encoding='utf-8')
    assert not (proj / 'packages' / 'new_tool.py').exists()
    assert not (proj / 'packages' / 'pkg').exists()
    assert (proj / 'workspace.json').read_text(encoding='utf-8') == ws_before
    prompt = build_rework_prompt(None, None, project_root=proj, protected_violations=violations)
    assert 'packages/' in prompt and 'demiflow forge add flow' in prompt


def test_hook_keeps_host_layout_writes(tmp_path):
    proj = _project(tmp_path)
    (proj / 'pyproject.toml').write_text(
        '[tool.demiflow.packages]\nviewpkg = {source = "vendored", path = "packages/viewpkg"}\n',
        encoding='utf-8',
    )
    (proj / 'flows').mkdir()
    (proj / 'flows' / 'demo.py').write_text('from demiflow.data import range\ndef run():\n    return range(1).count()\n', encoding='utf-8')
    snap = capture_protected_files(proj)

    # Legitimate host actions during the turn: register_flow (workspace.json + .forge/state.json)
    # and authorized vendor write into packages/.
    register_flow(proj, 'flows/demo.py:run')
    (proj / 'packages' / 'vend2').mkdir()
    (proj / 'packages' / 'vend2' / '__init__.py').write_text('X = 1\n', encoding='utf-8')
    authorized = ['workspace.json', '.forge/state.json', 'packages', 'packages/vend2']
    assert enforce_protected_files(proj, snap, authorized=authorized) == []
    assert 'flows/demo.py:run' in json.loads((proj / 'workspace.json').read_text(encoding='utf-8'))['entries']
    assert (proj / 'packages' / 'vend2' / '__init__.py').is_file()


def test_ensure_dirs_authorization_does_not_cover_descendants(tmp_path):
    proj = tmp_path / 'fresh'
    initialize_project(proj, name='fresh')
    snap = capture_protected_files(proj)
    (proj / 'packages').mkdir()
    (proj / 'packages' / 'sneaky.py').write_text('X = 1\n', encoding='utf-8')
    # Authorizing 'packages' alone authorizes the directory only, not arbitrary files unless subtree is authorized.
    proj2 = tmp_path / 'fresh2'
    initialize_project(proj2, name='fresh2')
    snap2 = capture_protected_files(proj2)
    (proj2 / 'packages').mkdir()
    (proj2 / 'packages' / 'a.py').write_text('A = 1\n', encoding='utf-8')
    assert enforce_protected_files(proj2, snap2) == ['packages/a.py']
    assert not (proj2 / 'packages').exists()


def test_preexisting_empty_packages_is_kept(tmp_path):
    proj = tmp_path / 'empty-pkgs'
    initialize_project(proj, name='empty-pkgs')
    (proj / 'packages').mkdir()
    snap = capture_protected_files(proj)
    assert enforce_protected_files(proj, snap) == []
    assert (proj / 'packages').is_dir()


def _visible_root_entries(project_root: Path) -> set[str]:
    try:
        from demiflow.workbench.conversations.worker import _root_entry_names
        return _root_entry_names(project_root)
    except ImportError:
        from demiflow.forge.source_snapshot import IGNORED_DIRS
        skip = {'workspace.json', 'AGENTS.md', 'PIPELINE_SPEC.md'}
        return {
            entry.name for entry in Path(project_root).iterdir()
            if not entry.name.startswith('.') and entry.name not in IGNORED_DIRS
            and entry.name not in skip and not entry.is_symlink()
        }


def test_root_entry_names_reports_new_visible_entries(tmp_path):
    proj = _project(tmp_path)
    before = _visible_root_entries(proj)
    (proj / 'tables').mkdir()
    (proj / 'debug.py').write_text('print(1)\n', encoding='utf-8')
    (proj / '.cache').mkdir()
    (proj / 'data').mkdir()
    assert _visible_root_entries(proj) - before == {'tables', 'debug.py'}


def test_hygiene_runs_for_projects_without_entries(tmp_path, reference):
    proj = tmp_path / 'new-proj'
    initialize_project(proj, name='new-proj')
    clean = check_project(proj, reference=reference)
    assert not [d for d in clean['diagnostics'] if d['rule'] == 'DF-02'], clean

    (proj / 'flows').mkdir()
    (proj / 'flows' / 'build.py').write_text('from demiflow.data import range\ndef run():\n    return range(1).count()\n', encoding='utf-8')
    (proj / 'tables').mkdir()
    (proj / 'tables' / 'answers_fixture.json').write_text('{"uri": "x"}', encoding='utf-8')
    _, control = load_project(proj)
    assert control['entries'] == {}

    _, diags = check_project_hygiene(proj, control, checked_sources={}, parameter_digests={})
    flagged = {d['path'] for d in diags if d['rule'] == 'DF-02'}
    assert 'tables' in flagged and 'flows/build.py' in flagged

    hook = check_project(proj, paths=['tables/answers_fixture.json'], reference=reference, include_hygiene=True)
    assert 'tables' in {d['path'] for d in hook['diagnostics'] if d['rule'] == 'DF-02'}, hook


def test_legacy_param_format_scans_unregistered_configs(tmp_path):
    proj = tmp_path / 'cfg-proj'
    initialize_project(proj, name='cfg-proj')
    (proj / 'configs').mkdir()
    (proj / 'configs' / 'draft.json').write_text(
        json.dumps({'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {'n': 1}}), encoding='utf-8')
    (proj / 'configs' / 'business.json').write_text(json.dumps({'format': 'csv', 'threshold': 0.5}), encoding='utf-8')
    (proj / 'configs' / 'flat.json').write_text(json.dumps({'source': {'uri': 'data/in.lance', 'version': 1}}), encoding='utf-8')
    _, control = load_project(proj)
    _, diags = check_project_hygiene(proj, control, checked_sources={}, parameter_digests={})
    flagged = {d['path'] for d in diags if d['rule'] == 'DF-02'}
    assert 'configs/draft.json' in flagged
    assert 'configs/business.json' not in flagged and 'configs/flat.json' not in flagged


def test_op_e1_flags_example_input_disjoint_from_reads(tmp_path):
    module = tmp_path / 'scoring.py'
    module.write_text(
        'def score(row):\n'
        '    """为样本打分。\n\n'
        '    Example:\n'
        '        输入: {"item_id": 1}\n'
        '        输出: {"score": 0.5}\n'
        '    """\n'
        '    return {"score": row["concept_id"] * 0.5}\n'
        '\n'
        'def rank(row):\n'
        '    """排序。\n\n'
        '    Example:\n'
        '        输入: {"concept_id": 1, "extra": 2}\n'
        '        输出: {"rank": 1}\n'
        '    """\n'
        '    return {"rank": row["concept_id"]}\n',
        encoding='utf-8')
    issues = _stale_operator_example_docs(module)
    assert [(name, '示例输入' in detail) for _, name, detail in issues] == [('score', True)]


def test_deepseek_invalid_json_report_keeps_redacted_excerpt(tmp_path, monkeypatch):
    # A read-only reviewer session that answers with invalid JSON keeps a bounded single-line excerpt of
    # what it returned (fed back for the one format repair); credential-like text is never echoed.
    from demiflow.forge.review import service
    from demiflow.forge.runtime.session import TurnResult
    (tmp_path / 'source.py').write_text('value = 1\n')
    long_text = 'Here is my review:\n' + 'x' * 400
    for text, visible in (
        ('Here is my review: {"status": "passed",', 'Here is my review: {\\"status\\": \\"passed\\",'),
        (long_text, 'Here is my review: ' + 'x' * 281 + '…'),
        ('leaked sk-abc123 {', None),
    ):
        prompts = []

        def run_session_once(options, prompt, *, callbacks=None):
            prompts.append(prompt)
            return TurnResult(session_id='session-fixture', agent_name='deepseek', model='m', output_text=text)

        monkeypatch.setattr(service, 'run_session_once', run_session_once)
        report = service.review_project(tmp_path, goal='Inspect the value', paths=['source.py'], agent='deepseek',
                                        agent_config=dict(model='m'))
        assert report['status'] == 'incomplete' and report['diagnostics'] and len(prompts) == 2
        previous = prompts[1].rsplit('Previous report: ', 1)[1]
        if visible is None:
            assert 'sk-abc123' not in previous and 'redacted' in previous
        else:
            assert previous == '"' + visible + '"'


def test_prompt_docstrings_document_temperature_and_cli():
    from demiflow.data.dataset import Dataset
    for name in ('map_prompt', 'map_prompt_async'):
        doc = getattr(Dataset, name).__doc__
        assert '``temperature``' in doc and "options={'cli'" in doc, name
    assert '{output_file}' in Dataset.map_prompt_async.__doc__
