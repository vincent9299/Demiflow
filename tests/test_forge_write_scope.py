"""One write-scope derivation: the sandbox enforces it, its runtime config reports it, warm reuse compares it."""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from demiflow.forge.development import turn_write_scope, write_scope_enforced
from demiflow.forge.runtime.sandbox.policy import build_development_sandbox_spec, development_write_scope
from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims
from demiflow.forge.runtime.session.contracts import SessionOptions
from demiflow.forge.runtime.session.handle import _compute_compatibility_fingerprint


def test_policy_writes_the_project_root_only_for_pipeline_implementation(tmp_path):
    (tmp_path / 'docs').mkdir()
    (tmp_path / 'packages').mkdir()
    assert development_write_scope(tmp_path) == ('project_root', [tmp_path])
    assert development_write_scope(tmp_path, writes=['docs', 'packages', 'later'], phase='design') == (
        'scoped', [tmp_path / 'docs'])
    assert development_write_scope(tmp_path, writes=['docs'], kind='platform') == ('scoped', [tmp_path / 'docs'])
    assert development_write_scope(tmp_path, writes=['docs'], readonly=True) == ('scoped', [])
    home = tmp_path.parent / (tmp_path.name + '-home')
    home.mkdir()
    spec = build_development_sandbox_spec(tmp_path, private_home=home, writes=['docs', 'later'], phase='design')
    assert (spec.write_policy, spec.write_paths) == ('scoped', (str(tmp_path / 'docs'),))


def test_runtime_config_inside_the_sandbox_reports_the_enforced_scope(tmp_path):
    (tmp_path / 'docs').mkdir()
    reported = {}
    for name, grant in (('implementation', dict(kind='pipeline', phase='implementation', writes=['docs'])),
                        ('design', dict(kind='pipeline', phase='design', writes=['docs', 'later.md']))):
        shims = SandboxShims(dict(root=str(tmp_path), **grant), execution_mode='restricted')
        try:
            config = json.loads((shims.directory / 'forge_runtime.json').read_text())
        finally:
            shims.close()
        reported[name] = (config['write_policy'], config['writes'])
    assert reported == dict(implementation=('project_root', []), design=('scoped', ['docs']))


def _options(root, **grant):
    return SessionOptions(project_root=root, role='developer', mode='restricted', agent='codex', **grant)


def test_warm_session_is_incompatible_once_a_scoped_path_appears(tmp_path):
    grant = dict(writes=('docs',), project_kind='pipeline', project_phase='design')
    before = _compute_compatibility_fingerprint(_options(tmp_path, **grant), 'codex')
    assert _compute_compatibility_fingerprint(_options(tmp_path, **grant), 'codex') == before
    (tmp_path / 'docs').mkdir()
    assert _compute_compatibility_fingerprint(_options(tmp_path, **grant), 'codex') != before
    root_grant = dict(writes=(), project_kind='pipeline', project_phase='implementation')
    stable = _compute_compatibility_fingerprint(_options(tmp_path, **root_grant), 'codex')
    (tmp_path / 'flows').mkdir()
    assert _compute_compatibility_fingerprint(_options(tmp_path, **root_grant), 'codex') == stable


def test_turn_is_not_sent_under_a_scope_the_session_does_not_enforce(tmp_path):
    home = tmp_path.parent / (tmp_path.name + '-home')
    home.mkdir()
    project = dict(root=str(tmp_path), kind='pipeline', phase='design', writes=['docs'])
    session = SimpleNamespace(sandbox_spec=build_development_sandbox_spec(
        tmp_path, private_home=home, writes=project['writes'], phase='design'))
    assert write_scope_enforced(session, turn_write_scope(project, mode='restricted'))
    (tmp_path / 'docs').mkdir()  # the grant now covers a path the started sandbox cannot write
    assert not write_scope_enforced(session, turn_write_scope(project, mode='restricted'))
    implementation = dict(project, phase='implementation')
    session = SimpleNamespace(sandbox_spec=build_development_sandbox_spec(tmp_path, private_home=home))
    assert write_scope_enforced(session, turn_write_scope(implementation, mode='restricted'))
    assert not write_scope_enforced(session, turn_write_scope(project, mode='restricted'))
    assert write_scope_enforced(SimpleNamespace(sandbox_spec=None), turn_write_scope(project, mode='trusted_local'))
    assert not write_scope_enforced(SimpleNamespace(sandbox_spec=None), turn_write_scope(project, mode='restricted'))
