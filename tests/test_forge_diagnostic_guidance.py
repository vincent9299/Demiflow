"""Platform errors an author meets state the accepted form or the next step, not only what is wrong."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from demiflow.forge.schema import ForgeError


def test_schema_declaration_errors_show_the_declaration_shape():
    from demiflow.lance.schema import build_schema
    with pytest.raises(ValueError, match=r'\{"fields": \[\{"name": "id", "type": "int64"\}'):
        build_schema({'id': 'int64'})
    with pytest.raises(ValueError, match='each field is'):
        build_schema({'fields': [{'id': 'int64'}]})
    with pytest.raises(ValueError, match=r'int64, .*\{"list": field\}'):
        build_schema({'fields': [{'name': 'id', 'type': 'integer'}]})


def test_vendor_names_the_declaration_line_to_add(tmp_path):
    from demiflow.forge.runtime.env.packages import vendor
    root = tmp_path / 'proj'
    source = tmp_path / 'src' / 'toolkit'
    source.mkdir(parents=True)
    (source / '__init__.py').write_text('VALUE = 1\n')
    root.mkdir()
    line = 'toolkit = { source = "vendored", path = "packages/toolkit" }'
    with pytest.raises(ForgeError, match='Declare the package in pyproject.toml first') as missing:
        vendor(root, 'toolkit', source)
    (root / 'pyproject.toml').write_text('[project]\nname = "proj"\ndependencies = []\n')
    with pytest.raises(ForgeError, match='is not declared') as undeclared:
        vendor(root, 'toolkit', source)
    assert line in str(missing.value) and line in str(undeclared.value)


def test_input_errors_name_the_resolved_path_and_the_accepted_arguments(tmp_path):
    from demiflow.forge.runtime.sandbox import InputAccess
    root = tmp_path / 'proj'
    root.mkdir()
    (root / 'notes.txt').write_text('hello\n')
    access = InputAccess('cli', {'root': str(root)}, tmp_path / 'scratch', denied_paths=(), runtime_paths=(),
                         epoch='cli', check_active=lambda: None)
    with pytest.raises(ForgeError) as missing:
        access.invoke({'action': 'read', 'path': 'missing.txt'})
    assert str(root / 'missing.txt') in str(missing.value) and 'starts at the project root' in str(missing.value)
    with pytest.raises(ForgeError, match='notes.txt is a file: use read'):
        access.invoke({'action': 'list', 'path': 'notes.txt'})
    with pytest.raises(ForgeError, match='Input action read takes only bytes, offset, path; got depth'):
        access.invoke({'action': 'read', 'path': 'notes.txt', 'depth': 1})
    assert access.invoke({'action': 'read', 'path': 'notes.txt'})['action'] == 'read'


def test_managed_runs_explain_a_host_domain_this_process_cannot_write(tmp_path, monkeypatch):
    from demiflow.forge.runs import domain
    monkeypatch.setattr(domain.host_partition, 'location', lambda: tmp_path / 'domain')

    def denied(path):
        raise PermissionError(13, 'Permission denied', str(path))

    monkeypatch.setattr(domain, 'fsync_directory', denied)
    for acquire in (domain.lock, domain.preparation_lock):
        with pytest.raises(ForgeError, match='cannot write. Inside a development session') as error:
            with acquire():
                pass
        assert error.value.code == 'operation_rejected'


def _shims(project, python=None):
    from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims
    return SandboxShims(dict(root=str(project), kind='pipeline', phase='implementation', writes=[]),
                        execution_mode='trusted_local', project_python=python)


def _run(command, cwd, tmp_path):
    env = dict(PATH=os.environ['PATH'], HOME=str(tmp_path), TMPDIR=str(tmp_path))
    done = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, timeout=120)
    return done.returncode, done.stdout, done.stderr


@pytest.mark.skipif(shutil.which('git') is None, reason='git is not installed')
def test_session_git_says_when_the_repository_root_is_above_the_project(tmp_path):
    repo = tmp_path / 'repo'
    project = repo / 'pipelines' / 'proj'
    project.mkdir(parents=True)
    git = shutil.which('git')
    subprocess.run([git, 'init', '-q', str(repo)], check=True)
    shims = _shims(project)
    try:
        code, _, err = _run([str(shims.bin / 'git'), 'status', '--short', '--', '.'], project, tmp_path)
        assert code == 0 and f'lies inside the repository {repo}' in err and 'git status --short -- .' in err
        subprocess.run([git, 'init', '-q', str(project)], check=True)
        code, _, err = _run([str(shims.bin / 'git'), 'status', '--short'], project, tmp_path)
        assert code == 0 and 'lies inside the repository' not in err
    finally:
        shims.close()


def test_project_python_refusing_to_start_gives_the_next_step(tmp_path):
    from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims
    outside = tmp_path / 'outside' / 'toolkit'
    outside.mkdir(parents=True)
    (outside / '__init__.py').write_text('VALUE = 1\n')
    project = tmp_path / 'proj'
    project.mkdir()
    (project / 'pyproject.toml').write_text(
        f'[tool.demiflow.packages]\ntoolkit = {{ source = "local_ref", path = "{outside}" }}\n')
    shims = SandboxShims(dict(root=str(project), kind='pipeline', phase='implementation', writes=[]),
                         execution_mode='trusted_local', project_python=sys.executable, allowed_read_roots=[])
    try:
        code, _, err = _run([str(shims.bin / 'python'), '-c', 'import toolkit'], project, tmp_path)
        assert code == 78, err
        assert 'outside the host-authorized read scope' in err and 'ask for its external path to be authorized' in err
        assert '`demiflow forge dep verify --root .` shows the details' in err
    finally:
        shims.close()
