"""Business pytest roots at the project: no pytest configuration or conftest.py above the project applies."""
import os
import subprocess
import sys

from demiflow.forge.project import PYTEST_TEMPLATE, initialize_project
from demiflow.forge.runtime.env.packages import declaration
from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims


def _repository(tmp_path):
    """A repository whose own pytest settings and conftest.py would break a project's tests below it."""
    repo = tmp_path / 'repo'
    (repo / 'pipelines').mkdir(parents=True)
    (repo / 'pytest.ini').write_text('[pytest]\npython_files = nothing_*.py\naddopts = --no-such-option\n')
    (repo / 'conftest.py').write_text('raise RuntimeError("repository conftest.py was loaded")\n')
    return repo


def _tests(root):
    (root / 'tests').mkdir()
    (root / 'tests' / 'test_ok.py').write_text('def test_ok():\n    assert True\n')


def _run(command, cwd, tmp_path):
    env = dict(PATH=os.environ['PATH'], HOME=str(tmp_path), TMPDIR=str(tmp_path))
    done = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, timeout=120)
    return done.returncode, done.stdout + done.stderr


def test_business_pytest_entry_roots_at_the_project_when_run_inside_it(tmp_path):
    project = _repository(tmp_path) / 'pipelines' / 'proj'
    project.mkdir()
    _tests(project)
    code, output = _run([sys.executable, '-m', 'pytest', 'tests', '-q', '-p', 'no:cacheprovider'], project, tmp_path)
    assert code != 0 and ('repository conftest.py was loaded' in output or '--no-such-option' in output)  # the problem
    shims = SandboxShims(dict(root=str(project), kind='pipeline', phase='implementation', writes=[]),
                         execution_mode='trusted_local', project_python=sys.executable)
    try:
        code, output = _run([str(shims.bin / 'pytest'), 'tests', '-v'], project, tmp_path)
        assert code == 0, output
        assert f'rootdir: {project.resolve()}' in output and '1 passed' in output
        code, output = _run([str(shims.bin / 'pytest'), 'test_ok.py', '-q'], project / 'tests', tmp_path)
        assert code == 0 and '1 passed' in output, output
    finally:
        shims.close()


def test_new_project_configuration_keeps_even_a_plain_interpreter_inside_the_project(tmp_path):
    project = _repository(tmp_path) / 'pipelines' / 'fresh'
    created = initialize_project(project, name='fresh')['created_paths']
    assert 'pyproject.toml' in created and (project / 'pyproject.toml').read_text() == PYTEST_TEMPLATE
    assert declaration(project) is None  # no dependencies declared: dependency management stays off
    _tests(project)
    code, output = _run([sys.executable, '-m', 'pytest', '-v', '-p', 'no:cacheprovider'], project, tmp_path)
    assert code == 0, output
    assert f'rootdir: {project}' in output and 'configfile: pyproject.toml' in output and '1 passed' in output
    adopted = tmp_path / 'adopted'
    adopted.mkdir()
    (adopted / 'README.md').write_text('existing source\n')
    assert 'pyproject.toml' not in initialize_project(adopted, name='adopted', existing=True)['created_paths']
    assert not (adopted / 'pyproject.toml').exists()
