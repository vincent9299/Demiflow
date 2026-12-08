"""Test receipts come from pytest itself: however the author starts pytest, the sandbox's business Python reports the
session's own results over the turn's control channel, and the host binds each record to the source it ran on."""
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from demiflow.forge.development.loop import candidate_identity
from demiflow.forge.development.testing_evidence import RunLedger
from demiflow.forge.runtime.sandbox.control_client import call
from demiflow.forge.runtime.sandbox.inputs import InputAccess
from demiflow.forge.runtime.sandbox.sandbox_shims import SandboxShims
from demiflow.forge.runtime.sandbox.server import BridgeServer
from demiflow.forge.source_snapshot import capture


def _project(tmp_path):
    root = tmp_path / 'proj'
    (root / 'tests').mkdir(parents=True)
    (root / 'operators').mkdir()
    (root / 'pyproject.toml').write_text('[tool.pytest.ini_options]\ntestpaths = ["tests"]\n')
    (root / 'operators' / 'value.py').write_text('def double(x):\n    return 2 * x\n')
    (root / 'tests' / 'test_one.py').write_text(
        'from operators.value import double\n\n'
        'def test_one():\n    assert double(1) == 2\n\n'
        'def test_two():\n    assert double(2) == 4\n')
    (root / 'tests' / 'test_other.py').write_text('def test_other():\n    assert True\n')
    return root


class _Turn:
    """A development turn's control channel, shims and ledger, as a session binds them."""

    def __init__(self, tmp_path, root):
        self.root = root
        watched = ['operators', 'tests', 'pyproject.toml']
        self.facts = lambda: capture(root, watched)
        self.ledger = RunLedger(self.facts, candidate_identity)
        self.access = InputAccess('turn-1', dict(root=root), tmp_path, denied_paths=(), runtime_paths=(),
                                  deadline=time.time() + 600, epoch='epoch-1', check_active=lambda: None)
        self.bridge = BridgeServer(self.access, test_run=self.ledger.record)
        self.shims = SandboxShims(dict(root=str(root), kind='pipeline', phase='implementation', writes=[]),
                                  execution_mode='trusted_local', project_python=sys.executable)
        self.shims.set_control_binding(self.bridge.token, 'turn-1', 'epoch-1')
        self.env = dict(PATH=f"{self.shims.bin}{os.pathsep}{os.environ['PATH']}", HOME=str(tmp_path),
                        TMPDIR=str(tmp_path), DEMIFLOW_CONTROL_ENDPOINT=str(self.bridge.path))

    def run(self, command, cwd=None):
        done = subprocess.run(command, cwd=cwd or self.root, env=self.env, shell=isinstance(command, str),
                              capture_output=True, text=True, timeout=180)
        return done.returncode, done.stdout + done.stderr

    def close(self):
        self.shims.close()
        self.bridge.close()


@pytest.fixture
def turn(tmp_path):
    session = _Turn(tmp_path, _project(tmp_path))
    try:
        yield session
    finally:
        session.close()


def test_every_way_of_starting_pytest_reports_the_sessions_own_results(turn):
    habits = [
        'pytest',                                          # the shim
        'python -m pytest -q | tail -3',                   # piped and truncated output
        'python -c "import pytest; raise SystemExit(pytest.main([\'-q\']))"',  # pytest.main in a script
        'cd tests && python -m pytest -q',                 # from inside the test directory
        'python -m pytest tests -q',                       # explicit test root
    ]
    for command in habits:
        code, output = turn.run(command)
        assert code == 0, (command, output)
        assert '[Forge] 已记录测试回执：完整测试，3 项通过，对应当前代码。' in output, (command, output)
    runs = turn.ledger.runs
    assert len(runs) == len(habits)
    assert all(not item['reasons'] and item['outcome'] == 'passed' and item['run']['outcomes']['passed'] == 3
               for item in runs)
    evidence = turn.ledger.evidence(turn.facts())
    assert (evidence['status'], evidence['kind'], evidence['run']['passed']) == ('passed', 'passed', 3)


def test_skipped_and_expected_failures_are_named_with_pytests_reasons(turn):
    (turn.root / 'tests' / 'test_skips.py').write_text(
        'import pytest\n\n'
        '@pytest.mark.skip(reason="needs a GPU")\n'
        'def test_gpu():\n    pass\n\n'
        'def test_missing_data():\n    pytest.skip("sample data\\nnot present")\n\n'
        '@pytest.mark.xfail(reason="known rounding bug")\n'
        'def test_rounding():\n    assert round(2.675, 2) == 2.68\n')
    (turn.root / 'tests' / 'test_optional.py').write_text(
        'import pytest\n\nlib = pytest.importorskip("not_installed_xyz")\n\ndef test_lib():\n    pass\n')
    code, output = turn.run('pytest -q')
    assert code == 0, output
    assert '[Forge] 已记录测试回执：完整测试，3 项通过，3 项跳过，1 项预期失败，对应当前代码。' in output, output
    assert ('[Forge] 跳过或预期失败的测试（用例与原因随测试回执交给评审）：'
            "tests/test_optional.py（could not import 'not_installed_xyz': No module named 'not_installed_xyz'）；"
            'tests/test_skips.py::test_gpu（needs a GPU）；'
            'tests/test_skips.py::test_missing_data（sample data not present）；'
            'tests/test_skips.py::test_rounding（预期失败：known rounding bug）。') in output, output
    (item,) = turn.ledger.runs
    assert not item['reasons'] and item['outcome'] == 'passed'
    evidence = turn.ledger.evidence(turn.facts())
    assert (evidence['status'], evidence['run']['skipped'], evidence['run']['xfailed']) == ('passed', 3, 1)
    assert evidence['run']['skipped_tests'] == [
        dict(nodeid='tests/test_optional.py', kind='skip',
             reason="could not import 'not_installed_xyz': No module named 'not_installed_xyz'"),
        dict(nodeid='tests/test_skips.py::test_gpu', kind='skip', reason='needs a GPU'),
        dict(nodeid='tests/test_skips.py::test_missing_data', kind='skip', reason='sample data not present'),
        dict(nodeid='tests/test_skips.py::test_rounding', kind='xfail', reason='known rounding bug'),
    ]
    assert evidence['summary'] == '完整测试：3 项通过，3 项跳过，1 项预期失败（对应最终代码）'


@pytest.mark.parametrize(('command', 'reason'), [
    ('pytest tests/test_one.py -q', '没有覆盖 1 个测试文件（如 tests/test_other.py）'),
    ('pytest -q -k two', '用 -k 筛选了测试'),
    ('pytest -q "tests/test_one.py::test_one" tests/test_other.py', '只运行了指定的测试用例'),
    ('pytest -q --deselect tests/test_other.py::test_other', '有 1 项测试被排除'),
    ('pytest -q --collect-only', '只收集了测试、没有运行'),
])
def test_a_narrowed_run_is_recorded_as_partial_and_says_why(turn, command, reason):
    code, output = turn.run(command)
    assert code == 0, output
    assert '[Forge] 已记录：这次是部分运行' in output and reason in output, output
    (item,) = turn.ledger.runs
    assert any(reason in text for text in item['reasons'])
    evidence = turn.ledger.evidence(turn.facts())
    assert (evidence['status'], evidence['kind']) == ('incomplete', 'partial')
    assert evidence['diagnostics'][0]['detail'].startswith('最后一次改动后没有跑完整测试')


def test_failures_count_and_a_change_after_the_run_makes_it_stale(turn):
    (turn.root / 'operators' / 'value.py').write_text('def double(x):\n    return 3 * x\n')
    code, output = turn.run('python -m pytest -q -x')
    assert code == 1
    assert '[Forge] 已记录：完整测试未通过' in output or '[Forge] 已记录：这次是部分运行' in output, output
    code, output = turn.run('python -m pytest -q')
    assert code == 1 and '[Forge] 已记录：完整测试未通过（1 项通过，2 项失败），对应当前代码。' in output, output
    failed = turn.ledger.evidence(turn.facts())
    assert failed['status'] == 'failed' and failed['run']['failed'] == 2
    assert [d['path'] for d in failed['diagnostics']] == ['tests/test_one.py', 'tests/test_one.py']
    # The fix lands after the last complete run: that run no longer stands for the final code.
    (turn.root / 'operators' / 'value.py').write_text('def double(x):\n    return 2 * x\n')
    stale = turn.ledger.evidence(turn.facts())
    assert (stale['status'], stale['kind']) == ('incomplete', 'stale')
    code, output = turn.run('pytest -q')
    assert code == 0
    assert turn.ledger.evidence(turn.facts())['status'] == 'passed'


def test_a_child_pytest_with_its_own_python_path_still_starts(turn, tmp_path):
    (turn.root / 'tests' / 'test_child.py').write_text(
        'import os, subprocess, sys\n\n'
        'def test_child(tmp_path):\n'
        '    (tmp_path / "test_inner.py").write_text("def test_inner():\\n    assert True\\n")\n'
        '    env = dict(os.environ, PYTHONPATH=str(tmp_path))\n'
        '    done = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", str(tmp_path)],\n'
        '                          cwd=tmp_path, env=env, capture_output=True, text=True)\n'
        '    assert done.returncode == 0, done.stdout + done.stderr\n')
    code, output = turn.run('python -m pytest -q')
    assert code == 0 and '4 项通过' in output, output
    (item,) = turn.ledger.runs  # the inner session on its own directory is not this project's suite
    assert item['run']['outcomes']['passed'] == 4


def test_nothing_is_sent_outside_an_active_turn_and_the_run_is_unaffected(turn, tmp_path):
    turn.shims.clear_control_binding()
    code, output = turn.run('python -m pytest -q')
    assert code == 0 and '3 passed' in output and '[Forge]' not in output
    assert turn.ledger.runs == []
    # A pytest session on another directory (a test's own sample project) is not this project's suite.
    other = tmp_path / 'sample'
    (other / 'tests').mkdir(parents=True)
    (other / 'tests' / 'test_x.py').write_text('def test_x():\n    assert True\n')
    turn.shims.set_control_binding(turn.bridge.token, 'turn-1', 'epoch-1')
    code, output = turn.run('python -m pytest -q --rootdir=. tests', cwd=other)
    assert code == 0 and '[Forge]' not in output
    assert turn.ledger.runs == []


def test_the_control_method_needs_the_turn_capability_and_a_recorder(tmp_path):
    root = _project(tmp_path)
    access = InputAccess('turn-1', dict(root=root), tmp_path, denied_paths=(), runtime_paths=(),
                         deadline=time.time() + 60, epoch='epoch-1', check_active=lambda: None)
    channel = BridgeServer(access)
    try:
        with pytest.raises(ValueError, match='not recorded on this turn'):
            call(str(channel.path), channel.token, 'turn-1', 'epoch-1', 'forge/tests', {})
        ledger = RunLedger(lambda: capture(root, ['operators', 'tests']), candidate_identity)
        channel.set_turn(access, test_run=ledger.record)
        with pytest.raises(ValueError, match='does not match'):
            call(str(channel.path), 'forged', 'turn-1', 'epoch-1', 'forge/tests', {})
        with pytest.raises(ValueError, match='Invalid test-run record'):
            call(str(channel.path), channel.token, 'turn-1', 'epoch-1', 'forge/tests', {'format': 'other'})
        channel.finish_turn()
        assert channel.test_run is None
    finally:
        channel.close()


def test_the_business_python_binding_names_the_turn_control_binding(tmp_path):
    root = _project(tmp_path)
    shims = SandboxShims(dict(root=str(root), kind='pipeline', phase='implementation', writes=[]),
                         execution_mode='trusted_local', project_python=sys.executable)
    try:
        import json
        binding = json.loads((shims.directory / 'py_binding.json').read_text())
        assert Path(binding['control_binding']) == shims.directory / 'dep_control.json'
        assert (shims.directory / 'site' / '_demiflow_test_run.py').is_file()
        entry_points = shims.directory / 'site' / 'demiflow_forge_test_run-1.dist-info' / 'entry_points.txt'
        assert entry_points.read_text() == '[pytest11]\ndemiflow-forge-test-run = _demiflow_test_run\n'
    finally:
        shims.close()
