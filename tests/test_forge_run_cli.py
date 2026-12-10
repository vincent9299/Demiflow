"""CLI admission and read views share the workspace run protocol."""
import json
import sys
from click.testing import CliRunner
from demiflow.cli import main
from demiflow.forge.runs import manager as runs

from test_forge_runs import base, root


def test_run_cli_prepares_without_execution_and_preserves_legacy(root):
    runner = CliRunner()
    result = runner.invoke(main, ['workbench', 'run', 'prepare', str(root),
        'flows/questions.py:select', '--params', 'flows/select_a.json', '--python', sys.executable, '--json'])
    assert result.exit_code == 0, result.output
    prepared = json.loads(result.output)
    assert prepared['status'] == 'prepared'
    assert runs.show(root, prepared['run_id'])['digest'] == prepared['digest']
    result = runner.invoke(main, ['workbench', 'run', 'show', str(root), prepared['run_id'], '--json'])
    assert json.loads(result.output)['status'] == 'prepared'
    assert result.exit_code == 0
    result = runner.invoke(main, ['workbench', 'run', 'start', str(root), prepared['run_id'], '--expected', 'wrong'])
    assert result.exit_code == 1 and json.loads(result.output)['status'] == 'rejected'
    managed = runner.invoke(main, ['forge', 'run', '--help'])
    assert managed.exit_code == 0 and 'prepare' in managed.output
    result = runner.invoke(main, ['run', '--help'])
    assert result.exit_code == 0 and '--config' in result.output
    assert 'prepare' not in result.output


import pytest


@pytest.mark.parametrize('command', ['start', 'resume'])
@pytest.mark.parametrize('case', ['exited_after_commit', 'launching', 'lost'])
def test_wait_observes_terminal_commit_before_reporting_lost_process(tmp_path, monkeypatch, command, case):
    from demiflow.forge.runs import cli
    identity = {'pid': 123, 'start': 456}
    running = dict(status='running', attempt=2, limits={'timeout_s': 10},
                   state={'supervisor': identity}, supervisor_alive=False)
    terminal = dict(running, status='succeeded')
    terminal.pop('supervisor_alive')
    snapshots = ([dict(running, state={}), dict(running, state={}), terminal]
                 if case == 'launching' else [running, running if case == 'lost' else terminal])
    calls = []

    def perform(operation, root, **arguments):
        calls.append((operation, arguments))
        return dict(running) if operation == command else snapshots.pop(0)

    monkeypatch.setattr(cli.run_operations, 'perform', perform)
    monkeypatch.setattr(cli.time, 'sleep', lambda _: None)
    result = CliRunner().invoke(main, ['forge', 'run', command, str(tmp_path), 'run-id',
        '--expected', 'digest', '--expected-attempt', '1', '--wait', '--json'])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)['status'] == ('running' if case == 'lost' else 'succeeded')
    assert not snapshots
    assert all(op == 'show' and args['attempt'] == 2 for op, args in calls[1:])
