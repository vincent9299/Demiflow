"""Resume the same sealed Python Flow; retain facts and cumulative budgets."""
import time

import lance
import pytest

from demiflow.forge.runs import manager as runs

from test_forge_runs import base, root, prepared, custom, execute, wait
from test_forge_run_faults import _slow, _first_committed


def stopped(root, run_id):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        value = runs.show(root, run_id)
        if value['status'] in runs.TERMINAL and not any(
                runs.process_matches(value['state'].get(name)) for name in ('supervisor', 'worker')):
            return value
        time.sleep(.05)
    raise AssertionError('Owned run processes did not stop')


def test_cancel_resume_reuses_owned_commit_and_retains_attempt_history(root):
    first = _slow(root)
    active = _first_committed(root, first)
    runs.cancel(root, first['run_id'])
    previous = stopped(root, first['run_id'])
    assert previous['state']['usage_complete'] is True
    committed = next(o for o in previous['outputs'] if o['result'])
    version = committed['result']['ref']['lance_version']
    try:
        resumed = runs.resume(root, first['run_id'], expected=first['digest'], expected_attempt=1)
        assert resumed['attempt'] == 2
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            resumed = runs.show(root, first['run_id'])
            if resumed['actions'].get(committed['action_id'], {}).get('result'):
                break
            assert resumed['status'] not in runs.TERMINAL, (resumed, runs.logs(root, first['run_id']))
            time.sleep(.1)
        assert resumed['actions'][committed['action_id']]['result'] == committed['result']
        assert lance.dataset(committed['uri']).version == version
        assert runs.show(root, first['run_id'], attempt=1) == previous
        with pytest.raises(ValueError, match='attempt changed|owns this workspace'):
            runs.resume(root, first['run_id'], expected=first['digest'], expected_attempt=1)
    finally:
        runs.cancel(root, first['run_id'])
        current = stopped(root, first['run_id'])
    assert current['status'] == 'cancelled'
    assert current['state']['usage']['elapsed_ms'] > previous['state']['usage']['elapsed_ms']
    assert current['state']['usage']['output_bytes'] >= previous['state']['usage']['output_bytes']
    assert current['state']['usage_complete'] is True
    assert runs.show(root, first['run_id'], attempt=1) == previous


@pytest.mark.parametrize('failure,needle', [('unknown', 'accounting'), ('exhausted', 'exhausted'), ('changed', 'Native prepared source changed')])
def test_resume_never_grants_unknown_reset_or_changed_binding(root, failure, needle):
    value = execute(root, prepared(root))
    assert value['status'] == 'succeeded', value
    stopped(root, value['run_id'])
    control = runs.journal(root, value['run_id'])
    assert control.recovery_identity() is not None
    # Private fault injection follows a real stopped execution, retaining its
    # original recovery identity and durable unit instead of inventing a seal.
    control.transition({'succeeded'}, 'interrupted',execution_stopped=True,cleanup='complete')
    if failure == 'unknown':
        control.record_usage(elapsed_ms=value['state']['usage']['elapsed_ms'],
                             output_bytes=value['state']['usage']['output_bytes'])
    elif failure == 'exhausted':
        control.record_usage(elapsed_ms=value['limits']['timeout_s'] * 1000,
                             output_bytes=value['state']['usage']['output_bytes'], complete=True)
    else:
        path = root / 'operators/question_rules.py'
        path.write_text(path.read_text() + '\n# changed binding\n')
    with pytest.raises(ValueError, match=needle):
        runs.resume(root, value['run_id'], expected=value['digest'], expected_attempt=1)
    assert runs.show(root, value['run_id'])['attempt'] == 1


def test_failed_business_guard_is_not_a_technical_retry(tmp_path, monkeypatch):
    import json
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.project import initialize_project
    from demiflow.workbench.projects import workspace as ws
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime-domain'))
    root = tmp_path / 'workspace'
    initialize_project(root, name='business-validation')
    for name in ('flows', 'data'):
        (root / name).mkdir()
    ws.add_location(root, 'local', root / 'data', writable=True)
    (root / 'flows/validate.py').write_text('from demiflow import data\n'
        'from demiflow.lance import LanceWriteSpec\n'
        'def run(*, target):\n'
        '    rows = data.range(3)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < 100:\n'
        '        raise ValueError("business coverage incomplete")\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()\n')
    params = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'complete.lance',
                   'mode': 'create', 'expected_version': None}}}
    (root / 'flows/validate.json').write_text(json.dumps(params))
    declare_existing_flow(root, 'flows/validate.py:run', params='flows/validate.json')
    value = runs.prepare(root, 'flows/validate.py:run', params='flows/validate.json')
    result = execute(root, value)
    assert result['status'] == 'failed'
    assert result['actions']['action-1']['consumed'] == {'rows': 1}
    assert not (root / 'data/complete.lance').exists()
    stopped(root, value['run_id'])
    with pytest.raises(ValueError, match='technical failures'):
        runs.resume(root, value['run_id'], expected=value['digest'], expected_attempt=1)
