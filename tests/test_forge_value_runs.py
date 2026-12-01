"""Query/guard facts survive the sealed worker and durable run journal."""
from _forge_project_fixtures import declare_existing_flow
import pytest
import json
import sqlite3
import time
from pathlib import Path
import lance

from demiflow.workbench.projects import workspace as ws
from demiflow.workbench import project_operations as project_ops
from demiflow.forge.runs import manager as runs


from test_forge_runs import custom, execute, wait
from test_workbench_native_submission import root as native_root


@pytest.fixture
def root(native_root):
    import pyarrow as pa
    ws.add_location(native_root, 'local', native_root / 'data', writable=True)
    target = str(native_root / 'data/candidates.lance')
    table = pa.Table.from_pylist([{'case_id': 'c01'}, {'case_id': 'c02'}, {'case_id': 'c03'}])
    for version in range(3):
        lance.write_dataset(table, target, mode='create' if version == 0 else 'overwrite')
    project_ops.attach_table(native_root, 'candidates', relative_uri='candidates.lance',
        version=3, dataset_id='candidates', schema_name='candidates', schema_version='1')
    return native_root


@pytest.mark.parametrize('minimum', [1, 4])
def test_sealed_query_guard_run(root, minimum):
    (root / 'flows/later_write.py').write_text('from demiflow.lance import LanceWriteSpec\n'
        'def finish(rows, target):\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()\n')
    prepared = custom(root, '''
def run(*, source, target):
    rows = data.read_lance(source['uri'], version=source['version'])
    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]['count']
    if total < MINIMUM:
        raise ValueError('incomplete input')
    from flows.later_write import finish
    return finish(rows, target)
'''.replace('MINIMUM', str(minimum)))
    assert prepared['report']['coverage']['remaining_actions'] == 'passive_permissions_only'
    assert 'flows/later_write.py' in prepared['report']['binding']['sources']
    result = execute(root, prepared)
    assert result['status'] == ('succeeded' if minimum == 1 else 'failed'), result
    assert result['actions']['action-1']['consumed'] == {'rows': 1}
    assert (result['outputs'][0]['result'] is not None) == (minimum == 1)
    if minimum == 1:
        from test_forge_resume import stopped
        stopped(root, result['run_id'])
        control = runs.journal(root, result['run_id'])
        # Real completed actions and ACKs already exist. Model loss of the
        # supervisor's final success publication, then use its original resume.
        control.transition({'succeeded'}, 'interrupted', execution_stopped=True, cleanup='complete')
        previous = runs.show(root, result['run_id'])
        native_identity = control.recovery_identity()
        runs.resume(root, result['run_id'], expected=prepared['digest'], expected_attempt=1)
        resumed = wait(root, result['run_id'])
        assert resumed['status'] == 'succeeded', (resumed['state'], runs.logs(root, result['run_id']))
        assert resumed['attempt'] == 2 and runs.list_runs(root)['total'] == 1
        assert runs.show(root, result['run_id'], attempt=1) == previous
        assert control.recovery_identity()['started_at'] == native_identity['started_at']
        assert resumed['outputs'][0]['result']['ref'] == result['outputs'][0]['result']['ref']
        assert lance.dataset(result['outputs'][0]['uri']).version == 1


def test_stable_output_uses_explicit_permission_and_never_redirects(root):
    ws.add_location(root, 'stable', root / 'data', writable=True, write_modes=['overwrite'])
    (root / 'flows/update.py').write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\n'
        'def run(*, source, target):\n'
        '    rows = data.read_lance(source["uri"], version=source["version"]).limit(1)\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode=target["mode"], expected_version=target["expected_version"]), mode=target["mode"]).run()\n')
    parameters = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'source': {'kind': 'table', 'alias': 'candidates'},
        'target': {'kind': 'output', 'location_id': 'stable', 'relative_uri': 'candidates.lance', 'mode': 'overwrite', 'expected_version': 3}}}
    (root / 'flows/update.json').write_text(json.dumps(parameters))
    declare_existing_flow(root, 'flows/update.py:run', params='flows/update.json')
    prepared = runs.prepare(root, 'flows/update.py:run', params='flows/update.json')
    assert prepared['outputs'][0]['uri'] == str(root / 'data/candidates.lance')
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    assert result['outputs'][0]['result']['ref']['lance_version'] == 4
    assert lance.dataset(str(root / 'data/candidates.lance'), version=3).count_rows() == 3
    page = project_ops.sample_table(root, 'run:' + result['run_id'] + ':target')
    assert page['version'] == 4 and len(page['rows']) == 1
    assert project_ops.describe_table(root, 'candidates')['metadata']['version'] == 3


@pytest.mark.parametrize('minimum', [1, 4])
def test_sealed_checkpoint_partial_results_remain_readable(root, minimum):
    (root / 'data/stages').mkdir()
    ws.add_location(root, 'stages', root / 'data/stages', writable=True, write_modes=['create'])
    (root / 'flows/staged.py').write_text('''from demiflow import data
from demiflow.lance import LanceWriteSpec
def run(*, source, stage, target, minimum):
    schema = data.schema({'fields': [{'name': 'case_id', 'type': 'string'}]})
    rows = data.read_lance(source['uri'], version=source['version'], columns=['case_id'])
    result = rows.materialize()
    result.write(LanceWriteSpec(stage['uri'], mode='create', schema=schema), mode='create').run()
    total = result.count().take_all(max_rows=1, max_bytes=65536)[0]['count']
    if total < minimum:
        raise ValueError('not enough cases')
    return result.write(LanceWriteSpec(target['uri'], mode='create', schema=schema), mode='create').run()
''')
    parameters = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'source': {'kind': 'table', 'alias': 'candidates'}, 'minimum': minimum,
        'stage': {'kind': 'output', 'location_id': 'stages', 'relative_uri': 'cases.lance', 'mode': 'create', 'expected_version': None},
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'complete.lance', 'mode': 'create', 'expected_version': None}}}
    (root / 'flows/staged.json').write_text(json.dumps(parameters))
    declare_existing_flow(root, 'flows/staged.py:run', params='flows/staged.json')
    prepared = runs.prepare(root, 'flows/staged.py:run', params='flows/staged.json')
    result = execute(root, prepared)
    assert result['status'] == ('succeeded' if minimum == 1 else 'failed'), result
    stage, final = ({o['name']: o for o in result['outputs']}[name] for name in ('stage', 'target'))
    assert stage['result']['ref']['lance_version'] == 1
    assert stage['result']['ref']['row_count'] == 3
    assert len(project_ops.sample_table(root, 'run:' + result['run_id'] + ':stage')['rows']) == 3
    assert (final['result'] is not None) == (minimum == 1)
    if minimum == 4:
        # Simulate lost control publication after the native action commits.
        # Only this disposable test run is edited; the original ACK/Lance evidence
        # remains authoritative for explicit reconciliation.
        deadline = time.monotonic() + 5
        while any(runs.process_matches(result['state'].get(name)) for name in ('supervisor', 'worker')) and time.monotonic() < deadline:
            time.sleep(.05)
            result = runs.show(root, result['run_id'])
        with sqlite3.connect(runs.directory(root, result['run_id']) / 'run.sqlite') as db:
            db.execute('DELETE FROM action_events WHERE action_id=?', (stage['action_id'],))
        reconciled = runs.reconcile(root, result['run_id'])
        assert reconciled['reconciliation_errors'] == [], reconciled
        restored = next(o for o in reconciled['outputs'] if o['name'] == 'stage')
        assert restored['result']['ref']['lance_version'] == 1
        assert restored['result']['ref']['row_count'] == 3
        assert reconciled['status'] == 'failed'
