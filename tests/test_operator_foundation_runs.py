"""Managed native families commit real result tables using the same Flow path."""
import lance
import pytest

from test_forge_runs import base, root, custom, execute, rows


@pytest.mark.parametrize('family', ['async', 'flat_batch', 'flat_batch_bounded', 'actor', 'actor_instance', 'iterator'])
def test_managed_native_families(root, family):
    if family == 'flat_batch_bounded':
        from demiflow.workbench.projects import workspace as ws
        from demiflow.forge.platform import content_digest
        _, workspace, _ = ws.load_workspace(root)
        ws.set_budgets(root, {'max_row_bytes': 1024**2, 'max_batch_bytes': 2*1024**2},
                       expected=content_digest(workspace))
    declaration = '''from typing import TypedDict
class Input(TypedDict):
    case_id: str | None
class Output(TypedDict):
    case_id: str
'''
    if family == 'async':
        operator = declaration + '''async def transform(row: Input) -> list[Output]:
    return [{'case_id': str(row['case_id']) + '-a'}, {'case_id': str(row['case_id']) + '-b'}]
'''
        wiring = '.flat_map(transform, concurrency=1)'
    elif family in {'flat_batch', 'flat_batch_bounded'}:
        operator = declaration + '''def transform(row: Input) -> list[Output]:
    return [{'case_id': str(row['case_id']) + '-a'}, {'case_id': str(row['case_id']) + '-b'}]
async def batch(rows: list[Output]) -> list[Output]:
    return rows
'''
        wiring = '.flat_map(transform).map_batches(batch, batch_size=2, batch_format="rows", concurrency=1, queue_depth=1)'
    elif family == 'iterator':
        operator = declaration + '''from typing import Iterator
def transform(row: Input) -> Iterator[Output]:
    yield {'case_id': str(row['case_id']) + '-a'}
    yield {'case_id': str(row['case_id']) + '-b'}
'''
        wiring = '.flat_map(transform)'
    else:
        operator = declaration + '''class transform:
    def __init__(self):
        self.ready = False
    def snapshot_state(self) -> dict:
        return {}  # ready is a live resource flag, not semantic state.
    def restore_state(self, state: dict) -> None:
        if state != {}:
            raise ValueError('unexpected actor semantic state')
    async def astart(self) -> None:
        self.ready = True
    async def __call__(self, row: Input) -> list[Output]:
        if not self.ready:
            raise ValueError('actor did not start')
        return [{'case_id': str(row['case_id']) + '-a'}, {'case_id': str(row['case_id']) + '-b'}]
    async def aclose(self) -> None:
        self.ready = False
'''
        wiring = '.flat_map(transform, concurrency=1)'
        if family == 'actor_instance':
            operator = operator.replace('def __init__(self):', 'def __init__(self, ready: bool):').replace('self.ready = False', 'self.ready = ready', 1)
            wiring = '.flat_map(transform(False), concurrency=1)'
    names = 'transform, batch' if family in {'flat_batch', 'flat_batch_bounded'} else 'transform'
    flow = f'''from demiflow.lance import LanceWriteSpec
from operators.custom import {names}
def run(*, source, target):
    result = data.read_lance(source['uri'], version=source['version'], columns=['case_id']){wiring}.materialize()
    return result.write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()
'''
    prepared = custom(root, flow, operators=operator)
    if family in {'flat_batch', 'flat_batch_bounded'}:
        from demiflow.forge.runs import manager as runs

        from demiflow.forge.pipeline_policy import limits_with
        _, sealed = runs._load(root, prepared['run_id'])
        caps = sealed['manifest']['limits']
        if family == 'flat_batch':
            defaults = limits_with()
            assert caps['memory_bytes'] == defaults['memory_bytes']
            assert 0 < caps['max_row_bytes'] <= defaults['max_row_bytes']
            assert 0 < caps['max_batch_bytes'] <= defaults['max_batch_bytes']
        else:
            assert caps['max_row_bytes'] == 1024**2
            assert caps['max_batch_bytes'] == 2*1024**2
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', result
    source = lance.dataset(str(root / 'data/candidates.lance'), version=3).to_table(columns=['case_id']).to_pylist()
    expected = sorted(str(row['case_id']) + suffix for row in source for suffix in ('-a', '-b'))
    assert sorted(row['case_id'] for row in rows(root, result)) == expected
    materializations = [facts for facts in result['actions'].values() if 'materialized' in facts]
    assert len(materializations) == 1
    assert materializations[0]['materialized']['rows'] == len(expected)
    if family in {'actor', 'actor_instance'}:
        # __call__ rejects an unstarted actor. The result proves real startup;
        # original resource settlement proves exit without optional diagnostics.
        import sqlite3
        from demiflow.forge.runs import manager as runs
        ledger = runs.directory(root, result['run_id']) / 'run.sqlite'
        with sqlite3.connect(ledger.resolve().as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute("SELECT COUNT(*) FROM resource_allocations WHERE cleanup!='CONFIRMED'").fetchone() == (0,)


def test_managed_fixed_table_lookup_and_observations(root):
    operator = '''from typing import TypedDict
class Input(TypedDict):
    case_id: str | None
class Output(TypedDict):
    case_id: str
def key(row: Input) -> Output:
    return {'case_id': str(row['case_id'])}
'''
    flow = '''from demiflow.lance import LanceWriteSpec
from operators.custom import key
def run(*, source, target):
    result = data.read_lance(source['uri'], version=source['version'], columns=['case_id']).map(key)
    result = result.map_lookup(source, on='case_id', columns=['case_id'], max_matches=1, max_bytes=4096).materialize()
    return result.write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()
'''
    value = custom(root, flow, operators=operator)
    result = execute(root, value)
    assert result['status'] == 'succeeded', result
    assert all(r['matches'] == [{'case_id': r['case_id']}] for r in rows(root, result))
    declared = value['report']['native_contract']['permissions']['declarations']
    lookup, = [row for row in declared if row['kind'] == 'lookup']
    assert lookup['admission']['native']['contract'] == 'demiflow.lookup_lance'
    materialized, = [facts['materialized'] for facts in result['actions'].values() if 'materialized' in facts]
    assert materialized['rows'] == len(rows(root, result))


from test_map_prompt_async import server
from test_operator_foundation_models import model_files


from test_workbench_native_submission import root as native_root


def test_managed_model_results_evidence_and_read_only_access(native_root, server):
    import json
    import pyarrow as pa
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.runs import manager as runs
    root = native_root
    model_files(root)
    source, target = root / 'data/input.lance', root / 'data/output.lance'
    lance.write_dataset(pa.table({'item': ['first', 'second']}), str(source))
    from demiflow.workbench.projects import workspace as ws
    from demiflow.workbench import project_operations
    ws.add_location(root, 'local', root / 'data', writable=True)
    project_operations.attach_table(root, 'input', relative_uri='input.lance', version=1,
        dataset_id='input', schema_name='input', schema_version='1')
    flow_path = root / 'flows/model.py'
    flow_path.write_text(flow_path.read_text().replace('data.read_lance(source, version=1)',
        "data.read_lance(source['uri'], version=source['version'])").replace("LanceWriteSpec(target,", "LanceWriteSpec(target['uri'],"))
    params = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'source': {'kind': 'table', 'alias': 'input'},
        'target': {'kind': 'output', 'location_id': 'local', 'relative_uri': 'output.lance',
                   'mode': 'create', 'expected_version': None}}}
    (root / 'flows/model.json').write_text(json.dumps(params))
    declare_existing_flow(root, 'flows/model.py:run', params='flows/model.json')
    prepared = runs.prepare(root, 'flows/model.py:run', params='flows/model.json')
    assert prepared['report']['native_contract']['format'] == 'demiflow.managed_native_submission.v3'
    result = execute(root, prepared)
    assert result['status'] == 'succeeded', (result, runs.logs(root, result['run_id']))
    _, reference, committed = runs.result_table(root, result['run_id'], result['outputs'][0]['name'], attempt=1)
    values = lance.dataset(str(committed), version=reference.lance_version).to_table().to_pylist()
    assert len(values) == len(server['requests']) == 2
    assert all(row['answer'] == 'ok' and row['call'].get('request_ref') is None for row in values)
    assert runs.journal(root, result['run_id']).budget_consumed('requests') == 2
    # Original confirmed output/read facts remain available without creating a
    # default response ledger or replaying business requests.
    assert runs.show(root, result['run_id'])['outputs'][0]['result'] is not None
    assert lance.dataset(str(committed), version=reference.lance_version).count_rows() == 2
    assert len(server['requests']) == 2


def test_managed_model_cancel_stops_dispatch_and_preserves_request(root, server, tmp_path):
    import json
    import sqlite3
    import threading
    import time
    from demiflow.forge.runs import manager as runs

    from demiflow.workbench.projects import workspace as ws
    _, workspace, _ = ws.load_workspace(root)
    ws.bind_platform(root, expected=workspace['platform']['digest'], extras=['llm'])
    from test_forge_runs import wait

    entered, release = threading.Event(), threading.Event()
    def respond(body, index):
        entered.set()
        release.wait(3)
        return {'result': 'ok'}
    server['respond'] = respond
    model_files(root)
    text = (root/'flows/model.py').read_text().removeprefix('from demiflow import data\n')
    text = text.replace('data.read_lance(source, version=1)',
        "data.read_lance(source['uri'], version=source['version'], columns=['case_id']).limit(2).rename_columns({'case_id': 'item'}).materialize()")
    text = text.replace('LanceWriteSpec(target,', "LanceWriteSpec(target['uri'],")
    prepared = custom(root, text)
    assert prepared['report']['native_contract']['credential_names'] == []  # first graph is ordinary I/O
    assert prepared['report']['credential_names'] == ['TEST_PROMPT_KEY']
    _, sealed = runs._load(root, prepared['run_id'])
    assert 'TEST_PROMPT_KEY' in sealed['manifest']['credential_names']
    runs.start(root, prepared['run_id'], expected=prepared['digest'])
    try:
        assert entered.wait(30), runs.show(root, prepared['run_id'])
        started = time.monotonic()
        runs.cancel(root, prepared['run_id'])
        result = wait(root, prepared['run_id'])
        elapsed = time.monotonic() - started
    finally:
        release.set()
        if runs.show(root, prepared['run_id'])['status'] in runs.ACTIVE:
            runs.cancel(root, prepared['run_id'])
    assert result['status'] == 'cancelled', result
    assert elapsed < 12 and len(server['requests']) == 1
    assert all(output['result'] is None for output in result['outputs'])
    # Necessary charge survives cancellation without optional body records.
    ledger = runs.directory(root, prepared['run_id'])/'run.sqlite'
    with sqlite3.connect(ledger.resolve().as_uri() + '?mode=ro', uri=True) as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone()==(1,)
    (tmp_path/'cancellation.json').write_text(json.dumps({'seconds': elapsed, 'requests': 1,
        'status': result['status'], 'original_budget_consumed': 1}))
