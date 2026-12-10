"""Real sequential consumers share the original run, compiler and commit path."""
import importlib.util
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.host.control import NativeExecution, RunContext, DEFAULT_LIMITS
from demiflow.execution.host.inspection import capture_managed_pipeline, native_submission_view, prepare_write_target
from demiflow.execution.contracts.pipeline import NATIVE_SEQUENCE_SUBMISSION_FORMAT
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import inspect_modules, LIMITS
from demiflow.forge.runs.sequence_permissions import action_permissions, permitted_outputs
from test_workbench_native_submission import root


@pytest.fixture(scope='module')
def catalog():
    return inspect_modules(['demiflow.data', 'demiflow.lance'],
                           Path(data.__file__).resolve().parents[1], LIMITS)


def prepare_flow(root, catalog, minimum, *, body=None, extra_targets=(), declarations=''):
    path = root / 'flow.py'
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\n'
        + declarations + 'def run(*, target, minimum):\n' + (body or
        '    rows = data.range(3)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < minimum:\n'
        '        raise ValueError("incomplete input")\n'
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'))
    args = dict(target=str(root / 'output.lance'), minimum=minimum)
    report = FlowChecker(root, catalog, {}, {uri: {'mode': 'create', 'expected_version': None}
        for uri in (args['target'], *extra_targets)}).inspect('flow.py:run', args)
    assert report['status'] == 'checked', report['diagnostics']
    permissions = action_permissions(report)
    spec = importlib.util.spec_from_file_location('flow', path)
    module = importlib.util.module_from_spec(spec)
    import sys
    sys.modules['flow'] = module
    spec.loader.exec_module(module)
    capture = capture_managed_pipeline(module.run, args, limits=DEFAULT_LIMITS)
    contract = {**capture.submission, 'format': NATIVE_SEQUENCE_SUBMISSION_FORMAT, 'permissions': permissions}
    grants = {output['uri']: prepare_write_target(output) for output in permitted_outputs(permissions)}
    return module, args, contract, native_submission_view(capture), grants


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
@pytest.mark.parametrize('minimum', [1, 4])
def test_count_python_validation_then_write_shares_one_run(tmp_path, catalog, worker_mode, minimum):
    import lance
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, minimum)
    events = []
    with RunContext(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode=worker_mode, batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as run:
        context = NativeExecution(contract=contract,
            **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *event: events.append(event), check_stop=lambda: None,
            targets=grants, report_digest='a' * 64)
        if minimum == 4:
            with pytest.raises(ValueError, match='incomplete input'), context.bind_context():
                module.run(**args)
            assert context.position == 1
            assert not Path(args['target']).exists()
            assert all(event[0] == 'action-1' for event in events)
        else:
            with context.bind_context():
                result = module.run(**args)
            assert context.position == 2 and result.action_id == 'action-2'
            assert result.run_ref == run.ref and result.committed_output_rows == 3
            assert lance.dataset(args['target']).count_rows() == 3
            assert [(event[0], event[1]) for event in events if event[1] == 'intent'] == [
                ('action-1', 'intent'), ('action-2', 'intent')]
            original = run.journal.source_binding('action-2-write-target-grants')
            assert set(original) == set(result.write_receipts)
            assert next(iter(original.values()))['output']['permission_ref'] == contract['permissions']['actions'][1]['target_refs'][0]


@pytest.mark.parametrize('minimum', [1, 4])
def test_sealed_host_prepares_all_actions_and_registers_only_the_real_ack(root, minimum):
    import json
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.runs import manager as runs
    from demiflow.workbench.projects import workspace as ws
    from test_forge_runs import execute
    ws.add_location(root, 'output', root / 'data', writable=True)
    (root / 'flows/sequential.py').write_text('from demiflow import data\n'
        'from demiflow.lance import LanceWriteSpec\n'
        'def run(*, target, minimum):\n'
        '    rows = data.range(3)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < minimum:\n'
        '        raise ValueError("incomplete input")\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()\n')
    params = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'minimum': minimum, 'target': {'kind': 'output', 'location_id': 'output',
            'relative_uri': 'output.lance', 'mode': 'create', 'expected_version': None}}}
    (root / 'flows/sequential.json').write_text(json.dumps(params))
    declare_existing_flow(root, 'flows/sequential.py:run', params='flows/sequential.json')
    prepared = runs.prepare(root, 'flows/sequential.py:run', params='flows/sequential.json')
    assert prepared['report']['native_contract']['format'] == NATIVE_SEQUENCE_SUBMISSION_FORMAT
    assert not Path(prepared['outputs'][0]['uri']).exists()
    result = execute(root, prepared)
    assert result['status'] == ('succeeded' if minimum == 1 else 'failed'), (
        result['state'], runs.logs(root, result['run_id'])['text'])
    output, = result['outputs']
    if minimum == 1:
        assert output['result']['ref']['row_count'] == 3
        assert output['result']['write_fact']['parent_action_id'] == 'action-2'
        assert output['result']['write_fact']['occurrence_id'] != output['permission_ref']
    else:
        assert output['result'] is None and not Path(output['uri']).exists()
        assert 'action-2' not in result['actions']
    assert result['actions']['action-1']['consumed'] == {'rows': 1}
    from test_forge_resume import stopped
    stopped(root, result['run_id'])
    if minimum == 4:
        with pytest.raises(ValueError, match='technical failures'):
            runs.resume(root, result['run_id'], expected=prepared['digest'], expected_attempt=1)
    else:
        # Only this stopped disposable fixture is corrupted. The read path
        # must require the original permission binding as well as the ACK.
        import sqlite3
        from demiflow.forge.schema import ForgeError
        database = runs.directory(root, result['run_id']) / 'run.sqlite'
        with sqlite3.connect(database) as db:
            original, = db.execute('SELECT document FROM action_events WHERE action_id=? AND kind=?',
                                   (output['action_id'], 'result')).fetchone()
            grant_key = 'action-2-write-target-grants'
            grant, = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (grant_key,)).fetchone()
        for field, changed in [('parent_action_id', 'action-1'), ('occurrence_id', 'f' * 64)]:
            bad = json.loads(original)
            bad['write_fact'][field] = changed
            with sqlite3.connect(database) as db:
                db.execute('UPDATE action_events SET document=? WHERE action_id=? AND kind=?',
                           (json.dumps(bad), output['action_id'], 'result'))
            try:
                with pytest.raises(ForgeError, match='permission|original'):
                    runs.show(root, result['run_id'])
            finally:
                with sqlite3.connect(database) as db:
                    db.execute('UPDATE action_events SET document=? WHERE action_id=? AND kind=?',
                               (original, output['action_id'], 'result'))
        with sqlite3.connect(database) as db:
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', ('{}', grant_key))
        try:
            with pytest.raises(ForgeError, match='permission|original'):
                runs.show(root, result['run_id'])
        finally:
            with sqlite3.connect(database) as db:
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (grant, grant_key))
        assert runs.show(root, result['run_id'])['outputs'][0]['result'] == output['result']


@pytest.mark.parametrize('drift', [False, True])
def test_original_write_ack_supplies_fixed_version_read(tmp_path, catalog, monkeypatch, drift):
    import lance
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    body = ('    rows = data.range(3)\n'
        '    written = rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'
        '    receipt = next(iter(written.write_receipts.values()))\n'
        '    committed = data.read_lance(receipt["data"]["uri"], version=receipt["data"]["committed_version"])\n'
        '    total = committed.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total != receipt["data"]["written_rows"]:\n'
        '        raise ValueError("committed row count changed")\n'
        '    return total\n')
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1, body=body)
    if drift:
        original = data.read_lance
        def changed(uri, **kwargs):
            return original(uri, **{**kwargs, 'version': kwargs['version'] + 1})
        monkeypatch.setattr(data, 'read_lance', changed)
    from contextlib import nullcontext
    expectation = pytest.raises(DataflowError, match='source differs') if drift else nullcontext()
    with expectation, RunContext(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        context = NativeExecution(contract=contract,
            **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *event: None, check_stop=lambda: None, targets=grants, report_digest='a' * 64)
        with context.bind_context():
            assert module.run(**args) == 3
        assert context.position == 2
    assert lance.dataset(args['target']).version == 1
    assert lance.dataset(args['target']).count_rows() == 3


def test_completed_query_values_can_form_a_bounded_summary_row(tmp_path, catalog):
    import lance
    body = ('    total = data.range(3).count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    summary = data.from_items([{"total": total, "remaining": total - minimum, "label": "summary"}])\n'
        '    return summary.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1, body=body)
    with RunContext(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        context = NativeExecution(contract=contract,
            **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *event: None, check_stop=lambda: None, targets=grants, report_digest='a' * 64)
        with context.bind_context():
            result = module.run(**args)
        assert context.position == 2 and result.committed_output_rows == 1
    assert lance.dataset(args['target']).to_table().to_pylist() == [
        {'total': 3, 'remaining': 2, 'label': 'summary'}]


def test_cold_resume_reuses_completed_query_without_source_recompute(tmp_path, catalog, monkeypatch):
    from demiflow.execution.sources.source_readers import RangeReader
    import lance
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1)
    common = dict(contract=contract,
        **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
        check_stop=lambda: None, targets=grants, report_digest='a' * 64)
    calls = []
    original = RangeReader._advance
    def observed(reader):
        value = original(reader)
        if value is not None:
            calls.append(value[0]['id'])
        return value
    monkeypatch.setattr(RangeReader, '_advance', observed)
    def interrupt(*event):
        if event[0:2] == ('action-2', 'intent'):
            raise RuntimeError('interrupt before second consumption')
    with pytest.raises(RuntimeError, match='interrupt before second'), RunContext(
            tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as first:
        with NativeExecution(**common, record=interrupt).bind_context():
            module.run(**args)
    assert calls == [0, 1, 2]
    deadline = first.deadline
    with RunContext.resume(first.ref, limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as resumed:
        context = NativeExecution(**common, record=lambda *event: None)
        with context.bind_context():
            result = module.run(**args)
        assert context.position == 2 and result.run_ref == first.ref
        assert resumed.deadline == deadline
    # Only the new write rereads its own input. The completed count is replayed
    # from the original ACKed consumer, never from the consumed telemetry.
    assert calls == [0, 1, 2, 0, 1, 2]
    assert lance.dataset(args['target']).version == 1


@pytest.mark.parametrize('minimum', [1, 4])
def test_materialized_prefix_and_confirmed_stage_survive_business_validation(tmp_path, catalog, minimum):
    import lance
    from contextlib import nullcontext
    target = str(tmp_path / 'output.lance')
    body = ('    rows = data.range(3).materialize()\n'
        '    rows.write(LanceWriteSpec(target + ".stage", mode="create"), mode="create").run()\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < minimum:\n'
        '        raise ValueError("not enough rows")\n'
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, minimum,
        body=body, extra_targets=[target + '.stage'])
    expectation = pytest.raises(ValueError, match='not enough rows') if minimum == 4 else nullcontext()
    with expectation, RunContext(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as run:
        context = NativeExecution(contract=contract,
            **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *event: None, check_stop=lambda: None, targets=grants, report_digest='a' * 64)
        with context.bind_context():
            result = module.run(**args)
        assert result.action_id == 'action-4' and result.committed_output_rows == 3
    assert context.position == (3 if minimum == 4 else 4)
    assert lance.dataset(target + '.stage').version == 1
    assert lance.dataset(target + '.stage').count_rows() == 3
    assert Path(target).exists() == (minimum == 1)


def test_real_write_occurrence_capacity_is_admitted_before_business(root):
    import json
    from _forge_project_fixtures import declare_existing_flow
    from demiflow.forge.runs import manager as runs
    from demiflow.workbench.projects import workspace as ws
    from test_forge_runs import execute
    ws.add_location(root, 'output', root / 'data', writable=True)
    (root / 'flows/capacity.py').write_text('from demiflow import data\n'
        'from demiflow.lance import LanceWriteSpec\n'
        'def run(*, target):\n'
        '    rows = data.range(3)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    return rows.write(LanceWriteSpec(target["uri"], mode="create"), mode="create").run()\n')
    params = {'format': 'demiflow_forge_flow_parameters_v2', 'arguments': {
        'target': {'kind': 'output', 'location_id': 'output',
            'relative_uri': 'capacity.lance', 'mode': 'create', 'expected_version': None}}}
    (root / 'flows/capacity.json').write_text(json.dumps(params))
    declare_existing_flow(root, 'flows/capacity.py:run', params='flows/capacity.json')
    prepared = runs.prepare(root, 'flows/capacity.py:run', params='flows/capacity.json')
    # Original prepare reserved two actions and one passive target. Fill the
    # remaining original slots; an actual occurrence cannot fit at dispatch.
    runs.journal(root, prepared['run_id']).reserve_actions(['slot-' + str(index) for index in range(5)])
    result = execute(root, prepared)
    assert result['status'] == 'failed', (result['state'], runs.logs(root, result['run_id']))
    assert result['actions']['action-1']['consumed'] == {'rows': 1}
    assert 'reservation exceeds budget' in runs.logs(root, result['run_id'])['text']
    assert not Path(prepared['outputs'][0]['uri']).exists()
    assert result['outputs'][0]['result'] is None


@pytest.mark.parametrize('drift', ['none', 'limit', 'call_argument'])
def test_later_operations_and_callable_arguments_match_passive_facts(tmp_path, catalog, monkeypatch, drift):
    import lance
    from contextlib import nullcontext
    from demiflow.data.runtime_contract import RuntimeContractError
    from demiflow.data.dataset import Dataset
    declarations = ('from typing import TypedDict\n'
        'class Row(TypedDict):\n'
        '    id: int\n'
        'def shift(row: Row, delta: int) -> Row:\n'
        '    return {"id": row["id"] + delta}\n')
    body = ('    total = data.range(3).count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    rows = data.range(3).limit(2).map(shift, fn_kwargs={"delta": total})\n'
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1, body=body, declarations=declarations)
    if drift == 'limit':
        original = Dataset.limit
        monkeypatch.setattr(Dataset, 'limit', lambda self, n: original(self, n + 1))
    if drift == 'call_argument':
        original = Dataset.map
        def altered(self, fn, **kwargs):
            return original(self, fn, **{**kwargs, 'fn_kwargs': {'delta': 999}})
        monkeypatch.setattr(Dataset, 'map', altered)
    expectation = nullcontext() if drift == 'none' else pytest.raises(RuntimeContractError, match='limit|fn_kwargs')
    with expectation, RunContext(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        context = NativeExecution(contract=contract,
            **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *event: None, check_stop=lambda: None, targets=grants, report_digest='a' * 64)
        with context.bind_context():
            result = module.run(**args)
        assert result.committed_output_rows == 2
    if drift == 'none':
        assert lance.dataset(args['target']).to_table().to_pylist() == [{'id': 3}, {'id': 4}]
    else:
        assert not Path(args['target']).exists()


@pytest.mark.parametrize('unknown', [False, True])
def test_cold_resume_reuses_only_original_confirmed_write_version(tmp_path, catalog, monkeypatch, unknown):
    import sqlite3
    import lance
    from contextlib import nullcontext
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.sources.source_readers import RangeReader
    body = ('    written = data.range(3).write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'
        '    receipt = next(iter(written.write_receipts.values()))\n'
        '    rows = data.read_lance(receipt["data"]["uri"], version=receipt["data"]["committed_version"])\n'
        '    return rows.count().take_all(max_rows=1, max_bytes=65536)\n')
    module, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1, body=body)
    common = dict(contract=contract,
        **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
        check_stop=lambda: None, targets=grants, report_digest='a' * 64)
    calls = []
    original = RangeReader._advance
    def observed(reader):
        value = original(reader)
        if value is not None:
            calls.append(value[0]['id'])
        return value
    monkeypatch.setattr(RangeReader, '_advance', observed)
    def interrupt(*event):
        if event[0:2] == ('action-2', 'intent'):
            raise RuntimeError('interrupt after original write ACK')
    with pytest.raises(RuntimeError, match='interrupt after original'), RunContext(
            tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as first:
        with NativeExecution(**common, record=interrupt).bind_context():
            module.run(**args)
    assert calls == [0, 1, 2] and lance.dataset(args['target']).version == 1
    if unknown:
        # Isolated stopped fault fixture: target existence may not replace an
        # original ACK which is now unresolved in its own commit scope.
        with sqlite3.connect(tmp_path / 'run/run.sqlite') as db:
            db.execute("UPDATE runtime_commits SET status='pending' WHERE action_id IN (SELECT scope_id FROM runtime_commit_scopes)")
    expectation = pytest.raises((DataflowError, RecoveryContractError, ValueError)) if unknown else nullcontext()
    with expectation, RunContext.resume(first.ref, limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as resumed:
        context = NativeExecution(**common, record=lambda *event: None)
        with context.bind_context():
            assert module.run(**args) == [{'count': 3}]
        assert context.position == 2 and resumed.ref == first.ref
    assert calls == [0, 1, 2]
    assert lance.dataset(args['target']).version == 1
