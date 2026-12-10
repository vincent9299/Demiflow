from demiflow.lance import LanceWriteSpec
"""Native query facts and guards use actual Dataset actions, not an IR runner."""
import importlib.util
from pathlib import Path
import sys

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.errors import LanceWriteConflict
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.data.flow_contract import arrow_fields
from demiflow.data.runtime_contract import RuntimeContractError
from _native_execution_fixtures import native_context, write_receipt
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import inspect_modules, LIMITS
from demiflow.forge.runs.manager import DEFAULT_LIMITS
from test_forge_native_semantics import native
from contextlib import contextmanager, nullcontext
from demiflow.execution.host.control import NativeExecution, RunContext
from test_managed_sequential_execution import prepare_flow


@contextmanager
def sequential_native(tmp_path):
    with RunContext(tmp_path / 'sequence-run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        yield


def sequence(tmp_path, catalog, minimum, body, *, record=lambda *event: None):
    module, arguments, contract, view, grants = prepare_flow(tmp_path, catalog, minimum, body=body)
    checked = NativeExecution(contract=contract,
        **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
        targets=grants, report_digest='a' * 64, record=record, check_stop=lambda: None)
    return module, arguments, checked


@pytest.fixture(scope='module')
def catalog():
    result = inspect_modules(['demiflow.data', 'demiflow.lance'], Path(data.__file__).resolve().parents[1], LIMITS)
    assert result['inspection_complete'], result['diagnostics']
    return result


def fixture(tmp_path, catalog, *, minimum=1, body=None):
    source, target = str(tmp_path / 'input.lance'), str(tmp_path / 'output.lance')
    table = pa.Table.from_pylist([{'x': 1}, {'x': 2}])
    lance.write_dataset(table, source)
    (tmp_path / 'flows').mkdir()
    (tmp_path / 'operators').mkdir()
    path = tmp_path / 'flows' / 'values.py'
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\ndef run(*, source, target, minimum):\n    rows = data.read_lance(source, version=1)\n' + (body or
                    '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n    if total < minimum:\n        raise ValueError("insufficient rows")\n    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'))
    arguments = dict(source=source, target=target, minimum=minimum)
    report = FlowChecker(tmp_path, catalog, {'input': {'uri': source, 'version': 1, 'fields': arrow_fields(table.schema)}}, [target]).inspect('flows/values.py:run', arguments)
    return path, report, arguments


@pytest.mark.parametrize('minimum', [1, 3])
def test_query_guard_checks_actual_values_before_commit(tmp_path, catalog, minimum):
    body = ('    rows = data.range(2)\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total < minimum:\n'
        '        raise ValueError("insufficient rows")\n'
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    events = []
    flow, arguments, checked = sequence(tmp_path, catalog, minimum, body, record=lambda *event: events.append(event))
    expectation = pytest.raises(ValueError, match='insufficient rows') if minimum == 3 else nullcontext()
    with expectation, sequential_native(tmp_path), checked.bind_context():
        result = flow.run(**arguments)
        assert result.committed_output_rows == 2
    assert ('action-1', 'consumed', {'rows': 1}) in events
    assert Path(arguments['target']).exists() == (minimum == 1)
    assert [e[0] for e in events if e[1] == 'intent'] == (['action-1'] if minimum == 3 else ['action-1', 'action-2'])


@pytest.mark.parametrize('columns,exact,valid', [(['x'], True, True), (['absent'], True, False), (['x', 'extra'], False, False)])
def test_column_prerequisite_is_checked_before_source_projection(tmp_path, catalog, columns, exact, valid):
    _, _, arguments = fixture(tmp_path, catalog)
    with native(tmp_path):
        rows = data.read_lance(arguments['source'], version=1)
        actual = lance.dataset(arguments['source'], version=1).schema.names
        matches = actual == columns if exact else set(columns) <= set(actual)
        assert matches == valid
        if matches:
            result = rows.select_columns(columns).write(LanceWriteSpec(arguments['target'], mode='create'), mode='create').run()
            assert result.committed_output_rows == 2
        else:
            assert not Path(arguments['target']).exists()
    assert not hasattr(data.Dataset, 'require_columns')


def test_empty_fixed_table_keeps_columns_and_declared_types(tmp_path, monkeypatch):
    from demiflow.execution.executors.local import LocalDatasetExecutor
    schema = pa.schema([pa.field('key', pa.string(), nullable=False), pa.field('optional', pa.float64())])
    uri = str(tmp_path / 'empty.lance')
    lance.write_dataset(pa.Table.from_pylist([], schema=schema), uri)
    def no_sampling(*args, **kwargs):
        raise AssertionError('schema lookup must not execute a row plan')
    monkeypatch.setattr(LocalDatasetExecutor, 'execute', no_sampling)
    with native(tmp_path):
        rows = data.read_lance(uri, version=1)
        assert rows.schema() is None
        assert lance.dataset(uri, version=1).schema.equals(schema)
        assert lance.dataset(uri, version=1).schema.names == ['key', 'optional']
        projected = data.read_lance(uri, version=1, columns=['key'])
        assert projected.schema() is None
        assert lance.dataset(uri, version=1).schema.field('key') == schema.field('key')
        assert lance.dataset(uri, version=1).schema.names != ['key']


@pytest.mark.parametrize('body', [
    '    if rows.count() > 0:\n        return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n',
    '    return rows.limit({"runtime_value": {"node": "forged"}}).run()\n',
    '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n    return rows.limit(total).count()\n',
])
def test_query_values_cannot_choose_topology_or_forge_provenance(tmp_path, catalog, body):
    _, report, _ = fixture(tmp_path, catalog, body=body)
    assert report['status'] == 'invalid', report['diagnostics']
    assert report['diagnostics'][0]['rule'] in {'FL-03', 'FL-04', 'FL-06', 'FL-07'}


@pytest.mark.parametrize('expression', [
    'rows.take_all(max_rows=1, max_bytes=65536)[0]["x"]',
    'rows.count().take_all(max_rows=2, max_bytes=65536)[0]["count"]',
    'rows.count().take_all(max_rows=1, max_bytes=65536)[-1]["count"]',
    'rows.count().take_all(max_rows=1, max_bytes=65536)[0]["missing"]',
])
def test_managed_collection_does_not_enable_general_runtime_indexing(tmp_path, catalog, expression):
    body = f'    if {expression} != 0:\n        raise ValueError("unexpected rows")\n'
    _, report, _ = fixture(tmp_path, catalog, body=body)
    assert report['status'] == 'invalid', report['diagnostics']
    assert report['diagnostics'][0]['rule'] == 'FL-07'


def test_runtime_guard_argument_drift_is_rejected(tmp_path, catalog, monkeypatch):
    path, report, arguments = fixture(tmp_path, catalog)
    spec = importlib.util.spec_from_file_location('flows.values', path)
    flow = importlib.util.module_from_spec(spec); spec.loader.exec_module(flow)
    checked = native_context(flow.run, arguments, report=report, source_root=tmp_path)
    original = data.Dataset.take_all
    def changed(self, **kwargs):
        return original(self, **{**kwargs, 'max_rows': 2})
    monkeypatch.setattr(data.Dataset, 'take_all', changed)
    with pytest.raises(RuntimeContractError, match='arguments'), RunContext.start(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        with checked.bind_context():
            flow.run(**arguments)
    assert not Path(arguments['target']).exists()


@pytest.mark.parametrize('corrupt', [False, True])
def test_resume_reuses_only_a_verified_native_write(tmp_path, catalog, corrupt):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    path, report, arguments = fixture(tmp_path, catalog, body='    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    spec = importlib.util.spec_from_file_location('flows.values', path)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    context = native_context(module.run, arguments, report=report, source_root=tmp_path)
    class Interrupted(Exception): pass
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])) as run, context.bind_context():
            first = module.run(**arguments)
            reference = run.ref
            raise Interrupted()
    if corrupt:
        # Actual target changed after the original ACK; a host fact cannot
        # authorize replay over a different version.
        manifest, = (Path(arguments['target']) / '_versions').glob('*.manifest')
        manifest.write_bytes(b'broken original committed version')
    context.position = 0
    expected = pytest.raises((DataflowError, ValueError), match='version|target|changed|differ') if corrupt else nullcontext()
    with expected, RunContext.resume(reference, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])), context.bind_context():
        second = module.run(**arguments)
        assert second.write_receipts == first.write_receipts
    if not corrupt:
        assert lance.dataset(arguments['target']).version == 1


def test_literal_identity_still_rejects_nonfinite_metadata(tmp_path):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='Nonfinite execution metadata'), native(tmp_path):
        data.from_items([{'score': float('nan')}]).take_all(max_rows=1, max_bytes=65536)


@pytest.mark.parametrize('drift', [False, True])
def test_explicit_schema_preserves_metadata_and_rejects_runtime_drift(tmp_path, catalog, monkeypatch, drift):
    body = ('    declared = data.schema({"fields": [{"name": "x", "type": "int64", "nullable": True, "metadata": {"unit": "items"}}], "metadata": {"revision": "1"}})\n    return rows.write(LanceWriteSpec(target, mode="create", schema=declared), mode="create").run()\n')
    path, report, arguments = fixture(tmp_path, catalog, body=body)
    assert report['status'] == 'checked', report['diagnostics']
    spec = importlib.util.spec_from_file_location('flows.values', path)
    flow = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(flow)
    checked = native_context(flow.run, arguments, report=report, source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    if drift:
        original = data.schema
        monkeypatch.setattr(data, 'schema', lambda declaration: original({**declaration, 'metadata': {'revision': 'changed'}}))
    with pytest.raises(RuntimeContractError, match='compiled submission') if drift else nullcontext(), RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        if drift:
            with checked.bind_context():
                flow.run(**arguments)
            assert not Path(arguments['target']).exists()
        else:
            with checked.bind_context():
                flow.run(**arguments)
            schema = lance.dataset(arguments['target']).schema
            assert schema.metadata == {b'revision': b'1'}
            assert schema.field('x').metadata == {b'unit': b'items'}
    if drift:
        assert not Path(arguments['target']).exists()


@pytest.mark.parametrize('failure', [None, 'return_type', 'state_size'])
def test_reducer_actual_state_is_checked_on_each_step(tmp_path, catalog, monkeypatch, failure):
    path, _, arguments = fixture(tmp_path, catalog)
    op_path = tmp_path / 'operators' / 'fold.py'
    op_path.write_text('from typing import TypedDict\n'
                      'class Row(TypedDict):\n    x: int | None\n'
                      'def unique(acc: Row | None, row: Row) -> Row:\n'
                      '    if acc is not None:\n        raise ValueError("duplicate key")\n'
                      '    return row\n')
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\nfrom operators.fold import unique\ndef run(*, source, target, minimum):\n    rows = data.read_lance(source, version=1).reduce_by_key("x", unique)\n    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    report = FlowChecker(tmp_path, catalog, {'input': {'uri': arguments['source'], 'version': 1,
                         'fields': arrow_fields(lance.dataset(arguments['source']).schema)}}, [arguments['target']]).inspect('flows/values.py:run', arguments)
    assert report['status'] == 'checked', report['diagnostics']
    modules = []
    for name, location in [('operators.fold', op_path), ('flows.values', path)]:
        spec = importlib.util.spec_from_file_location(name, location)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        modules.append(module)
    if failure:
        # Keep the checked native callback identity and source location, while
        # injecting a runtime return violation that annotations cannot prevent.
        replacement = 'def changed(acc, row):\n    return {"x": "wrong"}\n' if failure == 'return_type' else 'def changed(acc, row):\n    return {"x": row["x"], "payload": "x" * 8192}\n'
        namespace = {}
        exec(compile(replacement, str(op_path), 'exec'), namespace)
        modules[0].unique.__code__ = namespace['changed'].__code__
    checked = native_context(modules[-1].run, arguments, report=report, source_root=tmp_path, limits={**DEFAULT_LIMITS, 'max_row_bytes': 4096}, record=lambda *args: None, check_stop=lambda: None)
    with pytest.raises((RuntimeContractError, DataflowError)) if bool(failure) else nullcontext(), RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        if failure:
            with checked.bind_context():
                modules[-1].run(**arguments)
            assert not Path(arguments['target']).exists()
        else:
            with checked.bind_context():
                receipt = write_receipt(modules[-1].run(**arguments))
            assert receipt.written_rows == 2
    if failure:
        assert not Path(arguments['target']).exists()


@pytest.mark.parametrize('drift', [False, True])
def test_read_after_commit_uses_receipt_version(tmp_path, catalog, monkeypatch, drift):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    body = ('    written = data.range(2).write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'
        '    receipt = next(iter(written.write_receipts.values()))\n'
        '    committed = data.read_lance(receipt["data"]["uri"], version=receipt["data"]["committed_version"])\n'
        '    total = committed.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        '    if total != receipt["data"]["written_rows"]:\n'
        '        raise ValueError("receipt mismatch")\n'
        '    return total\n')
    events = []
    module, arguments, checked = sequence(tmp_path, catalog, 1, body, record=lambda *event: events.append(event))
    if drift:
        original = data.read_lance
        def wrong(uri, **kwargs):
            return original(uri, **{**kwargs, 'version': kwargs['version'] + 1})
        monkeypatch.setattr(data, 'read_lance', wrong)
    expectation = pytest.raises(DataflowError, match='source differs') if drift else nullcontext()
    with expectation, sequential_native(tmp_path), checked.bind_context():
        assert module.run(**arguments) == 2
    # The later read cannot erase or repeat the original actual commit.
    assert lance.dataset(arguments['target']).version == 1
    assert any(e[0:2] == ('action-1', 'consumed') for e in events)


def test_count_cannot_forge_a_table_version(tmp_path, catalog):
    _, report, _ = fixture(tmp_path, catalog, body='    return data.read_lance(source, version=rows.count()).count()\n')
    assert report['status'] == 'invalid' and report['diagnostics'][0]['rule'] == 'FL-05'


@pytest.mark.parametrize('configured', ['None', "{'limit': 1}", '[1, 2]'])
def test_optional_plain_configuration_has_static_presence(tmp_path, catalog, configured):
    _, report, _ = fixture(tmp_path, catalog, body=(
        '    option = ' + configured + '\n    if option is not None:\n        rows = rows.limit(1)\n    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'))
    assert report['status'] == 'checked', report['diagnostics']


def test_native_query_is_not_an_optional_configuration(tmp_path, catalog):
    _, report, _ = fixture(tmp_path, catalog, body=(
        '    option = rows.count()\n    if option is not None:\n        rows = rows.limit(1)\n    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'))
    assert report['status'] == 'invalid', report['diagnostics']


@pytest.mark.parametrize('race', [False, True])
def test_fixed_read_and_cas_overwrite_preserve_historical_version(tmp_path, catalog, race):
    path, _, arguments = fixture(tmp_path, catalog)
    arguments['target'] = arguments['source']
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\ndef run(*, source, target, minimum):\n    rows = data.read_lance(source, version=1).limit(1)\n    return rows.write(LanceWriteSpec(target, mode="overwrite", expected_version=1), mode="overwrite").run()\n')
    table = lance.dataset(arguments['source'])
    report = FlowChecker(tmp_path, catalog, {'input': {'uri': arguments['source'], 'version': 1, 'fields': arrow_fields(table.schema)}},
                         {arguments['target']: {'mode': 'overwrite', 'expected_version': 1}}).inspect('flows/values.py:run', arguments)
    assert report['status'] == 'checked', report['diagnostics']
    spec = importlib.util.spec_from_file_location('flows.values', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    events = []
    checked = native_context(module.run, arguments, report=report, source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *event: events.append(event), check_stop=lambda: None)
    if race:
        lance.write_dataset(pa.Table.from_pylist([{'x': 3}]), arguments['source'], mode='append')
    with pytest.raises(LanceWriteConflict, match='CAS baseline') if race else nullcontext(), RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        if race:
            with checked.bind_context():
                module.run(**arguments)
            assert lance.dataset(arguments['source']).count_rows() == 3
        else:
            with checked.bind_context():
                result = module.run(**arguments)
                receipt = write_receipt(result)
            assert receipt.committed_version == 2 and receipt.written_rows == 1
            import json
            import os
            import subprocess
            script = ('import json,resource,sys\n'
                      'from demiflow.lance.reconcile import reconcile_lance_overwrite\n'
                      'resource.setrlimit(resource.RLIMIT_AS, (4*1024**3, 4*1024**3))\n'
                      'print(json.dumps(reconcile_lance_overwrite(**json.load(sys.stdin)).to_dict()))\n')
            recovered = subprocess.run([sys.executable, '-B', '-c', script], text=True, capture_output=True, timeout=30,
                input=json.dumps(dict(uri=arguments['target'], request_hash=receipt.request_hash,
                                      operation_id=next(iter(result.write_receipts.values()))['commit_id'], expected_version=1)),
                env={**os.environ, 'OPENBLAS_NUM_THREADS': '1', 'OMP_NUM_THREADS': '1', 'RAYON_NUM_THREADS': '2', 'TOKIO_WORKER_THREADS': '2'})
            assert recovered.returncode == 0, recovered.stderr
            reconciled = json.loads(recovered.stdout)
            assert reconciled.pop('schema_version') == 'demiflow_lance_write_receipt_v1'
            assert reconciled == {key: receipt.to_dict()[key] for key in reconciled}
    assert lance.dataset(arguments['source'], version=1).count_rows() == 2


@pytest.mark.parametrize('bound', [1, 2])
def test_bounded_summary_never_truncates_and_can_be_written(tmp_path, catalog, bound):
    body = ('    summary = rows.take_all(max_rows=BOUND, max_bytes=65536)\n    output = data.from_items(summary)\n    return output.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n').replace('BOUND', str(bound))
    path, report, arguments = fixture(tmp_path, catalog, body=body)
    assert report['status'] == 'checked', report['diagnostics']
    spec = importlib.util.spec_from_file_location('flows.values', path)
    flow = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(flow)
    checked = native_context(flow.run, arguments, report=report, source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *event: None, check_stop=lambda: None)
    if bound == 1:
        with pytest.raises((ValueError, RuntimeContractError), match='take_all|row limit'), RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])), checked.bind_context():
            flow.run(**arguments)
        assert not Path(arguments['target']).exists()
    else:
        with RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])), checked.bind_context():
            receipt = write_receipt(flow.run(**arguments))
        assert receipt.written_rows == 2


def test_summary_row_can_combine_runtime_counts_and_config(tmp_path, catalog):
    body = ('    total = data.range(2).count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
            '    summary = data.from_items([{"total": total, "remaining": total - minimum, "label": "summary"}])\n'
            '    return summary.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    flow, arguments, checked = sequence(tmp_path, catalog, 1, body)
    with sequential_native(tmp_path), checked.bind_context():
        flow.run(**arguments)
    assert lance.dataset(arguments['target']).to_table().to_pylist() == [{'total': 2, 'remaining': 1, 'label': 'summary'}]


@pytest.mark.parametrize('mode', ['valid', 'static_type', 'runtime_drift'])
def test_reducer_fixed_parameters_are_checked_and_used(tmp_path, catalog, monkeypatch, mode):
    path, _, arguments = fixture(tmp_path, catalog)
    op_path = tmp_path / 'operators' / 'configured.py'
    op_path.write_text('from typing import TypedDict\n'
        'class Row(TypedDict):\n    x: int | None\n'
        'class Total(TypedDict):\n    x: int\n    total: int\n'
        'def fold(acc: Total | None, row: Row, scale: int) -> Total:\n'
        '    x = row["x"]\n'
        '    if x is None:\n        raise ValueError("missing x")\n'
        '    return {"x": x, "total": (acc["total"] if acc is not None else 0) + x * scale}\n')
    scale = 'wrong' if mode == 'static_type' else 3
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\nfrom operators.configured import fold\n'
        'def run(*, source, target, minimum):\n'
        f'    rows = data.read_lance(source, version=1).reduce_by_key("x", fold, fn_kwargs={{"scale": {scale!r}}})\n'
        '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    report = FlowChecker(tmp_path, catalog, {'input': {'uri': arguments['source'], 'version': 1,
        'fields': arrow_fields(lance.dataset(arguments['source']).schema)}}, [arguments['target']]).inspect('flows/values.py:run', arguments)
    if mode == 'static_type':
        assert report['status'] == 'invalid'
        assert 'fold.scale' in report['diagnostics'][0]['detail']
        return
    assert report['status'] == 'checked', report['diagnostics']
    for name, location in [('operators.configured', op_path), ('flows.values', path)]:
        spec = importlib.util.spec_from_file_location(name, location)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
    checked = native_context(module.run, arguments, report=report, source_root=tmp_path, limits={**DEFAULT_LIMITS, 'max_row_bytes': 65536, 'max_batch_bytes': 1 << 20}, record=lambda *args: None, check_stop=lambda: None)
    if mode == 'runtime_drift':
        original = data.Dataset.reduce_by_key
        def changed(self, *args, **kwargs):
            result = original(self, *args, **kwargs)
            result._source.reducer_kwargs['scale'] = 9
            return result
        monkeypatch.setattr(data.Dataset, 'reduce_by_key', changed)
    with pytest.raises(RuntimeContractError, match='compiled submission') if mode == 'runtime_drift' else nullcontext(), RunContext.start(tmp_path / 'run', limits=checked._limits, execution=ExecutionConfig(worker_mode='thread', batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'])):
        if mode == 'runtime_drift':
            with checked.bind_context():
                module.run(**arguments)
            assert not Path(arguments['target']).exists()
        else:
            with checked.bind_context():
                receipt = write_receipt(module.run(**arguments))
            assert sorted(lance.dataset(receipt.uri).to_table().to_pylist(), key=lambda r: r['x']) == [
                {'x': 1, 'total': 3}, {'x': 2, 'total': 6}]
    if mode == 'runtime_drift':
        assert not Path(arguments['target']).exists()
