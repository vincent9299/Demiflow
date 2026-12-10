"""Python validation stops work without becoming another graph or commit node."""
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import ExecutionConfig
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import inspect_modules, LIMITS


@pytest.fixture(scope='module')
def catalog():
    value = inspect_modules(['demiflow.data'], Path(data.__file__).resolve().parents[1], LIMITS)
    assert value['inspection_complete'], value['diagnostics']
    return value


def inspect(tmp_path, catalog, body):
    (tmp_path / 'flows').mkdir(exist_ok=True)
    (tmp_path / 'flows' / 'guard.py').write_text('from demiflow import data\ndef run():\n'
        '    rows = data.from_items([{"x": 1}])\n'
        '    total = rows.count().take_all(max_rows=1, max_bytes=65536)[0]["count"]\n'
        + body + '    return rows.take_all(max_rows=2, max_bytes=65536)\n')
    return FlowChecker(tmp_path, catalog, {}, []).inspect('flows/guard.py:run', {})


@pytest.mark.parametrize('body', [
    '    if total < 2:\n        raise ValueError("need two")\n',
    '    if total < 2:\n        raise RuntimeError("need two")\n    else:\n        pass\n',
    '    if total >= 2:\n        pass\n    else:\n        raise ValueError("need two") from None\n',
])
def test_forge_accepts_only_terminating_runtime_check_without_guard_action(tmp_path, catalog, body):
    report = inspect(tmp_path, catalog, body)
    assert report['status'] == 'checked', report['diagnostics']
    # from_items declares the source and count declares an aggregate; only the two take_all calls consume.
    assert [node['kind'] for node in report['nodes']] == ['from_items', 'count', 'take_all', 'take_all']
    assert [node['role'] for node in report['nodes'][:2]] == ['source', 'transform']
    assert report['actions'] == [node['id'] for node in report['nodes'][2:]]
    assert all(node['kind'] != 'require' for node in report['nodes'])


@pytest.mark.parametrize('body', [
    '    if total > 0:\n        rows = rows.limit(1)\n',
    '    if total > 0:\n        raise ValueError(data.range(3).run())\n',
    '    if total > 0:\n        raise ValueError(str(data.range(3).take(1)))\n',
    '    if total > 0:\n        raise ValueError("stop")\n    else:\n        rows = rows.limit(1)\n',
])
def test_runtime_condition_cannot_select_graph_or_run_exception_arguments(tmp_path, catalog, body):
    report = inspect(tmp_path, catalog, body)
    assert report['status'] == 'invalid', report['diagnostics']
    assert report['diagnostics'][0]['rule'] == 'FL-07'
    # Rejected before inspecting the new declaration or action: the graph ends at the first confirmed take_all.
    assert [node['kind'] for node in report['nodes']] == ['from_items', 'count', 'take_all']
    assert report['actions'] == [report['nodes'][2]['id']]


def test_python_check_before_action_records_failed_run_without_business(tmp_path):
    calls = []
    with pytest.raises(ValueError, match='not approved'), RunContext.start(tmp_path / 'before') as run:
        approved = False
        if not approved:
            raise ValueError('not approved')
        calls.extend(data.range(1).take(1))
    assert calls == []
    assert run.journal.execution_status()['status'] == 'failed'
    assert run.journal.execution_commits('action-1') == []


@pytest.mark.parametrize('minimum', [1, 3])
def test_python_check_before_write_preserves_original_ack_and_stops_later_action(tmp_path, minimum):
    target = tmp_path / 'output.json'
    original = []

    def execute(run):
        rows = data.range(2).take(2)
        original.extend(run.journal.execution_commits('action-1'))
        if len(rows) < minimum:
            raise ValueError('incomplete input')
        return data.from_items(rows).write(data.FileWriteTarget('json', str(target)), mode='create').run()

    context = RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread'))
    if minimum == 3:
        with pytest.raises(ValueError, match='incomplete input'), context as run:
            execute(run)
        assert not target.exists()
        assert run.journal.execution_status()['status'] == 'failed'
        assert run.journal.execution_commits('action-2') == []
    else:
        with context as run:
            result = execute(run)
        assert target.is_file() and result.committed_output_rows == 2
        assert run.journal.execution_status()['status'] == 'succeeded'
    assert original and all(fact['status'] == 'acked' for fact in original)
    assert run.journal.execution_commits('action-1') == original


def test_require_has_no_public_callable_or_hidden_native_action():
    from demiflow.execution.compiler_support.capabilities import check_action
    from demiflow.execution.executors import dataset_runtime
    assert 'require' not in data.__all__
    with pytest.raises(AttributeError):
        getattr(data, 'require')
    assert not hasattr(dataset_runtime, 'execute_guard')
    assert not check_action('require')['supported']
