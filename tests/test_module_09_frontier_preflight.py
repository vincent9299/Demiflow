"""Saved control scalars are checked before terminal or runner state adoption."""
import copy
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture
from test_worker_frontier_materials import frontier


def _runner(store, value):
    raw = document(value)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._thread = None
    runner.partition = 'p'
    runner._restore_contribution = object()
    runner._metrics = {'node': {'rows_output': 0}}
    runner.bounds = store._bounds
    runner.services = SimpleNamespace(store=store)
    runner.e = SimpleNamespace(_event_sequence=0, _input_specs=(),
        _restored_states={identity(['worker-frontier', 'p']): ref})
    runner._restore_terminal = lambda: pytest.fail('invalid frontier reached terminal restoration')
    return runner


@pytest.mark.parametrize('version', [3, 5, 6, 7])
def test_bad_counters_cannot_mutate_control_or_terminal_state(tmp_path, version):
    with store_fixture(tmp_path) as (_, store, _):
        base = frontier()
        base['schema'] = f'demiflow.worker-frontier.v{version}'
        if version >= 6:
            del base['metrics']['node']['rows_input']
        if version == 7:
            base['source_window_usage'] = []
        for field in ('event_sequence', 'metrics', 'memory_frontiers', 'transport_tails'):
            for bad in (True, -1, 2**63, 1.5, '1'):
                value = copy.deepcopy(base)
                value[field] = ({'node': {'rows_output': bad, **(
                    {'rows_input': 1} if version in (3, 5) else {})}} if field == 'metrics' else
                    {'edge': {'partition': bad}} if field.endswith(('frontiers', 'tails')) else bad)
                runner = _runner(store, value)
                with pytest.raises(DataflowError):
                    runner.start()
                assert runner._metrics == {'node': {'rows_output': 0}}
                assert runner.e._event_sequence == 0 and runner._thread is None
                assert not hasattr(runner, '_finished')


@pytest.mark.parametrize('version', [5, 6, 7])
def test_original_closed_frontier_is_read_without_adopting_it(tmp_path, version):
    with store_fixture(tmp_path) as (_, store, _):
        value = frontier()
        value['schema'] = f'demiflow.worker-frontier.v{version}'
        if version >= 6:
            del value['metrics']['node']['rows_input']
        if version == 7:
            value['source_window_usage'] = []
        runner = _runner(store, value)
        assert runner._read_restore_frontier() == value
        assert runner._metrics['node']['rows_output'] == 0
        value['consumed_deliveries'] = {'a'*64: 'unassigned-channel'}
        runner = _runner(store, value)
        with pytest.raises(DataflowError, match='original input channels'):
            runner.start()
        assert runner.e._event_sequence == 0


def test_actual_failed_business_thread_creation_remains_cleanable(tmp_path, monkeypatch):
    import threading
    from test_runtime_v3_b import worker_env, _start
    with worker_env(tmp_path) as env:
        item = env.make()
        start = threading.Thread.start
        def fail_business(thread):
            if thread.name == 'dataflow-business':
                raise RuntimeError('cannot start business thread')
            return start(thread)
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, 'start', fail_business)
            with pytest.raises(AssertionError):
                _start(item.worker)
        assert item.worker._state == 'failed'
        assert item.worker._runner._thread is None
        assert item.worker._work_started_event is None
        item.worker.close()
        assert item.worker._closed and item.worker._runner._closed_locally
