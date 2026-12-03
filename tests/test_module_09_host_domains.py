"""The physical Worker accepts only its original host's explicit source facts."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker import runtime
from test_chunk_assignment import assignment


def test_launch_domain_fencing_precedes_cache_and_service_construction(tmp_path, monkeypatch):
    original, _ = assignment()
    store = NS(store_id='original', reclamation_binding=None)
    cache = tmp_path / 'unused'
    config = dict(assignment=original, transport=NS(store=store), store_id=store.store_id,
                  reclamation_binding=None, cache=str(cache), host_id=original.lease.host_id)
    monkeypatch.setattr(runtime, 'make_runtime_services',
                        lambda *a, **k: pytest.fail('invalid host facts reached service construction'))
    candidates = [dict(config, source_domains=()), dict(config, source_domains=['x', 'x']),
                  dict(config, source_domains=['z', 'a']), dict(config, source_domains=[True]),
                  dict(config, source_domains=['a'], host_id='another'), config]
    for candidate in candidates:
        with pytest.raises(DataflowError):
            runtime._build_v3_executor(candidate, control=None, peer_bind_host='127.0.0.1')
        assert not cache.exists()


@pytest.mark.parametrize('domains', [[], ['local:file', 'shared.data']])
def test_launch_preserves_exact_domain_tuple_and_original_peer_address(tmp_path, monkeypatch, domains):
    original, _ = assignment()
    store = NS(store_id='original', reclamation_binding=None)
    observed = []
    class StopConstruction(Exception):
        pass
    def factory(value, **kwargs):
        observed.append((value, kwargs))
        raise StopConstruction
    monkeypatch.setattr(runtime, 'make_runtime_services', factory)
    config = dict(assignment=original, transport=NS(store=store), store_id=store.store_id,
                  reclamation_binding=None, cache=str(tmp_path / 'cache'),
                  host_id=original.lease.host_id, source_domains=domains)
    with pytest.raises(StopConstruction):
        runtime._build_v3_executor(config, control=None, peer_bind_host='127.0.0.8')
    assert observed[0][0] is original
    assert observed[0][1]['host_source_domains'] == tuple(domains)
    assert observed[0][1]['peer_bind_host'] == '127.0.0.8'


def test_direct_service_factory_requires_domains_before_transport_use(tmp_path):
    original, _ = assignment()
    for invalid in ([], ('x', 'x'), ('z', 'a'), (False,)):
        with pytest.raises(DataflowError):
            runtime.make_runtime_services(original, transport=object(), cache=tmp_path,
                                          host_source_domains=invalid)
    with pytest.raises(TypeError, match='host_source_domains'):
        runtime.make_runtime_services(original, transport=object(), cache=tmp_path)


def test_cancel_passes_exact_original_deadline_and_rejects_coercion():
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    worker = runtime.WorkerRuntime.__new__(runtime.WorkerRuntime)
    observed = []
    worker._v3_executor = NS(cancel=lambda *a, **k: observed.append((a, k)))
    worker._cancel(dict(reason='original', deadline_ms=765))
    assert observed == [(('original',), {'deadline_ms': 765})]
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    for value in (True, 0, -1, 2**63, 1.5, '1000'):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            executor.cancel('original', deadline_ms=value)


def test_progress_uses_only_original_enabled_counters():
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition = 'p'
    runner._metrics = {'node': {'rows_input': None, 'rows_output': 3}}
    runner._track_input_progress = False
    assert runner._metrics_payload('node')['metrics'] == {'rows_output': 3}
    assert runner._metrics['node']['rows_input'] is None
    runner._track_input_progress = True
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        runner._metrics_payload('node')
    runner._metrics['node']['rows_input'] = 5
    assert runner._metrics_payload('node')['metrics'] == {'rows_input': 5, 'rows_output': 3}


@pytest.mark.parametrize('invalid', [True, -1, 2**63, 1.0])
def test_progress_updates_reject_invalid_values_before_other_counters_change(invalid):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._track_input_progress = True
    runner._metrics = {'node': {'rows_input': 4, 'rows_output': 7}}
    runner._dirty_metrics = set()
    runner._finish_node = lambda *a: pytest.fail('invalid region was completed')
    for outputs, inputs in ((invalid, 9), (9, invalid)):
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            runner._region_member_completed('node', outputs, inputs)
        assert runner._metrics['node'] == {'rows_input': 4, 'rows_output': 7}
        assert not runner._dirty_metrics
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        runner._note_input('node', invalid)
    assert runner._metrics['node']['rows_input'] == 4


def test_progress_overflow_cannot_publish_or_consume_another_input():
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._track_input_progress = True
    runner._metrics = {'node': {'rows_input': 2**63 - 1, 'rows_output': 2**63 - 1}}
    runner._direct_collection = None
    runner._dirty_metrics = set()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        runner._output('node', object())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        runner._note_input('node', 1)
    assert runner._metrics['node'] == {'rows_input': 2**63 - 1, 'rows_output': 2**63 - 1}
    assert not runner._dirty_metrics
