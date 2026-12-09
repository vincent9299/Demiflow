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
                  reclamation_binding=None, cache=str(cache), host_id=original.lease.host_id, store_domains=['original'])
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
                  host_id=original.lease.host_id, source_domains=domains, store_domains=['original'])
    retained = []
    with pytest.raises(StopConstruction):
        runtime._build_v3_executor(config, control=None, peer_bind_host='127.0.0.8',
            retain_build=retained.append, retain_executor=retained.append)
    assert len(retained) == 1 and not retained[0].assembling and not retained[0].pending
    assert observed[0][0] is original
    assert observed[0][1]['host_source_domains'] == tuple(domains)
    assert observed[0][1]['host_store_domains'] == ('original',)
    assert observed[0][1]['peer_bind_host'] == '127.0.0.8'


def test_direct_service_factory_requires_domains_before_transport_use(tmp_path):
    original, _ = assignment()
    for invalid in ([], ('x', 'x'), ('z', 'a'), (False,)):
        with pytest.raises(DataflowError):
            runtime.make_runtime_services(original, transport=object(), cache=tmp_path,
                                          host_source_domains=invalid, host_store_domains=('original',))
    with pytest.raises(TypeError, match='host_source_domains'):
        runtime.make_runtime_services(original, transport=object(), cache=tmp_path)


def test_actual_runtime_keeps_failed_load_owner_until_original_store_closes(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from demiflow.execution.seal import plan
    original, _ = assignment()
    calls = []
    def close_store():
        calls.append('close')
        if len(calls) == 1:
            raise RuntimeError('original store cleanup pending')
    store = NS(store_id='original', reclamation_binding=None, close=close_store)
    services = NS(bounds=original.bounds, store=store, assignment=None, diagnostics=None, check_stop=lambda: None,
                  request_bindings=original.request_bindings)
    owner = runtime.WorkerRuntime.__new__(runtime.WorkerRuntime)
    owner._v3_executor = None
    owner._control, owner._peer_bind_host = None, '127.0.0.1'
    owner._v3_config = dict(assignment=original, transport=NS(store=store), store_id=store.store_id,
        reclamation_binding=None, cache=str(tmp_path / 'cache'),
        host_id=original.lease.host_id, source_domains=[], store_domains=['original'])
    monkeypatch.setattr(runtime, 'make_runtime_services', lambda *a, **k: services)
    monkeypatch.setattr(DataflowWorkerExecutor, '_validate_assignment', lambda *a: None)
    primary = RuntimeError('original sealed image failed')
    def failed(*a, **k):
        assert owner._v3_executor is not None
        raise primary
    monkeypatch.setattr(plan, 'load_sealed_dataflow', failed)
    try:
        with pytest.raises(RuntimeError) as error:
            owner._v3_ensure_executor()
        executor = owner._v3_executor
        assert error.value is primary and executor._state == 'cleanup_failed'
        assert not executor._closed and calls == ['close']
        with pytest.raises(DataflowError, match='physical cleanup'):
            owner._v3_ensure_executor()
        assert owner._v3_executor is executor
        owner.close()
        assert executor._closed and calls == ['close', 'close']
    finally:
        if owner._v3_executor is not None:
            owner.close()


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


@pytest.mark.parametrize('elapsed_ms', [100, 1000])
def test_physical_activation_uses_one_deadline_and_current_grant_clock(monkeypatch, elapsed_ms):
    from dataclasses import replace
    original, _ = assignment()
    original = replace(original, bounds=replace(original.bounds, timeout_ms=1000))
    owner = runtime.WorkerRuntime.__new__(runtime.WorkerRuntime)
    owner.grant = {'grant_id': 'grant', 'scope_id': 'scope'}
    owner._v3_config = {}
    now, calls = [0.], []
    monkeypatch.setattr(runtime.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(runtime.time, 'time', lambda: 1000 + now[0])
    def command(kind, payload, observed_at):
        calls.append((kind, payload, observed_at))
        now[0] += elapsed_ms / 1000
    owner._local_command = command
    if elapsed_ms == 1000:
        with pytest.raises(DataflowError, match='original deadline'):
            owner.activate_assignment(original)
        assert [value[0] for value in calls] == ['VerifyArtifactAndCapabilities']
    else:
        owner.activate_assignment(original)
        assert [value[0] for value in calls] == ['VerifyArtifactAndCapabilities', 'Restore', 'Activate', 'Assign']
        assert [value[2] for value in calls] == [1000000, 1000100, 1000200, 1000300]
        assert 699 <= calls[-1][1]['assignment']['ready_deadline_ms'] <= 700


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
    runner._outgoing = {}
    runner._dirty_metrics = set()
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        next(runner._route_output_steps('node', object(), None))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        runner._note_input('node', 1)
    assert runner._metrics['node'] == {'rows_input': 2**63 - 1, 'rows_output': 2**63 - 1}
    assert not runner._dirty_metrics


@pytest.mark.parametrize('domains', [None, (), ['z', 'a'], ['original', 'original'], [True], []])
def test_launch_store_domains_are_explicit_original_and_checked_before_cache(tmp_path, monkeypatch, domains):
    original, _ = assignment()
    store = NS(store_id='original', reclamation_binding=None)
    cache = tmp_path / 'never-created'
    config = dict(assignment=original, transport=NS(store=store), store_id='original',
        reclamation_binding=None, cache=str(cache), host_id=original.lease.host_id,
        source_domains=[], store_domains=domains)
    monkeypatch.setattr(runtime, 'make_runtime_services', lambda *a, **k: pytest.fail('invalid domain reached IO'))
    with pytest.raises(DataflowError):
        runtime._build_v3_executor(config, control=None, peer_bind_host='127.0.0.1')
    assert not cache.exists()
