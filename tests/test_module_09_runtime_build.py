"""The original host retains physical services until construction or close completes."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker import runtime


def host_for(item, cache):
    host = runtime.WorkerRuntime.__new__(runtime.WorkerRuntime)
    host._v3_executor = host._v3_build_owner = None
    host._v3_load_failed = False
    host._control, host._peer_bind_host = item.transport, '127.0.0.1'
    host._admit_open = False
    physical_host = next(value for value in item.execution._services.hosts
                         if value.host_id == item.assignment.lease.host_id)
    host._v3_config = dict(assignment=item.assignment, transport=item.transport,
        store_id=item.transport.store.store_id, reclamation_binding=item.transport.store.reclamation_binding,
        cache=str(cache), host_id=item.assignment.lease.host_id, source_domains=list(physical_host.source_domains),
        store_domains=list(physical_host.store_domains))
    return host


@pytest.mark.parametrize('phase', ['program', 'mailbox', 'constructor'])
def test_original_runtime_retries_same_real_store_after_service_assembly_failure(tmp_path, monkeypatch, phase):
    from test_runtime_v3_b import worker_env, _program_loading
    from demiflow.execution.worker import mailbox, dataflow_execution
    with worker_env(tmp_path / 'run') as env:
        item = env.make(load=False)
        cache = tmp_path / 'original-cache'
        host = host_for(item, cache)
        original_store = runtime.RunArtifactStore
        stores, closes = [], []
        primary = RuntimeError('original ' + phase + ' construction failed')
        def store_factory(*args, **kwargs):
            store = original_store(*args, **kwargs)
            stores.append(store)
            close = store.close
            def close_original():
                closes.append(store)
                if len(closes) == 1:
                    raise DataflowError('UNKNOWN_EFFECT', 'original service store has not exited')
                return close()
            monkeypatch.setattr(store, 'close', close_original)
            return store
        monkeypatch.setattr(runtime, 'RunArtifactStore', store_factory)
        def fail(*args, **kwargs):
            assert host._v3_build_owner.store is stores[0]
            assert not host.execution_closed(default=True) and host.execution_assigned()
            # No host cleanup can race the still-running original assembly.
            with pytest.raises(DataflowError, match='assembly has not exited'):
                host.close()
            assert closes == []
            staged = cache / item.assignment.lease.allocation_id
            staged.mkdir(parents=True, exist_ok=True)
            (staged / 'original-program').write_text('still owned')
            raise primary
        if phase == 'program':
            monkeypatch.setattr(runtime, 'load_worker_programs', fail)
        elif phase == 'mailbox':
            monkeypatch.setattr(mailbox, 'ControlMailbox', fail)
        else:
            monkeypatch.setattr(dataflow_execution.DataflowWorkerExecutor, '__init__', fail)
        try:
            with _program_loading(item), pytest.raises(RuntimeError) as error:
                host._v3_ensure_executor()
            assert error.value is primary
            assert any('cleanup remains pending' in value for value in primary.__notes__)
            held = host._v3_build_owner
            assert held.store is stores[0] and not held.assembling
            assert host._v3_executor is None and not host.execution_closed(default=True)
            assert held.cache == cache / item.assignment.lease.allocation_id
            assert (held.cache / 'original-program').exists()
            with pytest.raises(DataflowError, match='physical cleanup'):
                host._v3_ensure_executor()
            host.close()
            assert host._v3_build_owner is None and host.execution_closed(default=True)
            assert closes == [stores[0], stores[0]]
            assert not (cache / item.assignment.lease.allocation_id).exists()
        finally:
            host.close()


def test_successful_independent_service_close_is_not_repeated_when_another_fails(tmp_path):
    from types import SimpleNamespace as NS
    owner = runtime._WorkerBuildOwner()
    owner.cache = tmp_path / 'staged'
    owner.cache.mkdir()
    calls = []
    def close_store():
        calls.append('store')
        if calls.count('store') == 1:
            raise DataflowError('UNKNOWN_EFFECT', 'store remains live')
    owner.store = NS(close=close_store)
    owner.diagnostics = NS(buffer=NS(close=lambda: calls.append('diagnostics')))
    owner.assembling = False
    with pytest.raises(DataflowError, match='store remains live'):
        owner.close()
    assert owner.diagnostics is None and owner.store is not None and owner.cache.exists()
    owner.close()
    assert calls == ['diagnostics', 'store', 'store'] and not owner.pending


def test_successful_original_build_transfers_services_and_cache_to_actual_executor(tmp_path):
    from test_runtime_v3_b import worker_env, _program_loading
    with worker_env(tmp_path / 'run') as env:
        item = env.make(load=False)
        host = host_for(item, tmp_path / 'built-cache')
        try:
            with _program_loading(item):
                executor = host._v3_ensure_executor()
            assert executor is host._v3_executor and host._v3_build_owner is None
            assert executor._state == 'loaded' and executor._peer is not None
            assert executor._instance_store is not item.services.store
            peer = executor._peer
            threads = (peer._thread, *peer._threads)
            assert any(thread is not None and thread.is_alive() for thread in threads)
            cache = executor._owned_services_cache
            assert cache == tmp_path / 'built-cache' / item.assignment.lease.allocation_id
            host.close()
            assert executor._closed and host._v3_executor is None
            assert all(thread is None or not thread.is_alive() for thread in threads)
            assert not cache.exists()
        finally:
            host.close()


@pytest.mark.parametrize('missing', ['build', 'executor', 'both'])
def test_direct_build_cannot_acquire_resources_without_original_host_owners(tmp_path, monkeypatch, missing):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path / 'run') as env:
        item = env.make(load=False)
        cache = tmp_path / 'unopened-cache'
        host = host_for(item, cache)
        observed = []
        monkeypatch.setattr(runtime, 'make_runtime_services',
            lambda *a, **kw: pytest.fail('unowned physical service creation'))
        with pytest.raises(DataflowError, match='original host cleanup owners'):
            runtime._build_v3_executor(host._v3_config, control=host._control,
                peer_bind_host=host._peer_bind_host,
                retain_build=None if missing in ('build', 'both') else observed.append,
                retain_executor=None if missing in ('executor', 'both') else observed.append)
        assert not observed and not cache.exists()
