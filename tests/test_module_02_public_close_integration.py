"""Joint M01/M02 close tests: real run/checked scopes, faulted terminal only.

The source-recovery inventory provider is isolated explicitly; these tests do
not claim recovery inventory, worker shutdown or M03/M12 physical closure.
"""
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import gc
import tempfile
import threading
import weakref

import pytest

from demiflow import data
from demiflow.execution.executors import dataflow_api
from demiflow.execution.pipeline.run_context import RunContext, current_run, current_action
from test_module_02_contract_requirements import delivery_fixture, own_checkout


@pytest.fixture(autouse=True)
def private_resources(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.delenv('DEMIFLOW_RESOURCE_ENVELOPE', raising=False)
    monkeypatch.setattr(tempfile, 'gettempdir', lambda: str(tmp_path))
    from demiflow.execution.checkpoint import history
    monkeypatch.setattr(history, 'capture_run_source_recovery', lambda run, *, bounds: object(), raising=False)


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('failing', ['delivery', 'handle', 'metadata'])
def test_public_context_wrapper_retries_same_delivery_in_original_context(monkeypatch, kind, failing):
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind, failing=failing, public=True)
    assert events == []
    next(iterator)
    assert not active.get(), 'public iterator leaked its captured context'
    for _ in range(2):
        with pytest.raises(RuntimeError, match=failing):
            iterator.close()
        assert list(iterator) == [] and 'exit' not in events
    state['blocked'] = False
    # The public M01 binding serializes cleanup into the original Context even
    # when an Arrow/native consumer closes it from another callback thread.
    failures = []
    def close():
        try:
            iterator.close()
        except BaseException as exc:
            failures.append(exc)
    thread = threading.Thread(target=close)
    thread.start(); thread.join(5)
    assert not thread.is_alive() and not failures
    iterator.close()
    assert events.count('action') == 1 and events.count('exit') == 1
    assert state[failing] == 3 and state['reads'] == 1
    assert all(state[step] == 1 for step in ('delivery', 'handle', 'metadata') if step != failing)


def terminal_fault(monkeypatch):
    from demiflow.execution.journal import run_telemetry
    release, state = threading.Event(), {'reads': 0, 'closes': 0, 'actions': 0, 'handle': 0, 'metadata': 0, 'completed_closes': 0, 'finished': threading.Event()}
    class Delivery:
        def __iter__(self):
            return self
        def __next__(self):
            state['reads'] += 1
            return {'id': 1} if state['kind'] == 'iter_rows' else {'id': [1, 2]}
        def close(self):
            assert current_run() is state['run'] and current_action() is state['action']
            assert state['run'].active and state['run']._lease is not None
            state['closes'] += 1
            if not release.is_set():
                raise OSError('original terminal reader pending')
            state['action'].complete({'done': True})
            state['completed_closes'] += 1
            state['finished'].set()
    def make(executor, source, plan, *, kind, arguments):
        return SimpleNamespace(kind=kind, arguments=arguments, observe=None)
    def start(request):
        state.update(run=current_run(), action=current_action(), kind=request.kind)
        state['actions'] += 1
        def close_handle():
            state['handle'] += 1
        return dataflow_api._ActionDeliveryIterator(Delivery(), request,
            SimpleNamespace(close=close_handle, execution=object()))
    def metadata(*args):
        state['metadata'] += 1
    monkeypatch.setattr(dataflow_api, 'make_action_request', make)
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', start)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', metadata)
    return release, state


def public_rows(kind):
    source = data.range(2)
    return source.iter_rows() if kind == 'iter_rows' else source.iter_batches(batch_size=2, batch_format='numpy')


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('explicit', [True, False])
def test_real_run_scope_survives_repeated_public_close_then_finishes_once(tmp_path, monkeypatch, kind, explicit):
    release, state = terminal_fault(monkeypatch)
    with RunContext.start(tmp_path / 'run') if explicit else nullcontext():
        iterator = public_rows(kind)
        assert state['actions'] == 0
        next(iterator)
        run = state['run']
        try:
            for _ in range(2):
                with pytest.raises(OSError, match='terminal reader'):
                    iterator.close()
                assert run._lease is not None and run.active
                assert list(iterator) == []
        finally:
            release.set()
            iterator.close()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(5)
    assert not run.active and run._lease is None
    assert state['actions'] == state['reads'] == state['handle'] == state['metadata'] == 1
    # The implicit run's original follower may also retry failed closes.
    # Successful release and all business/handle/metadata steps still run once.
    assert state['closes'] == 3 if explicit else state['closes'] >= 3
    assert state['completed_closes'] == 1


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_explicit_run_adopts_dropped_public_iterator_until_original_cleanup(tmp_path, monkeypatch, kind):
    release, state = terminal_fault(monkeypatch)
    run = RunContext.start(tmp_path / 'run')
    try:
        with pytest.raises(Exception, match='terminal reader|draining'):
            with run:
                iterator = public_rows(kind)
                next(iterator)
                with pytest.raises(OSError):
                    iterator.close()
                retained = weakref.ref(iterator)
                del iterator
                gc.collect()
                assert retained() is not None
        assert run.active and run._lease is not None
    finally:
        release.set()
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(5)
        elif 'retained' in locals() and retained() is not None:
            retained().close()
    assert not run.active and run._lease is None
    assert state['actions'] == state['reads'] == state['handle'] == state['metadata'] == 1


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_implicit_run_continues_cleanup_after_user_drops_failed_public_iterator(monkeypatch, kind):
    release, state = terminal_fault(monkeypatch)
    iterator = public_rows(kind)
    next(iterator)
    run = state['run']
    try:
        with pytest.raises(OSError):
            iterator.close()
        retained = weakref.ref(iterator)
        del iterator
        gc.collect()
        assert retained() is not None and run.active and run._lease is not None
        release.set()
        assert state['finished'].wait(1), 'implicit run retained the object but never continued pending cleanup'
    finally:
        release.set()
        remaining = retained()
        if remaining is not None:
            remaining.close()
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(5)
    assert not run.active and run._lease is None
