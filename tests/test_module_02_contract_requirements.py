"""M02's public declaration and retryable delivery contracts, with real adapters."""
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow import data
from demiflow.execution.executors import dataflow_api, dataset_runtime
from demiflow.execution.pipeline import checked


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def delivery_fixture(monkeypatch, *, kind, failing='delivery', business_failure=False,
                     observation_failure=False, public=False):
    """Fault only the terminal seam; retain both original M02 iterator classes."""
    from demiflow.execution.journal import run_telemetry
    events = []
    active = ContextVar('m02_test_scope', default=False)
    state = {'blocked': True, 'delivery': 0, 'handle': 0, 'metadata': 0, 'reads': 0}
    original = ValueError('original business failure')
    execution = SimpleNamespace(record={'result': None})
    @contextmanager
    def action(kind, source, plan, **kwargs):
        token = active.set(True)
        events.append('enter')
        try:
            yield SimpleNamespace(source=source, plan=plan, execution=execution,
                consumed=lambda **values: events.append(('consumed', values['rows'])))
        except BaseException as exc:
            events.append(('failed', exc))
            raise
        finally:
            active.reset(token)
            events.append('exit')
    monkeypatch.setattr(checked, 'action', action)
    def finish(step):
        assert active.get(), 'needed action scope exited before original cleanup'
        state[step] += 1
        if state['blocked'] and step == failing:
            raise RuntimeError(step + ' cleanup failed')
        if step == 'handle' and not business_failure and not observation_failure:
            execution.record['result'] = {'done': True}
    class Delivery:
        def __iter__(self):
            return self
        def __next__(self):
            state['reads'] += 1
            if business_failure:
                raise original
            if state['reads'] > 2:
                raise StopIteration
            return {'id': 1} if kind == 'iter_rows' else {'id': [1, 2]}
        def close(self):
            finish('delivery')
    request = SimpleNamespace(kind=kind, arguments={}, observe=None)
    handle = SimpleNamespace(close=lambda: finish('handle'), execution=object())
    inner = dataflow_api._ActionDeliveryIterator(Delivery(), request, handle)
    monkeypatch.setattr(dataflow_api, 'make_action_request', lambda *a, **kw: request)
    def start(request):
        events.append('action')
        return inner
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', start)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', lambda *a: finish('metadata'))
    if observation_failure:
        def fail(*a):
            raise original
        monkeypatch.setattr(dataset_runtime, 'observe_batches' if kind == 'iter_batches' else 'observe_rows', fail)
    source = data.range(2)
    if public:
        iterator = source.iter_rows() if kind == 'iter_rows' else source.iter_batches(batch_size=2, batch_format='numpy')
    else:
        iterator = dataset_runtime._ScopedDeliveryIterator(source._executor,
            SimpleNamespace(source=source._source, plan=source._plan), kind=kind,
            arguments={}, delivery_arguments={})
    return iterator, state, events, active, original


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('failing', ['delivery', 'handle', 'metadata'])
def test_closed_delivery_retains_scope_and_retries_only_original_unfinished_step(monkeypatch, kind, failing):
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind, failing=failing)
    assert events == []
    next(iterator)
    for _ in range(2):
        with pytest.raises(RuntimeError, match=failing):
            iterator.close()
        assert list(iterator) == [] and active.get() and 'exit' not in events
    assert state[failing] == 2
    assert all(state[step] == 1 for step in ('delivery', 'handle', 'metadata') if step != failing)
    state['blocked'] = False
    iterator.close()
    iterator.close()
    assert state[failing] == 3 and state['reads'] == 1
    assert events == ['enter', 'action', ('consumed', 2 if kind == 'iter_batches' else 1), 'exit']
    assert not active.get()


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('observation_failure', [False, True])
def test_business_error_survives_repeated_cleanup_and_never_becomes_success(monkeypatch, kind, observation_failure):
    iterator, state, events, active, original = delivery_fixture(monkeypatch, kind=kind,
        business_failure=not observation_failure, observation_failure=observation_failure)
    with pytest.raises(ValueError) as caught:
        next(iterator)
    assert caught.value is original and any('cleanup' in note for note in original.__notes__)
    assert active.get() and 'exit' not in events
    with pytest.raises(RuntimeError, match='delivery'):
        iterator.close()
    state['blocked'] = False
    iterator.close()
    assert ('failed', original) in events and not any(isinstance(v, tuple) and v[0] == 'consumed' for v in events)
    assert state['reads'] == (0 if observation_failure else 1)
    assert events.count('action') == 1 and not active.get()


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_close_unstarted_and_normal_exhaustion(monkeypatch, kind):
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind)
    iterator.close()
    assert list(iterator) == [] and events == []
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind)
    state['blocked'] = False
    assert len(list(iterator)) == 2
    iterator.close()
    assert [state[step] for step in ('delivery', 'handle', 'metadata')] == [1, 1, 1]
    assert events[-2:] == [('consumed', 4 if kind == 'iter_batches' else 2), 'exit']
    assert not active.get()


def test_late_scope_failure_is_reported_without_replacing_business_failure(monkeypatch):
    iterator, state, events, active, original = delivery_fixture(monkeypatch,
        kind='iter_rows', business_failure=True)
    base = checked.action
    @contextmanager
    def scope(*args, **kwargs):
        try:
            with base(*args, **kwargs) as action:
                yield action
        finally:
            raise RuntimeError('scope cleanup failed')
    monkeypatch.setattr(checked, 'action', scope)
    with pytest.raises(ValueError) as caught:
        next(iterator)
    assert caught.value is original
    state['blocked'] = False
    with pytest.raises(RuntimeError, match='scope cleanup failed'):
        iterator.close()
    assert any('scope cleanup failed' in note for note in original.__notes__)
    iterator.close()
    assert events.count('exit') == 1 and state['reads'] == 1
