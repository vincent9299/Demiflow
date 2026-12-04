"""Consumption notifications follow successful delivery and explicit close."""
from contextlib import contextmanager
from pathlib import Path

import pytest

import demiflow
from demiflow import data
from demiflow.execution.pipeline import checked
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig


@pytest.mark.parametrize('kind,early,expected', [
    ('take', False, 2), ('iter_rows', False, 7), ('iter_rows', True, 1),
    ('iter_batches', False, 7), ('iter_batches', True, 2),
])
def test_real_delivery_marks_checked_action_complete(tmp_path, monkeypatch, kind, early, expected):
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    notifications = []
    actions = []
    original = checked.action
    consumed = checked._Consumption.consumed
    @contextmanager
    def require_complete(*args, **kwargs):
        with original(*args, **kwargs) as action:
            actions.append(action)
            yield action
            assert action.completed
    def record(action, *, rows=None):
        notifications.append(rows)
        return consumed(action, rows=rows)
    monkeypatch.setattr(checked, 'action', require_complete)
    monkeypatch.setattr(checked._Consumption, 'consumed', record)
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        source = data.range(7)
        if kind == 'take':
            assert source.take(2) == [{'id': 0}, {'id': 1}]
        else:
            values = source.iter_rows() if kind == 'iter_rows' else source.iter_batches(
                batch_size=2, batch_format='pyarrow')
            if early:
                next(values)
                values.close()
            else:
                assert sum(1 if kind == 'iter_rows' else len(value) for value in values) == 7
        assert run.position == 1
    assert len(actions) == 1 and notifications == [expected]


def public_faulting_delivery(monkeypatch, delivery):
    """Keep the public Dataset/context/observer path; fault only its delivery."""
    from demiflow.execution.executors import dataflow_api
    action = checked._Consumption(None, 'action', None, None)
    @contextmanager
    def consume(kind, source, plan, **kwargs):
        action.source, action.plan = source, plan
        yield action
    monkeypatch.setattr(checked, 'action', consume)
    monkeypatch.setattr(dataflow_api, 'make_action_request', lambda *args, **kwargs: object())
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', lambda request: delivery)
    return data.range(1).iter_rows(), action


def test_failed_delivery_retains_primary_error_and_never_marks_complete(monkeypatch):
    class Broken:
        closing_fails = True
        def __iter__(self):
            return self
        def __next__(self):
            raise ValueError('primary delivery')
        def close(self):
            if self.closing_fails:
                raise RuntimeError('secondary close')
    original = Broken()
    values, action = public_faulting_delivery(monkeypatch, original)
    try:
        with pytest.raises(ValueError, match='primary delivery') as error:
            list(values)
        assert not action.completed
        assert any('secondary close' in note for note in error.value.__notes__)
    finally:
        original.closing_fails = False
        values.close()
    assert not action.completed


def test_close_failure_is_not_successful_consumption(monkeypatch):
    class BrokenClose:
        closing_fails = True
        def __iter__(self):
            return iter([{'id': 0}])
        def close(self):
            if self.closing_fails:
                raise RuntimeError('close did not finish')
    original = BrokenClose()
    values, action = public_faulting_delivery(monkeypatch, original)
    next(values)
    try:
        with pytest.raises(RuntimeError, match='close did not finish'):
            values.close()
        assert not action.completed
    finally:
        original.closing_fails = False
        values.close()
    assert action.completed
