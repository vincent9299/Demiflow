"""Consumption notifications follow successful delivery and explicit close."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from contextlib import contextmanager
from pathlib import Path

import pytest

import demiflow
from demiflow import data
from demiflow.execution.pipeline import checked
from demiflow.execution.pipeline.run_context import RunContext


@pytest.mark.parametrize('kind,early,expected', [
    ('take', False, 2), ('iter_rows', False, 7), ('iter_rows', True, 1),
    ('iter_batches', False, 7), ('iter_batches', True, 2),
])
def test_real_delivery_marks_checked_action_complete(tmp_path, monkeypatch, kind, early, expected):
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    notifications = []
    actions = []
    original = checked.action
    consumed = checked.CheckedAction.consumed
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
    monkeypatch.setattr(checked.CheckedAction, 'consumed', record)
    with RunContext.start(tmp_path/'run') as run, _local_execution(worker_mode='thread'):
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


def test_failed_delivery_retains_primary_error_and_never_marks_complete():
    from demiflow.execution.executors.dataset_runtime import _checked_delivery

    class Broken:
        def __iter__(self):
            return self
        def __next__(self):
            raise ValueError('primary delivery')
        def close(self):
            raise RuntimeError('secondary close')
    action = checked.CheckedAction(None, 'action', None, None)
    with pytest.raises(ValueError, match='primary delivery') as error:
        list(_checked_delivery(Broken(), action, batches=False))
    assert not action.completed
    assert any('secondary close' in note for note in error.value.__notes__)


def test_close_failure_is_not_successful_consumption():
    from demiflow.execution.executors.dataset_runtime import _checked_delivery

    class BrokenClose:
        def __iter__(self):
            return iter([{'id': 0}])
        def close(self):
            raise RuntimeError('close did not finish')
    action = checked.CheckedAction(None, 'action', None, None)
    values = _checked_delivery(BrokenClose(), action, batches=False)
    next(values)
    with pytest.raises(RuntimeError, match='close did not finish'):
        values.close()
    assert not action.completed
