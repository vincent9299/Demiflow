"""Public lazy consumption ends inside its original run and execution context."""
import gc
import weakref

import pytest

from demiflow import data
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.pipeline import checked
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext, bind_iteration, current_run


@pytest.mark.parametrize('batches,expected', [(False, 1), (True, 2)])
def test_run_exit_closes_real_partial_consumer_before_unbinding(tmp_path, monkeypatch, batches, expected):
    notifications = []
    unbound = []
    original = checked._Consumption.consumed
    original_unbind = RunContext._unbind_execution_executor

    def unbind(context):
        assert not context._bound_iterators
        unbound.append(context)
        return original_unbind(context)

    def consumed(action, *, rows=None):
        assert current_run() is run
        assert run not in unbound
        notifications.append(rows)
        return original(action, rows=rows)

    monkeypatch.setattr(checked._Consumption, 'consumed', consumed)
    monkeypatch.setattr(RunContext, '_unbind_execution_executor', unbind)
    with RunContext.start(tmp_path / 'run') as run, local_execution(worker_mode='thread'):
        dataset = data.range(7)
        iterator = (dataset.iter_batches(batch_size=2, batch_format='pyarrow')
                    if batches else dataset.iter_rows())
        assert len(run._bound_iterators) == 1 and run.position == 0
        next(iterator)
        assert run.position == 1
    assert notifications == [expected]
    assert not run._bound_iterators and current_run() is None
    with pytest.raises(StopIteration):
        next(iterator)
    assert run.journal.execution_status()['status'] == 'succeeded'


def test_unstarted_public_iterator_cannot_start_after_run_exit(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        iterator = data.range(7).iter_rows()
        assert run.position == 0
    assert run.position == 0 and not run._bound_iterators
    with pytest.raises(StopIteration):
        next(iterator)


def test_registration_is_weak_and_bounded_without_starting_actions(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        iterator = bind_iteration(iter(()))
        reference = weakref.ref(iterator)
        del iterator
        gc.collect()
        assert reference() is None and not run._bound_iterators
        held = [bind_iteration(iter(())) for _ in range(1024)]
        with pytest.raises(RecoveryContractError, match='bounded metadata'):
            bind_iteration(iter(()))
        assert len(run._bound_iterators) == 1024 and run.position == 0
    assert not run._bound_iterators
    assert all(iterator._closed for iterator in held)


class FailedIterator:
    def __iter__(self):
        return self

    def __next__(self):
        raise ValueError('original pull failure')

    def close(self):
        raise RuntimeError('original cleanup failure')


def test_pull_failure_remains_primary_when_close_also_fails(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        iterator = bind_iteration(FailedIterator())
        with pytest.raises(ValueError, match='original pull failure') as failure:
            next(iterator)
        assert any('original cleanup failure' in note for note in failure.value.__notes__)
        assert not run._bound_iterators


def test_run_failure_remains_primary_when_registered_iterator_close_fails(tmp_path):
    with pytest.raises(ValueError, match='original run failure') as failure:
        with RunContext.start(tmp_path / 'run') as run:
            iterator = bind_iteration(FailedIterator())
            raise ValueError('original run failure')
    assert any('original cleanup failure' in note for note in failure.value.__notes__)
    assert iterator._closed and not run._bound_iterators and current_run() is None
    assert run.journal.execution_status()['status'] == 'failed'
