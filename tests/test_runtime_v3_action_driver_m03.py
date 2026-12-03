"""Action ownership survives failures and one poll shares one bounded budget."""
from collections import deque
from types import SimpleNamespace
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver import dataflow as driver
from demiflow.execution.action_driver.fit import FitDependencies
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext


def test_constructor_failure_closes_both_real_service_owners(tmp_path, monkeypatch):
    acquired, closed = [], []
    make = driver.make_driver_services

    def services(*args, **kwargs):
        result = make(*args, **kwargs)
        acquired.append(result)
        close_journal = result.journal_service.close
        close_store = result.store.close

        def journal(**options):
            close_journal(**options)
            closed.append('journal')
            raise OSError('journal-close-notification')

        def store():
            close_store()
            closed.append('store')

        monkeypatch.setattr(result.journal_service, 'close', journal)
        monkeypatch.setattr(result.store, 'close', store)
        return result

    def broken_constructor(*args, **kwargs):
        raise ValueError('construction-failed')

    monkeypatch.setattr(driver, 'make_driver_services', services)
    monkeypatch.setattr(driver, 'DataflowExecution', broken_constructor)
    with pytest.raises(ValueError, match='construction-failed') as caught:
        with RunContext.start(tmp_path / 'run'), local_execution():
            data.from_items([{'n': 1}]).take_all(max_rows=10, max_bytes=1024)
    assert closed == ['journal', 'store']
    assert acquired[0].journal_service.physically_stopped()
    assert acquired[0].store._writer_closed
    assert any('journal-close-notification' in note for note in caught.value.__notes__)


def test_prepare_failure_still_closes_independent_owners(tmp_path, monkeypatch):
    acquired, visited = [], []

    def fail(name):
        visited.append(name)
        raise OSError(name + '-failed')

    def prepare(execution):
        acquired.append(execution)
        execution._cancelled = True
        execution._drain_publication = lambda: fail('publication')
        execution._drain_storage_pause = lambda: fail('storage-pause')
        execution._fit = SimpleNamespace(
            drain_cancel=lambda deadline: fail('fit-drain'),
            release=lambda: visited.append('fit-release'))
        raise ValueError('prepare-failed')

    monkeypatch.setattr(driver.DataflowExecution, 'prepare', prepare)
    with pytest.raises(ValueError, match='prepare-failed') as caught:
        with RunContext.start(tmp_path / 'run'), local_execution():
            data.from_items([{'n': 1}]).take_all(max_rows=10, max_bytes=1024)
    assert visited == ['publication', 'storage-pause', 'fit-drain', 'fit-release']
    execution, = acquired
    assert execution.services.journal_service.physically_stopped()
    assert execution.services.store._writer_closed
    assert any('publication-failed' in note for note in caught.value.__notes__)
    assert any('storage-pause-failed' in note for note in caught.value.__notes__)
    assert any('fit-drain-failed' in note for note in caught.value.__notes__)


def test_control_poll_budget_is_global_and_rotates_between_workers():
    execution = object.__new__(driver.DataflowExecution)
    execution._bounds = SimpleNamespace(max_pending_events=3)
    execution._services = SimpleNamespace(journal_service=SimpleNamespace(poll_replies=lambda **kw: ()))
    execution._polled_events = deque()
    execution._control_residency = None
    execution._control_poll_rotation = 0
    execution._update_checkpoint_wait_clock = lambda: None
    execution._validate_event = lambda event: None
    seen = []
    execution._handle_event = lambda event: seen.append(event.allocation_id)

    def endpoint(allocation):
        def poll(*, max_events, deadline_ms):
            return tuple(SimpleNamespace(kind='data', allocation_id=allocation)
                         for _ in range(max_events))
        return SimpleNamespace(poll=poll, poll_received=poll)

    execution._endpoints = {key: endpoint(key) for key in ('one', 'two', 'three')}
    for key in execution._endpoints:
        processed, _ = execution._poll_control(time.monotonic() + 1, draining=True)
        assert processed == 3
        assert seen[-3:] == [key] * 3
    assert len(seen) == 9


def test_unknown_exit_retains_original_endpoints_and_control_service():
    execution = object.__new__(driver.DataflowExecution)
    endpoint = object()
    execution._endpoints = {'original-allocation': endpoint}
    execution._channels = None
    execution._action = SimpleNamespace(context=SimpleNamespace())
    # Closing a live owner must not even require accessing journal/store close.
    execution._services = SimpleNamespace()
    with pytest.raises(DataflowError) as caught:
        execution._close_owned_handles(physical_closed=False, deadline_ms=1)
    assert caught.value.code == 'UNKNOWN_EFFECT'
    assert execution._endpoints == {'original-allocation': endpoint}
    assert execution._action.context._published_gc_guard_failed


@pytest.mark.parametrize('operation', ['cancel', 'drain_cancel', 'release'])
def test_fit_cleanup_attempts_all_original_controls(operation):
    fit = object.__new__(FitDependencies)
    visited = []

    def stop(name):
        visited.append(name)
        raise OSError(name)

    fit.controls = {key: SimpleNamespace(cancel=lambda key=key: stop(key),
        release_active=lambda key=key: stop(key)) for key in ('first', 'second')}
    fit.results = dict.fromkeys(fit.controls)
    args = (time.monotonic() + 1,) if operation == 'drain_cancel' else ()
    with pytest.raises(OSError, match='first') as caught:
        getattr(fit, operation)(*args)
    assert visited == ['first', 'second']
    assert any('second' in note for note in caught.value.__notes__)


def test_cancelled_pump_still_advances_terminal_release_receipts():
    execution = object.__new__(driver.DataflowExecution)
    released = []
    execution._closed, execution._started, execution._cancelled = False, True, True
    execution._confirmed_rows = 5
    execution._terminal = SimpleNamespace(drain_releases=lambda: released.append('actual-release'))
    status = execution._pump_once(deadline_ms=1)
    assert status.state == 'cancelled'
    assert released == ['actual-release']


def test_publication_drain_waits_for_actual_exit_after_other_cleanup_errors():
    execution = object.__new__(driver.DataflowExecution)
    execution._publication_future = object()
    execution._current_work_endpoints = lambda: {}
    execution._completed_allocations = lambda workers: set()
    progress = []

    def release():
        progress.append('release')
        raise OSError('release-notification-failed')

    def control(*args, **kwargs):
        progress.append('control')
        raise RuntimeError('control-failed')

    def publication():
        progress.append('publication')
        if progress.count('publication') == 2:
            execution._publication_future = None

    execution._terminal = SimpleNamespace(drain_releases=release)
    execution._poll_control, execution._poll_publication = control, publication
    execution._renew_workers = lambda: None
    with pytest.raises(OSError, match='release-notification-failed') as caught:
        execution._drain_publication()
    assert execution._publication_future is None
    assert progress == ['release', 'control', 'publication'] * 2
    assert len(caught.value.__notes__) == 1
    assert 'control-failed' in caught.value.__notes__[0]


@pytest.mark.parametrize('changed', ['work_id', 'assignment_epoch', None])
def test_terminal_stop_authority_cannot_cross_reused_worker_work(changed):
    execution = object.__new__(driver.DataflowExecution)
    event = SimpleNamespace(allocation_id='allocation', boot_id='boot', attempt=2,
        fence='fence', plan_revision='revision', work_id='original-work', assignment_epoch=3)
    execution._terminal_stop_sources = {'allocation':
        ('boot', 2, 'fence', 'revision', 'original-work', 3, frozenset({'split'}))}
    if changed is not None:
        setattr(event, changed, 'other-work' if changed == 'work_id' else 4)
    assert execution._terminal_stop_authorized(event, 'split') == (changed is None)


def test_demand_proof_is_bounded_across_deep_shared_subgraphs():
    execution = object.__new__(driver.DataflowExecution)
    # A deep chain of diamonds used to recurse exponentially before proving
    # the only actual terminal-satisfied edge, or hit Python's stack bound.
    edges = []
    for n in range(1100):
        for side in ('left', 'right'):
            edges.extend((SimpleNamespace(edge_id=f'{n}-{side}-out', producer=str(n), consumer=f'{n}-{side}'),
                SimpleNamespace(edge_id=f'{n}-{side}-in', producer=f'{n}-{side}', consumer=str(n + 1))))
    edges.append(SimpleNamespace(edge_id='satisfied', producer='1100', consumer='terminal'))
    execution._graph = SimpleNamespace(edges=edges)
    execution._physical = SimpleNamespace(stages=(), exchanges=[
        SimpleNamespace(edge_id=edge.edge_id, consumer_partitions=('p',)) for edge in edges])
    checked = []

    def satisfied(edge_id, partitions):
        checked.append(edge_id)
        return edge_id == 'satisfied'

    execution._exchange = SimpleNamespace(consumers_satisfied=satisfied)
    assert execution._source_demand_satisfied('0')
    assert len(checked) == len(edges)
    assert not execution._source_demand_satisfied('terminal')


@pytest.mark.parametrize('failed_lane', ['retained', 'auxiliary'])
def test_close_retries_control_hold_after_physical_exit_without_restarting_cleanup(monkeypatch, failed_lane):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget

    execution = object.__new__(driver.DataflowExecution)
    execution._action = SimpleNamespace(action_id='original-action')
    execution._polled_events = deque()
    for field in _RETAINED_FIELDS:
        setattr(execution, field, {})
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18, optional_bytes=0)
    residency = DriverControlResidency(execution, budget)
    auxiliary = [residency.acquire(size, lane='control') for size in (128, 256)]
    residency._auxiliary.update((id(hold), hold) for hold in auxiliary)
    failed = residency._retained if failed_lane == 'retained' else auxiliary[0]
    attempts, release = [], budget.release

    def fail_original_hold_once(hold):
        attempts.append(hold)
        if hold is failed and attempts.count(failed) == 1:
            raise OSError('control-release-incomplete')
        release(hold)

    monkeypatch.setattr(budget, 'release', fail_original_hold_once)
    execution._control_physically_closed = execution._control_observations_delivered = True
    execution._control_residency = residency
    execution._services = SimpleNamespace(journal_service=SimpleNamespace(_control_ingress=residency))
    before = budget.usage()['control']
    assert before > 0
    with pytest.raises(OSError, match='control-release-incomplete'):
        execution.close()
    assert execution._control_residency is residency
    assert execution._services.journal_service._control_ingress is residency
    assert budget.usage()['control'] == failed.size
    assert not failed.released
    assert all(hold.released for hold in (*auxiliary, residency._retained) if hold is not failed)
    execution.close()
    assert attempts.count(failed) == 2
    assert budget.usage()['control'] == 0 and residency._retained.released
    assert execution._control_residency is None
    assert execution._services.journal_service._control_ingress is None
    count = len(attempts)
    execution.close()
    assert len(attempts) == count


def test_business_error_keeps_nested_cleanup_failures():
    business = ValueError('business')
    cleanup = OSError('first-owner')
    driver._retain_cleanup_error(cleanup, RuntimeError('second-owner'))
    driver._retain_cleanup_error(business, cleanup)
    assert any('first-owner' in note for note in business.__notes__)
    assert any('second-owner' in note for note in business.__notes__)
