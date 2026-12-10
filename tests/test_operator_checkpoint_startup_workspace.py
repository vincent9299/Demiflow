"""Independent action startup waits only on the original bounded workspace."""
from concurrent.futures import ThreadPoolExecutor
from itertools import count
from threading import Event
from types import SimpleNamespace
import time

import pytest

from demiflow.execution.action_driver.operator_execution import _startup_workspace
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.control_budget import ControlBudget


def original_room(check_stop=lambda: None):
    budget = ControlBudget(capacity_bytes=4096, completion_bytes=1024, operation_bytes=1024)
    serial = count()
    residency = SimpleNamespace(budget=budget,
        acquire=lambda size, *, lane: budget.acquire(('waiting-action', next(serial)), size, lane=lane))
    return SimpleNamespace(_control_residency=residency, _check_stop=check_stop), budget


def test_startup_waits_for_actual_release_without_borrowing_other_lanes(monkeypatch):
    execution, budget = original_room()
    first = budget.acquire(('original-action',), 1024, lane='operation')
    waiting = Event()
    wait = budget.wait_for_workspace
    def observed(lane, *, timeout):
        assert lane == 'operation' and 0 < timeout <= .05
        waiting.set()
        return wait(lane, timeout=timeout)
    monkeypatch.setattr(budget, 'wait_for_workspace', observed)
    with ThreadPoolExecutor(max_workers=1) as worker:
        future = worker.submit(_startup_workspace, execution, 1024, deadline=time.monotonic()+2)
        try:
            assert waiting.wait(1)
            assert not future.done() and not first.released
            assert budget._used == {'control': 0, 'completion': 0, 'optional': 0, 'operation': 1024}
        finally:
            first.release()
        second = future.result(timeout=1)
        assert second is not first and second._budget is budget
        second.release()
    assert not any(budget._used.values())


@pytest.mark.parametrize('stop', ['deadline', 'cancel'])
def test_startup_wait_keeps_original_owner_until_deadline_or_cancel(monkeypatch, stop):
    cancelled = Event()
    failure = RuntimeError('original action cancelled')
    def check_stop():
        if cancelled.is_set():
            raise failure
    execution, budget = original_room(check_stop)
    first = budget.acquire(('original-action',), 1024, lane='operation')
    wait = budget.wait_for_workspace
    def observed(lane, *, timeout):
        if stop == 'cancel':
            cancelled.set()
        return wait(lane, timeout=timeout)
    monkeypatch.setattr(budget, 'wait_for_workspace', observed)
    try:
        with pytest.raises(DataflowError if stop == 'deadline' else RuntimeError) as caught:
            _startup_workspace(execution, 1024, deadline=time.monotonic()+.03)
        if stop == 'deadline':
            assert caught.value.code == 'DEADLINE_EXCEEDED'
        else:
            assert caught.value is failure
        assert not first.released and budget._used['operation'] == 1024
        assert len(budget._holds) == 1
    finally:
        first.release()
