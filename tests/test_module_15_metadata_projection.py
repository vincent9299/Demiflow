"""Passive metadata cannot call SDK observers or wait for optional export."""
import asyncio
from threading import Event
import time
from types import SimpleNamespace as Value

import pytest

from demiflow.execution.journal import run_telemetry
from demiflow.execution.journal.diagnostic_buffer import SAMPLE
from demiflow.execution.journal.driver_diagnostics import DriverDiagnostics
from demiflow.execution.scheduler.control_budget import ControlBudget


def inputs(*, failure=None, completion='complete', observer=True):
    retired = []
    def forbidden(_):
        pytest.fail('Journal invoked the SDK observer')
    request = Value(observe=forbidden if observer else None, source=object(),
        action=Value(action_id='action-1', context=Value(ref=object())))
    execution = Value(_graph=Value(dag_id='dag'), _physical=Value(plan_id='plan'),
        _failure=failure, _state='succeeded' if failure is None else 'cancelled',
        _terminal_result=Value(completion=completion), _confirmed_rows=3,
        retire_control_observations=lambda: retired.append(True))
    execution.execution_metadata=lambda:dict(action_id='action-1',dag_id='dag',plan_id='plan',
        state=execution._state,status=('cancelled' if isinstance(failure,asyncio.CancelledError) else 'failed')
            if failure is not None else 'closed_early' if completion=='terminal_satisfied' else 'complete',
        confirmed_rows=3,completion=completion,failure_type=None if failure is None else
            type(failure).__module__+'.'+type(failure).__qualname__,diagnostics_availability='disabled')
    execution.flush_observations=lambda:None
    return request, execution, retired


@pytest.mark.parametrize(('failure', 'completion', 'status'), [
    (None, 'complete', 'complete'), (None, 'terminal_satisfied', 'closed_early'),
    (ValueError('original failure'), 'complete', 'failed'),
    (asyncio.CancelledError(), 'complete', 'cancelled')])
def test_original_completion_projects_without_sdk_callback(failure, completion, status):
    request, execution, retired = inputs(failure=failure, completion=completion)
    projection = run_telemetry.record_execution_metadata(request, execution)
    assert type(projection) is dict
    assert set(projection) == {'source_name', 'stages', 'rows_output', 'diagnostics', 'run_ref'}
    assert projection['stages'] == () and projection['rows_output'] == 3
    assert projection['run_ref'] is request.action.context.ref
    assert projection['diagnostics']['status'] == status
    assert projection['diagnostics']['action_id'] == 'action-1'
    if failure is not None:
        assert projection['diagnostics']['failure_type'] == type(failure).__module__ + '.' + type(failure).__qualname__
    assert retired == [True]


def test_initial_projection_does_not_mark_final_delivery_and_disabled_final_still_retires():
    request, execution, retired = inputs()
    assert run_telemetry.record_execution_metadata(request, execution, initialize=True)
    assert retired == []
    request.observe = None
    assert run_telemetry.record_execution_metadata(request, execution, force=True) is None
    assert retired == [True]


def test_projection_failure_preserves_original_retirement(monkeypatch):
    request, execution, retired = inputs()
    failure = LookupError('projection unavailable')
    def broken(*args):
        raise failure
    monkeypatch.setattr(run_telemetry, '_record_execution_metadata', broken)
    with pytest.raises(LookupError) as caught:
        run_telemetry.record_execution_metadata(request, execution)
    assert caught.value is failure and retired == [True]


def test_force_cannot_wait_for_or_refund_blocked_original_exporter(tmp_path, monkeypatch):
    entered, release = Event(), Event()
    write = run_telemetry.Telemetry.write
    def blocked(store, sample):
        entered.set()
        assert release.wait(5)
        return write(store, sample)
    monkeypatch.setattr(run_telemetry.Telemetry, 'write', blocked)
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=1 << 18,
                           optional_bytes=65536)
    hold = budget.acquire(('diagnostic', 'action-1'), 65536, lane='optional')
    telemetry = run_telemetry.Telemetry(tmp_path, 1, sample_buffer_bytes=65536,
        action_id='action-1', occurrences=('node',), probabilities=(('callback_timing', 1.),))
    owner = DriverDiagnostics(telemetry, hold)
    request, execution, retired = inputs()
    execution.flush_observations = owner.request_flush
    try:
        assert telemetry.submit_samples(action_id='action-1', allocation_id='allocation',
            boot_id='boot', work_id='work', assignment_epoch=1,
            samples=SAMPLE.pack(0, 1, 10, 1, 0, 1))
        projection = run_telemetry.record_execution_metadata(request, execution, force=True)
        assert projection['rows_output'] == 3 and entered.wait(3)
        began = time.monotonic()
        assert run_telemetry.record_execution_metadata(request, execution, force=True) == projection
        assert time.monotonic() - began < .1
        assert retired == [True, True] and budget.usage()['optional'] == 65536
        owner.close()
        assert not owner.reap() and not hold.released
        assert not (tmp_path / 'run.sqlite').exists()
    finally:
        release.set()
        owner.close()
        telemetry._exporter.thread.join(4)
    assert owner.reap() and not any(budget.usage().values())
