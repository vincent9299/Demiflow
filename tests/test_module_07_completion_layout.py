"""Second-round decisions: original run account, proven peaks, actual ownership."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.control_memory import FAILURE_REPLY_BYTES, SMALL_REPLY_BYTES
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler import driver_control as control
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
from test_module_07_contract_requirements import publication_graph
from test_runtime_v3_e import make_physical

MIB = 1 << 20


def test_recovery_and_publication_share_one_pure_base_formula(monkeypatch):
    graph, stages, bounds = publication_graph()
    def forbidden(*args, **kwargs):
        pytest.fail('Passive base projection created a live account')
    monkeypatch.setattr(control, 'ControlBudget', forbidden)
    assert control.control_base_capacity(bounds) == MIB
    assert control.control_base_capacity(bounds, operation_bytes=2*MIB) == 3*MIB
    reservation = PublicationReservation(graph, stages, bounds,
        declared=11*MIB, checkpoint_workspace_bytes=2*MIB)
    assert reservation.base == control.control_base_capacity(bounds, operation_bytes=reservation.operation_bytes)
    assert reservation.reserved((), publishing=True) == 11*MIB
    assert control.control_base_capacity(replace(bounds, max_control_bytes=32*MIB)) == 8*MIB


@pytest.mark.parametrize('operation', [-1, True, 2**63])
def test_base_rejects_invalid_operation_bytes_before_account_creation(operation):
    with pytest.raises(ValueError):
        control.control_base_capacity(make_physical().bounds, operation_bytes=operation)


def test_base_never_grants_bytes_beyond_original_run_residency():
    bounds = make_physical().bounds
    assert control.control_base_capacity(bounds) == 128
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        control.control_base_capacity(bounds, operation_bytes=1024)


def test_completion_peak_fits_original_32mib_without_a_fractional_lane_cap():
    args = dict(capacity_bytes=32*MIB, raw_window_bytes=65540, operation_bytes=2*MIB,
                completion_peak_bytes=18*MIB, control_retained_bytes=4*MIB)
    layout = control.control_budget_layout(**args)
    budget = control.prepare_control_budget(None, **args)
    assert layout['completion_bytes'] == 18*MIB+2*SMALL_REPLY_BYTES
    assert budget.capacities['control'] >= 4*MIB
    assert budget.capacities['operation'] == 2*MIB
    assert sum(budget.capacities.values()) == 32*MIB
    assert budget.capacities['ingress'] > 4096 + 3*65540 + 2*SMALL_REPLY_BYTES
    assert budget.capacities['optional'] == control.OPTIONAL_TAIL_BYTES
    assert budget.capacities == ControlBudget(**layout).capacities
    completion = budget.acquire(('completion', 'same-work'), 18*MIB, lane='completion')
    assert completion is budget.acquire(('completion', 'same-work'), 18*MIB, lane='completion')
    failure = budget.acquire(('failure', 'stop'), SMALL_REPLY_BYTES, lane='failure')
    diagnostic = budget.acquire(('diagnostic', 'tail'), 1024, lane='optional')
    assert failure is not None and diagnostic is not None
    reply = budget.acquire(('completion', 'final-replies'), 2*SMALL_REPLY_BYTES, lane='completion')
    assert reply is not None
    assert budget.acquire(('completion', 'next'), 1, lane='completion') is None
    reply.release()
    assert not completion.released
    failure.release()
    completion.release()
    assert control.prepare_control_budget(budget, **args) is budget
    assert not diagnostic.released and budget.usage()['optional'] == 1024
    diagnostic.release()


def test_two_concurrent_completions_charge_the_proven_sum_and_keep_stop_room():
    args = dict(capacity_bytes=32*MIB, raw_window_bytes=65540,
                completion_peak_bytes=7*MIB, control_retained_bytes=2*MIB)
    budget = control.prepare_control_budget(None, **args)
    first = budget.acquire(('work', 'a'), 3*MIB, lane='completion')
    second = budget.acquire(('work', 'b'), 4*MIB, lane='completion')
    assert first is not None and second is not None
    reply = budget.acquire(('reply',), 2*SMALL_REPLY_BYTES, lane='completion')
    assert reply is not None
    assert budget.acquire(('work', 'c'), 1, lane='completion') is None
    reply.release()
    assert budget.usage()['completion'] == 7*MIB
    stop = budget.acquire(('stop',), SMALL_REPLY_BYTES, lane='failure')
    assert stop is not None
    usage = budget.usage()
    assert control.prepare_control_budget(budget, **args) is budget
    assert budget.usage() == usage and not first.released and not second.released
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        control.prepare_control_budget(budget, **dict(args, capacity_bytes=args['capacity_bytes'] + 1))
    # Decoding/handler transfer retains the original hold, never refunds on send.
    assert budget.transfer(first, lane='completion', size=3*MIB)
    assert budget.acquire(('work', 'a'), 3*MIB, lane='completion') is first
    second.release()
    assert not first.released and budget.usage()['completion'] == 3*MIB
    first.release()
    stop.release()
    assert control.prepare_control_budget(budget, **args) is budget


def test_every_original_minimum_fits_exactly_and_one_byte_less_refuses(monkeypatch):
    raw, operation, peak, retained = 65540, 2*MIB, 6*MIB, 3*MIB
    ingress = 4096 + 3*raw + 2*SMALL_REPLY_BYTES
    minimum = retained + peak + 3*SMALL_REPLY_BYTES + ingress + control.OPTIONAL_TAIL_BYTES + operation
    args = dict(capacity_bytes=minimum, raw_window_bytes=raw, operation_bytes=operation,
                completion_peak_bytes=peak, control_retained_bytes=retained)
    layout = control.control_budget_layout(**args)
    budget = control.prepare_control_budget(None, **args)
    assert budget.capacities == dict(control=retained, completion=peak+2*SMALL_REPLY_BYTES, failure=SMALL_REPLY_BYTES,
                                   ingress=ingress, optional=control.OPTIONAL_TAIL_BYTES, operation=operation)
    def forbidden(*args, **kwargs):
        pytest.fail('Impossible layout created an account before rejecting')
    monkeypatch.setattr(control, 'ControlBudget', forbidden)
    for call in (control.control_budget_layout, lambda **args: control.prepare_control_budget(None, **args)):
        with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
            call(**{**args, 'capacity_bytes': minimum-1})
    assert layout['capacity_bytes'] == minimum


@pytest.mark.parametrize('capacity', [8*MIB, 64*MIB])
def test_spare_supports_receive_decode_without_reducing_mandatory_floors(capacity):
    raw, peak, retained, operation = 0, 2*MIB, MIB, MIB
    ingress = 4096 + 2*SMALL_REPLY_BYTES
    minimum = retained + peak + 3*SMALL_REPLY_BYTES + ingress + control.OPTIONAL_TAIL_BYTES + operation
    remainder = capacity - minimum
    layout = control.control_budget_layout(capacity_bytes=capacity, raw_window_bytes=raw,
        operation_bytes=operation, completion_peak_bytes=peak, control_retained_bytes=retained)
    budget = ControlBudget(**layout)
    extra_failure = min(FAILURE_REPLY_BYTES-SMALL_REPLY_BYTES, remainder//4)
    assert budget.capacities['failure'] == SMALL_REPLY_BYTES+extra_failure
    assert budget.capacities['control'] == retained+remainder-extra_failure-remainder//2
    assert budget.capacities['completion'] == peak+2*SMALL_REPLY_BYTES and budget.capacities['ingress'] == ingress+remainder//2


@pytest.mark.parametrize('name', ['completion_peak_bytes', 'control_retained_bytes'])
@pytest.mark.parametrize('value', [-1, True, 2**63])
def test_peaks_are_finite_nonboolean_int63(name, value):
    args = dict(capacity_bytes=32*MIB, raw_window_bytes=0, **{name: value})
    for call in (control.control_budget_layout, lambda **args: control.prepare_control_budget(None, **args)):
        with pytest.raises(ValueError): call(**args)


def test_bind_run_passes_both_proofs_to_the_original_public_owner():
    received = []
    account = object()
    run = NS(bind_driver_control_budget=lambda **kwargs: (received.append(kwargs), account)[1])
    args = dict(capacity_bytes=32*MIB, raw_window_bytes=65540, operation_bytes=MIB,
                completion_peak_bytes=9*MIB, control_retained_bytes=4*MIB)
    assert control.bind_run_control(run, **args) is account
    assert received == [args]


def test_real_recovery_and_business_rebind_keep_the_original_account_and_unknown_hold(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.run_context import RunContext
    directory = tmp_path / 'run'
    actual_prepare = control.prepare_control_budget
    bindings = []
    def observe_prepare(existing, **kwargs):
        # Observe the 07-owned constructor without replacing the real recovery,
        # file ledger, resource census or 01 lifecycle owner.
        account = actual_prepare(existing, **kwargs)
        bindings.append((existing, account, kwargs, (directory / '.dataflow-store').exists()))
        return account
    monkeypatch.setattr(control, 'prepare_control_budget', observe_prepare)
    with RunContext.start(directory) as run:
        original = bindings[0][1]
        assert bindings[0][0] is None and bindings[0][2]['raw_window_bytes'] == 0
        assert bindings[0][2]['operation_bytes'] == 0 and not bindings[0][3]
        assert not any(original.usage().values())  # Actual recovery returned its borrowed bytes.
        args = dict(capacity_bytes=32*MIB, raw_window_bytes=65540,
                    completion_peak_bytes=18*MIB, control_retained_bytes=4*MIB)
        assert control.bind_run_control(run, **args) is original
        assert original.capacities['completion'] == 18*MIB+2*SMALL_REPLY_BYTES
        held = original.acquire(('completion', 'unknown-work'), 18*MIB, lane='completion')
        assert held is not None
        capacities = original.capacities
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            control.bind_run_control(run, **{**args, 'completion_peak_bytes': 19*MIB})
        assert original.capacities is capacities and not held.released
        held.release()
        assert control.bind_run_control(run, **args) is original
        assert all(account is original for _, account, _, _ in bindings)


def test_real_stopped_maintenance_uses_the_same_zero_operation_formula_without_a_store(tmp_path, monkeypatch):
    import time
    from demiflow.execution.pipeline.run_context import RunContext, clean_stopped_execution
    from demiflow.execution.journal.run_journal import RunJournal
    directory = tmp_path / 'run'
    bindings = []
    actual_prepare = control.prepare_control_budget
    def observe_prepare(existing, **kwargs):
        account = actual_prepare(existing, **kwargs)
        bindings.append((account, kwargs))
        return account
    monkeypatch.setattr(control, 'prepare_control_budget', observe_prepare)
    with RunContext.start(directory) as run:
        pass
    journal = RunJournal(directory, attempt=run.attempt)
    state = journal.execution_status()
    assert state['status'] == 'succeeded' and not run.active
    def confirmed(snapshot):
        return snapshot['status'] == 'succeeded' and snapshot['attempt'] == run.attempt and not run.active
    result = clean_stopped_execution(journal, expected_attempt=run.attempt,
        expected_revision=state['revision'], confirm_stopped=confirmed, deadline=time.monotonic()+10)
    assert result['native_work'] and journal.execution_status() == state
    assert len(bindings) == 2 and bindings[0][1] == bindings[1][1]
    assert bindings[1][1]['operation_bytes'] == bindings[1][1]['raw_window_bytes'] == 0
    assert all(not any(account.usage().values()) for account, _ in bindings)
    assert not (directory / '.dataflow-store').exists()
