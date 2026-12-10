"""M01 implementation evidence, NOT real provider integration evidence.

Frozen basis: CONTRACT-DECISIONS-FOLLOWUP-20261204 #recovery-accounts,
#completion-budget and #direct-fixes; COMMON.md independent-delivery rule.
Only the public 08 recovery boundary is replaced. The real M01 entry, claim,
maintenance, lifecycle and public ports run against actual 07/14/15 objects.
The 8 KiB operation below is a test operation, NOT an asserted 08 census bound.
No replacement is installed in production or in the real integration tests.
"""
from contextlib import ExitStack
from pathlib import Path
import gc
import time
import weakref

import demiflow
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline import run_context
from demiflow.execution.pipeline.run_context import RunContext
from test_module_01_run_context import private_resources


class RecoveryContract:
    """One original finite operation, including an unknown pending result.

    Re-entry must use the same callbacks/journal and its current available
    bytes. An unknown result retains its real FD and control hold. A scripted
    successful retry confirms that SAME test operation before releasing it.
    """
    operation_bytes = 8192

    def __init__(self):
        self.steps, self.calls = [], []
        self.pending = None
        self.starts = 0
        self.observe = lambda: None

    def recover(self, journal, configuration, fence, *, preserve_jobs=False,
                deadline, file_slots, control_memory, max_bytes):
        assert time.monotonic() < deadline
        assert type(max_bytes) is int and 0 < max_bytes < 2**63
        assert journal.recovery_identity() == configuration
        with journal.execution_guard(fence):
            pass  # The real original journal must already recognize this claim.
        call = dict(journal=journal, fence=fence, preserve_jobs=preserve_jobs,
            deadline=deadline, file_slots=file_slots, control_memory=control_memory,
            max_bytes=max_bytes)
        if self.pending is not None:
            prior = self.calls[-1]
            assert journal is prior['journal']
            assert file_slots == prior['file_slots']
            assert control_memory == prior['control_memory']
            assert max_bytes == self.calls[0]['max_bytes'] - self.operation_bytes
        else:
            assert max_bytes >= self.operation_bytes
            hold = control_memory(self.operation_bytes)
            assert hold is not None
            pending = ExitStack()
            pending.callback(hold.release)
            pending.enter_context(file_slots(1))
            self.pending = pending
            self.starts += 1
        self.calls.append(call)
        self.observe()
        step = self.steps.pop(0) if self.steps else 'complete'
        if step == 'timeout':
            raise TimeoutError('test original probe reply is unknown')
        if step == 'cancel':
            raise RecoveryContractError('test original recovery cancelled')
        if step == 'early-return':
            return  # Deliberately invalid provider completion; M01 must fence it.
        self.pending.close()
        self.pending = None
        if step == 'error':
            raise OSError('test original probe failed after closing its readers')
        assert step == 'complete'


@pytest.fixture
def recovery_contract(monkeypatch):
    from demiflow.execution.hosts import execution_recovery
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])
    provider = RecoveryContract()
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', provider.recover)
    yield provider
    assert provider.pending is None, 'test must finish its original pending operation'
    assert not run_context._RECOVERY_ACCOUNTS


def test_original_one_mib_run_table_with_frozen_recovery_contract(tmp_path, recovery_contract):
    """M08-C20/K6 + M07-D08-1: keep the complete old input and assertions."""
    from test_execution_run_context import (
        test_larger_action_budget_cannot_expand_original_run_byte_table as exercise,
    )
    exercise(tmp_path)
    assert len(recovery_contract.calls) == recovery_contract.starts == 1
    assert 0 < recovery_contract.calls[0]['max_bytes'] < 1024**2
    assert not (tmp_path / 'run/.dataflow-store').exists()


@pytest.mark.parametrize('fault', ['timeout', 'cancel', 'early-return'])
@pytest.mark.parametrize('retry_entry', ['resume', 'maintenance'])
def test_unknown_result_keeps_original_holds_and_fences_business(
        tmp_path, recovery_contract, fault, retry_entry):
    """M08-C20/K6: error/unknown/early reply cannot open the business gate."""
    recovery_contract.steps = [fault, 'timeout', 'complete']
    run = RunContext.start(tmp_path / 'run', limits={'max_control_bytes': 1024**2})
    def observe():
        assert not run.active and not run._execution_control_ready
        with pytest.raises(RecoveryContractError):
            run.bind_driver_control_budget(capacity_bytes=32 << 20, raw_window_bytes=0)
    recovery_contract.observe = observe
    expected = {'timeout': TimeoutError, 'cancel': RecoveryContractError, 'early-return': DataflowError}[fault]
    with pytest.raises(expected):
        run.__enter__()
    account = weakref.ref(run._recovery_account)
    reference = run.ref
    recovery_contract.observe = lambda: None
    del run
    gc.collect()
    assert account() is not None and account().pending()
    assert recovery_contract.pending is not None
    retry = RunContext.resume(reference)
    try:
        with pytest.raises(TimeoutError):
            retry.__enter__()
        assert retry._driver_control_budget is account().budget
        assert not retry.active and not retry._execution_control_ready
        assert recovery_contract.starts == 1
    finally:
        if retry_entry == 'resume':
            with RunContext.resume(reference) as resumed:
                assert resumed._driver_control_budget is account().budget
                resumed.assert_execution_control_ready()
        else:
            journal = RunJournal(reference.directory)
            state = journal.execution_status()
            deadline = time.monotonic() + 10
            result = run_context.clean_stopped_execution(journal,
                expected_attempt=state['attempt'], expected_revision=state['revision'],
                confirm_stopped=lambda proof: True, deadline=deadline)
            assert result['native_work']
            assert recovery_contract.calls[-1]['deadline'] <= deadline
    assert recovery_contract.starts == 1 and recovery_contract.pending is None
    assert len({call['fence'] for call in recovery_contract.calls}) == 3
    assert not (Path(reference.directory) / '.dataflow-store').exists()


def test_known_recovery_error_does_not_leave_ghost_credit_or_open_run(tmp_path, recovery_contract):
    """M08-C20/K6: known failure propagates; actually closed borrows retire."""
    recovery_contract.steps = ['error', 'complete']
    run = RunContext.start(tmp_path / 'run', limits={'max_control_bytes': 1024**2})
    with pytest.raises(OSError, match='after closing'):
        run.__enter__()
    assert not run.active and run._lease is None
    assert not run._recovery_account.pending() and not run_context._RECOVERY_ACCOUNTS
    with RunContext.resume(run.ref) as resumed:
        resumed.assert_execution_control_ready()
    assert recovery_contract.starts == 2


def test_stopped_maintenance_keeps_original_deadline_and_same_account(tmp_path, recovery_contract):
    """M08-C20/K6: maintenance is a claim/cleanup, never new business admission."""
    with pytest.raises(RuntimeError, match='stop'):
        with RunContext.start(tmp_path / 'run', limits={'max_control_bytes': 1024**2}) as run:
            raise RuntimeError('stop')
    journal = RunJournal(run.directory)
    state = journal.execution_status()
    deadline = time.monotonic() + 10
    run_context.clean_stopped_execution(journal, expected_attempt=state['attempt'],
        expected_revision=state['revision'], confirm_stopped=lambda proof: True, deadline=deadline)
    call = recovery_contract.calls[-1]
    assert call['preserve_jobs'] is False and call['deadline'] <= deadline
    assert not run.active and run._lease is None


def test_expired_maintenance_never_invokes_recovery_provider(tmp_path, recovery_contract):
    """M08-C20/K6: an expired deadline cannot be renewed by the caller."""
    from demiflow.errors import ExecutionConflict
    with pytest.raises(RuntimeError, match='stop'):
        with RunContext.start(tmp_path / 'run') as run:
            raise RuntimeError('stop')
    journal = RunJournal(run.directory)
    state = journal.execution_status()
    calls = len(recovery_contract.calls)
    with pytest.raises(ExecutionConflict, match='deadline expired'):
        run_context.clean_stopped_execution(journal, expected_attempt=state['attempt'],
            expected_revision=state['revision'], confirm_stopped=lambda proof: True,
            deadline=time.monotonic() - 1)
    assert len(recovery_contract.calls) == calls
    assert journal.execution_status() == state


def test_completion_peaks_use_original_account_and_cancel_closes_binding(tmp_path, recovery_contract):
    """M03-X-completion-admission-bound: real 07 lanes, same 32 MiB C."""
    from demiflow.execution.scheduler.driver_control import control_budget_layout
    options = dict(capacity_bytes=32 << 20, raw_window_bytes=4096,
        operation_bytes=4096, completion_peak_bytes=12 << 20, control_retained_bytes=8 << 20)
    with pytest.raises(RecoveryContractError, match='cancellation'):
        with RunContext.start(tmp_path / 'run') as run:
            original = run._driver_control_budget
            budget = run.bind_driver_control_budget(**options)
            assert budget is original
            assert budget.capacities['completion'] == control_budget_layout(**options)['completion_bytes']
            assert budget.capacities['control'] >= options['control_retained_bytes']
            hold = budget.acquire(('original-completion',), 1, lane='completion')
            try:
                assert run.bind_driver_control_budget(**options) is original
                with pytest.raises(DataflowError):
                    run.bind_driver_control_budget(**{**options, 'operation_bytes': 8192})
                assert not hold.released and run._driver_control_budget is original
            finally:
                hold.release()
            assert run.bind_driver_control_budget(**options) is original
            with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
                run.bind_driver_control_budget(**{**options, 'control_retained_bytes': 32 << 20})
            assert run._driver_control_budget is original
            RunContext.cancel(run.ref)
            run.bind_driver_control_budget(**options)


def test_verifier_forwards_frozen_optional_contract_and_original_error(tmp_path):
    """M13-DEPENDENCY-BOUNDED-RECOVERY-5: no signature/identity/default loss."""
    class ProofContract:
        def __init__(self):
            self.calls = []
            self.error = None

        def verify(self, path, size, sha256, *, bounds=None, retained=0, deadline=None):
            self.calls.append((path, size, sha256, bounds, retained, deadline))
            if self.error is not None:
                raise self.error

    proof = ProofContract()
    verifier = run_context._ArtifactVerifier(proof)
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    path, digest = tmp_path / 'artifact', 'a' * 64
    assert verifier.verify(path, 17, digest) is None
    assert proof.calls[-1] == (path, 17, digest, None, 0, None)
    failure = TimeoutError('original verifier deadline')
    proof.error = failure
    deadline = time.monotonic() + 2
    with pytest.raises(TimeoutError) as error:
        verifier.verify(path, 17, digest, bounds=bounds, retained=29, deadline=deadline)
    assert error.value is failure
    assert proof.calls[-1] == (path, 17, digest, bounds, 29, deadline)
    proof.error = None
    assert verifier.verify(path, 17, digest, bounds=bounds, retained=29, deadline=deadline) is None
    assert not path.exists()
