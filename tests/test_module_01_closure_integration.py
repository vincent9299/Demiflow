"""Same closure expectations with actual 07/08/14/15, without recovery doubles.

Entry/account checks and complete public SDK checks are reported separately.
Provider versions and individual file hashes are fixed in the delivery record;
no upstream failure is skipped or converted into an expected success.
"""
from contextlib import nullcontext

import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig
import test_module_01_closure_contracts as cases
from test_module_01_run_context import private_resources


@pytest.mark.parametrize('entry', ['explicit-default', 'explicit-value', 'implicit'])
def test_real_default_entry_freezes_and_forwards_configuration(entry, tmp_path):
    cases.test_default_freezes_once_and_reaches_original_declaration(entry, tmp_path, None)


@pytest.mark.parametrize('kind', ['parent-control', 'parent-resident', 'run-control', 'run-resident', 'execution-memory'])
def test_real_rebinding_preserves_original_account_and_holds(kind, tmp_path, monkeypatch):
    cases.test_rebind_rejects_before_partitioner_and_keeps_every_original_hold(kind, tmp_path, monkeypatch, None)


def test_real_operation_total_respects_original_parent_and_resident(tmp_path):
    cases.test_serial_operation_bytes_share_original_resident_and_parent_total(tmp_path, None)


def test_real_legacy_configuration_and_confirmed_result_stay_unchanged(tmp_path):
    cases.test_legacy_missing_execution_stays_absent_and_confirmed_result_is_readable(tmp_path, None)


def test_real_original_one_mib_run_control_table(tmp_path):
    """M08-C20/K6 + M07-D08-1: unchanged 2048+2048 input and 1 MiB C."""
    from test_execution_run_context import test_larger_action_budget_cannot_expand_original_run_byte_table
    test_larger_action_budget_cannot_expand_original_run_byte_table(tmp_path)


def test_real_one_mib_resume_preserves_original_configuration_and_result(tmp_path):
    """Recover the original small run without enlarging either attempt's C."""
    class Interrupted(Exception):
        pass
    with pytest.raises(Interrupted), RunContext.start(
            tmp_path / 'run', limits={'max_control_bytes': 1024**2}) as original:
        configuration = original.journal.recovery_identity()
        with original.action({'kind': 'run'}) as action:
            action.complete({'done': True})
        raise Interrupted()
    with RunContext.resume(original.ref) as resumed:
        assert resumed.attempt == original.attempt + 1
        assert resumed.journal.recovery_identity() == configuration
        assert resumed._driver_control_budget.capacity_bytes == 1024**2
        with resumed.action({'kind': 'run'}) as action:
            assert action.replaying and action.record['result'] == {'done': True}
    assert not resumed.active and resumed._lease is None


@pytest.mark.parametrize('entry', ['explicit-default', 'explicit-value', 'implicit'])
def test_real_public_sdk_default_runs_to_confirmed_rows(entry, tmp_path):
    """M01-DI03: actual 01→02→03→04→Worker→terminal, no compiler seam."""
    scope = (nullcontext() if entry == 'implicit' else RunContext.start(
        tmp_path / 'run', execution=ExecutionConfig() if entry == 'explicit-value' else None))
    with scope:
        assert data.range(2).take(20) == [{'id': 0}, {'id': 1}]
