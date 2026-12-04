"""Same closure expectations with actual 07/08/14/15, without recovery doubles.

This is entry/account integration, not an all-Worker/full-compiler claim.
Provider versions and individual file hashes are fixed in the delivery record.
"""
import pytest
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
