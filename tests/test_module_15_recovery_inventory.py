"""Recovery identity scans preserve unfinished actions and original child scopes."""
from dataclasses import replace

import pytest

from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_15_typed_closures import stored


def test_all_native_actions_and_child_scopes_are_read_without_generation_filter(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        journal.bind_execution_action('fence', 'finished', {})
        journal.complete_execution_action('fence', 'finished', {'rows': 1})
        journal.bind_execution_action('fence', 'never-acked', {})
        journal.bind_commit_scope('fence', 'child-pending', 'never-acked', {'kind': 'native-write'})
        journal.bind_commit_scope('fence', 'other-child', 'action', {})
        before = journal.path.read_bytes()
        assert journal.native_recovery_action_ids('fence', bounds=bounds) == ('action', 'finished', 'never-acked')
        assert journal.native_recovery_commit_scopes('fence', 'never-acked', bounds=bounds) == (
            'never-acked', 'child-pending')
        assert journal.native_recovery_commit_scopes('fence', 'finished', bounds=bounds) == ('finished',)
        assert journal.path.read_bytes() == before
        with pytest.raises(ExecutionConflict):
            journal.native_recovery_action_ids('stale', bounds=bounds)
        with pytest.raises(DataflowError, match='original native action'):
            journal.native_recovery_commit_scopes('fence', 'missing', bounds=bounds)


def test_recovery_ids_reject_unbounded_or_corrupt_rows_instead_of_hiding_them(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_action_ids('fence', bounds=replace(bounds, max_control_bytes=256))
        assert error.value.code == 'BUDGET_EXCEEDED'
        journal.bind_commit_scope('fence', 'child', 'action', {})
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_commit_scopes SET scope_id=? WHERE scope_id=?', ('x' * 100000, 'child'))
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_commit_scopes('fence', 'action', bounds=bounds)
        assert error.value.code == 'CORRUPT_ARTIFACT'
