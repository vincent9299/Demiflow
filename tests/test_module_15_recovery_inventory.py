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


def test_material_pages_preserve_unassociated_holds_and_released_dependencies(tmp_path):
    import json
    from test_module_15_typed_closures import hold, put, release
    with stored(tmp_path) as (journal, store, bounds):
        body = put(store, b'original retained body')
        original = hold(journal, body, bounds, 'original')
        inherited = hold(journal, body, bounds, 'inherited')
        release(journal, body, 'original')
        journal.bind_artifact_owner('fence', body, owner='direct', operation_id='original-direct')
        origin = json.dumps(['old-allocation', 'old-boot', 'old-work', 1], separators=(',', ':'))
        # Model a retained historical origin after its worker binding was
        # removed. It grants no physical exit or cleanup capability.
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE artifact_owner SET worker_origin=? WHERE owner='direct'", (origin,))
        before = journal.path.read_bytes()
        first = journal.native_recovery_material_page('fence', kind='closures', bounds=bounds, limit=1)
        second = journal.native_recovery_material_page('fence', kind='closures', bounds=bounds,
                                                       after=first['next_after'], limit=1)
        assert first['available'] and first['missing_columns'] == ()
        assert second['next_after'] is None
        rows = {row['operation_id']: row for page in (first, second) for row in page['items']}
        assert set(rows) == {original, inherited}
        assert rows[original]['status'] == 'released' and rows[original]['closure_state'] == 'live'
        assert rows[inherited]['allocation_scope_id'] is None
        dependencies = journal.native_recovery_material_page('fence', kind='closure_dependencies', bounds=bounds)
        assert dependencies['items'] == ({'operation_id': inherited, 'dependency_id': original,
                                          'dependency_revision': rows[original]['closure_revision']},)
        members = journal.native_recovery_material_page('fence', kind='closure_members', bounds=bounds)
        assert {row['operation_id'] for row in members['items']} == {original, inherited}
        owners = journal.native_recovery_material_page('fence', kind='owners', bounds=bounds)
        direct, = (row for row in owners['items'] if row['owner'] == 'direct')
        assert direct['worker_origin'] == origin and direct['direct'] == 1
        assert json.loads(rows[inherited]['root_document'])['digest'] == body.digest
        workers = journal.native_recovery_material_page('fence', kind='workers', bounds=bounds)
        assert workers['available'] is True and workers['items'] == ()
        assert journal.path.read_bytes() == before
        with pytest.raises(ExecutionConflict):
            journal.native_recovery_material_page('old-fence', kind='owners', bounds=bounds)


def test_material_pages_keep_pending_native_effect_and_bound_control_before_fetch(tmp_path):
    from contextlib import contextmanager
    import json
    from unittest.mock import patch
    with stored(tmp_path) as (journal, _, bounds):
        # Native effect payload is opaque to this passive projection; the
        # original effect owner must resolve unknown effects, not this reader.
        recorded = json.dumps({'state': 'unknown', 'actor_id': 'original-actor'})
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_effects VALUES (?,?,?)', ('action', 'unknown-effect', recorded))
        result = journal.native_recovery_material_page('fence', kind='effects', bounds=bounds)
        assert result['items'] == ({'action_id': 'action', 'effect_id': 'unknown-effect', 'document': recorded},)
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_effects SET document=?', ('x' * 100000,))
        actual_read = journal._execution_read
        @contextmanager
        def checked_read(fence):
            with actual_read(fence) as db:
                class Guarded:
                    def execute(self, sql, *args):
                        assert not sql.startswith('SELECT action_id,effect_id,document FROM runtime_effects'), \
                            'oversized raw material was selected before byte admission'
                        return db.execute(sql, *args)
                yield Guarded()
        with patch.object(journal, '_execution_read', checked_read), pytest.raises(DataflowError) as error:
            journal.native_recovery_material_page('fence', kind='effects',
                bounds=replace(bounds, max_control_bytes=8192))
        assert error.value.code == 'BUDGET_EXCEEDED'
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_effects SET document=?', (b'opaque invalid SQLite BLOB',))
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_material_page('fence', kind='effects', bounds=bounds)
        assert error.value.code == 'CORRUPT_ARTIFACT'


def test_material_projection_reports_historical_column_gaps_and_closed_query_shape(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        with journal.execution_guard('fence') as db:
            db.execute('ALTER TABLE runtime_effects DROP COLUMN document')
            db.execute('INSERT INTO runtime_effects VALUES (?,?)', ('action', 'historical-effect'))
        result = journal.native_recovery_material_page('fence', kind='effects', bounds=bounds)
        assert result['available'] and result['missing_columns'] == ('document',)
        assert result['items'][0]['document'] is None
        for args in ({'kind': 'runtime_actions'}, {'kind': 'effects', 'limit': 33},
                     {'kind': 'effects', 'after': ('action',)},
                     {'kind': 'effects', 'after': ('action', False)}):
            with pytest.raises(DataflowError) as error:
                journal.native_recovery_material_page('fence', bounds=bounds, **args)
            assert error.value.code == 'INVALID_CONTRACT'


def test_new_namespace_records_empty_worker_inventory_but_old_absence_stays_unknown(tmp_path):
    from demiflow.execution.journal.run_journal import RunJournal
    with stored(tmp_path) as (journal, _, bounds):
        # Normal initialize/claim, including a new RunJournal instance, has an
        # actual empty original table; no attempt/resuming flag is consulted.
        reopened = RunJournal(tmp_path)
        page = reopened.native_recovery_material_page('fence', kind='workers', bounds=bounds)
        assert page == dict(available=True, missing_columns=(), items=(), next_after=None)
        with journal.execution_guard('fence') as db:
            db.execute('DROP TABLE runtime_worker_bindings')
        # A writer reopen performs normal schema maintenance. It must not
        # manufacture zero responsibilities for an old missing lazy table.
        journal.bind_execution_action('fence', 'after-reopen', {})
        page = reopened.native_recovery_material_page('fence', kind='workers', bounds=bounds)
        assert page['available'] is False and page['missing_columns']


def test_original_scope_declaration_retains_exact_child_and_parent(tmp_path):
    with stored(tmp_path) as (journal, _, bounds):
        declaration = {'schema': 'demiflow.write.v1', 'node_id': 'original-write', 'request': {'scope': 'whole'}}
        journal.bind_commit_scope('fence', 'child', 'action', declaration)
        before = journal.path.read_bytes()
        assert journal.native_recovery_commit_scope('fence', 'child', bounds=bounds) == dict(
            scope_id='child', parent_action_id='action', declaration=declaration)
        assert journal.native_recovery_commit_scope('fence', 'action', bounds=bounds) == dict(
            scope_id='action', parent_action_id=None, declaration={})
        assert journal.path.read_bytes() == before
        with pytest.raises(ExecutionConflict):
            journal.native_recovery_commit_scope('stale', 'child', bounds=bounds)
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_commit_scope('fence', 'absent', bounds=bounds)
        assert error.value.code == 'INCOMPATIBLE_HISTORY'
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_commit_scopes SET parent_action_id='absent'")
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_commit_scope('fence', 'child', bounds=bounds)
        assert error.value.code == 'CORRUPT_ARTIFACT'


def test_scope_declaration_rejects_oversized_raw_before_fetch_and_aliases(tmp_path):
    from contextlib import contextmanager
    from unittest.mock import patch
    with stored(tmp_path) as (journal, _, bounds):
        journal.bind_commit_scope('fence', 'child', 'action', {})
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_commit_scopes SET declaration=?', ('x' * 100000,))
        read = journal._execution_read
        @contextmanager
        def checked(fence):
            with read(fence) as db:
                class Guarded:
                    def execute(self, sql, *args):
                        assert not sql.startswith('SELECT parent_action_id,declaration ')
                        return db.execute(sql, *args)
                yield Guarded()
        with patch.object(journal, '_execution_read', checked), pytest.raises(DataflowError) as error:
            journal.native_recovery_commit_scope('fence', 'child', bounds=bounds)
        assert error.value.code == 'BUDGET_EXCEEDED'
        journal.bind_execution_action('fence', 'child', {})
        with pytest.raises(DataflowError) as error:
            journal.native_recovery_commit_scope('fence', 'child', bounds=bounds)
        assert error.value.code == 'CORRUPT_ARTIFACT'
