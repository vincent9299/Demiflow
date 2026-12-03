"""Original U, L and remaining P conserve one shared storage admission."""
import pytest

from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.journal.checkpoint_plans import remaining
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.planning.dataflow_policy import execution_limits


def journal_with_plan(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    journal.claim_execution(dict(run_id='run', limits=execution_limits(dict(max_scratch_bytes=1000,
        max_control_bytes=64 * 1024**2))), 'fence')
    with journal.execution_guard('fence') as db:
        journal.reserve_budgets_in_transaction(db, 'plan', {'artifact_staging_bytes': (400, 1000)})
        db.execute("INSERT INTO runtime_sources(action_id,document,checkpoint_plan_key) VALUES ('plan','{}','plan')")
        db.execute("INSERT INTO runtime_artifact_scopes VALUES ('scope','action','domain',0,0,'{}','physical',"
                   "'capability',200,200,1000,'building',1,NULL)")
    return journal


def test_unused_checkpoint_space_is_not_occupied_but_still_blocks_admission(tmp_path):
    journal = journal_with_plan(tmp_path)
    assert journal.storage_usage() == 0
    assert journal.storage_admission_usage() == 600
    journal.reserve_budgets('fence', 'writer', {'artifact_staging_bytes': (400, 1000)})
    assert journal.storage_usage() == 400
    assert journal.storage_admission_usage() == 1000
    with pytest.raises(ExecutionBudgetExceeded):
        journal.reserve_budgets('fence', 'another-writer', {'artifact_staging_bytes': (1, 1000)})
    with journal._connection() as db:
        assert remaining(db) == 400
        assert not db.execute("SELECT 1 FROM runtime_reservations WHERE reservation_id='another-writer'").fetchone()
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone() == (800,)


def test_plan_to_cut_to_actual_allocation_changes_U_once_without_new_total(tmp_path):
    journal = journal_with_plan(tmp_path)
    with journal.execution_guard('fence') as db:
        journal._borrow_checkpoint_storage(db, 'plan', 'cut', 400)
        db.execute("INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key,checkpoint_plan_key) "
                   "VALUES ('cut','{}','cut','plan')")
        assert remaining(db) == 400
        assert journal._storage_usage(db) == 0
        journal._borrow_checkpoint_storage(db, 'cut', 'actual-writer', 125)
        assert remaining(db) == 275
        assert journal._storage_usage(db) == 125
    assert journal.storage_admission_usage() == 600
    with journal._connection() as db:
        assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone() == (400,)


def test_unknown_legacy_reservation_is_never_reclassified_as_spendable_P(tmp_path):
    journal = journal_with_plan(tmp_path)
    journal.reserve_budgets('fence', 'unknown', {'artifact_staging_bytes': (100, 1000)})
    with journal.execution_guard('fence') as db:
        db.execute("INSERT INTO runtime_sources(action_id,document,checkpoint_plan_key,checkpoint_cut_key) "
                   "VALUES ('unknown','{}','plan','cut')")
    assert journal.storage_usage() == 100
    assert journal.storage_admission_usage() == 700
