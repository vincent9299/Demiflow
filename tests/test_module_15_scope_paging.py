"""A blocked original scope cannot hide later responsibility from maintenance."""
import time

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.chunk_settlement import _scope_pages
from test_module_15_typed_closures import stored


def _scopes(journal):
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_actions SET recovery_commit_id='commit',recovery_revision=1 "
                   "WHERE action_id='action'")
        for i in range(65):
            db.execute("INSERT INTO runtime_artifact_scopes VALUES "
                       "(?, 'action','domain',0,?,'{}','physical','capability',1,0,1000,'closed',1,NULL)",
                       (f'scope-{i:03}', i))
    return dict(confirmed_commit_id='commit', revision=1)


def test_blocked_first_scope_page_does_not_starve_later_scope(tmp_path):
    with stored(tmp_path) as (journal, _, _):
        generation = _scopes(journal)
        # Leave every visited scope unchanged, just as an unresolved holder does.
        rows = list(_scope_pages(journal, 'fence', 'action', generation,
                                 limit=64, deadline=time.monotonic() + 5))
        assert [row[0] for row in rows] == [f'scope-{i:03}' for i in range(65)]
        with journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_artifact_scopes WHERE status='closed'").fetchone() == (65,)
        assert list(_scope_pages(journal, 'fence', 'action', generation,
                                  limit=64, deadline=time.monotonic() - 1)) == []


def test_scope_paging_rechecks_original_generation_at_each_page(tmp_path):
    with stored(tmp_path) as (journal, _, _):
        generation = _scopes(journal)
        rows = _scope_pages(journal, 'fence', 'action', generation,
                            limit=1, deadline=time.monotonic() + 5)
        assert next(rows)[0] == 'scope-000'
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_actions SET recovery_revision=2 WHERE action_id='action'")
        with pytest.raises(RecoveryContractError, match='current generation'):
            next(rows)
