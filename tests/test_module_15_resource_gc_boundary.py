"""Resource owner validates its own rows in the original borrowed snapshot."""
import pytest
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.run_reader import require_gc_resource_cleanup

pytestmark = pytest.mark.skipif(not hasattr(RunResourceState, 'require_gc_resource_cleanup'),
                               reason='requires actual M08 resource fact ports')


def test_same_snapshot_and_resource_errors_never_become_empty(tmp_path, monkeypatch):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    original = RunResourceState.require_gc_resource_cleanup
    seen = []
    def check(db):
        assert db.in_transaction
        seen.append(db)
        return original(db)
    monkeypatch.setattr(RunResourceState, 'require_gc_resource_cleanup', staticmethod(check))
    require_gc_resource_cleanup(journal)  # No namespace before any allocation.
    with journal._transaction() as db:
        db.execute('CREATE TABLE resource_scopes(scope_id,state)')
    with pytest.raises(UnprovenGC, match='incomplete'):
        require_gc_resource_cleanup(journal)
    with journal._transaction() as db:
        db.execute('CREATE TABLE resource_allocations(scope_id,cleanup)')
        db.execute("INSERT INTO resource_scopes VALUES ('scope','OPEN')")
        db.execute("INSERT INTO resource_allocations VALUES ('scope','NONE')")
        db.commit()
    with pytest.raises(UnprovenGC, match='unconfirmed'):
        require_gc_resource_cleanup(journal)
    with journal._transaction() as db:
        db.execute("UPDATE resource_allocations SET cleanup='CONFIRMED'")
        db.commit()
    require_gc_resource_cleanup(journal)
    assert len(seen) == 4
