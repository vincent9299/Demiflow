"""Claiming the original fence transfers cleanup facts, never performs recovery."""
import pytest

from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.journal.run_journal import RunJournal


def _journal(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({}, attempts=True)
    configuration = {'run_id': 'original-run', 'limits': {}}
    assert journal.claim_execution(configuration, 'old-fence') == 1
    with journal._connection(write=True) as db:
        RunResourceState._ensure_tables(db)
        with db:
            db.executemany('INSERT INTO resource_scopes VALUES (?,?,?, ?,0,0,NULL)', [
                ('closing', 'original-run', '{}', 'CLOSING'),
                ('active', 'original-run', '{}', 'OPEN'),
                ('other', 'other-run', '{}', 'CLOSING')])
            db.executemany('INSERT INTO resource_intents(scope_id,allocation_id,kind,document,status,'
                           'desired_revision,created_ms,claimed_epoch,claimed_until_ms) '
                           "VALUES (?,?,'ensure_absent','{}','claimed',0,0,1,999999)",
                           [(scope, scope + '-worker') for scope in ('closing', 'active', 'other')])
    return journal, configuration


def _claims(journal):
    with journal._connection() as db:
        return dict((scope, (state, epoch, until)) for scope, state, epoch, until in db.execute(
            'SELECT scope_id,status,claimed_epoch,claimed_until_ms FROM resource_intents'))


def test_claim_only_hands_off_departed_owner_facts(tmp_path, monkeypatch):
    from demiflow.execution.hosts import execution_recovery
    journal, configuration = _journal(tmp_path)
    def forbidden(*args, **kwargs):
        pytest.fail('claim must not execute physical recovery or GC')
    monkeypatch.setattr(execution_recovery, 'recover_execution_resources', forbidden)
    monkeypatch.setattr(journal, '_reconcile_published_gc', forbidden)
    original = _claims(journal)
    journal.claim_execution(configuration, 'old-fence', handoff_cleanup=True)
    assert _claims(journal) == original
    assert journal.claim_execution(configuration, 'new-fence', handoff_cleanup=True) == 1
    after = _claims(journal)
    assert after == {**original, 'closing': ('pending', None, None)}
    with journal._connection() as db:
        assert db.execute('SELECT attempt,fence FROM runtime_owner').fetchone() == (1, 'new-fence')
        assert db.execute('SELECT count(*) FROM resource_allocations').fetchone() == (0,)


def test_cleanup_handoff_failure_rolls_back_the_fence_and_claims(tmp_path, monkeypatch):
    journal, configuration = _journal(tmp_path)
    handoff = RunResourceState.handoff_cleanup_claims
    def fail(db, *, run_id):
        handoff(db, run_id=run_id)
        raise RuntimeError('failed original handoff')
    original = _claims(journal)
    monkeypatch.setattr(RunResourceState, 'handoff_cleanup_claims', staticmethod(fail))
    with pytest.raises(RuntimeError, match='failed original'):
        journal.claim_execution(configuration, 'new-fence', handoff_cleanup=True)
    assert _claims(journal) == original
    with journal._connection() as db:
        assert db.execute('SELECT attempt,fence FROM runtime_owner').fetchone() == (1, 'old-fence')


@pytest.mark.parametrize('invalid', [0, 1, None, 'yes'])
def test_claim_handoff_flag_is_not_truthiness(tmp_path, invalid):
    journal, configuration = _journal(tmp_path)
    with pytest.raises(ValueError, match='must be a bool'):
        journal.claim_execution(configuration, 'replacement', handoff_cleanup=invalid)
    with journal._connection() as db:
        assert db.execute('SELECT fence FROM runtime_owner').fetchone() == ('old-fence',)
