"""The original indexed commit scan, shared by live and read-only journal views."""
from demiflow.execution.contracts.recovery_contract import (
    COMMIT_STATES, RecoveryContractError, identifier,
)


def iter_execution_commits(action_id, *, through_sequence, connection, read_commit, error):
    """Keep 16 indexed identities and one decoded fact; never hold a read over yield.

    The original owner supplies its connection and fact reader. This helper
    opens no path, constructs no journal, and does not decide recovery authority.
    """
    try:
        identifier(action_id)
    except RecoveryContractError as exc:
        raise error('Invalid commit history action', code='invalid_request') from exc
    if through_sequence is not None and (type(through_sequence) is not int or not 0 <= through_sequence <= 16384):
        raise error('Invalid inclusive commit history sequence', code='invalid_request')
    maximum = 16384 if through_sequence is None else through_sequence
    after = 0
    while after < maximum:
        with connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commits'").fetchone():
                return
            rows = db.execute(
                'SELECT sequence,typeof(commit_id),substr(CAST(commit_id AS BLOB),1,129) '
                'FROM runtime_commits WHERE action_id=? AND sequence>? AND sequence<=? '
                'ORDER BY sequence LIMIT 16', (action_id, after, maximum)).fetchall()
        if not rows:
            return
        for sequence, kind, raw_id in rows:
            if type(sequence) is not int or not after < sequence <= maximum:
                raise error('Original commit page has an invalid sequence', code=None)
            try:
                if kind != 'text' or type(raw_id) is not bytes:
                    raise RecoveryContractError('Commit identity must be text')
                commit_id = identifier(raw_id.decode('ascii'))
            except (UnicodeError, RecoveryContractError) as exc:
                raise error('Original commit page has an invalid identity', code=None) from exc
            fact = read_commit(commit_id)
            if (type(fact) is not dict or fact.get('commit_id') != commit_id
                    or fact.get('action_id') != action_id or type(fact.get('sequence')) is not int
                    or fact['sequence'] != sequence or fact.get('status') not in COMMIT_STATES):
                raise error('Original commit fact is missing or differs from its indexed page', code=None)
            after = sequence
            yield fact
            del fact


def native_recovery_commit_page(journal, fence, action_id, *, after_sequence, bounds, deadline):
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from .recovery_read_budget import check_deadline, deadline_scope, preflight
    from .run_reader import _ReadonlyJournal, _text_column
    identifier(action_id)
    if type(bounds) is not Bounds or type(after_sequence) is not int or not 0 <= after_sequence < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Recovery page needs original bounds and sequence')
    check_deadline(deadline)
    with journal._execution_read(fence) as db:
        with deadline_scope(db, deadline):
            original = db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
            child = None
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                child = db.execute('SELECT ' + _text_column('parent_action_id', 128) +
                    ' FROM runtime_commit_scopes WHERE scope_id=?', (action_id,)).fetchone()
            if (original is None) == (child is None):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Recovery page lacks one original scope')
            if child is not None and not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', child).fetchone():
                raise DataflowError('CORRUPT_ARTIFACT', 'Recovery child scope lost its original parent')
            row = db.execute('SELECT sequence,' + _text_column('commit_id', 128) +
                ' FROM runtime_commits WHERE action_id=? AND sequence>? ORDER BY sequence LIMIT 1',
                (action_id, after_sequence)).fetchone()
            if row is None:
                return None
            sequence, commit_id = row
            identifier(commit_id)
            if type(sequence) is not int or not after_sequence < sequence < 2**63:
                raise DataflowError('CORRUPT_ARTIFACT', 'Recovery commit sequence does not advance')
            limit = db.execute("SELECT json_extract(document,'$.limits.max_control_bytes') "
                               'FROM runtime_identity').fetchone()[0]
            preflight(db, [('SELECT intent AS value FROM runtime_commits WHERE commit_id=?', (commit_id,)),
                           ('SELECT prepared AS value FROM runtime_commits WHERE commit_id=?', (commit_id,)),
                           ('SELECT document AS value FROM runtime_receipts WHERE commit_id=?', (commit_id,))],
                      bounds=bounds, maximum=limit, max_documents=66)
            fact = _ReadonlyJournal._commit(db, commit_id)
            if fact is None or fact['action_id'] != action_id or fact['sequence'] != sequence:
                raise DataflowError('CORRUPT_ARTIFACT', 'Recovery fact differs from its original indexed scope')
            check_deadline(deadline)
            return fact
