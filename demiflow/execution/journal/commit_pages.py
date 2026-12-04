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
