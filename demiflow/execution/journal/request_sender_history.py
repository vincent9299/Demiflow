"""Original allocation identities proving complete request-sender retirement.

No request, grant or response is replayed here. Admission writes one immutable
physical identity into its existing resource row, together with the run's
coverage count. Recovery checks that complete set against the existing provider
exit observations before the original request-share authority can reopen.
"""
import json

from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier
from demiflow.execution.contracts.request_shares import RequestSenderBinding, worker_request_sender_id
from demiflow.resources.contracts import MAX_DOCUMENT_BYTES
from .run_reader import _text_column

_ORIGIN = 'request-share-sender-origin'
_VERSION = 'demiflow.request-share-sender-origin.v2'
_OWNER_VERSION = 'demiflow.request-share-allocation.v1'
_OWNER_BYTES = 4096
_OWNER_FIELDS = frozenset(('schema', 'run_id', 'attempt', 'fence', 'action_id',
                          'scope_id', 'allocation_id', 'boot_id', 'provider_uid', 'sender_id'))


def _read(raw, maximum):
    if raw is None:
        return None
    if len(raw) > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Request sender exit evidence exceeds its control bound')
    value = json.loads(raw)
    if type(value) is not dict:
        raise DataflowError('INVALID_CONTRACT', 'Request sender exit evidence is not an object')
    return value


def _origin(db, run_id):
    row = db.execute('SELECT substr(CAST(document AS BLOB),1,4097) FROM runtime_sources WHERE action_id=?',
                     (_ORIGIN,)).fetchone()
    value = _read(row[0], _OWNER_BYTES) if row else None
    if value is not None:
        if value.get('run_id') != run_id:
            raise DataflowError('FENCED', 'Request sender coverage belongs to another run')
        if value.get('schema') == 'demiflow.request-share-sender-origin.v1':
            return value
        if (set(value) != {'schema', 'run_id', 'owners', 'complete'} or value['schema'] != _VERSION
                or type(value['owners']) is not int or not 0 <= value['owners'] < 2**63
                or type(value['complete']) is not bool):
            raise DataflowError('INVALID_CONTRACT', 'Request sender coverage is invalid')
    return value


def _column(db):
    return any(row[1] == 'request_sender' for row in db.execute('PRAGMA table_info(resource_allocations)'))


def _same_attempt(db, run_id, attempt):
    owner = db.execute('SELECT ' + _text_column("json_extract(document,'$.run_id')", 128) + ' FROM runtime_identity').fetchone()
    state = db.execute("SELECT json_type(document,'$.attempt'),json_extract(document,'$.attempt') "
                       "FROM execution_state").fetchone()
    return owner == (run_id,) and state == ('integer', attempt)


def _identity(value):
    if (set(value) != _OWNER_FIELDS or value['schema'] != _OWNER_VERSION
            or type(value['attempt']) is not int or not 1 <= value['attempt'] < 2**63):
        raise DataflowError('INVALID_CONTRACT', 'Request sender physical identity is invalid')
    for key in _OWNER_FIELDS - {'schema', 'attempt'}:
        identifier(value[key])
    expected = worker_request_sender_id(run_id=value['run_id'], quota_epoch=value['attempt'],
        scope_id=value['scope_id'], allocation_id=value['allocation_id'], boot_id=value['boot_id'])
    if value['sender_id'] != expected:
        raise DataflowError('FENCED', 'Request sender identity differs from its original birth')


def _coordinates(db, value, *, exited):
    """Read one bounded original owner, scope and semantic action at a time."""
    limit = MAX_DOCUMENT_BYTES + 1
    row = db.execute('SELECT ' + _text_column('a.scope_id', 128) + ',' + _text_column('a.cleanup', 32) +
        ',substr(CAST(a.document AS BLOB),1,?),' + _text_column('s.run_id', 128) +
        ',substr(CAST(s.document AS BLOB),1,?),' + _text_column('s.state', 32) + ' FROM resource_allocations a '
        'LEFT JOIN resource_scopes s ON s.scope_id=a.scope_id WHERE a.allocation_id=?',
        (limit, limit, value['allocation_id'])).fetchone()
    if row is None or row[3] is None:
        return False
    observation, scope = _read(row[2], MAX_DOCUMENT_BYTES), _read(row[4], MAX_DOCUMENT_BYTES)
    seal = db.execute('SELECT substr(CAST(document AS BLOB),1,?) FROM runtime_sources WHERE action_id=?',
                      (limit, value['action_id'] + '-dataflow-sealed')).fetchone()
    seal = _read(seal[0], MAX_DOCUMENT_BYTES) if seal else None
    if (seal is None or seal.get('schema') not in {'demiflow.dataflow_seal.v3', 'demiflow.dataflow_seal.v4'}
            or (seal.get('run_id'), seal.get('action_id')) != (value['run_id'], value['action_id'])
            or type(seal.get('plan_id')) is not str
            or runtime_scope_id(seal['plan_id'], value['attempt']) != value['scope_id']
            or (row[0], row[3], scope.get('scope_id'), scope.get('run_id'), scope.get('authority_ref'))
            != (value['scope_id'], value['run_id'], value['scope_id'], value['run_id'], value['fence'])
            or observation.get('allocation_id') != value['allocation_id']
            or observation.get('provider_uid') != value['provider_uid']
            or observation.get('boot_id') not in (None, value['boot_id'])):
        return False
    if exited:
        evidence = observation.get('evidence_ref')
        return (row[1] == observation.get('cleanup') == 'CONFIRMED'
                and type(evidence) is str and bool(evidence) and not evidence.startswith('never-spawned:'))
    return row[1] != 'CONFIRMED' and observation.get('phase') == 'RUNNING' and row[5] == 'OPEN'


def record_admission(journal, fence, binding, *, provider_uid):
    """Atomically mark an authenticated birth before any usable share exists."""
    if type(binding) is not RequestSenderBinding or binding.fence != fence:
        raise DataflowError('FENCED', 'Request sender admission differs from its run owner')
    # Scope-less internal bindings have no provider-backed, complete coverage.
    # Preserve their existing admission, but never certify recovery from them.
    qualified = binding.scope_id is not None and provider_uid is not None
    value = None
    if qualified:
        value = dict(schema=_OWNER_VERSION, run_id=binding.run_id, attempt=binding.quota_epoch,
            fence=fence, action_id=binding.action_id, scope_id=binding.scope_id,
            allocation_id=binding.holder[0], boot_id=binding.holder[1],
            provider_uid=provider_uid, sender_id=binding.sender_id)
        _identity(value)
        raw = document(value, _OWNER_BYTES).decode()
    with journal.execution_guard(fence) as db:
        if not _same_attempt(db, binding.run_id, binding.quota_epoch):
            raise DataflowError('FENCED', 'Request sender admission belongs to another run attempt')
        origin = _origin(db, binding.run_id)
        if origin is None:
            origin = dict(schema=_VERSION, run_id=binding.run_id, owners=0, complete=True)
        if origin['schema'] != _VERSION:
            return  # A legacy admission can never be upgraded into full coverage.
        if not qualified:
            origin['complete'] = False
        else:
            if not _coordinates(db, value, exited=False):
                raise DataflowError('FENCED', 'Request sender admission lacks its original physical allocation')
            row = db.execute('SELECT substr(CAST(document AS BLOB),1,4097) FROM runtime_worker_bindings '
                             'WHERE allocation_id=?', (binding.holder[0],)).fetchone()
            work = _read(row[0], _OWNER_BYTES) if row else None
            if (work is None or not work.get('business_enabled')
                    or (work.get('action_id'), work.get('boot_id'), work.get('fence'),
                        work.get('work_id'), work.get('assignment_epoch'))
                    != (binding.action_id, binding.holder[1], binding.fence,
                        binding.work_id, binding.assignment_epoch)):
                raise DataflowError('FENCED', 'Request sender admission lost its original work authorization')
            if not _column(db):
                db.execute('ALTER TABLE resource_allocations ADD COLUMN request_sender TEXT')
            previous = db.execute('SELECT substr(CAST(request_sender AS BLOB),1,4097) FROM resource_allocations WHERE allocation_id=?',
                                  (binding.holder[0],)).fetchone()[0]
            if previous is not None and previous != raw.encode():
                raise DataflowError('FENCED', 'Request sender changed its original physical admission')
            if previous is None:
                if origin['owners'] >= 2**63 - 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'Request sender lifetime count exceeds its bound')
                db.execute('UPDATE resource_allocations SET request_sender=? WHERE allocation_id=?',
                           (raw, binding.holder[0]))
                origin['owners'] += 1
        db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?) '
                   'ON CONFLICT(action_id) DO UPDATE SET document=excluded.document',
                   (_ORIGIN, document(origin, _OWNER_BYTES).decode()))


def prior_senders_exited(journal, *, run_id, prior_attempt):
    """Verify complete lifetime coverage with one bounded allocation per page."""
    identifier(run_id)
    if type(prior_attempt) is not int or not 1 <= prior_attempt < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Request sender recovery needs the original prior attempt')
    with journal._connection() as db:
        db.execute('BEGIN')
        if not _same_attempt(db, run_id, prior_attempt + 1):
            return False
        origin = _origin(db, run_id)
        if (origin is None or origin.get('schema') != _VERSION or not origin['complete']
                or not _column(db)):
            return False
        after, count = '', 0
        while True:
            journal._check_maintenance_deadline()
            row = db.execute('SELECT ' + _text_column('allocation_id', 128) + ',substr(CAST(request_sender AS BLOB),1,4097) '
                'FROM resource_allocations WHERE request_sender IS NOT NULL AND allocation_id>? '
                'ORDER BY allocation_id LIMIT 1', (after,)).fetchone()
            if row is None:
                return count == origin['owners'] and count > 0
            after, raw = row
            value = _read(raw, _OWNER_BYTES)
            _identity(value)
            if (value['allocation_id'] != after or value['run_id'] != run_id
                    or value['attempt'] > prior_attempt or not _coordinates(db, value, exited=True)):
                return False
            count += 1
            if count > origin['owners']:
                return False
