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
from .resource_fact_ports import resource_fact

_ORIGIN = 'request-share-sender-origin'
_VERSION = 'demiflow.request-share-sender-origin.v3'
_LEGACY_VERSION = 'demiflow.request-share-sender-origin.v2'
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
        expected = {'schema','run_id','owners','complete'} | ({'children'} if value.get('schema') == _VERSION else set())
        if (set(value) != expected or value['schema'] not in (_VERSION, _LEGACY_VERSION)
                or type(value['owners']) is not int or not 0 <= value['owners'] < 2**63
                or type(value['complete']) is not bool):
            raise DataflowError('INVALID_CONTRACT', 'Request sender coverage is invalid')
        if value['schema'] == _VERSION and (type(value['children']) is not int or not 0 <= value['children'] < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Child sender coverage count is invalid')
    return value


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


def _sealed_identity(db, action_id, bounds):
    """Read the original scalar identity without decoding the graph's seal."""
    from .recovery_read_budget import preflight
    query = ('SELECT CASE WHEN length(CAST(document AS BLOB))<='
        "(SELECT json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity) "
        "AND json_valid(document) THEN json_object('schema',json_extract(document,'$.schema'),"
        "'run_id',json_extract(document,'$.run_id'),'action_id',json_extract(document,'$.action_id'),"
        "'plan_id',json_extract(document,'$.plan_id')) END AS value "
        'FROM runtime_sources WHERE action_id=?')
    args = (action_id + '-dataflow-sealed',)
    limit = min(MAX_DOCUMENT_BYTES, bounds.max_control_bytes, bounds.max_state_bytes)
    preflight(db, [(query, args)], bounds=bounds, maximum=limit, max_documents=1)
    row = db.execute(query, args).fetchone()
    return _read(row[0], limit) if row and row[0] is not None else None


def _coordinates(db, value, *, exited, bounds, fact=None):
    """M15 authenticates sealed identity; M08 alone interprets resource facts."""
    if fact is None:
        fact = resource_fact('read_worker_resource_fact', db, allocation_id=value['allocation_id'], bounds=bounds)
    if fact is None:
        return False
    seal = _sealed_identity(db, value['action_id'], bounds)
    if (seal is None or seal.get('schema') not in {'demiflow.dataflow_seal.v3', 'demiflow.dataflow_seal.v4'}
            or (seal.get('run_id'), seal.get('action_id')) != (value['run_id'], value['action_id'])
            or type(seal.get('plan_id')) is not str
            or runtime_scope_id(seal['plan_id'], value['attempt']) != value['scope_id']
            or (fact['scope_id'], fact['run_id'], fact['authority_ref'], fact['allocation_id'], fact['provider_uid'])
            != (value['scope_id'], value['run_id'], value['fence'], value['allocation_id'], value['provider_uid'])
            or fact['boot_id'] not in (None, value['boot_id'])):
        return False
    # A missing observed boot is usable only with this already-fixed allocation,
    # provider and original boot binding; it is never a wildcard admission.
    if exited:
        return fact['cleanup_confirmed'] and fact['exit_evidence_ref'] is not None
    return fact['running'] and fact['scope_open']


def record_admission(journal, fence, binding, *, provider_uid, bounds):
    """Atomically mark an authenticated birth before any usable share exists."""
    from demiflow.execution.contracts.dataflow import Bounds
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Sender admission requires original bounds')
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
            origin = dict(schema=_LEGACY_VERSION, run_id=binding.run_id, owners=0, complete=False)
        if origin['schema'] not in (_VERSION, _LEGACY_VERSION):
            return  # A legacy admission can never be upgraded into full coverage.
        if not qualified:
            origin['complete'] = False
        else:
            if not _coordinates(db, value, exited=False, bounds=bounds):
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
            inserted = resource_fact('bind_request_sender_fact', db,
                allocation_id=binding.holder[0], document=raw, bounds=bounds)
            if inserted:
                if origin['owners'] >= 2**63 - 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'Request sender lifetime count exceeds its bound')
                origin['owners'] += 1
        db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?) '
                   'ON CONFLICT(action_id) DO UPDATE SET document=excluded.document',
                   (_ORIGIN, document(origin, _OWNER_BYTES).decode()))


def prior_senders_exited(journal, *, run_id, prior_attempt, bounds):
    """Verify complete lifetime coverage with one bounded allocation per page."""
    from demiflow.execution.contracts.dataflow import Bounds
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Sender recovery requires original bounds')
    identifier(run_id)
    if type(prior_attempt) is not int or not 1 <= prior_attempt < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Request sender recovery needs the original prior attempt')
    with journal._connection() as db:
        db.execute('BEGIN')
        if not _same_attempt(db, run_id, prior_attempt + 1):
            return False
        origin = _origin(db, run_id)
        if (origin is None or origin.get('schema') not in (_VERSION, _LEGACY_VERSION) or not origin['complete']):
            return False
        from .child_process_facts import complete_inventory_count
        if complete_inventory_count(db, origin, bounds=bounds, allow_legacy=True,
                check_deadline=journal._check_maintenance_deadline) is None:
            return False
        owner = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        if owner is None or owner[0] != prior_attempt + 1:
            return False
        after, count = '', 0
        while True:
            journal._check_maintenance_deadline()
            page = resource_fact('request_sender_facts_page', db, after=after, limit=1, bounds=bounds)
            if not page['available']:
                return False
            if not page['items']:
                return page['next_after'] is None and count == origin['owners']
            item, = page['items']
            cursor, raw = item['allocation_id'], item['document']
            if cursor <= after or page['next_after'] != cursor:
                raise DataflowError('FENCED', 'Resource sender page lost its original cursor')
            after = cursor
            value = _read(raw, min(_OWNER_BYTES, bounds.max_control_bytes, bounds.max_state_bytes))
            _identity(value)
            if (value['allocation_id'] != after or value['run_id'] != run_id
                    or value['attempt'] > prior_attempt
                    or not _verified_exit(db, value, bounds=bounds, verification_fence=owner[1],
                                          check_deadline=journal._check_maintenance_deadline)):
                return False
            count += 1
            if count > origin['owners']:
                return False


def _verified_exit(db, value, *, bounds, verification_fence, check_deadline):
    """Consume only 08's current owner-verified original resource projection.

    08 validates the closed 16 value and its spec_hash against the original
    allocation. 15 checks the sealed sender and exact same-snapshot inventory;
    it never interprets resource SQL, physical paths or process observations.
    """
    from .child_process_facts import inventory_in_transaction
    fact = resource_fact('read_worker_resource_fact', db, allocation_id=value['allocation_id'], bounds=bounds)
    if fact is None or not _coordinates(db, value, exited=True, bounds=bounds, fact=fact):
        return False
    verified = fact.get('unit_exit_verification')
    if verified is None:
        return False
    if (verified['run_id'], verified['prior_attempt'], verified['scope_id'], verified['allocation_id'],
            verified['boot_id'], verified['fence'], verified['exit_evidence_ref']) != (
            value['run_id'], value['attempt'], value['scope_id'], value['allocation_id'],
            value['boot_id'], verification_fence, fact['exit_evidence_ref']):
        return False
    from dataclasses import replace
    from demiflow.execution.contracts.control_memory import json_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    retained = json_memory(fact, maximum=bounds.max_resident_bytes)
    admit_workspace(retained + 1, bounds)
    inventory = inventory_in_transaction(db, value,
        bounds=replace(bounds,max_resident_bytes=bounds.max_resident_bytes-retained), check_deadline=check_deadline)
    if any(verified[key] != inventory[key] for key in ('inventory_revision','member_count','member_digest')):
        return False
    if verified['evidence_kind'] == 'complete_zero_intents':
        return inventory['coverage'] == 'complete_v3' and inventory['member_count'] == 0
    return verified['evidence_kind'] == 'physical_unit_exit'
