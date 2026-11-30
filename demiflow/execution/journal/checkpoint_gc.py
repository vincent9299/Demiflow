"""Generation-bound pause facts in the original source/worker/object tables.

No liveness is inferred here. 14 returns real inode/I/O facts; 03 and the
existing worker authority authenticate their origin. These transactions never
refund bytes or grant an old work permission to publish ordinary artifacts.
"""
import json

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.checkpoint_storage_control import decode_checkpoint_storage_facts
from demiflow.execution.contracts.local_boundary import _digest
from demiflow.execution.contracts.recovery_contract import document, identity, identifier

_SCHEMA = 'demiflow.checkpoint_storage_pause.v1'


def migrate(db):
    if 'checkpoint_pause_action' not in {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}:
        db.execute('ALTER TABLE runtime_sources ADD COLUMN checkpoint_pause_action TEXT')
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS checkpoint_pause_active ON runtime_sources(checkpoint_pause_action) '
               'WHERE checkpoint_pause_action IS NOT NULL')
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_worker_bindings'").fetchone():
        if 'checkpoint_storage_pause' not in {r[1] for r in db.execute('PRAGMA table_info(runtime_worker_bindings)')}:
            db.execute('ALTER TABLE runtime_worker_bindings ADD COLUMN checkpoint_storage_pause TEXT')


def pause_key(action_id, pause_id):
    identifier(action_id)
    _digest(pause_id)
    return identity(['checkpoint-storage-pause-v1', action_id, pause_id])


def worker_binding(db, allocation):
    row = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?', (allocation,)).fetchone()
    return (row[0], json.loads(row[1])) if row is not None else None


def _check_binding(db, binding, purpose, *, exact=True):
    if type(binding) is not tuple or len(binding) != 5:
        raise DataflowError('FENCED', 'Storage pause requires the original worker revision')
    allocation, boot, work, epoch, revision = binding
    if list(binding) not in purpose['bindings']:
        raise DataflowError('FENCED', 'Worker was not frozen in this storage pause')
    row = worker_binding(db, allocation)
    if row is None:
        raise DataflowError('FENCED', 'Storage pause lost its original worker binding')
    actual_revision, actual = row
    if (actual['action_id'], actual['boot_id'], actual['fence']) != (purpose['action_id'], boot, purpose['fence']):
        raise DataflowError('FENCED', 'Storage pause belongs to another physical birth')
    if exact and ((actual['work_id'], actual['assignment_epoch'], actual_revision) != (work, epoch, revision)
                  or actual['program_loading']):
        raise DataflowError('FENCED', 'Worker changed while storage pause was in flight')
    return actual


def _generation(db, purpose):
    from .recovery_generations import current
    actual = current(db, purpose['action_id'])
    if actual != dict(action_id=purpose['action_id'], confirmed_commit_id=purpose['confirmed_commit_id'],
                      revision=purpose['expected_revision']):
        raise DataflowError('FENCED', 'Storage pause no longer names the current proved recovery generation')


def _read(db, fence, action_id, pause_id, bounds):
    key = pause_key(action_id, pause_id)
    row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
    if row is None or len(row[0].encode()) > min(bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('FENCED', 'Storage pause purpose is missing or exceeds its original bound')
    value = json.loads(row[0])
    if (value.get('schema'), value.get('action_id'), value.get('pause_id'), value.get('fence')) != (
            _SCHEMA, action_id, pause_id, fence):
        raise DataflowError('FENCED', 'Storage pause changed its original purpose')
    return key, value


def _write(db, key, value, bounds):
    raw = document(value, min(bounds.max_state_bytes, bounds.max_control_bytes)).decode()
    db.execute('UPDATE runtime_sources SET document=?,checkpoint_pause_action=? WHERE action_id=?',
               (raw, None if value['closed'] else value['action_id'], key))


def begin(journal, fence, action_id, *, pause_id, expected_revision, confirmed_commit_id, bindings, bounds):
    _digest(confirmed_commit_id)
    key = pause_key(action_id, pause_id)
    if (type(expected_revision) is not int or not 0 < expected_revision < 2**63
            or not isinstance(bindings, (tuple, list)) or len(bindings) > bounds.max_partitions
            or any(type(binding) is not tuple or len(binding) != 5 for binding in bindings)
            or len({binding[0] for binding in bindings}) != len(bindings)):
        raise DataflowError('INVALID_CONTRACT', 'Storage pause needs a bounded unique original participant set')
    bindings = sorted(bindings, key=lambda binding: binding[0])
    for allocation, boot, work, epoch, revision in bindings:
        identifier(allocation)
        identifier(boot)
        if (type(revision) is not int or not 0 < revision < 2**63
                or (work is None) != (epoch is None)
                or epoch is not None and (type(epoch) is not int or not 0 < epoch < 2**63)):
            raise DataflowError('INVALID_CONTRACT', 'Storage participant revision/work pair is invalid')
        if work is not None:
            _digest(work)
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    sealed = load_sealed_plan(journal.directory, action_id, _max_carrier_bytes=bounds.max_control_bytes)
    store_id = sealed['physical'].policy.store_id
    with journal.execution_guard(fence) as db:
        migrate(db)
        from .checkpoint_plans import _check
        _check(db, action_id, sealed['facts'])
        attempt, _ = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        value = dict(schema=_SCHEMA, action_id=action_id, pause_id=pause_id, fence=fence,
            attempt=attempt, expected_revision=expected_revision, confirmed_commit_id=confirmed_commit_id,
            bindings=[list(binding) for binding in bindings], store_id=store_id,
            driver=None, resumed={}, closed=False)
        _generation(db, value)
        for binding in bindings:
            _check_binding(db, binding, value)
        old = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
        if old is not None:
            previous = json.loads(old[0])
            if previous['closed'] or {**previous, 'driver': None, 'resumed': {}} != value:
                raise DataflowError('FENCED', 'Storage pause identity is immutable and cannot be reopened')
            return key
        if db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_pause_action=?', (action_id,)).fetchone():
            raise DataflowError('CAPACITY_PENDING', 'Original action already owns a storage pause')
        limit = db.execute("SELECT json_extract(document,'$.limits.max_artifacts') FROM runtime_identity").fetchone()[0]
        if db.execute('SELECT count(*) FROM runtime_sources').fetchone()[0] >= limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Original purpose registry exceeds its artifact bound')
        raw = document(value, min(bounds.max_state_bytes, bounds.max_control_bytes)).decode()
        db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_pause_action) VALUES (?,?,?)',
                   (key, raw, action_id))
        return key


def _facts(db, facts, purpose, *, binding, bounds):
    facts = thaw_json(decode_checkpoint_storage_facts(facts, bounds=bounds))
    from demiflow.execution.storage.lease import journal_identity
    protocol = db.execute('SELECT device,inode,eligible,identity_json FROM runtime_dataflow_gc_protocol').fetchone()
    if (facts['pause_id'] != purpose['pause_id'] or facts['store_id'] != purpose['store_id']
            or protocol is None or not protocol[2]
            or tuple(facts['lease_identity']) != journal_identity(protocol)):
        raise DataflowError('FENCED', 'Storage observation differs from its original published-object inode')
    for item in facts['staging']:
        row = db.execute('SELECT store_id,device,inode,worker_origin,publication,checkpoint_cut_key '
            'FROM runtime_dataflow_staging WHERE reservation_id=? AND NOT EXISTS '
            '(SELECT 1 FROM runtime_dataflow_settlements WHERE reservation_id=runtime_dataflow_staging.reservation_id)',
            (item['reservation_id'],)).fetchone()
        origin = None if binding is None else json.dumps(binding[:4], separators=(',', ':'))
        if (row is None or row[:3] != (facts['store_id'], item['device'], item['inode'])
                or row[3] != origin or row[4] is not None or row[5] is not None):
            raise DataflowError('FENCED', 'Only original unpromoted ordinary scratch may survive storage pause')
    return facts


def record(journal, fence, action_id, *, pause_id, binding, facts, bounds):
    with journal.execution_guard(fence) as db:
        key, value = _read(db, fence, action_id, pause_id, bounds)
        if value['closed']:
            raise DataflowError('FENCED', 'Storage pause is already closed')
        _generation(db, value)
        if binding is not None:
            _check_binding(db, binding, value)
        facts = _facts(db, facts, value, binding=binding, bounds=bounds)
        observation = dict(pause_id=pause_id, state='paused', facts=facts)
        raw = document(observation, min(bounds.max_control_bytes, bounds.max_state_bytes)).decode()
        if binding is None:
            if value['driver'] not in (None, observation):
                raise DataflowError('FENCED', 'Driver storage observation changed')
            value['driver'] = observation
            _write(db, key, value, bounds)
        else:
            old = db.execute('SELECT checkpoint_storage_pause FROM runtime_worker_bindings WHERE allocation_id=?',
                             (binding[0],)).fetchone()[0]
            if old not in (None, raw):
                raise DataflowError('FENCED', 'Worker storage observation changed')
            db.execute('UPDATE runtime_worker_bindings SET checkpoint_storage_pause=? WHERE allocation_id=?', (raw, binding[0]))
        return facts


def participant(journal, fence, action_id, *, pause_id, allocation_id, bounds):
    with journal._connection() as db:
        _, value = _read(db, fence, action_id, pause_id, bounds)
        selected = [tuple(binding) for binding in value['bindings'] if binding[0] == allocation_id]
        if len(selected) != 1:
            raise DataflowError('FENCED', 'Worker is outside the original storage pause')
        return selected[0]


def end(journal, fence, action_id, *, pause_id, binding, facts, bounds):
    """Called only after the original store actually reacquired its inode.

    Natural completion may change the current logical work while a pause is in
    flight. The same physical birth can clean up that original pause; it gains
    no old-work permission and cannot turn that stale pause into a GC proof.
    """
    with journal.execution_guard(fence) as db:
        key, value = _read(db, fence, action_id, pause_id, bounds)
        if binding is not None:
            _check_binding(db, binding, value, exact=False)
        if value['closed']:
            facts = thaw_json(decode_checkpoint_storage_facts(facts, bounds=bounds))
            expected = value['driver']['facts'] if binding is None else value['resumed'].get(binding[0])
            if expected != facts:
                raise DataflowError('FENCED', 'Completed resume receipt cannot be replaced')
            return True
        facts = _facts(db, facts, value, binding=binding, bounds=bounds)
        observation = dict(pause_id=pause_id, state='resumed', facts=facts)
        if binding is None:
            previous = value['driver']
            if previous is not None and previous['facts'] != facts:
                raise DataflowError('FENCED', 'Resumed driver differs from its original physical observation')
            value['driver'] = observation
        else:
            previous = db.execute('SELECT checkpoint_storage_pause FROM runtime_worker_bindings WHERE allocation_id=?',
                                  (binding[0],)).fetchone()[0]
            if previous is not None:
                previous = json.loads(previous)
                if previous['pause_id'] != pause_id or previous['facts'] != facts:
                    raise DataflowError('FENCED', 'Resumed worker differs from its original physical observation')
            db.execute('UPDATE runtime_worker_bindings SET checkpoint_storage_pause=? WHERE allocation_id=?',
                       (document(observation).decode(), binding[0]))
            value['resumed'][binding[0]] = facts
        complete = value['driver'] is not None and value['driver']['state'] == 'resumed'
        for original in value['bindings']:
            row = db.execute('SELECT checkpoint_storage_pause FROM runtime_worker_bindings WHERE allocation_id=?',
                             (original[0],)).fetchone()
            saved = json.loads(row[0]) if row and row[0] else None
            complete = complete and saved is not None and saved['pause_id'] == pause_id and saved['state'] == 'resumed'
        value['closed'] = bool(complete)
        _write(db, key, value, bounds)
        if complete:
            for original in value['bindings']:
                db.execute('UPDATE runtime_worker_bindings SET checkpoint_storage_pause=NULL WHERE allocation_id=?', (original[0],))
        return bool(complete)


def require_unpaused(db, action_id):
    # The action-purpose row closes admission from begin, including the time
    # before any quiesced reply. It is not a statement that the worker exited.
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}
    if ('checkpoint_pause_action' in columns and db.execute(
            'SELECT 1 FROM runtime_sources WHERE checkpoint_pause_action=?', (action_id,)).fetchone()):
        raise DataflowError('CAPACITY_PENDING', 'Original action storage pause blocks new publication/work')


def require_publication_open(db, binding):
    if binding is not None:
        row = worker_binding(db, binding[0])
        if row is None:
            raise DataflowError('FENCED', 'Publication lost its original worker')
        require_unpaused(db, row[1]['action_id'])
    elif ('checkpoint_pause_action' in {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}
          and db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_pause_action IS NOT NULL LIMIT 1').fetchone()):
        # The trusted legacy driver staging call has no action field. All
        # stores share this run's inode; it cannot create a new writer during
        # any active exclusive handoff. Existing settlement remains allowed.
        raise DataflowError('CAPACITY_PENDING', 'Original driver storage pause blocks new publication')
