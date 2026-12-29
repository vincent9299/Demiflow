"""Exact previous Sender coverage, independent of any new share or request."""
from contextlib import contextmanager
import json
import sqlite3

import pytest

from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.execution.journal.child_process_facts import cover_allocation, initialize, inventory_in_transaction

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import RequestSenderBinding, worker_request_sender_id
from demiflow.execution.journal.request_sender_history import record_admission, prior_senders_exited


BOUNDS = resolve_runtime_policy({}, {}, provider='local')[1]


class Journal:
    def __init__(self):
        self.db = sqlite3.connect(':memory:', isolation_level=None)
        self.db.executescript('''
            CREATE TABLE runtime_identity(document TEXT);
            CREATE TABLE runtime_owner(attempt INTEGER, fence TEXT);
            INSERT INTO runtime_owner VALUES (1,'fence');
            CREATE TABLE execution_state(document TEXT);
            INSERT INTO runtime_identity VALUES ('{"run_id":"run","limits":{"max_control_bytes":8388608,"max_artifacts":1024}}');
            INSERT INTO execution_state VALUES ('{"attempt":1}');
            CREATE TABLE runtime_sources(action_id TEXT PRIMARY KEY, document TEXT);
            CREATE TABLE runtime_worker_bindings(allocation_id TEXT PRIMARY KEY, document TEXT);
            CREATE TABLE resource_scopes(scope_id TEXT PRIMARY KEY,run_id TEXT,document TEXT,state TEXT);
            CREATE TABLE resource_allocations(allocation_id TEXT PRIMARY KEY,scope_id TEXT,phase TEXT,cleanup TEXT,document TEXT,spec_hash TEXT);
        ''')

    @contextmanager
    def execution_guard(self, fence):
        assert fence == 'fence'
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield self.db
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    @contextmanager
    def _connection(self):
        try:
            yield self.db
        finally:
            self.db.rollback()

    def _check_maintenance_deadline(self):
        pass


def owner(journal, number):
    allocation, boot, action = f'worker-{number}', f'boot-{number}', f'action-{number}'
    plan, scope = str(number) * 64, 'df-' + str(number) * 64
    db = journal.db
    db.execute('INSERT INTO resource_scopes VALUES (?,?,?,?)', (scope, 'run', json.dumps(
        dict(scope_id=scope,run_id='run',authority_ref='fence',provider_binding={'provider':'test'},
             budget={'cpu_millis':1000,'memory_bytes':4096})), 'OPEN'))
    db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)', (action+'-dataflow-sealed', json.dumps(
        dict(schema='demiflow.dataflow_seal.v3',run_id='run',action_id=action,plan_id=plan))))
    observation = dict(allocation_id=allocation,provider_uid='provider-'+allocation,
        boot_id=boot,phase='RUNNING',cleanup='NONE',evidence_ref=None,observation='FRESH',
        observed_at_ms=1,observation_revision=1)
    # Explicit columns also work after the first admission migrates old tables.
    db.execute('INSERT INTO resource_allocations(allocation_id,scope_id,phase,cleanup,document,spec_hash) VALUES (?,?,?,?,?,?)',
        (allocation,scope,'RUNNING','NONE',json.dumps(observation),'b'*64))
    cover_allocation(db, run_id='run', attempt=1, fence='fence', action_id=action, allocation_id=allocation,
                     boot_id=boot, bounds=BOUNDS, prior_binding=None)
    db.execute('INSERT INTO runtime_worker_bindings VALUES (?,?)', (allocation,json.dumps(
        dict(work_id='a'*64,assignment_epoch=1,business_enabled=True,action_id=action,boot_id=boot,fence='fence'))))
    sender = worker_request_sender_id(run_id='run',quota_epoch=1,scope_id=scope,allocation_id=allocation,boot_id=boot)
    return RequestSenderBinding('run',1,'fence',action,sender,(allocation,boot),('p',),
                                work_id='a'*64,assignment_epoch=1,scope_id=scope)


def finish(journal):
    journal.db.execute("UPDATE runtime_owner SET attempt=2, fence='next'")
    for allocation, raw in journal.db.execute('SELECT allocation_id,request_sender FROM resource_allocations').fetchall():
        sender = json.loads(raw)
        census = inventory_in_transaction(journal.db, sender, bounds=BOUNDS, check_deadline=lambda: None)
        proof = dict(schema='demiflow.unit_exit_verification.v1', run_id='run', prior_attempt=1,
            scope_id=sender['scope_id'], allocation_id=allocation, boot_id=sender['boot_id'], spec_hash='b'*64,
            fence='next', exit_evidence_ref='original-exit', evidence_kind='complete_zero_intents',
            **{k:census[k] for k in ('inventory_revision','member_count','member_digest')})
        journal.db.execute("UPDATE resource_allocations SET phase='TERMINATED', cleanup='CONFIRMED', document="
            "json_set(document,'$.phase','TERMINATED','$.cleanup','CONFIRMED','$.evidence_ref','original-exit',"
            "'$.unit_exit_verification',json(?)) WHERE allocation_id=?", (json.dumps(proof),allocation))
    journal.db.execute("UPDATE resource_scopes SET state='CLOSED'")
    journal.db.execute('UPDATE execution_state SET document=?', ('{"attempt":2}',))


@pytest.fixture
def covered():
    journal = Journal()
    initialize(journal.db, 'run')
    for index in (1, 2):
        binding = owner(journal,index)
        record_admission(journal,'fence',binding,bounds=BOUNDS,provider_uid='provider-worker-'+str(index))
        record_admission(journal,'fence',binding,bounds=BOUNDS,provider_uid='provider-worker-'+str(index))
    finish(journal)
    try:
        yield journal
    finally:
        journal.db.close()


def test_every_action_and_birth_is_covered_once_then_original_exit_opens_recovery(covered):
    origin = json.loads(covered.db.execute("SELECT document FROM runtime_sources WHERE action_id='request-share-sender-origin'").fetchone()[0])
    assert origin['owners'] == 2 and origin['complete']
    assert prior_senders_exited(covered,bounds=BOUNDS,run_id='run',prior_attempt=1)
    assert not prior_senders_exited(covered,bounds=BOUNDS,run_id='run',prior_attempt=2)


@pytest.mark.parametrize('change', [
    "DELETE FROM resource_allocations WHERE allocation_id='worker-1'",
    "UPDATE resource_allocations SET request_sender=NULL WHERE allocation_id='worker-1'",
    "ALTER TABLE resource_allocations DROP COLUMN request_sender",
    "UPDATE resource_allocations SET cleanup='UNCONFIRMED' WHERE allocation_id='worker-1'",
    "UPDATE resource_allocations SET document=json_set(document,'$.evidence_ref','never-spawned:old') WHERE allocation_id='worker-1'",
    "UPDATE resource_allocations SET document=json_set(document,'$.provider_uid','another-provider') WHERE allocation_id='worker-1'",
    "UPDATE resource_allocations SET document=json_set(document,'$.boot_id','another-boot') WHERE allocation_id='worker-1'",
    "UPDATE resource_scopes SET document=json_set(document,'$.authority_ref','another-fence')",
    "UPDATE resource_scopes SET run_id='another-run'",
    "UPDATE resource_allocations SET request_sender=json_set(request_sender,'$.action_id','action-2') WHERE allocation_id='worker-1'",
    "UPDATE resource_allocations SET request_sender=json_set(request_sender,'$.attempt',2) WHERE allocation_id='worker-1'",
    "UPDATE runtime_sources SET document=json_set(document,'$.owners',1) WHERE action_id='request-share-sender-origin'",
    "UPDATE runtime_sources SET document=json_set(document,'$.schema','demiflow.request-share-sender-origin.v1') WHERE action_id='request-share-sender-origin'",
    "UPDATE runtime_sources SET document=json_set(document,'$.complete',json('false')) WHERE action_id='request-share-sender-origin'",
])
def test_missing_changed_or_unretired_sender_never_earns_recovery(covered,change):
    covered.db.execute(change)
    try:
        assert not prior_senders_exited(covered,bounds=BOUNDS,run_id='run',prior_attempt=1)
    except DataflowError as error:
        assert error.code in ('FENCED','INVALID_CONTRACT')


def test_failed_origin_write_rolls_back_owner_admission_and_coverage_together():
    journal = Journal()
    binding = owner(journal,1)
    journal.db.execute("CREATE TRIGGER refuse_origin BEFORE INSERT ON runtime_sources "
        "WHEN NEW.action_id='request-share-sender-origin' BEGIN SELECT RAISE(ABORT,'disk-full'); END")
    with pytest.raises(sqlite3.IntegrityError,match='disk-full'):
        record_admission(journal,'fence',binding,bounds=BOUNDS,provider_uid='provider-worker-1')
    assert not any(row[1]=='request_sender' for row in journal.db.execute('PRAGMA table_info(resource_allocations)'))
    assert journal.db.execute("SELECT 1 FROM runtime_sources WHERE action_id='request-share-sender-origin'").fetchone() is None
    journal.db.close()


def test_sender_evidence_is_bounded_before_json_decode(covered):
    covered.db.execute('UPDATE resource_allocations SET request_sender=? WHERE allocation_id=?', (' '*8192,'worker-1'))
    with pytest.raises(DataflowError, match='byte budget') as error:
        prior_senders_exited(covered,bounds=BOUNDS,run_id='run',prior_attempt=1)
    assert error.value.code == 'BUDGET_EXCEEDED'
