"""Durable chunk responsibility in the original run transaction.

The original artifact budget remains the only physical-byte charge. A scope's
unused sealed peak is an indexed obligation, not a second allocation or a disk
usage report. Helpers here never execute source code or decide placement.
"""
from __future__ import annotations

from dataclasses import dataclass
import json

from demiflow.execution.contracts.dataflow import ArtifactCommand, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import document, identity


def migrate(db):
    """Add only indexed custody facts; old objects receive no inferred scope."""
    from .schema import execute_schema
    execute_schema(db, '''
      CREATE TABLE IF NOT EXISTS runtime_artifact_scopes (
        scope_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, domain_id TEXT NOT NULL,
        split_ordinal INTEGER NOT NULL, chunk_ordinal INTEGER NOT NULL, start_document TEXT NOT NULL,
        physical_digest TEXT NOT NULL, capability_digest TEXT NOT NULL, peak_bytes INTEGER NOT NULL,
        unused_bytes INTEGER NOT NULL, ceiling INTEGER NOT NULL, status TEXT NOT NULL,
        revision INTEGER NOT NULL, chunk_document TEXT,
        UNIQUE(action_id,domain_id,split_ordinal,chunk_ordinal));
      CREATE INDEX IF NOT EXISTS artifact_scope_domain ON runtime_artifact_scopes(action_id,domain_id,status);
      CREATE TABLE IF NOT EXISTS runtime_artifact_scope_producers (
        scope_id TEXT NOT NULL, stage_id TEXT NOT NULL, worker_origin TEXT, owner TEXT,
        status TEXT NOT NULL, transfer_operation_id TEXT,
        birth_index INTEGER NOT NULL DEFAULT 0, resume_commit_id TEXT, resume_revision INTEGER,
        PRIMARY KEY(scope_id,stage_id,birth_index));
      CREATE INDEX IF NOT EXISTS artifact_scope_producer_origin ON runtime_artifact_scope_producers(worker_origin,scope_id);
      CREATE TABLE IF NOT EXISTS runtime_artifact_scope_members (
        scope_id TEXT NOT NULL, store_id TEXT NOT NULL, digest TEXT NOT NULL, key TEXT NOT NULL,
        owner TEXT NOT NULL, worker_origin TEXT NOT NULL, bytes INTEGER NOT NULL, charge_id TEXT NOT NULL,
        transferred INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL,
        PRIMARY KEY(scope_id,store_id,digest,key,owner));
      CREATE INDEX IF NOT EXISTS artifact_scope_object ON runtime_artifact_scope_members(store_id,digest,scope_id);
      CREATE INDEX IF NOT EXISTS artifact_scope_member_owner ON runtime_artifact_scope_members(digest,store_id,key,owner,status);
    ''')
    producer_columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_artifact_scope_producers)')}
    if 'birth_index' not in producer_columns:
        # One atomic table migration preserves every original producer field.
        # Read-only journal connections never execute this schema migration.
        limited = False
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_identity'").fetchone():
            row = db.execute('SELECT document FROM runtime_identity').fetchone()
            if row is not None:
                maximum = json.loads(row[0])['limits']['max_control_bytes'] // db.execute('PRAGMA page_size').fetchone()[0]
                if db.execute('PRAGMA max_page_count=' + str(maximum)).fetchone()[0] > maximum:
                    raise ExecutionBudgetExceeded('max_control_bytes', 'Original journal cannot fit its bounded producer migration')
                limited = True
        db.execute('SAVEPOINT chunk_producer_births')
        try:
            db.execute('CREATE TABLE artifact_scope_producers_migration ('
                'scope_id TEXT NOT NULL,stage_id TEXT NOT NULL,worker_origin TEXT,owner TEXT,'
                'status TEXT NOT NULL,transfer_operation_id TEXT,birth_index INTEGER NOT NULL DEFAULT 0,'
                'resume_commit_id TEXT,resume_revision INTEGER,PRIMARY KEY(scope_id,stage_id,birth_index))')
            db.execute('INSERT INTO artifact_scope_producers_migration '
                '(scope_id,stage_id,worker_origin,owner,status,transfer_operation_id) '
                'SELECT scope_id,stage_id,worker_origin,owner,status,transfer_operation_id '
                'FROM runtime_artifact_scope_producers')
            db.execute('DROP TABLE runtime_artifact_scope_producers')
            db.execute('ALTER TABLE artifact_scope_producers_migration RENAME TO runtime_artifact_scope_producers')
            db.execute('CREATE INDEX artifact_scope_producer_origin '
                'ON runtime_artifact_scope_producers(worker_origin,scope_id)')
        except BaseException as exc:
            # SQLITE_FULL may already have rolled back the whole transaction.
            if db.in_transaction:
                db.execute('ROLLBACK TO chunk_producer_births')
                db.execute('RELEASE chunk_producer_births')
            import sqlite3
            if limited and getattr(exc, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                raise ExecutionBudgetExceeded('max_control_bytes', 'Original journal cannot fit its bounded producer migration') from exc
            raise
        db.execute('RELEASE chunk_producer_births')
    db.execute("CREATE UNIQUE INDEX IF NOT EXISTS artifact_scope_active_producer "
        "ON runtime_artifact_scope_producers(scope_id,stage_id) WHERE status!='retired'")
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS artifact_scope_producer_birth '
        'ON runtime_artifact_scope_producers(scope_id,worker_origin) WHERE worker_origin IS NOT NULL')
    member_columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_artifact_scope_members)')}
    for name in ('takeover_operation_id', 'takeover_commit_id'):
        if name not in member_columns:
            db.execute('ALTER TABLE runtime_artifact_scope_members ADD COLUMN ' + name + ' TEXT')
    db.execute('CREATE TABLE IF NOT EXISTS runtime_artifact_scope_roots '
               '(scope_id TEXT NOT NULL,owner TEXT NOT NULL,root_document TEXT NOT NULL,operation_id TEXT NOT NULL,'
               'PRIMARY KEY(scope_id,owner))')
    closure_columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_artifact_closures)')}
    if 'allocation_scope_id' not in closure_columns:
        db.execute('ALTER TABLE runtime_artifact_closures ADD COLUMN allocation_scope_id TEXT')
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_dataflow_staging)')}
    for name in ('allocation_scope_id', 'physical_proof'):
        if name not in columns:
            db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN ' + name + ' TEXT')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_staging_scope ON runtime_dataflow_staging(allocation_scope_id,reservation_id) '
               'WHERE allocation_scope_id IS NOT NULL')
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_dataflow_gc)')}
    for name, declaration in (('mode', "TEXT NOT NULL DEFAULT 'run_exclusive'"),
                              ('allocation_scope_id', 'TEXT'), ('root_revision', 'INTEGER'),
                              ('physical_proof', 'TEXT')):
        if name not in columns:
            db.execute('ALTER TABLE runtime_dataflow_gc ADD COLUMN ' + name + ' ' + declaration)
    db.execute('CREATE INDEX IF NOT EXISTS artifact_gc_scope ON runtime_dataflow_gc(allocation_scope_id,status)')


@dataclass(frozen=True)
class _Admission:
    action_id: str
    physical: object
    facts: dict
    proposal: dict
    proof: dict
    resume: object = None


def prepare(journal, *, allocation_scope_id, scope_proposal, binding, physical_proof,
            reservation_id, store_id):
    """Load the original bounded sealed proof before entering the SQL writer."""
    if allocation_scope_id is None:
        if scope_proposal is not None or physical_proof is not None:
            raise DataflowError('INVALID_CONTRACT', 'Chunk proof requires its original scope')
        return None
    if type(binding) is not tuple or len(binding) != 5 or binding[2] is None:
        raise DataflowError('FENCED', 'Only original assigned work can create chunk storage')
    with journal._connection() as db:
        row = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?',
                         (binding[0],)).fetchone()
        old = db.execute('SELECT action_id,domain_id,split_ordinal,chunk_ordinal,start_document '
                         'FROM runtime_artifact_scopes WHERE scope_id=?', (allocation_scope_id,)).fetchone()
    if row is None or row[0] != binding[4]:
        raise DataflowError('FENCED', 'Chunk staging lacks its current original binding')
    action_id = json.loads(row[1])['action_id']
    if scope_proposal is None:
        if old is None or old[0] != action_id:
            raise DataflowError('FENCED', 'Chunk scope has no original source proposal')
        proposal = dict(domain_id=old[1], split_ordinal=old[2], chunk_ordinal=old[3], start=json.loads(old[4]))
    else:
        proposal = thaw_json(scope_proposal)
    ArtifactCommand(reservation_id, 'begin_staging', None, store_id, 1,
                    allocation_scope_id=allocation_scope_id, scope_proposal=proposal)
    if any(type(proposal[name]) is not int or not 0 <= proposal[name] < 2**63
           for name in ('split_ordinal', 'chunk_ordinal')):
        raise DataflowError('INVALID_CONTRACT', 'Chunk scope coordinates exceed int63')
    if not isinstance(physical_proof, dict):
        raise DataflowError('FENCED', 'Chunk staging needs its actual held physical owner proof')
    proof = json.loads(document(physical_proof, 65536))
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    sealed = load_execution_plan(journal.directory, action_id,
        _max_carrier_bytes=journal.recovery_identity()['limits']['max_control_bytes'])
    physical = sealed.get('physical')
    if physical is None or physical.schema not in ('demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9') or not physical.chunk_policies:
        raise DataflowError('FENCED', 'Chunk staging requires the original sealed chunk plan')
    from .chunk_recovery import prepare_resume
    resume = prepare_resume(journal, action_id, allocation_scope_id, physical, binding, proposal)
    return _Admission(action_id, physical, sealed['facts'], proposal, proof, resume)


def _physical_proof(journal, db, context, *, store_id, reservation_id, inode):
    from .artifact_domains import reclamation_binding, require_collector
    binding = reclamation_binding(db, store_id=store_id)
    proof = context.proof
    _staging_proof(binding, proof, store_id=store_id, reservation_id=reservation_id, inode=inode[1])
    require_collector(journal, db, binding=binding, store_id=store_id,
                      host_id=proof['creator_host'], action_id=context.action_id)
    return binding


def _staging_proof(binding, proof, *, store_id, reservation_id, inode):
    if set(proof) != {'schema', 'capability_digest', 'lock_domain', 'owner_inode', 'owner_version', 'creator_host'}:
        raise DataflowError('INVALID_CONTRACT', 'Staging physical proof fields differ')
    lock_domain = identity(['artifact-lock-domain-v1', binding['reclamation_protocol'],
                             list(binding['root_identity']['root_v2'])])
    if (proof['schema'] != 'demiflow.staging_owner_proof.v1'
            or proof['capability_digest'] != binding['capability_digest']
            or proof['lock_domain'] != lock_domain
            or type(proof['owner_inode']) is not int or not 0 <= proof['owner_inode'] < 2**63
            or proof['owner_inode'] != inode
            or proof['creator_host'] not in binding['root_identity']['host_ids']
            or proof['owner_version'] != identity(['staging-owner-v1', lock_domain, store_id,
                                                   reservation_id, proof['owner_inode']])):
        raise DataflowError('FENCED', 'Staging physical proof differs from its original capability')


def recovered_staging(journal, db, reservation_id):
    """Recheck actual owner EX and its original domain before any recovery refund."""
    from .artifact_domains import reclamation_binding, require_collector, _pairs
    from demiflow.execution.storage.staging import staging_claim_here
    row = db.execute('SELECT CASE WHEN length(CAST(store_id AS BLOB))<=128 THEN store_id END,'
        'CASE WHEN length(CAST(allocation_scope_id AS BLOB))<=128 THEN allocation_scope_id END,inode,'
        'CASE WHEN length(CAST(physical_proof AS BLOB))<=65536 THEN physical_proof END '
        'FROM runtime_dataflow_staging WHERE reservation_id=? AND allocation_scope_id IS NOT NULL',
        (reservation_id,)).fetchone()
    if row is None:
        return  # Original unscoped recovery retains its existing local inode rules.
    store_id, scope, inode, raw = row
    if any(value is None for value in row):
        raise DataflowError('FENCED', 'Scoped staging recovery lost its bounded original physical proof')
    binding = reclamation_binding(db, store_id=store_id)
    original = json.loads(raw, object_pairs_hook=_pairs)
    if type(original) is not dict:
        raise DataflowError('FENCED', 'Scoped staging recovery has no original physical proof')
    observed = thaw_json(staging_claim_here(journal.directory / '.dataflow-store',
                                          store_id=store_id, reservation_id=reservation_id))
    _staging_proof(binding, original, store_id=store_id, reservation_id=reservation_id, inode=inode)
    _staging_proof(binding, observed, store_id=store_id, reservation_id=reservation_id, inode=inode)
    if any(original[name] != observed[name] for name in original if name != 'creator_host'):
        raise DataflowError('FENCED', 'Staging recovery changed its original global owner identity')
    # The current actual collector can differ from the first writer. Its own
    # original host/domain fact must still exist in this exact refund transaction.
    require_collector(journal, db, binding=binding, store_id=store_id,
                      host_id=observed['creator_host'], allocation_scope_id=scope)


def begin(journal, db, context, *, allocation_scope_id, reservation_id, store_id, inode,
          binding, origin, size, ceiling, checkpoint):
    """Authenticate source/current work and consume L before the same U charge."""
    from demiflow.execution.contracts.dataflow_codec import (
        compute_chunk_allocation_scope_id, compute_whole_work_id, compute_chunk_work_id)
    physical, proposal = context.physical, context.proposal
    marker = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                         (context.action_id + '-dataflow-sealed',)).fetchone()
    if marker is None or json.loads(marker[0]) != context.facts:
        raise DataflowError('FENCED', 'Original chunk plan changed before admission')
    actual = json.loads(db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                                  (binding[0],)).fetchone()[0])
    if actual['action_id'] != context.action_id:
        raise DataflowError('FENCED', 'Scope belongs to another original action')
    run_id = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['run_id']
    domain, split_no, chunk_no = (proposal[name] for name in ('domain_id', 'split_ordinal', 'chunk_ordinal'))
    policy = physical.chunk_policies.get(domain)
    if (policy is None or policy.handoff_mode != 'durable_incremental' or store_id != physical.policy.store_id
            or ceiling != physical.bounds.max_spill_bytes or split_no >= len(policy.source_split_ids)
            or allocation_scope_id != compute_chunk_allocation_scope_id(run_id, context.action_id, domain, split_no, chunk_no)):
        raise DataflowError('FENCED', 'Chunk scope differs from its sealed original domain')
    split = next(item for item in physical.splits if item.split_id == policy.source_split_ids[split_no])
    stage = next((item for item in physical.stages if actual['partition_id'] in item.partitions), None)
    if stage is None or not set(stage.occurrences) & set(policy.occurrences):
        raise DataflowError('FENCED', 'Chunk producer is outside the original domain')
    source = split.source_id in stage.occurrences
    expected = (compute_whole_work_id(context.action_id, physical.plan_revision, stage.stage_id, actual['partition_id'])
                if source else compute_chunk_work_id(context.action_id, physical.plan_revision, stage.stage_id,
                    actual['partition_id'], domain, split_no, chunk_no))
    if binding[2] != expected:
        raise DataflowError('FENCED', 'Chunk storage differs from its original stage work')
    if source:
        owned = tuple(item for item in physical.splits if item.source_id == split.source_id)
        if stage.partitions[owned.index(split) % len(stage.partitions)] != actual['partition_id']:
            raise DataflowError('FENCED', 'Source work does not own the original split')
    capability = _physical_proof(journal, db, context, store_id=store_id, reservation_id=reservation_id, inode=inode)
    start_raw = document(proposal['start'], physical.bounds.max_control_bytes).decode()
    if proposal['start']['split_id'] != split.split_id or proposal['start']['end_of_input']:
        raise DataflowError('FENCED', 'Chunk source proposal has no live original cursor')
    original = db.execute('SELECT physical_digest,capability_digest,start_document,peak_bytes,ceiling,status '
                          'FROM runtime_artifact_scopes WHERE scope_id=?', (allocation_scope_id,)).fetchone()
    if original is None:
        if not source or checkpoint is not None:
            raise DataflowError('FENCED', 'Only the original source creates a building scope')
        if chunk_no == 0:
            expected_start = dict(split_id=split.split_id, offset=thaw_json(split.start_cursor), next_sequence=0,
                                  end_of_input=False, lease_ref=None, pending_refs=[])
        else:
            previous = db.execute('SELECT chunk_document FROM runtime_artifact_scopes WHERE action_id=? '
                'AND domain_id=? AND split_ordinal=? AND chunk_ordinal=?',
                (context.action_id, domain, split_no, chunk_no - 1)).fetchone()
            if previous is None or previous[0] is None:
                raise DataflowError('FENCED', 'Building scope cannot skip its original sealed predecessor')
            expected_start = json.loads(previous[0])['end_cursor']
        if proposal['start'] != expected_start:
            raise DataflowError('FENCED', 'Building scope changed its original continuous source cursor')
        active = db.execute("SELECT count(*) FROM runtime_artifact_scopes WHERE action_id=? AND domain_id=? AND status!='settled'",
                            (context.action_id, domain)).fetchone()[0]
        if active >= policy.max_pending_chunks:
            raise DataflowError('CAPACITY_PENDING', 'Original durable domain window is full', retryable=True)
        nonchunk = sum(ex.storage_bytes for ex in physical.exchanges if ex.chunk_domain_id is None)
        domains = sum(item.max_pending_chunks * item.max_chunk_spill_bytes for item in physical.chunk_policies.values())
        if physical.residency.required_spill_bytes - nonchunk - domains != physical.checkpoint_storage_bytes:
            raise DataflowError('FENCED', 'Original domain and next-cut storage proof differs')
        plan_key = identity(['checkpoint-plan-reservation-v1', run_id, context.action_id, physical.plan_id])
        plan = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_plan_key=?',
                          (plan_key, plan_key)).fetchone()
        if plan is None or json.loads(plan[0])['reserved_bytes'] != physical.checkpoint_storage_bytes:
            raise DataflowError('FENCED', 'Chunk source requires its original admitted next-cut P')
        if db.execute('SELECT count(*) FROM runtime_artifact_scopes').fetchone()[0] >= 100000:
            raise DataflowError('BUDGET_EXCEEDED', 'Scope metadata exceeds original journal bound')
        total = journal._storage_usage(db)
        ceiling_now = min(ceiling, json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']['max_scratch_bytes'])
        from .checkpoint_plans import remaining
        if total + unused(db) + remaining(db) + policy.max_chunk_spill_bytes > ceiling_now:
            raise ExecutionBudgetExceeded('max_scratch_bytes', 'Original run cannot admit another complete chunk peak')
        db.execute('INSERT INTO runtime_artifact_scopes VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)',
            (allocation_scope_id, context.action_id, domain, split_no, chunk_no, start_raw, physical.plan_id,
             capability['capability_digest'], policy.max_chunk_spill_bytes, policy.max_chunk_spill_bytes,
             ceiling, 'building', 1))
        # Register future stage obligations now. A source's early retirement
        # cannot erase the still-unassigned downstream responsibility.
        for member in physical.stages:
            if set(member.occurrences) & set(policy.occurrences):
                db.execute("INSERT INTO runtime_artifact_scope_producers(scope_id,stage_id,status) VALUES (?,?,'unassigned')",
                           (allocation_scope_id, member.stage_id))
        journal._storage_usage(db)  # Validate original U + L + remaining P exactly once.
    elif original[:5] != (physical.plan_id, capability['capability_digest'], start_raw, policy.max_chunk_spill_bytes, ceiling):
        raise DataflowError('FENCED', 'Immutable chunk scope changed')
    elif original[5] == 'settled':
        raise DataflowError('FENCED', 'Chunk scope is not open to this original producer')
    owner = identity(['work-completion-owner-v1', run_id, context.action_id, *binding[:4]])
    producer = db.execute('SELECT worker_origin,owner,status FROM runtime_artifact_scope_producers '
                          'WHERE scope_id=? AND stage_id=? ORDER BY birth_index DESC LIMIT 1',
                          (allocation_scope_id, stage.stage_id)).fetchone()
    if producer == (None, None, 'unassigned'):
        if original is not None and original[5] != 'sealed' and not source:
            raise DataflowError('FENCED', 'Consumer requires its original sealed source scope')
        db.execute("UPDATE runtime_artifact_scope_producers SET worker_origin=?,owner=?,status='live' "
                   "WHERE scope_id=? AND stage_id=? AND status='unassigned'",
                   (origin, owner, allocation_scope_id, stage.stage_id))
    elif producer != (origin, owner, 'live'):
        if producer is not None and producer[:2] == (origin, owner):
            raise DataflowError('FENCED', 'Original producer is retiring or has already retired')
        from .chunk_recovery import adopt_resume
        adopt_resume(journal, db, context, scope_id=allocation_scope_id,
                     stage_id=stage.stage_id, origin=origin, owner=owner)
    status = db.execute('SELECT status FROM runtime_artifact_scopes WHERE scope_id=?',
                        (allocation_scope_id,)).fetchone()[0]
    if status not in ('building', 'sealed') or (not source and status != 'sealed'):
        raise DataflowError('FENCED', 'Chunk scope is not open to this original producer')
    if checkpoint is None:
        consume(db, allocation_scope_id, size)
    return document(context.proof, 65536).decode()


def consume(db, scope_id, amount):
    row = db.execute('SELECT unused_bytes,status FROM runtime_artifact_scopes WHERE scope_id=?', (scope_id,)).fetchone()
    if row is None or row[1] not in ('building', 'sealed'):
        raise DataflowError('FENCED', 'Original chunk responsibility is closed')
    if not amount:
        return
    if row[0] < amount:
        raise ExecutionBudgetExceeded('artifact_staging_bytes', 'Original sealed chunk peak is exhausted')
    db.execute('UPDATE runtime_artifact_scopes SET unused_bytes=unused_bytes-? WHERE scope_id=?', (amount, scope_id))


def restore_unused(db, scope_id, amount):
    """Only actual staging refund or physical GC restores open scope headroom."""
    if not amount or scope_id is None:
        return
    row = db.execute('SELECT unused_bytes,peak_bytes,status FROM runtime_artifact_scopes WHERE scope_id=?', (scope_id,)).fetchone()
    if row is None:
        raise DataflowError('FENCED', 'Original chunk responsibility is missing')
    if row[2] in ('building', 'sealed'):
        if row[0] + amount > row[1]:
            raise DataflowError('FENCED', 'Chunk responsibility refund exceeds its original peak')
        db.execute('UPDATE runtime_artifact_scopes SET unused_bytes=unused_bytes+? WHERE scope_id=?', (amount, scope_id))


def unused(db):
    """Read L only; it is not a second physical-byte charge."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_artifact_scopes'").fetchone():
        return 0  # Historical reads do not invent scope responsibilities.
    value = db.execute('SELECT coalesce(sum(unused_bytes),0) FROM runtime_artifact_scopes').fetchone()[0]
    if type(value) is not int or not 0 <= value < 2**63:
        raise DataflowError('INVALID_CONTRACT', 'Chunk responsibility index exceeds int63')
    return value


def retain_produced(journal, db, scope_id, origin, ref, charge_id):
    """Protect every actual intermediate object before a final root exists."""
    producer = db.execute('SELECT owner,status FROM runtime_artifact_scope_producers WHERE scope_id=? AND worker_origin=?',
                          (scope_id, origin)).fetchone()
    if producer is None or producer[1] not in ('live', 'retiring'):
        raise DataflowError('FENCED', 'Scope settlement has no original producer responsibility')
    if db.execute('SELECT count(*) FROM runtime_artifact_scope_members').fetchone()[0] >= 100000:
        raise DataflowError('BUDGET_EXCEEDED', 'Scope membership exceeds the original journal bound')
    db.execute('INSERT OR IGNORE INTO runtime_artifact_scope_members '
               '(scope_id,store_id,digest,key,owner,worker_origin,bytes,charge_id,transferred,status) '
               "VALUES (?,?,?,?,?,?,?,?,0,'live')",
               (scope_id, ref.store_id, ref.digest, ref.key, producer[0], origin, ref.size_bytes, charge_id))
    journal._closure_owner(db, ref.store_id, ref.digest, ref.key, producer[0])


def has_owner(db, key):
    """One root release cannot remove another still-live scope/producer role."""
    return db.execute("SELECT 1 FROM runtime_artifact_scope_members WHERE digest=? AND store_id=? AND key=? AND owner=? "
                      "AND status='live' LIMIT 1", key).fetchone() is not None
