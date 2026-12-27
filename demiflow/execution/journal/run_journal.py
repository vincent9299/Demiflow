"""Run lifecycle journal: manifest, committed stages and explicit empty reset.

SQLite stores control-plane records; DatasetRef points at business data in Lance.
All mutations share the run's nonblocking writer lock. No arbitrary key/value API.
"""
from pathlib import Path
import json
import sqlite3
import time
import math
import os
import threading
from contextlib import contextmanager, ExitStack

from demiflow.execution.storage.artifacts import run_lock
from demiflow.execution.contracts.artifact import encoded
from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded




OBSERVATION_BYTES = 8192
OBSERVATION_TOTAL_BYTES = 8 * 1024**2
OBSERVATION_COUNT = min(4096, OBSERVATION_TOTAL_BYTES // OBSERVATION_BYTES)
_MAX_ARTIFACT_OWNERS = 16384
_NODE_STATES = {'pending', 'running', 'succeeded', 'failed', 'incomplete', 'reused'}
_TERMINAL_NODE_STATES = {'succeeded', 'failed', 'incomplete', 'reused'}


def _node_key(action_id, node_id, occurrence):
    if any(type(value) is not str or not 1 <= len(value) <= 64 for value in (action_id, node_id)):
        raise ValueError('Invalid node observation identity')
    if type(occurrence) is not int or not 0 <= occurrence < OBSERVATION_COUNT:
        raise ValueError('Invalid node occurrence')
    return action_id, node_id, occurrence


def _node_document(document):
    keys = {'sequence', 'state', 'rows_input', 'rows_output', 'calls', 'dropped', 'errors',
            'elapsed_s', 'timing_scope', 'group_members', 'evidence', 'detail', 'lifecycle',
            'plan_id', 'dag_id', 'plan_revision', 'occurrence_id'}
    if type(document) is not dict or set(document) - keys or not {'sequence', 'state'} <= document.keys():
        raise ValueError('Invalid node observation fields')
    if type(document['sequence']) is not int or not 0 <= document['sequence'] < 2**63 or document['state'] not in _NODE_STATES:
        raise ValueError('Invalid node sequence/state')
    scope = {'plan_id', 'dag_id', 'plan_revision', 'occurrence_id'}
    if scope.intersection(document):
        if not scope <= document.keys():
            raise ValueError('Incomplete native observation plan scope')
        for name in ('plan_id', 'dag_id', 'occurrence_id'):
            value = document[name]
            if type(value) is not str or len(value) != 64 or any(c not in '0123456789abcdef' for c in value):
                raise ValueError('Invalid native observation plan identity')
        revision = document['plan_revision']
        if type(revision) is not int or not 0 <= revision < 2**63:
            raise ValueError('Invalid native observation plan revision')
    for name in ('rows_input', 'rows_output', 'calls', 'dropped', 'errors'):
        value = document.get(name)
        if value is not None and (type(value) is not int or not 0 <= value < 2**63):
            raise ValueError('Invalid node counter')
    elapsed = document.get('elapsed_s')
    if elapsed is not None and (type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0):
        raise ValueError('Invalid node duration')
    if document.get('timing_scope', 'unknown') not in {'node', 'group', 'unknown'}:
        raise ValueError('Invalid timing scope')
    detail = document.get('detail', '')
    if type(detail) is not str or len(detail) > 1024:
        raise ValueError('Node detail exceeds budget')
    members = document.get('group_members', [])
    if type(members) is not list or len(members) > 128 or any(type(v) is not str or len(v) > 64 for v in members):
        raise ValueError('Invalid execution group members')
    lifecycle = document.get('lifecycle', {})
    if type(lifecycle) is not dict or set(lifecycle) - {'created', 'started', 'stopped', 'closed'} or any(v is not None and type(v) is not bool for v in lifecycle.values()):
        raise ValueError('Invalid lifecycle observation')
    evidence = document.get('evidence', [])
    if type(evidence) is not list or len(evidence) > 16:
        raise ValueError('Evidence reference budget exceeded')
    for item in evidence:
        if type(item) is not dict or set(item) != {'kind', 'resource', 'id'} or any(type(v) is not str or len(v) > 256 for v in item.values()):
            raise ValueError('Invalid native evidence reference')
    raw = encoded(document)
    if len(raw) > OBSERVATION_BYTES:
        raise ValueError('Node observation exceeds byte budget')
    return raw.decode()


def _pending_rollback(exc):
    """Whether a read-only open failed because a hot rollback journal awaits playback."""
    name = getattr(exc, 'sqlite_errorname', None)  # Python 3.11+
    if name is not None:
        return name == 'SQLITE_READONLY_ROLLBACK'
    return 'readonly database' in str(exc)


class RunJournal:
    def __init__(self, directory, *, attempt=None, _maintenance_deadline=None):
        if attempt is not None and (type(attempt) is not int or not 1 <= attempt <= 32):
            raise ValueError('Attempt must be 1..32')
        if (_maintenance_deadline is not None and
                (type(_maintenance_deadline) not in (int, float)
                 or not math.isfinite(_maintenance_deadline) or _maintenance_deadline <= 0)):
            raise ValueError('Maintenance deadline must be a finite monotonic time')
        self.directory = Path(directory)
        self.path = self.directory / 'run.sqlite'
        self.attempt = attempt
        self._pid = os.getpid()
        self._connection_lock = threading.RLock()
        self._reader_lock = threading.RLock()
        self._connections = None
        # Only stopped-execution commands construct a dedicated scoped instance.
        # Never install a temporary deadline on a live driver's shared journal.
        self._maintenance_deadline = _maintenance_deadline

    def _check_maintenance_deadline(self):
        deadline = self._maintenance_deadline
        if deadline is not None and time.monotonic() >= deadline:
            raise ExecutionConflict('Stopped execution maintenance deadline expired')

    @contextmanager
    def connection_scope(self):
        """Reuse at most one writer and one read-only connection for this owner.

        Each operation still ends its own transaction. In particular, readers
        never share the writer's uncommitted state or retain a polling snapshot.
        The driver must drain its callbacks before leaving this scope.
        """
        self._check_process()
        with self._connection_lock, self._reader_lock:
            if self._connections is not None:
                raise ExecutionConflict('Journal connection scope is already active')
            self._connections = {}
        try:
            yield self
        finally:
            self._check_process()
            with self._connection_lock, self._reader_lock:
                connections, self._connections = self._connections, None
                with ExitStack() as closing:
                    for db in connections.values():
                        closing.callback(db.close)

    def _check_process(self):
        # Check before acquiring a lock which another thread held at fork.
        if os.getpid() != self._pid:
            raise ExecutionConflict('Create a new RunJournal after fork')

    @contextmanager
    def _connection_access(self, write, deadline):
        # Native sinks can pull Arrow batches on a callback thread while the
        # publishing thread holds the writer transaction. Its read-only stop
        # polls must remain independent of the writer's Python lock as well.
        lock = self._connection_lock if write else self._reader_lock
        timeout = 1 if write else 5
        if deadline is not None:
            timeout = max(0, deadline - time.monotonic())
        if not lock.acquire(timeout=timeout):
            raise sqlite3.OperationalError('Timed out waiting for journal connection')
        try:
            yield
        finally:
            lock.release()

    @contextmanager
    def _connection(self, *, write=False, deadline=None):
        self._check_process()
        with self._connection_access(write, deadline):
            scoped = self._connections is not None
            db = self._connections.get(write) if scoped else None
            if db is None:
                db = self._connect() if write else self._open_reader()
                if scoped:
                    self._connections[write] = db
            if db.in_transaction:
                raise ExecutionConflict('Nested journal connection transaction')
            try:
                yield db
                # Multi-query reads use BEGIN for a coherent view. End that
                # snapshot before the next poll, also when the connection lives.
                if db.in_transaction:
                    db.rollback()
            except BaseException:
                if scoped:
                    self._connections.pop(write, None)
                db.close()
                raise
            finally:
                if not scoped:
                    db.close()

    @staticmethod
    def _modern(db):
        return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='attempts'").fetchone() is not None

    def _scope(self, db):
        if not self._modern(db):
            if self.attempt is not None:
                raise ValueError('Historical journal has no attempt contract')
            return '', ()
        state = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
        return ' WHERE attempt=?', (self.attempt or state['attempt'],)

    def _open_reader(self):
        """Open the journal read-only, after a dead writer's rollback if one is pending.

        A writer killed inside a transaction leaves a hot rollback journal. SQLite
        plays it back on the next open, which needs write access, so a read-only
        open is refused until some writable connection has done it.
        """
        uri = self.path.resolve().as_uri() + '?mode=ro'
        for rolled_back in (False, True):
            db = sqlite3.connect(uri, uri=True, timeout=5, check_same_thread=False, cached_statements=64)
            try:
                db.execute('PRAGMA cache_size=-2048')
                return db
            except sqlite3.OperationalError as exc:
                db.close()
                if rolled_back or not _pending_rollback(exc):
                    raise
                try:
                    self._roll_back_dead_writer()
                except sqlite3.Error:
                    raise exc from None
            except BaseException:
                db.close()
                raise

    def _roll_back_dead_writer(self):
        # Reading through a writable connection makes SQLite play the journal back.
        # No table or row is written, and a live writer's transaction is not touched:
        # its lock keeps the journal from being treated as abandoned.
        db = sqlite3.connect(self.path.resolve().as_uri() + '?mode=rw', uri=True, timeout=5)
        try:
            db.execute('SELECT 1 FROM sqlite_master').fetchone()
        finally:
            db.close()

    def _connect(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=1, check_same_thread=False,
                             cached_statements=64)
        try:
            self._initialize_connection(db)
        except BaseException:
            db.close()
            raise
        return db

    @staticmethod
    def _initialize_connection(db):
        # Connection policy is set before opening the original schema's one
        # transaction. FULL durability remains; each CREATE/ALTER need not
        # independently fsync the same journal and directory.
        if db.in_transaction:
            raise ExecutionConflict('Journal initialization cannot commit another transaction')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA cache_size=-2048')
        db.execute('PRAGMA temp_store=MEMORY')
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='forge_action_reservations'").fetchone():
            db.execute('PRAGMA max_page_count=16384')
        with db:
            db.execute('BEGIN IMMEDIATE')
            RunJournal._initialize_schema(db)
        # Reuse the empty rollback file instead of recreating its directory
        # entry for every commit. PERSIST with a zero size limit truncates and
        # syncs the journal before acknowledging commit; FULL stays above.
        # Keep existing WAL databases and in-memory schema fixtures unchanged.
        if db.execute('PRAGMA journal_mode').fetchone()[0] in ('delete', 'truncate', 'persist'):
            db.execute('PRAGMA journal_size_limit=0')
            db.execute('PRAGMA journal_mode=PERSIST')

    @staticmethod
    def _initialize_schema(db):
        from .schema import execute_schema

        # Birth is observed on the original connection, before schema creation.
        # Eagerly create the otherwise lazy worker table only for that genuinely
        # empty namespace. Reopening an old run must never turn an absent table
        # into evidence that no original worker responsibility existed.
        born_empty = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1").fetchone() is None
        if born_empty:
            db.execute('CREATE TABLE runtime_worker_bindings ('
                       'allocation_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, document TEXT NOT NULL)')
        # Named reservations need only their composite key, not another rowid
        # index on every admission/refund. IF NOT EXISTS preserves old tables;
        # no existing journal is rebuilt or historical row order reinterpreted.
        execute_schema(db, '''
          CREATE TABLE IF NOT EXISTS manifest (singleton INTEGER PRIMARY KEY CHECK(singleton=1), document TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS stages (name TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, dataset_ref TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS completion (singleton INTEGER PRIMARY KEY CHECK(singleton=1), document TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS activities (kind TEXT NOT NULL, identity TEXT NOT NULL, PRIMARY KEY(kind, identity));
          CREATE TABLE IF NOT EXISTS resets (id INTEGER PRIMARY KEY, actor TEXT NOT NULL, reason TEXT NOT NULL, time REAL NOT NULL, old_manifest TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS execution_state (singleton INTEGER PRIMARY KEY CHECK(singleton=1), document TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS action_events (sequence INTEGER PRIMARY KEY, action_id TEXT NOT NULL, kind TEXT NOT NULL, document TEXT NOT NULL, UNIQUE(action_id, kind));
          CREATE TABLE IF NOT EXISTS node_observations (action_id TEXT NOT NULL, node_id TEXT NOT NULL, occurrence INTEGER NOT NULL, sequence INTEGER NOT NULL, terminal INTEGER NOT NULL, document TEXT NOT NULL, PRIMARY KEY(action_id,node_id,occurrence));
          CREATE TABLE IF NOT EXISTS runtime_identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1), document TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_owner (singleton INTEGER PRIMARY KEY CHECK(singleton=1), attempt INTEGER NOT NULL, fence TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_actions (action_id TEXT PRIMARY KEY, declaration TEXT NOT NULL, snapshot TEXT, result TEXT);
          CREATE TABLE IF NOT EXISTS runtime_effects (action_id TEXT NOT NULL, effect_id TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(action_id,effect_id));
          CREATE TABLE IF NOT EXISTS runtime_dataflow_recovery (singleton INTEGER PRIMARY KEY CHECK(singleton=1), cursor TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_dataflow_staging (reservation_id TEXT PRIMARY KEY, store_id TEXT NOT NULL, device INTEGER NOT NULL, inode INTEGER NOT NULL, initial_bytes INTEGER NOT NULL, publication TEXT, worker_origin TEXT);
          CREATE TABLE IF NOT EXISTS runtime_dataflow_objects (store_id TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(store_id,digest));
          CREATE TABLE IF NOT EXISTS runtime_dataflow_gc_protocol (singleton INTEGER PRIMARY KEY CHECK(singleton=1), device INTEGER NOT NULL, inode INTEGER NOT NULL, eligible INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_dataflow_gc (gc_id TEXT PRIMARY KEY, store_id TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, charge_id TEXT NOT NULL, device INTEGER NOT NULL, inode INTEGER NOT NULL, status TEXT NOT NULL);
          CREATE UNIQUE INDEX IF NOT EXISTS runtime_dataflow_gc_pending ON runtime_dataflow_gc(store_id,digest) WHERE status!='done';
          CREATE TABLE IF NOT EXISTS runtime_dataflow_settlements (reservation_id TEXT PRIMARY KEY, store_id TEXT, digest TEXT, bytes INTEGER NOT NULL, charged INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_artifacts (path TEXT PRIMARY KEY, commit_id TEXT, protected INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0);
          CREATE TABLE IF NOT EXISTS runtime_object_roots (root_id TEXT PRIMARY KEY, logical_root TEXT UNIQUE NOT NULL, physical_root TEXT NOT NULL, run_id TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_sources (action_id TEXT PRIMARY KEY, document TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_commits (commit_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, sequence INTEGER NOT NULL, status TEXT NOT NULL, intent TEXT NOT NULL, prepared TEXT, UNIQUE(action_id,sequence));
          CREATE TABLE IF NOT EXISTS runtime_receipts (commit_id TEXT NOT NULL, sink_id TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(commit_id,sink_id));
          CREATE TABLE IF NOT EXISTS runtime_budgets (name TEXT PRIMARY KEY, consumed INTEGER NOT NULL, ceiling INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_reservations (name TEXT NOT NULL, reservation_id TEXT NOT NULL, amount INTEGER NOT NULL, request_binding TEXT, PRIMARY KEY(name,reservation_id)) WITHOUT ROWID;
          CREATE TABLE IF NOT EXISTS artifact_owner (digest TEXT NOT NULL, store_id TEXT NOT NULL, key TEXT NOT NULL, owner TEXT NOT NULL, operation_id TEXT NOT NULL, direct INTEGER NOT NULL DEFAULT 1, worker_origin TEXT, PRIMARY KEY(digest,store_id,key,owner));
          CREATE TABLE IF NOT EXISTS runtime_artifact_closures (
              operation_id TEXT PRIMARY KEY, store_id TEXT NOT NULL, digest TEXT NOT NULL, key TEXT NOT NULL,
              owner TEXT NOT NULL, root_document TEXT NOT NULL, worker_origin TEXT, members_digest TEXT NOT NULL,
              member_count INTEGER NOT NULL, status TEXT NOT NULL, release_operation_id TEXT UNIQUE,
              UNIQUE(store_id,digest,key,owner));
          CREATE TABLE IF NOT EXISTS runtime_artifact_closure_members (
              operation_id TEXT NOT NULL, store_id TEXT NOT NULL, digest TEXT NOT NULL, key TEXT NOT NULL,
              owner TEXT NOT NULL, PRIMARY KEY(operation_id,store_id,digest,key));
          CREATE INDEX IF NOT EXISTS artifact_closure_members_owner ON runtime_artifact_closure_members(digest,store_id,key,owner);
        ''')

        # Additive ownership metadata; historical execution identity is unchanged.
        commit_columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_commits)')}
        if 'publication_dispatches' not in commit_columns:
            # NULL is unknown historical dispatch, never proof of no effect.
            db.execute('ALTER TABLE runtime_commits ADD COLUMN publication_dispatches TEXT')
        columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_artifacts)')}
        for name, definition in (('protected', 'INTEGER NOT NULL DEFAULT 0'), ('bytes', 'INTEGER NOT NULL DEFAULT 0'),
                                 ('reference_commit_id', 'TEXT'), ('checkpoint_cut_key', 'TEXT'),
                                 ('material_store_id', 'TEXT'), ('material_digest', 'TEXT')):
            if name not in columns:
                db.execute('ALTER TABLE runtime_artifacts ADD COLUMN ' + name + ' ' + definition)
        from .owned_content_facts import migrate as migrate_owned_content
        migrate_owned_content(db)
        from demiflow.execution.journal.recovery_generations import migrate
        migrate(db)
        from demiflow.execution.journal.artifact_closures import migrate as migrate_closures
        migrate_closures(db)
        object_columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_objects)')}
        if 'charge_id' not in object_columns:
            db.execute('ALTER TABLE runtime_dataflow_objects ADD COLUMN charge_id TEXT')
        protocol_columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_gc_protocol)')}
        if 'identity_json' not in protocol_columns:
            db.execute('ALTER TABLE runtime_dataflow_gc_protocol ADD COLUMN identity_json TEXT')
        staging_columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_staging)')}
        if 'worker_origin' not in staging_columns:
            db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN worker_origin TEXT')
        for name in ('checkpoint_cut_key', 'checkpoint_capture_id'):
            if name not in staging_columns:
                db.execute('ALTER TABLE runtime_dataflow_staging ADD COLUMN ' + name + ' TEXT')
        from .operator_storage import migrate as migrate_operator_storage
        migrate_operator_storage(db)
        from demiflow.execution.journal.request_budget import migrate as migrate_request_budget
        migrate_request_budget(db)
        source_columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}
        if 'checkpoint_cut_key' not in source_columns:
            db.execute('ALTER TABLE runtime_sources ADD COLUMN checkpoint_cut_key TEXT')
        from demiflow.execution.journal.checkpoint_plans import migrate as migrate_checkpoint_plans
        migrate_checkpoint_plans(db)
        from demiflow.execution.journal.chunk_scopes import migrate as migrate_chunk_scopes
        migrate_chunk_scopes(db)
        from .kernel_spill import migrate as migrate_kernel_spill
        migrate_kernel_spill(db)
        from demiflow.execution.journal.checkpoint_gc import migrate as migrate_checkpoint_gc
        migrate_checkpoint_gc(db)
        owner_columns = {r[1] for r in db.execute('PRAGMA table_info(artifact_owner)')}
        if 'direct' not in owner_columns:
            db.execute('ALTER TABLE artifact_owner ADD COLUMN direct INTEGER NOT NULL DEFAULT 1')
        if 'worker_origin' not in owner_columns:
            db.execute('ALTER TABLE artifact_owner ADD COLUMN worker_origin TEXT')
        execute_schema(db, """
          CREATE TABLE IF NOT EXISTS runtime_storage (singleton INTEGER PRIMARY KEY CHECK(singleton=1), items INTEGER NOT NULL, bytes INTEGER NOT NULL, object_bytes INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS runtime_reservation_count (singleton INTEGER PRIMARY KEY CHECK(singleton=1), items INTEGER NOT NULL);
          CREATE TRIGGER IF NOT EXISTS runtime_reservation_added AFTER INSERT ON runtime_reservations BEGIN
            UPDATE runtime_reservation_count SET items=items+1 WHERE singleton=1;
          END;
          CREATE TRIGGER IF NOT EXISTS runtime_reservation_removed AFTER DELETE ON runtime_reservations BEGIN
            UPDATE runtime_reservation_count SET items=items-1 WHERE singleton=1;
          END;
          CREATE INDEX IF NOT EXISTS runtime_artifacts_protected ON runtime_artifacts(protected,path);
          CREATE INDEX IF NOT EXISTS runtime_artifacts_reference_commit ON runtime_artifacts(reference_commit_id);
          CREATE INDEX IF NOT EXISTS runtime_artifacts_checkpoint ON runtime_artifacts(checkpoint_cut_key) WHERE checkpoint_cut_key IS NOT NULL;
          CREATE INDEX IF NOT EXISTS artifact_owner_operation ON artifact_owner(operation_id);
          CREATE INDEX IF NOT EXISTS artifact_owner_owner ON artifact_owner(owner);
          CREATE INDEX IF NOT EXISTS artifact_owner_worker_origin ON artifact_owner(worker_origin) WHERE worker_origin IS NOT NULL;
          CREATE INDEX IF NOT EXISTS artifact_staging_worker_origin ON runtime_dataflow_staging(worker_origin, reservation_id) WHERE worker_origin IS NOT NULL;
          CREATE INDEX IF NOT EXISTS checkpoint_purpose_cut ON runtime_sources(checkpoint_cut_key,action_id) WHERE checkpoint_cut_key IS NOT NULL;
          CREATE INDEX IF NOT EXISTS checkpoint_purpose_action ON runtime_sources(json_extract(document,'$.action_id')) WHERE action_id=checkpoint_cut_key;
          CREATE INDEX IF NOT EXISTS artifact_staging_capture ON runtime_dataflow_staging(checkpoint_cut_key,checkpoint_capture_id) WHERE checkpoint_cut_key IS NOT NULL;
          CREATE INDEX IF NOT EXISTS artifact_closure_worker_origin ON runtime_artifact_closures(worker_origin, status) WHERE worker_origin IS NOT NULL;
          CREATE TRIGGER IF NOT EXISTS runtime_artifact_added AFTER INSERT ON runtime_artifacts BEGIN
            UPDATE runtime_storage SET items=items+1,bytes=bytes+NEW.bytes,object_bytes=object_bytes+CASE WHEN NEW.path LIKE 'materializations/@objects-%' THEN NEW.bytes ELSE 0 END WHERE singleton=1;
          END;
          CREATE TRIGGER IF NOT EXISTS runtime_artifact_removed AFTER DELETE ON runtime_artifacts BEGIN
            UPDATE runtime_storage SET items=items-1,bytes=bytes-OLD.bytes,object_bytes=object_bytes-CASE WHEN OLD.path LIKE 'materializations/@objects-%' THEN OLD.bytes ELSE 0 END WHERE singleton=1;
          END;
          CREATE TRIGGER IF NOT EXISTS runtime_artifact_resized AFTER UPDATE OF bytes ON runtime_artifacts BEGIN
            UPDATE runtime_storage SET bytes=bytes+NEW.bytes-OLD.bytes,object_bytes=object_bytes+CASE WHEN NEW.path LIKE 'materializations/@objects-%' THEN NEW.bytes-OLD.bytes ELSE 0 END WHERE singleton=1;
          END;
        """)

        if db.execute('SELECT 1 FROM runtime_reservation_count WHERE singleton=1').fetchone() is None:
            db.execute('INSERT INTO runtime_reservation_count SELECT 1,count(*) FROM runtime_reservations')
        if db.execute('SELECT 1 FROM runtime_storage WHERE singleton=1').fetchone() is None:
            db.execute("INSERT INTO runtime_storage SELECT 1,count(*),COALESCE(sum(bytes),0),COALESCE(sum(CASE WHEN path LIKE 'materializations/@objects-%' THEN bytes ELSE 0 END),0) FROM runtime_artifacts")

    @contextmanager
    def _transaction(self):
        from demiflow.execution.storage.lease import shared_access, journal_identity
        protocol = self.dataflow_gc_protocol() if self.path.exists() else None
        # GC is optional maintenance, not loss of this supervisor's attempt.
        # Wait before taking the writer connection/transaction; the original
        # inode and the attempt below are still checked after acquisition. This
        # single budget covers both the lease and the local writer queue.
        # A busy checkpoint writer can otherwise lose its turn after just
        # one second even when the storage lease was available immediately.
        start = time.monotonic()
        wait_ms = 5000
        if self._maintenance_deadline is not None:
            wait_ms = min(wait_ms, max(0, int((self._maintenance_deadline - start) * 1000)))
        with shared_access(self.directory / '.dataflow-store', journal_identity(protocol) if protocol else None,
                           require_protocol=bool(protocol and protocol[2]), wait_ms=wait_ms), \
                self._connection(write=True, deadline=start + wait_ms / 1000) as db:
            with db:
                db.execute('BEGIN IMMEDIATE')
                if self.attempt is not None:
                    if not self._modern(db):
                        raise ValueError('Historical journal has no attempt contract')
                    row = db.execute('SELECT document FROM execution_state').fetchone()
                    if row is None or json.loads(row[0])['attempt'] != self.attempt:
                        raise ExecutionConflict('Stale execution attempt cannot mutate this run')
                try:
                    yield db
                except sqlite3.OperationalError as exc:
                    # Preserve the caller's original ACK/UNKNOWN handling. A
                    # failed write never becomes success or physical cleanup.
                    if getattr(exc, 'sqlite_errorcode', None) == sqlite3.SQLITE_FULL:
                        maximum = db.execute('PRAGMA max_page_count').fetchone()[0]
                        row = db.execute('SELECT document FROM runtime_identity').fetchone()
                        page_size = db.execute('PRAGMA page_size').fetchone()[0]
                        # SQLITE_FULL can roll back a multi-page statement or
                        # the entire transaction before this handler runs.
                        # Its surviving page_count is not the failed peak.
                        if row is not None and maximum == json.loads(row[0])['limits']['max_control_bytes'] // page_size:
                            raise ExecutionBudgetExceeded('max_control_bytes',
                                'Original control journal cannot grow within its fixed SQLite page capacity') from exc
                    raise

    def initialize(self, manifest, *, attempts=False):
        value = encoded(manifest).decode()
        with run_lock(self.directory), self._transaction() as db:
            if len(value.encode()) > 8*1024**2:
                raise ValueError('Run manifest exceeds budget')
            if manifest.get('runtime_contract') == 'demiflow_forge_runtime_v1':
                db.execute('PRAGMA max_page_count=16384')
                db.execute('CREATE TABLE IF NOT EXISTS forge_action_reservations (attempt INTEGER, action_id TEXT, PRIMARY KEY(attempt,action_id))')
                db.execute('CREATE TABLE IF NOT EXISTS control_events (sequence INTEGER PRIMARY KEY, attempt INTEGER NOT NULL, document TEXT NOT NULL)')
                db.execute('CREATE TABLE IF NOT EXISTS runtime_summary (singleton INTEGER PRIMARY KEY CHECK(singleton=1),document TEXT)')
                summary={k:manifest[k] for k in ('run_id','root','entry','digest','report_digest','parameter_path','outputs','limits','created_at')}
                summary_raw=encoded(summary).decode()
                if len(summary_raw.encode())>65536:
                    raise ValueError('Runtime summary exceeds budget')
                db.execute('INSERT OR IGNORE INTO runtime_summary VALUES(1,?)',(summary_raw,))
            old = db.execute('SELECT document FROM manifest').fetchone()
            if old and old[0] != value:
                raise ValueError('Immutable manifest differs; use a new run or reset an empty run')
            db.execute('INSERT OR IGNORE INTO manifest VALUES (1, ?)', (value,))
            if attempts and not self._modern(db):
                if old or any(db.execute('SELECT 1 FROM ' + table + ' LIMIT 1').fetchone()
                              for table in ('completion', 'execution_state', 'action_events', 'node_observations', 'stages', 'activities')):
                    raise ValueError('Attempt format is only created for a new empty run')
                for table in ('completion', 'action_events', 'node_observations'):
                    db.execute('DROP TABLE ' + table)
                db.execute('CREATE TABLE attempts (attempt INTEGER PRIMARY KEY, document TEXT NOT NULL)')
                db.execute('CREATE TABLE completion (attempt INTEGER PRIMARY KEY, document TEXT NOT NULL)')
                db.execute('CREATE TABLE action_events (sequence INTEGER PRIMARY KEY, attempt INTEGER NOT NULL, action_id TEXT NOT NULL, kind TEXT NOT NULL, document TEXT NOT NULL, UNIQUE(attempt,action_id,kind))')
                db.execute('CREATE TABLE node_observations (attempt INTEGER NOT NULL, action_id TEXT NOT NULL, node_id TEXT NOT NULL, occurrence INTEGER NOT NULL, sequence INTEGER NOT NULL, terminal INTEGER NOT NULL, document TEXT NOT NULL, PRIMARY KEY(attempt,action_id,node_id,occurrence))')
                state = encoded({'status': None, 'revision': 0, 'attempt': 1}).decode()
                db.execute('INSERT INTO execution_state VALUES (1,?)', (state,))
                db.execute('INSERT INTO attempts VALUES (1,?)', (state,))

    @staticmethod
    def _managed(db):
        return db.execute("SELECT 1 FROM sqlite_master WHERE name='forge_action_reservations'").fetchone() is not None

    @classmethod
    def _reserve_capacity(cls, db, *, actions=0):
        if not cls._managed(db):
            return
        node_count, node_bytes = db.execute(
            'SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) FROM node_observations').fetchone()
        current = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])['attempt']
        action_count = db.execute('SELECT count(*) FROM forge_action_reservations WHERE attempt=?',
                                  (current,)).fetchone()[0] + actions
        historical_bytes = db.execute(
            'SELECT coalesce(sum(length(CAST(document AS BLOB))),0) FROM action_events WHERE attempt<>?',
            (current,)).fetchone()[0]
        manifest = db.execute('SELECT length(CAST(document AS BLOB)) FROM manifest').fetchone()[0]
        # Reserve reliable action facts, but charge optional historical node
        # observations only for bytes already present. New execution does not
        # promise or reserve future diagnostic reports.
        # Prior attempts are write-fenced by _transaction. Their immutable
        # facts still consume capacity, but their unused future slots cannot
        # grow. Reserve the new attempt beside those actual historical bytes.
        action_bytes = historical_bytes + action_count * 8 * 256*1024
        if action_bytes > 16*1024**2 or node_bytes > 32*1024**2:
            raise ValueError('Cumulative reliable fact reservation exceeds budget')
        if manifest + node_bytes + node_count*1024 + action_bytes + 8*1024**2 > 60*1024**2:
            raise ValueError('Reliable journal reservation exceeds capacity')

    @staticmethod
    def _action_reservation_keys(identities):
        if type(identities) is not list or len(identities) > 128 or any(type(i) is not str or len(i)>64 for i in identities):
            raise ValueError('Invalid action reservation')
        return set(identities)

    @classmethod
    def _reserve_actions_in(cls, db, identities, *, attempt):
        if not cls._managed(db):
            return
        old = {r[0] for r in db.execute('SELECT action_id FROM forge_action_reservations WHERE attempt=?', (attempt,))}
        new = identities - old
        cls._reserve_capacity(db, actions=len(new))
        db.executemany('INSERT INTO forge_action_reservations VALUES (?,?)', [(attempt, i) for i in new])

    def reserve_actions(self, identities):
        keys = self._action_reservation_keys(identities)
        with self._transaction() as db:
            if not self._managed(db):
                return
            _, scope = self._scope(db)
            self._reserve_actions_in(db, keys, attempt=scope[0])

    def stage(self, name, fingerprint, dataset_ref):
        value = encoded(dataset_ref).decode()
        with run_lock(self.directory), self._transaction() as db:
            old = db.execute('SELECT fingerprint, dataset_ref FROM stages WHERE name=?', (name,)).fetchone()
            if old and old != (fingerprint, value):
                raise ValueError('Committed stage differs: ' + name)
            db.execute('INSERT OR IGNORE INTO stages VALUES (?, ?, ?)', (name, fingerprint, value))

    def activity(self, kind, identity):
        """Mark a nonempty run before a model call or external publication."""
        with run_lock(self.directory), self._transaction() as db:
            db.execute('INSERT OR IGNORE INTO activities VALUES (?, ?)', (kind, identity))

    def finish(self, state):
        with run_lock(self.directory), self._transaction() as db:
            _, parameters = self._scope(db)
            db.execute('INSERT OR REPLACE INTO completion VALUES (?, ?)', (parameters[0] if parameters else 1, encoded(state).decode()))

    def transition(self, expected, status, **details):
        """CAS execution state; control facts are separate from legacy completion."""
        allowed = {'prepared', 'starting', 'running', 'stopping', 'succeeded',
                   'failed', 'cancelled', 'interrupted'}
        if status not in allowed:
            raise ValueError('Unsupported execution status')
        if {'attempt', 'revision'} & details.keys():
            raise ValueError('Attempt and revision are journal-owned control fields')
        with self._transaction() as db:
            old = db.execute('SELECT document FROM execution_state').fetchone()
            value = json.loads(old[0]) if old else {'status': None, 'revision': 0}
            if value['status'] not in expected:
                return False
            previous = value['status']
            value.update(details, status=status, revision=value['revision'] + 1, updated_at=time.time())
            if self._managed(db):
                event = dict(revision=value['revision'], previous=previous, status=status,
                             stop_phase=value.get('stop_phase'), time=value['updated_at'])
                count = db.execute('SELECT count(*) FROM control_events').fetchone()[0]
                if count >= 1024:
                    raise ValueError('Control event capacity exhausted')
                db.execute('INSERT INTO control_events(attempt,document) VALUES (?,?)',
                           (value['attempt'], encoded(event).decode()))
            raw = encoded(value).decode()
            if len(raw.encode()) > 65536:
                raise ValueError('Execution state exceeds budget')
            db.execute('INSERT OR REPLACE INTO execution_state VALUES (1, ?)', (raw,))
            if self._modern(db):
                db.execute('UPDATE attempts SET document=? WHERE attempt=?', (raw, value['attempt']))
            return True

    def begin_attempt(self, *, expected_attempt, expected_revision, actions=None):
        """CAS a new prepared attempt; callers additionally own the execution lease.

        This does not authorize a particular failure for retry, change the
        immutable manifest, reset usage, or reconcile external writes. Managed
        attempts reserve their real action set in this same transaction.
        """
        if type(expected_attempt) is not int or type(expected_revision) is not int:
            raise ValueError('Attempt and revision must be exact integers')
        action_keys = None if actions is None else self._action_reservation_keys(actions)
        with self._transaction() as db:
            if not self._modern(db):
                raise ValueError('Historical journal cannot resume under a new contract')
            old = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
            if (old['attempt'], old['revision']) != (expected_attempt, expected_revision):
                raise ExecutionConflict('Attempt or execution revision changed')
            if old['status'] not in {'cancelled', 'interrupted', 'failed'} or expected_attempt >= 32:
                raise ValueError('Execution status or attempt budget forbids resume')
            if self._managed(db) and action_keys is None:
                raise ValueError('Managed attempts require action reservations')
            if self._managed(db) and (
                    db.execute('SELECT 1 FROM runtime_owner LIMIT 1').fetchone() is not None
                    or db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE status!='done' AND mode='run_exclusive' LIMIT 1").fetchone() is not None):
                raise ExecutionConflict('Native execution ownership or published GC is not settled')
            value = {'attempt': expected_attempt + 1, 'status': 'prepared', 'revision': expected_revision + 1,
                     'updated_at': time.time(), 'usage': old.get('usage', {}),
                     'usage_complete': old.get('usage_complete', False),
                     'preparation_ready': old.get('preparation_ready', False)}
            raw = encoded(value).decode()
            db.execute('INSERT INTO attempts VALUES (?,?)', (value['attempt'], raw))
            db.execute('UPDATE execution_state SET document=? WHERE singleton=1', (raw,))
            if action_keys is not None:
                self._reserve_actions_in(db, action_keys, attempt=value['attempt'])
            return value

    def record_usage(self, *, elapsed_ms, output_bytes, complete=False):
        """Persist cumulative supervisor accounting, fenced by execution attempt.

        An open interval is not proof of its final usage. A supervisor must close
        it after the worker stops and all available notifications are consumed;
        a lost accounting interval must never grant fresh budget on resume.
        """
        counters = {'elapsed_ms': elapsed_ms, 'output_bytes': output_bytes}
        if (type(complete) is not bool or any(type(v) is not int or not 0 <= v < 2**63 for v in counters.values())):
            raise ValueError('Invalid cumulative execution usage')
        with self._transaction() as db:
            old = db.execute('SELECT document FROM execution_state').fetchone()
            if old is None:
                raise ValueError('Execution has not been prepared')
            value = json.loads(old[0])
            if any(v < value.get('usage', {}).get(k, 0) for k, v in counters.items()):
                raise ValueError('Cumulative execution usage cannot decrease')
            value.update(usage=counters, usage_complete=complete, usage_revision=value.get('usage_revision', 0)+1)
            raw = encoded(value).decode()
            db.execute('UPDATE execution_state SET document=? WHERE singleton=1', (raw,))
            if self._modern(db):
                db.execute('UPDATE attempts SET document=? WHERE attempt=?', (raw, value['attempt']))

    def list_attempts(self):
        from .run_reader import RunReader
        with self._connection() as db:
            if not self._modern(db):
                return []
            return RunReader(db).list_attempts()

    def action_history(self, action_ids, *, before_attempt, kinds):
        """Bounded read-only projection of prior action facts, without manifests."""
        if (type(action_ids) not in (list, tuple) or len(action_ids) > 32
                or any(type(a) is not str or not 1 <= len(a) <= 64 for a in action_ids)
                or type(before_attempt) is not int or not 1 <= before_attempt <= 32
                or type(kinds) not in (list, tuple) or not 1 <= len(kinds) <= 16
                or any(type(k) is not str or len(k) > 64 for k in kinds)):
            raise ValueError('Invalid bounded action history projection')
        if not self.path.is_file() or self.path.stat().st_size > 64 * 1024**2:
            raise ValueError('Run journal unavailable or exceeds budget')
        with self._connection() as db:
            db.execute('BEGIN')
            if not self._modern(db) or not action_ids:
                return []
            where = (' WHERE attempt<? AND action_id IN (' + ','.join('?' for _ in action_ids)
                     + ') AND kind IN (' + ','.join('?' for _ in kinds) + ')')
            parameters = (before_attempt, *action_ids, *kinds)
            count, size = db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) FROM action_events' + where, parameters).fetchone()
            if count > 10000 or size > 16 * 1024**2:
                raise ValueError('Action history exceeds budget')
            return [dict(attempt=a, sequence=s, action_id=i, kind=k, value=json.loads(raw))
                    for a, s, i, k, raw in db.execute('SELECT attempt,sequence,action_id,kind,document FROM action_events' + where + ' ORDER BY attempt,sequence', parameters)]

    def action_event(self, action_id, kind, value):
        """Durable, bounded, idempotent action facts; never infer commits from logs."""
        if kind not in {'intent', 'receipt', 'failed', 'materialized', 'consumed', 'result', 'recovered', 'value',
                        'checkpoint', 'checkpoint_read', 'checkpoint_commits', 'stage_commit',
                        'stage_recovered', 'recovered_result'}:
            raise ValueError('Unsupported action event')
        if not isinstance(action_id, str) or not 1 <= len(action_id) <= 64:
            raise ValueError('Invalid action identity')
        raw = encoded(value).decode()
        if len(raw.encode()) > 256 * 1024:
            raise ValueError('Action event exceeds budget')
        with self._transaction() as db:
            scope, parameters = self._scope(db)
            old = db.execute('SELECT document FROM action_events' + scope + (' AND ' if scope else ' WHERE ') + 'action_id=? AND kind=?',
                             (*parameters, action_id, kind)).fetchone()
            if old:
                if old[0] != raw:
                    raise ValueError('Immutable action fact differs')
                return
            count, size = db.execute('SELECT count(*), coalesce(sum(length(CAST(document AS BLOB))), 0) FROM action_events').fetchone()
            if count >= 10000 or size + len(raw.encode()) > 16 * 1024**2:
                raise ValueError('Action journal exceeds budget')
            if self._managed(db):
                if not db.execute('SELECT 1 FROM forge_action_reservations WHERE attempt=? AND action_id=?', (*parameters, action_id)).fetchone():
                    raise ValueError('Action facts were not reserved before execution')
                used = db.execute('SELECT count(*) FROM action_events WHERE attempt=? AND action_id=?', (*parameters, action_id)).fetchone()[0]
                if used >= 8:
                    raise ValueError('Action fact reservation exhausted')
            columns = 'attempt,' if scope else ''
            placeholders = '?,' if scope else ''
            db.execute('INSERT INTO action_events(' + columns + 'action_id,kind,document) VALUES (' + placeholders + '?,?,?)',
                       (*parameters, action_id, kind, raw))

    def execution_view(self, *, detail='full', action_ids=None):
        """Read original control facts in one snapshot, without interpreting outputs."""
        from .run_reader import RunReader, _bounded_object, _json_column, _text_column, _integer_column
        from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, RecoveryContractError
        if detail not in {'full', 'summary', 'identity'}:
            raise ValueError('Invalid execution read detail')
        if action_ids is not None and (type(action_ids) not in (tuple, list) or len(action_ids) > 10000
                or any(type(a) is not str or not 1 <= len(a) <= 64 for a in action_ids)):
            raise ValueError('Invalid action read projection')
        if not self.path.is_file() or self.path.stat().st_size > 64 * 1024**2:
            raise ValueError('Run journal unavailable or exceeds budget')
        with self._connection() as db:
            db.execute('BEGIN')
            reader = RunReader(db)
            manifest = reader.document('manifest', 8 * 1024**2)
            state = reader.document('execution_state', 65536)
            if state is not None:
                state, _ = reader.state(self.attempt)
            scope, scoped = self._scope(db)
            selected = scoped[0] if scoped else None
            events = [] if detail == 'identity' else reader._events(attempt=selected, action_ids=action_ids)
            completion = None
            if detail == 'full':
                row = db.execute('SELECT ' + _json_column('document', MAX_DOCUMENT_BYTES) +
                                 ' FROM completion' + scope + ' LIMIT 1', scoped).fetchone()
                if row is not None:
                    if len(row[0]) > MAX_DOCUMENT_BYTES:
                        raise ValueError('Completion exceeds byte budget')
                    completion = _bounded_object(row[0], _object=False)
            observations = []
            diagnostics = dict(availability='disabled', reason='not_requested', attempt=selected)
            if detail == 'full':
                diagnostics.update(availability='unavailable', reason='not_recorded')
                try:
                    if reader.has_table('node_observations'):
                        where, parameters = scope, scoped
                        if action_ids is not None:
                            where += (' AND ' if scope else ' WHERE ') + 'action_id IN (' + ','.join('?' for _ in action_ids) + ')'
                            parameters += tuple(action_ids)
                        count, size = db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) '
                                                'FROM node_observations' + where, parameters).fetchone()
                        if count > OBSERVATION_COUNT or size > OBSERVATION_TOTAL_BYTES:
                            raise ValueError('Node observation store exceeds budget')
                        fields = (_text_column('action_id', 256), _text_column('node_id', 256),
                                  _integer_column('occurrence'), _json_column('document', OBSERVATION_BYTES))
                        for action, node, occurrence, raw in db.execute('SELECT ' + ','.join(fields) +
                                ' FROM node_observations' + where + ' ORDER BY action_id,node_id,occurrence LIMIT ?',
                                (*parameters, OBSERVATION_COUNT + 1)):
                            _node_key(action, node, occurrence)
                            if len(raw) > OBSERVATION_BYTES:
                                raise ValueError('Node observation exceeds record budget')
                            value = _bounded_object(raw)
                            _node_document(value)
                            observations.append(dict(value, action_id=action, node_id=node, occurrence=occurrence))
                        diagnostics.update(availability='available' if observations else 'unavailable',
                                           reason=None if observations else 'not_recorded')
                except (sqlite3.Error, ValueError, TypeError, RecoveryContractError):
                    observations = []
                    diagnostics.update(availability='unavailable', reason='invalid_history')
            return dict(manifest=manifest, state=state, completion=completion, observations=observations,
                        observation_diagnostics=diagnostics,
                        events=[{key: value for key, value in event.items() if key != 'attempt'} for event in events])

    def execution_status(self):
        """Small read-only control poll; do not reload source identities/events."""
        with self._connection() as db:
            row = db.execute("SELECT CASE WHEN typeof(document)='text' THEN "
                             'substr(CAST(document AS BLOB),1,65537) END FROM execution_state').fetchone()
            if row is None or type(row[0]) is not bytes or len(row[0]) > 65536:
                raise ValueError('Invalid execution state')
            state = json.loads(row[0])
            if self.attempt is not None and state.get('attempt') != self.attempt:
                raise ValueError('Stale execution attempt')
            return state

    def reset_empty(self, *, actor, reason):
        """Remove only a manifest with zero stages, activity, completion or files.

        Unknown files are evidence of possible work and block reset. Audit history
        survives; callers initialize the replacement manifest explicitly afterward.
        """
        if not actor.strip() or not reason.strip():
            raise ValueError('actor and reason are required')
        with run_lock(self.directory), self._transaction() as db:
            for table in ('stages', 'activities', 'completion', 'execution_state', 'action_events', 'node_observations'):
                if db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone():
                    raise ValueError('Run is not empty: ' + table)
            extras = [p for p in self.directory.rglob('*') if p.is_file()
                      and p.name not in {'.lock', 'run.sqlite', 'run.sqlite-journal'}]
            if extras:
                raise ValueError('Run has unaccounted artifacts: ' + str(extras[0]))
            old = db.execute('SELECT document FROM manifest').fetchone()
            if old is None:
                raise ValueError('Run has no manifest')
            cursor = db.execute('INSERT INTO resets(actor, reason, time, old_manifest) VALUES (?, ?, ?, ?)',
                                (actor, reason, time.time(), old[0]))
            db.execute('DELETE FROM manifest')
            receipt = {'reset_id': cursor.lastrowid, 'actor': actor, 'reason': reason}
        return receipt

    def inspect(self):
        with self._connection() as db:
            db.execute('BEGIN')
            total = 0
            for table, columns in (('manifest', ('document',)),
                                   ('stages', ('name', 'fingerprint', 'dataset_ref')),
                                   ('completion', ('document',)),
                                   ('resets', ('actor', 'reason', 'old_manifest'))):
                sizes = '+'.join('coalesce(length(CAST(' + column + ' AS BLOB)),0)' for column in columns)
                count, size = db.execute('SELECT count(*),coalesce(sum(' + sizes + '),0) FROM ' + table).fetchone()
                total += size
                if count > 10000 or total > 16*1024**2:
                    raise ValueError('Journal inspection exceeds budget')
            manifest = db.execute('SELECT document FROM manifest').fetchone()
            scope, parameters = self._scope(db)
            completion = db.execute('SELECT document FROM completion' + scope, parameters).fetchone()
            return {'manifest': json.loads(manifest[0]) if manifest else None,
                    'stages': {name: {'fingerprint': fingerprint, 'dataset_ref': json.loads(ref)}
                               for name, fingerprint, ref in db.execute('SELECT * FROM stages')},
                    'completion': json.loads(completion[0]) if completion else None,
                    'resets': [dict(zip(('id', 'actor', 'reason', 'time', 'old_manifest'), row))
                               for row in db.execute('SELECT * FROM resets')]}

    # One execution authority. These typed tables replace per-operator progress
    # stores; they contain no model request/reply bodies or arbitrary user KV.
    def recovery_identity(self, *, memory_admission=None):
        if not self.path.exists():
            return None
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_identity'").fetchone():
                return None
            return self._control_document(db, 'runtime_identity', memory_admission=memory_admission)

    def resource_owner(self) -> tuple[str, int, str]:
        """Read the original run and its current resource mutation authority together."""
        if not self.path.is_file():
            raise ExecutionConflict('No current owner for the resource scope')
        with self._connection() as db:
            tables = db.execute("""SELECT COUNT(*) FROM sqlite_master
                                   WHERE type='table' AND name IN ('runtime_identity', 'execution_state', 'runtime_owner')""")
            if tables.fetchone()[0] != 3:
                raise ExecutionConflict('No current owner for the resource scope')
            row = db.execute("""SELECT runtime_identity.document, execution_state.document,
                                       runtime_owner.attempt, runtime_owner.fence
                                FROM runtime_identity CROSS JOIN execution_state CROSS JOIN runtime_owner""").fetchone()
        if row is None:
            raise ExecutionConflict('No current owner for the resource scope')
        configuration, state, attempt, fence = row
        run_id = json.loads(configuration).get('run_id')
        if run_id is None or json.loads(state)['attempt'] != attempt:
            raise ExecutionConflict('The resource owner differs from the original run attempt')
        return run_id, attempt, fence

    def incomplete_execution(self):
        with self._connection() as db:
            return (db.execute('SELECT 1 FROM runtime_actions WHERE result IS NULL LIMIT 1').fetchone() is not None
                    or db.execute("SELECT 1 FROM runtime_commits WHERE status!='acked' LIMIT 1").fetchone() is not None)

    @contextmanager
    def _publication_lease(self, timeout=30):
        """Serialize fence replacement with publication, without holding SQLite."""
        import fcntl
        path = self.directory / '.publication.lock'
        self._check_maintenance_deadline()
        deadline = (min(time.monotonic() + timeout, self._maintenance_deadline)
                    if self._maintenance_deadline is not None else None)
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        if deadline is None:
            deadline = time.monotonic() + timeout
        try:
            while True:
                self._check_maintenance_deadline()
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ExecutionConflict('Publication ownership wait expired')
                    time.sleep(.01)
            yield
        finally:
            os.close(descriptor)

    @contextmanager
    def publication_guard(self, fence):
        self._reconcile_published_gc(fence)
        with self._publication_lease():
            with self.execution_guard(fence):
                pass
            yield None

    def claim_execution(self, configuration, fence, *, handoff_cleanup: bool = False) -> int:
        """Claim original facts; the run-lease owner orchestrates physical recovery.

        ``handoff_cleanup`` transfers only departed-owner cleanup I/O claims in
        the same fence transaction. It never proves worker absence or refunds
        capacity; the caller must hold the original exclusive runtime lease.
        """
        if type(handoff_cleanup) is not bool:
            raise ValueError('handoff_cleanup must be a bool')
        with self._publication_lease(configuration['limits'].get('admission_timeout_s', 30)):
            self._check_maintenance_deadline()
            return self._claim_execution(configuration, fence, handoff_cleanup=handoff_cleanup)

    def _reconcile_published_gc(self, fence):
        self._check_maintenance_deadline()
        from demiflow.execution.storage.lease import exclusive_here
        if not exclusive_here(self.directory / '.dataflow-store') and self.pending_dataflow_gc(mode='run_exclusive'):
            from demiflow.execution.storage.gc import recover_published_gc
            result = recover_published_gc(self, fence, deadline=self._maintenance_deadline)
            if result.get('blocked'):
                raise ExecutionConflict('Published artifact reconciliation is still owned or unknown: ' + result['blocked'])
        self._check_maintenance_deadline()

    def _claim_execution(self, configuration, fence, *, handoff_cleanup=False):
        from demiflow.execution.contracts.recovery_contract import document, identifier, RecoveryContractError
        raw = document(configuration).decode()
        identifier(fence)
        if type(handoff_cleanup) is not bool:
            raise ValueError('handoff_cleanup must be a bool')
        with self._transaction() as db:
            old = db.execute('SELECT document FROM runtime_identity').fetchone()
            if old is not None and old[0] != raw:
                raise RecoveryContractError('Immutable execution identity/limits differ')
            if old is None:
                if db.execute('SELECT 1 FROM action_events LIMIT 1').fetchone():
                    raise RecoveryContractError('Historical execution requires read-only migration')
                db.execute('INSERT INTO runtime_identity VALUES (1,?)', (raw,))
                from .child_process_facts import initialize as initialize_child_inventory
                initialize_child_inventory(db, configuration['run_id'])
            state = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
            attempt = state['attempt']
            previous_owner = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
            db.execute('INSERT OR REPLACE INTO runtime_owner VALUES (1,?,?)', (attempt, fence))
            if handoff_cleanup and previous_owner != (attempt, fence):
                # The caller already holds the exclusive original run lease.
                # Maintenance changes the fence without changing the attempt;
                # the departed owner's I/O claim must not hide pending cleanup
                # until its crash lease outlives this recovery's real deadline.
                from demiflow.execution.hosts.run_state import RunResourceState
                RunResourceState.handoff_cleanup_claims(db, run_id=configuration['run_id'])
        return attempt

    @contextmanager
    def execution_guard(self, fence):
        """Fence metadata and publication together, not a check-then-write.

        Only the existing driver publishes durable effects. Holding this SQLite
        transaction across publication prevents a replacement owner from being
        admitted between the ownership check and the external write.
        """
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from demiflow.execution.storage.lease import exclusive_here
        self._reconcile_published_gc(fence)
        with self._transaction() as db:
            if (not exclusive_here(self.directory / '.dataflow-store') and
                    db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE status!='done' AND mode='run_exclusive' LIMIT 1").fetchone()):
                raise ExecutionConflict('Published artifact reconciliation must finish before publication')
            self._check_execution_owner(db, fence)
            yield db

    @contextmanager
    def _execution_read(self, fence, *, precheck=None):
        """Read original owner and metadata coherently, without granting mutation.

        Callers must still use execution_guard for physical publication or
        accounting changes; this snapshot does not retain a writer/GC lease.
        """
        with self._connection() as db:
            db.execute('BEGIN')
            if precheck is not None:
                precheck(db=db)  # Original in-process grant check; no external operation.
            self._check_execution_owner(db, fence, readonly=True)
            yield db

    def check_execution_owner(self, fence):
        """Check the original owner in a read snapshot without publishing."""
        with self._execution_read(fence):
            pass

    def optional_material_index_capacity(self, fence):
        """Read the fixed protected index reservation; never create or grow it."""
        from demiflow.execution.storage.optional_index import INDEX_NAME
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with self._execution_read(fence) as db:
            row = db.execute('SELECT bytes,protected FROM runtime_artifacts WHERE path=?',
                             (INDEX_NAME,)).fetchone()
            if row is None:
                return None
            if row[1] != 1 or type(row[0]) is not int or not 65536 < row[0] < 2**63:
                raise DataflowError('FENCED', 'Optional material index lost its finite protected reservation')
            return row[0]

    def validate_checkpoint_publication(self, fence, *, action_id, cut_key, bounds):
        """Check an existing open cut; each later staging write rechecks it."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with self._execution_read(fence) as db:
            root, _ = self._checkpoint_root(db, fence, cut_key, bounds, open_only=True)
            if root['action_id'] != action_id:
                raise DataflowError('FENCED', 'Checkpoint publication belongs to another action')

    def require_checkpoint_gc_ready(self, fence, *, action_id, pause_id, bounds, staging=False):
        """Read the original pause proof under the caller's publication/root lease."""
        from .checkpoint_gc import require_ready
        with self._execution_read(fence) as db:
            require_ready(db, fence, action_id, pause_id, bounds, staging=staging)

    def validate_checkpoint_retired_object(self, fence, *, action_id, pause_id, bounds,
                                          store_id, digest, charge_id):
        """Check one original retired P allocation under publication/root leases.

        The same read snapshot validates the current pause/generation, original
        object charge and absence of owners. This neither deletes nor refunds;
        subsequent physical GC transactions must recheck their own authority.
        """
        from .checkpoint_gc import require_ready, require_retired_object
        from .chunk_gc import require_unowned
        with self._execution_read(fence) as db:
            purpose = require_ready(db, fence, action_id, pause_id, bounds)
            require_retired_object(db, purpose, store_id=store_id, digest=digest, charge_id=charge_id)
            require_unowned(db, store_id, digest)

    def _check_execution_owner(self, db, fence, *, readonly=False):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        row = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        state = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
        if row is None or row != (state['attempt'], fence):
            raise ExecutionConflict('Stale execution owner cannot publish or mutate progress')
        configuration = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
        page_size = db.execute('PRAGMA page_size').fetchone()[0]
        maximum = configuration['limits']['max_control_bytes'] // page_size
        if maximum < db.execute('PRAGMA page_count').fetchone()[0]:
            raise RecoveryContractError('Execution control store exceeds disk budget')
        if not readonly:
            db.execute('PRAGMA max_page_count=' + str(maximum))

    @contextmanager
    def _resource_cleanup_guard(self, fence):
        """Fence only resource retirement, whose exit proof must precede GC.

        RunResourceState's cleanup-only instance restricts this transaction to
        ABANDON, ensure_absent and cleanup observations. Publication and normal
        resource admission continue through execution_guard and its GC gate.
        """
        self._check_maintenance_deadline()
        with self._transaction() as db:
            self._check_execution_owner(db, fence)
            yield db

    def release_execution(self, fence):
        with self.execution_guard(fence) as db:
            db.execute('DELETE FROM runtime_owner WHERE fence=?', (fence,))

    @staticmethod
    def _artifact_ref_key(ref):
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        try:
            return identifier(ref.digest), identifier(ref.store_id), identifier(ref.key)
        except (AttributeError, RecoveryContractError):
            raise RecoveryContractError('Invalid artifact reference identity')

    def release_work_binding(self, fence, *, run_id, action_id, allocation_id, boot_id,
                             work_id, assignment_epoch, completion_ref, pending, memory_proof=None):
        """Clear the original work after control and material ownership have drained."""
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document, identity

        memory = type(completion_ref) is str
        completion = completion_ref if memory else asdict(completion_ref)
        if memory != (memory_proof is not None):
            raise DataflowError('FENCED', 'Memory release lacks original authenticated completion proof')
        released = {'work_id': work_id, 'assignment_epoch': assignment_epoch, 'completion_ref': completion}
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?',
                             (allocation_id,)).fetchone()
            binding = json.loads(row[1]) if row is not None else None
            if (binding is None or (binding['action_id'], binding['boot_id'], binding['fence'])
                    != (action_id, boot_id, fence)):
                raise DataflowError('FENCED', 'Work release differs from its original worker birth')
            prior = binding.get('last_released')
            if prior is not None and (prior['work_id'], prior['assignment_epoch']) == (work_id, assignment_epoch):
                if prior != released:
                    raise DataflowError('FENCED', 'Released work completion reference changed')
                return
            if (binding['work_id'], binding['assignment_epoch']) != (work_id, assignment_epoch):
                raise DataflowError('FENCED', 'Work release differs from its current original assignment')
            if binding['business_enabled'] or binding['program_loading']:
                raise DataflowError('FENCED', 'Work must enter material cleanup before release')
            if pending:
                raise DataflowError('CAPACITY_PENDING', 'Work still owns an original journal RPC', retryable=True)

            origin = json.dumps((allocation_id, boot_id, work_id, assignment_epoch), separators=(',', ':'))
            owner = identity(['work-completion-owner-v1', run_id, action_id, allocation_id, boot_id,
                              work_id, assignment_epoch])
            if memory:
                from demiflow.execution.journal.chunk_release import check_memory_release
                check_memory_release(db, memory_proof, action_id=action_id,
                    partition_id=binding['partition_id'], completion_digest=completion_ref)
            else:
                root = document(completion).decode()
                scoped = db.execute('SELECT p.scope_id,p.status,p.transfer_operation_id,r.operation_id '
                    'FROM runtime_artifact_scope_producers p JOIN runtime_artifact_scope_roots r '
                    'ON p.scope_id=r.scope_id AND p.owner=r.owner '
                    'WHERE p.owner=? AND p.worker_origin=? AND r.root_document=? LIMIT 2',
                    (owner, origin, root)).fetchall()
                if scoped:
                    if len(scoped) != 1 or scoped[0][1] != 'retired' or scoped[0][2] is None:
                        raise DataflowError('FENCED', 'Chunk completion lacks its original retired producer')
                    scope, _, transfer, producer_operation = scoped[0]
                    release_operation = identity(['retire-chunk-producer-root-v1', scope, owner, transfer])
                else:
                    producer_operation = identity(['retain_closure', completion, owner, None])
                    release_operation = identity(['release_closure', completion, owner, None])
                producer = db.execute(
                    'SELECT members_digest,member_count FROM runtime_artifact_closures '
                    "WHERE operation_id=? AND root_document=? AND owner=? AND worker_origin=? "
                    "AND status='released' AND release_operation_id=? "
                    'AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_members WHERE operation_id=? AND owner=?)',
                    (producer_operation, root, owner, origin, release_operation, producer_operation, owner)).fetchone()
                if producer is None:
                    raise DataflowError('FENCED', 'Work has no exact released producer completion closure')
                digest, store_id, key = self._artifact_ref_key(completion_ref)
                candidates = db.execute(
                        'SELECT operation_id,closure_schema,members_digest,member_count FROM runtime_artifact_closures c '
                        'WHERE c.store_id=? AND c.digest=? AND c.key=? '
                        "AND c.root_document=? AND c.worker_origin IS NULL AND c.status='complete' "
                        "AND (c.closure_role='material' OR c.closure_role IS NULL) AND c.member_count>0 LIMIT 16385",
                        (store_id, digest, key, root)).fetchall()
                from .artifact_closures import complete as complete_closure, SCHEMA
                if len(candidates) > _MAX_ARTIFACT_OWNERS or not any(
                        (schema == SCHEMA or (digest, count) == producer) and complete_closure(db, op)
                        for op, schema, digest, count in candidates):
                    raise DataflowError('FENCED', 'Work completion has no live driver handoff')
            if db.execute(
                    'SELECT 1 FROM runtime_dataflow_staging s WHERE s.worker_origin=? AND NOT EXISTS '
                    '(SELECT 1 FROM runtime_dataflow_settlements d WHERE d.reservation_id=s.reservation_id)',
                    (origin,)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Work still owns unsettled artifact staging', retryable=True,
                                    context={'ownership': 'staging'})
            if db.execute("SELECT 1 FROM runtime_artifact_scope_producers WHERE worker_origin=? "
                          "AND status IN ('live','retiring') LIMIT 1", (origin,)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Work still owns an original chunk producer responsibility', retryable=True)
            if db.execute('SELECT 1 FROM artifact_owner WHERE worker_origin=? AND direct=1', (origin,)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Work still owns a direct artifact pin', retryable=True)
            if db.execute("SELECT 1 FROM runtime_artifact_closures WHERE worker_origin=? AND status!='released'",
                          (origin,)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Work still owns an artifact closure', retryable=True)

            binding.update(work_id=None, assignment_epoch=None, partition_id=None, last_released=released)
            raw = json.dumps(binding, sort_keys=True, separators=(',', ':'))
            db.execute('UPDATE runtime_worker_bindings SET revision=?,document=? WHERE allocation_id=?',
                       (row[0] + 1, raw, allocation_id))

    @staticmethod
    def _artifact_worker_origin(db, binding, *, cleanup=False, program_scratch=False):
        if binding is None:
            return None
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if type(binding) is not tuple or len(binding) != 5:
            raise DataflowError('FENCED', 'Malformed internal artifact worker binding')
        allocation, boot, work, epoch, revision = binding
        if (work is None) != (epoch is None):
            raise DataflowError('FENCED', 'Incomplete internal artifact work binding')
        row = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?',
                         (allocation,)).fetchone()
        if row is None or row[0] != revision:
            raise DataflowError('FENCED', 'Artifact worker binding changed before the transaction')
        actual = json.loads(row[1])
        if actual['boot_id'] != boot:
            raise DataflowError('FENCED', 'Artifact command belongs to another Worker birth')
        if work is None:
            if not program_scratch or (not cleanup and not actual['program_loading']):
                raise DataflowError('FENCED', 'Artifact command lacks the open program scratch window')
        elif ((actual['work_id'], actual['assignment_epoch']) != (work, epoch)
                or (not cleanup and not actual['business_enabled'])):
            raise DataflowError('FENCED', 'Artifact command lacks its original active work phase')
        return json.dumps(binding[:4], separators=(',', ':'))

    @staticmethod
    def _check_staging_worker(db, reservation_id, origin):
        if origin is None:
            return  # The original trusted reconciler has independent physical proof.
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        row = db.execute('SELECT worker_origin FROM runtime_dataflow_staging WHERE reservation_id=?',
                         (reservation_id,)).fetchone()
        if row is None or row[0] != origin:
            raise DataflowError('FENCED', 'Artifact staging is owned by a different Worker or work')

    def bind_artifact_owner(self, fence, ref, *, owner, operation_id, binding=None):
        """Idempotent owner pin in the original journal; fence and quota checked."""
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        identifier(operation_id)
        with self.execution_guard(fence) as db:
            origin = self._artifact_worker_origin(db, binding)
            self._require_artifact_not_reclaiming(db, store_id, digest)
            for row in db.execute('SELECT digest,store_id,key,owner FROM artifact_owner WHERE operation_id=?',
                                  (operation_id,)):
                if tuple(row) != (digest, store_id, key, owner):
                    raise RecoveryContractError('Artifact operation_id reused with a different pin')
            row = db.execute('SELECT direct,worker_origin FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=?',
                             (digest, store_id, key, owner)).fetchone()
            if row is not None:
                if row[0]:
                    self._check_artifact_pin_origin(origin, row[1])
                    return
                db.execute('UPDATE artifact_owner SET operation_id=?,direct=1,worker_origin=? '
                           'WHERE digest=? AND store_id=? AND key=? AND owner=?',
                           (operation_id, origin, digest, store_id, key, owner))
                return
            if db.execute('SELECT count(*) FROM artifact_owner').fetchone()[0] >= _MAX_ARTIFACT_OWNERS:
                raise RecoveryContractError('Artifact owner pin count exceeds budget')
            db.execute('INSERT INTO artifact_owner(digest,store_id,key,owner,operation_id,direct,worker_origin) '
                       'VALUES (?,?,?,?,?,1,?)', (digest, store_id, key, owner, operation_id, origin))

    @staticmethod
    def _check_artifact_pin_origin(origin, actual):
        if origin is not None and origin != actual:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('FENCED', 'Artifact pin is owned by a different Worker or work')

    @staticmethod
    def _require_artifact_not_reclaiming(db, store_id, digest, *, publication=False):
        if db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE store_id=? AND digest=? AND status!='done'",
                      (store_id, digest)).fetchone():
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            if publication:
                raise DataflowError('CAPACITY_PENDING', 'Artifact already has an original reclamation claim',
                    retryable=True, context={'ownership': 'artifact_reclamation'})
            raise DataflowError('FENCED', 'Artifact already has an original reclamation claim')

    def release_artifact_owner(self, fence, ref, *, owner, operation_id, binding=None):
        """Idempotent unpin of one owner; never a whole-object GC delete decision."""
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        identifier(operation_id)
        with self.execution_guard(fence) as db:
            origin = self._artifact_worker_origin(db, binding, cleanup=True)
            if db.execute('SELECT 1 FROM runtime_artifact_closure_members '
                          'WHERE digest=? AND store_id=? AND key=? AND owner=? LIMIT 1',
                          (digest, store_id, key, owner)).fetchone():
                raise RecoveryContractError('Closure membership requires release_artifact_closure')
            for row in db.execute('SELECT digest,store_id,key,owner FROM artifact_owner WHERE operation_id=?',
                                  (operation_id,)):
                if tuple(row) != (digest, store_id, key, owner):
                    raise RecoveryContractError('Artifact operation_id reused with a different pin')
            row = db.execute('SELECT direct,worker_origin FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=?',
                             (digest, store_id, key, owner)).fetchone()
            if row is None or not row[0]:
                return
            self._check_artifact_pin_origin(origin, row[1])
            self._release_direct_artifact_pin(db, (digest, store_id, key, owner))

    @staticmethod
    def _release_direct_artifact_pin(db, key):
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.journal.chunk_scopes import has_owner
        if (db.execute('SELECT 1 FROM runtime_artifact_closure_members WHERE digest=? AND store_id=? AND key=? AND owner=?',
                      key).fetchone() or has_owner(db, key)):
            db.execute('UPDATE artifact_owner SET direct=0,worker_origin=NULL,operation_id=? '
                       'WHERE digest=? AND store_id=? AND key=? AND owner=?',
                       (identity(['closure-member-owner', *key]), *key))
        else:
            db.execute('DELETE FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=?', key)

    @staticmethod
    def _closure_owner(db, store_id, digest, key, owner):
        from demiflow.execution.contracts.recovery_contract import identity
        aggregate = (digest, store_id, key, owner)
        db.execute('INSERT OR IGNORE INTO artifact_owner(digest,store_id,key,owner,operation_id,direct,worker_origin) '
                   'VALUES (?,?,?,?,?,0,NULL)', (*aggregate, identity(['closure-member-owner', *aggregate])))

    def inspect_artifact_pin(self, fence, ref, *, owner, binding):
        digest, store_id, key = self._artifact_ref_key(ref)
        with self.execution_guard(fence) as db:
            origin = self._artifact_worker_origin(db, binding, cleanup=True)
            row = db.execute('SELECT direct,worker_origin FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=?',
                             (digest, store_id, key, owner)).fetchone()
            if row is None or not row[0]:
                return False
            self._check_artifact_pin_origin(origin, row[1])
            return True

    def retain_artifact_closure(self, fence, ref, *, owner, operation_id, allocation_scope_id=None,
                                bounds, pending_commit_id=None, binding=None, role="material", workspace_bytes=None):
        """Verify and register typed material on the original owner/GC ledger.

        ``workspace_bytes`` caps traversal within a caller's already borrowed
        operation window. It grants no memory and changes no artifact limit.
        """
        from .artifact_closures import retain
        return retain(self, fence, ref, owner=owner, operation_id=operation_id,
            allocation_scope_id=allocation_scope_id, bounds=bounds,
            pending_commit_id=pending_commit_id, binding=binding, role=role, workspace_bytes=workspace_bytes)

    def has_reusable_artifact_closure(self, ref, *, role="material"):
        """Observe an exact live typed proof without taking custody.

        ``ref`` and ``role`` select the original immutable material. The bool
        only avoids redundant optional registrations; it grants no pin or
        permission to skip the normal retain's physical/dependency checks.
        Missing proofs return False; corrupt or reclaiming proofs still fail.
        """
        from .artifact_closures import reuse
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        self._artifact_ref_key(ref)
        if role not in ('material', 'evidence'):
            raise DataflowError('INVALID_CONTRACT', 'Closure observation requires an exact typed role')
        return reuse(self, ref, role) is not None

    def closure_scope(self, ref, *, owner):
        """Read the exact complete owner's recorded scope; absence is not None."""
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document, identifier
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        expected = document(asdict(ref))
        with self._connection() as db:
            rows = db.execute('SELECT substr(CAST(root_document AS BLOB),1,8193),status,allocation_scope_id,operation_id '
                'FROM runtime_artifact_closures WHERE store_id=? AND digest=? AND key=? AND owner=? LIMIT 2',
                (store_id, digest, key, owner)).fetchall()
            from .artifact_closures import complete
            if len(rows) != 1 or rows[0][:2] != (expected, 'complete') or not complete(db, rows[0][3]):
                raise DataflowError('FENCED', 'Closure scope requires its exact complete original owner and root')
        return rows[0][2]

    def retire_artifact_scope(self, fence, allocation_scope_id, *, owner, transfer_operation_id, binding=None):
        """Retire only the original producer after complete takeover or actual cleanup."""
        from demiflow.execution.journal.chunk_custody import retire
        return retire(self, fence, allocation_scope_id, owner=owner,
                      transfer_operation_id=transfer_operation_id, binding=binding)

    def settled_artifact_scopes(self, fence, action_id, *, after='', limit=64):
        """Read durable settlement facts; logical release still belongs to 03/13."""
        from demiflow.execution.contracts.recovery_contract import identifier
        identifier(action_id)
        if after:
            identifier(after)
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError('Scope settlement page exceeds budget')
        with self.execution_guard(fence) as db:
            rows = db.execute("SELECT s.scope_id FROM runtime_artifact_scopes s WHERE s.action_id=? "
                "AND s.scope_id>? AND s.status='settled' AND s.unused_bytes=0 "
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_scope_producers p WHERE p.scope_id=s.scope_id AND p.status!='retired') "
                'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_staging t LEFT JOIN runtime_dataflow_settlements d '
                'USING(reservation_id) WHERE t.allocation_scope_id=s.scope_id AND d.reservation_id IS NULL) '
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closures c WHERE c.allocation_scope_id=s.scope_id AND c.status='registering') "
                "AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_gc g WHERE g.allocation_scope_id=s.scope_id AND g.status!='done') "
                'ORDER BY s.scope_id LIMIT ?', (action_id, after, limit + 1)).fetchall()
        values = tuple(row[0] for row in rows[:limit])
        return values, values[-1] if len(rows) > limit else None

    def prior_worker_boot(self, *, allocation_id, fence):
        """Read the birth in the original logical authority when the host omits it."""
        with self._connection() as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_worker_bindings' "
                          "AND type='table'").fetchone() is None:
                return None
            row = db.execute(
                "SELECT json_extract(document,'$.boot_id') FROM runtime_worker_bindings "
                "WHERE allocation_id=? AND json_extract(document,'$.fence')=?", (allocation_id, fence)).fetchone()
        return row[0] if row is not None else None

    def recoverable_driver_closure(self, ref, *, owner):
        """Check the exact complete or already releasing closure on the original ledger."""
        from dataclasses import asdict
        from demiflow.execution.contracts.recovery_contract import document, identifier

        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        with self._connection() as db:
            row = db.execute(
                'SELECT root_document,worker_origin,status FROM runtime_artifact_closures '
                'WHERE store_id=? AND digest=? AND key=? AND owner=?', (store_id, digest, key, owner)).fetchone()
        return (row is not None and row[:2] == (document(asdict(ref)).decode(), None)
                and row[2] in {'complete', 'releasing'})

    def release_artifact_closure(self, fence, ref, *, owner, operation_id, binding=None):
        """Drop only one completed membership, leaving other roots and pins live."""
        from .artifact_closures import drain
        with self.execution_guard(fence) as db:
            self._release_artifact_closure(db, ref, owner=owner, operation_id=operation_id, binding=binding)
        drain(self, fence=fence)

    def _release_artifact_closure(self, db, ref, *, owner, operation_id, binding=None):
        """Retire the exact owner inside the caller's original fenced transaction.

        This performs the same custody checks as the public release. It does
        no physical I/O; the existing bounded drain runs after commit.
        """
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document, identifier
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        identifier(operation_id)
        root = document(asdict(ref)).decode()
        origin = self._artifact_worker_origin(db, binding, cleanup=True)
        closure = db.execute('SELECT operation_id,root_document,worker_origin,status,release_operation_id '
                              'FROM runtime_artifact_closures WHERE store_id=? AND digest=? AND key=? AND owner=?',
                              (store_id, digest, key, owner)).fetchone()
        if closure is None or closure[1] != root:
            raise DataflowError('FENCED', 'Artifact release lacks the exact original root and owner')
        self._check_artifact_pin_origin(origin, closure[2])
        if closure[4] not in (None, operation_id):
            raise DataflowError('FENCED', 'Artifact release differs from the original operation')
        if closure[3] == 'registering':
            raise DataflowError('UNKNOWN_EFFECT', 'Incomplete artifact membership remains held')
        closure_id = closure[0]
        if closure[3] != 'released' and db.execute('SELECT 1 FROM runtime_artifact_closures '
                'WHERE operation_id=? AND pending_commit_id IS NOT NULL', (closure_id,)).fetchone():
            raise DataflowError('UNKNOWN_EFFECT', 'Pending-cut material awaits its original recovery generation CAS')
        if db.execute('SELECT 1 FROM runtime_artifact_closures WHERE release_operation_id=? AND operation_id<>?',
                      (operation_id, closure_id)).fetchone():
            raise DataflowError('INVALID_CONTRACT', 'Artifact release operation belongs to another root')
        from .artifact_closures import retire_owner
        retire_owner(db, closure_id, operation_id)

    def release_materialized_owner(self, ref, *, owner, pin_operation_id):
        """Drop one driver's handle pin after its execution scope has ended.

        This consumes only the exact original pin capability. It cannot publish,
        refund storage, delete objects or mutate another owner's/historical pin.
        Worker artifact commands continue to require the live execution fence.
        """
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        identifier(pin_operation_id)
        with self._transaction() as db:
            row = db.execute('SELECT operation_id FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=? AND direct=1',
                (digest, store_id, key, owner)).fetchone()
            if row is None:
                return
            if row[0] != pin_operation_id:
                raise RecoveryContractError('Materialized release does not own the original pin')
            self._release_direct_artifact_pin(db, (digest, store_id, key, owner))

    def release_materialized_closure_owner(self, ref, *, owner, retain_operation_id):
        """Retire one original driver handle's closure after execution has ended.

        The original relation issues a bounded local capability for that closure
        and its proved dependencies. Only 14 verifies and removes physical bodies;
        the three original transactions recheck the same capability and holds.
        """
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document, identifier, identity
        digest, store_id, key = self._artifact_ref_key(ref)
        identifier(owner)
        identifier(retain_operation_id)
        root = document(asdict(ref)).decode()
        release = identity(['materialized-closure-release-v1', retain_operation_id, owner, asdict(ref)])
        from .artifact_closures import retire_owner, drain
        from .materialized_release import issue
        deadline = min(time.monotonic() + 5, self._maintenance_deadline or float('inf'))
        with self._transaction() as db:
            row = db.execute('SELECT root_document,worker_origin,status,release_operation_id,'
                'pending_commit_id,recovery_role FROM runtime_artifact_closures '
                'WHERE operation_id=? AND store_id=? AND digest=? AND key=? AND owner=?',
                (retain_operation_id, store_id, digest, key, owner)).fetchone()
            if (row is None or row[0] != root or row[1] is not None
                    or row[3] not in (None, release) or row[4:] != (None, None)):
                raise DataflowError('FENCED', 'Materialized closure release lacks its original driver capability')
            if row[2] not in ('complete', 'releasing', 'released'):
                raise DataflowError('UNKNOWN_EFFECT', 'Incomplete materialized closure remains held')
            retire_owner(db, retain_operation_id, release)
            authority = issue(self, db, retain_operation_id, deadline=deadline)
        drain(self, deadline=deadline, materialized_release=authority)

    def artifact_owners(self, ref, *, limit, cursor=None):
        """Bounded keyset page of pins for one ref; a failed page raises, never empty."""
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        digest, store_id, key = self._artifact_ref_key(ref)
        if type(limit) is not int or not 1 <= limit <= 1024:
            raise RecoveryContractError('Artifact owner page limit is invalid')
        if cursor is not None:
            identifier(cursor)
        with self._connection() as db:
            if cursor is None:
                rows = db.execute('SELECT owner FROM artifact_owner WHERE digest=? AND store_id=? AND key=? '
                                  'ORDER BY owner LIMIT ?', (digest, store_id, key, limit + 1)).fetchall()
            else:
                rows = db.execute('SELECT owner FROM artifact_owner WHERE digest=? AND store_id=? AND key=? '
                                  'AND owner>? ORDER BY owner LIMIT ?',
                                  (digest, store_id, key, cursor, limit + 1)).fetchall()
        owners = tuple(row[0] for row in rows[:limit])
        return owners, owners[-1] if len(rows) > limit else None

    def bind_dataflow_gc_protocol(self, fence, inode, *, fresh):
        """Only a namespace born under the physical lease protocol is eligible."""
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from demiflow.execution.storage.lease import NAME, validate_identity, journal_identity
        inode = validate_identity(inode)
        with self.execution_guard(fence) as db:
            old = self._dataflow_gc_protocol_row(db)
            if old is not None:
                if journal_identity(old) != inode:
                    raise RecoveryContractError('Published object lease was replaced')
                return bool(old[2])
            legacy = db.execute('SELECT 1 FROM runtime_dataflow_objects LIMIT 1').fetchone()
            legacy = legacy or db.execute('SELECT 1 FROM runtime_dataflow_staging LIMIT 1').fetchone()
            eligible = bool(fresh and not legacy)
            if len(inode) == 2:
                device, number = inode
                document = None
            else:
                # dev_t remains useful creator-host evidence, but is never a
                # cross-host identity. The original row owns the versioned fact.
                device = (self.directory / '.dataflow-store' / NAME).lstat().st_dev
                number = inode[3]
                document = json.dumps(list(inode), separators=(',', ':'))
            db.execute('INSERT INTO runtime_dataflow_gc_protocol '
                       '(singleton,device,inode,eligible,identity_json) VALUES (1,?,?,?,?)',
                       (device, number, int(eligible), document))
            return eligible

    @staticmethod
    def _dataflow_gc_protocol_row(db):
        try:
            row = db.execute('SELECT device,inode,eligible,identity_json FROM runtime_dataflow_gc_protocol').fetchone()
        except sqlite3.OperationalError as exc:
            if 'no such column: identity_json' not in str(exc):
                raise
            return db.execute('SELECT device,inode,eligible FROM runtime_dataflow_gc_protocol').fetchone()
        return row[:3] if row is not None and row[3] is None else row

    def dataflow_gc_protocol(self):
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_dataflow_gc_protocol'").fetchone():
                return None
            return self._dataflow_gc_protocol_row(db)

    def pending_dataflow_gc(self, *, mode=None, action_id=None):
        from demiflow.execution.journal.chunk_gc import where
        suffix, parameters = where(mode=mode, action_id=action_id)
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_dataflow_gc'").fetchone():
                return False
            if 'mode' not in {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_gc)')}:
                if action_id is not None:
                    return False
                suffix, parameters = where(mode=mode, mode_column="'run_exclusive'")
            return db.execute("SELECT 1 FROM runtime_dataflow_gc g WHERE g.status!='done'" + suffix + ' LIMIT 1',
                              parameters).fetchone() is not None

    def dataflow_gc_intents(self, *, limit=64, mode=None, action_id=None):
        from demiflow.execution.journal.chunk_gc import GC_FIELDS, intent, where
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError('GC intent page exceeds budget')
        suffix, parameters = where(mode=mode, action_id=action_id)
        with self._connection() as db:
            modern = 'mode' in {r[1] for r in db.execute('PRAGMA table_info(runtime_dataflow_gc)')}
            if not modern:
                if action_id is not None:
                    return []
                suffix, parameters = where(mode=mode, mode_column="'run_exclusive'")
            fields = ','.join('g.' + name for name in GC_FIELDS) if modern else (
                ','.join('g.' + name for name in GC_FIELDS[:8]) + ",'run_exclusive',NULL,NULL,NULL")
            rows = db.execute('SELECT ' + fields +
                " FROM runtime_dataflow_gc g WHERE g.status!='done'" + suffix + ' ORDER BY g.gc_id LIMIT ?',
                (*parameters, limit)).fetchall()
        return [intent(row) for row in rows]

    def prepare_dataflow_gc(self, fence, *, store_id, digest, size, charge_id, inode, checkpoint=None,
                            mode='run_exclusive', allocation_scope_id=None, root_revision=None, physical_proof=None):
        with self.execution_guard(fence) as db:
            return self._prepare_dataflow_gc_in_transaction(db, fence,
                store_id=store_id, digest=digest, size=size, charge_id=charge_id, inode=inode,
                checkpoint=checkpoint, mode=mode, allocation_scope_id=allocation_scope_id,
                root_revision=root_revision, physical_proof=physical_proof)

    def prepare_operator_gc_page(self, fence, items):
        """Prepare at most eight actually held operator objects atomically.

        The same original custody and physical EX checks apply to each item.
        No rename is permitted before this transaction has committed.
        """
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        if (type(items) is not tuple or not 1 <= len(items) <= 8
                or any(type(item) is not tuple or len(item) != 6 for item in items)):
            raise RecoveryContractError('GC prepare needs its bounded original object page')
        with self.execution_guard(fence) as db:
            return tuple(self._prepare_dataflow_gc_in_transaction(db, fence,
                store_id=store, digest=digest, size=size, charge_id=charge, inode=inode,
                mode='operator_object', physical_proof=proof)
                for store, digest, size, charge, inode, proof in items)

    def _prepare_dataflow_gc_in_transaction(self, db, fence, *, store_id, digest, size, charge_id, inode, checkpoint=None,
                            mode='run_exclusive', allocation_scope_id=None, root_revision=None, physical_proof=None):
        from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
        from demiflow.execution.storage.lease import exclusive_here
        from demiflow.execution.journal.chunk_gc import GC_FIELDS, intent, require_unowned, require_candidate, physical
        if mode not in ('run_exclusive', 'chunk_object', 'operator_object'):
            raise RecoveryContractError('Unknown original GC mode')
        if mode == 'run_exclusive':
            if (allocation_scope_id is not None or root_revision is not None or physical_proof is not None
                    or not exclusive_here(self.directory / '.dataflow-store')):
                raise RecoveryContractError('GC requires the original exclusive physical lease')
        elif checkpoint is not None:
            raise RecoveryContractError('Object GC cannot replace the original checkpoint pause')
        elif mode == 'operator_object' and (allocation_scope_id is not None or root_revision is not None):
            raise RecoveryContractError('Operator material cannot invent an original chunk scope or global revision')
        if (type(inode) is not tuple or len(inode) != 2
                or any(type(value) is not int or not 0 <= value < 2**63 for value in inode)):
            raise RecoveryContractError('GC requires its original physical object identity')
        gc_id = identity(['dataflow-published-gc-v1', store_id, digest, charge_id])
        old = db.execute('SELECT ' + ','.join(GC_FIELDS) + ' FROM runtime_dataflow_gc WHERE gc_id=?',
                         (gc_id,)).fetchone()
        if old is not None:
            previous = intent(old)
            if (previous['store_id'], previous['digest'], previous['bytes'], previous['charge_id'],
                    previous['mode'], previous['allocation_scope_id'], previous['root_revision'], previous['inode']) != (
                    store_id, digest, size, charge_id, mode, allocation_scope_id, root_revision, inode[1]):
                raise RecoveryContractError('GC changed its original allocation or responsibility')
            if mode in ('chunk_object', 'operator_object'):
                phase = {'prepared': 'prepare', 'quarantined': 'quarantine', 'done': 'finish'}[previous['status']]
                physical(self, db, previous, physical_proof, phase=phase)
            elif previous['device'] != inode[0] or previous['physical_proof'] != physical_proof:
                raise RecoveryContractError('GC changed its original physical proof or device')
            return gc_id
        if checkpoint is not None:
            from demiflow.execution.journal.checkpoint_gc import require_ready, require_retired_object
            action_id, pause_id, bounds = checkpoint
            purpose = require_ready(db, fence, action_id, pause_id, bounds)
            require_retired_object(db, purpose, store_id=store_id, digest=digest, charge_id=charge_id)
        obj = db.execute('SELECT bytes,charge_id FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                         (store_id, digest)).fetchone()
        if obj != (size, charge_id):
            raise RecoveryContractError('GC does not own this object allocation')
        require_unowned(db, store_id, digest)
        proof = None
        if mode == 'chunk_object':
            require_candidate(db, scope_id=allocation_scope_id, revision=root_revision,
                              store_id=store_id, digest=digest, charge_id=charge_id)
        elif mode == 'operator_object':
            from .operator_gc import require_candidate as require_operator_candidate
            require_operator_candidate(db, store_id=store_id, digest=digest, charge_id=charge_id)
        if mode in ('chunk_object', 'operator_object'):
            proof = physical(self, db, dict(gc_id=gc_id, store_id=store_id, digest=digest, bytes=size,
                             inode=inode[1], allocation_scope_id=allocation_scope_id, mode=mode, charge_id=charge_id),
                             physical_proof, phase='prepare')
        if db.execute('SELECT count(*) FROM runtime_dataflow_gc').fetchone()[0] >= 100000:
            raise RecoveryContractError('GC journal count exceeds budget')
        db.execute('INSERT INTO runtime_dataflow_gc (' + ','.join(GC_FIELDS) + ') VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
            (gc_id, store_id, digest, size, charge_id, *inode, 'prepared', mode,
             allocation_scope_id, root_revision, proof))
        return gc_id

    def confirm_dataflow_gc_quarantine(self, fence, gc_id, *, physical_proof=None):
        with self.execution_guard(fence) as db:
            self._confirm_dataflow_gc_quarantine_in_transaction(db, gc_id, physical_proof=physical_proof)

    def confirm_operator_gc_quarantine_page(self, fence, items):
        """Confirm a bounded page of actual quarantines before any unlink."""
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        if (type(items) is not tuple or not 1 <= len(items) <= 8
                or any(type(item) is not tuple or len(item) != 2 for item in items)):
            raise RecoveryContractError('GC quarantine needs its bounded original object page')
        for gc_id, _ in items:
            identifier(gc_id)
        with self.execution_guard(fence) as db:
            for gc_id, proof in items:
                self._confirm_dataflow_gc_quarantine_in_transaction(db, gc_id,
                    physical_proof=proof, operator_only=True)

    def _confirm_dataflow_gc_quarantine_in_transaction(self, db, gc_id, *, physical_proof=None,
                                                      operator_only=False):
        from demiflow.execution.journal.chunk_gc import GC_FIELDS, intent, physical
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        row = db.execute('SELECT ' + ','.join(GC_FIELDS) + ' FROM runtime_dataflow_gc WHERE gc_id=?', (gc_id,)).fetchone()
        if row is None:
            raise RecoveryContractError('GC lacks its original prepared intent')
        item = intent(row)
        if operator_only and item['mode'] != 'operator_object':
            raise RecoveryContractError('GC page requires its original operator purpose')
        if item['status'] == 'done':
            return
        if item['mode'] in ('chunk_object', 'operator_object'):
            physical(self, db, item, physical_proof, phase='quarantine')
        elif physical_proof is not None:
            raise RecoveryContractError('Physical object proof cannot change the original GC mode')
        db.execute("UPDATE runtime_dataflow_gc SET status='quarantined' WHERE gc_id=? AND status='prepared'", (gc_id,))

    def finish_dataflow_gc(self, fence, gc_id, *, physical_proof=None):
        """Refund the original allocation once, after its actual physical removal."""
        with self.execution_guard(fence) as db:
            return self._finish_dataflow_gc_in_transaction(db, gc_id, physical_proof=physical_proof)

    def finish_dataflow_gc_page(self, fence, items):
        """Settle at most eight already removed objects in one original transaction.

        The caller keeps each object's original collector root alive. Every
        item still verifies its durable quarantine, physical absence and charge.
        Any failure rolls back the entire page, leaving all original receipts.
        """
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        if (type(items) is not tuple or not 1 <= len(items) <= 8
                or any(type(item) is not tuple or len(item) != 2 for item in items)):
            raise RecoveryContractError('GC refund needs its bounded original page')
        for gc_id, _ in items:
            identifier(gc_id)
        with self.execution_guard(fence) as db:
            return tuple(self._finish_dataflow_gc_in_transaction(db, gc_id, physical_proof=proof)
                         for gc_id, proof in items)

    def _finish_dataflow_gc_in_transaction(self, db, gc_id, *, physical_proof=None):
        """Refund the original allocation once, after its actual physical removal."""
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from demiflow.execution.storage.lease import exclusive_here
        from demiflow.execution.journal.chunk_gc import GC_FIELDS, intent, physical, require_unowned
        row = db.execute('SELECT ' + ','.join(GC_FIELDS) + ' FROM runtime_dataflow_gc WHERE gc_id=?', (gc_id,)).fetchone()
        if row is None or row[7] not in ('quarantined', 'done'):
            raise RecoveryContractError('GC lacks verified physical quarantine')
        item = intent(row)
        if item['status'] == 'done':
            return 0
        if item['mode'] in ('chunk_object', 'operator_object'):
            physical(self, db, item, physical_proof, phase='finish')
        elif physical_proof is not None or not exclusive_here(self.directory / '.dataflow-store'):
            raise RecoveryContractError('GC refund requires exclusive physical reconciliation')
        from demiflow.execution.storage.gc import gc_paths, gc_sibling
        target, quarantine = gc_paths(self, item)
        if target.exists() or quarantine.exists() or gc_sibling(target, item['gc_id']).exists():
            raise RecoveryContractError('GC physical removal is not confirmed')
        store_id, digest, size, charge_id = (item[name] for name in ('store_id', 'digest', 'bytes', 'charge_id'))
        require_unowned(db, store_id, digest)
        obj = db.execute('SELECT bytes,charge_id FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                         (store_id, digest)).fetchone()
        charge = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                            (charge_id,)).fetchone()
        if obj != (size, charge_id) or charge != (size,):
            raise RecoveryContractError('GC allocation charge changed')
        db.execute("UPDATE runtime_reservations SET amount=0 WHERE name='artifact_staging_bytes' AND reservation_id=?", (charge_id,))
        from .operator_storage import refund as refund_operator_storage
        returned_to_plan = refund_operator_storage(db, charge_id, size)
        db.execute("UPDATE runtime_budgets SET consumed=consumed-? WHERE name='artifact_staging_bytes'", (size - returned_to_plan,))
        db.execute('DELETE FROM runtime_dataflow_objects WHERE store_id=? AND digest=?', (store_id, digest))
        db.execute("UPDATE runtime_dataflow_gc SET status='done' WHERE gc_id=?", (gc_id,))
        # The original physical allocation is unique even when several scopes
        # used deduplicated content. Closed scopes never regain spendable L.
        db.execute("UPDATE runtime_artifact_scope_members SET status='removed' WHERE store_id=? AND digest=?",
                   (store_id, digest))
        return size

    def operator_gc_action(self, charge_id):
        """Read this allocation's original positively retired operator action."""
        from .operator_gc import action
        from ..contracts.recovery_contract import identifier
        identifier(charge_id)
        with self._connection() as db:
            return action(db, charge_id)

    def bind_execution_action(self, fence, action_id, declaration):
        from demiflow.execution.contracts.recovery_contract import document, identifier, RecoveryContractError
        identifier(action_id)
        raw = document(declaration).decode()
        with self.execution_guard(fence) as db:
            old = db.execute('SELECT declaration FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
            if old is not None and old[0] != raw:
                raise RecoveryContractError('Action semantic/source identity differs on resume')
            if old is None:
                if db.execute('SELECT count(*) FROM runtime_actions').fetchone()[0] >= 1024:
                    raise RecoveryContractError('Execution action count exceeds budget')
                db.execute('INSERT INTO runtime_actions(action_id,declaration,snapshot,result) VALUES (?,?,NULL,NULL)', (action_id, raw))
        return self.execution_action(action_id)

    def execution_action(self, action_id):
        from .run_reader import _ReadonlyJournal
        with self._connection() as db:
            return _ReadonlyJournal(self.directory, connection=db).execution_action(action_id)

    def native_recovery_action_ids(self, fence, *, bounds):
        """Read every original native action identity, including unconfirmed work."""
        from .run_reader import native_recovery_ids
        return native_recovery_ids(self, fence, bounds=bounds)

    def native_recovery_commit_scopes(self, fence, action_id, *, bounds):
        """Read the native action and all original child commit identities."""
        from .run_reader import native_recovery_ids
        return native_recovery_ids(self, fence, bounds=bounds, parent_action_id=action_id)

    def native_recovery_commit_scope(self, fence, scope_id, *, bounds):
        """Read the exact original action or child declaration for recovery.

        The bounded result carries ``scope_id``, ``parent_action_id`` (None for
        an original action), and its own ``declaration``. Missing, ambiguous or
        orphaned identities are errors; no declaration is inherited or invented.
        This passive fact grants neither publication nor a source window.
        """
        from .run_reader import native_recovery_commit_scope
        return native_recovery_commit_scope(self, fence, scope_id, bounds=bounds)

    def operator_checkpoint_plan_registered(self, action_id):
        """Whether original independent recovery owns this action's preflight.

        This passive dispatch fact proves no final result and grants no work.
        The original protocol must still verify complete heads and materials.
        """
        from .operator_checkpoints import plan_registered
        return plan_registered(self, action_id)

    def native_recovery_material_page(self, fence, *, kind, bounds, after=(), limit=32):
        """Read original custody facts without inferring their recovery disposition."""
        from .run_reader import native_recovery_material_page
        return native_recovery_material_page(self, fence, kind=kind, bounds=bounds,
                                             after=after, limit=limit)

    def set_action_snapshot(self, fence, action_id, snapshot):
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        raw = document(snapshot).decode()
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT snapshot FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
            if row is None or row[0] is not None and row[0] != raw:
                raise RecoveryContractError('Fixed source snapshot differs')
            db.execute('UPDATE runtime_actions SET snapshot=? WHERE action_id=?', (raw, action_id))

    @staticmethod
    def _control_document(db, table, *, action_id=None, memory_admission=None):
        # The trusted caller supplies one of the original two fact tables.
        # Probe returns integers only; CASE rejects a concurrent larger value
        # before SQLite transfers text to Python. Default readers stay unchanged.
        if table not in {'runtime_identity', 'runtime_sources'}:
            raise ValueError('Unknown original control document table')
        where, args = (' WHERE action_id=?', (action_id,)) if table == 'runtime_sources' else ('', ())
        if memory_admission is None:
            row = db.execute('SELECT document FROM ' + table + where, args).fetchone()
            return json.loads(row[0]) if row else None
        size = db.execute('SELECT length(CAST(document AS BLOB)) FROM ' + table + where, args).fetchone()
        if size is None:
            return None
        memory_admission.reserve_raw(size[0])
        row = db.execute('SELECT CASE WHEN length(CAST(document AS BLOB))<=? THEN document END FROM '
                         + table + where, (size[0], *args)).fetchone()
        if row is None:
            return None
        if row[0] is None:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('BUDGET_EXCEEDED', 'Original control fact grew beyond admitted raw room')
        return memory_admission.decode(row[0])

    def source_binding(self, action_id, *, memory_admission=None):
        with self._connection() as db:
            return self._control_document(db, 'runtime_sources', action_id=action_id,
                                          memory_admission=memory_admission)

    def artifact_domain_proof(self, *, store_id, host_id, action_id=None,
                              allocation_scope_id=None, max_bytes):
        """Return one original bounded host fact, without granting physical IO."""
        from .artifact_domains import read
        with self._connection() as db:
            db.execute('BEGIN')
            return read(db, store_id=store_id, host_id=host_id, action_id=action_id,
                        allocation_scope_id=allocation_scope_id, max_bytes=max_bytes)

    def artifact_scope_action(self, allocation_scope_id):
        """Locate the original action for a scope's sealed history read."""
        from .artifact_domains import scope_action
        with self._connection() as db:
            return scope_action(db, allocation_scope_id)

    def prepare_external_challenge(self, fence, *, action_id, occurrence_id, declaration, bounds):
        """Admit and record one sealed persistent-provider challenge before IO."""
        from .artifact_domains import prepare_external_challenge
        return prepare_external_challenge(self, fence, action_id=action_id,
            occurrence_id=occurrence_id, declaration=declaration, bounds=bounds)

    def settle_external_challenge(self, fence, *, operation_id, bounds):
        """Settle only 14's actually closed original challenge publication."""
        from .artifact_domains import settle_external_challenge
        return settle_external_challenge(self, fence, operation_id=operation_id, bounds=bounds)

    @contextmanager
    def external_challenge_publication(self, fence, *, operation_id, bounds):
        """Hold the original publication fence until actual physical settlement."""
        from .artifact_domains import external_challenge_publication
        with external_challenge_publication(self, fence, operation_id=operation_id, bounds=bounds) as prior:
            yield prior

    def register_external_content_binding(self, fence, *, action_id, occurrence_id,
                                          declaration, proof, challenge_ref, bounds):
        """Bind a sealed occurrence to its actually verified persistent domain."""
        from .artifact_domains import register_external_content_binding
        return register_external_content_binding(self, fence, action_id=action_id,
            occurrence_id=occurrence_id, declaration=declaration, proof=proof,
            challenge_ref=challenge_ref, bounds=bounds)

    def external_content_binding(self, reference, *, bounds):
        """Read the original provider provenance for a typed material dependency."""
        from .artifact_domains import external_content_binding
        return external_content_binding(self, reference, bounds=bounds)

    def external_publication_binding(self, fence, *, parent_action_id, scope_action_id,
                                     occurrence_id, target_identity, provider,
                                     store_identity, host_id, bounds):
        """Read the original child WriteOp's registered actual Driver domain.

        The actual 08 host observation and exact sealed parent/child target
        must match original registration. This bounded query creates no
        challenge, writer, publication, or GC authorization.
        """
        from .artifact_domains import external_publication_binding
        return external_publication_binding(self, fence, parent_action_id=parent_action_id,
            scope_action_id=scope_action_id, occurrence_id=occurrence_id,
            target_identity=target_identity, provider=provider, store_identity=store_identity,
            host_id=host_id, bounds=bounds)

    def request_child_process_page(self, fence, *, allocation_id, after=None, limit=32, bounds):
        """Read a complete-count, revision-bound page of original child members."""
        from .child_process_facts import page
        return page(self, fence, allocation_id=allocation_id, after=after, limit=limit, bounds=bounds)

    def request_child_process_owner(self, fence, *, allocation_id, bounds):
        """Read original child/sender coordinates even when the census is empty.

        Returns the immutable original run/attempt/fence/scope/allocation/boot,
        or None when no original birth owner is recorded. This neither upgrades
        legacy coverage nor verifies physical exit, and never infers an attempt.
        """
        from .child_process_facts import owner
        return owner(self, fence, allocation_id=allocation_id, bounds=bounds)

    def record_request_sender(self, fence, binding, *, bounds, provider_uid=None):
        """Record one authenticated physical sender before its first share grant.

        Repeated logical works retain the same allocation birth. The original
        resource row and its run coverage count change in one fenced transaction.
        """
        from .request_sender_history import record_admission
        record_admission(self, fence, binding, provider_uid=provider_uid, bounds=bounds)

    def request_senders_exited(self, *, run_id, prior_attempt, bounds):
        """Verify every admitted earlier sender against original physical exit facts.

        Missing or legacy coverage never grants permission. This does not prove
        a paid response or checkpoint; their original authorities still decide.
        """
        from .request_sender_history import prior_senders_exited
        return prior_senders_exited(self, run_id=run_id, prior_attempt=prior_attempt, bounds=bounds)

    def bind_source(self, fence, action_id, binding):
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        raw = document(binding).decode()
        with self.execution_guard(fence) as db:
            old = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (action_id,)).fetchone()
            if old is not None and old[0] != raw:
                raise RecoveryContractError('Fixed source binding differs')
            db.execute('INSERT OR IGNORE INTO runtime_sources(action_id,document) VALUES (?,?)', (action_id, raw))

    @staticmethod
    def _checkpoint_root(db, fence, cut_key, bounds, *, open_only=False):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_closed_key, checkpoint_storage_key, decode_checkpoint_storage_binding)
        row = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_cut_key=?',
                         (cut_key, cut_key)).fetchone()
        if row is None:
            raise DataflowError('FENCED', 'Checkpoint storage has no original cut registration')
        root = decode_checkpoint_storage_binding(row[0].encode(), bounds=bounds)
        configuration = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
        attempt, actual_fence = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        if ((root['run_id'], root['attempt'], root['fence']) != (configuration['run_id'], attempt, fence)
                or actual_fence != fence or cut_key != checkpoint_storage_key(root['action_id'], root['cut_id'])):
            raise DataflowError('FENCED', 'Checkpoint storage belongs to another original run owner')
        closed = db.execute('SELECT 1 FROM runtime_sources WHERE action_id=? AND checkpoint_cut_key=?',
                            (checkpoint_closed_key(root['action_id'], root['cut_id']), cut_key)).fetchone()
        if open_only and closed:
            raise DataflowError('FENCED', 'Checkpoint storage is closed to new captures and writes')
        return root, bool(closed)

    def reserve_checkpoint_plan(self, fence, action_id, *, physical_digest):
        """Reserve the original sealed next-cut P before dispatching business work."""
        from demiflow.execution.journal.checkpoint_plans import reserve
        return reserve(self, fence, action_id, physical_digest=physical_digest)

    def checkpoint_plan_capacity(self, action_id, *, physical_digest):
        """Read available plan bytes, excluding material still physically retained."""
        from demiflow.execution.journal.checkpoint_plans import capacity
        return capacity(self, action_id, physical_digest=physical_digest)

    def ensure_checkpoint_plan_capacity(self, fence, action_id, *, physical_digest):
        """Refill next-cut P from actual free space, returning False for backpressure."""
        from demiflow.execution.journal.checkpoint_plans import ensure
        return ensure(self, fence, action_id, physical_digest=physical_digest)

    def register_checkpoint_storage(self, fence, *, binding, bounds):
        """Fix one cut's logical scope and its optional original plan P."""
        from demiflow.execution.contracts.dataflow import thaw_json
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.local_boundary import checkpoint_storage_key, decode_checkpoint_storage_binding
        from demiflow.execution.contracts.recovery_contract import document
        value = decode_checkpoint_storage_binding(binding, bounds=bounds)
        cut_key = checkpoint_storage_key(value['action_id'], value['cut_id'])
        raw = document(thaw_json(value)).decode()
        from demiflow.execution.journal.checkpoint_plans import cut_plan
        plan_facts = cut_plan(self, value, bounds=bounds)
        if len(raw.encode()) + 128 > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Checkpoint root leaves no space for its closed marker')
        with self.execution_guard(fence) as db:
            from demiflow.execution.journal.checkpoint_gc import require_unpaused
            require_unpaused(db, value['action_id'])
            if (db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoint_plans'").fetchone()
                    and db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                                   (value['action_id'],)).fetchone()):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Operator checkpoints cannot join a global cut')
            configuration = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
            attempt, actual_fence = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
            if ((value['run_id'], value['attempt'], value['fence']) != (configuration['run_id'], attempt, fence)
                    or actual_fence != fence):
                raise DataflowError('FENCED', 'Checkpoint root has a different original run owner')
            if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NULL',
                              (value['action_id'],)).fetchone():
                raise DataflowError('FENCED', 'Checkpoint root requires its original unfinished action')
            old = db.execute('SELECT document,checkpoint_cut_key FROM runtime_sources WHERE action_id=?',
                             (cut_key,)).fetchone()
            if old is not None:
                if old != (raw, cut_key):
                    raise DataflowError('FENCED', 'Immutable checkpoint root changed')
                self._checkpoint_root(db, fence, cut_key, bounds, open_only=True)
                return cut_key
            if db.execute("SELECT 1 FROM runtime_sources WHERE action_id=checkpoint_cut_key "
                          "AND json_extract(document,'$.action_id')=? LIMIT 1", (value['action_id'],)).fetchone():
                raise DataflowError('CAPACITY_PENDING', 'Original action still owns an unsettled checkpoint candidate')
            if value['reserved_bytes'] is not None and value['reserved_bytes'] > bounds.max_spill_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Checkpoint P exceeds its original storage bound')
            # This is the same original reservation subsequently split into writer
            # reservations, never an extra grant alongside their charged bytes.
            from demiflow.execution.journal.checkpoint_plans import borrow_cut
            plan_key = borrow_cut(self, db, value, cut_key, plan_facts)
            if plan_key is None and value['reserved_bytes'] is not None:
                self.reserve_budgets_in_transaction(db, cut_key,
                    {'artifact_staging_bytes': (value['reserved_bytes'], bounds.max_spill_bytes)})
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key,checkpoint_plan_key) VALUES (?,?,?,?)',
                       (cut_key, raw, cut_key, plan_key))
        return cut_key

    def begin_checkpoint_storage_pause(self, fence, action_id, *, pause_id, expected_revision,
                                       confirmed_commit_id, bindings, bounds):
        from demiflow.execution.journal.checkpoint_gc import begin
        return begin(self, fence, action_id, pause_id=pause_id, expected_revision=expected_revision,
                     confirmed_commit_id=confirmed_commit_id, bindings=bindings, bounds=bounds)

    def record_checkpoint_storage_pause(self, fence, action_id, *, pause_id, binding, facts, bounds):
        from demiflow.execution.journal.checkpoint_gc import record
        return record(self, fence, action_id, pause_id=pause_id, binding=binding, facts=facts, bounds=bounds)

    def checkpoint_storage_participant(self, fence, action_id, *, pause_id, allocation_id, bounds):
        from demiflow.execution.journal.checkpoint_gc import participant
        return participant(self, fence, action_id, pause_id=pause_id, allocation_id=allocation_id, bounds=bounds)

    def end_checkpoint_storage_pause(self, fence, action_id, *, pause_id, binding, facts, bounds):
        from demiflow.execution.journal.checkpoint_gc import end
        return end(self, fence, action_id, pause_id=pause_id, binding=binding, facts=facts, bounds=bounds)

    def register_checkpoint_capture(self, fence, *, cut_key, capture_key, binding, bounds):
        """Register immutable original work ownership before sending a capture request."""
        from demiflow.execution.contracts.dataflow import thaw_json
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.local_boundary import (
            checkpoint_capture_key, decode_checkpoint_capture_binding)
        from demiflow.execution.contracts.recovery_contract import document
        value = decode_checkpoint_capture_binding(binding, bounds=bounds)
        raw = document(thaw_json(value)).decode()
        with self.execution_guard(fence) as db:
            root, _ = self._checkpoint_root(db, fence, cut_key, bounds, open_only=True)
            unit = next((unit for unit in root['logical_units'] if unit['unit_id'] == value['unit_id']), None)
            if (unit is None or (value['cut_key'], value['cut_id'], value['plan_revision']) !=
                    (cut_key, root['cut_id'], root['plan_revision'])):
                raise DataflowError('FENCED', 'Capture differs from the original cut logical scope')
            coordinates = dict(plan_revision=root['plan_revision'], stage_id=unit['stage_id'],
                               partition_id=unit['partition_id'])
            if value['role'] == 'business':
                expected = checkpoint_capture_key(cut_key, **coordinates)
            else:
                from .capture_identity import gap_key
                expected = gap_key(value, stage_id=unit['stage_id'], partition_id=unit['partition_id'])
            if expected != capture_key:
                raise DataflowError('FENCED', 'Capture key differs from its immutable original scope')
            old = db.execute('SELECT document,checkpoint_cut_key FROM runtime_sources WHERE action_id=?',
                             (capture_key,)).fetchone()
            if old is not None:
                if old != (raw, cut_key):
                    raise DataflowError('FENCED', 'Immutable checkpoint capture changed')
                return
            if value['role'] == 'material_only' and value['schema'] != 'demiflow.checkpoint_capture.v2':
                raise DataflowError('INCOMPATIBLE_HISTORY', 'New material capture requires its versioned selected range')
            rows = db.execute('SELECT document FROM runtime_sources WHERE checkpoint_cut_key=?',
                              (cut_key,)).fetchall()
            limit = min(bounds.max_control_bytes, bounds.max_state_bytes)
            # Reserve space for the closed marker before admitting a writer.
            if len(rows) >= bounds.max_pending_events or sum(len(row[0].encode()) for row in rows) + len(raw.encode()) + 128 > limit:
                raise DataflowError('BUDGET_EXCEEDED', 'Combined checkpoint registration exceeds its original metadata bound')
            if value['works'] and not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_worker_bindings'").fetchone():
                raise DataflowError('FENCED', 'Capture has no original worker registration')
            for work in value['works']:
                row = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                                 (work['allocation_id'],)).fetchone()
                actual = json.loads(row[0]) if row else {}
                if ((actual.get('action_id'), actual.get('fence'), actual.get('boot_id'), actual.get('work_id'),
                     actual.get('assignment_epoch'), actual.get('partition_id')) !=
                        (root['action_id'], fence, work['boot_id'], work['work_id'], work['assignment_epoch'], unit['partition_id'])
                        or not actual.get('business_enabled')):
                    raise DataflowError('FENCED', 'Capture does not name the original active work and birth')
            from demiflow.execution.journal.checkpoint_completed import completed_owner, check_completed_birth
            for member in value['completed']:
                completion = completed_owner(member['completion'], root=root, unit=unit, bounds=bounds)
                if completion is not None:
                    check_completed_birth(db, completion, action_id=root['action_id'], fence=fence,
                                          digest=member['completion']['digest'])
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key) VALUES (?,?,?)',
                       (capture_key, raw, cut_key))

    def verify_released_chunk_completion(self, fence, *, completion, completion_ref):
        """Read the original released producer fact; grant no capture or work."""
        from dataclasses import asdict
        from demiflow.execution.contracts.dataflow import ArtifactRef, WorkCompletion
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import identity, document
        if (type(completion) is not WorkCompletion or type(completion_ref) is not ArtifactRef
                or completion.chunk is None or completion.fence != fence):
            raise DataflowError('FENCED', 'Durable completion needs its original released artifact')
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                             (completion.allocation_id,)).fetchone()
            binding = json.loads(row[0]) if row else {}
            released = binding.get('last_released') or {}
            if ((binding.get('action_id'), binding.get('boot_id'), binding.get('fence')) !=
                    (completion.action_id, completion.boot_id, fence)
                    or type(released.get('assignment_epoch')) is not int
                    or released['assignment_epoch'] < completion.assignment_epoch
                    or released['assignment_epoch'] == completion.assignment_epoch and
                        (released.get('work_id'), released.get('completion_ref')) !=
                        (completion.work_id, asdict(completion_ref))):
                raise DataflowError('FENCED', 'Durable completion precedes its actual released birth')
            owner = identity(['work-completion-owner-v1', completion.run_id, completion.action_id,
                completion.allocation_id, completion.boot_id, completion.work_id, completion.assignment_epoch])
            origin = json.dumps((completion.allocation_id, completion.boot_id, completion.work_id,
                                 completion.assignment_epoch), separators=(',', ':'))
            if not db.execute('SELECT 1 FROM runtime_artifact_scope_producers p '
                    'JOIN runtime_artifact_scope_roots r ON p.scope_id=r.scope_id AND p.owner=r.owner '
                    "WHERE p.owner=? AND p.worker_origin=? AND p.status='retired' "
                    'AND p.transfer_operation_id IS NOT NULL AND r.root_document=?',
                    (owner, origin, document(asdict(completion_ref)).decode())).fetchone():
                raise DataflowError('FENCED', 'Durable completion lacks its exact retired producer root')

    def checkpoint_capture_in_transaction(self, db, fence, *, action_id, checkpoint_id,
            checkpoint_capture_id, binding, allocation_scope_id, bounds, cleanup=False):
        """Read one original purpose within the caller's transaction; never authorize business RPCs."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.local_boundary import checkpoint_storage_key, decode_checkpoint_capture_binding
        cut_key = checkpoint_storage_key(action_id, checkpoint_id)
        root, closed = self._checkpoint_root(db, fence, cut_key, bounds, open_only=not cleanup)
        row = db.execute('SELECT document FROM runtime_sources WHERE action_id=? AND checkpoint_cut_key=?',
                         (checkpoint_capture_id, cut_key)).fetchone()
        if row is None:
            raise DataflowError('FENCED', 'Checkpoint write has no immutable capture registration')
        capture = decode_checkpoint_capture_binding(row[0].encode(), bounds=bounds)
        if binding is None or type(binding) is not tuple or len(binding) != 5:
            raise DataflowError('FENCED', 'Checkpoint capture requires its original worker birth and work')
        allocation, boot, work, epoch, revision = binding
        actual = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?',
                            (allocation,)).fetchone()
        value = json.loads(actual[1]) if actual else {}
        if (actual is None or actual[0] != revision
                or (value.get('action_id'), value.get('boot_id'), value.get('fence')) != (action_id, boot, fence)):
            raise DataflowError('FENCED', 'Checkpoint capture differs from its current physical birth')
        if not any((member['allocation_id'], member['boot_id'], member['work_id'], member['assignment_epoch'],
                    member['allocation_scope_id']) == (allocation, boot, work, epoch, allocation_scope_id)
                   for member in capture['works']):
            from demiflow.execution.journal.checkpoint_completed import registered_completed, check_completed_birth
            unit = next((unit for unit in root['logical_units'] if unit['unit_id'] == capture['unit_id']), None)
            completed = (None if unit is None else registered_completed(capture, root=root, unit=unit,
                bounds=bounds, binding=binding, allocation_scope_id=allocation_scope_id))
            if completed is None:
                raise DataflowError('FENCED', 'Checkpoint capture cannot authorize a different work or scope')
            from demiflow.execution.contracts.dataflow_codec import wire_digest
            check_completed_birth(db, completed, action_id=action_id, fence=fence,
                                  digest=wire_digest(completed, 'WorkCompletion', bounds))
        return cut_key, json.dumps(binding[:4], separators=(',', ':')), closed

    def close_checkpoint_storage(self, fence, *, cut_key, bounds):
        """Stop new capture/begin/grow first; refund only the unborrowed part of P."""
        from demiflow.execution.contracts.local_boundary import checkpoint_closed_key
        from demiflow.execution.contracts.recovery_contract import document
        with self.execution_guard(fence) as db:
            root, closed = self._checkpoint_root(db, fence, cut_key, bounds)
            if closed:
                return
            key = checkpoint_closed_key(root['action_id'], root['cut_id'])
            raw = document({'cut_id': root['cut_id']}).decode()
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key) VALUES (?,?,?)',
                       (key, raw, cut_key))
            if root['reserved_bytes'] is None:
                return  # No reserved P exists; actual material stays charged.
            remaining = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (cut_key,)).fetchone()[0]
            from demiflow.execution.journal.checkpoint_plans import refund_target
            target = refund_target(db, cut_key)
            if target is None:
                db.execute("UPDATE runtime_budgets SET consumed=consumed-? WHERE name='artifact_staging_bytes'", (remaining,))
            else:
                db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?", (remaining, target))
            db.execute("UPDATE runtime_reservations SET amount=0 WHERE name='artifact_staging_bytes' AND reservation_id=?", (cut_key,))

    def retire_checkpoint_storage(self, fence, *, cut_key, bounds, contributions=None, gap_receipts=None):
        """Retire a closed candidate after authenticated saver-end contributions.

        13 supplies authenticated contributions after the actual persistence
        call and temporary I/O exit, or verifies original natural completion
        that won the race before capture. A resident saver thread may stay alive.
        Material-only gap_receipts map original capture IDs to 13-authenticated
        checkpoint_gap_saved events, never synthetic business contributions.
        This method rechecks registered owners, exact selected ranges
        and original storage/commit facts; empty staging alone is never that ACK.
        Missing or failed saves retain their immutable purposes and unknown holds.
        """
        from dataclasses import asdict
        from collections.abc import Mapping
        from demiflow.execution.contracts.dataflow import CutContribution
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire, decode_wire_document
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.local_boundary import checkpoint_closed_key, decode_checkpoint_capture_binding
        with self.execution_guard(fence) as db:
            root, closed = self._checkpoint_root(db, fence, cut_key, bounds)
            if not closed:
                return False
            closed_key = checkpoint_closed_key(root['action_id'], root['cut_id'])
            from .recovery_read_budget import preflight
            preflight(db, [('SELECT document AS value FROM runtime_sources WHERE checkpoint_cut_key=? AND action_id NOT IN (?,?)',
                           (cut_key, cut_key, closed_key))], bounds=bounds, maximum=bounds.max_control_bytes,
                      max_documents=bounds.max_pending_events)
            rows = db.execute('SELECT action_id,document FROM runtime_sources WHERE checkpoint_cut_key=? AND action_id NOT IN (?,?)',
                              (cut_key, cut_key, closed_key)).fetchall()
            if contributions is None:
                contributions = {}
            if not isinstance(contributions, Mapping) or len(contributions) > bounds.max_pending_events:
                raise DataflowError('INVALID_CONTRACT', 'Saver completion requires a bounded capture mapping')
            gap_receipts = {} if gap_receipts is None else gap_receipts
            if not isinstance(gap_receipts, Mapping) or len(gap_receipts) > bounds.max_pending_events:
                raise DataflowError('INVALID_CONTRACT', 'Gap receipts require a bounded original capture mapping')
            if set(contributions) & set(gap_receipts):
                raise DataflowError('FENCED', 'Capture cannot be both business and material-only')
            if set(contributions) | set(gap_receipts) != {key for key, _ in rows}:
                return False
            units = {unit['unit_id']: unit for unit in root['logical_units']}
            remaining = bounds.max_control_bytes
            for key, raw in rows:
                capture = decode_checkpoint_capture_binding(raw.encode(), bounds=bounds)
                if capture['role'] == 'material_only':
                    if key not in gap_receipts:
                        return False
                    from .checkpoint_gap_receipts import validate_saved
                    remaining -= validate_saved(root, capture, key, gap_receipts[key], bounds=bounds)
                    if remaining < 0:
                        raise DataflowError('BUDGET_EXCEEDED', 'Saver-ended receipts exceed original control envelope')
                    continue
                if key not in contributions:
                    return False
                receipts = contributions[key]
                if type(receipts) is not tuple:
                    raise DataflowError('INVALID_CONTRACT', 'Saver contributions require an immutable tuple')
                work_members = {member['work_id']: member for member in capture['works']}
                completed = {member['work_id']: member['completion'] for member in capture['completed']}
                expected = work_members.keys() | completed.keys()
                if len(receipts) != len(expected) or any(type(item) is not CutContribution for item in receipts):
                    return False
                if {item.work_id for item in receipts} != expected:
                    raise DataflowError('FENCED', 'Saver-ended contributions differ from registered work membership')
                unit = units[capture['unit_id']]
                for item in receipts:
                    remaining -= len(encode_wire(item, type_name='CutContribution', bounds=bounds))
                    if remaining < 0:
                        raise DataflowError('BUDGET_EXCEEDED', 'Saver-ended contributions exceed the original control envelope')
                    from demiflow.execution.contracts.chunk_checkpoint import CONTRIBUTION_SCHEMA
                    participant = compute_participant_id(unit['stage_id'], unit['partition_id'],
                        work_id=item.work_id if item.schema == CONTRIBUTION_SCHEMA and item.chunk is not None else None)
                    if item.cut_id != root['cut_id'] or item.participant_id != participant:
                        raise DataflowError('FENCED', 'Saver-ended contribution differs from the original cut and unit')
                    member = work_members.get(item.work_id)
                    if member is not None and (item.allocation_id, item.boot_id, item.assignment_epoch) != (
                            member['allocation_id'], member['boot_id'], member['assignment_epoch']):
                        raise DataflowError('FENCED', 'Saver-ended contribution differs from its original birth and epoch')
                    proof = completed.get(item.work_id)
                    if proof is not None:
                        if proof['kind'] == 'artifact':
                            if item.completion_ref is None or asdict(item.completion_ref) != dict(proof['ref']):
                                raise DataflowError('FENCED', 'Saved completed work differs from its original material receipt')
                        else:
                            from demiflow.execution.contracts.dataflow import thaw_json
                            original = decode_wire_document(thaw_json(proof['value']), type_name='WorkCompletion', bounds=bounds)
                            if (item.allocation_id, item.boot_id, item.assignment_epoch) != (
                                    original.allocation_id, original.boot_id, original.assignment_epoch):
                                raise DataflowError('FENCED', 'Saved memory completion differs from its original birth and epoch')
            from .checkpoint_retirement import _material_blocker
            if _material_blocker(db, root, cut_key) is not None:
                return False
            db.execute('DELETE FROM runtime_sources WHERE checkpoint_cut_key=?', (cut_key,))
            if db.execute('SELECT 1 FROM runtime_actions WHERE action_id=? AND result IS NOT NULL', (root['action_id'],)).fetchone():
                from demiflow.execution.journal.checkpoint_plans import release
                release(self, db, root['action_id'])
            db.execute("DELETE FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=? AND amount=0", (cut_key,))
            return True

    def cleanup_exited_worker_closures(self, fence, action_id, *, bounds, deadline, holder=None):
        """Retire this action's whole-worker holds after original physical exit.

        Requires bounded cleanup under the current run fence. Original 08 exit
        evidence and settled staging are mandatory; driver/ACK/receiver owners
        and chunk scopes are preserved. An optional original physical holder
        limits retirement to that birth before its binding is forgotten.
        This grants no source or save authority.
        """
        from .exited_worker_closures import cleanup
        return cleanup(self, fence, action_id, bounds=bounds, deadline=deadline, holder=holder)

    def cleanup_checkpoint_storage(self, fence, action_id, *, physical_digest, closed_cut_ids=()):
        """Retire interrupted capture purposes only after original physical exit.

        This Driver-only cleanup grants no old execution authority and creates
        no saver receipt. Recovery verifies the original ACK before calling;
        same-attempt close supplies candidates only after real Driver/Worker
        shutdown. Unsettled staging, material owners and commits remain held.
        """
        from demiflow.execution.journal.checkpoint_retirement import cleanup
        return cleanup(self, fence, action_id, physical_digest=physical_digest,
                       closed_cut_ids=closed_cut_ids)

    @staticmethod
    def _borrow_checkpoint_storage(db, cut_key, reservation_id, delta, *, operator_action_id=None):
        remaining = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (cut_key,)).fetchone()
        if remaining is not None and remaining[0] < delta and operator_action_id is not None:
            from .operator_storage import refill_window
            remaining = (refill_window(db, action_id=operator_action_id, plan_key=cut_key,
                available=remaining[0], needed=delta),)
        if remaining is None or remaining[0] < delta:
            raise ExecutionBudgetExceeded('artifact_staging_bytes', 'Checkpoint P has no remaining original storage reservation')
        db.execute("UPDATE runtime_reservations SET amount=amount-? WHERE name='artifact_staging_bytes' AND reservation_id=?", (delta, cut_key))
        db.execute("INSERT INTO runtime_reservations(name,reservation_id,amount) VALUES ('artifact_staging_bytes',?,?) "
                   'ON CONFLICT(name,reservation_id) DO UPDATE SET amount=amount+excluded.amount', (reservation_id, delta))

    def complete_execution_action(self, fence, action_id, result):
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        raw = document(result).decode()
        with self.execution_guard(fence) as db:
            if db.execute("SELECT 1 FROM runtime_commits WHERE action_id=? AND status!='acked'", (action_id,)).fetchone():
                raise RecoveryContractError('Action still has unconfirmed commits or ACKs')
            row = db.execute('SELECT result FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
            if row is None or row[0] is not None and row[0] != raw:
                raise RecoveryContractError('Action completion differs')
            db.execute('UPDATE runtime_actions SET result=? WHERE action_id=?', (raw, action_id))
            from demiflow.execution.journal.checkpoint_plans import release
            release(self, db, action_id)

    def bind_commit_scope(self, fence, scope_id, parent_action_id, declaration):
        """Bounded child commit identity; it is not a nested Dataset action."""
        from demiflow.execution.contracts.recovery_contract import document, identifier, RecoveryContractError
        identifier(scope_id)
        raw = document(declaration, 65536).decode()
        with self.execution_guard(fence) as db:
            db.execute('CREATE TABLE IF NOT EXISTS runtime_commit_scopes (scope_id TEXT PRIMARY KEY, parent_action_id TEXT NOT NULL, declaration TEXT NOT NULL)')
            if db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?',(parent_action_id,)).fetchone() is None:
                raise RecoveryContractError('Commit scope has no native parent action')
            old = db.execute('SELECT parent_action_id,declaration FROM runtime_commit_scopes WHERE scope_id=?',(scope_id,)).fetchone()
            if old is not None:
                if old != (parent_action_id,raw):
                    raise RecoveryContractError('Native commit scope identity changed')
                return
            limit = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']['max_commits']
            if db.execute('SELECT count(*) FROM runtime_commit_scopes').fetchone()[0] >= limit:
                raise RecoveryContractError('Native commit scope count exceeds budget')
            db.execute('INSERT INTO runtime_commit_scopes VALUES (?,?,?)',(scope_id,parent_action_id,raw))

    def begin_commit(self, fence, action_id, sequence, intent):
        from demiflow.execution.contracts.recovery_contract import document, identity, RecoveryContractError
        if type(sequence) is not int or not 1 <= sequence <= 16384:
            raise RecoveryContractError('Invalid commit sequence')
        raw = document(intent).decode()
        with self.execution_guard(fence) as db:
            configuration = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
            commit_id = identity([configuration['run_id'], action_id, sequence])
            old = db.execute('SELECT intent FROM runtime_commits WHERE commit_id=?', (commit_id,)).fetchone()
            if old is not None and old[0] != raw:
                raise RecoveryContractError('Commit input/state/sink identity differs')
            if old is None:
                config = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
                if db.execute('SELECT count(*) FROM runtime_commits').fetchone()[0] >= config['limits']['max_commits']:
                    raise RecoveryContractError('Run commit count exceeds budget')
                bound = db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
                if not bound and db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                    bound = db.execute('SELECT 1 FROM runtime_commit_scopes WHERE scope_id=?',(action_id,)).fetchone()
                if not bound:
                    raise RecoveryContractError('Commit has no bound action or native scope')
                previous = db.execute('SELECT sequence,status,intent FROM runtime_commits WHERE action_id=? ORDER BY sequence DESC LIMIT 1', (action_id,)).fetchone()
                if (previous is None and sequence != 1 or previous is not None and
                        (sequence != previous[0] + 1 or previous[1] != 'acked')):
                    raise RecoveryContractError('Previous commit has not completed')
                if previous is not None:
                    position = json.loads(previous[2])['position']
                    if (intent['position']['source_id'] != position['source_id'] or
                            intent['position']['next_ordinal'] < position['next_ordinal']):
                        raise RecoveryContractError('Source position cannot regress or change lineage')
                db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared) VALUES (?,?,?,?,?,NULL)',
                           (commit_id, action_id, sequence, 'pending', raw))
        return self.execution_commit(commit_id)

    def associate_checkpoint_material(self, fence, *, action_id, cut_id, commit_id, bounds):
        """Bind an already complete candidate hold to its original pending intent."""
        from demiflow.execution.journal.recovery_generations import associate_pending
        return associate_pending(self, fence, action_id, cut_id, commit_id, bounds)

    def has_checkpoint_material_handoff(self, commit_id):
        """Whether the original intent already adopted a candidate's material."""
        with self._connection() as db:
            return db.execute('SELECT 1 FROM runtime_artifact_closures '
                'WHERE pending_commit_id=? LIMIT 1', (commit_id,)).fetchone() is not None

    def advance_recovery_generation(self, fence, action_id, expected_previous, confirmed_commit_id):
        """Adopt only the original ACKed v5 image, then atomically retire prior roles."""
        from demiflow.execution.journal.recovery_generations import advance
        return advance(self, fence, action_id, expected_previous, confirmed_commit_id)

    def recovery_generation(self, action_id, *, bounds=None, deadline=None):
        """Read the current original generation without interpreting artifact bytes."""
        from demiflow.execution.journal.recovery_generations import current
        from .recovery_read_budget import check_deadline, deadline_scope
        check_deadline(deadline)
        with self._connection() as db:
            with deadline_scope(db, deadline):
                db.execute('BEGIN')
                return current(db, action_id, bounds=bounds, deadline=deadline)

    def recovery_state_refs(self, action_id, commit_id):
        """Return original native state refs still required by successful generations."""
        from demiflow.execution.journal.recovery_generations import state_refs
        with self._connection() as db:
            db.execute('BEGIN')
            return state_refs(db, action_id, commit_id)

    def native_recovery_commit_page(self, fence, action_id, *, after_sequence, bounds, deadline):
        """Read the next whole original fact inside the caller's remaining budget."""
        from .commit_pages import native_recovery_commit_page
        return native_recovery_commit_page(self, fence, action_id, after_sequence=after_sequence,
                                           bounds=bounds, deadline=deadline)

    def execution_commit(self, commit_id):
        with self._connection() as db:
            db.execute('BEGIN')
            return self._execution_commit(db, commit_id)

    @staticmethod
    def _execution_commit(db, commit_id):
        from .run_reader import _ReadonlyJournal
        return _ReadonlyJournal._commit(db, commit_id)

    def latest_execution_commit(self, action_id, *, include_pending: bool = True):
        """Latest original commit; excluding pending does not imply an ACK."""
        if type(include_pending) is not bool:
            raise ValueError('include_pending must be a bool')
        with self._connection() as db:
            sql = 'SELECT commit_id FROM runtime_commits WHERE action_id=?'
            if not include_pending:
                sql += " AND status!='pending'"
            row = db.execute(sql + ' ORDER BY sequence DESC LIMIT 1', (action_id,)).fetchone()
            return self._execution_commit(db, row[0]) if row else None

    def iter_execution_commits(self, action_id, *, through_sequence=None):
        """Indexed bounded pages; callers retain at most one decoded commit."""
        from .commit_pages import iter_execution_commits
        return iter_execution_commits(action_id, through_sequence=through_sequence,
            connection=self._connection, read_commit=self.execution_commit,
            error=lambda message, *, code: ValueError(message))

    def execution_commits(self, action_id):
        with self._connection() as db:
            db.execute('BEGIN')
            size = db.execute('SELECT coalesce(sum(length(CAST(intent AS BLOB)) + '
                              'coalesce(length(CAST(prepared AS BLOB)),0)),0) '
                              'FROM runtime_commits WHERE action_id=?', (action_id,)).fetchone()[0]
            size += db.execute('SELECT coalesce(sum(length(CAST(document AS BLOB))),0) '
                               'FROM runtime_receipts WHERE commit_id IN '
                               '(SELECT commit_id FROM runtime_commits WHERE action_id=?)', (action_id,)).fetchone()[0]
            if size > 64*1024**2:
                raise ValueError('Commit history exceeds byte budget')
            rows = db.execute('SELECT commit_id FROM runtime_commits WHERE action_id=? ORDER BY sequence LIMIT 16385', (action_id,)).fetchall()
            if len(rows) > 16384:
                raise ValueError('Commit history exceeds budget')
            from .run_reader import _compact
            total, result = 0, []
            for commit_id, in rows:
                item = self._execution_commit(db, commit_id)
                total += len(_compact(item, 64*1024**2))
                if total > 64*1024**2:
                    raise ValueError('Commit history exceeds byte budget')
                result.append(item)
            return result

    def prepare_commit(self, fence, commit_id, prepared):
        """Validate pages outside write transactions and bind references in batches.

        Provisional reference ownership is separate from allocation ownership:
        equal content-addressed state can be allocated again by a later cut.
        Only the final prepared transition protects these references. A failed
        traversal therefore leaves its unpublished files eligible for cleanup.
        """
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        from itertools import islice
        raw = document(prepared).decode()
        from demiflow.execution.journal.recovery_generations import validate_prepared
        validate_prepared(self, fence, commit_id, prepared)
        limits = self.recovery_identity()['limits']
        state_limit, artifact_limit = limits['max_state_bytes'], limits['max_artifacts']
        from demiflow.execution.storage.artifact_manifest import prepared_references
        iterator = prepared_references(self.directory, prepared,
                                       state_limit=state_limit, artifact_limit=artifact_limit)
        while batch := tuple(set(islice(iterator, 64))):
            # Already durable references need no new write. Decode and hash the
            # next bounded page before entering either journal transaction.
            with self._connection() as db:
                pending = [path for path in batch if db.execute(
                    'SELECT 1 FROM runtime_artifacts WHERE path=? AND protected=0',
                    (path,)).fetchone()]
            if pending:
                with self.execution_guard(fence) as db:
                    for path in pending:
                        row = db.execute('SELECT protected,reference_commit_id,external_reclamation IS NOT NULL FROM runtime_artifacts WHERE path=?',
                                         (path,)).fetchone()
                        if row is not None and row[2]:
                            raise RecoveryContractError('Artifact has an original pending physical reclamation')
                        if row is None or row[0]:
                            continue
                        if row[1] not in (None, commit_id):
                            raise RecoveryContractError('Artifact has another pending reference owner')
                        db.execute('UPDATE runtime_artifacts SET reference_commit_id=? WHERE path=?',
                                   (commit_id, path))
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT status,prepared FROM runtime_commits WHERE commit_id=?', (commit_id,)).fetchone()
            if row is None or row[0] != 'pending':
                if row is not None and row[1] == raw:
                    return False
                raise RecoveryContractError('Commit cannot be prepared in its current state')
            if db.execute('SELECT 1 FROM runtime_artifacts WHERE reference_commit_id=? '
                          'AND external_reclamation IS NOT NULL LIMIT 1', (commit_id,)).fetchone():
                raise RecoveryContractError('Prepared artifact has an original pending physical reclamation')
            db.execute('UPDATE runtime_artifacts SET protected=1 WHERE reference_commit_id=?', (commit_id,))
            db.execute("UPDATE runtime_commits SET status='prepared',prepared=?,publication_dispatches='[]' WHERE commit_id=?", (raw, commit_id))
        # Only this caller performed the transition. Ordinary callbacks still
        # require this live grant; reliable targets also have the durable
        # never-dispatched evidence consumed by claim_publication_dispatch.
        return True

    def claim_publication_dispatch(self, fence, commit_id, sink_id):
        """Persist first-dispatch evidence in the original prepared commit.

        The caller holds publication_guard across inspection, this durable
        claim and the external call. A recorded claim means only that dispatch
        may have occurred; it is never a receipt or permission to repeat it.
        """
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT status,intent,publication_dispatches FROM runtime_commits '
                             'WHERE commit_id=?', (commit_id,)).fetchone()
            if row is None or row[0] != 'prepared':
                raise RecoveryContractError('Publication dispatch requires the original prepared commit')
            sinks = json.loads(row[1])['sinks']
            if sink_id not in sinks:
                raise RecoveryContractError('Publication dispatch sink differs from original intent')
            if row[2] is None:
                return False
            claimed = json.loads(row[2])
            if (type(claimed) is not list or any(type(value) is not str or value not in sinks for value in claimed)
                    or len(claimed) != len(set(claimed))):
                raise RecoveryContractError('Invalid original publication dispatch evidence')
            if sink_id in claimed:
                return False
            claimed.append(sink_id)
            db.execute('UPDATE runtime_commits SET publication_dispatches=? WHERE commit_id=?',
                       (document(claimed).decode(), commit_id))
            return True

    def confirm_commit(self, fence, commit_id, *, expected, status):
        from demiflow.execution.contracts.recovery_contract import COMMIT_STATES, RecoveryContractError
        if status not in COMMIT_STATES or expected not in COMMIT_STATES or COMMIT_STATES.index(status) != COMMIT_STATES.index(expected) + 1:
            raise RecoveryContractError('Invalid commit state transition')
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT status,intent FROM runtime_commits WHERE commit_id=?', (commit_id,)).fetchone()
            if row is None:
                raise RecoveryContractError('Unknown commit')
            if COMMIT_STATES.index(row[0]) >= COMMIT_STATES.index(status):
                return
            if row[0] != expected:
                raise RecoveryContractError('Commit state changed')
            intent = json.loads(row[1])
            if status == 'data_committed':
                actual = {r[0] for r in db.execute('SELECT sink_id FROM runtime_receipts WHERE commit_id=?', (commit_id,))}
                if actual != set(intent['sinks']):
                    raise RecoveryContractError('Not all sink receipts are durable')
            db.execute('UPDATE runtime_commits SET status=? WHERE commit_id=?', (status, commit_id))

    def publish_receipt(self, db, commit_id, sink_id, receipt):
        """Called inside execution_guard, including the external publication."""
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        raw = document(receipt).decode()
        old = db.execute('SELECT document FROM runtime_receipts WHERE commit_id=? AND sink_id=?', (commit_id, sink_id)).fetchone()
        if old is not None and old[0] != raw:
            raise RecoveryContractError('Durable receipt changed')
        db.execute('INSERT OR IGNORE INTO runtime_receipts VALUES (?,?,?)', (commit_id, sink_id, raw))

    def _staging_authority(self, db, fence, binding, checkpoint, *, cleanup=False, program_scratch=False):
        if checkpoint is None:
            return self._artifact_worker_origin(db, binding, cleanup=cleanup, program_scratch=program_scratch), None
        if 'operator_restore_id' in checkpoint:
            from .operator_storage import restore_authority
            restore_authority(db, fence, binding, checkpoint)
            return None, None
        if 'operator_delivery_id' in checkpoint:
            from .operator_transport import authority
            return authority(self, db, fence, binding, checkpoint, cleanup=cleanup), None
        if 'operator_candidate_id' in checkpoint:
            from .operator_storage import authority
            return authority(self, db, fence, binding, checkpoint, cleanup=cleanup), None
        if 'driver_cut_key' in checkpoint:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            cut_key = checkpoint['driver_cut_key']
            root, _ = self._checkpoint_root(db, fence, cut_key, checkpoint['bounds'], open_only=not cleanup)
            if binding is not None or root['action_id'] != checkpoint['action_id']:
                raise DataflowError('FENCED', 'Driver publication differs from its original cut owner')
            return None, cut_key
        cut_key, origin, _ = self.checkpoint_capture_in_transaction(db, fence,
            binding=binding, cleanup=cleanup, **checkpoint)
        return origin, cut_key

    def validate_operator_restore_storage(self, fence, *, action_id, owner, bounds):
        """Authenticate a trusted Driver view of the original active selection."""
        from .operator_storage import restore_authority
        with self._execution_read(fence) as db:
            restore_authority(db, fence, None,
                dict(action_id=action_id, operator_restore_id=owner, bounds=bounds))

    @staticmethod
    def _check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding, *, reconcile=False):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from .operator_storage import check_purpose
        check_purpose(db, reservation_id, checkpoint,
                      reconcile=reconcile and binding is None and checkpoint is None)
        row = db.execute('SELECT checkpoint_cut_key,checkpoint_capture_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                         (reservation_id,)).fetchone()
        expected = (cut_key, checkpoint.get('checkpoint_capture_id') if checkpoint else None)
        # Only the original physical reconciler may settle without a live purpose.
        if row is not None and row != expected and not (reconcile and binding is None and checkpoint is None):
            raise DataflowError('FENCED', 'Staging reservation belongs to a different checkpoint capture')

    @staticmethod
    def _check_staging_scope(db, reservation_id, allocation_scope_id, binding, *, reconcile=False):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        row = db.execute('SELECT allocation_scope_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                         (reservation_id,)).fetchone()
        if (row is not None and row[0] != allocation_scope_id
                and not (reconcile and binding is None and allocation_scope_id is None)):
            raise DataflowError('FENCED', 'Staging command changed its original chunk scope')

    def kernel_spill_usage(self, fence, *, kernel_scope, bounds, deadline, binding=None):
        """Return same-scope original staging/stable/capture/unknown charges.

        Categories overlap; charged_bytes is the physical deduplicated total.
        This read never grants work, storage, recovery or checkpoint authority.
        """
        from .kernel_spill import read
        return read(self, fence, kernel_scope=kernel_scope, bounds=bounds, deadline=deadline, binding=binding)

    def inspect_dataflow_staging(self, fence, reservation_id, *, binding):
        with self.execution_guard(fence) as db:
            origin = self._artifact_worker_origin(db, binding, cleanup=True, program_scratch=True)
            self._check_staging_worker(db, reservation_id, origin)
            return db.execute(
                'SELECT 1 FROM runtime_dataflow_staging WHERE reservation_id=? AND NOT EXISTS '
                '(SELECT 1 FROM runtime_dataflow_settlements WHERE reservation_id=?)',
                (reservation_id, reservation_id)).fetchone() is not None

    def begin_dataflow_staging(self, fence, reservation_id, store_id, inode, size, *, ceiling, binding=None, checkpoint=None,
                              driver_action_id=None, allocation_scope_id=None, scope_proposal=None, physical_proof=None, kernel_scope=None):
        """Atomically bind byte admission to an already locked physical owner."""
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError, document
        identifier(reservation_id)
        identifier(store_id)
        if (type(inode) is not tuple or len(inode) != 2
                or any(type(v) is not int or not 0 <= v < 2**63 for v in inode)
                or type(size) is not int or size <= 0):
            raise RecoveryContractError('Invalid staging owner or size')
        from demiflow.execution.journal import chunk_scopes
        from . import kernel_spill
        kernel_context = kernel_spill.prepare(self, kernel_scope, binding)
        scope_context = chunk_scopes.prepare(self, allocation_scope_id=allocation_scope_id,
            scope_proposal=scope_proposal, binding=binding, physical_proof=physical_proof,
            reservation_id=reservation_id, store_id=store_id)
        with self.execution_guard(fence) as db:
            from demiflow.execution.journal.checkpoint_gc import require_publication_open
            require_publication_open(db, binding, driver_action_id=driver_action_id)
            origin, cut_key = self._staging_authority(db, fence, binding, checkpoint, program_scratch=True)
            self._check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding)
            kernel_raw = kernel_spill.begin(self, db, kernel_context, reservation_id=reservation_id,
                store_id=store_id, binding=binding, checkpoint=checkpoint, cut_key=cut_key, size=size, ceiling=ceiling)
            old = db.execute('SELECT store_id,device,inode,initial_bytes,allocation_scope_id,physical_proof '
                             'FROM runtime_dataflow_staging WHERE reservation_id=?', (reservation_id,)).fetchone()
            proof_raw = document(scope_context.proof, 65536).decode() if scope_context is not None else None
            expected = (store_id, *inode, size, allocation_scope_id, proof_raw)
            if old is not None:
                self._check_staging_worker(db, reservation_id, origin)
                if old != expected:
                    raise RecoveryContractError('Staging ownership changed')
                if scope_context is not None:
                    chunk_scopes._physical_proof(self, db, scope_context,
                        store_id=store_id, reservation_id=reservation_id, inode=inode)
                if db.execute('SELECT 1 FROM runtime_dataflow_settlements WHERE reservation_id=?',
                              (reservation_id,)).fetchone():
                    raise RecoveryContractError('Settled staging identity cannot be reopened')
                return size
            if db.execute("SELECT 1 FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (reservation_id,)).fetchone():
                raise RecoveryContractError('Cannot attach new ownership to a legacy reservation')
            if scope_context is not None:
                proof_raw = chunk_scopes.begin(self, db, scope_context, allocation_scope_id=allocation_scope_id,
                    reservation_id=reservation_id, store_id=store_id, inode=inode, binding=binding,
                    origin=origin, size=size, ceiling=ceiling, checkpoint=checkpoint)
            from demiflow.execution.journal.checkpoint_plans import unreserved_capture
            from .operator_storage import plan_key as operator_plan_key
            local_plan = operator_plan_key(db, checkpoint)
            if local_plan is not None:
                self._borrow_checkpoint_storage(db, local_plan, reservation_id, size,
                    operator_action_id=checkpoint['action_id'])
            elif cut_key is None or unreserved_capture(db, cut_key):
                self.reserve_budgets_in_transaction(db, reservation_id, {'artifact_staging_bytes': (size, ceiling)})
            else:
                if db.execute("SELECT 1 FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (reservation_id,)).fetchone():
                    raise RecoveryContractError('Checkpoint staging cannot reuse another original reservation')
                self._borrow_checkpoint_storage(db, cut_key, reservation_id, size)
            db.execute('INSERT INTO runtime_dataflow_staging(reservation_id,store_id,device,inode,initial_bytes,publication,worker_origin,checkpoint_cut_key,checkpoint_capture_id,allocation_scope_id,physical_proof,kernel_scope_id,kernel_scope_document,operator_candidate_id,operator_plan_key,operator_action_id,operator_delivery_id,operator_delivery_fence,operator_restore_id) VALUES (?,?,?,?,?,NULL,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (reservation_id, store_id, inode[0], inode[1], size, origin, cut_key,
                        checkpoint.get('checkpoint_capture_id') if checkpoint else None, allocation_scope_id, proof_raw,
                        kernel_context.scope['scope_id'] if kernel_context is not None else None, kernel_raw,
                        checkpoint.get('operator_candidate_id') if checkpoint else None, local_plan,
                        checkpoint['action_id'] if checkpoint and (checkpoint.get('operator_candidate_id') or checkpoint.get('operator_delivery_id') or checkpoint.get('operator_restore_id')) else None,
                        checkpoint.get('operator_delivery_id') if checkpoint else None,
                        fence if checkpoint and checkpoint.get('operator_delivery_id') else None,
                        checkpoint.get('operator_restore_id') if checkpoint else None))
            return size

    def prepare_dataflow_staging(self, fence, reservation_id, ref, *, binding=None, checkpoint=None,
                                 allocation_scope_id=None, kernel_scope=None):
        """Record the exact future object before the worker may publish it."""
        from dataclasses import asdict
        from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
        raw = document(asdict(ref)).decode()
        with self.execution_guard(fence) as db:
            origin, cut_key = self._staging_authority(db, fence, binding, checkpoint, cleanup=checkpoint is not None)
            self._check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding)
            self._check_staging_worker(db, reservation_id, origin)
            self._check_staging_scope(db, reservation_id, allocation_scope_id, binding)
            from . import kernel_spill
            kernel_spill.check(db, reservation_id, kernel_scope)
            self._require_artifact_not_reclaiming(db, ref.store_id, ref.digest, publication=True)
            row = db.execute('SELECT store_id,publication FROM runtime_dataflow_staging WHERE reservation_id=?', (reservation_id,)).fetchone()
            amount = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (reservation_id,)).fetchone()
            if row is None or row[0] != ref.store_id or amount is None or ref.size_bytes > amount[0]:
                raise RecoveryContractError('Publication lacks its original staging admission')
            if row[1] is not None and row[1] != raw:
                raise RecoveryContractError('Staging publication changed')
            if db.execute('SELECT 1 FROM runtime_dataflow_settlements WHERE reservation_id=?', (reservation_id,)).fetchone():
                raise RecoveryContractError('Settled staging cannot prepare publication')
            db.execute('UPDATE runtime_dataflow_staging SET publication=? WHERE reservation_id=?', (raw, reservation_id))

    def dataflow_staging_owner(self, fence, reservation_id, *, kernel_scope=None, binding=None,
                               checkpoint=None, bounds=None, allocation_scope_id=None):
        """Read the original inode/publication for same-operation retries.

        Worker queries recheck their original work/capture and scope; trusted
        recovery keeps its existing unscoped read. A missing operation returns
        None and grants no reservation or right to create a new identity.
        """
        from demiflow.execution.contracts.recovery_contract import identifier
        identifier(reservation_id)
        with self._execution_read(fence) as db:
            if binding is not None:
                origin, cut_key = self._staging_authority(db, fence, binding, checkpoint,
                                                        cleanup=True, program_scratch=True)
                self._check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding)
                self._check_staging_scope(db, reservation_id, allocation_scope_id, binding)
            length = db.execute('SELECT length(CAST(publication AS BLOB)) FROM runtime_dataflow_staging '
                                'WHERE reservation_id=?', (reservation_id,)).fetchone()
            if length is None:
                return None
            if bounds is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                admit_workspace(8192 + 6 * (length[0] or 0), bounds)
            if binding is not None:
                self._check_staging_worker(db, reservation_id, origin)
            if kernel_scope is not None or binding is not None:
                from .kernel_spill import check
                check(db, reservation_id, kernel_scope)
            row = db.execute('SELECT s.store_id,s.device,s.inode,s.publication,d.reservation_id IS NOT NULL '
                'FROM runtime_dataflow_staging s LEFT JOIN runtime_dataflow_settlements d '
                'ON d.reservation_id=s.reservation_id WHERE s.reservation_id=?', (reservation_id,)).fetchone()
            return (row[0], row[1], row[2], json.loads(row[3]) if row[3] else None, bool(row[4]))

    @staticmethod
    def staging_settlement_in_transaction(db, reservation_id):
        """Read only a closure backed by the original registered staging inode."""
        return db.execute(
            'SELECT s.store_id,s.device,s.inode,d.store_id,d.digest,d.bytes '
            'FROM runtime_dataflow_staging s JOIN runtime_dataflow_settlements d USING (reservation_id) '
            'WHERE s.reservation_id=?', (reservation_id,)).fetchone()

    def dataflow_recovery_cursor(self, fence, *, value=None):
        # Bounded recovery rotates through unknown/live owners instead of forever
        # starving later reservations behind the first page. This is scan progress,
        # never ownership or completion evidence.
        from demiflow.execution.contracts.recovery_contract import identifier
        if value:
            identifier(value)
        with self.execution_guard(fence) as db:
            if value is not None:
                db.execute('INSERT OR REPLACE INTO runtime_dataflow_recovery VALUES (1,?)', (value,))
                return value
            row = db.execute('SELECT cursor FROM runtime_dataflow_recovery WHERE singleton=1').fetchone()
            return row[0] if row else ''

    def pending_dataflow_staging(self, fence, *, after='', limit=128, released_work=None):
        from demiflow.execution.contracts.recovery_contract import identifier
        if after:
            identifier(after)
        if type(limit) is not int or not 1 <= limit <= 128:
            raise ValueError('Invalid staging page size')
        work_where, params = '', (after, limit)
        if released_work is not None:
            work_where = ' AND s.worker_origin=? AND s.publication IS NULL'
            params = (after, json.dumps(released_work, separators=(',', ':')), limit)
        with self.execution_guard(fence) as db:
            rows = db.execute(
                'SELECT s.reservation_id,s.store_id,s.device,s.inode,s.publication,s.physical_proof FROM runtime_dataflow_staging s '
                'LEFT JOIN runtime_dataflow_settlements d ON d.reservation_id=s.reservation_id '
                'WHERE d.reservation_id IS NULL AND s.reservation_id>?' + work_where +
                ' ORDER BY s.reservation_id LIMIT ?', params).fetchall()
        return [dict(reservation_id=r, store_id=s, device=d, inode=i,
                     publication=json.loads(p) if p else None,
                     physical_proof=json.loads(proof) if proof else None)
                for r, s, d, i, p, proof in rows]

    def artifact_staging_scope(self, reservation_id, *, store_id):
        """Locate an original staging scope for recovery, without granting a claim.

        Return None only for an existing original unscoped reservation. Missing
        or mismatched identities fail; a scoped row must retain its action.
        """
        from demiflow.execution.journal.artifact_domains import scope_action
        from demiflow.execution.contracts.recovery_contract import identifier
        from demiflow.execution.contracts.errors import UnprovenGC
        identifier(reservation_id)
        identifier(store_id)
        with self._connection() as db:
            columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_dataflow_staging)')}
            if not columns:
                raise UnprovenGC('No original staging reservation')
            field = 'allocation_scope_id' if 'allocation_scope_id' in columns else 'NULL'
            row = db.execute('SELECT ' + field + ' IS NULL, CASE WHEN length(CAST(' + field +
                ' AS BLOB))<=128 THEN ' + field + ' END FROM runtime_dataflow_staging '
                'WHERE reservation_id=? AND store_id=?', (reservation_id, store_id)).fetchone()
            if row is None:
                raise UnprovenGC('No matching original staging reservation and store')
            if row[0]:
                return None
            if row[1] is None:
                raise UnprovenGC('Original staging scope exceeds its bounded identity')
            scope_action(db, row[1])
            return row[1]

    def grow_dataflow_staging(self, fence, reservation_id, size, *, ceiling, binding=None, checkpoint=None,
                             driver_action_id=None, allocation_scope_id=None, kernel_scope=None):
        """Admit an increase before writing, in the same fenced byte ledger.

        Retransmission and stale smaller requests do not charge twice. A settled
        reservation cannot be reopened, including after an unknown RPC reply.
        """
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        identifier(reservation_id)
        if any(type(v) is not int or not 0 < v < 2**63 for v in (size, ceiling)):
            raise RecoveryContractError('Invalid staging growth')
        with self.execution_guard(fence) as db:
            from demiflow.execution.journal.checkpoint_gc import require_publication_open
            require_publication_open(db, binding, driver_action_id=driver_action_id)
            origin, cut_key = self._staging_authority(db, fence, binding, checkpoint, program_scratch=True)
            self._check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding)
            self._check_staging_worker(db, reservation_id, origin)
            self._check_staging_scope(db, reservation_id, allocation_scope_id, binding)
            from . import kernel_spill
            kernel = kernel_spill.check(db, reservation_id, kernel_scope)
            if db.execute('SELECT 1 FROM runtime_dataflow_settlements WHERE reservation_id=?',
                          (reservation_id,)).fetchone():
                raise RecoveryContractError('Settled staging cannot grow')
            old = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                             (reservation_id,)).fetchone()
            budget = db.execute("SELECT consumed,ceiling FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
            if old is None or budget is None or budget[1] != ceiling:
                raise RecoveryContractError('Unknown staging reservation or changed ceiling')
            delta = max(0, size - old[0])
            kernel_spill.admit(db, kernel, delta)
            scope_id = db.execute('SELECT allocation_scope_id FROM runtime_dataflow_staging WHERE reservation_id=?',
                                  (reservation_id,)).fetchone()[0]
            if scope_id is not None and cut_key is None:
                from demiflow.execution.journal.chunk_scopes import consume
                consume(db, scope_id, delta)
            from demiflow.execution.journal.checkpoint_plans import unreserved_capture
            from .operator_storage import plan_key as operator_plan_key
            local_plan = operator_plan_key(db, checkpoint)
            if local_plan is not None:
                original_plan = db.execute('SELECT operator_plan_key FROM runtime_dataflow_staging '
                                           'WHERE reservation_id=?', (reservation_id,)).fetchone()
                if original_plan != (local_plan,):
                    raise RecoveryContractError('Operator staging changed its original plan reservation')
                self._borrow_checkpoint_storage(db, local_plan, reservation_id, delta,
                    operator_action_id=checkpoint['action_id'])
            elif cut_key is not None and not unreserved_capture(db, cut_key):
                self._borrow_checkpoint_storage(db, cut_key, reservation_id, delta)
            else:
                if budget[0] + delta > ceiling:
                    raise ExecutionBudgetExceeded('artifact_staging_bytes')
                db.execute("UPDATE runtime_budgets SET consumed=consumed+? WHERE name='artifact_staging_bytes'", (delta,))
                db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?",
                           (delta, reservation_id))
            self._storage_usage(db)
            return old[0] + delta

    def settle_dataflow_staging(self, fence, reservation_id, ref, *, binding=None, checkpoint=None,
                                allocation_scope_id=None, kernel_scope=None):
        """Replace the staging maximum with unique durable bytes, atomically.

        No refund for an unknown publication: callers release only after deleting
        their temporary file, or settle a verified immutable object. Repeat RPCs
        bind the same settlement and cannot refund twice.
        """
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError
        identifier(reservation_id)
        store_id, digest, size = (ref.store_id, ref.digest, ref.size_bytes) if ref is not None else (None, None, 0)
        with self.execution_guard(fence) as db:
            origin, cut_key = self._staging_authority(db, fence, binding, checkpoint, cleanup=True, program_scratch=ref is None)
            self._check_staging_checkpoint(db, reservation_id, cut_key, checkpoint, binding, reconcile=True)
            self._check_staging_worker(db, reservation_id, origin)
            self._check_staging_scope(db, reservation_id, allocation_scope_id, binding, reconcile=True)
            from . import kernel_spill
            kernel_spill.check(db, reservation_id, kernel_scope, reconcile=binding is None and checkpoint is None)
            old = db.execute('SELECT store_id,digest,bytes,charged FROM runtime_dataflow_settlements WHERE reservation_id=?',
                             (reservation_id,)).fetchone()
            if old:
                if old[:3] != (store_id, digest, size):
                    raise RecoveryContractError('Artifact settlement changed')
                return old[3]
            if binding is None:
                from .chunk_scopes import recovered_staging
                recovered_staging(self, db, reservation_id)
            owner = db.execute('SELECT publication FROM runtime_dataflow_staging WHERE reservation_id=?', (reservation_id,)).fetchone()
            if owner is not None and ref is not None:
                self._require_artifact_not_reclaiming(db, ref.store_id, ref.digest)
                from dataclasses import asdict
                if owner[0] is None or json.loads(owner[0]) != asdict(ref):
                    raise RecoveryContractError('Artifact settlement differs from publication intent')
            reservation = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                                     (reservation_id,)).fetchone()
            if reservation is None or size > reservation[0]:
                raise RecoveryContractError('Artifact settlement exceeds its staging reservation')
            prior = db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?', (store_id,digest)).fetchone() if digest else None
            if prior and prior[0] != size:
                raise RecoveryContractError('Immutable artifact size changed')
            charged = 0 if prior else size
            if digest:
                db.execute('INSERT OR IGNORE INTO runtime_dataflow_objects(store_id,digest,bytes,charge_id) VALUES (?,?,?,?)', (store_id, digest, size, reservation_id))
            returned = reservation[0] - charged
            from .operator_storage import refund as refund_operator_storage
            returned -= refund_operator_storage(db, reservation_id, returned)
            original = db.execute('SELECT checkpoint_cut_key,allocation_scope_id,worker_origin FROM runtime_dataflow_staging WHERE reservation_id=?', (reservation_id,)).fetchone()
            if original is not None and original[1] is not None:
                from demiflow.execution.journal.chunk_scopes import restore_unused
                if original[0] is None:
                    restore_unused(db, original[1], returned)
                if ref is not None:
                    charge_id = db.execute('SELECT charge_id FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                                           (store_id, digest)).fetchone()[0]
                    from demiflow.execution.journal.chunk_scopes import retain_produced
                    retain_produced(self, db, original[1], original[2], ref, charge_id)
            if original is not None and original[0] is not None:
                # A closed live cut returns unused bytes to its original plan;
                # stale physical reconciliation cannot revive spendable capacity.
                from demiflow.execution.journal.checkpoint_plans import refund_target
                target = refund_target(db, original[0])
                if target is not None:
                    db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?", (returned, target))
                    returned = 0
            db.execute("UPDATE runtime_budgets SET consumed=consumed-? WHERE name='artifact_staging_bytes'", (returned,))
            db.execute("UPDATE runtime_reservations SET amount=? WHERE name='artifact_staging_bytes' AND reservation_id=?",
                       (charged, reservation_id))
            db.execute('INSERT INTO runtime_dataflow_settlements VALUES (?,?,?,?,?)', (reservation_id, store_id, digest, size, charged))
            return charged

    def transition_effect(self, fence, action_id, command, *, ceilings):
        """Native generic effect intent and budget share one fenced transaction.

        A reserved record proves no send yet; a sent/unknown record never grants
        another send. Lost replies may repeat the same transition idempotently.
        """
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document, identifier, identity
        from dataclasses import asdict
        for value in (action_id, command.effect_id, command.actor_id, command.request_digest):
            identifier(value)
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT document FROM runtime_effects WHERE action_id=? AND effect_id=?',
                             (action_id, command.effect_id)).fetchone()
            record = json.loads(row[0]) if row else None
            if record and record.get('kind') in ('training_submission','training_input_copy'):
                raise DataflowError('INVALID_CONTRACT', 'Fit submissions are owned by the sealed driver')
            if record and (record['request_digest'] != command.request_digest or record['actor_id'] != command.actor_id):
                raise DataflowError('INVALID_CONTRACT', 'Effect identity reused for a different actor/request')
            state = record['state'] if record else 'absent'
            if command.kind == 'lookup':
                return record or {'state': 'absent'}
            if command.kind == 'reserve':
                if state == 'absent':
                    if db.execute('SELECT count(*) FROM runtime_effects').fetchone()[0] >= 100000:
                        raise DataflowError('BUDGET_EXCEEDED', 'Native effect record count exceeds budget')
                    charges = {name: (amount, ceilings[name]) for name, amount in command.budget.items()}
                    if charges:
                        reservation = identity(['native-effect', action_id, command.effect_id])
                        self.reserve_budgets_in_transaction(db, reservation, charges)
                    record = {'state': 'reserved', 'actor_id': command.actor_id,
                              'request_digest': command.request_digest,
                              'budget': dict(command.budget), 'result_ref': None, 'receipt_ref': None}
                elif state != 'reserved' or record.get('budget') != dict(command.budget):
                    raise DataflowError('INVALID_CONTRACT', 'Effect cannot acquire a new reservation')
            else:
                transitions = {'mark_sent': ('reserved', 'sent'), 'confirm': ('sent', 'confirmed'),
                               'unknown': ('sent', 'unknown'), 'release_unsent': ('reserved', 'unsent')}
                if command.kind not in transitions:
                    raise DataflowError('INVALID_CONTRACT', 'Unknown native effect transition')
                before, after = transitions[command.kind]
                if state not in (before, after):
                    raise DataflowError('UNKNOWN_EFFECT', 'Effect state does not permit this transition')
                record = dict(record, state=after)
                if command.kind == 'confirm':
                    if command.payload_ref is None:
                        raise DataflowError('INVALID_CONTRACT', 'Confirm requires a durable result reference')
                    result_ref = asdict(command.payload_ref)
                    if state == after and record['result_ref'] != result_ref:
                        raise DataflowError('INVALID_CONTRACT', 'Confirmed effect result changed')
                    record['result_ref'] = result_ref
            db.execute('INSERT OR REPLACE INTO runtime_effects VALUES (?,?,?)',
                       (action_id, command.effect_id, document(record).decode()))
            return record

    @contextmanager
    def fit_guard(self, fence, action_id, occurrence, *, admitting=False):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        with self.execution_guard(fence) as db:
            row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                             (action_id + '-dataflow-sealed',)).fetchone()
            seal = json.loads(row[0]) if row else {}
            run_id = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['run_id']
            if (seal.get('schema') != 'demiflow.dataflow_seal.v4' or seal.get('action_id') != action_id
                    or seal.get('run_id') != run_id or occurrence not in seal.get('fit_occurrences', ())):
                raise RecoveryContractError('Fit submit requires the original sealed action and occurrence')
            if admitting:
                state = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
                if state['status'] not in ('starting','running'):
                    raise ExecutionConflict('Stopped producer cannot admit or activate training')
            yield db

    def fit_submission(self, fence, action_id, occurrence, *, instance, request_key,
                       digest, scope, operation='observe', job=None, evidence=None,
                       idempotent=False, input_copy=False):
        """Authorize a single original fit dispatch against its sealed occurrence.

        Only this fenced driver path may reconcile sent/unknown. The reservation
        is per launch, across driver attempts; grant is returned once per send.
        """
        from demiflow.execution.contracts.recovery_contract import document, identifier, identity, RecoveryContractError
        for item in (action_id, occurrence, instance, request_key, digest):
            identifier(item)
        kind = 'training_input_copy' if input_copy else 'training_submission'
        effect = identity([kind, occurrence, instance, request_key])
        original = dict(kind=kind, actor_id=occurrence, instance=instance,
                        request_digest=digest, request_key=request_key, provider_scope=scope)
        admitting = operation in ('reserve', 'send', 'redeliver')
        with self.fit_guard(fence, action_id, occurrence, admitting=admitting) as db:
            row = db.execute('SELECT document FROM runtime_effects WHERE action_id=? AND effect_id=?',
                             (action_id, effect)).fetchone()
            record = json.loads(row[0]) if row else dict(original, state='absent', sends=0)
            if any(record.get(k) != v for k, v in original.items()):
                raise RecoveryContractError('Recorded training request identity differs')
            state = record['state']
            if operation == 'observe':
                return record
            if operation == 'reserve' and state == 'absent':
                if db.execute('SELECT count(*) FROM runtime_effects').fetchone()[0] >= 100000:
                    raise RecoveryContractError('Native effect count exceeds budget')
                record['state'] = 'reserved'
            elif operation == 'send' and state == 'reserved':
                record.update(state='sent', sends=1)
            elif operation == 'reject_unsent' and state == 'sent' and not input_copy:
                if (type(evidence) is not dict or evidence.get('scope') != scope
                        or evidence.get('request_key') != request_key or evidence.get('admitted') is not False):
                    raise RecoveryContractError('Managed rejection has no original admission evidence')
                document(evidence, 8192)
                record.update(state='unsent', rejection=evidence)
            elif operation == 'unknown' and state in ('sent', 'unknown'):
                record.update(state='unknown', was_unknown=True)
            elif operation == 'release_unsent' and state in ('absent', 'reserved'):
                record['state'] = 'unsent'
            elif operation in ('redeliver', 'confirm', 'confirm_absent') and state in ('sent', 'unknown'):
                if (type(evidence) is not dict or evidence.get('scope') != scope
                        or evidence.get('request_key') != request_key):
                    raise RecoveryContractError('Lookup evidence belongs to a different provider or request')
                document(evidence, 8192)
                if operation == 'confirm':
                    if input_copy:
                        if (type(job) is not dict or job.get('scope') != scope
                                or job.get('request_key') != request_key):
                            raise RecoveryContractError('Input copy receipt identity differs')
                        document(job, 65536)
                        record['copy'] = job
                    else:
                        if (type(job) is not dict or set(job) != {'scope', 'job_id'}
                                or job['scope'] != scope or not job['job_id']):
                            raise RecoveryContractError('Submission receipt belongs to another provider')
                        record['job'] = job
                    record.update(state='confirmed', evidence=evidence)
                else:
                    expires = evidence.get('idempotency_expires_at')
                    if (idempotent is not True or evidence.get('authoritative') is not True
                            or type(expires) not in (float, int) or not expires > time.time()):
                        raise RecoveryContractError('No live authoritative absence proof')
                    if operation == 'confirm_absent':
                        record.update(state='unsent', absent_evidence=evidence)
                    elif record['sends'] == 1:
                        record.update(state='sent', sends=2, absent_evidence=evidence)
                    else:
                        raise RecoveryContractError('Same-key redelivery already used')
            else:
                raise RecoveryContractError('Training submission state does not grant this transition')
            db.execute('INSERT OR REPLACE INTO runtime_effects VALUES (?,?,?)',
                       (action_id, effect, document(record).decode()))
            return record

    def reserve_budget(self, fence, name, reservation_id, amount, ceiling):
        """Cumulative admission. Unknown consumed work is never refunded."""
        return self.reserve_budgets(fence, reservation_id, {name: (amount, ceiling)})[name]

    def reserve_budgets(self, fence, reservation_id, charges, *, request_binding=None):
        """Atomically admit components and their existing aggregate budget.

        Payload and metadata remain separate counters in this same control DB;
        no component can consume capacity while the aggregate rejects it.
        """
        with self.execution_guard(fence) as db:
            if request_binding is None:
                return self.reserve_budgets_in_transaction(db, reservation_id, charges)
            return self.reserve_budgets_in_transaction(db, reservation_id, charges,
                                                       request_binding=request_binding)

    @staticmethod
    def reserve_budgets_in_transaction(db, reservation_id, charges, *, request_binding=None):
        from demiflow.execution.contracts.recovery_contract import identifier, RecoveryContractError, identity
        identifier(reservation_id)
        if type(charges) is not dict or not 1 <= len(charges) <= 4:
            raise RecoveryContractError('Invalid bounded budget component set')
        for name, pair in charges.items():
            identifier(name)
            if type(pair) not in (tuple, list) or len(pair) != 2 or any(
                    type(v) is not int or not 0 <= v < 2**63 for v in pair):
                raise RecoveryContractError('Invalid execution budget reservation')
        if request_binding is not None and (type(request_binding) is not str
                or len(request_binding) != 64 or any(c not in '0123456789abcdef' for c in request_binding)):
            raise RecoveryContractError('Request budget binding must be a SHA-256 identity')
        legacy_id = (identity({'reservation': reservation_id, 'components': sorted(charges)})
                     if len(charges) > 1 else reservation_id)
        if request_binding is not None:
            # Bind the complete component set as well as the authenticated
            # identity. A changed component set must not select a fresh key.
            request_binding = identity({'request_binding': request_binding, 'charges': charges})
            previous = db.execute('SELECT name,amount,request_binding FROM runtime_reservations '
                'WHERE reservation_id=? LIMIT 5', (reservation_id,)).fetchall()
            if previous and (set(charges) != {row[0] for row in previous}
                    or any(row[1] != charges[row[0]][0] or row[2] != request_binding for row in previous)):
                raise RecoveryContractError('Request budget identity or components changed')
            if legacy_id != reservation_id and any(db.execute(
                    'SELECT 1 FROM runtime_reservations WHERE name=? AND reservation_id=?',
                    (name, legacy_id)).fetchone() for name in charges):
                raise RecoveryContractError('Historical budget has no request identity proof')
        else:
            if db.execute('SELECT 1 FROM runtime_reservations WHERE reservation_id=? '
                          'AND request_binding IS NOT NULL LIMIT 1', (reservation_id,)).fetchone():
                raise RecoveryContractError('Request budget cannot be reused without its identity')
            # A different component set is a different reservation, so adding
            # a component cannot reuse the already charged aggregate entry.
            reservation_id = legacy_id
        pending, totals = {}, {}
        for name, (amount, ceiling) in charges.items():
            old = db.execute('SELECT amount,request_binding FROM runtime_reservations WHERE name=? AND reservation_id=?', (name, reservation_id)).fetchone()
            budget = db.execute('SELECT consumed,ceiling FROM runtime_budgets WHERE name=?', (name,)).fetchone()
            if budget is not None and budget[1] != ceiling:
                raise RecoveryContractError('Budget ceiling differs across attempts')
            if old is not None:
                if old[0] != amount or old[1] != request_binding or budget is None:
                    raise RecoveryContractError('Budget reservation changed')
                totals[name] = budget[0]
                continue
            consumed = (budget[0] if budget else 0) + amount
            if consumed > ceiling:
                raise ExecutionBudgetExceeded(name)
            pending[name] = (consumed, ceiling, amount)
            totals[name] = consumed
        count = db.execute('SELECT items FROM runtime_reservation_count WHERE singleton=1').fetchone()[0]
        if count + len(pending) > 100000:
            raise RecoveryContractError('Reservation count exceeds budget')
        for name, (consumed, ceiling, amount) in pending.items():
            db.execute('INSERT OR REPLACE INTO runtime_budgets VALUES (?,?,?)', (name, consumed, ceiling))
            db.execute('INSERT INTO runtime_reservations(name,reservation_id,amount,request_binding) VALUES (?,?,?,?)',
                       (name, reservation_id, amount, request_binding))
        if 'artifact_staging_bytes' in charges:
            RunJournal._storage_usage(db)
        return totals

    def bind_optional_material_index(self, fence, capacity):
        """Retain one auxiliary index family in the original artifact budget.

        Two fixed protected artifact names survive attempts. Their reservation
        is not a response/charge/commit record and never grows per material.
        File deletion is not performed here; no physical bytes are refunded.
        """
        from demiflow.execution.storage.optional_index import INDEX_NAME
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if type(capacity) is not int or not 65536 < capacity < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Optional index needs a finite file-family ceiling')
        with self.execution_guard(fence) as db:
            names = (INDEX_NAME, INDEX_NAME + '-journal')
            for name in names:
                self._artifact_path(db, name)
            limits = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']
            existing = db.execute('SELECT bytes FROM runtime_artifacts WHERE path=?', (INDEX_NAME,)).fetchone()
            if existing is not None:
                capacity = max(capacity, existing[0])
            missing = sum(db.execute('SELECT 1 FROM runtime_artifacts WHERE path=?', (name,)).fetchone() is None
                          for name in names)
            if db.execute('SELECT items FROM runtime_storage WHERE singleton=1').fetchone()[0] + missing > limits['max_artifacts']:
                raise ExecutionBudgetExceeded('max_artifacts')
            for name in names:
                db.execute('INSERT OR IGNORE INTO runtime_artifacts(path,protected,bytes) VALUES(?,1,0)', (name,))
            db.execute('UPDATE runtime_artifacts SET bytes=?,protected=1 WHERE path=?', (capacity, INDEX_NAME))
            self._storage_usage(db)
            return capacity

    def allocate_artifact(self, fence, path, *, commit_id=None, size=0, atomic=True, checkpoint=None):
        """Record ownership before allocation, including the atomic staging file."""
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        if type(size) is not int or not 0 <= size < 2**63 or type(atomic) is not bool:
            raise RecoveryContractError('Invalid artifact byte reservation or atomic mode')
        relative = Path(path)
        if (relative.is_absolute() or '..' in relative.parts or not relative.parts
                or relative.parts[0] not in {'state', 'materializations', 'scratch'}):
            raise RecoveryContractError('Artifact allocation escapes run storage')
        with self.execution_guard(fence) as db:
            cut_key = None
            if checkpoint is not None:
                _, cut_key = self._staging_authority(db, fence, None, checkpoint)
            self._artifact_path(db, str(relative))
            limit = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']['max_artifacts']
            allocations = [(str(relative), commit_id)]
            if atomic:
                allocations.append((str(relative) + '.staging', None))
            delta = 0
            for name, owner in allocations:
                previous = db.execute('SELECT commit_id,bytes,checkpoint_cut_key,external_reclamation IS NOT NULL '
                                      'FROM runtime_artifacts WHERE path=?', (name,)).fetchone()
                if previous is not None:
                    if previous[3]:
                        raise RecoveryContractError('Artifact has an original pending physical reclamation')
                    if previous[0] != owner:
                        raise RecoveryContractError('Artifact owner differs')
                    if (cut_key is not None or previous[2] is not None) and previous[1] != size:
                        raise RecoveryContractError('Checkpoint immutable artifact size differs')
                    continue
                if db.execute('SELECT items FROM runtime_storage WHERE singleton=1').fetchone()[0] >= limit:
                    raise RecoveryContractError('Artifact allocation count exceeds budget')
                db.execute('INSERT INTO runtime_artifacts(path,commit_id,checkpoint_cut_key) VALUES (?,?,?)', (name, owner, cut_key))
                delta += size
            if size:
                if type(size) is not int or size < 0:
                    raise RecoveryContractError('Invalid artifact byte reservation')
                from demiflow.execution.journal.checkpoint_plans import unreserved_capture
                if cut_key is not None and not unreserved_capture(db, cut_key):
                    remaining = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?", (cut_key,)).fetchone()
                    if remaining is None or remaining[0] < delta:
                        raise ExecutionBudgetExceeded('artifact_staging_bytes', 'Checkpoint P cannot cover atomic state publication')
                    # Atomic staging and final path both transfer their actual
                    # reserved bytes into the existing native artifact ledger.
                    db.execute("UPDATE runtime_reservations SET amount=amount-? WHERE name='artifact_staging_bytes' AND reservation_id=?", (delta, cut_key))
                    db.execute("UPDATE runtime_budgets SET consumed=consumed-? WHERE name='artifact_staging_bytes'", (delta,))
                db.executemany('UPDATE runtime_artifacts SET bytes=? WHERE path=?', [(size, name) for name, _ in allocations])
                self._storage_usage(db)

    def resize_artifact(self, fence, path, size, *, atomic=False):
        """Reserve a known file's next size before writing, then settle actual bytes."""
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        if type(size) is not int or not 0 <= size < 2**63 or type(atomic) is not bool:
            raise RecoveryContractError('Invalid artifact byte reservation')
        with self.execution_guard(fence) as db:
            for name in (path, path + '.staging') if atomic else (path,):
                original = db.execute('SELECT bytes,checkpoint_cut_key,external_reclamation IS NOT NULL '
                                      'FROM runtime_artifacts WHERE path=?', (name,)).fetchone()
                if original is None:
                    raise RecoveryContractError('Artifact byte reservation has no registered owner')
                if original[2]:
                    raise RecoveryContractError('Artifact has an original pending physical reclamation')
                if original[1] is not None and original[0] != size:
                    raise RecoveryContractError('Checkpoint immutable artifact cannot change its original reservation')
                db.execute('UPDATE runtime_artifacts SET bytes=? WHERE path=?', (size, name))
            self._storage_usage(db)

    @staticmethod
    def _storage_quantities(db):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        total, objects = db.execute('SELECT bytes,object_bytes FROM runtime_storage WHERE singleton=1').fetchone()
        admission = db.execute("SELECT consumed FROM runtime_budgets WHERE name='image_scratch_admission_bytes'").fetchone()
        total = max(total, total - objects + (admission[0] if admission else 0))
        metadata = db.execute("SELECT consumed FROM runtime_budgets WHERE name='object_namespace_metadata_bytes'").fetchone()
        total += metadata[0] if metadata else 0
        limit = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])['limits']['max_scratch_bytes']
        # Both are original journal-owned byte ledgers. Dataflow staging and
        # immutable objects may coexist with native Lance/legacy temporaries;
        # checking either component alone admits up to twice the shared budget.
        dataflow = db.execute("SELECT consumed,ceiling FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
        if dataflow is not None:
            total += dataflow[0]
            limit = min(limit, dataflow[1])
        from demiflow.execution.journal.checkpoint_plans import remaining
        from demiflow.execution.journal.chunk_scopes import unused
        pending = remaining(db)
        if pending > (dataflow[0] if dataflow is not None else 0):
            raise RecoveryContractError('Checkpoint remaining storage exceeds its original total charge')
        # artifact_staging_bytes records both occupied allocations and unspent P.
        # Reclassify that same charge; do not introduce another reservation.
        return total - pending, unused(db), pending, limit

    @staticmethod
    def _storage_usage(db):
        occupied, chunks, checkpoint, limit = RunJournal._storage_quantities(db)
        if occupied + chunks + checkpoint > limit:
            raise ExecutionBudgetExceeded('max_scratch_bytes', 'Runtime storage and chunk responsibility exceed scratch admission budget')
        return occupied

    def storage_usage(self):
        """Occupied U, with the original U + L + P admission still validated."""
        with self._connection() as db:
            db.execute('BEGIN')
            return self._storage_usage(db)

    def storage_admission_usage(self):
        """Read occupied U plus outstanding L/P; this snapshot grants no bytes."""
        with self._connection() as db:
            db.execute('BEGIN')
            occupied, chunks, checkpoint, limit = self._storage_quantities(db)
            total = occupied + chunks + checkpoint
            if total > limit:
                raise ExecutionBudgetExceeded('max_scratch_bytes', 'Original storage obligations exceed admission budget')
            return total

    def release_temporaries(self, fence, names):
        """Forget only absent private files after their producer has joined.

        This never deletes files or scans unrelated storage. Durable artifact
        registrations and any prepared reference remain owned by the journal.
        """
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        if type(names) not in (list, tuple) or len(names) > 128:
            raise RecoveryContractError('Temporary release batch exceeds budget')
        with self.execution_guard(fence) as db:
            selected = set(names)
            for name in selected:
                relative = Path(name)
                if not (relative.parts[0] == 'scratch' or name.endswith('.staging')
                        or relative.name.startswith('.pending-')):
                    raise RecoveryContractError('Release requires a private temporary artifact')
                path = self._artifact_path(db, name)
                if any(p.is_symlink() for p in (path, *path.parents)) or path.exists():
                    raise RecoveryContractError('Temporary producer has not removed its file')
                owner = db.execute('SELECT commit_id FROM runtime_artifacts WHERE path=?', (name,)).fetchone()
                if owner is not None and owner[0] is not None:
                    raise RecoveryContractError('Cannot release a commit-owned artifact')
            for name in selected:
                protected = db.execute('SELECT protected,material_store_id,material_digest FROM runtime_artifacts '
                                       'WHERE path=?', (name,)).fetchone()
                if protected is not None and protected[0]:
                    raise RecoveryContractError('Prepared commit still references temporary artifact')
                if protected is not None and protected[1:] != (None, None):
                    if None in protected[1:]:
                        raise RecoveryContractError('Temporary artifact has an incomplete material identity')
                    for table in ('artifact_owner', 'runtime_artifact_closure_members'):
                        if db.execute('SELECT 1 FROM ' + table + ' WHERE store_id=? AND digest=? LIMIT 1',
                                      protected[1:]).fetchone():
                            raise RecoveryContractError('Retained material still references temporary artifact')
            for name in selected:
                row = db.execute('SELECT checkpoint_cut_key,bytes FROM runtime_artifacts WHERE path=?', (name,)).fetchone()
                from demiflow.execution.journal.checkpoint_plans import refund_target
                target = refund_target(db, row[0]) if row is not None and row[0] is not None else None
                if target is not None:
                    db.execute("UPDATE runtime_reservations SET amount=amount+? WHERE name='artifact_staging_bytes' AND reservation_id=?", (row[1], target))
                    db.execute("UPDATE runtime_budgets SET consumed=consumed+? WHERE name='artifact_staging_bytes'", (row[1],))
            db.executemany('DELETE FROM runtime_artifacts WHERE path=?', [(n,) for n in selected])

    def object_roots(self):
        """Only this run's registered namespaces; never scan the logical store."""
        if not self.path.exists():
            return []
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_object_roots'").fetchone():
                return []
            from .run_reader import _read_object_roots
            return _read_object_roots(db)

    def budget_consumed(self,name):
        if not self.path.exists():return 0
        with self._connection() as db:
            row=db.execute('SELECT consumed FROM runtime_budgets WHERE name=?',(name,)).fetchone()
            return row[0] if row else 0

    def register_object_root(self, fence, record):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
        document(record,8192)
        with self.execution_guard(fence) as db:
            from demiflow.execution.contracts.recovery_contract import identity
            binding=json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
            if (set(record)!={'root_id','logical_root','physical_root','run_id'}
                    or record['run_id']!=binding['run_id']
                    or record['root_id']!=identity({'logical_root':record['logical_root']})
                    or record['physical_root']!=str(Path(record['logical_root'])/'.demiflow-objects'/record['run_id'])):
                raise RecoveryContractError('Object resource escapes its run namespace')
            old=db.execute('SELECT logical_root,physical_root,run_id FROM runtime_object_roots WHERE root_id=?',
                           (record['root_id'],)).fetchone()
            expected=tuple(record[k] for k in ('logical_root','physical_root','run_id'))
            if old is not None:
                if old!=expected:
                    raise RecoveryContractError('Object resource identity differs')
                return False
            if Path(record['physical_root']).exists():
                raise RecoveryContractError('Object namespace is not owned by this run')
            if db.execute('SELECT count(*) FROM runtime_object_roots').fetchone()[0]>=64:
                raise RecoveryContractError('Object resource count exceeds ceiling')
            db.execute('INSERT INTO runtime_object_roots VALUES (?,?,?,?)',
                       (record['root_id'],*expected))
            return True

    def artifact_name(self, path):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        path=Path(path).absolute()
        matches=[r for r in self.object_roots() if path.is_relative_to(Path(r['physical_root']))]
        if len(matches)>1:
            raise RecoveryContractError('Ambiguous artifact resource ownership')
        if matches:
            root=matches[0]
            return str(Path('materializations')/('@objects-'+root['root_id'])/path.relative_to(root['physical_root']))
        try:
            return str(path.relative_to(self.directory))
        except ValueError as exc:
            raise RecoveryContractError('Artifact has no registered owner') from exc

    def _artifact_path(self, db, name):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        relative=Path(name)
        if relative.is_absolute() or '..' in relative.parts:
            raise RecoveryContractError('Artifact path escapes its owner')
        if len(relative.parts)>1 and relative.parts[0]=='materializations' and relative.parts[1].startswith('@objects-'):
            root_id=relative.parts[1][len('@objects-'):]
            row=db.execute('SELECT logical_root,physical_root,run_id FROM runtime_object_roots WHERE root_id=?',(root_id,)).fetchone()
            if row is None:
                raise RecoveryContractError('Artifact object resource is not registered')
            from demiflow.execution.storage.object_resources import inspect_namespace
            inspect_namespace(dict(root_id=root_id,logical_root=row[0],physical_root=row[1],run_id=row[2]))
            return Path(row[1]).joinpath(*relative.parts[2:])
        return self.directory/relative

    def confirmed_private_artifact_path(self, fence, name, *, commit_id, size_bytes):
        """Resolve an ACK-owned private file through its registered namespace.

        The caller must separately authenticate the original target receipt and
        verify these bytes. This read grants no retention, deletion or replay.
        """
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import identifier
        identifier(commit_id)
        if (type(name) is not str or not 0 < len(name.encode()) <= 8192
                or type(size_bytes) is not int or not 0 <= size_bytes < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Private file requires its bounded original identity')
        with self._execution_read(fence) as db:
            row = db.execute('SELECT a.bytes, COALESCE(a.commit_id,a.reference_commit_id), c.status '
                'FROM runtime_artifacts a LEFT JOIN runtime_commits c '
                'ON c.commit_id=COALESCE(a.commit_id,a.reference_commit_id) WHERE a.path=?', (name,)).fetchone()
            if row != (size_bytes, commit_id, 'acked'):
                raise DataflowError('CORRUPT_ARTIFACT', 'Private file lost its original confirmed registration')
            return self._artifact_path(db, name)

    def _owned_content_fact(self, ref, fact):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import document
        from demiflow.execution.storage.owned_content import MEDIA, MAX_BYTES
        import hashlib
        if (type(ref) is not ArtifactRef or ref.key != ref.digest or ref.media_type != MEDIA
                or type(fact) is not dict or set(fact) != {'path', 'bytes', 'sha256'}
                or type(fact['path']) is not str or len(fact['path']) > 8192
                or not fact['path'].startswith('materializations/@objects-')
                or type(fact['bytes']) is not int or not 0 <= fact['bytes'] <= 64 * 1024**2
                or type(fact['sha256']) is not str or len(fact['sha256']) != 64
                or any(c not in '0123456789abcdef' for c in fact['sha256'])):
            raise DataflowError('INVALID_CONTRACT', 'Owned material requires its original bounded registration')
        raw = document(dict(schema='demiflow.owned-content.v1',
            run_id=self.recovery_identity()['run_id'], **fact), MAX_BYTES)
        if ref.size_bytes != len(raw) or ref.digest != hashlib.sha256(raw).hexdigest():
            raise DataflowError('CORRUPT_ARTIFACT', 'Owned material receipt differs from its content')
        return fact['path']

    def bind_owned_content(self, fence, ref, *, fact):
        """Associate an existing file with a real descriptor, without retaining it."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        name = self._owned_content_fact(ref, fact)
        with self.execution_guard(fence) as db:
            self._artifact_path(db, name)
            row = db.execute('SELECT bytes,material_store_id,material_digest,external_reclamation IS NOT NULL FROM runtime_artifacts WHERE path=?',
                             (name,)).fetchone()
            if row is None or row[3] or row[0] != fact['bytes'] or row[1:3] not in (
                    (None, None), (ref.store_id, ref.digest)):
                raise DataflowError('FENCED', 'Owned material lacks its original file registration')
            self._require_artifact_not_reclaiming(db, ref.store_id, ref.digest)
            if db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                          (ref.store_id, ref.digest)).fetchone() != (ref.size_bytes,):
                raise DataflowError('FENCED', 'Owned material descriptor has no original storage charge')
            db.execute('UPDATE runtime_artifacts SET material_store_id=?,material_digest=? WHERE path=?',
                       (ref.store_id, ref.digest, name))

    def register_engine_owned_content(self, fence, *, action_id, resource, reference,
                                      fact, content_identity, artifact_store_id, bounds):
        """Bind a typed run-owned body to its original charged private file.

        14 must retain the actual full-content/namespace observation through
        this original short transaction. A URI, proposed root or retention
        label is insufficient. Existing descriptor registrations remain intact.
        """
        from .owned_content_facts import register
        return register(self, fence, action_id=action_id, resource=resource,
            reference=reference, fact=fact, content_identity=content_identity,
            artifact_store_id=artifact_store_id, bounds=bounds)

    def engine_owned_content_binding(self, reference, *, bounds):
        """Read the bounded original run-owned file binding without file I/O.

        The reference must exactly match the registered immutable content and
        root. A pending original reclamation cannot be borrowed as live data.
        """
        from .owned_content_facts import binding
        return binding(self, reference, bounds=bounds)

    def engine_owned_reclamation_status(self, reference, *, retiring_closure, bounds):
        """Read the original body intent or exact former closure deletion receipt."""
        from .owned_content_facts import reclamation_status
        return reclamation_status(self, reference, retiring_closure=retiring_closure, bounds=bounds)

    def prepare_engine_owned_reclamation(self, fence, reference, *, retiring_closure, bounds, materialized_release=None):
        """Reserve only the verified original last-held body for physical cleanup."""
        from .owned_content_facts import prepare_reclamation
        return prepare_reclamation(self, fence, reference, retiring_closure=retiring_closure, bounds=bounds, materialized_release=materialized_release)

    def confirm_engine_owned_quarantine(self, fence, reference, *, operation_id, retiring_closure, bounds, materialized_release=None):
        """Persist 14's exact quarantine before unlink, in a short original transaction."""
        from .owned_content_facts import confirm_quarantine
        return confirm_quarantine(self, fence, reference, operation_id=operation_id,
                                  retiring_closure=retiring_closure, bounds=bounds, materialized_release=materialized_release)

    def finish_engine_owned_reclamation(self, fence, reference, *, operation_id, retiring_closure, bounds, materialized_release=None):
        """Settle the original physical charge after 14 proves the durable deletion."""
        from .owned_content_facts import finish_reclamation
        return finish_reclamation(self, fence, reference, operation_id=operation_id,
                                  retiring_closure=retiring_closure, bounds=bounds, materialized_release=materialized_release)

    def engine_owned_reclamation_page(self, *, after=None, limit=32, bounds):
        """Read a bounded page of pending original body reclamations for recovery."""
        from .owned_content_facts import reclamation_page
        return reclamation_page(self, after=after, limit=limit, bounds=bounds)

    def inspect_owned_content(self, ref, *, fact):
        """Resolve only the authenticated registration; this grants no retention."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        name = self._owned_content_fact(ref, fact)
        with self._connection() as db:
            if db.execute('SELECT bytes,material_store_id,material_digest FROM runtime_artifacts WHERE path=?',
                          (name,)).fetchone() != (fact['bytes'], ref.store_id, ref.digest):
                raise DataflowError('CORRUPT_ARTIFACT', 'Owned material lost its original file registration')
            return self._artifact_path(db, name)

    def clean_orphans(self, fence):
        """Bounded ownership-index audit; file I/O never holds the control lock.

        prepare_commit and native result persistence atomically protect their
        references. Cleanup consults those indexed facts, never every old state
        document. The publication lease prevents an owner switch during unlink.
        """
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        from demiflow.execution.seal.sealed_plans import sealed_read_bounds
        from .owned_content_facts import orphan_reference
        bounds = sealed_read_bounds()
        from .artifact_closures import drain
        deadline = self._maintenance_deadline or time.monotonic() + bounds.timeout_ms / 1000
        drain(self, fence=fence, deadline=deadline)
        after, removed = '', 0
        while True:
            self._check_maintenance_deadline()
            with self._connection() as db:
                rows = db.execute("SELECT path FROM runtime_artifacts AS a WHERE protected=0 AND path>? AND NOT EXISTS (SELECT 1 FROM runtime_commits AS c WHERE c.commit_id=a.commit_id AND c.prepared IS NOT NULL) AND NOT EXISTS (SELECT 1 FROM artifact_owner o WHERE o.store_id=a.material_store_id AND o.digest=a.material_digest) ORDER BY path LIMIT 64", (after,)).fetchall()
                paths = [(name, self._artifact_path(db, name), orphan_reference(db, name, bounds)) for (name,) in rows]
            if not paths:
                self._check_maintenance_deadline()
                return removed
            for _, _, owned in paths:
                if owned is not None:
                    from demiflow.execution.storage.owned_content import reclaim_engine_owned_content
                    deadline = self._maintenance_deadline
                    if deadline is None:
                        deadline = time.monotonic() + bounds.timeout_ms / 1000
                    removed += int(bool(reclaim_engine_owned_content(self, fence, owned[0],
                                       retiring_closure=owned[1], deadline=deadline)))
            ordinary = [(name, path) for name, path, owned in paths if owned is None]
            with self.publication_guard(fence):
                for name, path in ordinary:
                    self._check_maintenance_deadline()
                    from demiflow.execution.storage.gc import unlink_unprotected_artifact
                    removed += unlink_unprotected_artifact(path)
                with self.execution_guard(fence) as db:
                    db.executemany('DELETE FROM runtime_artifacts WHERE path=? AND protected=0 '
                                   'AND external_identity IS NULL', [(name,) for name, _ in ordinary])
            after = rows[-1][0]

    def finish_execution(self, fence, status):
        if status not in {'succeeded', 'failed', 'cancelled'}:
            raise ValueError('Invalid execution outcome')
        with self.execution_guard(fence) as db:
            value = json.loads(db.execute('SELECT document FROM execution_state').fetchone()[0])
            if value['status'] == 'stopping':
                status = 'cancelled'
            elif value['status'] != 'running':
                raise ExecutionConflict('Execution lifecycle changed')
            value.update(status=status, revision=value['revision'] + 1, updated_at=time.time())
            raw = encoded(value).decode()
            db.execute('UPDATE execution_state SET document=? WHERE singleton=1', (raw,))
            db.execute('UPDATE attempts SET document=? WHERE attempt=?', (raw, value['attempt']))
            db.execute('DELETE FROM runtime_owner WHERE fence=?', (fence,))
