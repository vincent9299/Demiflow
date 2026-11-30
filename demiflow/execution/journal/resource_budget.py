"""Cumulative, fenced transfer reservations in the native control store.

One bounded row per scope/attempt, never one reservation per network chunk.
Unknown grants survive crashes; only a live, drained attempt can return slack.
"""
from contextlib import nullcontext
from dataclasses import asdict, dataclass
import json
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identity


def schema(db):
    db.execute('CREATE TABLE IF NOT EXISTS runtime_raw_scopes (scope_id TEXT PRIMARY KEY, declaration TEXT NOT NULL, deadline DOUBLE PRECISION NOT NULL, disk BIGINT NOT NULL, settled INTEGER NOT NULL DEFAULT 0, owner TEXT NOT NULL, retained BIGINT)')
    db.execute('CREATE TABLE IF NOT EXISTS runtime_raw_attempts (scope_id TEXT NOT NULL, attempt INTEGER NOT NULL, grant_no INTEGER NOT NULL, granted BIGINT NOT NULL, used BIGINT NOT NULL, requests INTEGER NOT NULL, finalized INTEGER NOT NULL, disk_bytes BIGINT NOT NULL, disk_closed INTEGER NOT NULL, owner TEXT NOT NULL, PRIMARY KEY(scope_id,attempt))')
    db.execute('CREATE TABLE IF NOT EXISTS runtime_raw_resources (resource_id TEXT PRIMARY KEY, document TEXT NOT NULL)')


def budget_delta(db, name, delta, ceiling, *, owner=None):
    native=getattr(db,'native_budget_delta',None)
    if native is not None:
        return native(name,delta,ceiling,owner=owner)
    old = db.execute('SELECT consumed,ceiling FROM runtime_budgets WHERE name=?',(name,)).fetchone()
    if old is not None and old[1] != ceiling:
        raise RecoveryContractError('Native budget ceiling changed: ' + name)
    value = (old[0] if old else 0) + delta
    if not 0 <= value <= ceiling:
        error = RecoveryContractError('Native budget exhausted: ' + name)
        error.budget_name = name
        raise error
    if old is None:
        db.execute('INSERT INTO runtime_budgets VALUES (?,?,?)',(name,value,ceiling))
    else:
        db.execute('UPDATE runtime_budgets SET consumed=? WHERE name=?',(value,name))
    return value


def budget_value(db,name):
    native=getattr(db,'native_budget_value',None)
    if native is not None:return native(name)
    return db.execute('SELECT consumed,ceiling FROM runtime_budgets WHERE name=?',(name,)).fetchone()


def record_admission(db, ceiling):
    # The same durable counter covers native reservation/scope/attempt records.
    # Never scan an ever-growing pool on each chunk or task admission.
    budget_delta(db,'reservation_records',1,ceiling)


class RawBudget:
    def __init__(self, run, scope_id, policy, *, transaction=None, owner=None):
        self.run, self.store, self.scope_id, self.policy = run, run.journal, scope_id, policy
        # Representation body accounting, distinct from transport/IP bytes.
        self.owner = owner if owner is not None else getattr(run,'reservation_owner',run.fence)
        self._transaction = transaction
        channel=getattr(self.store,'channel',None)
        self.record_limit=min(100000,channel.config.limits.max_reservations) if channel is not None else 100000
        self.wire_limit = run.limits['max_output_bytes'] * 8 + run.limits['max_requests'] * 4096

    def _guard(self):
        if self._transaction is not None:
            return nullcontext(self._transaction)
        return self.store.execution_guard(self.run.fence)

    def open(self, declaration, bound, domain):
        raw = document(declaration,65536).decode()
        with self._guard() as db:
            self.run.check_stop()
            if not hasattr(self.store,'channel'):schema(db)
            resource = document(domain,8192).decode()
            key = identity([domain['store_id'],domain['domain_id'],domain['physical_root']])
            old = db.execute('SELECT document FROM runtime_raw_resources WHERE resource_id=?',(key,)).fetchone()
            if old is not None and old[0] != resource:
                raise RecoveryContractError('Raw resource binding changed')
            if old is None:
                budget_delta(db,'raw_resource_records',1,64)
                budget_delta(db,'control_bytes',len(resource.encode('utf8'))+128,self.run.limits['max_control_bytes'])
                db.execute('INSERT INTO runtime_raw_resources VALUES (?,?)',(key,resource))
            row = db.execute('SELECT declaration,deadline,disk FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()
            if row:
                if row[0] != raw:
                    raise RecoveryContractError('Raw scope declaration changed')
                self.deadline = row[1]
                return True
            budget_delta(db,'raw_control_grants',1,262144)
            for name,ceiling in [('output_admission_bytes',self.run.limits['max_output_bytes']),
                                 ('raw_disk_bytes',self.run.limits['max_scratch_bytes'])]:
                current=budget_value(db,name)
                consumed=current[0] if current else 0
                if current and current[1]!=ceiling:
                    raise RecoveryContractError('Native budget ceiling changed')
                if consumed+bound>ceiling:
                    active=db.execute('SELECT COALESCE(SUM(disk),0) FROM runtime_raw_scopes WHERE settled=0 AND owner=?',(self.owner,)).fetchone()[0]
                    if bound>ceiling or consumed-active+bound>ceiling or not active:
                        raise RecoveryContractError('Native raw retained capacity exhausted: '+name)
                    return False
            record_admission(db,self.record_limit)
            self.deadline = self.now(db) + self.policy.total_timeout_s
            budget_delta(db,'output_admission_bytes',bound,self.run.limits['max_output_bytes'])
            budget_delta(db,'raw_disk_bytes',bound,self.run.limits['max_scratch_bytes'])
            budget_delta(db,'control_bytes',len(raw.encode('utf8'))+256,self.run.limits['max_control_bytes'])
            db.execute('INSERT INTO runtime_raw_scopes (scope_id,declaration,deadline,disk,owner) VALUES (?,?,?,?,?)',
                       (self.scope_id,raw,self.deadline,bound,self.owner))
            return True

    def now(self, db):
        now = getattr(self.store,'database_time',None)
        return now(db) if now else time.time()

    def start_attempt(self, *, reserve_released=False):
        with self._guard() as db:
            self.run.check_stop()
            row = db.execute('SELECT deadline FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()
            if row is None:
                raise RecoveryContractError('Raw scope is not registered')
            n = db.execute('SELECT count(*) FROM runtime_raw_attempts WHERE scope_id=?',(self.scope_id,)).fetchone()[0] + 1
            if n > self.policy.max_attempts or row[0] <= self.now(db):
                return None
            record_admission(db,self.record_limit)
            declaration=json.loads(db.execute('SELECT declaration FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()[0])
            bound=min(declaration['request'].get('expected_size',self.policy.max_object_bytes),self.policy.max_object_bytes)
            previous=db.execute('SELECT disk_closed FROM runtime_raw_attempts WHERE scope_id=? AND attempt=?',(self.scope_id,n-1)).fetchone()
            current_owner=db.execute('SELECT owner FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()[0]
            if previous is not None and (not previous[0] or reserve_released):
                # An interrupted writer may still occupy its complete grant.
                # A replacement attempt never spends that grant a second time.
                budget_delta(db,'output_admission_bytes',bound,self.run.limits['max_output_bytes'])
                budget_delta(db,'raw_disk_bytes',bound,self.run.limits['max_scratch_bytes'])
                db.execute('UPDATE runtime_raw_scopes SET disk=disk+? WHERE scope_id=?',(bound,self.scope_id))
            elif current_owner!=self.owner and hasattr(db,'native_budget_delta'):
                # No live writer exists for this reusable grant. Transfer its
                # window ownership atomically, preserving the pool total.
                for name,ceiling in [('output_admission_bytes',self.run.limits['max_output_bytes']),
                                     ('raw_disk_bytes',self.run.limits['max_scratch_bytes'])]:
                    db.native_budget_delta(name,-bound,ceiling,owner=current_owner,pool_delta=0)
                    db.native_budget_delta(name,bound,ceiling,pool_delta=0)
            db.execute('UPDATE runtime_raw_scopes SET owner=? WHERE scope_id=?',(self.owner,self.scope_id))
            budget_delta(db,'control_bytes',256,self.run.limits['max_control_bytes'])
            db.execute('INSERT INTO runtime_raw_attempts VALUES (?,?,0,0,0,0,0,?,0,?)',(self.scope_id,n,bound,self.owner))
            return n, row[0] - self.now(db)

    def extend(self, attempt, expected_grant, granted, requests):
        with self._guard() as db:
            self.run.check_stop()
            row = db.execute('SELECT grant_no,granted,used,requests,finalized FROM runtime_raw_attempts WHERE scope_id=? AND attempt=?',(self.scope_id,attempt)).fetchone()
            if row is None or row[4]:
                raise RecoveryContractError('Raw attempt is not live')
            if row[0] == expected_grant+1 and row[1] == granted and row[3] == requests:
                return row[0]
            if row[0] != expected_grant or granted < row[1] or requests < row[3] or requests > self.policy.redirects+1:
                raise RecoveryContractError('Raw cumulative grant conflicts')
            if expected_grant >= 8192:
                raise RecoveryContractError('Raw attempt control transaction budget exceeded')
            budget_delta(db,'raw_control_grants',1,262144)
            budget_delta(db,'raw_wire_bytes',granted-row[1],self.wire_limit)
            budget_delta(db,'requests',requests-row[3],self.run.limits['max_requests'])
            db.execute('UPDATE runtime_raw_attempts SET grant_no=?,granted=?,requests=? WHERE scope_id=? AND attempt=?',
                       (expected_grant+1,granted,requests,self.scope_id,attempt))
            return expected_grant+1

    def finish_attempt(self, attempt, used):
        with self._guard() as db:
            row = db.execute('SELECT granted,used,finalized FROM runtime_raw_attempts WHERE scope_id=? AND attempt=?',(self.scope_id,attempt)).fetchone()
            if row is None or not 0 <= used <= row[0]:
                raise RecoveryContractError('Invalid raw attempt accounting')
            if row[2]:
                if row[1] != used:
                    raise RecoveryContractError('Finalized attempt changed')
                return
            budget_delta(db,'raw_wire_bytes',used-row[0],self.wire_limit)
            db.execute('UPDATE runtime_raw_attempts SET used=?,finalized=1 WHERE scope_id=? AND attempt=?',(used,self.scope_id,attempt))

    def close_attempt_disk(self,attempt):
        """Called only after this live writer has drained and unlinked staging."""
        with self._guard() as db:
            settled=db.execute('SELECT settled FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()
            if settled is not None and settled[0]:return
            db.execute('UPDATE runtime_raw_attempts SET disk_bytes=0,disk_closed=1 WHERE scope_id=? AND attempt=?',
                       (self.scope_id,attempt))

    def settle_disk(self, retained, *, successful_attempt=None):
        with self._guard() as db:
            row = db.execute('SELECT disk,settled,retained FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()
            if row is None or not 0 <= retained <= row[0]:
                raise RecoveryContractError('Invalid retained raw bytes')
            if row[1]:
                if row[2] != retained:
                    raise RecoveryContractError('Raw disk settlement changed')
                return
            if successful_attempt is not None:
                attempt=db.execute('SELECT finalized FROM runtime_raw_attempts WHERE scope_id=? AND attempt=?',
                                   (self.scope_id,successful_attempt)).fetchone()
                if attempt is None or not attempt[0]:
                    raise RecoveryContractError('Published raw object has no drained transfer fact')
                db.execute('UPDATE runtime_raw_attempts SET disk_bytes=?,disk_closed=1 WHERE scope_id=? AND attempt=?',
                           (retained,self.scope_id,successful_attempt))
            unknown=db.execute('SELECT COALESCE(SUM(disk_bytes),0) FROM runtime_raw_attempts WHERE scope_id=? AND disk_closed=0',
                               (self.scope_id,)).fetchone()[0]
            charged=retained+unknown
            if charged>row[0]:
                raise RecoveryContractError('Raw disk facts exceed reserved capacity')
            owner=db.execute('SELECT owner FROM runtime_raw_attempts WHERE scope_id=? ORDER BY attempt DESC LIMIT 1',(self.scope_id,)).fetchone()
            if owner is None:
                owner=db.execute('SELECT owner FROM runtime_raw_scopes WHERE scope_id=?',(self.scope_id,)).fetchone()
            budget_delta(db,'output_admission_bytes',charged-row[0],self.run.limits['max_output_bytes'],owner=owner[0])
            budget_delta(db,'raw_disk_bytes',charged-row[0],self.run.limits['max_scratch_bytes'],owner=owner[0])
            budget_delta(db,'output_bytes',retained,self.run.limits['max_output_bytes'],owner=owner[0])
            budget_delta(db,'object_bytes',retained,self.run.limits['max_output_bytes'],owner=owner[0])
            db.execute('UPDATE runtime_raw_scopes SET disk=?,settled=1,retained=? WHERE scope_id=?',(charged,retained,self.scope_id))

    def totals(self):
        with self._guard() as db:
            rows = db.execute('SELECT attempt,requests,used,finalized FROM runtime_raw_attempts WHERE scope_id=? ORDER BY attempt LIMIT 9',(self.scope_id,)).fetchall()
            if len(rows) > 8:
                raise RecoveryContractError('Raw attempt history exceeds bound')
            return dict(attempts=len(rows),http_requests=sum(r[1] for r in rows))


@dataclass(frozen=True)
class ResourceBudgetDeclaration:
    """The immutable bounded projection installed by trusted driver assembly.

    A zero object bound explicitly grants no persistent staging. Network
    request/byte accounting still uses the same original cumulative ledger.
    """
    declaration_digest: str
    max_object_bytes: int
    max_transfer_bytes: int
    max_attempts: int
    redirects: int
    total_timeout_s: float

    def __post_init__(self):
        if (type(self.declaration_digest) is not str or len(self.declaration_digest) != 64
                or any(digit not in '0123456789abcdef' for digit in self.declaration_digest)
                or type(self.max_object_bytes) is not int or type(self.max_transfer_bytes) is not int
                or not 0 <= self.max_object_bytes <= self.max_transfer_bytes < 2**63
                or self.max_transfer_bytes == 0
                or type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 8
                or type(self.redirects) is not int or not 0 <= self.redirects <= 16
                or type(self.total_timeout_s) not in (int, float)
                or not 0 < self.total_timeout_s <= 86400):
            raise DataflowError('INVALID_CONTRACT', 'Invalid sealed resource budget declaration')


class ResourceBudgetAuthority:
    """One action's native transfer phases on the original cumulative ledger."""

    def __init__(self, action, store, declarations, *, scope_id, plan_revision):
        from demiflow.execution.contracts.recovery_contract import identifier

        identifier(scope_id)
        if type(plan_revision) is not int or not 0 <= plan_revision < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Invalid resource budget plan revision')
        self.scope_id, self.plan_revision = scope_id, plan_revision
        self._run = action.context
        self._store = store
        self._declarations = dict(declarations)
        root = self._run.directory / '.dataflow-store'
        if store.root != root:
            raise DataflowError('FENCED', 'Resource budget requires the original run artifact store')
        self._domain = {'store_id': store.store_id, 'physical_root': str(root),
                        'domain_id': identity(['run-artifact-domain-v1', self._run.ref.run_id, store.store_id])}
        with self._run.journal.execution_guard(self._run.fence) as db:
            schema(db)
            existing = {row[1] for row in db.execute('PRAGMA table_info(runtime_raw_scopes)')}
            for column, kind in (('control_sequence', 'INTEGER NOT NULL DEFAULT 0'),
                                 ('control_digest', 'TEXT'), ('control_reply', 'TEXT')):
                if column not in existing:
                    db.execute('ALTER TABLE runtime_raw_scopes ADD COLUMN ' + column + ' ' + kind)

    def apply(self, command, lease, *, partition_id, work_id=None, assignment_epoch=None):
        declaration = self._declarations.get(command.node_id)
        if declaration is None or partition_id not in lease.partition_ids:
            raise DataflowError('FENCED', 'Occurrence has no sealed resource budget capability')
        options = command.options
        if options['step'] == 'open' and options['declaration_digest'] != declaration.declaration_digest:
            raise DataflowError('FENCED', 'Resource budget declaration differs from the sealed occurrence')
        if ((work_id is None) != (assignment_epoch is None)
                or work_id is not None and (type(work_id) is not str or len(work_id) != 64
                    or any(c not in '0123456789abcdef' for c in work_id)
                    or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63)):
            raise DataflowError('FENCED', 'Resource budget requires its original work and assignment epoch')
        owner_fields = ['resource-budget-owner-v1', self._run.ref.run_id, self._run.attempt,
                          self._run.fence, command.action_id, lease.allocation_id, lease.boot_id,
                          lease.stage_id, partition_id]
        if work_id is not None:
            owner_fields.extend((work_id, assignment_epoch))
        owner = identity(owner_fields)
        fingerprint = identity([command.operation_id, dict(options)])
        try:
            with self._run.journal.execution_guard(self._run.fence) as db:
                return self._apply(db, declaration, options, owner, fingerprint, lease.expires_at_ms)
        except RecoveryContractError as exc:
            if getattr(exc, 'budget_name', None) is not None:
                raise DataflowError('BUDGET_EXCEEDED', str(exc)) from exc
            raise

    def _apply(self, db, declaration, options, owner, fingerprint, lease_expires):
        if lease_expires <= int(time.time() * 1000):
            raise DataflowError('FENCED', 'Resource budget sender deadline has expired')
        scope, sequence, step = options['scope_id'], options['sequence'], options['step']
        row = db.execute('SELECT owner,control_sequence,control_digest,control_reply FROM runtime_raw_scopes '
                         'WHERE scope_id=?', (scope,)).fetchone()
        if row is None:
            if sequence != 1 or step != 'open':
                raise DataflowError('FENCED', 'Resource budget scope has not been opened')
        else:
            if row[0] != owner or row[1] == 0:
                raise DataflowError('FENCED', 'Resource budget scope is owned by another sender')
            if sequence == row[1]:
                if fingerprint != row[2]:
                    raise DataflowError('INVALID_CONTRACT', 'Resource budget replay changed its command')
                return json.loads(row[3])
            if sequence != row[1] + 1 or step == 'open':
                raise DataflowError('FENCED', 'Resource budget phase is stale or out of sequence')
        budget = RawBudget(self._run, scope, declaration, transaction=db, owner=owner)
        value = self._transition(budget, db, options, lease_expires)
        db.execute('UPDATE runtime_raw_scopes SET control_sequence=?,control_digest=?,control_reply=? '
                   'WHERE scope_id=?', (sequence, fingerprint, document(value, 2048).decode(), scope))
        return value

    def _transition(self, budget, db, options, lease_expires):
        step = options['step']
        scope, declaration = budget.scope_id, budget.policy
        if step == 'open':
            facts = {'schema': 'demiflow.resource-budget-scope.v1', 'record_id': options['record_id'],
                     'request': {'expected_size': declaration.max_object_bytes}, 'policy': asdict(declaration)}
            if not budget.open(facts, declaration.max_object_bytes, self._domain):
                raise DataflowError('CAPACITY_PENDING', 'Resource budget storage window is occupied', retryable=True)
            return {'admitted': True}
        if step == 'totals':
            return budget.totals()
        if step == 'release_storage':
            if declaration.max_object_bytes == 0:
                raise DataflowError('INVALID_CONTRACT', 'This resource capability grants no persistent staging')
            staged = db.execute('SELECT owner,disk_bytes,disk_closed FROM runtime_raw_attempts WHERE scope_id=? AND attempt=?',
                                (scope, options['attempt'])).fetchone()
            if (staged is None or staged[0] != budget.owner
                    or options['stage_id'] != self._stage_id(budget, options['attempt'])):
                raise DataflowError('FENCED', 'Resource budget staging identity differs')
            return self._release_storage(budget, db, options, staged)
        attempt = db.execute('SELECT attempt,grant_no,granted,requests,finalized,owner '
                             'FROM runtime_raw_attempts WHERE scope_id=? ORDER BY attempt DESC LIMIT 1',
                             (scope,)).fetchone()
        if step == 'start':
            if options['expected_attempt'] != (1 if attempt is None else attempt[0] + 1):
                raise DataflowError('FENCED', 'Resource budget attempt sequence differs')
            if attempt is not None and not attempt[4]:
                raise DataflowError('UNKNOWN_EFFECT', 'Previous transfer has no confirmed drain')
            result = budget.start_attempt(reserve_released=True)
            if result is None:
                raise DataflowError('BUDGET_EXCEEDED', 'Resource budget attempt window is exhausted')
            number, remaining = result
            remaining_ms = min(int(1000 * remaining), int(1000 * (self._run.deadline - time.time())),
                               lease_expires - int(1000 * time.time()))
            if remaining_ms <= 0:
                raise DataflowError('FENCED', 'Resource budget sender deadline has expired')
            reply = {'attempt': number, 'remaining_ms': remaining_ms,
                     'storage_bytes': declaration.max_object_bytes}
            if declaration.max_object_bytes:
                reply['stage_id'] = self._stage_id(budget, number)
            else:
                # This attempt never owned a file; no synthetic close or
                # release receipt can manufacture disk capacity.
                db.execute('UPDATE runtime_raw_attempts SET disk_closed=1 WHERE scope_id=? AND attempt=?',
                           (scope, number))
            return reply
        if attempt is None or attempt[0] != options['attempt'] or attempt[5] != budget.owner:
            raise DataflowError('FENCED', 'Resource budget attempt has no current sender')
        if attempt[4]:
            raise DataflowError('FENCED', 'Resource budget transfer is already drained')
        if step == 'finish':
            if options['used_bytes'] > attempt[2]:
                raise DataflowError('INVALID_CONTRACT', 'Transfer usage exceeds its proved grant')
            budget.finish_attempt(attempt[0], options['used_bytes'])
            return {'used_bytes': options['used_bytes']}
        return self._extend(budget, db, attempt, options)

    @staticmethod
    def _stage_id(budget, attempt):
        return identity(['resource-budget-stage-v1', budget.scope_id, attempt, budget.owner])

    def _release_storage(self, budget, db, options, staged):
        stage_id = options['stage_id']
        settlement = self._run.journal.staging_settlement_in_transaction(db, stage_id)
        kept = self._store.closed_staging_bytes(stage_id, settlement)
        if kept is None:
            raise DataflowError('UNKNOWN_EFFECT', 'Staging closure is unproven; retain its granted storage')
        _, reserved, closed = staged
        if not closed:
            if kept > reserved:
                raise DataflowError('INVALID_CONTRACT', 'Settled artifact exceeds the original storage window')
            limits = self._run.limits
            budget_delta(db, 'raw_disk_bytes', -reserved, limits['max_scratch_bytes'])
            budget_delta(db, 'output_admission_bytes', kept-reserved, limits['max_output_bytes'])
            if kept:
                budget_delta(db, 'output_bytes', kept, limits['max_output_bytes'])
            db.execute('UPDATE runtime_raw_scopes SET disk=disk-?,retained=COALESCE(retained,0)+? WHERE scope_id=?',
                       (reserved, kept, budget.scope_id))
            db.execute('UPDATE runtime_raw_attempts SET disk_bytes=0,disk_closed=1 WHERE scope_id=? AND attempt=?',
                       (budget.scope_id, options['attempt']))
        return {'released': True, 'stored_bytes': kept}

    def _extend(self, budget, db, attempt, options):
        declaration = budget.policy
        granted, requests = options['bytes'], options['requests']
        if (options['expected_grant'] != attempt[1] or granted < attempt[2]
                or granted > declaration.max_transfer_bytes or not attempt[3] <= requests <= attempt[3] + 1
                or requests > declaration.redirects + 1 or (granted, requests) == (attempt[2], attempt[3])
                or requests == 0):
            raise DataflowError('INVALID_CONTRACT', 'Transfer grant differs from the sealed request window')
        deadline = db.execute('SELECT deadline FROM runtime_raw_scopes WHERE scope_id=?', (budget.scope_id,)).fetchone()[0]
        if deadline <= budget.now(db):
            raise DataflowError('FENCED', 'Resource budget transfer deadline has expired')
        grant = budget.extend(attempt[0], attempt[1], granted, requests)
        return {'grant_no': grant, 'requests': requests, 'bytes': granted}
