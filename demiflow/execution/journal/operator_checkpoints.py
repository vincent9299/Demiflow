"""Fenced, independent operator heads in the original run journal.

There is one candidate per logical unit. Confirmation consults only its direct
input streams and replaces one head; no action sequence or participant round
is created. Physical material must already have complete original closures.
"""
from dataclasses import asdict
import json

from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    MANIFEST_MEDIA_TYPES, operator_manifest_media, decode_operator_candidate, decode_operator_manifest,
    decode_operator_unit, decode_operator_origin,
    operator_candidate_id, operator_ranges_contain,
    operator_stream_id, operator_unit_id, validate_operator_transition,
)
from demiflow.execution.contracts.recovery_contract import document, identity


PROTOCOL = 'demiflow.operator_checkpoints.v1'
WINDOWED_PROTOCOL = 'demiflow.operator_checkpoints.v2'


def _protocol_document(*, run_id, action_id, physical, facts, maximum):
    """Bind windowed storage only when the sealed plan proves indexed spools."""
    from ..contracts.operator_checkpoint_spec import SPOOL_INDEX_SCHEMAS
    windowed = physical.operator_checkpoint is not None and physical.operator_checkpoint['schema'] in SPOOL_INDEX_SCHEMAS
    return document(dict(schema=WINDOWED_PROTOCOL if windowed else PROTOCOL,
        run_id=run_id, action_id=action_id, plan_id=physical.plan_id,
        plan_revision=physical.plan_revision, seal_digest=identity(facts)), maximum).decode()


def migrate(db):
    """Add local facts without reinterpreting existing global checkpoints."""
    range_index_exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='runtime_operator_segment_ranges'").fetchone() is not None
    statements = (
        'CREATE TABLE IF NOT EXISTS runtime_operator_checkpoint_plans ('
        'action_id TEXT PRIMARY KEY, document TEXT NOT NULL, metadata_bytes INTEGER NOT NULL DEFAULT 0, '
        'recovery_owner TEXT, recovery_fence TEXT, '
        'unit_count INTEGER NOT NULL DEFAULT 0, segment_count INTEGER NOT NULL DEFAULT 0)',
        'CREATE TABLE IF NOT EXISTS runtime_operator_checkpoints ('
        'unit_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, unit TEXT NOT NULL, stage_id TEXT NOT NULL, '
        'issued_version INTEGER NOT NULL, head_version INTEGER NOT NULL DEFAULT 0, head TEXT, head_ref TEXT, '
        'head_closure TEXT, head_candidate_id TEXT, retired_head_closure TEXT, '
        'candidate_id TEXT, candidate TEXT, saved TEXT, saved_ref TEXT, closures TEXT, '
        'status TEXT NOT NULL, metadata_bytes INTEGER NOT NULL)',
        'CREATE INDEX IF NOT EXISTS operator_action_units ON runtime_operator_checkpoints(action_id,unit_id)',
        'CREATE UNIQUE INDEX IF NOT EXISTS operator_candidate ON runtime_operator_checkpoints(candidate_id) '
        'WHERE candidate_id IS NOT NULL',
        'CREATE UNIQUE INDEX IF NOT EXISTS operator_confirmed_candidate ON runtime_operator_checkpoints(head_candidate_id) '
        'WHERE head_candidate_id IS NOT NULL',
        'CREATE TABLE IF NOT EXISTS runtime_operator_outputs ('
        'stream_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, unit_id TEXT NOT NULL, '
        'document TEXT NOT NULL, metadata_bytes INTEGER NOT NULL)',
        'CREATE TABLE IF NOT EXISTS runtime_operator_segments ('
        'stream_id TEXT NOT NULL, segment_id TEXT NOT NULL, action_id TEXT NOT NULL, '
        'document TEXT NOT NULL, closure_id TEXT NOT NULL, metadata_bytes INTEGER NOT NULL, PRIMARY KEY(stream_id,segment_id))',
        'CREATE INDEX IF NOT EXISTS operator_output_segments ON runtime_operator_segments(action_id,stream_id,segment_id)',
        'CREATE INDEX IF NOT EXISTS operator_segment_closure ON runtime_operator_segments(closure_id)',
        'CREATE TABLE IF NOT EXISTS runtime_operator_segment_ranges ('
        'stream_id TEXT NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL, segment_id TEXT NOT NULL, '
        'PRIMARY KEY(stream_id,start), CHECK(start>=0 AND end>start))',
        'CREATE INDEX IF NOT EXISTS operator_range_segment ON runtime_operator_segment_ranges(stream_id,segment_id)',
        'CREATE TABLE IF NOT EXISTS runtime_operator_retirements ('
        'operation_id TEXT PRIMARY KEY, action_id TEXT NOT NULL, root_document TEXT NOT NULL, owner TEXT NOT NULL)',
    )
    for statement in statements:
        db.execute(statement)
    if not range_index_exists:
        # A derived index of already authenticated descriptors, built once in
        # the same schema transaction. No candidate/head/version is changed.
        db.execute('INSERT INTO runtime_operator_segment_ranges '
            'SELECT s.stream_id,json_extract(r.value,\'$[0]\'),json_extract(r.value,\'$[1]\'),s.segment_id '
            'FROM runtime_operator_segments s,json_each(s.document,\'$.coverage\') r')
    columns = {row[1] for row in db.execute('PRAGMA table_info(runtime_operator_checkpoint_plans)')}
    if 'publication_ready' not in columns:
        db.execute('ALTER TABLE runtime_operator_checkpoint_plans ADD COLUMN publication_ready INTEGER NOT NULL DEFAULT 0')


def _fail(message, code='FENCED'):
    raise DataflowError(code, 'Operator checkpoint journal: ' + message)


def _row(db, unit_id):
    row = db.execute('SELECT unit,stage_id,issued_version,head_version,head,head_ref,candidate_id,'
        'candidate,saved,saved_ref,closures,status,metadata_bytes,head_closure,retired_head_closure '
        'FROM runtime_operator_checkpoints '
        'WHERE unit_id=?', (unit_id,)).fetchone()
    return None if row is None else dict(zip(('unit', 'stage_id', 'issued_version', 'head_version',
        'head', 'head_ref', 'candidate_id', 'candidate', 'saved', 'saved_ref', 'closures', 'status',
        'metadata_bytes', 'head_closure', 'retired_head_closure'), row))


def _size(*values):
    return sum(len(value.encode('utf-8')) for value in values if value is not None)


def plan_registered(journal, action_id):
    """Select original preflight without interpreting heads or activating it."""
    from ..contracts.recovery_contract import identifier
    identifier(action_id)
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_operator_checkpoint_plans'").fetchone():
            return False
        return db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans WHERE action_id=?', (action_id,)).fetchone() is not None


class OperatorCheckpointJournal:
    """A driver view of an authenticated action's original journal transactions.

    Construction reads the sealed graph once. ``activate`` binds that graph to
    this protocol before dispatch. Values never authorize Worker execution;
    candidate admission also verifies the existing work/birth binding.
    """

    def __init__(self, journal, fence, action_id, *, bounds=None, deadline=None):
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        self.journal, self.fence, self.action_id = journal, fence, action_id
        sealed = load_execution_plan(journal.directory, action_id, purpose='confirmed_results',
                                     bounds=bounds, deadline=deadline)
        self.graph, self.physical, self.facts = sealed['graph'], sealed['physical'], sealed['facts']
        self.bounds = self.physical.bounds
        self.run = journal.recovery_identity()
        self.nodes = {node.occurrence_id: node for node in self.graph.nodes}
        self.stages = {occurrence: stage for stage in self.physical.stages for occurrence in stage.occurrences}
        self.edges = {edge.edge_id: edge for edge in self.graph.edges}
        self.exchanges = {edge.edge_id: edge for edge in self.physical.exchanges}
        self.plan = _protocol_document(run_id=self.run['run_id'], action_id=action_id,
            physical=self.physical, facts=self.facts, maximum=self.bounds.max_control_bytes)
        self.maximum = min(self.run['limits']['max_artifacts'], 16384)
        self.metadata_limit = min(self.bounds.max_state_bytes, self.run['limits']['max_control_bytes'])

    def reserve_storage(self):
        """Reserve original P using this view's authenticated immutable plan."""
        from .checkpoint_plans import _reservation, _reserve
        return _reserve(self.journal, self.fence, self.action_id,
            _reservation(self.journal, self.action_id, self.physical, self.facts))

    def ensure_storage_capacity(self):
        """Check live ownership/free bytes without reloading the same graph."""
        from .checkpoint_plans import _reservation, _ensure
        return _ensure(self.journal, self.fence, self.action_id,
            _reservation(self.journal, self.action_id, self.physical, self.facts))

    def _check(self, db, *, unfinished=True):
        from .checkpoint_plans import _check
        if unfinished:
            _check(db, self.action_id, self.facts)
        else:
            row = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                             (self.action_id + '-dataflow-sealed',)).fetchone()
            if row is None or json.loads(row[0]) != self.facts:
                _fail('confirmed units changed their original sealed facts')
        row = db.execute('SELECT document FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                         (self.action_id,)).fetchone()
        if row != (self.plan,):
            _fail('action has not adopted this original protocol')

    def activate(self):
        """Bind one original action to the local protocol before any capture."""
        from .checkpoint_plans import _check
        with self.journal.execution_guard(self.fence) as db:
            migrate(db)
            _check(db, self.action_id, self.facts)
            prior = db.execute('SELECT document FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                               (self.action_id,)).fetchone()
            if prior is not None:
                if prior != (self.plan,):
                    _fail('immutable checkpoint protocol changed')
                return
            if (db.execute('SELECT 1 FROM runtime_commits WHERE action_id=? LIMIT 1', (self.action_id,)).fetchone()
                    or db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_cut_key IS NOT NULL '
                        "AND json_extract(document,'$.action_id')=? LIMIT 1", (self.action_id,)).fetchone()):
                _fail('old checkpoint history cannot be silently migrated', 'INCOMPATIBLE_HISTORY')
            db.execute('INSERT INTO runtime_operator_checkpoint_plans(action_id,document) VALUES (?,?)',
                       (self.action_id, self.plan))

    def _charge(self, db, *, size=0, units=0, segments=0):
        row = db.execute('SELECT metadata_bytes,unit_count,segment_count FROM runtime_operator_checkpoint_plans '
                         'WHERE action_id=?', (self.action_id,)).fetchone()
        totals = (row[0] + size, row[1] + units, row[2] + segments)
        if any(value < 0 for value in totals):
            _fail('metadata accounting regressed', 'CORRUPT_ARTIFACT')
        if totals[0] > self.metadata_limit or max(totals[1:]) > self.maximum:
            _fail('local recovery metadata exceeds its admitted budget', 'BUDGET_EXCEEDED')
        db.execute('UPDATE runtime_operator_checkpoint_plans SET metadata_bytes=?,unit_count=?,segment_count=? '
                   'WHERE action_id=?', (*totals, self.action_id))

    def _unit_work(self, unit, work):
        if (unit['run_id'], unit['action_id'], unit['plan_revision']) != (
                self.run['run_id'], self.action_id, self.physical.plan_revision):
            _fail('unit belongs to another original plan')
        stage = self.stages.get(unit['occurrence_id'])
        if (type(work) is not PartitionWork or stage is None or work.stage_id != stage.stage_id
                or work.partition_id != unit['partition_id'] or work.partition_id not in stage.partitions):
            _fail('unit is outside its original work and stage')
        if work.chunk is not None:
            from demiflow.execution.contracts.chunk_work import validate_chunk_work
            validate_chunk_work(work, action_id=self.action_id, plan_revision=self.physical.plan_revision,
                stages=self.physical.stages, splits=self.physical.splits,
                policies=self.physical.chunk_policies, bounds=self.bounds)
        else:
            expected_splits = tuple(split.split_id for source in stage.occurrences
                for index, split in enumerate(s for s in self.physical.splits if s.source_id == source)
                if stage.partitions[index % len(stage.partitions)] == work.partition_id)
            if work.source_split_ids != expected_splits:
                _fail('unit work changed its original source split assignment')
        node = self.nodes[unit['occurrence_id']]
        if unit['scope_kind'] == 'source':
            if (node.kind != 'source' or unit['scope_id'] not in work.source_split_ids
                    or unit['scope_id'] not in {split.split_id for split in self.physical.splits
                                               if split.source_id == node.occurrence_id}):
                _fail('source unit is outside its original split')
        elif node.kind == 'source':
            _fail('source checkpoint lost its original split identity')
        elif unit['scope_kind'] == 'chunk':
            chunk = work.chunk
            if (chunk is None or unit['scope_id'] != work.work_id
                    or chunk.domain_id not in self.physical.chunk_policies
                    or unit['occurrence_id'] not in self.physical.chunk_policies[chunk.domain_id].occurrences):
                _fail('chunk unit lost its original sealed domain')
        elif work.chunk is not None or unit['scope_id'] != work.partition_id:
            _fail('partition state cannot borrow a chunk or another partition')
        if work.chunk is None and work.work_id != compute_whole_work_id(self.action_id,
                self.physical.plan_revision, work.stage_id, work.partition_id):
            _fail('work has another original identity')
        return stage.stage_id

    def _origin(self, db, candidate, stage_id, *, require_business=True):
        unit, origin = candidate['unit'], candidate['origin']
        attempt = db.execute('SELECT attempt FROM runtime_owner').fetchone()[0]
        if origin['fence'] != self.fence or origin['attempt'] != attempt:
            _fail('candidate belongs to a fenced attempt')
        row = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                         (origin['allocation_id'],)).fetchone()
        binding = {} if row is None else json.loads(row[0])
        expected = dict(action_id=self.action_id, fence=self.fence, boot_id=origin['boot_id'],
            work_id=origin['work_id'], assignment_epoch=origin['assignment_epoch'],
            partition_id=unit['partition_id'])
        if require_business:
            expected['business_enabled'] = True
        if (any(binding.get(key) != value for key, value in expected.items())
                or binding.get('kernel_scope_authority', {}).get('stage_id') != stage_id):
            _fail('candidate lost its original Worker work authorization')

    def declare(self, unit, *, origin, work):
        """Record one original logical unit before dispatch, without a snapshot.

        This is sealed initial membership, not version zero or a confirmed
        empty image. A consumer may save first; confirmation still requires
        its producer's actual durable output coverage. Repeated dispatch keeps
        the same head and issued counter, including after a Worker change.
        """
        unit = decode_operator_unit(unit, bounds=self.bounds)
        origin = decode_operator_origin(origin, bounds=self.bounds)
        unit_id = operator_unit_id(unit, bounds=self.bounds)
        stage_id = self._unit_work(unit, work)
        if origin['work_id'] != work.work_id:
            _fail('unit declaration names another original work')
        raw = document(thaw_json(unit)).decode()
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            self._origin(db, dict(unit=unit, origin=origin), stage_id)
            row = _row(db, unit_id)
            if row is not None:
                if row['unit'] != raw or row['stage_id'] != stage_id:
                    _fail('declared unit changed its original identity')
                return unit_id
            size = _size(raw, stage_id)
            self._charge(db, size=size, units=1)
            db.execute('INSERT INTO runtime_operator_checkpoints '
                '(unit_id,action_id,unit,stage_id,issued_version,status,metadata_bytes) '
                "VALUES (?,?,?,?,0,'idle',?)", (unit_id, self.action_id, raw, stage_id, size))
        return unit_id

    def register(self, candidate, *, work):
        """Admit one immutable save; retries cannot replace another in-flight save."""
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        unit_id = operator_unit_id(candidate['unit'], bounds=self.bounds)
        candidate_id = operator_candidate_id(candidate, bounds=self.bounds)
        stage_id = self._unit_work(candidate['unit'], work)
        if candidate['origin']['work_id'] != work.work_id:
            _fail('candidate names another work')
        raw, unit_raw = document(thaw_json(candidate)).decode(), document(thaw_json(candidate['unit'])).decode()
        with self.journal.execution_guard(self.fence) as db:
            self._check(db); self._origin(db, candidate, stage_id)
            row = _row(db, unit_id)
            if row is not None and row['candidate_id'] == candidate_id:
                if row['candidate'] != raw:
                    _fail('candidate identity collided')
                return candidate_id
            if row is not None and row['head'] is not None and document(json.loads(row['head'])['candidate']).decode() == raw:
                return candidate_id
            head = 0 if row is None else row['head_version']
            issued = 0 if row is None else row['issued_version']
            if candidate['expected_version'] != head or candidate['version'] <= issued:
                _fail('candidate did not name the current predecessor')
            if row is not None and row['status'] != 'idle':
                _fail('another candidate still owns this unit', 'CAPACITY_PENDING')
            if (row is not None and row['head'] is not None and json.loads(row['head'])['completion'] is not None
                    and not self._shared_members(candidate['unit'])):
                _fail('completed unit is immutable')
            added = _size(raw) + (0 if row is not None else _size(unit_raw, stage_id))
            self._charge(db, size=added, units=int(row is None))
            if row is None:
                db.execute('INSERT INTO runtime_operator_checkpoints '
                    '(unit_id,action_id,unit,stage_id,issued_version,candidate_id,candidate,status,metadata_bytes) '
                    "VALUES (?,?,?,?,?,?,?,'capturing',?)", (unit_id, self.action_id, unit_raw, stage_id,
                    candidate['version'], candidate_id, raw, added))
            else:
                db.execute("UPDATE runtime_operator_checkpoints SET issued_version=?,candidate_id=?,candidate=?,"
                    "status='capturing',metadata_bytes=metadata_bytes+? WHERE unit_id=?",
                    (candidate['version'], candidate_id, raw, added, unit_id))
        return candidate_id

    def require_current_candidate(self, candidate):
        """Authenticate stopped-use facts without saving or confirming a head.

        Source grant rotation may precede disk I/O, but must name the original
        registered candidate and live work. No bytes or reading credit return.
        """
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        unit_id = operator_unit_id(candidate['unit'], bounds=self.bounds)
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            row = _row(db, unit_id)
            if (row is None or row['candidate_id'] != operator_candidate_id(candidate, bounds=self.bounds)
                    or row['candidate'] != document(thaw_json(candidate)).decode()
                    or row['status'] not in ('capturing', 'saved')):
                _fail('stopped source use has no current registered candidate')
            self._origin(db, candidate, row['stage_id'])

    def _materials(self, db, candidate_id, manifest, reference, closures):
        from .artifact_closures import complete
        roots = {document(asdict(reference)).decode()}
        roots.update(document(thaw_json(part['material'])).decode()
                     for output in manifest['outputs'] for part in output['segments'])
        if type(closures) is not dict or set(closures) != roots:
            _fail('save must retain exactly its manifest and new output segment roots')
        document(closures, self.bounds.max_control_bytes)
        for root, operation in closures.items():
            row = db.execute('SELECT owner,root_document,closure_role,status FROM runtime_artifact_closures '
                             'WHERE operation_id=?', (operation,)).fetchone()
            if row != (candidate_id, root, 'material', 'complete') or not complete(db, operation):
                _fail('saved material has no complete original owner')

    def saved(self, manifest, *, reference, closures, confirm=False, retirement_deadline=None):
        """Record a physically finished save whose material is already retained.

        13 authenticates the bytes and positions before calling. This transaction
        binds that exact content digest and checks every original complete pin.
        Dependency waiting starts after physical I/O, leaving the saver free.
        With ``confirm=True``, reuse this transaction to attempt confirmation
        and return its boolean result; otherwise only record the save. An
        explicit retirement deadline also finishes this same confirmed
        candidate in that commit; physical closure cleanup follows commit.
        """
        if retirement_deadline is not None:
            if not confirm:
                _fail('save retirement requires confirmation', 'INVALID_CONTRACT')
            self._check_retirement_page(retirement_deadline, 4)
        if type(confirm) is not bool:
            _fail('save confirmation mode must be explicit', 'INVALID_CONTRACT')
        manifest = decode_operator_manifest(manifest, bounds=self.bounds)
        import hashlib
        # The same private immutable tree has just passed the full format and
        # byte limits. Canonical encoding still checks admission and the exact
        # stored digest; another decode would only copy/validate it again.
        from ..contracts.local_boundary import _Budget
        encoded = _Budget(self.bounds).raw(thaw_json(manifest))
        if (type(reference) is not ArtifactRef or reference.media_type != operator_manifest_media(manifest)
                or reference.size_bytes != len(encoded) or reference.digest != hashlib.sha256(encoded).hexdigest()):
            _fail('saved bytes differ from their immutable manifest')
        raw = encoded.decode()
        del encoded
        candidate = manifest['candidate']
        candidate_id = operator_candidate_id(candidate, bounds=self.bounds)
        unit_id = operator_unit_id(candidate['unit'], bounds=self.bounds)
        ref_raw, closure_raw = document(asdict(reference)).decode(), document(closures).decode()
        maintenance = None
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            row = _row(db, unit_id)
            validated = None
            confirmed = None
            if (retirement_deadline is not None and row is not None
                    and row['candidate_id'] != candidate_id
                    and row['head'] == raw and row['head_ref'] == ref_raw):
                # A lost reply may follow the combined confirmation/finish.
                # Its exact current head is the original durable receipt.
                self._origin(db, candidate, row['stage_id'], require_business=False)
            elif row is None or row['candidate_id'] != candidate_id:
                _fail('save has no original candidate')
            elif row['status'] in ('saved', 'confirmed'):
                if (row['saved'], row['saved_ref'], row['closures']) != (raw, ref_raw, closure_raw):
                    _fail('saved retry changed original material')
            else:
                self._origin(db, candidate, row['stage_id'], require_business=False)
                if db.execute('SELECT 1 FROM runtime_dataflow_staging s WHERE operator_candidate_id=? '
                    'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
                    'WHERE d.reservation_id=s.reservation_id) LIMIT 1', (candidate_id,)).fetchone():
                    _fail('save still has unsettled original physical staging', 'CAPACITY_PENDING')
                validate_operator_transition(None if row['head'] is None else row['head'].encode(), manifest, bounds=self.bounds,
                    shared_group=bool(self._shared_members(manifest['candidate']['unit'])))
                self._streams(db, manifest)
                self._materials(db, candidate_id, manifest, reference, closures)
                validated = candidate_id, manifest
                if (retirement_deadline is not None
                        and not (self.physical.operator_checkpoint or {}).get('groups')):
                    # These already verified bytes can become the head in this
                    # same commit. Do not write then erase an intermediate saved
                    # BLOB. A dependency gap still persists its ordinary receipt.
                    confirmed = self._confirm(db, candidate_id, validated=validated,
                                              material=(raw, ref_raw, closure_raw))
                if not confirmed:
                    size = _size(raw, ref_raw, closure_raw)
                    self._charge(db, size=size)
                    db.execute("UPDATE runtime_operator_checkpoints SET saved=?,saved_ref=?,closures=?,status='saved',"
                        'metadata_bytes=metadata_bytes+? WHERE unit_id=?', (raw, ref_raw, closure_raw, size, unit_id))
            if confirm and confirmed is None:
                confirmed = self._confirm(db, candidate_id, validated=validated)
            if confirmed and retirement_deadline is not None:
                maintenance = self._finish_in_transaction(db, candidate_id, retirement_deadline=retirement_deadline)
        if maintenance is not None:
            self._finish_committed(maintenance, retirement_deadline=retirement_deadline)
        return confirmed

    def saved_receipt(self, candidate, *, reference):
        """Authenticate a save before any fallible material read or new pin.

        Return True only for this exact already saved/current confirmed
        reference. A retired version is rejected before its old roots can be
        recreated; no historical per-version receipt is required.
        """
        candidate = decode_operator_candidate(candidate, bounds=self.bounds)
        candidate_id = operator_candidate_id(candidate, bounds=self.bounds)
        unit_id = operator_unit_id(candidate['unit'], bounds=self.bounds)
        if type(reference) is not ArtifactRef or reference.media_type not in MANIFEST_MEDIA_TYPES:
            _fail('save receipt requires its original typed manifest')
        raw = document(thaw_json(candidate)).decode()
        ref = document(asdict(reference)).decode()
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            row = _row(db, unit_id)
            if row is None:
                _fail('save has no current original unit')
            self._origin(db, candidate, row['stage_id'], require_business=False)
            if row['candidate_id'] == candidate_id:
                if row['candidate'] != raw:
                    _fail('save changed its original registered candidate')
                if row['saved_ref'] is None and row['status'] == 'capturing':
                    return False
                if row['saved_ref'] == ref and row['status'] in ('saved', 'confirmed'):
                    return True
                _fail('saved retry changed original material')
            if (row['head'] is not None and row['head_ref'] == ref
                    and document(json.loads(row['head'])['candidate']).decode() == raw):
                return True
            _fail('save belongs to a retired or unknown original candidate')

    def _streams(self, db, manifest):
        unit = manifest['candidate']['unit']
        for direction in ('inputs', 'outputs'):
            for item in manifest[direction]:
                stream = item['stream']
                edge = self.edges.get(stream['edge_id'])
                if edge is None:
                    _fail('progress refers to an unsealed logical edge')
                if direction == 'outputs':
                    producer = unit
                else:
                    row = _row(db, stream['producer_unit_id'])
                    if row is None:
                        _fail('input producer was never registered')
                    producer = json.loads(row['unit'])
                    if (edge.consumer != unit['occurrence_id'] or edge.input_port != item['input_port']
                            or stream['target_partition'] != unit['partition_id']):
                        _fail('input is attached to another sealed consumer')
                target_stage = self.stages[edge.consumer]
                exchange = self.exchanges.get(edge.edge_id)
                if (edge.producer != producer['occurrence_id'] or edge.output_port != stream['output_port']
                        or producer['action_id'] != self.action_id
                        or stream['target_partition'] not in target_stage.partitions
                        or stream['route_epoch'] != (0 if exchange is None else exchange.route_epoch)):
                    _fail('progress differs from the original edge and route')
                if (exchange is None and stream['target_partition'] != producer['partition_id']
                        or exchange is not None and (producer['partition_id'] not in exchange.producer_partitions
                            or stream['target_partition'] not in exchange.consumer_partitions)):
                    _fail('progress crosses an unsealed partition route')
                if (exchange is not None and exchange.routing == 'forward'
                        and (len(exchange.producer_partitions) != len(exchange.consumer_partitions)
                            or exchange.consumer_partitions[exchange.producer_partitions.index(producer['partition_id'])]
                                != stream['target_partition'])):
                    _fail('progress changed its original forward partition pair')

    def confirm(self, candidate_id, *, retirement_deadline=None):
        """Atomically confirm one original state boundary or report waiting.

        True also acknowledges an identical retry. False leaves all material
        held while a shared member is saving or a direct upstream range waits.
        An explicit retirement deadline includes the same candidate's finish
        and bounded output retirement page in this original transaction.
        """
        if retirement_deadline is not None:
            self._check_retirement_page(retirement_deadline, 4)
        maintenance = None
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            confirmed = self._confirm(db, candidate_id)
            if confirmed and retirement_deadline is not None:
                maintenance = self._finish_in_transaction(db, candidate_id, retirement_deadline=retirement_deadline)
        if maintenance is not None:
            self._finish_committed(maintenance, retirement_deadline=retirement_deadline)
        return confirmed

    def _confirm(self, db, candidate_id, *, validated=None, material=None):
        if db.execute('SELECT recovery_owner FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                      (self.action_id,)).fetchone()[0] is not None:
            _fail('recovery selection still holds the original heads', 'CAPACITY_PENDING')
        if not (self.physical.operator_checkpoint or {}).get('groups'):
            return self._confirm_one(db, candidate_id, validated=validated, material=material)
        if material is not None:
            _fail('Shared confirmation requires its durable member receipts')
        found = db.execute('SELECT unit_id FROM runtime_operator_checkpoints WHERE candidate_id=? '
            'AND action_id=?', (candidate_id, self.action_id)).fetchone()
        row = None if found is None else _row(db, found[0])
        if row is None or row['status'] == 'confirmed':
            return self._confirm_one(db, candidate_id, validated=validated)
        candidate = decode_operator_candidate(row['candidate'].encode(), bounds=self.bounds)
        members = self._shared_members(candidate['unit'])
        if not members:
            return self._confirm_one(db, candidate_id, validated=validated)
        # All registrations and saves bind the same original version and
        # work epoch. No partial member can publish a shared owner image.
        ids = []
        for occurrence in members:
            unit = {**thaw_json(candidate['unit']), 'occurrence_id': occurrence}
            member = _row(db, operator_unit_id(unit, bounds=self.bounds))
            if member is None or member['status'] != 'saved':
                return False
            other = decode_operator_candidate(member['candidate'].encode(), bounds=self.bounds)
            if any(other[key] != candidate[key] for key in ('version', 'expected_version', 'origin')):
                _fail('shared owner candidates disagree on their atomic boundary')
            ids.append(member['candidate_id'])
        # Topological members see preceding outputs in this transaction.
        # If an external dependency waits, roll back every tentative head,
        # segment and accounting change before returning to the driver.
        db.execute('SAVEPOINT operator_shared_confirm')
        try:
            for member_id in ids:
                if not self._confirm_one(db, member_id, validated=validated):
                    db.execute('ROLLBACK TO operator_shared_confirm')
                    return False
            return True
        finally:
            db.execute('RELEASE operator_shared_confirm')

    def _shared_members(self, unit):
        spec = self.physical.operator_checkpoint or {}
        return next((group for group in spec.get('groups', ()) if unit['occurrence_id'] in group), ())

    def _confirm_one(self, db, candidate_id, *, validated=None, material=None):
        found = db.execute('SELECT unit_id FROM runtime_operator_checkpoints WHERE candidate_id=? '
                           'AND action_id=?', (candidate_id, self.action_id)).fetchone()
        if found is None:
            if db.execute('SELECT 1 FROM runtime_operator_checkpoints WHERE head_candidate_id=? AND action_id=?',
                          (candidate_id, self.action_id)).fetchone():
                return True
            _fail('confirmation has no original candidate')
        unit_id = found[0]; row = _row(db, unit_id)
        if row['status'] == 'confirmed':
            return True
        current = validated is not None and validated[0] == candidate_id
        if material is not None:
            if not current or row['status'] != 'capturing' or row['saved'] is not None:
                _fail('Direct confirmation lacks its original verified save')
            row.update(saved=material[0], saved_ref=material[1], closures=material[2])
        elif row['status'] != 'saved':
            _fail('candidate has not physically finished saving')
        manifest = validated[1] if current else decode_operator_manifest(row['saved'].encode(), bounds=self.bounds)
        candidate = manifest['candidate']
        if candidate['origin']['fence'] != self.fence or candidate['expected_version'] != row['head_version']:
            _fail('confirmation lost its original fence or predecessor')
        for item in manifest['inputs']:
            stream_id = operator_stream_id(item['stream'])
            upstream = db.execute('SELECT document FROM runtime_operator_outputs WHERE stream_id=? '
                'AND action_id=?', (stream_id, self.action_id)).fetchone()
            coverage = () if upstream is None else json.loads(upstream[0])['coverage']
            if not operator_ranges_contain(coverage, item['represented'], bounds=self.bounds):
                return False
        # Readiness and custody share this transaction. Unchanged dependency
        # gaps need no repeated material traversal; success still verifies it.
        if not current:
            self._materials(db, candidate_id, manifest, ArtifactRef(**json.loads(row['saved_ref'])), json.loads(row['closures']))
        added, count = 0, 0
        for item in manifest['outputs']:
            stream_id = operator_stream_id(item['stream'])
            old = db.execute('SELECT metadata_bytes,document FROM runtime_operator_outputs WHERE stream_id=?',
                             (stream_id,)).fetchone()
            output = document(dict(stream=thaw_json(item['stream']), coverage=thaw_json(item['coverage']),
                retired=[] if old is None else json.loads(old[1])['retired'])).decode()
            added += _size(output) - (0 if old is None else old[0])
            db.execute('INSERT INTO runtime_operator_outputs VALUES (?,?,?,?,?) '
                'ON CONFLICT(stream_id) DO UPDATE SET document=excluded.document,metadata_bytes=excluded.metadata_bytes',
                (stream_id, self.action_id, unit_id, output, _size(output)))
            for part in item['segments']:
                raw = document(thaw_json(part)).decode()
                if db.execute('SELECT 1 FROM runtime_operator_segments WHERE stream_id=? AND segment_id=?',
                              (stream_id, part['segment_id'])).fetchone():
                    _fail('new output segment was already confirmed')
                operation = json.loads(row['closures'])[document(thaw_json(part['material'])).decode()]
                db.execute('INSERT INTO runtime_operator_segments VALUES (?,?,?,?,?,?)',
                    (stream_id, part['segment_id'], self.action_id, raw, operation, _size(raw)))
                db.executemany('INSERT INTO runtime_operator_segment_ranges VALUES (?,?,?,?)',
                    ((stream_id, start, end, part['segment_id']) for start, end in part['coverage']))
                added += _size(raw); count += 1
            if any(spec.mode == 'durable_incremental' and spec.edge_id == item['stream']['edge_id']
                   for spec in self.physical.exchanges):
                from .operator_transport import retire_covered
                retire_covered(db, action_id=self.action_id, stream_id=stream_id, coverage=item['coverage'])
        change = _size(row['saved'], row['saved_ref']) - _size(row['head'], row['head_ref'])
        self._charge(db, size=added + change, segments=count)
        operation = json.loads(row['closures'])[row['saved_ref']]
        db.execute("UPDATE runtime_operator_checkpoints SET head_version=?,head=?,head_ref=?,"
            "retired_head_closure=head_closure,head_closure=?,head_candidate_id=?,"
            "status='confirmed',metadata_bytes=metadata_bytes+? WHERE unit_id=?",
            (candidate['version'], row['saved'], row['saved_ref'], operation, candidate_id, change, unit_id))
        return True

    def finish(self, candidate_id, *, retirement_deadline=None):
        """Atomically retire the old head owner and this completed save receipt.

        The new head and output index already hold their exact closures. Old
        membership cleanup follows the same durable release queue after this
        commit; a lost reply retries that drain without reopening the writer.
        No physical deletion or resource refund happens in this transaction.
        The live control path can retire its original bounded output page in
        the same transaction, then drain both sets of ended closures once.
        """
        if retirement_deadline is not None:
            self._check_retirement_page(retirement_deadline, 4)
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            maintenance = self._finish_in_transaction(db, candidate_id, retirement_deadline=retirement_deadline)
        self._finish_committed(maintenance, retirement_deadline=retirement_deadline)

    def _finish_in_transaction(self, db, candidate_id, *, retirement_deadline):
        """Transfer adopted-head custody in this transaction; do no I/O."""
        drain = True  # A retry may follow the commit but precede physical drain.
        retirement_cursor = None
        found = db.execute('SELECT unit_id FROM runtime_operator_checkpoints WHERE candidate_id=? '
                           'AND action_id=?', (candidate_id, self.action_id)).fetchone()
        if found is not None:
            row = _row(db, found[0])
            if row['status'] != 'confirmed':
                _fail('candidate material has not been adopted')
            operation = row['retired_head_closure']
            drain = self._release_terminal_roots(db, row, candidate_id) or operation is not None
            if operation is not None:
                retired = db.execute('SELECT root_document,owner FROM runtime_artifact_closures '
                                     'WHERE operation_id=?', (operation,)).fetchone()
                if retired is None:
                    _fail('retired head lost its original closure', 'CORRUPT_ARTIFACT')
                self.journal._release_artifact_closure(db, ArtifactRef(**json.loads(retired[0])),
                    owner=retired[1], operation_id=identity(['operator-head-release-v1', operation]))
            from .operator_storage import retire_writer
            retire_writer(db, action_id=self.action_id, candidate_id=candidate_id)
            removed = _size(row['candidate'], row['saved'], row['saved_ref'], row['closures'])
            self._charge(db, size=-removed)
            db.execute("UPDATE runtime_operator_checkpoints SET candidate_id=NULL,candidate=NULL,saved=NULL,"
                "saved_ref=NULL,closures=NULL,retired_head_closure=NULL,status='idle',metadata_bytes=metadata_bytes-? WHERE unit_id=?",
                (removed, found[0]))
        if retirement_deadline is not None:
            _, retirement_cursor = self._retire_output_page(db, deadline=retirement_deadline, limit=4)
        if drain or retirement_deadline is not None:
            from .artifact_closures import _retire_metadata_prefix
            _retire_metadata_prefix(self.journal, db, deadline=retirement_deadline)
        return drain, retirement_cursor

    def _release_terminal_roots(self, db, row, candidate_id):
        """Transfer bounded temporary subtree custody to the adopted head."""
        if self.nodes[json.loads(row['unit'])['occurrence_id']].kind != 'terminal':
            return False
        from ..contracts.operator_checkpoint import TERMINAL_PROOF_ROOTS
        from ..contracts.record_codec import admit_workspace, raw_workspace
        released = False
        for _ in range(TERMINAL_PROOF_ROOTS + 1):
            root = db.execute('SELECT operation_id,root_document FROM runtime_artifact_closures '
                "WHERE owner=? AND operation_id<>? AND status!='released' ORDER BY operation_id LIMIT 1",
                (candidate_id, row['head_closure'])).fetchone()
            if root is None:
                return released
            operation, raw = root
            if (_ == TERMINAL_PROOF_ROOTS
                    or operation != identity(['operator-terminal-root-v1', candidate_id, raw])):
                _fail('terminal candidate has unexpected temporary closure custody', 'CORRUPT_ARTIFACT')
            admit_workspace(4096 + 3 * raw_workspace(raw.encode(), typed=False), self.bounds)
            self.journal._release_artifact_closure(db, ArtifactRef(**json.loads(raw)), owner=candidate_id,
                operation_id=identity(['operator-terminal-root-release-v1', operation]))
            released = True

    def _finish_committed(self, maintenance, *, retirement_deadline):
        """Publish the scan cursor and drain only after the original commit."""
        drain, retirement_cursor = maintenance
        if retirement_cursor is not None:
            self._retirement_cursor = retirement_cursor
        if drain or retirement_deadline is not None:
            from .artifact_closures import drain as drain_closures
            drain_closures(self.journal, fence=self.fence, deadline=retirement_deadline)

    def confirmed_source_finished(self, unit, *, origin, work):
        """Observe confirmed EOF or demand withdrawal before new read grants.

        13 must already have verified and pinned the work restore carrier.
        This scalar observation reads no business material, refunds no old
        grant and cannot convert a directed demand stop into source EOF.
        """
        unit = decode_operator_unit(unit, bounds=self.bounds)
        origin = decode_operator_origin(origin, bounds=self.bounds)
        stage = self._unit_work(unit, work)
        if unit['scope_kind'] != 'source' or origin['work_id'] != work.work_id:
            _fail('source completion observation changed its original work')
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            self._origin(db, dict(unit=unit, origin=origin), stage)
            row = db.execute("SELECT json_type(head,'$.completion')='object' AND "
                "(json_extract(head,'$.source_cursor.end_of_input')=1 OR "
                "json_extract(head,'$.completion.reason')='demand_satisfied') FROM runtime_operator_checkpoints "
                'WHERE action_id=? AND unit_id=?',
                (self.action_id, operator_unit_id(unit, bounds=self.bounds))).fetchone()
        return row is not None and row[0] == 1

    def head(self, unit_id, *, workspace=None):
        """Read one confirmed description; restoration must first pin its roots."""
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            row = _row(db, unit_id)
            if row is None or row['head'] is None:
                return None
            if json.loads(row['unit'])['action_id'] != self.action_id:
                _fail('head belongs to another original action')
            if workspace is not None:
                from ..contracts.record_codec import raw_workspace
                workspace.admit(6 * raw_workspace(row['head'].encode(), typed=False))
            return decode_operator_manifest(row['head'].encode(), bounds=self.bounds)

    def require_quiet_work_heads(self, work, *, origin, heads):
        """Verify a quiet work's exact independently confirmed head identities.

        03/13 must authenticate its current original idle activity first. This
        read checks live work authority, complete declared membership, absence
        of active candidates and retained head custody. It creates no version,
        releases no physical owner and does not call an operator snapshot.
        """
        from .artifact_closures import complete as complete_closure
        from ..contracts.operator_park import decode_operator_quiet_heads
        from ..contracts.operator_restore import work_units
        origin = decode_operator_origin(origin, bounds=self.bounds)
        heads = decode_operator_quiet_heads(heads, bounds=self.bounds)
        units = work_units(self.physical, work, run_id=self.run['run_id'],
                          action_id=self.action_id, bounds=self.bounds)
        if origin['work_id'] != work.work_id or set(heads) != set(units):
            _fail('quiet work changed its original complete unit set')
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            for unit_id, unit in units.items():
                stage_id = self._unit_work(unit, work)
                self._origin(db, dict(unit=unit, origin=origin), stage_id, require_business=False)
                row = db.execute('SELECT candidate_id,head_candidate_id,head_version,head_closure,status '
                    'FROM runtime_operator_checkpoints WHERE action_id=? AND unit_id=?',
                    (self.action_id, unit_id)).fetchone()
                if (row is None or row[0] is not None or row[1] != heads[unit_id] or row[4] != 'idle'
                        or (row[1] is None) != (row[2] == 0)
                        or row[1] is not None and not complete_closure(db, row[3])):
                    _fail('quiet work lacks its exact settled and retained local heads')
        return heads

    def publication_input_ready(self, stream, *, start=None, end=None, finished=False):
        """Read one confirmed write dependency without loading a state image.

        13 supplies the authenticated original stream and contiguous delivery
        range. Only confirmed output coverage permits a batch to reach its
        writer; an empty finish additionally needs the producer's final head.
        This bounded scalar query creates no receipt, hold or acknowledgement.
        """
        stream_id = operator_stream_id(stream)
        if (type(finished) is not bool or (start is None) != (end is None)
                or start is None and not finished
                or start is not None and (type(start) is not int or type(end) is not int
                    or not 0 <= start < end < 2**63)):
            _fail('publication requires its exact input range', 'INVALID_CONTRACT')
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            if finished and not db.execute('SELECT 1 FROM runtime_operator_checkpoints '
                    'WHERE action_id=? AND unit_id=? AND head IS NOT NULL '
                    "AND json_type(head,'$.completion')='object'",
                    (self.action_id, stream['producer_unit_id'])).fetchone():
                return False
            if start is None:
                return True
            return db.execute('SELECT 1 FROM runtime_operator_outputs o,json_each(o.document,\'$.coverage\') r '
                'WHERE o.action_id=? AND o.stream_id=? AND o.unit_id=? '
                "AND json_extract(r.value,'$[0]')<=? AND json_extract(r.value,'$[1]')>=? LIMIT 1",
                (self.action_id, stream_id, stream['producer_unit_id'], start, end)).fetchone() is not None

    def require_parked_output(self, receipt, *, stream, coverage):
        """Require saved original output, including positively retired ranges.

        The caller already authenticated a quiet original work. This read
        checks its exact current head and the same output index used by cold
        replay/GC. A retired range already has durable consumer completion or
        withdrawal; its redundant transport copy needs no replay material.
        This read neither marks consumption nor releases transport custody.
        """
        from ..contracts.operator_park import decode_operator_work_park
        checked = decode_operator_work_park(receipt.value, bounds=self.bounds)
        value = checked.value
        unit_id = stream['producer_unit_id']
        if (checked.receipt_id != receipt.receipt_id or value['action_id'] != self.action_id
                or value['run_id'] != self.run['run_id'] or value['origin']['fence'] != self.fence
                or value['plan_id'] != self.physical.plan_id
                or value['heads'].get(unit_id) is None):
            _fail('output custody differs from its original quiet work receipt')
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            head = db.execute('SELECT head_candidate_id,candidate_id,status FROM runtime_operator_checkpoints '
                'WHERE action_id=? AND unit_id=?', (self.action_id, unit_id)).fetchone()
            row = db.execute('SELECT document FROM runtime_operator_outputs WHERE action_id=? AND stream_id=? '
                'AND unit_id=?', (self.action_id, operator_stream_id(stream), unit_id)).fetchone()
            if head != (value['heads'][unit_id], None, 'idle') or row is None:
                _fail('output custody lost its original settled producer head')
            output = json.loads(row[0])
            if (output['stream'] != thaw_json(stream)
                    or not operator_ranges_contain(output['coverage'], coverage, bounds=self.bounds)):
                _fail('output custody lacks its exact retained original range')

    def final_heads(self, *, read_only=False, bounds=None, workspace=None, occurrences=None):
        """Read independently confirmed final units, or report unfinished work.

        Membership comes from the sealed whole plan. This query requests no
        capture and does not make independently chosen versions simultaneous.
        Chunk membership requires its original domain frontier adapter.
        """
        from ..contracts.operator_checkpoint import UNIT_SCHEMA
        from dataclasses import fields
        bounds = self.bounds if bounds is None else bounds
        if type(bounds) is not type(self.bounds) or any(
                getattr(bounds, field.name) > getattr(self.bounds, field.name) for field in fields(self.bounds)):
            _fail('final head reads exceed original sealed bounds')
        if self.physical.chunk_policies:
            _fail('chunk completion requires its original frontier adapter', 'UNSUPPORTED_CAPABILITY')
        selected = None if occurrences is None else frozenset(occurrences)
        inventory = {occ for stage in self.physical.stages for occ in stage.occurrences}
        if selected is not None and (read_only or not selected or not selected <= inventory):
            _fail('partial final heads require original active row membership')
        expected, requested = set(), set()
        for stage in self.physical.stages:
            for occurrence in stage.occurrences:
                node = self.nodes[occurrence]
                splits = [split for split in self.physical.splits if split.source_id == occurrence]
                scopes = ((stage.partitions[index % len(stage.partitions)], 'source', split.split_id)
                          for index, split in enumerate(splits)) if node.kind == 'source' else (
                          (partition, 'partition', partition) for partition in stage.partitions)
                for partition, kind, scope in scopes:
                    unit_id = operator_unit_id(dict(schema=UNIT_SCHEMA, run_id=self.run['run_id'],
                        action_id=self.action_id, plan_revision=self.physical.plan_revision,
                        occurrence_id=occurrence, partition_id=partition, scope_kind=kind, scope_id=scope),
                        bounds=self.bounds)
                    expected.add(unit_id)
                    if selected is None or occurrence in selected:
                        requested.add(unit_id)
        connection = self.journal._connection if read_only else lambda: self.journal._execution_read(self.fence)
        with connection() as db:
            self._check(db, unfinished=not read_only)
            if read_only and not db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans '
                    'WHERE action_id=? AND publication_ready=1', (self.action_id,)).fetchone():
                return None
            ids = {row[0] for row in db.execute('SELECT unit_id FROM runtime_operator_checkpoints WHERE action_id=?',
                                                (self.action_id,))}
            if not ids <= expected:
                _fail('completed units exceed original sealed membership')
            if not requested <= ids:
                return None
            heads, remaining = [], min(self.metadata_limit, bounds.max_control_bytes, bounds.max_state_bytes)
            for unit_id in sorted(requested):
                row = _row(db, unit_id)
                if row['status'] != 'idle' or row['head'] is None:
                    return None
                remaining -= _size(row['head'])
                if remaining < 0:
                    _fail('final unit descriptions exceed original control budget', 'BUDGET_EXCEEDED')
                if workspace is not None:
                    from ..contracts.record_codec import metadata_bytes, raw_workspace
                    workspace.admit(metadata_bytes(heads) + 6 * raw_workspace(row['head'].encode(), typed=False))
                value = decode_operator_manifest(row['head'].encode(), bounds=bounds)
                if value['completion'] is None:
                    return None
                heads.append(value)
            return tuple(heads)

    def release_plan_for_publication(self, *, workspace=None):
        """Return only unused original P after every unit is durably final.

        Final heads cannot accept a new candidate. Actual durable bytes remain
        charged and rooted; target publication uses the original free capacity.
        """
        from .checkpoint_plans import release
        if self.final_heads(workspace=workspace) is None:
            _fail('publication requires independently final original units', 'CAPACITY_PENDING')
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            if db.execute('SELECT 1 FROM runtime_operator_checkpoints WHERE action_id=? AND candidate_id IS NOT NULL',
                          (self.action_id,)).fetchone():
                _fail('physical save still owns its original plan', 'CAPACITY_PENDING')
            db.execute('UPDATE runtime_operator_checkpoint_plans SET publication_ready=1 WHERE action_id=?',
                       (self.action_id,))
            release(self.journal, db, self.action_id)

    def retire_exited_candidates(self, *, deadline):
        """Abandon only unfinished candidates whose original physical owner exited.

        Confirmed heads and their output segments survive. Original staging
        must have settled; partial closure registration is released through
        its existing paged retirement, never changed into a save receipt.
        The caller first drains the same Driver service's physical operations.
        """
        import time
        from ..hosts.run_state import RunResourceState
        resources = RunResourceState(self.journal)
        while True:
            if time.monotonic() >= deadline:
                _fail('candidate retirement exceeded its original deadline', 'DEADLINE_EXCEEDED')
            with self.journal.execution_guard(self.fence) as db:
                found = db.execute('SELECT unit_id FROM runtime_operator_checkpoints WHERE action_id=? '
                    'AND candidate_id IS NOT NULL ORDER BY unit_id LIMIT 1', (self.action_id,)).fetchone()
                if found is None:
                    return True
                row = _row(db, found[0])
                candidate_id = row['candidate_id']
                candidate = decode_operator_candidate(row['candidate'].encode(), bounds=self.bounds)
                origin = candidate['origin']
                if not resources.confirmed_work_exit(run_id=self.run['run_id'], fence=origin['fence'],
                        allocation_id=origin['allocation_id'], boot_id=origin['boot_id'],
                        registered_boot=origin['boot_id'], _db=db):
                    _fail('candidate still lacks its original physical exit', 'CAPACITY_PENDING')
                if db.execute('SELECT 1 FROM runtime_dataflow_staging s WHERE operator_candidate_id=? '
                        'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
                        'WHERE d.reservation_id=s.reservation_id) LIMIT 1', (candidate_id,)).fetchone():
                    _fail('exited candidate still owns unsettled staging', 'CAPACITY_PENDING')
            if row['status'] == 'confirmed':
                self.finish(candidate_id)
                continue
            while True:
                if time.monotonic() >= deadline:
                    _fail('candidate closure retirement exceeded its deadline', 'DEADLINE_EXCEEDED')
                with self.journal.execution_guard(self.fence) as db:
                    closure = db.execute('SELECT operation_id,root_document,release_operation_id '
                        "FROM runtime_artifact_closures WHERE owner=? AND status!='released' ORDER BY operation_id LIMIT 1",
                        (candidate_id,)).fetchone()
                    if closure is None:
                        break
                    operation = closure[2] or identity(['operator-abandon-root-v1', candidate_id, closure[0]])
                    db.execute("UPDATE runtime_artifact_closures SET status='releasing',release_operation_id=? "
                               'WHERE operation_id=?', (operation, closure[0]))
                self.journal.release_artifact_closure(self.fence, ArtifactRef(**json.loads(closure[1])),
                    owner=candidate_id, operation_id=operation)
            with self.journal.execution_guard(self.fence) as db:
                current = _row(db, found[0])
                if current['candidate_id'] != candidate_id or current['status'] != row['status']:
                    _fail('exited candidate changed during original retirement')
                from .operator_storage import retire_writer
                retire_writer(db, action_id=self.action_id, candidate_id=candidate_id)
                removed = _size(row['candidate'], row['saved'], row['saved_ref'], row['closures'])
                self._charge(db, size=-removed)
                db.execute("UPDATE runtime_operator_checkpoints SET candidate_id=NULL,candidate=NULL,saved=NULL,"
                    "saved_ref=NULL,closures=NULL,status='idle',metadata_bytes=metadata_bytes-? WHERE unit_id=?",
                    (removed, found[0]))

    def retire_transport_material(self, reference, *, delivery_id, origin, released=None):
        """Retire exact original staging after 11 authenticates both body exits.

        ``origin`` is the original allocation, boot, work and assignment epoch;
        ``released`` is 11's authenticated original delivery. Reusable frames
        stay held until producer checkpoint coverage takes over; delivery
        receipt alone is never confirmed consumption.
        Physical GC still checks every root, active writer and actual reader.
        """
        from .operator_transport import retire
        return retire(self, reference, delivery_id=delivery_id, origin=origin, released=released)

    def retire_exited_transports(self, *, deadline):
        """Retire failed delivery writers only after original 07 physical exit."""
        from .operator_transport import retire_exited
        return retire_exited(self, deadline=deadline)

    def retire_output(self, stream_id, segment_id):
        """Retire a partition stream's segment after its consumer saved all input.

        This consumes exact represented ranges from the original confirmed
        consumer. Unknown/chunk routing remains held until its scope-specific
        consumer is proven. Recovery selection serializes only this retirement,
        not ordinary business computation or independent physical saves.
        """
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            return self._retire_output(db, stream_id, segment_id)

    def _retire_output(self, db, stream_id, segment_id):
        from demiflow.execution.contracts.operator_checkpoint import merge_operator_ranges, UNIT_SCHEMA
        if db.execute('SELECT recovery_owner FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                      (self.action_id,)).fetchone()[0] is not None:
            return False
        segment = db.execute('SELECT document,closure_id,metadata_bytes FROM runtime_operator_segments '
            'WHERE stream_id=? AND segment_id=? AND action_id=?', (stream_id, segment_id, self.action_id)).fetchone()
        if segment is None:
            return False  # Absence alone is never a retirement receipt.
        row = db.execute('SELECT document,metadata_bytes,unit_id FROM runtime_operator_outputs WHERE stream_id=? '
                         'AND action_id=?', (stream_id, self.action_id)).fetchone()
        if row is None:
            _fail('live segment lost its original stream', 'CORRUPT_ARTIFACT')
        output, selected = json.loads(row[0]), json.loads(segment[0])
        stream = output['stream']
        edge = self.edges[stream['edge_id']]
        # Chunk consumers use their original work coordinates. They cannot
        # be replaced by a fabricated partition head or a row-count maximum.
        if any(edge.consumer in policy.occurrences for policy in self.physical.chunk_policies.values()):
            return False
        consumer = dict(schema=UNIT_SCHEMA, run_id=self.run['run_id'], action_id=self.action_id,
            plan_revision=self.physical.plan_revision, occurrence_id=edge.consumer,
            partition_id=stream['target_partition'], scope_kind='partition', scope_id=stream['target_partition'])
        consumed = _row(db, operator_unit_id(consumer, bounds=self.bounds))
        if consumed is None or consumed['head'] is None:
            return False
        head = decode_operator_manifest(consumed['head'].encode(), bounds=self.bounds)
        progress = next((item for item in head['inputs'] if operator_stream_id(item['stream']) == stream_id
                         and item['input_port'] == edge.input_port), None)
        withdrawn = head['completion'] is not None and head['completion']['reason'] == 'demand_satisfied'
        if not withdrawn and (progress is None or not operator_ranges_contain(
                progress['represented'], selected['coverage'], bounds=self.bounds)):
            return False
        output['retired'] = thaw_json(merge_operator_ranges(output['retired'] + selected['coverage'], bounds=self.bounds))
        raw = document(output).decode()
        added = _size(raw) - row[1] - segment[2]
        db.execute('UPDATE runtime_operator_outputs SET document=?,metadata_bytes=? WHERE stream_id=?',
                   (raw, _size(raw), stream_id))
        db.execute('DELETE FROM runtime_operator_segments WHERE stream_id=? AND segment_id=?', (stream_id, segment_id))
        db.execute('DELETE FROM runtime_operator_segment_ranges WHERE stream_id=? AND segment_id=?',
                   (stream_id, segment_id))
        operation = segment[1]
        if not db.execute('SELECT 1 FROM runtime_operator_segments WHERE closure_id=? LIMIT 1', (operation,)).fetchone():
            owner = db.execute('SELECT root_document,owner,status FROM runtime_artifact_closures WHERE operation_id=?',
                               (operation,)).fetchone()
            if owner is None or owner[2] != 'complete':
                _fail('output segment lost its original custody', 'CORRUPT_ARTIFACT')
            db.execute('INSERT INTO runtime_operator_retirements VALUES (?,?,?,?)',
                       (operation, self.action_id, owner[0], owner[1]))
            added += _size(owner[0], owner[1], operation)
        self._charge(db, size=added, segments=-1)
        return True

    def retire_consumed_outputs(self, *, deadline, limit=4, restart=False):
        """Visit one finite fair page using only confirmed consumer membership.

        The small cursor schedules inspections; it grants no retirement or
        free space. A blocked early stream cannot starve later consumers.
        Return whether this traversal reached the end of the current index.
        Final cleanup starts a complete traversal instead of inheriting a
        live fair cursor which may already have passed previously held rows.
        """
        if type(restart) is not bool:
            _fail('retirement restart must be explicit', 'INVALID_CONTRACT')
        self._check_retirement_page(deadline, limit)
        # One bounded page shares the same fence, consumer heads and commit.
        # Advance the local scan cursor only after the transaction succeeds.
        with self.journal.execution_guard(self.fence) as db:
            # Completed actions still need physical cleanup. The original
            # seal, fence and confirmed consumer coverage remain mandatory;
            # retirement grants no new computation or checkpoint authority.
            self._check(db, unfinished=False)
            complete, cursor = self._retire_output_page(db, deadline=deadline, limit=limit, restart=restart)
        self._retirement_cursor = cursor
        from .artifact_closures import drain
        drain(self.journal, fence=self.fence, deadline=deadline)
        return complete

    @staticmethod
    def _check_retirement_page(deadline, limit):
        import math
        import time
        if (type(limit) is not int or not 1 <= limit <= 64
                or type(deadline) not in (int, float) or not math.isfinite(deadline)):
            _fail('consumed-output page exceeds its original window', 'INVALID_CONTRACT')
        if time.monotonic() >= deadline:
            _fail('consumed-output page exceeded its deadline', 'DEADLINE_EXCEEDED')

    def _retire_output_page(self, db, *, deadline, limit, restart=False):
        """Use the caller's original fence and commit; publish no scan cursor."""
        import time
        after = ('', '') if restart else getattr(self, '_retirement_cursor', ('', ''))
        rows = db.execute('SELECT stream_id,segment_id FROM runtime_operator_segments '
            'WHERE action_id=? AND (stream_id,segment_id)>(?,?) '
            'ORDER BY stream_id,segment_id LIMIT ?', (self.action_id, *after, limit)).fetchall()
        for row in rows:
            if time.monotonic() >= deadline:
                _fail('consumed-output page exceeded its deadline', 'DEADLINE_EXCEEDED')
            self._retire_output(db, *row)
        self._drain_retirements(db, limit=limit)
        complete = len(rows) < limit
        return complete, ('', '') if complete else rows[-1]

    def compact_retired_metadata(self, *, deadline, limit=32):
        """Prune a finite original page after positive custody and physical exit."""
        from .operator_compaction import compact
        return compact(self, deadline=deadline, limit=limit)

    def drain_retirements(self, *, limit=16):
        """Transfer one finite page to the existing closure release queue."""
        if type(limit) is not int or not 1 <= limit <= 64:
            _fail('retirement page exceeds its bounded window', 'INVALID_CONTRACT')
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            self._drain_retirements(db, limit=limit)
        from .artifact_closures import drain
        drain(self.journal, fence=self.fence)

    def _drain_retirements(self, db, *, limit):
        for _ in range(limit):
            row = db.execute('SELECT operation_id,root_document,owner FROM runtime_operator_retirements '
                'WHERE action_id=? ORDER BY operation_id LIMIT 1', (self.action_id,)).fetchone()
            if row is None:
                break
            operation, raw, owner = row
            self.journal._release_artifact_closure(db, ArtifactRef(**json.loads(raw)), owner=owner,
                operation_id=identity(['operator-output-release-v1', operation]))
            db.execute('DELETE FROM runtime_operator_retirements WHERE operation_id=? AND action_id=?',
                       (operation, self.action_id))
            self._charge(db, size=-_size(raw, owner, operation))

    def begin_recovery_selection(self, owner):
        """Hold current head/index choices while 13 pins a bounded restore view."""
        from demiflow.execution.contracts.recovery_contract import identifier
        identifier(owner)
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            current, fence = db.execute('SELECT recovery_owner,recovery_fence FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                                       (self.action_id,)).fetchone()
            if fence == self.fence and current not in (None, owner):
                _fail('another restore selection still holds the heads', 'CAPACITY_PENDING')
            db.execute('UPDATE runtime_operator_checkpoint_plans SET recovery_owner=?,recovery_fence=? WHERE action_id=?',
                       (owner, self.fence, self.action_id))

    def end_recovery_selection(self, owner):
        """Release only the selecting owner's hold after its roots are pinned."""
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            current = db.execute('SELECT recovery_owner,recovery_fence FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                                 (self.action_id,)).fetchone()
            if current == (None, None):
                return
            if current != (owner, self.fence):
                _fail('restore selection belongs to another owner')
            from .operator_storage import retire_restore_writer
            retire_restore_writer(db, action_id=self.action_id, owner=owner)
            db.execute('UPDATE runtime_operator_checkpoint_plans SET recovery_owner=NULL,recovery_fence=NULL WHERE action_id=?',
                       (self.action_id,))

    def _selection(self, db, owner):
        self._check(db)
        current = db.execute('SELECT recovery_owner,recovery_fence FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                             (self.action_id,)).fetchone()
        if current != (owner, self.fence):
            _fail('read lost its original protected recovery selection')

    def selected_head(self, unit_id, *, owner):
        """Read a still-protected head reference and its original unit identity."""
        with self.journal._execution_read(self.fence) as db:
            self._selection(db, owner)
            row = _row(db, unit_id)
            if row is None:
                return None
            if json.loads(row['unit'])['action_id'] != self.action_id:
                _fail('selected head belongs to another original action')
            return dict(unit=json.loads(row['unit']), version=row['head_version'], issued_version=row['issued_version'],
                reference=None if row['head_ref'] is None else json.loads(row['head_ref']))

    def selected_stream(self, stream_id, *, owner):
        """Read confirmed and positively retired ranges under the same hold."""
        with self.journal._execution_read(self.fence) as db:
            self._selection(db, owner)
            row = db.execute('SELECT document FROM runtime_operator_outputs WHERE stream_id=? AND action_id=?',
                             (stream_id, self.action_id)).fetchone()
            return None if row is None else json.loads(row[0])

    def selected_segment(self, stream_id, *, after='', owner):
        """Page one original active segment without materializing all history."""
        with self.journal._execution_read(self.fence) as db:
            self._selection(db, owner)
            row = db.execute('SELECT segment_id,document FROM runtime_operator_segments WHERE stream_id=? '
                'AND action_id=? AND segment_id>? ORDER BY segment_id LIMIT 1',
                (stream_id, self.action_id, after)).fetchone()
            return None if row is None else (row[0], json.loads(row[1]))

    def selected_interval(self, stream_id, *, after=-1, owner):
        """Read one ordered interval through the original descriptor index.

        Segment hashes are unrelated to output order; a segment can also have
        interleaved ranges. Index each range, without sorting all history into
        Driver memory or treating a row sequence as a route ordinal.
        """
        with self.journal._execution_read(self.fence) as db:
            self._selection(db, owner)
            row = db.execute('SELECT r.start,r.end,s.document FROM runtime_operator_segment_ranges r '
                'JOIN runtime_operator_segments s ON s.stream_id=r.stream_id AND s.segment_id=r.segment_id '
                'WHERE r.stream_id=? AND r.start>? AND s.action_id=? ORDER BY r.start LIMIT 1',
                (stream_id, after, self.action_id)).fetchone()
            return None if row is None else ((row[0], row[1]), json.loads(row[2]))

    def release_selection_pin(self, reference, *, owner, operation_id):
        """Settle only this selection's exact complete or previously released pin."""
        expected = identity(['operator-recovery-pin-v1', self.fence, owner, document(asdict(reference)).decode()])
        if operation_id != expected:
            _fail('recovery pin operation changed its original owner or root')
        release = identity(['operator-recovery-release-v1', operation_id])
        with self.journal.execution_guard(self.fence) as db:
            self._selection(db, owner)
            row = db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
            if row == ('registering',):
                # 13's synchronous retain returned and its selection is still
                # exclusively held. Retire partial membership through the same
                # paged owner ledger; this cannot create a complete pin.
                db.execute("UPDATE runtime_artifact_closures SET status='releasing',release_operation_id=? "
                           'WHERE operation_id=?', (release, operation_id))
                row = ('releasing',)
        if row is None:
            return
        if row not in (('complete',), ('released',), ('releasing',)):
            _fail('recovery material registration still requires settlement', 'UNKNOWN_EFFECT')
        self.journal.release_artifact_closure(self.fence, reference, owner=owner,
            operation_id=release)

    def retire_previous_selection(self, *, deadline):
        """Retire a fenced-out Driver's selection after original run isolation."""
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            owner, old_fence = db.execute('SELECT recovery_owner,recovery_fence '
                'FROM runtime_operator_checkpoint_plans WHERE action_id=?', (self.action_id,)).fetchone()
        if owner is None or old_fence == self.fence:
            return
        self._retire_restore_owner(owner, deadline=deadline)
        with self.journal.execution_guard(self.fence) as db:
            self._check(db)
            from .operator_storage import retire_restore_writer
            retire_restore_writer(db, action_id=self.action_id, owner=owner)
            db.execute('UPDATE runtime_operator_checkpoint_plans SET recovery_owner=NULL,recovery_fence=NULL '
                'WHERE action_id=? AND recovery_owner=? AND recovery_fence=?', (self.action_id, owner, old_fence))

    def restore_carriers(self, *, deadline):
        """Page typed dispatch roots; only 13 can authenticate their saved bytes."""
        import time
        after = ''
        while True:
            if time.monotonic() >= deadline:
                _fail('restore carrier page exceeded its deadline', 'DEADLINE_EXCEEDED')
            with self.journal._execution_read(self.fence) as db:
                self._check(db)
                row = db.execute('SELECT operation_id,owner,CASE WHEN length(CAST(root_document AS BLOB))<=? '
                    'THEN root_document END FROM runtime_artifact_closures '
                    "WHERE operation_id>? AND status!='released' AND "
                    "json_extract(root_document,'$.media_type') IN ('application/vnd.demiflow.operator_work_restore.v1',"
                    "'application/vnd.demiflow.operator_work_restore.v2','application/vnd.demiflow.operator_work_restore.v3',"
                    "'application/vnd.demiflow.operator_work_restore.v4') "
                    'ORDER BY operation_id LIMIT 1', (min(8192, self.bounds.max_control_bytes), after)).fetchone()
            if row is None:
                return
            after = row[0]
            if row[2] is None:
                _fail('restore carrier root exceeds its original reference bound', 'CORRUPT_ARTIFACT')
            yield row[1], ArtifactRef(**json.loads(row[2]))

    def retire_previous_restore(self, value, *, reference, owner, deadline):
        """Release only an authenticated prior attempt's original dispatch owner."""
        from ..contracts.operator_restore import decode_operator_restore, MEDIA_TYPES, SCHEMAS, operator_restore_owner
        value = decode_operator_restore(value, bounds=self.bounds)
        if (value['run_id'] != self.run['run_id'] or value['action_id'] != self.action_id
                or value['plan_id'] != self.physical.plan_id or value['plan_revision'] != self.physical.plan_revision
                or reference.media_type != MEDIA_TYPES[SCHEMAS.index(value['schema'])]
                or reference.digest != identity(thaw_json(value))
                or owner != operator_restore_owner(value)):
            _fail('prior dispatch root changed its original identity')
        with self.journal._execution_read(self.fence) as db:
            self._check(db)
            attempt, current = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
            if value['fence'] == current or value['attempt'] >= attempt:
                _fail('current dispatch is not an abandoned original owner')
        self._retire_restore_owner(owner, deadline=deadline)

    def _retire_restore_owner(self, owner, *, deadline):
        import time
        while True:
            if time.monotonic() >= deadline:
                _fail('original restore owner retirement expired', 'DEADLINE_EXCEEDED')
            with self.journal.execution_guard(self.fence) as db:
                self._check(db)
                row = db.execute('SELECT operation_id,CASE WHEN length(CAST(root_document AS BLOB))<=? '
                    'THEN root_document END,release_operation_id '
                    "FROM runtime_artifact_closures WHERE owner=? AND status!='released' ORDER BY operation_id LIMIT 1",
                    (min(8192, self.bounds.max_control_bytes), owner)).fetchone()
                if row is None:
                    return
                if row[1] is None:
                    _fail('original restore root exceeds its reference bound', 'CORRUPT_ARTIFACT')
                operation = row[2] or identity(['operator-abandoned-restore-v1', owner, row[0]])
                db.execute("UPDATE runtime_artifact_closures SET status='releasing',release_operation_id=? "
                           'WHERE operation_id=?', (operation, row[0]))
            self.journal.release_artifact_closure(self.fence, ArtifactRef(**json.loads(row[1])),
                                                 owner=owner, operation_id=operation)


def roots(journal, *, max_document_bytes):
    """Page local heads and live segments for the existing typed GC traversal."""
    from .operator_storage import material_roots
    yield from material_roots(journal, max_document_bytes=max_document_bytes)
    for table, keys, column in (
        ('runtime_operator_checkpoints', ('unit_id',), 'head_ref'),
        ('runtime_operator_segments', ('stream_id', 'segment_id'), 'document'),
    ):
        after = tuple('' for _ in keys)
        while True:
            with journal._connection() as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone():
                    break
                selector = '(' + ','.join(keys) + ')' if len(keys) > 1 else keys[0]
                values = '(' + ','.join('?' for _ in keys) + ')' if len(keys) > 1 else '?'
                row = db.execute('SELECT ' + ','.join(keys) + ',length(CAST(' + column + ' AS BLOB)),'
                    'CASE WHEN length(CAST(' + column + ' AS BLOB))<=? THEN ' + column + ' END FROM ' + table +
                    ' WHERE ' + selector + '>' + values + ' AND ' + column + ' IS NOT NULL ORDER BY ' +
                    ','.join(keys) + ' LIMIT 1', (max_document_bytes, *after)).fetchone()
            if row is None:
                break
            after = row[:len(keys)]
            if row[-1] is None or row[-2] > max_document_bytes:
                _fail('local GC root exceeds its original metadata budget', 'CORRUPT_ARTIFACT')
            value = json.loads(row[-1])
            yield dict(role='material', reference=value if column == 'head_ref' else value['material'])


def confirmed_closure_authority(journal, action_id, *, fence, bounds, deadline):
    """Authenticate the seal within the caller's remaining recovery workspace.

    Return only the small original marker and protocol document. The decoded
    graph and physical plan leave scope before any material closure is read.
    The caller must retain and account for this projection while paging.
    """
    from ..seal.sealed_plans import load_execution_plan
    from ..contracts.control_memory import owned_control_memory
    from ..contracts.record_codec import admit_workspace
    with journal._execution_read(fence) as db:
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoint_plans'").fetchone()
        if not exists or not db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                                       (action_id,)).fetchone():
            return None
    sealed = load_execution_plan(journal.directory, action_id, bounds=bounds, deadline=deadline,
                                purpose='confirmed_results')
    facts, physical = sealed['facts'], sealed['physical']
    held = owned_control_memory(sealed, maximum=bounds.max_resident_bytes, unique=True)
    admit_workspace(4096 + 4 * owned_control_memory(facts, maximum=bounds.max_resident_bytes),
                    bounds, retained=held)
    authority = dict(seal=document(facts, bounds.max_control_bytes).decode(),
        plan=_protocol_document(run_id=facts['run_id'], action_id=action_id,
            physical=physical, facts=facts, maximum=bounds.max_control_bytes))
    with journal._execution_read(fence) as db:
        _check_closure_authority(db, action_id, authority)
    return authority


def _check_closure_authority(db, action_id, authority):
    if (not db.execute('SELECT 1 FROM runtime_sources WHERE action_id=? AND document=?',
            (action_id + '-dataflow-sealed', authority['seal'])).fetchone()
            or not db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans WHERE action_id=? AND document=?',
                              (action_id, authority['plan'])).fetchone()):
        _fail('confirmed custody changed its authenticated original seal or protocol')


def confirmed_closures(journal, action_id, *, fence, bounds, deadline, authority):
    """Page only actual confirmed head/output custody for the source gate.

    Candidate saves, selection pins and arbitrary artifact owners do not
    qualify. The original sealed protocol and each exact complete closure are
    authenticated before its small identity is exposed to 13. The authority is
    the caller-accounted projection from confirmed_closure_authority.
    """
    import time
    after = ''
    while True:
        if time.monotonic() >= deadline:
            _fail('confirmed custody page exceeded its deadline', 'DEADLINE_EXCEEDED')
        with journal._execution_read(fence) as db:
            _check_closure_authority(db, action_id, authority)
            row = db.execute(
                'SELECT c.operation_id,c.owner,CASE WHEN length(CAST(c.root_document AS BLOB))<=? '
                'THEN c.root_document END,c.status,c.closure_state '
                'FROM runtime_artifact_closures c WHERE c.operation_id>? AND c.operation_id IN ('
                'SELECT head_closure FROM runtime_operator_checkpoints WHERE action_id=? AND head IS NOT NULL '
                'UNION SELECT closure_id FROM runtime_operator_segments WHERE action_id=?) '
                'ORDER BY c.operation_id LIMIT 1', (min(bounds.max_control_bytes, 8192), after, action_id, action_id)).fetchone()
            if row is None:
                return
            from .artifact_closures import complete
            if row[3:] != ('complete', 'live') or not complete(db, row[0]):
                _fail('confirmed unit lost its actual original material closure', 'CORRUPT_ARTIFACT')
            if row[2] is None:
                _fail('confirmed closure root exceeds its original reference bound', 'CORRUPT_ARTIFACT')
        after = row[0]
        yield dict(operation_id=row[0], owner=row[1], reference=json.loads(row[2]))
