"""Typed closure proofs and dependency holds in the original run journal.

Owner receipts and immutable closure descriptors have separate lifetimes. A
released owner can leave a descriptor held by another closure; its own expanded
members move to a descriptor hold, without copying the referenced subtrees.
"""
from contextlib import nullcontext
from dataclasses import asdict
import json
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactReply, Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identifier, identity

SCHEMA = 'typed-artifact-closure-v1'
MAXIMUM = 16384
PAGE = 64


def migrate(db):
    existing = {r[1] for r in db.execute('PRAGMA table_info(runtime_artifact_closures)')}
    for name, kind in (
            ('closure_schema', 'TEXT'), ('closure_role', 'TEXT'), ('closure_revision', 'INTEGER'),
            ('closure_version', 'TEXT'), ('closure_depth', 'INTEGER'), ('closure_state', 'TEXT'),
            ('expanded_count', 'INTEGER'), ('dependency_count', 'INTEGER'), ('closure_plan', 'TEXT'),
            ('retirement', 'TEXT')):
        if name not in existing:
            db.execute('ALTER TABLE runtime_artifact_closures ADD COLUMN ' + name + ' ' + kind)
    db.execute('CREATE TABLE IF NOT EXISTS runtime_artifact_closure_dependencies ('
        'operation_id TEXT NOT NULL, dependency_id TEXT NOT NULL, dependency_revision INTEGER NOT NULL, '
        'PRIMARY KEY(operation_id,dependency_id), CHECK(operation_id<>dependency_id))')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_closure_dependents '
        'ON runtime_artifact_closure_dependencies(dependency_id,operation_id)')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_closure_reuse '
        'ON runtime_artifact_closures(store_id,digest,key,closure_role,closure_state)')
    db.execute('CREATE INDEX IF NOT EXISTS artifact_closure_retirement '
        'ON runtime_artifact_closures(status,closure_state)')


def complete(db, operation_id):
    """Check the descriptor, not the number of physically copied historical leaves."""
    if 'closure_schema' not in {r[1] for r in db.execute('PRAGMA table_info(runtime_artifact_closures)')}:
        row = db.execute('SELECT member_count FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
        return row is not None and db.execute('SELECT count(*) FROM runtime_artifact_closure_members '
            'WHERE operation_id=?', (operation_id,)).fetchone() == row
    row = db.execute('SELECT closure_schema,closure_state,expanded_count,dependency_count,member_count '
        'FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None:
        return False
    count = db.execute('SELECT count(*) FROM runtime_artifact_closure_members WHERE operation_id=?',
                       (operation_id,)).fetchone()[0]
    if row[0] is None:
        return count == row[4]
    if row[0] != SCHEMA or row[1] != 'live' or count != row[2]:
        return False
    dependencies = db.execute('SELECT count(*),COALESCE(sum(CASE WHEN c.closure_schema=? '
        "AND c.closure_state='live' AND c.closure_revision=d.dependency_revision THEN 0 ELSE 1 END),0) "
        'FROM runtime_artifact_closure_dependencies d LEFT JOIN runtime_artifact_closures c '
        'ON c.operation_id=d.dependency_id WHERE d.operation_id=?', (SCHEMA, operation_id)).fetchone()
    return dependencies == (row[3], 0)


def contains(db, operation_id, *, store_id, digest, key):
    """Bounded indexed reachability for an original domain takeover proof."""
    if not complete(db, operation_id):
        raise DataflowError('CORRUPT_ARTIFACT', 'Takeover closure lost its complete proof')
    rows = db.execute('WITH RECURSIVE reached(id) AS (SELECT ? UNION '
        'SELECT d.dependency_id FROM runtime_artifact_closure_dependencies d JOIN reached r ON d.operation_id=r.id '
        'LIMIT ?) SELECT id FROM reached', (operation_id, MAXIMUM + 1)).fetchall()
    if len(rows) > MAXIMUM:
        raise DataflowError('BUDGET_EXCEEDED', 'Closure dependency reachability exceeds the original bound')
    return any(db.execute('SELECT 1 FROM runtime_artifact_closure_members WHERE operation_id=? '
        'AND store_id=? AND digest=? AND key=?', (op, store_id, digest, key)).fetchone() for (op,) in rows)


def _proof_row(db, operation_id):
    return db.execute('SELECT operation_id,closure_revision,root_document,closure_role,closure_schema,'
        'member_count,members_digest,closure_depth,closure_version FROM runtime_artifact_closures '
        "WHERE operation_id=? AND closure_state='live'", (operation_id,)).fetchone()


def _proof(row):
    names = ('closure_id', 'revision', 'root', 'role', 'closure_schema', 'member_count',
             'members_digest', 'max_depth', 'object_version')
    return dict(zip(names, (*row[:2], ArtifactRef(**json.loads(row[2])), *row[3:])))


def reuse(journal, ref, role):
    raw = document(asdict(ref)).decode()
    with journal._connection() as db:
        # The oldest surviving proof avoids adding a chain for an unchanged root.
        row = db.execute('SELECT operation_id FROM runtime_artifact_closures '
            "WHERE store_id=? AND digest=? AND key=? AND closure_role=? AND closure_state='live' "
            'AND closure_schema=? AND root_document=? AND closure_version IS NOT NULL '
            'ORDER BY rowid LIMIT 1', (ref.store_id, ref.digest, ref.key, role, SCHEMA, raw)).fetchone()
        if row is None:
            return None
        if not complete(db, row[0]):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original closure lost its complete dependency proof')
        journal._require_artifact_not_reclaiming(db, ref.store_id, ref.digest)
        return _proof(_proof_row(db, row[0]))


def check_dependency(journal, db, proof):
    row = _proof_row(db, proof['closure_id'])
    if row is None or _proof(row) != dict(proof) or not complete(db, row[0]):
        raise DataflowError('FENCED', 'Original closure dependency changed before registration')
    ref = proof['root']
    journal._require_artifact_not_reclaiming(db, ref.store_id, ref.digest)


def associate(journal, db, ref, *, owner, operation_id, allocation_scope_id, pending_commit_id):
    """Bind the original complete candidate hold to its original pending intent."""
    fact = db.execute('SELECT action_id,status FROM runtime_commits WHERE commit_id=?',
                      (pending_commit_id,)).fetchone()
    if fact is None or fact[1] != 'pending':
        raise DataflowError('FENCED', 'Candidate association requires the original pending intent')
    expected = identity(['pending-cut-hold-v1', fact[0], owner, pending_commit_id,
                         allocation_scope_id, asdict(ref)])
    if operation_id != expected:
        raise DataflowError('FENCED', 'Candidate association changed its original scope or identity')
    row = db.execute('SELECT operation_id,root_document,worker_origin,status,allocation_scope_id,'
        'pending_commit_id,pending_operation_id,recovery_role FROM runtime_artifact_closures '
        'WHERE store_id=? AND digest=? AND key=? AND owner=?',
        (ref.store_id, ref.digest, ref.key, owner)).fetchone()
    if (row is None or row[1:5] != (document(asdict(ref)).decode(), None, 'complete', allocation_scope_id)
            or row[5] not in (None, pending_commit_id) or row[6] not in (None, operation_id)
            or row[7] is not None or not complete(db, row[0])):
        raise DataflowError('FENCED', 'Candidate association lacks its original complete driver hold')
    db.execute('UPDATE runtime_artifact_closures SET pending_commit_id=?,pending_operation_id=? '
               'WHERE operation_id=?', (pending_commit_id, operation_id, row[0]))


def _chunk_context(journal, ref, allocation_scope_id, bounds, *, worker):
    from contextlib import closing
    from demiflow.execution.contracts.dataflow import WORK_CHUNK_MEDIA, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.storage.segments import block_totals
    from .chunk_custody import prepare
    if allocation_scope_id is None and (not worker or ref.media_type not in (WORK_CHUNK_MEDIA, WORK_COMPLETION_MEDIA)):
        return None
    if allocation_scope_id is None and ref.media_type == WORK_CHUNK_MEDIA:
        raise DataflowError('FENCED', 'Worker chunk cannot discard its original allocation scope')
    name = {WORK_CHUNK_MEDIA: 'WorkChunk', WORK_COMPLETION_MEDIA: 'WorkCompletion'}.get(ref.media_type)
    if name is None or ref.size_bytes > min(bounds.max_control_bytes, bounds.max_resident_bytes // 32):
        raise DataflowError('INVALID_CONTRACT', 'Scope root is not a bounded typed chunk descriptor')
    with closing(readonly_run_store(journal.directory, store_id=ref.store_id, bounds=bounds)) as view:
        root = decode_wire(b''.join(view.read(ref, max_bytes=bounds.max_control_bytes)), type_name=name, bounds=bounds)
        chunk = root if name == 'WorkChunk' else root.chunk
        if allocation_scope_id is None:
            if chunk is not None:
                raise DataflowError('FENCED', 'Worker completion cannot discard its original chunk scope')
            return None
        if chunk is None or type(chunk.input_ref) is not ArtifactRef:
            raise DataflowError('INVALID_CONTRACT', 'Durable chunk requires its original indexed input')
        actual = block_totals(view, chunk.input_ref, bounds)
        if chunk.row_count == 0 and chunk.input_ref.size_bytes == 0:
            actual = (0, 0)
        if actual != (chunk.row_count, chunk.encoded_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Chunk statistics differ from actual indexed material')
    return prepare(journal, allocation_scope_id, root, bounds=bounds)


def retain(journal, fence, ref, *, owner, operation_id, allocation_scope_id, bounds,
           pending_commit_id, binding, role):
    from demiflow.execution.storage.gc import _Trace, _TraceBudget, UnprovenGC, hold_artifact_versions
    from .chunk_custody import complete as complete_chunk
    journal._artifact_ref_key(ref)
    identifier(owner)
    identifier(operation_id)
    if type(bounds) is not Bounds or role not in ('material', 'evidence'):
        raise DataflowError('INVALID_CONTRACT', 'Typed closure requires original bounds and an exact role')
    if binding is not None and (role != 'material' or pending_commit_id is not None):
        raise DataflowError('FENCED', 'Worker cannot choose recovery or pending-cut roles')
    reply = ArtifactReply(operation_id, True, 0)
    raw = document(asdict(ref), bounds.max_control_bytes).decode()
    with journal.execution_guard(fence) as db:
        origin = journal._artifact_worker_origin(db, binding)
        if pending_commit_id is not None:
            associate(journal, db, ref, owner=owner, operation_id=operation_id,
                      allocation_scope_id=allocation_scope_id, pending_commit_id=pending_commit_id)
            return reply
        prior = db.execute('SELECT operation_id,root_document,worker_origin,status,allocation_scope_id,'
            'closure_role,closure_plan FROM runtime_artifact_closures WHERE store_id=? AND digest=? AND key=? AND owner=?',
            (ref.store_id, ref.digest, ref.key, owner)).fetchone()
        if prior is not None:
            if (prior[:3] != (operation_id, raw, origin) or prior[4:6] != (allocation_scope_id, role)
                    or prior[3] not in ('registering', 'complete')):
                raise DataflowError('FENCED', 'Artifact closure changed its original owner or operation')
            if prior[3] == 'complete':
                if not complete(db, operation_id):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Completed closure lost its original membership')
                return reply
        if origin is not None and not db.execute('SELECT 1 FROM runtime_dataflow_staging s '
            'JOIN runtime_dataflow_settlements d USING(reservation_id) WHERE s.worker_origin=? '
            'AND d.store_id=? AND d.digest=? AND s.publication=?', (origin, ref.store_id, ref.digest, raw)).fetchone():
            raise DataflowError('FENCED', 'Worker can retain only an original closure it produced')
    limits = journal.recovery_identity()['limits']
    maximum = min(MAXIMUM, limits['max_artifacts'])
    deadline = time.monotonic() + min(bounds.timeout_ms / 1000, limits['timeout_s'])
    context = _chunk_context(journal, ref, allocation_scope_id, bounds, worker=binding is not None)
    trace = _Trace(journal, bounds, deadline=deadline, typed_roots=True)
    try:
        # A registering retry must reuse exactly its original dependency choices.
        original_dependencies = json.loads(prior[6]) if prior is not None else None
        def callback(candidate, requested_role):
            if original_dependencies is not None:
                matching = [p for p in original_dependencies if p['root'] == asdict(candidate) and p['role'] == requested_role]
                if not matching:
                    return None
                proof = dict(matching[0], root=candidate)
                with journal._connection() as db:
                    check_dependency(journal, db, proof)
                return proof
            proof = reuse(journal, candidate, requested_role)
            return proof
        trace.walk(roots=(ref,) if role == 'material' else (),
                   evidence_roots=(ref,) if role == 'evidence' else (), reuse_verified=callback)
        if getattr(trace, 'external_dependencies', ()):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'External closure requires the original provider hold proof')
        entries = sorted({(part.store_id, part.digest, part.key, part.size_bytes) for part in trace.refs.values()})
        proofs = tuple(trace.reused_closures)
        count = len(entries) + sum(p['member_count'] - 1 for p in proofs)
        if not 1 <= count <= maximum or len(proofs) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Logical closure exceeds the original artifact bound')
        proof_document = [[p['closure_id'], p['revision'], p['members_digest']] for p in proofs]
        digest = identity(['typed-closure-members-v1', entries, sorted(proof_document)])
        root_proof = next((p for p in proofs if p['root'] == ref and p['role'] == role), None)
        if root_proof is not None and len(entries) == 1 and len(proofs) == 1:
            digest, count = root_proof['members_digest'], root_proof['member_count']
        version = trace.object_versions.get((ref.store_id, ref.key, ref.media_type))
        if root_proof is not None:
            version = root_proof['object_version']
        root_version = version
        if any(value is None for value in trace.object_versions.values()):
            version = None  # A legacy descendant cannot become a reusable proof.
        plan = document([dict(p, root=asdict(p['root'])) for p in proofs], bounds.max_control_bytes).decode()
        document([entries, proof_document], min(bounds.max_control_bytes, bounds.max_state_bytes))
        with journal.execution_guard(fence) as db:
            journal._artifact_worker_origin(db, binding)
            complete_chunk(journal, db, scope_id=allocation_scope_id, context=context, origin=origin,
                           owner=owner, ref=ref, operation_id=operation_id, seal=False)
            expected = (raw, origin, digest, count, allocation_scope_id, role, version,
                        trace.max_depth, len(entries), len(proofs))
            row = db.execute('SELECT root_document,worker_origin,members_digest,member_count,allocation_scope_id,'
                'closure_role,closure_version,closure_depth,expanded_count,dependency_count '
                'FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
            if row is not None and row != expected:
                raise DataflowError('FENCED', 'Incomplete closure changed its immutable membership proof')
            if row is None:
                if db.execute('SELECT count(*) FROM runtime_artifact_closures').fetchone()[0] >= maximum:
                    raise DataflowError('BUDGET_EXCEEDED', 'Closure receipts exceed the original artifact bound')
                db.execute('INSERT INTO runtime_artifact_closures(operation_id,store_id,digest,key,owner,root_document,'
                    'worker_origin,members_digest,member_count,status,allocation_scope_id,closure_schema,closure_role,'
                    'closure_revision,closure_version,closure_depth,closure_state,expanded_count,dependency_count,closure_plan) '
                    "VALUES (?,?,?,?,?,?,?,?,?,'registering',?,?,?,1,?,?,'registering',?,?,?)",
                    (operation_id, ref.store_id, ref.digest, ref.key, owner, raw, origin, digest, count,
                     allocation_scope_id, SCHEMA, role, version, trace.max_depth, len(entries), len(proofs), plan))
        # Root guards are finite and outside SQL. A dependency hold established
        # here protects its immutable subtree while the remaining pages finish.
        for proof in proofs:
            with hold_artifact_versions(journal, bounds, ((proof['root'], proof['object_version']),), deadline=deadline):
                with journal.execution_guard(fence) as db:
                    journal._artifact_worker_origin(db, binding)
                    _registering(db, operation_id)
                    check_dependency(journal, db, proof)
                    child_order = db.execute('SELECT rowid FROM runtime_artifact_closures WHERE operation_id=?',
                                              (proof['closure_id'],)).fetchone()[0]
                    parent_order = db.execute('SELECT rowid FROM runtime_artifact_closures WHERE operation_id=?',
                                               (operation_id,)).fetchone()[0]
                    if child_order >= parent_order:
                        raise DataflowError('FENCED', 'Closure dependencies must predate their parent')
                    db.execute('INSERT OR IGNORE INTO runtime_artifact_closure_dependencies VALUES (?,?,?)',
                               (operation_id, proof['closure_id'], proof['revision']))
                    _index_bound(db, maximum)
        from demiflow.execution.storage.objects import RunArtifactStore
        page_size = min(PAGE, max(1, (bounds.max_open_files - RunArtifactStore.READ_FILES) // RunArtifactStore.READ_FILES))
        physical = {(value.store_id, value.digest, value.key): value for value in trace.refs.values()}
        for offset in range(0, len(entries), page_size):
            expected_versions = []
            for store, digest, key, _ in entries[offset:offset + page_size]:
                value = physical[store, digest, key]
                observed = trace.object_versions.get((store, key, value.media_type))
                if observed is not None:
                    expected_versions.append((value, observed))
            with hold_artifact_versions(journal, bounds, expected_versions, deadline=deadline):
                with journal.execution_guard(fence) as db:
                    journal._artifact_worker_origin(db, binding)
                    _registering(db, operation_id)
                    for store, digest, key, size in entries[offset:offset + page_size]:
                        journal._require_artifact_not_reclaiming(db, store, digest)
                        if db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                                      (store, digest)).fetchone() != (size,):
                            raise DataflowError('CORRUPT_ARTIFACT', 'Closure member lacks its original physical charge')
                        db.execute('INSERT OR IGNORE INTO runtime_artifact_closure_members VALUES (?,?,?,?,?)',
                                   (operation_id, store, digest, key, owner))
                        journal._closure_owner(db, store, digest, key, owner)
                    _index_bound(db, maximum)
        with hold_artifact_versions(journal, bounds, ((ref, root_version),), deadline=deadline) if root_version is not None else nullcontext():
            with journal.execution_guard(fence) as db:
                journal._artifact_worker_origin(db, binding)
                _registering(db, operation_id)
                for proof in proofs:
                    check_dependency(journal, db, proof)
                journal._require_artifact_not_reclaiming(db, ref.store_id, ref.digest)
                db.execute("UPDATE runtime_artifact_closures SET closure_state='live' WHERE operation_id=?", (operation_id,))
                if not complete(db, operation_id):
                    raise DataflowError('UNKNOWN_EFFECT', 'Artifact closure has not completed its original membership')
                complete_chunk(journal, db, scope_id=allocation_scope_id, context=context, origin=origin,
                               owner=owner, ref=ref, operation_id=operation_id)
                db.execute("UPDATE runtime_artifact_closures SET status='complete' WHERE operation_id=?", (operation_id,))
        return reply
    except _TraceBudget as exc:
        raise DataflowError(exc.code, str(exc)) from exc
    except (UnprovenGC, OSError, ValueError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Cannot verify the original typed closure') from exc


def _registering(db, operation_id):
    row = db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
    if row not in (('registering',), ('complete',)):
        raise DataflowError('FENCED', 'Closure cannot add members after retirement')


def _index_bound(db, maximum):
    for table in ('runtime_artifact_closure_members', 'runtime_artifact_closure_dependencies', 'artifact_owner'):
        if db.execute('SELECT count(*) FROM ' + table).fetchone()[0] > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Closure index exceeds the original artifact bound')


def _drop_member(db, operation_id, member):
    from .chunk_scopes import has_owner
    db.execute('DELETE FROM runtime_artifact_closure_members WHERE operation_id=? '
        'AND digest=? AND store_id=? AND key=? AND owner=?', (operation_id, *member))
    if not has_owner(db, member):
        db.execute('DELETE FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=? '
            'AND direct=0 AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_members '
            'WHERE digest=? AND store_id=? AND key=? AND owner=?)', (*member, *member))


def retire_owner(db, operation_id, release_operation_id, *, retirement=None):
    """Remove the strong owner in the CAS; bounded cleanup retains safe prefixes."""
    row = db.execute('SELECT status,release_operation_id FROM runtime_artifact_closures WHERE operation_id=?',
                     (operation_id,)).fetchone()
    if row is None or row[1] not in (None, release_operation_id):
        raise DataflowError('FENCED', 'Closure retirement changed its original receipt')
    dependent = db.execute('SELECT 1 FROM runtime_artifact_closure_dependencies WHERE dependency_id=? LIMIT 1',
                          (operation_id,)).fetchone()
    db.execute("UPDATE runtime_artifact_closures SET status='released',release_operation_id=?,"
        'closure_state=CASE WHEN ? THEN closure_state ELSE \'retiring\' END,'
        'retirement=COALESCE(retirement,?) WHERE operation_id=?',
        (release_operation_id, bool(dependent), document(retirement).decode() if retirement else None, operation_id))


def retirement_page(journal, db, operation_id):
    """Retire at most 64 local members or edges; never expand a dependency."""
    row = db.execute('SELECT owner,status,closure_state,retirement FROM runtime_artifact_closures '
                     'WHERE operation_id=?', (operation_id,)).fetchone()
    if row is None or row[1] != 'released':
        return
    owner, _, state, retirement = row
    dependent = db.execute('SELECT 1 FROM runtime_artifact_closure_dependencies WHERE dependency_id=? LIMIT 1',
                          (operation_id,)).fetchone()
    if dependent:
        if state != 'live':
            raise DataflowError('CORRUPT_ARTIFACT', 'Referenced closure cannot retire its descriptor')
        hold = identity(['closure-descriptor-owner-v1', operation_id])
        page = db.execute('SELECT digest,store_id,key,owner FROM runtime_artifact_closure_members '
            'WHERE operation_id=? AND owner=? ORDER BY store_id,digest,key LIMIT ?',
            (operation_id, owner, PAGE)).fetchall()
        for member in page:
            digest, store_id, key, _ = member
            journal._closure_owner(db, store_id, digest, key, hold)
            db.execute('UPDATE runtime_artifact_closure_members SET owner=? '
                'WHERE operation_id=? AND digest=? AND store_id=? AND key=?',
                (hold, operation_id, digest, store_id, key))
            from .chunk_scopes import has_owner
            if not has_owner(db, member):
                db.execute('DELETE FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=? '
                    'AND direct=0 AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_members '
                    'WHERE digest=? AND store_id=? AND key=? AND owner=?)', (*member, *member))
        return
    db.execute("UPDATE runtime_artifact_closures SET closure_state='retiring' WHERE operation_id=?", (operation_id,))
    page = db.execute('SELECT digest,store_id,key,owner FROM runtime_artifact_closure_members '
        'WHERE operation_id=? ORDER BY store_id,digest,key LIMIT ?', (operation_id, PAGE)).fetchall()
    if page:
        if retirement is not None:
            from .checkpoint_gc import mark_retired_member_page
            mark_retired_member_page(db, page, **json.loads(retirement))
        for member in page:
            _drop_member(db, operation_id, member)
        return
    dependencies = db.execute('SELECT dependency_id FROM runtime_artifact_closure_dependencies '
        'WHERE operation_id=? ORDER BY dependency_id LIMIT ?', (operation_id, PAGE)).fetchall()
    for (child,) in dependencies:
        db.execute('DELETE FROM runtime_artifact_closure_dependencies WHERE operation_id=? AND dependency_id=?',
                   (operation_id, child))
        if not db.execute('SELECT 1 FROM runtime_artifact_closure_dependencies WHERE dependency_id=? LIMIT 1',
                          (child,)).fetchone():
            db.execute("UPDATE runtime_artifact_closures SET closure_state='retiring',"
                "retirement=COALESCE(retirement,?) WHERE operation_id=? AND status='released'", (retirement, child))
    if not dependencies:
        db.execute("UPDATE runtime_artifact_closures SET closure_state='retired' WHERE operation_id=?", (operation_id,))


def drain(journal, *, fence=None, deadline=None):
    """Consume the durable retirement queue in finite original transactions."""
    deadline = time.monotonic() + 5 if deadline is None else deadline
    for _ in range(MAXIMUM * 3):
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Closure retirement remains safely held')
        with journal.execution_guard(fence) if fence is not None else journal._transaction() as db:
            row = db.execute("SELECT c.operation_id FROM runtime_artifact_closures c WHERE c.status='released' "
                "AND (c.closure_state='retiring' OR (c.closure_state='live' AND EXISTS "
                '(SELECT 1 FROM runtime_artifact_closure_members m WHERE m.operation_id=c.operation_id '
                'AND m.owner=c.owner))) ORDER BY c.operation_id LIMIT 1').fetchone()
            if row is None:
                return
            retirement_page(journal, db, row[0])
    raise DataflowError('BUDGET_EXCEEDED', 'Closure retirement exceeds original bounded membership')
