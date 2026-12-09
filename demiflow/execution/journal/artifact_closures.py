"""Typed closure proofs and dependency holds in the original run journal.

Owner receipts and immutable closure descriptors have separate lifetimes. A
released owner can leave a descriptor held by another closure; its own expanded
members move to a descriptor hold, without copying the referenced subtrees.
"""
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
            ('external_count', 'INTEGER'), ('external_dependencies', 'TEXT'),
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
    # This ordered index also covers the original status/state prefix. Keep
    # one copy through registration, release and metadata retirement. Schema
    # initialization creates it before removing the redundant old prefix.
    db.execute('CREATE INDEX IF NOT EXISTS operator_closed_closure_page '
        'ON runtime_artifact_closures(status,closure_state,operation_id)')
    db.execute('DROP INDEX IF EXISTS artifact_closure_retirement')


def complete(db, operation_id):
    """Check one coherent descriptor and its original bounded membership."""
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_artifact_closures)')}
    if 'closure_schema' not in columns:
        row = db.execute('SELECT member_count,(SELECT count(*) FROM runtime_artifact_closure_members '
            'WHERE operation_id=c.operation_id) FROM runtime_artifact_closures c WHERE operation_id=?',
            (operation_id,)).fetchone()
        return row is not None and row[0] == row[1]
    external = ("COALESCE(c.external_count,0), CASE WHEN c.external_dependencies IS NULL THEN 0 "
        "WHEN json_valid(c.external_dependencies) AND json_type(c.external_dependencies)='array' "
        "THEN json_array_length(c.external_dependencies) END" if 'external_count' in columns else '0,0')
    # Read all counts in one SQLite snapshot. Repeated proofs of immutable
    # roots must still check current custody, without a separate round trip
    # for each field or a cache that could outlive the transaction.
    row = db.execute('SELECT c.closure_schema,c.closure_state,c.expanded_count,c.dependency_count,c.member_count,'
        '(SELECT count(*) FROM runtime_artifact_closure_members m WHERE m.operation_id=c.operation_id),'
        + external + ',(SELECT count(*) FROM runtime_artifact_closure_dependencies d WHERE d.operation_id=c.operation_id),'
        '(SELECT count(*) FROM runtime_artifact_closure_dependencies d LEFT JOIN runtime_artifact_closures child '
        'ON child.operation_id=d.dependency_id WHERE d.operation_id=c.operation_id '
        "AND CASE WHEN child.closure_schema=? AND child.closure_state='live' "
        'AND child.closure_revision=d.dependency_revision THEN 0 ELSE 1 END=1) '
        'FROM runtime_artifact_closures c WHERE c.operation_id=?', (SCHEMA, operation_id)).fetchone()
    if row is None:
        return False
    if row[0] is None:
        return row[5] == row[4]
    return (row[0] == SCHEMA and row[1] == 'live' and row[5] == row[2]
            and row[6] == row[7] and row[8] == row[3] and row[9] == 0)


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


def _external_dependencies(trace, bounds, maximum):
    """Close 14's actual persistent provider observations, never synthesize roots."""
    return _normalize_external(getattr(trace, 'external_dependencies', ()), bounds, maximum)


def _normalize_external(facts, bounds, maximum):
    from collections.abc import Mapping
    from demiflow.execution.contracts.dataflow import ExternalContent
    from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
    values, encoded_size = {}, 2
    byte_limit = min(bounds.max_control_bytes, bounds.max_state_bytes)
    for fact in facts:
        if (not isinstance(fact, Mapping) or set(fact) != {'reference', 'physical_version', 'role'}
                or fact['role'] != 'material' or type(fact['reference']) is not ExternalContent
                or (fact['reference'].provider, fact['reference'].retention) not in (
                    ('local_sha256_v1', 'provider_persistent'), ('run_owned_sha256_v1', 'engine_owned'))):
            raise DataflowError('FENCED', 'External closure lacks its original provider observation')
        ref, version = fact['reference'], fact['physical_version']
        if (not isinstance(version, Mapping) or set(version) != {'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns'}
                or any(type(v) is not int or not 0 <= v < 2**63 for v in version.values())
                or version['size'] != ref.size_bytes):
            raise DataflowError('FENCED', 'External dependency lacks its actual bounded physical version')
        reference = encode_record_material_reference(ref)
        value = dict(reference=reference, physical_version=dict(version), role='material')
        key = identity(reference)
        if key in values and values[key] != value:
            raise DataflowError('FENCED', 'External dependency changed its original physical version')
        if key not in values:
            encoded_size += len(document(value, byte_limit)) + 1
            if encoded_size > byte_limit:
                raise DataflowError('BUDGET_EXCEEDED', 'External dependencies exceed their original metadata bound')
        values[key] = value
        if len(values) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'External closure exceeds its original member bound')
    result = [values[key] for key in sorted(values)]
    document(result, min(bounds.max_control_bytes, bounds.max_state_bytes))
    return result


def _check_external(db, values, bounds, *, journal=None):
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from .artifact_domains import _external_binding, _external_key, _external_maximum, _source
    for value in values:
        ref = decode_record_material_reference(value['reference'])
        if ref.provider == 'run_owned_sha256_v1':
            from .owned_content_facts import read
            fact, _ = read(db, ref, bounds=bounds)
            if fact['physical_version'] != value['physical_version']:
                raise DataflowError('FENCED', 'Owned dependency changed its original registered version')
        else:
            fact = _external_binding(db, _external_key(ref.provider, ref.domain), _external_maximum(bounds))
            sealed = _source(db, fact['action_id'] + '-dataflow-sealed', bounds.max_control_bytes)
            if (fact['proof'] != asdict(ref.domain) or fact['provider'] != ref.provider
                    or fact['store_identity']['store_id'] != ref.store_id
                    or sealed is None or identity(sealed) != fact['sealed_digest']):
                raise DataflowError('FENCED', 'External dependency lost its original sealed provider provenance')
        if journal is not None:
            from demiflow.execution.storage.owned_content import external_content_version_here
            observed = external_content_version_here(journal.directory, reference=ref)
            if dict(observed) != value['physical_version']:
                raise DataflowError('FENCED', 'External dependency changed before its final closure transaction')


def _external_physical_dependencies(journal, bounds, proofs, fresh, *, maximum, deadline, retained):
    """Read original dependency facts without copying members or re-reading bodies.

    A complete dependency's original edges keep these immutable facts alive.
    The caller rechecks the original proofs in its final transaction, while 14
    holds and reobserves every fresh and inherited physical version.
    """
    from types import MappingProxyType
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, raw_workspace
    byte_limit = min(bounds.max_control_bytes, bounds.max_state_bytes)
    resident = bounds.max_resident_bytes // 4
    values, encoded_bytes = {}, 2
    used = retained + 4096
    def admit(extra):
        admit_workspace(extra, bounds, resident_bytes=resident, retained=used)
    def add(value):
        nonlocal used, encoded_bytes
        key = identity(value['reference'])
        if key in values:
            if values[key] != value:
                raise DataflowError('FENCED', 'Inherited external dependency changed its physical version')
            return
        if len(values) >= maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Inherited external members exceed the original closure bound')
        encoded_bytes += len(document(value, byte_limit)) + 1
        if encoded_bytes > byte_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Inherited external facts exceed the original metadata bound')
        cost = metadata_bytes(value) + 512
        admit(cost)
        used += cost
        values[key] = value
    for value in fresh:
        add(value)
    pending, seen = [], set()
    def schedule(operation):
        nonlocal used
        if operation in seen:
            return
        if len(seen) >= maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'External dependency traversal exceeds the original closure bound')
        admit(1024)
        used += 1024
        seen.add(operation)
        pending.append(operation)
    with journal._connection() as db:
        db.execute('BEGIN')
        if not fresh and not db.execute('SELECT 1 FROM runtime_artifact_closures '
                                       'WHERE external_count>0 LIMIT 1').fetchone():
            return (), ()
        for proof in proofs:
            check_dependency(journal, db, proof)
            schedule(proof['closure_id'])
        while pending:
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'External dependencies exceeded the original closure deadline')
            operation = pending.pop()
            if not complete(db, operation):
                raise DataflowError('FENCED', 'Inherited external facts lost their original complete closure')
            count, size = db.execute('SELECT COALESCE(external_count,0),'
                'COALESCE(length(CAST(external_dependencies AS BLOB)),0) FROM runtime_artifact_closures '
                'WHERE operation_id=?', (operation,)).fetchone()
            if not 0 <= count <= maximum or size > byte_limit:
                raise DataflowError('BUDGET_EXCEEDED', 'Original external fact row exceeds its metadata bound')
            if count:
                admit(4096 + 6 * size)
                raw = db.execute('SELECT substr(CAST(external_dependencies AS BLOB),1,?) '
                    'FROM runtime_artifact_closures WHERE operation_id=?', (byte_limit + 1, operation)).fetchone()[0]
                admit(4096 + 6 * size + 3 * raw_workspace(raw, typed=False))
                decoded = json.loads(raw)
                if type(decoded) is not list or len(decoded) != count:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original external fact count differs from its closure')
                for value in decoded:
                    if type(value) is not dict or set(value) != {'reference', 'physical_version', 'role'}:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Original external fact has unknown fields')
                    ref = decode_record_material_reference(value['reference'])
                    normalized = _normalize_external((dict(value, reference=ref),), bounds, maximum)
                    if normalized != [value]:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Original external fact changed its closed projection')
                    add(value)
                del raw, decoded
            for child, revision in db.execute('SELECT dependency_id,dependency_revision '
                    'FROM runtime_artifact_closure_dependencies WHERE operation_id=?', (operation,)):
                if db.execute("SELECT closure_revision FROM runtime_artifact_closures "
                              "WHERE operation_id=? AND closure_state='live'", (child,)).fetchone() != (revision,):
                    raise DataflowError('FENCED', 'Inherited external dependency changed its original revision')
                schedule(child)
    # Both encoded SQL facts and passive provider DTOs coexist until final SQL.
    admit(3 * sum(metadata_bytes(value) + 512 for value in values.values()))
    encoded = tuple(values[key] for key in sorted(values))
    physical = tuple(MappingProxyType(dict(reference=decode_record_material_reference(value['reference']),
        physical_version=MappingProxyType(value['physical_version']), role='material')) for value in encoded)
    return encoded, physical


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
    with closing(readonly_run_store(journal.directory, store_id=ref.store_id, bounds=bounds,
                                   journal=journal)) as view:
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
           pending_commit_id, binding, role, workspace_bytes=None):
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
    # Receipt lookup and producer authentication have no mutation. A new
    # registration rechecks the original fence/birth under its write guard;
    # only associating an existing cut intent needs a write transaction here.
    guard = journal.execution_guard if pending_commit_id is not None else journal._execution_read
    with guard(fence) as db:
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
    trace = _Trace(journal, bounds, deadline=deadline, typed_roots=True, workspace_bytes=workspace_bytes)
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
        external = _external_dependencies(trace, bounds, maximum)
        external_raw = document(external, min(bounds.max_control_bytes, bounds.max_state_bytes)).decode() if external else None
        entries = sorted({(part.store_id, part.digest, part.key, part.size_bytes) for part in trace.refs.values()})
        proofs = tuple(trace.reused_closures)
        count = len(entries) + len(external) + sum(p['member_count'] - 1 for p in proofs)
        if not 1 <= count <= maximum or len(proofs) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Logical closure exceeds the original artifact bound')
        proof_document = [[p['closure_id'], p['revision'], p['members_digest']] for p in proofs]
        digest = identity(['typed-closure-members-v1', entries, sorted(proof_document)])
        if external:
            digest = identity(['typed-closure-members-v2', entries, sorted(proof_document), external])
        root_proof = next((p for p in proofs if p['root'] == ref and p['role'] == role), None)
        if root_proof is not None and len(entries) == 1 and len(proofs) == 1 and not external:
            digest, count = root_proof['members_digest'], root_proof['member_count']
        version = trace.object_versions.get((ref.store_id, ref.key, ref.media_type))
        if root_proof is not None:
            version = root_proof['object_version']
        root_version = version
        if any(value is None for value in trace.object_versions.values()):
            version = None  # A legacy descendant cannot become a reusable proof.
        plan = document([dict(p, root=asdict(p['root'])) for p in proofs], bounds.max_control_bytes).decode()
        document([entries, proof_document, external], min(bounds.max_control_bytes, bounds.max_state_bytes))
        from demiflow.execution.storage.objects import RunArtifactStore
        page_size = min(PAGE, max(1, (bounds.max_open_files - RunArtifactStore.READ_FILES) // RunArtifactStore.READ_FILES))
        physical = {(value.store_id, value.digest, value.key): value for value in trace.refs.values()}
        # Local members and reused roots fitting one existing file page can
        # acquire their original custody in one transaction. Dependencies still
        # require live, exact proofs inside that transaction. External content
        # and larger pages retain the original durable registration protocol.
        atomic = not external and version is not None and len(entries) <= page_size
        if atomic and proofs:
            from demiflow.execution.contracts.record_codec import metadata_bytes
            inherited, _ = _external_physical_dependencies(journal, bounds, proofs, (),
                maximum=maximum, deadline=deadline,
                retained=metadata_bytes((entries, proof_document, external, plan)))
            atomic = not inherited
        versions = ()
        if atomic:
            reused = {(p['root'].store_id, p['root'].key, p['root'].media_type): p['object_version']
                      for p in proofs}
            versions = tuple((part, reused.get((part.store_id, part.key, part.media_type),
                trace.object_versions.get((part.store_id, part.key, part.media_type))))
                for part in physical.values())
            atomic = all(observed is not None for _, observed in versions)
        from contextlib import nullcontext
        held = hold_artifact_versions(journal, bounds, versions, deadline=deadline) if atomic else nullcontext()
        with held:
            with journal.execution_guard(fence) as db:
                journal._artifact_worker_origin(db, binding)
                complete_chunk(journal, db, scope_id=allocation_scope_id, context=context, origin=origin,
                               owner=owner, ref=ref, operation_id=operation_id, seal=False)
                _check_external(db, external, bounds)
                expected = (raw, origin, digest, count, allocation_scope_id, role, version,
                            trace.max_depth, len(entries), len(proofs), len(external), external_raw)
                row = db.execute('SELECT root_document,worker_origin,members_digest,member_count,allocation_scope_id,'
                    'closure_role,closure_version,closure_depth,expanded_count,dependency_count,COALESCE(external_count,0),external_dependencies '
                    'FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
                if row is not None and row != expected:
                    raise DataflowError('FENCED', 'Incomplete closure changed its immutable membership proof')
                if row is None:
                    if db.execute('SELECT count(*) FROM runtime_artifact_closures').fetchone()[0] >= maximum:
                        raise DataflowError('BUDGET_EXCEEDED', 'Closure receipts exceed the original artifact bound')
                    db.execute('INSERT INTO runtime_artifact_closures(operation_id,store_id,digest,key,owner,root_document,'
                        'worker_origin,members_digest,member_count,status,allocation_scope_id,closure_schema,closure_role,'
                        'closure_revision,closure_version,closure_depth,closure_state,expanded_count,dependency_count,closure_plan,'
                        'external_count,external_dependencies) '
                        "VALUES (?,?,?,?,?,?,?,?,?,'registering',?,?,?,1,?,?,'registering',?,?,?,?,?)",
                        (operation_id, ref.store_id, ref.digest, ref.key, owner, raw, origin, digest, count,
                         allocation_scope_id, SCHEMA, role, version, trace.max_depth, len(entries), len(proofs), plan,
                         len(external), external_raw))
                if external:
                    _index_bound(db, maximum)
                if atomic:
                    _registering(db, operation_id)
                    _install_dependencies(journal, db, proofs, operation_id=operation_id, maximum=maximum)
                    _install_members(journal, db, entries, operation_id=operation_id, owner=owner, maximum=maximum)
                    db.execute("UPDATE runtime_artifact_closures SET closure_state='live' WHERE operation_id=?", (operation_id,))
                    if not complete(db, operation_id):
                        raise DataflowError('UNKNOWN_EFFECT', 'Artifact closure has not completed its original membership')
                    complete_chunk(journal, db, scope_id=allocation_scope_id, context=context, origin=origin,
                                   owner=owner, ref=ref, operation_id=operation_id)
                    db.execute("UPDATE runtime_artifact_closures SET status='complete' WHERE operation_id=?", (operation_id,))
            if atomic:
                return reply
        # Root guards are finite and outside SQL. A dependency hold established
        # here protects its immutable subtree while the remaining pages finish.
        for proof in proofs:
            with hold_artifact_versions(journal, bounds, ((proof['root'], proof['object_version']),), deadline=deadline):
                with journal.execution_guard(fence) as db:
                    journal._artifact_worker_origin(db, binding)
                    _registering(db, operation_id)
                    _install_dependencies(journal, db, (proof,), operation_id=operation_id, maximum=maximum)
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
                    _install_members(journal, db, entries[offset:offset + page_size],
                                     operation_id=operation_id, owner=owner, maximum=maximum)
        from contextlib import ExitStack
        from demiflow.execution.contracts.record_codec import metadata_bytes
        external_all, external_physical = _external_physical_dependencies(journal, bounds, proofs, external,
            maximum=maximum, deadline=deadline,
            retained=metadata_bytes((entries, proof_document, external, plan)))
        with ExitStack() as held:
            if root_version is not None:
                held.enter_context(hold_artifact_versions(journal, bounds, ((ref, root_version),), deadline=deadline))
            if external_physical:
                from demiflow.execution.storage.owned_content import hold_external_versions
                held.enter_context(hold_external_versions(journal, bounds, external_physical,
                    store_id=ref.store_id, deadline=deadline))
            with journal.execution_guard(fence) as db:
                journal._artifact_worker_origin(db, binding)
                _registering(db, operation_id)
                for proof in proofs:
                    check_dependency(journal, db, proof)
                _check_external(db, external_all, bounds, journal=journal)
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


def _install_dependencies(journal, db, proofs, *, operation_id, maximum):
    for proof in proofs:
        check_dependency(journal, db, proof)
        child_order = db.execute('SELECT rowid FROM runtime_artifact_closures WHERE operation_id=?',
                                  (proof['closure_id'],)).fetchone()[0]
        parent_order = db.execute('SELECT rowid FROM runtime_artifact_closures WHERE operation_id=?',
                                   (operation_id,)).fetchone()[0]
        if child_order >= parent_order:
            raise DataflowError('FENCED', 'Closure dependencies must predate their parent')
        db.execute('INSERT OR IGNORE INTO runtime_artifact_closure_dependencies VALUES (?,?,?)',
                   (operation_id, proof['closure_id'], proof['revision']))
    if proofs:
        _index_bound(db, maximum)


def _install_members(journal, db, entries, *, operation_id, owner, maximum):
    for store, digest, key, size in entries:
        journal._require_artifact_not_reclaiming(db, store, digest)
        if db.execute('SELECT bytes FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',
                      (store, digest)).fetchone() != (size,):
            raise DataflowError('CORRUPT_ARTIFACT', 'Closure member lacks its original physical charge')
        db.execute('INSERT OR IGNORE INTO runtime_artifact_closure_members VALUES (?,?,?,?,?)',
                   (operation_id, store, digest, key, owner))
        journal._closure_owner(db, store, digest, key, owner)
    _index_bound(db, maximum)


def _registering(db, operation_id):
    row = db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?', (operation_id,)).fetchone()
    if row not in (('registering',), ('complete',)):
        raise DataflowError('FENCED', 'Closure cannot add members after retirement')


def _index_bound(db, maximum):
    for table in ('runtime_artifact_closure_members', 'runtime_artifact_closure_dependencies', 'artifact_owner'):
        if db.execute('SELECT count(*) FROM ' + table).fetchone()[0] > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Closure index exceeds the original artifact bound')
    if db.execute('SELECT COALESCE(sum(external_count),0) FROM runtime_artifact_closures').fetchone()[0] > maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'External dependency relations exceed the original artifact bound')


def _drop_unheld_owner(db, member):
    db.execute('DELETE FROM artifact_owner WHERE digest=? AND store_id=? AND key=? AND owner=? '
        'AND direct=0 AND NOT EXISTS (SELECT 1 FROM runtime_artifact_closure_members '
        'WHERE digest=? AND store_id=? AND key=? AND owner=?) '
        'AND NOT EXISTS (SELECT 1 FROM runtime_artifact_scope_members '
        "WHERE digest=? AND store_id=? AND key=? AND owner=? AND status='live')",
        (*member, *member, *member))


def _drop_member(db, operation_id, member):
    db.execute('DELETE FROM runtime_artifact_closure_members WHERE operation_id=? '
        'AND digest=? AND store_id=? AND key=? AND owner=?', (operation_id, *member))
    _drop_unheld_owner(db, member)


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
            _drop_unheld_owner(db, member)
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
        from .owned_content_facts import retiring_member
        pending = retiring_member(db, operation_id)
        if pending is not None:
            return pending
        # Persistent bytes remain with their original provider. Retiring this
        # last relation grants no unlink and never refunds the challenge U.
        db.execute("UPDATE runtime_artifact_closures SET closure_state='retired',external_count=0,"
                   'external_dependencies=NULL WHERE operation_id=?', (operation_id,))


def _retirement_row(db, clause='', args=()):
    return db.execute("SELECT c.operation_id FROM runtime_artifact_closures c WHERE c.status='released' "
        "AND c.closure_state IN ('retiring','live') "
        "AND (c.closure_state='retiring' OR (c.closure_state='live' AND EXISTS "
        '(SELECT 1 FROM runtime_artifact_closure_members m WHERE m.operation_id=c.operation_id '
        'AND m.owner=c.owner)))' + clause + ' ORDER BY c.operation_id LIMIT 1', args).fetchone()


def _retire_metadata_prefix(journal, db, *, deadline=None):
    """Reuse a fenced commit for at most the original eight SQL cleanup pages.

    This consumes only already released custody, never deletes physical
    content or refunds it. Stop at the first owned-content dependency; the
    ordinary post-commit drain performs its I/O and finishes any remaining
    pages. A failed enclosing commit restores both the old head and custody.
    """
    until = time.monotonic() + .01
    if deadline is not None:
        until = min(until, deadline)
    for _ in range(8):
        if time.monotonic() >= until:
            return
        row = _retirement_row(db)
        if row is None or retirement_page(journal, db, row[0]) is not None:
            return


def drain(journal, *, fence=None, deadline=None, materialized_release=None):
    """Consume only this release's proven queue, or the original fenced queue."""
    from .materialized_release import validate, for_member
    if (fence is None) == (materialized_release is None):
        raise DataflowError('FENCED', 'Closure retirement requires one original cleanup authority')
    deadline = time.monotonic() + 5 if deadline is None else deadline
    if materialized_release is not None:
        deadline = min(deadline, materialized_release._deadline)
    remaining = MAXIMUM * 3
    # One immutable seal/bounds projection for this drain only. Each body
    # still rechecks the live seal, ownership, physical version and fence.
    plan_cache = {}
    while remaining:
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Closure retirement remains safely held')
        with journal.execution_guard(fence) if fence is not None else journal._transaction() as db:
            clause, args = '', ()
            if materialized_release is not None:
                validate(journal, db, materialized_release)
                clause = ' AND c.operation_id IN (SELECT key FROM json_each(?))'
                args = (document(dict(materialized_release._scope), 4 * 1024**2).decode(),)
            batch_deadline = min(deadline, time.monotonic() + .01)
            owned = authority = None
            for _ in range(min(8, remaining)):
                if time.monotonic() >= deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Closure retirement remains safely held')
                row = _retirement_row(db, clause, args)
                if row is None:
                    return
                if materialized_release is not None:
                    validate(journal, db, materialized_release, operation=row[0])
                owned = retirement_page(journal, db, row[0])
                remaining -= 1
                if owned is not None and materialized_release is not None:
                    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
                    authority = for_member(journal, db, materialized_release, row[0], owned, sealed_read_bounds())
                if owned is not None or time.monotonic() >= batch_deadline:
                    break

        if owned is not None:
            # No I/O while holding the SQL writer. The provider keeps its original
            # publication lease and forwards the same local capability/deadline.
            from .owned_content_facts import retire_member
            from demiflow.execution.storage.owned_content import reclaim_engine_owned_content
            kwargs = {} if authority is None else {'materialized_release': authority}
            reclaim_engine_owned_content(journal, fence, owned, retiring_closure=row[0], deadline=deadline,
                                         plan_cache=plan_cache, **kwargs)
            with journal.execution_guard(fence) if fence is not None else journal._transaction() as db:
                if authority is not None:
                    validate(journal, db, authority, operation=row[0], reference=owned, bounds=sealed_read_bounds())
                retire_member(db, row[0], owned)
    raise DataflowError('BUDGET_EXCEEDED', 'Closure retirement exceeds original bounded membership')
