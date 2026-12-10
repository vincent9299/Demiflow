"""Recovery roles on the original commit, artifact-owner and action transactions.

These helpers never accept caller-selected roots or retirement lists. A generation
is decoded from the original sealed ACK; unknown and legacy commits retain their
original conservative ownership.
"""
from dataclasses import asdict
import json
import time

from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identity

_STATE = 'dataflow-cut-v3'
_MAX_ROOTS = 16384


def migrate(db):
    """Add nullable proof metadata without changing legacy row meaning."""
    fields = {
        'runtime_actions': [('recovery_commit_id', 'TEXT'), ('recovery_revision', 'INTEGER NOT NULL DEFAULT 0')],
        'runtime_commits': [('recovery_generation_revision', 'INTEGER'), ('recovery_roots_digest', 'TEXT')],
        'runtime_artifact_closures': [('pending_commit_id', 'TEXT'), ('pending_operation_id', 'TEXT'),
            ('recovery_role', 'TEXT'), ('recovery_action_id', 'TEXT'), ('recovery_commit_id', 'TEXT')],
    }
    for table, columns in fields.items():
        existing = {r[1] for r in db.execute('PRAGMA table_info(' + table + ')')}
        for name, kind in columns:
            if name not in existing:
                db.execute('ALTER TABLE ' + table + ' ADD COLUMN ' + name + ' ' + kind)
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS recovery_revision ON runtime_commits'
               '(action_id,recovery_generation_revision) WHERE recovery_generation_revision IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS recovery_closure ON runtime_artifact_closures'
               '(recovery_action_id,recovery_commit_id,recovery_role) WHERE recovery_role IS NOT NULL')
    db.execute('CREATE INDEX IF NOT EXISTS pending_cut_commit ON runtime_artifact_closures'
               '(pending_commit_id) WHERE pending_commit_id IS NOT NULL')


def _roles(db, action_id, commit_id, maximum, *, bounds=None):
    limits = db.execute("SELECT json_extract(document,'$.limits.max_artifacts'),"
                        "json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity").fetchone()
    maximum = min(maximum, limits[0])
    size = db.execute('SELECT COALESCE(sum(length(CAST(root_document AS BLOB))),0) '
        'FROM runtime_artifact_closures WHERE recovery_action_id=? AND recovery_commit_id=?',
        (action_id, commit_id)).fetchone()[0]
    if size > limits[1]:
        raise RecoveryContractError('Recovery roles exceed the original control byte bound')
    if bounds is not None:
        from .recovery_read_budget import preflight
        preflight(db, [('SELECT root_document AS value FROM runtime_artifact_closures '
                       'WHERE recovery_action_id=? AND recovery_commit_id=?', (action_id, commit_id))],
                  bounds=bounds, maximum=limits[1], max_documents=maximum)
    rows = db.execute('SELECT recovery_role,root_document,status,operation_id,member_count '
        'FROM runtime_artifact_closures WHERE recovery_action_id=? AND recovery_commit_id=? '
        'ORDER BY recovery_role,root_document LIMIT ?', (action_id, commit_id, maximum + 1)).fetchall()
    if len(rows) > maximum:
        raise RecoveryContractError('Recovery roles exceed the original artifact bound')
    values = []
    for role, raw, status, op, count in rows:
        if role not in ('material', 'evidence') or status != 'complete':
            raise RecoveryContractError('Current recovery generation has incomplete material roles')
        from .artifact_closures import complete as complete_closure
        if not complete_closure(db, op):
            raise RecoveryContractError('Current recovery generation lost its original closure')
        values.append(dict(role=role, reference=json.loads(raw)))
    return values


def current(db, action_id, *, bounds=None, deadline=None):
    """Read a positive generation proof in the caller's original transaction."""
    from .recovery_read_budget import check_deadline
    check_deadline(deadline)
    if bounds is not None:
        from demiflow.execution.contracts.dataflow import Bounds
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        if type(bounds) is not Bounds:
            raise DataflowError('INVALID_CONTRACT', 'Recovery generation requires original Bounds')
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_actions)')}
    if 'recovery_commit_id' not in columns:
        return None
    row = db.execute('SELECT recovery_commit_id,recovery_revision FROM runtime_actions WHERE action_id=?',
                     (action_id,)).fetchone()
    if row is None or row == (None, 0):
        return None
    commit_id, revision = row
    fact = db.execute('SELECT status,prepared IS NOT NULL,recovery_generation_revision,recovery_roots_digest '
        'FROM runtime_commits WHERE action_id=? AND commit_id=?', (action_id, commit_id)).fetchone()
    if (type(revision) is not int or revision < 1 or fact is None or fact[0] != 'acked'
            or not fact[1] or fact[2] != revision or fact[3] is None):
        raise RecoveryContractError('Current recovery generation lacks its original ACK proof')
    values = _roles(db, action_id, commit_id, _MAX_ROOTS, bounds=bounds)
    if identity(values) != fact[3]:
        raise RecoveryContractError('Current recovery generation role projection differs')
    check_deadline(deadline)
    return dict(action_id=action_id, confirmed_commit_id=commit_id, revision=revision)


def state_refs(db, action_id, commit_id):
    """None preserves legacy checking; () requires a positive retired revision."""
    columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_commits)')}
    if 'recovery_generation_revision' not in columns:
        return None
    maximum = db.execute("SELECT json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity").fetchone()[0]
    size = db.execute('SELECT length(CAST(prepared AS BLOB)) FROM runtime_commits WHERE commit_id=?',
                      (commit_id,)).fetchone()
    if size is not None and size[0] is not None and size[0] > maximum:
        raise RecoveryContractError('State projection exceeds the original control byte bound')
    fact = db.execute('SELECT action_id,status,prepared,recovery_generation_revision FROM runtime_commits '
                      'WHERE commit_id=?', (commit_id,)).fetchone()
    if fact is None or fact[0] != action_id or fact[1] != 'acked' or fact[2] is None:
        raise RecoveryContractError('State projection requires the original ACKed commit')
    revision = fact[3]
    if revision is None:
        return None
    latest = current(db, action_id)
    if latest is None or revision > latest['revision']:
        raise RecoveryContractError('State revision has no current generation proof')
    refs = tuple(json.loads(fact[2])['state'].values())
    if revision == latest['revision']:
        if commit_id != latest['confirmed_commit_id']:
            raise RecoveryContractError('State revision conflicts with current generation')
        return refs
    return tuple(ref for ref in refs if db.execute(
        'SELECT 1 FROM runtime_artifacts WHERE path=? AND protected=1', (ref['path'],)).fetchone())


def associate_pending(journal, fence, action_id, cut_id, commit_id, bounds):
    """Associate existing complete holds before sealing; never replace ownership."""
    maximum = min(_MAX_ROOTS, journal.recovery_identity()['limits']['max_artifacts'])
    with journal.execution_guard(fence) as db:
        fact = db.execute('SELECT action_id,status FROM runtime_commits WHERE commit_id=?', (commit_id,)).fetchone()
        if fact != (action_id, 'pending'):
            raise RecoveryContractError('Candidate holds require their original pending intent')
        rows = db.execute('SELECT operation_id,root_document,status,worker_origin,pending_commit_id,pending_operation_id,allocation_scope_id '
                          "FROM runtime_artifact_closures WHERE owner=? AND status!='released' LIMIT ?",
                          (cut_id, maximum + 1)).fetchall()
        if len(rows) > maximum or sum(len(r[1].encode()) for r in rows) > bounds.max_control_bytes:
            raise RecoveryContractError('Candidate hold association exceeds original bounds')
        from .artifact_closures import complete as complete_closure
        for op, raw, status, origin, previous, prior_association, scope in rows:
            if status != 'complete' or origin is not None or previous not in (None, commit_id):
                raise RecoveryContractError('Candidate hold lacks an immutable complete driver closure')
            if not complete_closure(db, op):
                raise RecoveryContractError('Candidate hold lost its original complete membership')
            association = identity(['pending-cut-hold-v1', action_id, cut_id, commit_id, scope, json.loads(raw)])
            if prior_association not in (None, association):
                raise RecoveryContractError('Candidate association identity changed')
            db.execute('UPDATE runtime_artifact_closures SET pending_commit_id=?,pending_operation_id=? '
                       'WHERE operation_id=?', (commit_id, association, op))


def _read_image(journal, action_id, commit_id, prepared):
    from demiflow.execution.storage.reading import read_plan_artifact
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document, recovery_image_roots
    from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7
    limits = journal.recovery_identity()['limits']
    states = prepared.get('state', {})
    if set(states) != {_STATE}:
        return None
    ref = states[_STATE]
    if set(ref) != {'state_id', 'path', 'bytes', 'sha256'} or ref['state_id'] != _STATE:
        raise RecoveryContractError('Recovery state is not its original native reference')
    if ref['path'] != 'state/' + ref['sha256'] + '.json':
        raise RecoveryContractError('Recovery state escapes its original native owner')
    carrier = read_plan_artifact(journal.directory, {k: ref[k] for k in ('path', 'bytes', 'sha256')},
                                 max_bytes=limits['max_state_bytes'])
    if carrier.get('schema') not in ('demiflow.dataflow_cut.v5', 'demiflow.dataflow_cut.v6'):
        return None
    expected = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
    if carrier['schema'] == 'demiflow.dataflow_cut.v5':
        expected.add('native_queue')
        if carrier.get('native_queue') is not None:
            raise RecoveryContractError('Retired queue state has no current recovery generation')
    if set(carrier) != expected:
        raise RecoveryContractError('Recovery carrier differs from its closed schema')
    # Material custody authenticates the original persisted bundle; it never
    # admits work or grants resources. Keep seal/digest/member checks without
    # rerunning current execution admission on every prepared/ACKed image.
    # The driver separately loads with execute before dispatch or recovery.
    sealed = load_execution_plan(journal.directory, action_id,
        _max_carrier_bytes=limits['max_control_bytes'], purpose='confirmed_results')
    physical = sealed['physical']
    frame = carrier['image']
    image = decode_wire_document(frame, type_name='RecoveryImage', bounds=physical.bounds)
    original = journal.recovery_identity()
    fact = journal.execution_commit(commit_id)
    _, current_attempt, _ = journal.resource_owner()
    from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA, CUT_SCHEMA
    chunk_image = image.schema == IMAGE_SCHEMA
    if chunk_image and (image.cut.schema != CUT_SCHEMA or not physical.chunk_policies
            or set(image.chunk_frontiers) != set(physical.chunk_policies)):
        raise RecoveryContractError('Chunk recovery image differs from its original sealed domains')
    if (carrier['run_id'] != original['run_id'] or carrier['action_id'] != action_id
            or carrier['plan_id'] != physical.plan_id or image.commit_id != commit_id
            or image.schema not in (RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7, IMAGE_SCHEMA)
            or chunk_image != (image.cut.schema == CUT_SCHEMA)
            or image.cut.plan_revision != physical.plan_revision or image.cut.sequence != fact['sequence']
            or type(carrier['attempt']) is not int or not 1 <= carrier['attempt'] <= current_attempt
            or type(carrier['fence']) is not str or not carrier['fence']):
        raise RecoveryContractError('Recovery image differs from its original sealed action')
    material, evidence = recovery_image_roots(image, bounds=physical.bounds)
    if len(material) + len(evidence) > min(limits['max_artifacts'], _MAX_ROOTS):
        raise RecoveryContractError('Recovery roots exceed the original artifact count')
    document([asdict(r) for r in (*material, *evidence)], min(limits['max_control_bytes'], physical.bounds.max_control_bytes))
    return image, physical.bounds, material, evidence, ref


def _associated(db, action_id, commit_id, image, roots):
    # Both final material and audit-only completion must have had a real complete
    # candidate hold before publication. The downgrade cannot erase this proof.
    from .artifact_closures import complete as complete_closure
    maximum = db.execute("SELECT json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity").fetchone()[0]
    size = db.execute('SELECT COALESCE(sum(length(CAST(root_document AS BLOB))),0) '
        "FROM runtime_artifact_closures WHERE owner=? AND status!='released'", (image.cut.cut_id,)).fetchone()[0]
    if size > maximum:
        raise RecoveryContractError('Pending-cut association exceeds original control byte bound')
    candidates = db.execute('SELECT operation_id,root_document,status,worker_origin,pending_commit_id,'
        'pending_operation_id,allocation_scope_id FROM runtime_artifact_closures '
        "WHERE owner=? AND status!='released' LIMIT ?", (image.cut.cut_id, _MAX_ROOTS + 1)).fetchall()
    if len(candidates) > _MAX_ROOTS:
        raise RecoveryContractError('Pending-cut root set exceeds the original artifact bound')
    for op, raw, status, origin, pending, association, scope in candidates:
        expected = identity(['pending-cut-hold-v1', action_id, image.cut.cut_id, commit_id, scope, json.loads(raw)])
        if (status != 'complete' or origin is not None or pending != commit_id or association != expected
                or not complete_closure(db, op)):
            raise RecoveryContractError('Pending-cut full material set lacks its complete original association')
    for ref in roots:
        row = db.execute('SELECT status,pending_operation_id,allocation_scope_id,operation_id FROM runtime_artifact_closures '
            'WHERE store_id=? AND digest=? AND key=? AND owner=? AND pending_commit_id=?',
            (ref.store_id, ref.digest, ref.key, image.cut.cut_id, commit_id)).fetchone()
        expected = identity(['pending-cut-hold-v1', action_id, image.cut.cut_id, commit_id,
                             row[2] if row else None, asdict(ref)])
        from .artifact_closures import complete as complete_closure
        if row is None or row[0] != 'complete' or row[1] != expected or not complete_closure(db, row[3]):
            raise RecoveryContractError('Recovery root lacks its original complete pending-cut association')


def validate_prepared(journal, fence, commit_id, prepared):
    """Authenticate the candidate-to-intent handoff before any sink publication."""
    fact = journal.execution_commit(commit_id)
    if fact is None:
        raise RecoveryContractError('Prepared state has no original intent')
    decoded = _read_image(journal, fact['action_id'], commit_id, prepared)
    if decoded is None:
        return
    image, _, material, evidence, _ = decoded
    with journal.execution_guard(fence) as db:
        _associated(db, fact['action_id'], commit_id, image, (*material, *evidence))


def _retire_roles(db, action_id, commit_id, *, revision, successor):
    rows = db.execute('SELECT operation_id,owner FROM runtime_artifact_closures '
                     'WHERE recovery_action_id=? AND recovery_commit_id=?', (action_id, commit_id)).fetchall()
    if len(rows) > _MAX_ROOTS:
        raise RecoveryContractError('Previous recovery roles exceed their bound')
    from .artifact_closures import retire_owner
    for op, owner in rows:
        retire_owner(db, op, identity(['recovery-role-retire-v1', op]),
                     retirement=dict(action_id=action_id, revision=revision, commit_id=successor))


def _retire_state(db, previous):
    prepared = db.execute('SELECT prepared FROM runtime_commits WHERE commit_id=?', (previous,)).fetchone()
    for ref in json.loads(prepared[0])['state'].values():
        # Native carriers remain physical files on their original ledger. Only
        # positive generation retirement may remove their implicit state role;
        # separate sink/source/legacy/unknown references retain protection.
        path = ref['path']
        independent = db.execute("SELECT 1 FROM runtime_commits WHERE commit_id<>? AND prepared IS NOT NULL AND "
            "instr(CASE WHEN recovery_generation_revision IS NULL THEN prepared ELSE json_extract(prepared,'$.sinks') END,?)>0 LIMIT 1",
            (previous, path)).fetchone()
        sources = db.execute('SELECT 1 FROM runtime_sources WHERE instr(document,?)>0 LIMIT 1', (path,)).fetchone()
        current_state = db.execute("SELECT 1 FROM runtime_actions a JOIN runtime_commits c ON c.commit_id=a.recovery_commit_id "
            "WHERE instr(json_extract(c.prepared,'$.state'),?)>0 LIMIT 1", (path,)).fetchone()
        if not independent and not sources and not current_state:
            db.execute('UPDATE runtime_artifacts SET protected=0 WHERE path=? AND reference_commit_id=?', (path, previous))


def advance(journal, fence, action_id, expected_previous, confirmed_commit_id):
    """Verify bytes, hold new roles, then CAS on the original action and fence."""
    from .artifact_closures import drain
    drain(journal, fence=fence)
    with journal.execution_guard(fence) as db:
        latest = current(db, action_id)
        row = db.execute('SELECT status,prepared,recovery_generation_revision FROM runtime_commits '
            'WHERE action_id=? AND commit_id=?', (action_id, confirmed_commit_id)).fetchone()
        if row is None or row[0] != 'acked' or row[1] is None:
            raise RecoveryContractError('Recovery generation requires an original ACKed prepared commit')
        if row[2] is not None:
            if latest is None or row[2] > latest['revision']:
                raise RecoveryContractError('Recovery generation mark has no current proof')
            previous = db.execute('SELECT commit_id FROM runtime_commits WHERE action_id=? AND recovery_generation_revision=?',
                                  (action_id, row[2] - 1)).fetchone()
            return dict(action_id=action_id, previous_commit_id=previous[0] if previous else None,
                        confirmed_commit_id=confirmed_commit_id, revision=row[2])
        actual_previous = latest['confirmed_commit_id'] if latest else None
        if actual_previous is not None:
            sequences = dict(db.execute('SELECT commit_id,sequence FROM runtime_commits WHERE commit_id IN (?,?)',
                                        (actual_previous, confirmed_commit_id)))
            if sequences[confirmed_commit_id] <= sequences[actual_previous]:
                raise RecoveryContractError('Recovery generation cannot regress its original commit sequence')
        if expected_previous != actual_previous:
            raise RecoveryContractError('Recovery generation CAS conflict')
        raw = row[1]
    decoded = _read_image(journal, action_id, confirmed_commit_id, json.loads(raw))
    if decoded is None:
        raise RecoveryContractError('Legacy recovery schema cannot retire material roles')
    image, bounds, material, evidence, _ = decoded
    deadline = time.monotonic() + min(bounds.timeout_ms / 1000, journal.recovery_identity()['limits']['timeout_s'])
    with journal.execution_guard(fence) as db:
        _associated(db, action_id, confirmed_commit_id, image, (*material, *evidence))
    # Work is outside the DB lock; original publication/GC leases and the final
    # original charge/tombstone check prevent a read/CAS race.
    for role, refs in (('material', material), ('evidence', evidence)):
        owner = identity(['recovery-role-v1', action_id, confirmed_commit_id, role])
        for ref in refs:
            op = identity(['recovery-role-hold-v1', owner, asdict(ref)])
            journal.retain_artifact_closure(fence, ref, owner=owner, operation_id=op, bounds=bounds, role=role)
            with journal.execution_guard(fence) as db:
                db.execute('UPDATE runtime_artifact_closures SET recovery_role=?,recovery_action_id=?,recovery_commit_id=? '
                           'WHERE operation_id=?', (role, action_id, confirmed_commit_id, op))
    with journal.execution_guard(fence) as db:
        again = current(db, action_id)
        if again is not None and again['confirmed_commit_id'] == confirmed_commit_id:
            previous = db.execute('SELECT commit_id FROM runtime_commits WHERE action_id=? AND recovery_generation_revision=?',
                                  (action_id, again['revision'] - 1)).fetchone()
            return dict(action_id=action_id, previous_commit_id=previous[0] if previous else None,
                        confirmed_commit_id=confirmed_commit_id, revision=again['revision'])
        if (again['confirmed_commit_id'] if again else None) != expected_previous:
            raise RecoveryContractError('Recovery generation CAS conflict')
        if db.execute('SELECT status,prepared,recovery_generation_revision FROM runtime_commits WHERE commit_id=?',
                      (confirmed_commit_id,)).fetchone() != ('acked', raw, None):
            raise RecoveryContractError('Recovery generation prepared proof changed')
        values = _roles(db, action_id, confirmed_commit_id, min(_MAX_ROOTS, journal.recovery_identity()['limits']['max_artifacts']))
        expected = sorted([dict(role=role, reference=asdict(ref)) for role, refs in
                           (('material', material), ('evidence', evidence)) for ref in refs],
                          key=lambda item: (item['role'], document(item['reference']).decode()))
        if values != expected:
            raise RecoveryContractError('Recovery role membership differs from sealed roots')
        members = db.execute('SELECT m.store_id,m.digest,m.key FROM runtime_artifact_closure_members m '
            'JOIN runtime_artifact_closures c USING(operation_id) WHERE c.recovery_action_id=? AND c.recovery_commit_id=? '
            'LIMIT ?', (action_id, confirmed_commit_id, _MAX_ROOTS + 1)).fetchall()
        if len(members) > _MAX_ROOTS:
            raise RecoveryContractError('Recovery closure exceeds original membership bound')
        for store, digest, key in members:
            journal._require_artifact_not_reclaiming(db, store, digest)
            if not db.execute('SELECT 1 FROM runtime_dataflow_objects WHERE store_id=? AND digest=?', (store, digest)).fetchone():
                raise RecoveryContractError('Recovery closure lost its physical charge')
        revision = (again['revision'] if again else 0) + 1
        db.execute('UPDATE runtime_commits SET recovery_generation_revision=?,recovery_roots_digest=? WHERE commit_id=?',
                   (revision, identity(values), confirmed_commit_id))
        if not db.execute('UPDATE runtime_actions SET recovery_commit_id=?,recovery_revision=? WHERE action_id=?',
                          (confirmed_commit_id, revision, action_id)).rowcount:
            raise RecoveryContractError('Recovery generation lacks its original bound action')
        if expected_previous is not None:
            _retire_roles(db, action_id, expected_previous, revision=revision, successor=confirmed_commit_id)
            _retire_state(db, expected_previous)
        # Only this exact ACKed commit may retire its original full candidate
        # holds. The evidence downgrade and owner retirement share this CAS.
        from .artifact_closures import retire_owner, drain
        candidates = db.execute('SELECT operation_id,owner,root_document FROM runtime_artifact_closures '
            'WHERE pending_commit_id=? LIMIT ?', (confirmed_commit_id, _MAX_ROOTS + 1)).fetchall()
        if len(candidates) > _MAX_ROOTS or any(owner != image.cut.cut_id for _, owner, _ in candidates):
            raise RecoveryContractError('Current candidate association exceeds its exact original cut')
        for op, owner, raw_ref in candidates:
            # The original root-store release later replays this same receipt.
            retire_owner(db, op, identity(['release_closure', json.loads(raw_ref), owner, None]),
                         retirement=dict(action_id=action_id, revision=revision, commit_id=confirmed_commit_id))
    drain(journal, fence=fence, deadline=deadline)
    return dict(action_id=action_id, previous_commit_id=expected_previous,
                confirmed_commit_id=confirmed_commit_id, revision=revision)
