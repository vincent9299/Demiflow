"""Original result-release capability; no execution or arbitrary GC authority."""
from contextlib import contextmanager
from dataclasses import dataclass
import json
import time
from types import MappingProxyType

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity

_TOKEN = object()


@dataclass(frozen=True, init=False)
class MaterializedReleaseAuthority:
    """Local opaque capability issued only from an exact persisted result hold."""
    _journal: object
    _root: str
    _original: tuple
    _scope: object
    _deadline: float
    _member: object
    _token: object


def _make(journal, root, original, scope, deadline, member=None):
    value = object.__new__(MaterializedReleaseAuthority)
    for key, item in zip(('_journal', '_root', '_original', '_scope', '_deadline', '_member', '_token'),
                         (journal, root, original, scope, deadline, member, _TOKEN)):
        object.__setattr__(value, key, item)
    return value


def _root(db, operation):
    return db.execute('SELECT root_document,owner,worker_origin,release_operation_id,pending_commit_id,'
                      'recovery_role,status FROM runtime_artifact_closures WHERE operation_id=?',
                      (operation,)).fetchone()


def _legacy_relation(db, operation):
    """An old complete member list can drop its exact relation, never a body."""
    row = db.execute('SELECT closure_schema,closure_revision,external_count,external_dependencies '
                     'FROM runtime_artifact_closures WHERE operation_id=?', (operation,)).fetchone()
    return (row is not None and row[:2] == (None, None) and row[2] in (None, 0) and row[3] is None
            and db.execute('SELECT 1 FROM runtime_artifact_closure_dependencies '
                'WHERE operation_id=? OR dependency_id=? LIMIT 1', (operation, operation)).fetchone() is None)


def issue(journal, db, operation, *, deadline):
    """Pin the proven dependency scope in the same original closure record.

    Persisting this bounded projection before removing dependency edges makes a
    later retry recover the same authority, including an interrupted descendant.
    It is not a new root, ownership relation, body fact or reclamation receipt.
    """
    original = _root(db, operation)
    if (original is None or original[2] is not None or original[3] is None
            or original[4:6] != (None, None) or original[6] != 'released'):
        raise DataflowError('FENCED', 'Result release lacks its original driver relation')
    if _legacy_relation(db, operation):
        # This fixed one-relation capability does not traverse dependencies,
        # interpret old body versions or grant physical reclamation authority.
        return _make(journal, operation, original, MappingProxyType({operation: None}), deadline)
    limits = db.execute("SELECT json_extract(document,'$.limits.max_artifacts'),"
                        "json_extract(document,'$.limits.max_control_bytes'),json_extract(document,'$.limits.memory_bytes') FROM runtime_identity").fetchone()
    # Each pending edge, visited entry, encoded scope and retained capability
    # coexists. Admit that worst-case bound before fetching edges or decoding.
    if any(type(value) is not int or value <= 0 for value in limits):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Typed release lacks its original finite resource bounds')
    workspace = min(limits[1], limits[2])
    maximum = min(16384, limits[0], max(0, (workspace - 4096) // 2048))
    if maximum < 1:
        raise DataflowError('BUDGET_EXCEEDED', 'Original result release has no dependency workspace')
    if 'materialized_release_scope' not in {row[1] for row in db.execute('PRAGMA table_info(runtime_artifact_closures)')}:
        db.execute('ALTER TABLE runtime_artifact_closures ADD COLUMN materialized_release_scope TEXT')
    size = db.execute('SELECT length(CAST(materialized_release_scope AS BLOB)) FROM runtime_artifact_closures '
                       'WHERE operation_id=?', (operation,)).fetchone()[0]
    if size is None:
        pending, scope = [(operation, None)], {}
        while pending:
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Original materialized release deadline exhausted')
            key, expected = pending.pop()
            if key in scope:
                if expected is not None and scope[key] != expected:
                    raise DataflowError('FENCED', 'Original dependency revision changed')
                continue
            row = db.execute('SELECT closure_revision,status FROM runtime_artifact_closures WHERE operation_id=?',
                             (key,)).fetchone()
            if row is None or row[1] not in ('complete','released') or expected is not None and row[0] != expected:
                raise DataflowError('FENCED', 'Result release lost a proved original dependency')
            if type(row[0]) is not int or row[0] < 1:
                raise DataflowError('UNKNOWN_EFFECT', 'Legacy closure has no proved release dependency revision')
            scope[key] = row[0]
            if len(scope) > maximum:
                raise DataflowError('BUDGET_EXCEEDED', 'Result release dependency scope exceeds original bound')
            edges = db.execute('SELECT dependency_id,dependency_revision FROM runtime_artifact_closure_dependencies '
                               'WHERE operation_id=? ORDER BY dependency_id LIMIT ?', (key, maximum + 1)).fetchall()
            if len(edges) + len(pending) + len(scope) > maximum * 2:
                raise DataflowError('BUDGET_EXCEEDED', 'Result release dependency traversal exceeds original bound')
            pending.extend(edges)
        raw = document(scope, min(limits[1], 4 * 1024**2)).decode()
        db.execute('UPDATE runtime_artifact_closures SET materialized_release_scope=? WHERE operation_id=?', (raw, operation))
    else:
        if size > min(limits[1], 4 * 1024**2) or 4096 + size * 32 > workspace:
            raise DataflowError('BUDGET_EXCEEDED', 'Original result release scope exceeds its bound')
        raw = db.execute('SELECT materialized_release_scope FROM runtime_artifact_closures WHERE operation_id=?',
                         (operation,)).fetchone()[0]
        scope = json.loads(raw)
        if (type(scope) is not dict or not 1 <= len(scope) <= maximum or operation not in scope
                or any(type(k) is not str or len(k) > 128 or type(v) is not int or v < 1 for k, v in scope.items())):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original materialized dependency scope is malformed')
    return _make(journal, operation, original, MappingProxyType(scope), deadline)


def validate(journal, db, authority, *, operation=None, reference=None, bounds=None):
    if (type(authority) is not MaterializedReleaseAuthority or authority._token is not _TOKEN
            or authority._journal is not journal):
        raise DataflowError('FENCED', 'Materialized release requires its original local journal capability')
    if time.monotonic() >= authority._deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Original materialized release deadline exhausted')
    journal._check_maintenance_deadline()
    if _root(db, authority._root) != authority._original:
        raise DataflowError('FENCED', 'Materialized release changed its original root/owner/operation')
    if authority._scope == {authority._root: None}:
        if (operation not in (None, authority._root) or reference is not None
                or not _legacy_relation(db, authority._root)):
            raise DataflowError('FENCED', 'Legacy release only retires its original relation')
        return authority
    size = db.execute('SELECT length(CAST(materialized_release_scope AS BLOB)) FROM runtime_artifact_closures '
                       'WHERE operation_id=?', (authority._root,)).fetchone()[0]
    encoded = document(dict(authority._scope), 4 * 1024**2).decode()
    if size != len(encoded.encode()) or db.execute('SELECT materialized_release_scope FROM runtime_artifact_closures '
            'WHERE operation_id=?', (authority._root,)).fetchone()[0] != encoded:
        raise DataflowError('FENCED', 'Materialized release dependency proof changed')
    if operation is not None:
        if operation not in authority._scope or db.execute('SELECT closure_revision FROM runtime_artifact_closures '
                'WHERE operation_id=?', (operation,)).fetchone() != (authority._scope[operation],):
            raise DataflowError('FENCED', 'Materialized release cannot cross its proved closure scope')
    if reference is not None:
        from .owned_content_facts import _retiring_version, reference_identity
        version = _retiring_version(db, reference, operation, bounds)
        member = (operation, reference_identity(reference), identity(version))
        if authority._member != member:
            raise DataflowError('FENCED', 'Materialized release changed its original member/body version')
    return authority


def for_member(journal, db, authority, operation, reference, bounds):
    from .owned_content_facts import _retiring_version, reference_identity
    validate(journal, db, authority, operation=operation)
    if authority._scope[operation] is None:
        raise DataflowError('FENCED', 'Legacy relation cannot authorize physical body reclamation')
    version = _retiring_version(db, reference, operation, bounds)
    return _make(journal, authority._root, authority._original, authority._scope, authority._deadline,
                 (operation, reference_identity(reference), identity(version)))


@contextmanager
def reclamation_guard(journal, fence, authority, reference, operation, bounds):
    if (fence is None) == (authority is None):
        raise DataflowError('FENCED', 'Owned reclamation requires exactly one original cleanup authority')
    with journal.execution_guard(fence) if authority is None else journal._transaction() as db:
        if authority is not None:
            validate(journal, db, authority, operation=operation, reference=reference, bounds=bounds)
        yield db
        if authority is not None:
            validate(journal, db, authority, operation=operation, reference=reference, bounds=bounds)
