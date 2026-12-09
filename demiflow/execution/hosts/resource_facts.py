"""Bounded resource projections borrowed by the original journal transaction.

Only this resource owner interprets its tables. No function starts, commits or
retains the caller's transaction, or performs a physical/provider observation.
"""
import json
import sqlite3
from types import MappingProxyType

from demiflow.resources.contracts import MAX_DOCUMENT_BYTES, ResourceError, ResourceScope, identifier, validate_observation
from demiflow.execution.contracts.dataflow import Bounds
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import json_metadata_memory_bound, admit_workspace


def _namespace(db):
    present = tuple(row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
        "('resource_scopes','resource_allocations') LIMIT 2"))
    if not present:
        return False
    if len(present) != 2:
        raise ResourceError('ARTIFACT_MISMATCH', 'Original resource namespace is incomplete')
    return True


def _limits(bounds):
    if type(bounds) is not Bounds:
        raise ResourceError('INVALID_SPEC', 'Resource facts require the original Bounds')
    return min(MAX_DOCUMENT_BYTES, bounds.max_control_bytes, bounds.max_state_bytes)


def _admit(bounds, size):
    try:
        admit_workspace(size, bounds)
    except DataflowError as error:
        raise ResourceError('QUOTA_EXCEEDED', 'Resource fact workspace exceeds its original budget') from error


def _shape(kind, size, maximum):
    if kind != 'text' or type(size) is not int or size < 0:
        raise ResourceError('ARTIFACT_MISMATCH', 'Original resource fact is not text')
    if size > maximum:
        raise ResourceError('QUOTA_EXCEEDED', 'Original resource fact exceeds its byte budget')


def _cell(column, maximum):
    # Fixed internal column names only; bound before SQLite returns any body.
    return f'substr(CAST({column} AS BLOB),1,{maximum + 1})'


def _text(raw, maximum):
    if type(raw) is not bytes or len(raw) > maximum:
        raise ResourceError('ARTIFACT_MISMATCH', 'Original resource fact changed during its snapshot')
    try:
        return raw.decode('utf-8')
    except UnicodeError as error:
        raise ResourceError('ARTIFACT_MISMATCH', 'Original resource fact is not UTF-8') from error


def _identifier(raw):
    value = _text(raw, 256)
    identifier(value)
    return value


def _schema_error(error):
    return ResourceError('ARTIFACT_MISMATCH', 'Original resource namespace or observation is invalid')


def read_worker_resource_fact(db, *, allocation_id, bounds):
    """Return one immutable resource fact, or None only for absent allocation."""
    identifier(allocation_id)
    maximum = _limits(bounds)
    try:
        if not _namespace(db):
            return None
        fields = ('a.document','s.document','a.scope_id','a.phase','a.cleanup','s.run_id','s.state')
        sizes = db.execute('SELECT '+','.join('typeof('+c+'),length(CAST('+c+' AS BLOB))' for c in fields)+
            ' FROM resource_allocations a '
            'LEFT JOIN resource_scopes s ON s.scope_id=a.scope_id WHERE a.allocation_id=?',
            (allocation_id,)).fetchone()
        if sizes is None:
            return None
        _shape(*sizes[:2], maximum)
        _shape(*sizes[2:4], maximum)
        for offset in range(4, len(sizes), 2):
            _shape(*sizes[offset:offset+2], 256)
        # Raw UTF-8, decoded trees, validator copies and the retained projection
        # coexist. This format ceiling is charged before fetching either body.
        _admit(bounds, 8192 + 4 * sum(json_metadata_memory_bound(n) + 4*n for n in sizes[1:4:2]))
        columns = ','.join(_cell(c, maximum if c.endswith('document') else 256) for c in
            ('a.scope_id','a.phase','a.cleanup','a.document','s.run_id','s.state','s.document'))
        row = db.execute('SELECT '+columns+' FROM resource_allocations a '
            'LEFT JOIN resource_scopes s ON s.scope_id=a.scope_id WHERE a.allocation_id=?',
            (allocation_id,)).fetchone()
        if row is None:
            raise ResourceError('ARTIFACT_MISMATCH', 'Allocation disappeared from the original snapshot')
        scope_id, phase, cleanup = (_identifier(v) for v in row[:3])
        run_id, state = (_identifier(v) for v in row[4:6])
        observed = validate_observation(json.loads(_text(row[3], maximum)))
        scope = ResourceScope(**json.loads(_text(row[6], maximum)))
        if (scope.scope_id != scope_id or scope.run_id != run_id
                or observed['allocation_id'] != allocation_id
                or observed['phase'] != phase or observed['cleanup'] != cleanup
                or state not in ('OPEN','CLOSING','CLOSED')):
            raise ResourceError('ARTIFACT_MISMATCH', 'Resource scope and observation identities differ')
        evidence = observed.get('evidence_ref')
        confirmed = cleanup == 'CONFIRMED'
        evidence = evidence if confirmed and evidence and not evidence.startswith('never-spawned:') else None
        verification = observed.get('unit_exit_verification')
        if verification is not None:
            from demiflow.resources.contracts import validate_unit_exit_verification
            spec = db.execute('SELECT typeof(spec_hash),length(CAST(spec_hash AS BLOB)),'
                              'substr(CAST(spec_hash AS BLOB),1,65) FROM resource_allocations '
                              'WHERE allocation_id=?', (allocation_id,)).fetchone()
            _shape(spec[0], spec[1], 64)
            verification = validate_unit_exit_verification(verification, bounds=bounds,
                run_id=run_id, scope_id=scope_id, allocation_id=allocation_id,
                boot_id=observed.get('boot_id'), spec_hash=_text(spec[2],64))
            if not confirmed or verification['exit_evidence_ref'] != evidence:
                raise ResourceError('ARTIFACT_MISMATCH', 'Whole-unit verification lacks its original exit evidence')
        return MappingProxyType(dict(schema='demiflow.worker_resource_fact.v1',
            allocation_id=allocation_id, scope_id=scope_id, run_id=run_id,
            authority_ref=scope.authority_ref, scope_open=state == 'OPEN',
            provider_uid=observed.get('provider_uid'), boot_id=observed.get('boot_id'),
            running=phase == 'RUNNING' and not confirmed, cleanup_confirmed=confirmed,
            exit_evidence_ref=evidence, unit_exit_verification=verification))
    except ResourceError as error:
        if error.code == 'INVALID_SPEC':
            raise _schema_error(error) from error
        raise
    except (ValueError, TypeError, KeyError, RecursionError, sqlite3.DatabaseError) as error:
        raise _schema_error(error) from error


def _sender_column(db):
    # Fixed engine table has a bounded schema; no list of arbitrary names.
    for index, row in enumerate(db.execute('PRAGMA table_info(resource_allocations)')):
        if index >= 64:
            raise ResourceError('ARTIFACT_MISMATCH', 'Resource allocation schema exceeds its fixed bound')
        if row[1] == 'request_sender':
            return True
    return False


def bind_request_sender_fact(db, *, allocation_id, document, bounds):
    """Fix an opaque sender once in the caller's fenced write transaction."""
    identifier(allocation_id)
    maximum = min(4096, _limits(bounds))
    if type(document) is not str:
        raise ResourceError('INVALID_SPEC', 'Sender document must be original JSON text')
    if len(document) > maximum:
        raise ResourceError('QUOTA_EXCEEDED', 'Sender document exceeds its byte budget')
    _admit(bounds, 8192 + 12*len(document))
    if len(document.encode('utf-8')) > maximum:
        raise ResourceError('QUOTA_EXCEEDED', 'Sender document exceeds its UTF-8 byte budget')
    if not db.in_transaction:
        raise ResourceError('FENCED', 'Sender binding requires the original write transaction')
    try:
        if not _namespace(db) or db.execute('SELECT 1 FROM resource_allocations WHERE allocation_id=?',
                                           (allocation_id,)).fetchone() is None:
            raise ResourceError('FENCED', 'Sender has no original allocation')
        if not _sender_column(db):
            db.execute('ALTER TABLE resource_allocations ADD COLUMN request_sender TEXT')
        kind, size = db.execute('SELECT typeof(request_sender),length(CAST(request_sender AS BLOB)) '
            'FROM resource_allocations WHERE allocation_id=?', (allocation_id,)).fetchone()
        if kind != 'null':
            _shape(kind, size, maximum)
            prior, = db.execute('SELECT '+_cell('request_sender', maximum)+
                ' FROM resource_allocations WHERE allocation_id=?', (allocation_id,)).fetchone()
            if _text(prior, maximum) != document:
                raise ResourceError('FENCED', 'Original allocation sender is already fixed')
            return False
        db.execute('UPDATE resource_allocations SET request_sender=? WHERE allocation_id=?',
                   (document, allocation_id))
        return True
    except sqlite3.DatabaseError as error:
        raise _schema_error(error) from error


def request_sender_facts_page(db, *, after='', limit=32, bounds):
    """Read a bounded keyset page; only an explicit empty page ends the scan."""
    maximum = min(4096, _limits(bounds))
    if after != '':
        identifier(after)
    if type(after) is not str or type(limit) is not int or not 1 <= limit <= 32:
        raise ResourceError('INVALID_SPEC', 'Invalid resource sender page cursor or limit')
    try:
        if not _namespace(db) or not _sender_column(db):
            return MappingProxyType(dict(available=False, items=(), next_after=None))
        items, retained, encoded = [], 8192, 0
        while len(items) < limit:
            row = db.execute('SELECT typeof(allocation_id),length(CAST(allocation_id AS BLOB)),'
                'typeof(request_sender),length(CAST(request_sender AS BLOB)) '
                'FROM resource_allocations WHERE request_sender IS NOT NULL AND allocation_id>? '
                'ORDER BY allocation_id LIMIT 1', (after,)).fetchone()
            if row is None:
                break
            _shape(*row[:2], 256)
            _shape(*row[2:], maximum)
            retained += 1024 + 8*(row[1]+row[3])
            encoded += row[1] + row[3]
            if encoded > bounds.max_control_bytes:
                raise ResourceError('QUOTA_EXCEEDED', 'Sender page exceeds its original control budget')
            _admit(bounds, retained)
            raw = db.execute('SELECT '+_cell('allocation_id',256)+','+_cell('request_sender',maximum)+
                ' FROM resource_allocations WHERE request_sender IS NOT NULL AND allocation_id>? '
                'ORDER BY allocation_id LIMIT 1', (after,)).fetchone()
            if raw is None:
                raise ResourceError('ARTIFACT_MISMATCH', 'Sender page changed during its snapshot')
            key, value = _identifier(raw[0]), _text(raw[1], maximum)
            if key <= after:
                raise ResourceError('ARTIFACT_MISMATCH', 'Sender cursor did not advance')
            items.append(MappingProxyType(dict(allocation_id=key, document=value)))
            after = key
        return MappingProxyType(dict(available=True, items=tuple(items),
                                     next_after=after if items else None))
    except sqlite3.DatabaseError as error:
        raise _schema_error(error) from error


def require_gc_resource_cleanup(db):
    """Check only the original resource cleanup gate in the borrowed snapshot."""
    try:
        if not _namespace(db):
            return
        invalid = db.execute("SELECT 1 FROM resource_allocations a LEFT JOIN resource_scopes s "
            "ON s.scope_id=a.scope_id WHERE s.scope_id IS NULL OR typeof(a.cleanup)!='text' "
            "OR a.cleanup!='CONFIRMED' OR s.state NOT IN ('OPEN','CLOSING','CLOSED') "
            "OR s.state IS NULL LIMIT 1").fetchone()
        if invalid:
            raise ResourceError('CLEANUP_UNCONFIRMED', 'Original resource cleanup remains unconfirmed')
    except sqlite3.DatabaseError as error:
        raise _schema_error(error) from error
