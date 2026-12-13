"""Host-only delegation receipts. Execution state lives solely with the run or workflow."""
from contextlib import contextmanager, closing
import json
import os
from pathlib import Path
import secrets
import sqlite3
import time

from demiflow.forge.host_partition import location
from demiflow.forge.io import ensure_directory, no_symlinks
from demiflow.forge.platform import bounded_json
from demiflow.forge.schema import ForgeError


def directory():
    path = location() / 'operations'
    no_symlinks(path)
    if path.exists() and (path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077):
        raise PermissionError('Operations directory must be private to the host')
    return path


@contextmanager
def _database(*, create=False, write=False):
    path = directory() / 'delegations.sqlite'
    if create:
        ensure_directory(path.parent)
        directory()
    no_symlinks(path)
    if not create and not path.exists():
        yield None
        return
    mode = 'rwc' if create else 'rw' if write else 'ro'
    with closing(sqlite3.connect(path.as_uri() + '?mode=' + mode, uri=True, timeout=3)) as db, db:
        if create:
            db.execute('CREATE TABLE IF NOT EXISTS grants (root TEXT, kind TEXT, target TEXT, '
                       'active INTEGER, host TEXT, receipt TEXT, PRIMARY KEY(root,kind,target))')
            db.execute('CREATE INDEX IF NOT EXISTS watching ON grants(host, active)')
        if create or write:
            db.execute('BEGIN IMMEDIATE')
        yield db


def _key(root, kind, target):
    return (str(Path(root).absolute()), kind, target)


def _get(db, key):
    if db is not None:
        row = db.execute('SELECT receipt FROM grants WHERE root=? AND kind=? AND target=?', key).fetchone()
        if row:
            return json.loads(row[0])
    return None


def _save(db, grant):
    if grant['status'] != 'watching':
        grant.pop('binding', None)
    db.execute('INSERT OR REPLACE INTO grants VALUES(?,?,?,?,?,?)',
               (*_key(grant['root'], grant['kind'], grant['target']), grant['status'] == 'watching',
                grant['host'], bounded_json(grant, 65536).decode()))


def public(grant):
    if grant is None:
        return {'status': 'none'}
    result = {k: v for k, v in grant.items() if k not in {'binding', 'root'}}
    if result['status'] == 'watching' and result['expires_at'] <= time.time():
        result['status'] = 'expired'
    return result


def read(root, kind, target):
    with _database() as db:
        return public(_get(db, _key(root, kind, target)))


def watching(host):
    with _database() as db:
        if db is None:
            return []
        return [json.loads(row[0]) for row in db.execute(
            'SELECT receipt FROM grants WHERE host=? AND active=1 LIMIT 128', (host,))]


def issue(root, kind, target, *, attempt, digest, host, binding, expires_in, max_resumes, reconcile):
    if (type(attempt) is not int or not 1 <= attempt <= 32 or type(expires_in) is not int
            or not 1 <= expires_in <= 86400 or type(max_resumes) is not int or not 0 <= max_resumes <= 3
            or type(reconcile) is not bool or not (max_resumes or reconcile)):
        raise ForgeError('Invalid expiry, attempt or supervision allowance', code='invalid_request')
    now = time.time()
    key = _key(root, kind, target)
    with _database(create=True) as db:
        old = _get(db, key)
        if public(old)['status'] == 'watching':
            if (old['host'], old['attempt'], old['digest'], old['binding'], old['max_resumes'],
                old['reconcile'], old['expires_in']) != (host, attempt, digest, binding, max_resumes,
                                                       reconcile, expires_in):
                raise ForgeError('Revoke the existing delegation before changing its scope', code='conflict')
            return public(old)
        if db.execute('SELECT count(*) FROM grants WHERE active=1 AND host=?', (host,)).fetchone()[0] >= 128:
            raise ForgeError('Active supervision limit reached', code='resource_limit')
        grant = dict(root=key[0], kind=kind, target=target, attempt=attempt, digest=digest, host=host,
                     subject=os.getuid(), binding=binding, id=secrets.token_hex(16), issued_at=now,
                     expires_in=expires_in, expires_at=now + expires_in, reconcile=reconcile,
                     max_resumes=max_resumes, remaining=max_resumes, status='watching',
                     initial_attempt=attempt, last_action=None, next_at=now, reason=None)
        _save(db, grant)
        return public(grant)


def update(root, kind, target, grant_id, *, attempt, **changes):
    with _database(write=True) as db:
        grant = _get(db, _key(root, kind, target))
        if (not grant or grant['id'] != grant_id or grant['attempt'] != attempt
                or grant['status'] != 'watching'):
            raise ForgeError('Delegation changed', code='conflict')
        grant.update(changes, updated_at=time.time())
        _save(db, grant)
        return public(grant)


def stop(root, kind, target, attempt):
    """Called only by the authorised owner. A late stop never follows an attempt."""
    if read(root, kind, target)['status'] != 'watching':
        return False
    with _database(write=True) as db:
        grant = _get(db, _key(root, kind, target))
        if grant and grant['attempt'] == attempt and grant['status'] == 'watching':
            grant.update(status='stopped', updated_at=time.time(), reason='cancel_requested')
            _save(db, grant)
            return True
    return False


def require_reconciliation(ticket, root, kind, target, attempt):
    if ticket is None:
        return
    current = read(root, kind, target)
    if (current.get('id') != ticket or current['status'] != 'watching'
            or current['attempt'] != attempt or current.get('pending') != 'reconcile'):
        raise ForgeError('Reconciliation permission changed', code='conflict')


@contextmanager
def admission(ticket, root, kind, target, attempt, digest, action):
    """Serialize final admission with revocation. No host DB on the ordinary execution path.

    Persist intent before entering the owner's CAS. A crash between the two durable stores
    leaves an unresolved intent, never a credit that can automatically be spent again.
    """
    if ticket is None:
        yield
        return
    key = _key(root, kind, target)
    with _database(write=True) as db:
        grant = _get(db, key)
        if (action not in {'resume', 'start', 'reconcile'} or not grant or grant['id'] != ticket or grant['attempt'] != attempt
                or grant['digest'] != digest or public(grant)['status'] != 'watching'
                or grant.get('pending') or grant['next_at'] > time.time()
                or (action == 'resume' and not grant['remaining'])
                or (action == 'start' and grant.get('prepared') != attempt)
                or (action == 'reconcile' and not grant['reconcile'])):
            raise ForgeError('Delegation unavailable for this operation', code='conflict')
        grant.update(pending=action, action_id=secrets.token_hex(16), source_attempt=attempt,
                     updated_at=time.time())
        _save(db, grant)
        db.commit()
        db.execute('BEGIN IMMEDIATE')
        if _get(db, key) != grant or time.time() >= grant['expires_at']:
            raise ForgeError('Delegation was revoked or expired', code='conflict')
        # Child reconciliation can wait on other project locks and inspection processes.
        # It may not hold the host writer lock or replace a concurrent stop/revocation.
        if action == 'reconcile':
            db.commit()
        yield
        if action == 'reconcile':
            db.execute('BEGIN IMMEDIATE')
            if _get(db, key) != grant:
                return
        grant.update(pending=None, last_action=action, updated_at=time.time(), reason=None)
        if action == 'resume':
            grant.update(attempt=attempt + 1, remaining=grant['remaining'] - 1,
                         prepared=attempt + 1 if kind == 'run' else None)
        if action == 'start':
            grant['prepared'] = None
        _save(db, grant)
