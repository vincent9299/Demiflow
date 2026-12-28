"""Bounded read-only access to a run journal for hosts.

``RunJournal`` is the writer's object: it may initialize schema, hold a writer
connection and wait five seconds for a lock. A host answering a GET over a
possibly old, large or hostile run directory needs the opposite, so hosts used
to open ``run.sqlite`` themselves and query engine tables directly. This module
owns those queries instead, next to the schema they depend on.

The open_journal / read_run path entries guarantee:
  * the file is opened ``mode=ro``; no schema is created and nothing is written;
  * a symlink anywhere in the journal path, a non-regular file or a journal
    above ``JOURNAL_BYTES`` is refused before SQLite sees it;
  * the default lock wait is one second;
  * documents are bounded in SQL before they reach Python.

Paging, cursors, response budgets, permissions and error-code presentation stay
with the host. Failures raise ``RunReadError``; its ``code`` is one of
``invalid_request``, ``not_found``, ``resource_limit``, ``conflict`` or ``None`` (rejected).

The SQL was moved from ``workbench/runs/view.py``, ``storage.py``, ``domain.py``
and ``requests.py`` without changing what it selects or how it is bounded.
"""

from demiflow.execution.contracts.errors import PublicationMismatch
_STREAM_LANCE_SCHEMA = 'demiflow.stream_lance.v3'
from contextlib import closing, contextmanager
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import stat
import time

from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES, RecoveryContractError, identifier
from demiflow.execution.contracts.recovery_contract import document as _checked_document
from demiflow.execution.journal.run_journal import OBSERVATION_COUNT, _node_document, _node_key

__all__ = ['JOURNAL_BYTES', 'RunReadError', 'RunReader', 'open_journal', 'read_run',
           'storage_snapshot', 'observe_storage']

JOURNAL_BYTES = 64 * 1024**2
_MANIFEST_BYTES = 8 * 1024**2
_STATE_BYTES = 65536
_OBSERVATION_RECORD_BYTES = 8192
_OUTPUT_KINDS = ('intent', 'receipt', 'recovered', 'stage_commit', 'stage_recovered',
                 'result', 'recovered_result', 'failed')
_STATE_PROJECTION = ('attempt', 'revision', 'status', 'execution_stopped', 'cleanup',
                     'usage_complete', 'launch_phase', 'stop_phase')
_SUMMARY_FIELDS = ('state', 'rows_input', 'rows_output', 'calls', 'errors', 'elapsed_s',
                   'timing_scope')
_SUMMARY_SCOPE = ('plan_id', 'dag_id', 'plan_revision', 'occurrence_id')
_PAGE_SCOPE = ('plan_id', 'dag_id', 'plan_revision')

# Preparation may create these original schemas before it has executable work.
# Every nonempty execution/ownership table prevents reclaiming that directory.
_PREPARATION_EMPTY_TABLES = frozenset({
    'stages', 'activities', 'resets', 'completion', 'action_events', 'node_observations',
    'runtime_identity', 'runtime_owner', 'runtime_actions', 'runtime_effects',
    'runtime_dataflow_recovery', 'runtime_dataflow_staging', 'runtime_dataflow_objects',
    'runtime_dataflow_gc_protocol', 'runtime_dataflow_gc', 'runtime_dataflow_settlements',
    'runtime_artifacts', 'runtime_object_roots', 'runtime_sources', 'runtime_commits',
    'runtime_receipts', 'runtime_budgets', 'runtime_reservations', 'artifact_owner',
    'runtime_worker_bindings',
    'runtime_artifact_closures', 'runtime_artifact_closure_members', 'runtime_artifact_closure_dependencies',
    'runtime_artifact_scopes',
    'runtime_artifact_scope_producers', 'runtime_artifact_scope_members',
    'runtime_artifact_scope_roots', 'forge_action_reservations', 'control_events',
})
_PREPARATION_TABLES = _PREPARATION_EMPTY_TABLES | {
    'manifest', 'execution_state', 'attempts', 'runtime_summary',
    'runtime_storage', 'runtime_reservation_count', 'runtime_kernel_spill_revision'}


# A control document is stored as TEXT. Casting to BLOB makes substr count bytes, so the
# budget holds before the value reaches Python; the CASE keeps the storage-class check that
# the cast alone would erase. Anything that is not TEXT comes back as NULL and is refused.
_TEXT_BYTES = "CASE WHEN typeof(document)='text' THEN substr(CAST(document AS BLOB),1,?) END"


def _text_column(column, maximum):
    # SQL names/expressions are fixed by this module, never supplied by hosts.
    return (f"CASE WHEN typeof({column})='text' AND "
            f"length(CAST({column} AS BLOB))<={maximum} THEN {column} END")


def _json_column(column, maximum, *, nullable=False):
    missing = f"WHEN {column} IS NULL THEN NULL " if nullable else ''
    return (f"CASE WHEN typeof({column})='text' THEN "
            f"substr(CAST({column} AS BLOB),1,{maximum + 1}) "
            + missing + "ELSE X'00' END")


def _integer_column(column):
    return f"CASE WHEN typeof({column})='integer' THEN {column} END"


def _projection(fields, maximum):
    value = 'json_object(' + ','.join("'" + key + "'," + expression
                                    for key, expression in fields) + ')'
    return _json_column(value, maximum)


def _read_projection(raw, maximum):
    if type(raw) is not bytes or len(raw) > maximum:
        raise RunReadError('Journal projection exceeds byte budget', code='resource_limit')
    return _bounded_object(raw)


class RunReadError(RecoveryContractError):
    """A bounded journal read was refused; code selects host presentation.

    requires_recovery identifies an abandoned SQLite rollback transaction.
    Read-only inspection never repairs it; explicit control may use the
    journal owner to recover readability before applying its usual checks.
    """

    def __init__(self, message, *, code=None, requires_recovery=False):
        super().__init__(message)
        self.code = code
        self.requires_recovery = requires_recovery


def _compact(value, maximum):
    """Canonical compact JSON, bounded while encoding (same bytes hosts hashed before)."""
    output = bytearray()
    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True, separators=(',', ':'),
                               allow_nan=False)
    for part in encoder.iterencode(value):
        encoded = part.encode('utf-8')
        if len(output) + len(encoded) > maximum:
            raise RunReadError('Journal projection exceeds byte budget', code='resource_limit')
        output.extend(encoded)
    return bytes(output)


def _check_attempt(attempt):
    if attempt is not None and (type(attempt) is not int or not 1 <= attempt <= 32):
        raise RunReadError('Invalid attempt', code='invalid_request')


def _check_integer(value, minimum, maximum, name):
    if type(value) is not int or not minimum <= value <= maximum:
        raise RunReadError('Invalid ' + name, code='invalid_request')


def _journal_rollback_required():
    return RunReadError(
        'Run journal has an interrupted transaction awaiting SQLite rollback. '
        'Read-only inspection leaves it unchanged; use explicit run reconciliation '
        'to recover journal readability before inspecting it again.',
        code='conflict', requires_recovery=True)


def open_journal(directory, *, timeout=1.0, max_bytes=JOURNAL_BYTES, cached_statements=None):
    """Open ``<directory>/run.sqlite`` read-only under the host read policy.

    The caller owns the connection and must close it. Prefer :func:`read_run`.
    """
    path = Path(directory) / 'run.sqlite'
    for part in (path, *path.parents):
        if part.is_symlink():
            raise RunReadError('Symlink in run journal path: ' + str(part))
    if not path.is_file() or path.stat().st_size > max_bytes:
        raise RunReadError('Run journal unavailable or exceeds budget')
    before = path.stat(follow_symlinks=False)
    options = {} if cached_statements is None else {'cached_statements': cached_statements}
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=timeout, **options)
    try:
        db.execute('PRAGMA cache_size=-2048')
        after = path.stat(follow_symlinks=False)
        if (not stat.S_ISREG(after.st_mode) or after.st_size > max_bytes
                or (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino)
                or any(part.is_symlink() for part in (path, *path.parents))):
            raise RunReadError('Run journal identity changed while opening')
    except BaseException as exc:
        db.close()
        if getattr(exc, 'sqlite_errorname', None) == 'SQLITE_READONLY_ROLLBACK':
            raise _journal_rollback_required() from exc
        raise
    return db


@contextmanager
def read_run(directory, *, timeout=1.0, deadline=None, transaction=True, cached_statements=None):
    """One short read transaction over a journal, as a :class:`RunReader`.

    ``deadline`` (``time.monotonic()`` value) interrupts a long statement.
    """
    if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise RunReadError('Invalid read deadline', code='invalid_request')
    path = Path(directory) / 'run.sqlite'
    try:
        identity = path.stat(follow_symlinks=False)
    except OSError as exc:
        raise RunReadError('Run journal unavailable') from exc
    with closing(open_journal(directory, timeout=timeout, cached_statements=cached_statements)) as db:
        opened = path.stat(follow_symlinks=False)
        if (opened.st_dev, opened.st_ino) != (identity.st_dev, identity.st_ino):
            raise RunReadError('Run journal identity changed while opening')
        if deadline is not None:
            db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        try:
            if transaction:
                db.execute('BEGIN')
            yield RunReader(db)
        except sqlite3.OperationalError as exc:
            if getattr(exc, 'sqlite_errorname', None) == 'SQLITE_READONLY_ROLLBACK':
                raise _journal_rollback_required() from exc
            raise
        after = path.stat(follow_symlinks=False)
        if (not stat.S_ISREG(after.st_mode) or after.st_size > JOURNAL_BYTES
                or (after.st_dev, after.st_ino) != (identity.st_dev, identity.st_ino)
                or any(part.is_symlink() for part in (path, *path.parents))):
            raise RunReadError('Run journal identity changed while reading')


def read_run_call_evidence(directory, run_id, reference, *, deadline=None):
    """Return one stored model document from the selected managed run."""
    from demiflow.operator_llm.call_ref import PromptRecordRef

    ref = PromptRecordRef.from_dict(reference)
    if (type(ref.journal_path) is not str or not 1 <= len(ref.journal_path) <= 4096
            or type(ref.request_id) is not str or not 1 <= len(ref.request_id) <= 4096
            or ref.kind not in ('request', 'response', 'error')
            or type(ref.attempt) is not int or not 1 <= ref.attempt <= 64):
        raise RunReadError('Invalid call evidence reference', code='invalid_request')
    root = Path(directory).absolute()
    if root / ref.journal_path != root / 'run.sqlite':
        raise RunReadError('Evidence is not a declared bounded resource of this run', code='invalid_request')
    cutoff = time.monotonic() + 5
    with read_run(root, deadline=cutoff if deadline is None else min(deadline, cutoff)) as reader:
        if reader.manifest_identity()['run_id'] != run_id:
            raise RunReadError('Evidence belongs to a different run', code='invalid_request')
        from .request_history import HistoryPosition
        from .request_history_read import read_attempt_component
        return json.loads(read_attempt_component(reader.db,
            HistoryPosition(ref.journal_path, ref.request_id, ref.attempt), ref.kind, max_bytes=1024**2))


def fit_table_prefix(attempt, action_id):
    from demiflow.execution.contracts.recovery_contract import identity
    return 'fit-table-' + identity([attempt, action_id]) + '-'


class RunReader:
    """Typed reads over an open read-only journal connection.

    Methods never commit and never write. A table missing from an old journal
    is reported as absence (``None`` / ``False``), not as an error.
    """

    def __init__(self, db):
        self.db = db

    def iter_execution_commits(self, action_id, *, through_sequence=None):
        """One decoded original commit at a time in this caller-owned snapshot."""
        from contextlib import nullcontext
        from .commit_pages import iter_execution_commits
        return iter_execution_commits(action_id, through_sequence=through_sequence,
            connection=lambda: nullcontext(self.db),
            read_commit=lambda commit_id: _ReadonlyJournal._commit(self.db, commit_id), error=RunReadError)

    def fit_routes(self):
        """Original producer routes for an authorized stopped-run control operation."""
        if not self.has_table('runtime_sources'):
            return []
        rows = self.db.execute('SELECT ' + _TEXT_BYTES + """ FROM runtime_sources
            WHERE action_id >= 'fit-route-' AND action_id < 'fit-route-~'
            ORDER BY action_id LIMIT 1025""",(8193,)).fetchall()
        if len(rows) > 1024 or any(type(raw) is not bytes or len(raw)>8192 for raw, in rows):
            raise RunReadError("Fit maintenance routing exceeds budget")
        return [_bounded_object(raw) for raw, in rows]

    def fit_publication(self, run_id, parent, scope, commit_id):
        """Read the original model publication in this one journal snapshot."""
        if not self.has_table('runtime_commit_scopes'):
            return None
        row = self.db.execute('SELECT ' + _TEXT_BYTES + ' FROM runtime_identity LIMIT 1',
                              (MAX_DOCUMENT_BYTES + 1,)).fetchone()
        if (not row or type(row[0]) is not bytes or len(row[0]) > MAX_DOCUMENT_BYTES
                or _bounded_object(row[0]).get('run_id') != run_id):
            raise RunReadError('Training producer journal identity differs')
        row = self.db.execute('SELECT parent_action_id FROM runtime_commit_scopes WHERE scope_id=?',
                              (scope,)).fetchone()
        if not row or row[0] != parent:
            raise RunReadError('Training publication has no original parent scope')
        fact = _ReadonlyJournal._commit(self.db, commit_id)
        if not fact or fact['action_id'] != scope or fact['sequence'] != 1:
            raise RunReadError('Training publication commit identity differs')
        if fact['status'] != 'acked':
            return None
        if set(fact['receipts']) != {'model_manifest'}:
            raise RunReadError('Training publication receipt set differs')
        return fact['receipts']['model_manifest']

    def training_outputs(self, attempt, action_id):
        """Small attempt-scoped scoring-table facts, with no project/provider access."""
        _check_attempt(attempt)
        if not self.has_table('runtime_sources'):
            return None
        prefix = fit_table_prefix(attempt, action_id)
        rows = self.db.execute('SELECT ' + _TEXT_BYTES + """
            FROM runtime_sources WHERE action_id >= ? AND action_id < ?
            ORDER BY action_id LIMIT 9""", (8193, prefix, prefix + '~')).fetchall()
        if not rows:
            return None
        items = []
        for raw, in rows[:8]:
            if type(raw) is not bytes or len(raw) > 8192:
                raise RunReadError("Scoring provenance record exceeds budget")
            value = _bounded_object(raw)
            if value.get('attempt') != attempt or value.get('action_id') != action_id:
                raise RunReadError("Scoring provenance belongs to another action or attempt")
            items.append(value)
        return dict(models=items, has_more=len(rows)>len(items))

    def training_provenance(self, attempt, action_id, occurrence):
        """One bounded original version reference. Never opens weights or another project's index."""
        _check_attempt(attempt)
        if not self.has_table('runtime_sources'):
            return None
        from demiflow.execution.contracts.recovery_contract import identifier
        identifier(action_id)
        identifier(occurrence)
        def source(key):
            row = self.db.execute('SELECT ' + _TEXT_BYTES + ' FROM runtime_sources WHERE action_id=?',
                                  (MAX_DOCUMENT_BYTES + 1,key)).fetchone()
            if row is None:
                return None
            if type(row[0]) is not bytes or len(row[0]) > MAX_DOCUMENT_BYTES:
                raise RunReadError('Training provenance exceeds history read budget')
            return _bounded_object(row[0])
        selected = source(fit_table_prefix(attempt, action_id)+occurrence)
        if not selected:
            return None
        if (selected['attempt'],selected['action_id'],selected['occurrence']) != (attempt,action_id,occurrence):
            raise RunReadError('Training provenance scope differs')
        original = source(selected['provenance_id'])
        if not original or (original['instance'],original['manifest']) != (
                selected['instance'], selected['manifest_digest']):
            raise RunReadError('Original scoring-table ownership differs')
        result = dict(table=selected, provenance=original['provenance'])
        _compact(result, MAX_DOCUMENT_BYTES)
        return result

    def published_models(self):
        """Read bounded, sha256-verified model manifests committed by this run (never opens weights)."""
        from demiflow.execution.contracts.training import FitResult, ProjectObject
        from demiflow.execution.storage.model_store import local_path, open_regular_file

        entries = []
        seen = set()

        def record(action_id, occurrence, instance_id, fit_key, manifest_dict):
            key = (action_id, occurrence, instance_id)
            if key in seen or len(entries) >= 32:
                return
            seen.add(key)
            entries.append((action_id, occurrence, instance_id, fit_key, manifest_dict))

        if self.has_table('runtime_sources'):
            rows = self.db.execute(
                'SELECT ' + _TEXT_BYTES + " FROM runtime_sources WHERE json_extract(document, '$.schema')='demiflow.fit_consumption.v1' ORDER BY action_id LIMIT 33",
                (8193,),
            ).fetchall()
            if len(rows) > 32:
                raise RunReadError('Published model record count exceeds budget', code='resource_limit')
            for raw, in rows:
                if type(raw) is not bytes or len(raw) > 8192:
                    raise RunReadError('Published model record exceeds budget', code='resource_limit')
                val = _bounded_object(raw)
                if type(val.get('manifest')) is dict:
                    record(val.get('action'), val.get('occurrence'), val.get('instance'), val.get('fit_key'), val['manifest'])

        if self.has_table('runtime_commit_scopes') and self.has_table('runtime_commits'):
            scope_rows = self.db.execute(
                "SELECT scope_id, parent_action_id, " + _TEXT_BYTES.replace('document', 'declaration')
                + " FROM runtime_commit_scopes WHERE json_extract(declaration, '$.kind')='model_manifest' ORDER BY scope_id LIMIT 33",
                (8193,),
            ).fetchall()
            if len(scope_rows) > 32:
                raise RunReadError('Published model scope count exceeds budget', code='resource_limit')
            for scope_id, parent_action_id, raw_decl in scope_rows:
                if type(raw_decl) is not bytes or len(raw_decl) > 8192:
                    raise RunReadError('Model scope declaration exceeds budget', code='resource_limit')
                decl = _bounded_object(raw_decl)
                commit_row = self.db.execute(
                    "SELECT commit_id FROM runtime_commits WHERE action_id=? AND sequence=1 AND status='acked' LIMIT 1",
                    (scope_id,),
                ).fetchone()
                if not commit_row:
                    continue
                fact = _ReadonlyJournal._commit(self.db, commit_row[0])
                if not fact or fact.get('status') != 'acked':
                    continue
                receipt = (fact.get('receipts') or {}).get('model_manifest')
                data = (receipt or {}).get('data') if type(receipt) is dict else None
                if type(data) is dict and type(data.get('manifest')) is dict:
                    record(
                        parent_action_id,
                        decl.get('occurrence'),
                        data.get('instance') or decl.get('instance'),
                        data.get('fit_key'),
                        data['manifest'],
                    )

        models = []
        for action_id, occurrence, instance_id, fit_key, manifest_dict in entries:
            try:
                ref = ProjectObject.from_dict(manifest_dict)
                if ref.size_bytes > MAX_DOCUMENT_BYTES:
                    raise RunReadError('Published model manifest exceeds budget', code='resource_limit')
                with open_regular_file(local_path(ref.uri)) as stream:
                    raw_manifest = stream.read(MAX_DOCUMENT_BYTES + 1)
                if len(raw_manifest) != ref.size_bytes or hashlib.sha256(raw_manifest).hexdigest() != ref.sha256:
                    raise RunReadError('Published model manifest digest mismatch')
                fit_res = FitResult.from_dict(json.loads(raw_manifest.decode('utf-8')))
            except RunReadError:
                raise
            except (OSError, ValueError, TypeError, KeyError, RecoveryContractError) as exc:
                raise RunReadError('Failed to verify published model manifest: ' + str(exc)) from exc
            steps = {}
            for snap in fit_res.snapshots:
                steps[str(snap.step)] = {
                    'step': snap.step,
                    'model_format': snap.model_format,
                    'files': {
                        k: {'uri': obj.uri, 'sha256': obj.sha256, 'size_bytes': obj.size_bytes}
                        for k, obj in snap.files.items()
                    },
                }
            final_files = steps.get(str(fit_res.final_step), {}).get('files', {})
            models.append({
                'action_id': action_id,
                'occurrence': occurrence,
                'instance_id': fit_res.instance_id or instance_id,
                'fit_key': fit_res.fit_key or fit_key,
                'manifest_digest': ref.sha256,
                'manifest_uri': ref.uri,
                'final_step': fit_res.final_step,
                'files': final_files,
                'steps': steps,
            })
        _compact(models, MAX_DOCUMENT_BYTES)
        return models

    # -- shape -------------------------------------------------------------
    def tables(self, limit=33):
        _check_integer(limit, 1, len(_PREPARATION_TABLES) + 1, 'table limit')
        return {row[0] for row in self.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' LIMIT ?", (limit,))}

    def has_table(self, name):
        return self.db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (name,)).fetchone() is not None

    def has_rows(self, table):
        if table not in ('action_events', 'completion', 'stages', 'activities'):
            raise ValueError('Unsupported table')
        return self.has_table(table) and self.db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone() is not None

    def document(self, table, maximum):
        """The single JSON object document of a control table, or ``None`` if absent."""
        if table not in ('execution_state', 'manifest'):
            raise ValueError('Unsupported table')
        if not self.has_table(table):
            return None
        row = self.db.execute(f'SELECT {_TEXT_BYTES} FROM {table} LIMIT 1', (maximum + 1,)).fetchone()
        if not row:
            return None
        if not isinstance(row[0], bytes) or len(row[0]) > maximum:
            raise RunReadError('Journal control document exceeds budget', code='resource_limit')
        return _bounded_object(row[0])

    # -- identity and control state ----------------------------------------
    def manifest_identity(self):
        """Bounded sealed identity: ``root``, ``run_id``, ``digest``, ``format``.

        ``digest``/``format`` are ``None`` unless they are JSON strings of at
        most 64 bytes. The manifest itself is never loaded into Python.
        """
        size = self.db.execute('SELECT length(CAST(document AS BLOB)) FROM manifest LIMIT 1').fetchone()
        if not size or size[0] > _MANIFEST_BYTES:
            raise RunReadError('Run manifest exceeds native budget', code='resource_limit')
        row = self.db.execute(
            "SELECT json_type(document,'$.root'),substr(CAST(json_extract(document,'$.root') AS BLOB),1,4097),"
            "json_type(document,'$.run_id'),substr(CAST(json_extract(document,'$.run_id') AS BLOB),1,65),"
            "json_type(document,'$.digest'),substr(CAST(json_extract(document,'$.digest') AS BLOB),1,65),"
            "json_type(document,'$.format'),substr(CAST(json_extract(document,'$.format') AS BLOB),1,65) "
            'FROM manifest LIMIT 1').fetchone()

        def text(kind, raw, maximum=64):
            if kind != 'text' or not isinstance(raw, bytes) or len(raw) > maximum:
                return None
            return raw.decode('utf-8', 'replace')

        root, run_id = text(row[0], row[1], 4096), text(row[2], row[3])
        if ((root is None and row[0] not in (None, 'null'))
                or (run_id is None and row[2] not in (None, 'null'))):
            raise RunReadError('Invalid or oversized run identity')
        return dict(root=root, run_id=run_id, digest=text(row[4], row[5]), format=text(row[6], row[7]))

    def state(self, attempt=None):
        """``(state document, current attempt)``; a historical attempt reads ``attempts``."""
        _check_attempt(attempt)
        raw = self.db.execute(f'SELECT {_TEXT_BYTES} FROM execution_state LIMIT 1', (_STATE_BYTES + 1,)).fetchone()
        if not raw or not isinstance(raw[0], bytes) or len(raw[0]) > _STATE_BYTES:
            raise RunReadError('Invalid run state')
        current = _bounded_object(raw[0])
        if attempt is not None and current.get('attempt') is None:
            raise RunReadError('Historical journal has no attempt contract', code='invalid_request')
        if attempt is not None and attempt != current.get('attempt'):
            raw = self.db.execute(f'SELECT {_TEXT_BYTES} FROM attempts WHERE attempt=? LIMIT 1',
                                  (_STATE_BYTES + 1, attempt)).fetchone()
            if not raw or not isinstance(raw[0], bytes) or len(raw[0]) > _STATE_BYTES:
                raise RunReadError('Unknown attempt', code='not_found')
            return _bounded_object(raw[0]), current.get('attempt')
        return current, current.get('attempt')

    def attempt_state(self, attempt):
        """The recorded document of one attempt, or ``None`` when absent or oversized."""
        row = self.db.execute('SELECT substr(CAST(document AS BLOB),1,262145) FROM attempts WHERE attempt=? LIMIT 1', (attempt,)).fetchone()
        if not row or type(row[0]) is not bytes or len(row[0]) > 262144:
            return None
        try:
            return _bounded_object(row[0], characters=65536)
        except (ValueError, RecoveryContractError, UnicodeError):
            return None

    def state_projection(self, attempt=None):
        """``(selected, current)`` scalar control fields only; each at most 4 KiB."""
        _check_attempt(attempt)
        projection = 'json_object(' + ','.join(
            "'" + key + "',json_extract(document,'$." + key + "')" for key in _STATE_PROJECTION) + ')'

        def state(table, where='', parameters=()):
            # Table names and SQL come only from these two fixed branches.
            row = self.db.execute('SELECT length(CAST(document AS BLOB)), substr(CAST(' + projection +
                                  ' AS BLOB),1,4097) FROM ' + table + where + ' LIMIT 1', parameters).fetchone()
            if not row:
                raise RunReadError('Unknown attempt', code='not_found')
            if row[0] > _STATE_BYTES or len(row[1]) > 4096:
                raise RunReadError('Run context state exceeds budget', code='resource_limit')
            return json.loads(row[1])

        current = state('execution_state')
        selected = (current if attempt is None or attempt == current['attempt']
                    else state('attempts', ' WHERE attempt=?', (attempt,)))
        return selected, current

    def runtime_summary(self):
        """The managed-run summary document, or ``None`` for a pre-summary journal."""
        if not self.has_table('runtime_summary'):
            return None
        row = self.db.execute(f'SELECT {_TEXT_BYTES} FROM runtime_summary LIMIT 1', (_STATE_BYTES + 1,)).fetchone()
        if not row or not isinstance(row[0], bytes) or len(row[0]) > _STATE_BYTES:
            raise RunReadError('Runtime projection exceeds budget')
        return _bounded_object(row[0])

    # -- node observations ---------------------------------------------------
    def observations_supported(self):
        """False for the historical observation table without an ``attempt`` column."""
        return 'attempt' in {row[1] for row in self.db.execute('PRAGMA table_info(node_observations)')}

    def observation_revision(self, attempt):
        """``(revision, count, sequence_total)`` over identity/sequence rows.

        reserve_nodes adds sequence=0 membership. observe_nodes only updates when
        sequence increases, and terminal records cannot change. Hashing membership
        as well as every sequence detects additions, updates, removals and restored
        older metadata; it does not rely on a control-event or execution revision.
        """
        digest = hashlib.sha256()
        count = total = sequence_total = 0
        for row in self.db.execute(
                'SELECT ' + _text_column('action_id', 256) + ',' + _text_column('node_id', 256) +
                ',' + ','.join(_integer_column(key) for key in ('occurrence', 'sequence', 'terminal')) +
                ' FROM node_observations '
                'WHERE attempt=? ORDER BY action_id,node_id,occurrence LIMIT ?',
                (attempt, OBSERVATION_COUNT + 1)):
            count += 1
            if count > OBSERVATION_COUNT:
                raise RunReadError('Observation metadata count exceeds native budget', code='resource_limit')
            _node_key(*row[:3])
            if type(row[3]) is not int or not 0 <= row[3] < 2**63 or row[4] not in (0, 1):
                raise RunReadError('Invalid native observation version')
            sequence_total += row[3]
            raw = _compact(list(row), 1024)
            total += len(raw)
            if total > 1024**2:
                raise RunReadError('Observation version scan exceeds 1MiB', code='resource_limit')
            digest.update(raw)
            digest.update(b'\n')
        return 'o' + digest.hexdigest(), count, sequence_total

    @staticmethod
    def _selection(attempt, node_id, action_id):
        _check_integer(attempt, 1, 32, 'attempt')
        clauses, values = ['attempt=?'], [attempt]
        for key, value in (('node_id', node_id), ('action_id', action_id)):
            if value is not None:
                if type(value) is not str or not 1 <= len(value) <= 64:
                    raise RunReadError('Invalid ' + key, code='invalid_request')
                clauses.append(key + '=?')
                values.append(value)
        return clauses, values

    def observation_scope(self, attempt, *, node_id=None, action_id=None):
        """The single native plan scope of the selected rows, or ``None``.

        Comes only from persisted producer observations; mixed or partial scopes
        are not a scope.
        """
        clauses, values = self._selection(attempt, node_id, action_id)
        query = _projection([(name, "json_extract(document,'$." + name + "')")
                             for name in _PAGE_SCOPE], 1024)
        scopes = self.db.execute('SELECT DISTINCT ' + query + ' FROM node_observations WHERE ' +
                                 ' AND '.join(clauses) + ' LIMIT 2', values).fetchall()
        scopes = [_read_projection(raw, 1024) for raw, in scopes]
        if len(scopes) == 1 and all(value is not None for value in scopes[0].values()):
            scope = scopes[0]
            _node_document(dict(scope, occurrence_id='0' * 64, sequence=0, state='pending'))
            return scope
        return None

    def observation_rows(self, attempt, *, node_id=None, action_id=None, after=None, limit):
        """Validated full observation rows in key order; yields at most ``limit``.

        ``after`` is an exclusive ``(action_id, node_id, occurrence)`` position.
        Ask for one more than a page holds to learn whether more rows exist.
        """
        clauses, values = self._selection(attempt, node_id, action_id)
        _check_integer(limit, 1, OBSERVATION_COUNT + 1, 'observation limit')
        if after is not None:
            if type(after) not in (tuple, list) or len(after) != 3:
                raise RunReadError('Invalid observation position', code='invalid_request')
            try:
                _node_key(*after)
            except ValueError as exc:
                raise RunReadError('Invalid observation position', code='invalid_request') from exc
            clauses.append('(action_id,node_id,occurrence)>(?,?,?)')
            values.extend(after)
        sql = ('SELECT ' + _text_column('action_id', 256) + ',' + _text_column('node_id', 256) +
               ',' + _integer_column('occurrence') + ',' + _integer_column('sequence') +
               ',length(CAST(document AS BLOB)),' +
               _json_column('document', _OBSERVATION_RECORD_BYTES) + ' FROM node_observations WHERE ' +
               ' AND '.join(clauses) + ' ORDER BY action_id,node_id,occurrence LIMIT ?')
        values.append(limit)
        for action, node, occurrence, sequence, length, raw in self.db.execute(sql, values):
            _node_key(action, node, occurrence)
            if type(raw) is not bytes or length is None or length > _OBSERVATION_RECORD_BYTES:
                raise RunReadError('Observation exceeds native record budget', code='resource_limit')
            document = _bounded_object(raw)
            _node_document(document)
            if document['sequence'] != sequence:
                raise RunReadError('Observation document differs from its native sequence')
            yield dict(document, action_id=action, node_id=node, occurrence=occurrence, sequence=sequence)

    def observation_summaries(self, attempt, limit=65):
        """Scalar projection of observations, non-terminal first; no full documents."""
        _check_integer(attempt, 1, 32, 'attempt')
        _check_integer(limit, 1, 65, 'summary limit')
        fields = [(key, key) for key in ('action_id', 'node_id', 'occurrence')]
        fields += [(key, "json_extract(document,'$." + key + "')")
                   for key in _SUMMARY_FIELDS + _SUMMARY_SCOPE]
        query = 'SELECT ' + _projection(fields, _OBSERVATION_RECORD_BYTES)
        query += ' FROM node_observations WHERE attempt=? ORDER BY terminal,action_id,node_id,occurrence LIMIT ?'
        summaries = []
        for raw, in self.db.execute(query, (attempt, limit)):
            value = _read_projection(raw, _OBSERVATION_RECORD_BYTES)
            _node_key(*(value[key] for key in ('action_id', 'node_id', 'occurrence')))
            if any(value[key] is None for key in _SUMMARY_SCOPE):
                for key in _SUMMARY_SCOPE:
                    del value[key]
            checked = {key: item for key, item in value.items()
                       if key not in ('action_id', 'node_id', 'occurrence') and item is not None}
            _node_document(dict(checked, sequence=0))
            summaries.append(value)
        return summaries

    # -- action and control events -------------------------------------------
    def action_sequence(self, attempt):
        scope, args = (' WHERE attempt=?', (attempt,)) if self._modern_events() else ('', ())
        return self.db.execute('SELECT coalesce(max(sequence),0) FROM action_events' + scope, args).fetchone()[0]

    def output_facts(self, attempt, action_id):
        """``{attempt: {kind: (status, reference)}}`` newest first, up to ``attempt``.

        Only publication kinds are read, and only their status and result
        reference; arbitrary action values never leave SQLite.
        """
        _check_attempt(attempt)
        identifier(action_id)
        fields = [('attempt', 'attempt'), ('kind', 'kind'),
                  ('status', "json_extract(document,'$.status')"),
                  ('ref', "json_extract(document,'$.ref')")]
        query = ('SELECT ' + _projection(fields, MAX_DOCUMENT_BYTES) + ' '
                 'FROM action_events WHERE attempt<=? AND action_id=? AND kind IN (' +
                 ','.join('?' * len(_OUTPUT_KINDS)) + ') ORDER BY attempt DESC,sequence DESC LIMIT 257')
        candidates = {}
        total = 0
        for count, (raw,) in enumerate(self.db.execute(query, (attempt, action_id, *_OUTPUT_KINDS)), 1):
            total += len(raw)
            if count > 256 or total > 16 * 1024**2:
                raise RunReadError('Output history exceeds budget', code='resource_limit')
            value = _read_projection(raw, MAX_DOCUMENT_BYTES)
            found, kind, status, reference = (value[key] for key in ('attempt', 'kind', 'status', 'ref'))
            _check_integer(found, 1, 32, 'recorded attempt')
            facts = candidates.setdefault(found, {})
            if kind in facts:
                raise RunReadError('Ambiguous action history')
            facts[kind] = (status, reference)
        return candidates

    def _modern_events(self):
        return 'attempt' in {row[1] for row in self.db.execute('PRAGMA table_info(action_events)')}

    def _events(self, *, attempt=None, action_id=None, action_ids=None, kinds=None, through=False):
        clauses, args = [], []
        modern = self._modern_events()
        if modern and attempt is not None:
            clauses.append('attempt' + ('<=?' if through else '=?'))
            args.append(attempt)
        if action_id is not None:
            clauses.append('action_id=?'); args.append(action_id)
        if action_ids is not None:
            clauses.append('action_id IN (' + ','.join('?' for _ in action_ids) + ')')
            args.extend(action_ids)
        if kinds:
            clauses.append('kind IN (' + ','.join('?' for _ in kinds) + ')'); args.extend(kinds)
        where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
        count, size = self.db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) FROM action_events' + where, args).fetchone()
        limit = 256 if through else 10000
        if count > limit or size > 16 * 1024**2:
            raise RunReadError('Action history exceeds budget', code='resource_limit')
        found, seen = [], set()
        selector = _integer_column('attempt') if modern else '1'
        rows = self.db.execute('SELECT ' + selector + ',' + _integer_column('sequence') + ',' + _text_column('action_id', 256) +
            ',' + _text_column('kind', 256) + ',' + _json_column('document', 16 * 1024**2) +
            ' FROM action_events' + where + ' ORDER BY ' + ('attempt,' if modern else '') +
            'sequence LIMIT ?', (*args, limit + 1))
        for a, seq, aid, kind, raw in rows:
            if (type(a) is not int or not 1 <= a <= 32 or (a, aid, kind) in seen
                    or type(aid) is not str or not 1 <= len(aid) <= 64
                    or type(kind) is not str or not 1 <= len(kind) <= 64
                    or type(seq) is not int or not 0 <= seq < 2**63):
                raise RunReadError('Ambiguous action history')
            seen.add((a, aid, kind))
            value = _bounded_object(raw.encode() if isinstance(raw, str) else raw, _object=False)
            if kind in _OUTPUT_KINDS and kind != 'failed' and type(value) is not dict:
                raise RunReadError('Invalid output fact document')
            found.append(dict(attempt=a, sequence=seq, action_id=aid, kind=kind, value=value))
        return found

    def _output_selection(self, selected_attempt, action_id):
        _check_attempt(selected_attempt)
        if type(action_id) is not str or not 1 <= len(action_id) <= 64:
            raise RunReadError('Invalid output action', code='invalid_request')
        candidates = {}
        for event in self._events(attempt=selected_attempt, action_id=action_id, kinds=_OUTPUT_KINDS, through=True):
            candidates.setdefault(event['attempt'], {})[event['kind']] = event['value']
        current = candidates.get(selected_attempt, {})
        selected, retained = current, None
        if not any(k in current for k in ('receipt', 'recovered', 'stage_commit', 'stage_recovered')) and not (current.get('result') or {}).get('write_fact'):
            for a in sorted(candidates, reverse=True):
                old = candidates[a]
                receipt = old.get('recovered') or old.get('receipt')
                if a < selected_attempt and (old.get('stage_recovered') or old.get('stage_commit') or receipt and receipt.get('status') == 'committed' or (old.get('result') or {}).get('write_fact')):
                    selected, retained = old, a
                    break
        return current, selected, retained

    def output_projection(self, selected_attempt, action_id, *, diagnostics=False):
        """Interpret publication history once, without consulting target storage."""
        if not self._modern_events():
            if selected_attempt not in (None, 1):
                raise RunReadError('Historical journal has no attempt contract', code='invalid_request')
            state, current_attempt = self.state()
            selected_attempt = 1
        else:
            state, current_attempt = self.state(selected_attempt)
        current, selected, retained = self._output_selection(selected_attempt, action_id)
        receipt = selected.get('recovered') or selected.get('receipt')
        commit = selected.get('stage_recovered') or selected.get('stage_commit')
        evidence = None
        if commit:
            ref = commit.get('reference')
            if (type(ref) is not dict or type(ref.get('uri')) is not str
                    or type(ref.get('version')) is not int or ref['version'] < 1):
                raise RunReadError('Invalid committed stage reference')
            evidence = dict(kind='stage_recovered' if selected.get('stage_recovered') else 'stage_commit',
                            attempt=retained or selected_attempt, uri=ref['uri'], version=ref['version'],
                            schema_hash=None, row_count=None, schema_identity=commit.get('schema_identity'),
                            checkpoint_node=commit.get('checkpoint_node'))
        elif receipt and receipt.get('status') == 'committed':
            from demiflow.lance.model import LanceWriteReceipt
            try:
                parsed = LanceWriteReceipt.from_dict(receipt)
            except (ValueError, TypeError, KeyError) as exc:
                raise RunReadError('Invalid committed write receipt') from exc
            evidence = dict(kind='recovered' if selected.get('recovered') else 'receipt',
                            attempt=retained or selected_attempt, uri=parsed.uri, version=parsed.committed_version,
                            schema_hash=parsed.schema_hash, row_count=parsed.written_rows,
                            schema_identity=None, checkpoint_node=None)
        result = selected.get('recovered_result') or selected.get('result')
        if result is not None and (type(result) is not dict or type(result.get('ref')) is not dict):
            raise RunReadError('Invalid recorded result reference')
        if result is not None and result.get('write_fact') is not None:
            pointer = result['write_fact']
            if type(pointer) is not dict or set(pointer) != {'parent_action_id', 'occurrence_id', 'scope_id', 'commit_id', 'ordinal'}:
                raise RunReadError('Invalid original graph-write result pointer')
            from demiflow.execution.contracts.recovery_contract import identifier
            try:
                for field in ('parent_action_id', 'occurrence_id', 'scope_id', 'commit_id'):
                    identifier(pointer[field])
            except RecoveryContractError as exc:
                raise RunReadError('Invalid original graph-write result identity') from exc
            if type(pointer['ordinal']) is not int or not 0 <= pointer['ordinal'] < 2**63:
                raise RunReadError('Invalid original graph-write result ordinal')
            occurrence = pointer['occurrence_id']
            if occurrence != action_id:
                # A v3 report permission is not a compiled occurrence. Only
                # the original, immutable target grant may bind those names;
                # never infer this from a URI, a result pointer or existence.
                binding = self.db.execute('SELECT substr(CAST(document AS BLOB),1,?) '
                    'FROM runtime_sources WHERE action_id=?',
                    (MAX_DOCUMENT_BYTES + 1, pointer['parent_action_id'] + '-write-target-grants')).fetchone()
                if binding is None or len(binding[0]) > MAX_DOCUMENT_BYTES:
                    raise RunReadError('Graph-write report permission has no original target grant')
                grants = _bounded_object(binding[0])
                grant = grants.get(occurrence) if type(grants) is dict else None
                output = grant.get('output') if type(grant) is dict else None
                if (type(output) is not dict or output.get('permission_ref') != action_id
                        or output.get('occurrence_id') != occurrence or output.get('node_id') != occurrence
                        or output.get('parent_action_id') != pointer['parent_action_id']):
                    raise RunReadError('Graph-write report permission differs from its original occurrence')
            fact = _ReadonlyJournal._commit(self.db, pointer['commit_id'])
            row = self.db.execute('SELECT parent_action_id,substr(CAST(declaration AS BLOB),1,65537) '
                'FROM runtime_commit_scopes WHERE scope_id=?', (pointer['scope_id'],)).fetchone()
            if row is None or row[0] != pointer['parent_action_id'] or len(row[1]) > 65536:
                raise RunReadError('Graph-write result differs from its original parent')
            scope = _bounded_object(row[1])
            if (fact is None or fact['status'] != 'acked' or fact['action_id'] != pointer['scope_id']
                    or scope is None or scope.get('schema') != 'demiflow.write.v1'
                    or scope.get('node_id') != occurrence or type(scope.get('request')) is not dict
                    or type(scope['request'].get('ordinal')) is not int
                    or scope['request']['ordinal'] != pointer['ordinal']):
                raise RunReadError('Graph-write result has no matching original ACK')
            sinks = fact['intent'].get('sinks')
            prepared = fact['prepared']
            if (type(sinks) is not list or len(sinks) != 1 or type(sinks[0]) is not str
                    or set(fact['receipts']) != set(sinks) or type(prepared) is not dict
                    or type(prepared.get('sinks')) is not dict or set(prepared['sinks']) != set(sinks)):
                raise RunReadError('Graph-write ACK lacks its original single sink preparation and receipt')
            original = fact['receipts'][sinks[0]]
            if (original.get('commit_id') != pointer['commit_id'] or original.get('sink_id') != sinks[0]
                    or original.get('status') != 'committed'):
                raise RunReadError('Graph-write receipt differs from its original ACK identity')
            # Only 12 interprets native target/receipt grammars. These bounds
            # are the readonly metadata ceiling, never a new execution quota.
            from dataclasses import replace
            from demiflow.execution.seal.sealed_plans import sealed_read_bounds
            from demiflow.execution.outputs.write_history import write_history_summary
            summary = write_history_summary(declaration=scope, receipt=original,
                bounds=replace(sealed_read_bounds(), max_state_bytes=MAX_DOCUMENT_BYTES))
            evidence = dict(kind='graph_write', attempt=retained or selected_attempt, **pointer, **summary)
        current_state = self.document('execution_state', _STATE_BYTES) or {}
        value = dict(action_id=action_id, attempt=selected_attempt, current_attempt=current_attempt,
                     revision=current_state.get('revision', 0), action_sequence=self.action_sequence(selected_attempt),
                     has_intent='intent' in current, failed='failed' in current, error=current.get('failed'),
                     committed=evidence is not None, evidence=evidence, result=result,
                     result_ref=result.get('ref') if result else None, retained_from_attempt=retained)
        if diagnostics:
            value.update(receipt=receipt, commit=commit)
        return value

    def list_attempts(self):
        if not self.has_table('attempts'):
            return []
        values = []
        for raw, in self.db.execute('SELECT substr(CAST(document AS BLOB),1,65537) FROM attempts ORDER BY attempt LIMIT 33'):
            if len(values) == 32 or len(raw) > _STATE_BYTES:
                raise RunReadError('Attempt history exceeds budget', code='resource_limit')
            values.append(_bounded_object(raw))
        return values

    def execution_view(self, *, detail='full', action_ids=None, attempt=None):
        if detail not in {'full', 'summary', 'identity'} or (action_ids is not None and
                (type(action_ids) not in (list, tuple) or len(action_ids) > 10000
                 or any(type(a) is not str or not 1 <= len(a) <= 64 for a in action_ids))):
            raise RunReadError('Invalid execution view', code='invalid_request')
        manifest = self.document('manifest', _MANIFEST_BYTES)
        state, current = self.state(attempt)
        selected = state.get('attempt', 1)
        events = [] if detail == 'identity' else self._events(attempt=selected, action_ids=action_ids)
        actions = {}
        for event in events:
            actions.setdefault(event['action_id'], {})[event['kind']] = event['value']
        completion, observations = None, []
        observation_diagnostics = dict(availability='disabled', scope='selected_attempt',
                                       attempt=selected, reason='not_requested')
        modern = self._modern_events()
        scope, args = (' WHERE attempt=?', (selected,)) if modern else ('', ())
        if detail == 'full':
            if self.has_table('completion'):
                row = self.db.execute('SELECT substr(CAST(document AS BLOB),1,?) FROM completion' + scope + ' LIMIT 1', (MAX_DOCUMENT_BYTES + 1, *args)).fetchone()
                if row:
                    if len(row[0]) > MAX_DOCUMENT_BYTES:
                        raise RunReadError('Completion exceeds budget', code='resource_limit')
                    completion = _bounded_object(row[0], _object=False)
            observation_diagnostics.update(availability='unavailable', reason='not_recorded')
            try:
                if self.has_table('node_observations'):
                    node_scope, node_args = scope, args
                    if action_ids is not None:
                        node_scope += (' AND ' if scope else ' WHERE ') + 'action_id IN (' + ','.join('?' for _ in action_ids) + ')'
                        node_args += tuple(action_ids)
                    count, size = self.db.execute('SELECT count(*),coalesce(sum(length(CAST(document AS BLOB))),0) FROM node_observations' + node_scope, node_args).fetchone()
                    if count > OBSERVATION_COUNT or size > 8 * 1024**2:
                        raise RunReadError('Node observation store exceeds budget', code='resource_limit')
                    for a, n, o, raw in self.db.execute('SELECT ' + _text_column('action_id', 256) + ',' +
                            _text_column('node_id', 256) + ',' + _integer_column('occurrence') + ',' + _TEXT_BYTES +
                            ' FROM node_observations' + node_scope + ' ORDER BY action_id,node_id,occurrence',
                            (_OBSERVATION_RECORD_BYTES + 1, *node_args)):
                        _node_key(a, n, o)
                        if type(raw) is not bytes or len(raw) > _OBSERVATION_RECORD_BYTES:
                            raise RunReadError('Node observation exceeds record budget')
                        value = _bounded_object(raw)
                        _node_document(value)
                        observations.append(dict(value, action_id=a, node_id=n, occurrence=o))
                    observation_diagnostics.update(availability='available' if observations else 'unavailable',
                                                   reason=None if observations else 'not_recorded')
            except (sqlite3.Error, ValueError, TypeError, RecoveryContractError):
                # This annex is never an execution or recovery authority. A
                # damaged optional row cannot hide the original reliable facts.
                observations = []
                observation_diagnostics.update(availability='unavailable', reason='invalid_history')
        outputs = {}
        if detail != 'identity':
            for spec in (manifest or {}).get('outputs', {}).values():
                aid = spec['action_id']
                if action_ids is None or aid in action_ids:
                    outputs[aid] = self.output_projection(selected, aid, diagnostics=True)
        return dict(manifest=manifest, state=state, completion=completion, observations=observations,
                    observation_diagnostics=observation_diagnostics,
                    events=[{k:v for k,v in e.items() if k != 'attempt'} for e in events],
                    actions=actions, current_attempt=current, revision=(self.document('execution_state', _STATE_BYTES) or {}).get('revision', 0),
                    output_projections=outputs)

    def native_report_facts(self, *, selected_attempt, current_attempt, detail, action_ids):
        """Bounded original native facts in this transaction, never reconstructed history.

        Native action and budget tables hold the latest run-wide state, not one
        row per attempt. Historical reports must not relabel them as old facts.
        At most 64 actions / 4 MiB and 256 budget entries are exposed; callers
        can select particular action IDs when a report is truncated.
        """
        facts = dict(identity=None, availability='unavailable', scope='run_cumulative',
                     actions=None, budgets=None, effects=None, truncated=False,
                     next_action_after=None, next_effect_after=None,
                     request_outcomes=dict(availability='unavailable', sent=None, completed=None, unknown=None,
                         reason='ordinary_request_outcomes_not_recorded'))
        if not self.has_table('runtime_identity'):
            return facts
        row = self.db.execute('SELECT ' + _TEXT_BYTES + ' FROM runtime_identity LIMIT 1',
                              (MAX_DOCUMENT_BYTES + 1,)).fetchone()
        if not row:
            return facts
        if type(row[0]) is not bytes or len(row[0]) > MAX_DOCUMENT_BYTES:
            raise RunReadError('Native identity exceeds report budget', code='resource_limit')
        original = _bounded_object(row[0])
        facts['identity'] = {key: original.get(key) for key in ('run_id', 'format', 'stream_protocol', 'entry_identity')}
        if detail == 'identity':
            facts['availability'] = 'identity_only'
            return facts
        if selected_attempt != current_attempt:
            facts['reason'] = 'historical_native_snapshot_not_recorded'
            return facts
        actions, size = {}, 0
        if self.has_table('runtime_actions'):
            fields = ('declaration', 'snapshot', 'result') if detail == 'full' else ('result',)
            columns = ','.join('CASE WHEN typeof(' + name + ")='text' THEN substr(CAST(" + name +
                               ' AS BLOB),1,1048577) WHEN ' + name + " IS NULL THEN NULL ELSE X'00' END" for name in fields)
            where, args = '', ()
            if action_ids is not None:
                where = ' WHERE action_id IN (' + ','.join('?' for _ in action_ids) + ')'
                args = tuple(action_ids)
            rows = self.db.execute('SELECT ' + _text_column('action_id', 256) + ',' + columns + ' FROM runtime_actions' + where +
                                   ' ORDER BY action_id LIMIT 65', args)
            for aid, *raws in rows:
                if type(aid) is not str or not 1 <= len(aid) <= 64:
                    raise RunReadError('Invalid native action identity')
                if any(raw is not None and len(raw) > MAX_DOCUMENT_BYTES for raw in raws):
                    raise RunReadError('Native action exceeds report budget', code='resource_limit')
                row_size = sum(len(raw) for raw in raws if raw is not None)
                if len(actions) == 64 or size + row_size > 4 * 1024**2:
                    facts['truncated'] = True
                    facts['next_action_after'] = next(reversed(actions), None)
                    break
                actions[aid] = {key: _bounded_object(raw, _object=key == 'declaration')
                                for key, raw in zip(fields, raws)}
                size += row_size
        budgets = None
        if self.has_table('runtime_budgets'):
            budgets = {}
            for raw_name, consumed, ceiling in self.db.execute(
                    "SELECT CASE WHEN typeof(name)='text' THEN substr(CAST(name AS BLOB),1,129) END,"
                    'consumed,ceiling FROM runtime_budgets ORDER BY name LIMIT 257'):
                # Use the writer's original identity contract. Preserve the SQL
                # storage class before truncation, and retain one excess byte
                # so hostile long names cannot turn into valid prefixes.
                if type(raw_name) is not bytes:
                    raise RunReadError('Invalid original native budget')
                try:
                    name = identifier(raw_name.decode('ascii'))
                except (UnicodeDecodeError, RecoveryContractError):
                    raise RunReadError('Invalid original native budget') from None
                if (any(type(v) is not int or not 0 <= v < 2**63 for v in (consumed, ceiling))
                        or consumed > ceiling):
                    raise RunReadError('Invalid original native budget')
                if len(budgets) == 256:
                    facts['truncated'] = True
                    break
                budgets[name] = dict(consumed=consumed, ceiling=ceiling)
        effects = None
        if self.has_table('runtime_effects'):
            effects, effect_bytes = [], 0
            where, args = '', ()
            if action_ids is not None:
                where = ' WHERE action_id IN (' + ','.join('?' for _ in action_ids) + ')'
                args = tuple(action_ids)
            for action, effect, raw in self.db.execute('SELECT ' + _text_column('action_id', 128) + ',' +
                    _text_column('effect_id', 128) + ',' + _TEXT_BYTES +
                    ' FROM runtime_effects' + where + ' ORDER BY action_id,effect_id LIMIT 65',
                    (MAX_DOCUMENT_BYTES + 1, *args)):
                try:
                    identifier(action)
                    identifier(effect)
                except RecoveryContractError as exc:
                    raise RunReadError('Invalid original effect identity') from exc
                if type(raw) is not bytes or len(raw) > MAX_DOCUMENT_BYTES:
                    raise RunReadError('Native effect exceeds report budget', code='resource_limit')
                if len(effects) == 64 or effect_bytes + len(raw) > MAX_DOCUMENT_BYTES:
                    facts['truncated'] = True
                    facts['next_effect_after'] = ((effects[-1]['action_id'], effects[-1]['effect_id'])
                                                  if effects else None)
                    break
                value = _bounded_object(raw)
                if value.get('state') not in {'reserved', 'sent', 'confirmed', 'unknown', 'unsent'}:
                    raise RunReadError('Invalid original effect state')
                # Preserve actual authority facts without interpreting a
                # training dispatch or a generic effect as an HTTP outcome.
                # Bodies and optional response records are not report inputs.
                fields = ('kind', 'state', 'actor_id', 'request_digest', 'result_ref', 'receipt_ref', 'sends')
                effects.append(dict(action_id=action, effect_id=effect,
                                    **{key: value[key] for key in fields if key in value}))
                effect_bytes += len(raw)
        facts.update(availability='partial' if facts['truncated'] else 'available',
                     actions=actions, budgets=budgets, effects=effects)
        return facts

    def preparation_evidence(self):
        """Conservative evidence only; directory ownership remains the host's."""
        allowed = _PREPARATION_TABLES
        tables = self.tables(limit=len(allowed) + 1)
        if tables - allowed:
            raise RunReadError('Preparation contains unknown journal tables')
        state = self.document('execution_state', _STATE_BYTES)
        empty = dict(prepare_request_id=None, run_id=None, root=None)
        if state is not None:
            if state.get('status') is not None:
                return dict(status='not_proven', manifest_present=False, **empty)
            if state != {'status': None, 'revision': 0, 'attempt': 1}:
                raise RunReadError('Unknown preparation state')
        manifest = self.document('manifest', _MANIFEST_BYTES)
        if manifest is not None:
            empty = {key: manifest.get(key) for key in empty}
        if any(self.db.execute(f'SELECT 1 FROM "{table}" LIMIT 1').fetchone() is not None
               for table in sorted(tables & _PREPARATION_EMPTY_TABLES)):
            raise RunReadError('Preparation contains execution facts')
        if 'runtime_kernel_spill_revision' in tables:
            # Schema creation seeds exactly one row atomically. A later release can
            # empty every dependency table without undoing the revision increment.
            rows = self.db.execute(
                "SELECT typeof(singleton)='integer' AND singleton=1 AND typeof(revision)='integer' AND revision=0 "
                "FROM runtime_kernel_spill_revision LIMIT 2")
            if [row[0] for row in rows] != [1]:
                raise RunReadError('Preparation has missing or changed spill revision')
        if 'attempts' in tables:
            rows = self.db.execute(
                'SELECT attempt, substr(CAST(document AS BLOB),1,?) FROM attempts LIMIT 2',
                (_STATE_BYTES + 1,)).fetchall()
            if rows and (len(rows) != 1 or rows[0][0] != 1 or len(rows[0][1]) > _STATE_BYTES
                         or json.loads(rows[0][1]) != {'status': None, 'revision': 0, 'attempt': 1}):
                raise RunReadError('Preparation contains an existing attempt')
        for table, initial in (('runtime_storage', (1, 0, 0, 0)),
                               ('runtime_reservation_count', (1, 0))):
            if table in tables:
                rows = self.db.execute(f'SELECT * FROM "{table}" LIMIT 2').fetchall()
                if rows and [tuple(row) for row in rows] != [initial]:
                    raise RunReadError('Preparation contains retained usage')
        summary = self.runtime_summary()
        if summary is not None and (manifest is None or summary != {key: manifest.get(key) for key in (
                'run_id', 'root', 'entry', 'digest', 'report_digest', 'parameter_path',
                'outputs', 'limits', 'created_at')}):
            raise RunReadError('Preparation summary differs from its manifest')
        return dict(status='never_started', manifest_present=manifest is not None, **empty)

    def native_maintenance_state(self):
        present = self.has_table('runtime_identity')
        identity = self.db.execute('SELECT 1 FROM runtime_identity LIMIT 1').fetchone() if present else None
        owner = self.has_table('runtime_owner')
        gc = self.has_table('runtime_dataflow_gc')
        if identity and not (owner and gc):
            raise RunReadError('Incomplete native maintenance schema')
        owned = owner and self.db.execute('SELECT 1 FROM runtime_owner LIMIT 1').fetchone() is not None
        pending = gc and self.db.execute("SELECT 1 FROM runtime_dataflow_gc WHERE status!='done' LIMIT 1").fetchone() is not None
        if not identity and (owned or gc and self.db.execute('SELECT 1 FROM runtime_dataflow_gc LIMIT 1').fetchone()):
            raise RunReadError('Native maintenance facts have no recovery identity')
        return dict(owner_released=not owned, gc_settled=not pending)

    def control_sequence(self, attempt):
        """Highest control event sequence of the attempt, or ``None`` without the table."""
        if not self.has_table('control_events'):
            return None
        return self.db.execute('SELECT coalesce(max(sequence),0) FROM control_events WHERE attempt=?',
                               (attempt,)).fetchone()[0]

    def control_events(self, attempt, *, after=0, limit=100):
        """``(sequence, raw JSON text)`` in order; the host applies its page byte budget."""
        _check_integer(attempt, 1, 32, 'attempt')
        _check_integer(after, 0, 2**63 - 1, 'control position')
        _check_integer(limit, 1, 100, 'control limit')
        for sequence, raw in self.db.execute(
                'SELECT sequence,' + _TEXT_BYTES + ' FROM control_events WHERE attempt=? AND sequence>? ORDER BY sequence LIMIT ?',
                (122881, attempt, after, limit)):
            if type(raw) is not bytes or len(raw) > 122880:
                raise RunReadError('Control event exceeds byte budget', code='resource_limit')
            yield sequence, raw.decode('utf-8')


def _bounded_object(raw, *, characters=None, _object=True):
    """Bound decoded metadata before allocating JSON container objects."""
    if raw is None:
        return None
    depth = tokens = 0
    quoted = escaped = False
    for byte in raw:
        if quoted:
            if escaped:
                escaped = False
            elif byte == 92:
                escaped = True
            elif byte == 34:
                quoted = False
        elif byte == 34:
            quoted = True
            tokens += 1
        elif byte in (91, 123):
            depth += 1
            tokens += 1
        elif byte in (93, 125):
            depth -= 1
        elif byte in (44, 58):
            tokens += 1
        if depth > 64 or tokens > 524288:
            raise RecoveryContractError('Historical JSON structural budget exceeded')
    text = raw.decode('utf-8')
    if characters is not None and len(text) > characters:
        raise RecoveryContractError('Historical state exceeds budget')

    def invalid_constant(value):
        raise RecoveryContractError('Invalid historical JSON constant: ' + value)
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise RecoveryContractError('Duplicate historical JSON field')
            result[key] = value
        return result

    value = json.loads(text, parse_constant=invalid_constant, object_pairs_hook=unique_object)
    if _object and type(value) is not dict:
        raise RecoveryContractError('Invalid historical metadata document')
    return value


def _read_object_roots(db):
    """Bound native namespace records before they leave SQLite."""
    records = []
    fields = ('root_id', 'logical_root', 'physical_root', 'run_id')
    bounds = (64, 4096, 4096, 32)
    projection = ','.join(
        f"CASE WHEN typeof({field})='text' THEN "
        f'substr(CAST({field} AS BLOB),1,{maximum + 1}) END'
        for field, maximum in zip(fields, bounds))
    rows = db.execute('SELECT ' + projection + ' FROM runtime_object_roots LIMIT 65').fetchall()
    if len(rows) > 64:
        raise RecoveryContractError('Object resource count exceeds ceiling')
    for row in rows:
        if any(not isinstance(v, bytes) or len(v) > maximum
               for v, maximum in zip(row, bounds)):
            raise RecoveryContractError('Historical object root field exceeds byte budget')
        record = dict(zip(fields, (v.decode('utf-8') for v in row)))
        # Same aggregate record limit used by register_object_root.
        _checked_document(record, 8192)
        records.append(record)
    # Sort only the bounded result, never an untrusted entire
    # table (legacy/corrupt schemas may lack the native index).
    records.sort(key=lambda record: record['root_id'])
    return records


def storage_snapshot(directory, *, _file_fd=None, _deadline=None, _footprint_only=False):
    """Bounded native ownership/control facts in a short read transaction.

    No schema initialization or writer connection. Close the read transaction
    before decoding or traversing storage. Optional runtime tables are absent
    in old journals.
    ``directory`` may be a host-pinned /proc/self/fd directory. The host owns
    directory traversal; this entry rejects a symlink journal and checks its
    inode before and after the read. Do not resolve away that pinned directory.
    This is not a filesystem snapshot or a retained usage summary.
    """
    path = Path(directory) / 'run.sqlite'

    def file_identity():
        info = path.stat(follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_size > JOURNAL_BYTES:
            raise RecoveryContractError('Historical journal type/size exceeds budget')
        return info.st_dev, info.st_ino

    identity = file_identity()
    uri = (path.resolve().as_uri() if _file_fd is None else 'file:/proc/self/fd/' + str(_file_fd))
    with closing(sqlite3.connect(uri + '?mode=ro',
                                 uri=True, timeout=0.1, cached_statements=8)) as db:
        if _deadline is not None:
            db.set_progress_handler(lambda: int(time.monotonic() >= _deadline), 1000)
        db.execute('PRAGMA cache_size=-2048')
        try:
            db.execute('BEGIN')
            tables = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
                "('manifest','execution_state','runtime_identity','runtime_object_roots') LIMIT 5")}
            if not _footprint_only and 'execution_state' not in tables:
                raise RecoveryContractError('Historical journal has no execution state table')

            def document(table, maximum):
                if table not in tables:
                    return None
                # Literal table names above; bound each BLOB before it is
                # returned to Python, including corrupt oversized records.
                rows = db.execute(
                    f"SELECT CASE WHEN typeof(document)='text' THEN "
                    f'substr(CAST(document AS BLOB),1,?) END FROM {table} LIMIT 2',
                    (maximum + 1,)).fetchall()
                if len(rows) > 1:
                    raise RecoveryContractError('Ambiguous historical ' + table)
                if not rows:
                    return None
                raw = rows[0][0]
                if not isinstance(raw, bytes) or len(raw) > maximum:
                    raise RecoveryContractError('Historical ' + table + ' exceeds byte budget')
                return raw

            state = None if _footprint_only else document('execution_state', 4 * 65536)
            records = []
            if 'runtime_object_roots' in tables:
                records = _read_object_roots(db)
            # Validate/hash complete documents, then retain only storage
            # fields. No large source inventories live across traversal.
            manifest = None if _footprint_only else document('manifest', _MANIFEST_BYTES)
            binding = document('runtime_identity', MAX_DOCUMENT_BYTES)
        finally:
            if db.in_transaction:
                db.rollback()
    if file_identity() != identity:
        raise RecoveryContractError('Historical journal identity changed')
    # Decode after ending the short SQL read transaction. Even a bounded
    # large document must not retain a reader lock during Python parsing.

    def projected(raw, keys, *, characters=None):
        value = _bounded_object(raw, characters=characters)
        if value is None:
            return None, None
        result = {key: value[key] for key in keys if key in value}
        return result, hashlib.sha256(raw).hexdigest()

    state, _ = projected(state, ('status', 'attempt'), characters=65536)
    manifest, manifest_digest = projected(manifest, ('run_id', 'object_locations', 'report_digest'))
    binding, identity_digest = projected(binding, ('run_id',))
    return dict(state=state, manifest=manifest, identity=binding, object_roots=records,
                manifest_digest=manifest_digest, identity_digest=identity_digest)


class _ReadonlyJournal:
    """Private native reader protocol; deliberately has no writer methods.

    Each connection is a short, bounded read. Native publication helpers can
    inspect their own receipts without borrowing a live writer or its leases.
    """
    def __init__(self, directory, *, attempt=None, deadline=None, connection=None):
        self.directory = Path(directory)
        self.path = self.directory / 'run.sqlite'
        self.attempt, self.deadline = attempt, deadline
        self._borrowed_connection = connection

    def check_read(self):
        if self.deadline is not None and time.monotonic() >= self.deadline:
            raise RunReadError('Native read deadline exceeded', code='resource_limit')

    @contextmanager
    def _connection(self):
        self.check_read()
        if self._borrowed_connection is not None:
            yield self._borrowed_connection
            self.check_read()
        else:
            self.check_read()
            with read_run(self.directory, deadline=self.deadline) as reader:
                yield reader.db
            self.check_read()

    def _one(self, table, column='document', *, where='', args=(), maximum=MAX_DOCUMENT_BYTES, bounds=None):
        # This helper is private; its fixed callers own all SQL identifiers.
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone():
                return None
            if bounds is not None:
                from .recovery_read_budget import preflight, deadline_scope
                from demiflow.execution.contracts.dataflow_errors import DataflowError
                if not db.in_transaction:
                    db.execute('BEGIN')
                try:
                    with deadline_scope(db, self.deadline):
                        preflight(db, [('SELECT ' + column + ' AS value FROM ' + table + where, args)],
                                  bounds=bounds, maximum=maximum, max_documents=1)
                except DataflowError as exc:
                    raise RunReadError(str(exc), code=('resource_limit' if exc.code == 'BUDGET_EXCEEDED'
                        else 'invalid_request' if exc.code == 'INVALID_CONTRACT' else None)) from exc
            row = db.execute('SELECT ' + _json_column(column, maximum) + ' FROM ' + table + where + ' LIMIT 2', args).fetchall()
            if len(row) > 1:
                raise RunReadError('Ambiguous native document')
            if not row:
                return None
            raw = row[0][0]
            if len(raw) > maximum:
                raise RunReadError('Native document exceeds budget', code='resource_limit')
            return _bounded_object(raw)

    def object_roots(self):
        """Registered namespaces and their owner from one bounded read snapshot."""
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_object_roots'").fetchone():
                return []
            records = _read_object_roots(db)
            binding = None
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_identity'").fetchone():
                rows = db.execute('SELECT ' + _TEXT_BYTES + ' FROM runtime_identity LIMIT 2',
                                  (MAX_DOCUMENT_BYTES + 1,)).fetchall()
                if len(rows) > 1:
                    raise RunReadError('Ambiguous native identity')
                if rows:
                    raw = rows[0][0]
                    if not isinstance(raw, bytes) or len(raw) > MAX_DOCUMENT_BYTES:
                        raise RunReadError('Native identity exceeds budget', code='resource_limit')
                    binding = _bounded_object(raw)
            _checked_native_roots(dict(identity=binding, object_roots=records))
        return records

    def recovery_state_refs(self, action_id, commit_id):
        """Read exact original native state references after proved retirement."""
        from demiflow.execution.journal.recovery_generations import state_refs
        with self._connection() as db:
            if not db.in_transaction:
                db.execute('BEGIN')
            return state_refs(db, action_id, commit_id)

    def recovery_identity(self, *, bounds=None):
        return self._one('runtime_identity', bounds=bounds)

    def source_binding(self, action_id, *, bounds=None):
        return self._one('runtime_sources', where=' WHERE action_id=?', args=(action_id,), bounds=bounds)

    def execution_status(self):
        with self._connection() as db:
            reader = RunReader(db)
            return reader.state(self.attempt if reader._modern_events() else None)[0]

    def execution_action(self, action_id):
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_actions'").fetchone():
                return None
            row = db.execute('SELECT ' + ','.join(_json_column(c, MAX_DOCUMENT_BYTES, nullable=c != 'declaration')
                for c in ('declaration','snapshot','result')) + ' FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
            if row is None:
                return None
            if any(raw is not None and len(raw) > MAX_DOCUMENT_BYTES for raw in row):
                raise RunReadError('Native action exceeds budget', code='resource_limit')
            return dict(zip(('declaration','snapshot','result'), (_bounded_object(raw, _object=index == 0) if raw is not None else None for index, raw in enumerate(row))))

    @staticmethod
    def _commit(db, commit_id):
        from demiflow.execution.contracts.recovery_contract import COMMIT_STATES
        identifier(commit_id)
        row = db.execute('SELECT ' + ','.join((_text_column('action_id', 128), _integer_column('sequence'),
            _text_column('status', 32), _json_column('intent', MAX_DOCUMENT_BYTES),
            _json_column('prepared', MAX_DOCUMENT_BYTES, nullable=True))) +
            ' FROM runtime_commits WHERE commit_id=?', (commit_id,)).fetchone()
        if row is None:
            return None
        identifier(row[0])
        if type(row[1]) is not int or not 1 <= row[1] < 2**63 or row[2] not in COMMIT_STATES:
            raise RunReadError('Invalid original commit identity or state')
        raw_receipts = db.execute('SELECT ' + _text_column('sink_id', 128) + ',' +
            _json_column('document', MAX_DOCUMENT_BYTES) +
            ' FROM runtime_receipts WHERE commit_id=? LIMIT 65', (commit_id,)).fetchall()
        if len(raw_receipts) > 64 or any(raw is not None and len(raw) > MAX_DOCUMENT_BYTES for raw in (*row[3:], *(r[1] for r in raw_receipts))):
            raise RunReadError('Native commit exceeds budget', code='resource_limit')
        receipts = {}
        for key, raw in raw_receipts:
            identifier(key)
            if key in receipts:
                raise RunReadError('Ambiguous original commit receipt')
            receipts[key] = _bounded_object(raw)
        return dict(commit_id=commit_id, action_id=row[0], sequence=row[1], status=row[2],
                    intent=_bounded_object(row[3]), prepared=_bounded_object(row[4]) if row[4] else None,
                    receipts=receipts)

    def execution_commit(self, commit_id):
        with self._connection() as db:
            return self._commit(db, commit_id)

    def iter_execution_commits(self, action_id, *, through_sequence=None):
        """Share indexed paging without acquiring a writer or retaining a connection."""
        from .commit_pages import iter_execution_commits
        return iter_execution_commits(action_id, through_sequence=through_sequence,
            connection=self._connection, read_commit=self.execution_commit, error=RunReadError)

    def latest_execution_commit(self, action_id, *, include_pending: bool = True):
        """Excluding pending still admits prepared, unconfirmed original facts."""
        if type(include_pending) is not bool:
            raise RunReadError('Invalid include_pending', code='invalid_request')
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commits'").fetchone():
                return None
            row = db.execute('SELECT ' + _text_column('commit_id', 128) + ' FROM runtime_commits WHERE action_id=?' + (" AND status!='pending'" if not include_pending else '') + ' ORDER BY sequence DESC LIMIT 1', (action_id,)).fetchone()
            return self._commit(db, row[0]) if row else None

    def execution_commits(self, action_id):
        with self._connection() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commits'").fetchone():
                return []
            rows = db.execute('SELECT ' + _text_column('commit_id', 128) + ' FROM runtime_commits WHERE action_id=? ORDER BY sequence LIMIT 16385', (action_id,)).fetchall()
            if len(rows) > 16384:
                raise RunReadError('Native commit history exceeds budget', code='resource_limit')
            # All callers currently need the last commit. Bound aggregate bytes
            # nevertheless so this compatibility method cannot amplify history.
            total = 0; result = []
            for key, in rows:
                item = self._commit(db, key)
                total += len(_compact(item, JOURNAL_BYTES))
                if total > JOURNAL_BYTES:
                    raise RunReadError('Native commit history exceeds byte budget', code='resource_limit')
                result.append(item)
            return result


class _StorageObservation:
    """Linux namespace proof around SQLite's path-based readonly opens.

    The held main fd is not a SQLite fd. Inotify proves that path resolution
    cannot be redirected unnoticed between the checked chain and SQLite open.
    In-place writer transactions and SQLite SHM coordination remain legal.
    """
    _MUTATION = 0x40 | 0x80 | 0x100 | 0x200
    _SELF = 0x400 | 0x800 | 0x2000 | 0x8000
    _OVERFLOW = 0x4000

    def __init__(self, directory, directory_fd, deadline):
        import ctypes
        import os
        if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
            raise RunReadError('Invalid storage deadline', code='invalid_request')
        self.deadline = deadline
        self._fds, self._chain, self._watches = [], [], {}
        self._watch_fd = self._main_fd = None
        self._directory_fd = None
        self._identity = None
        try:
            if (directory is None) == (directory_fd is None):
                raise RunReadError('Provide exactly one storage directory', code='invalid_request')
            if directory_fd is not None:
                if type(directory_fd) is not int:
                    raise RunReadError('Invalid directory descriptor', code='invalid_request')
                borrowed = os.dup(directory_fd); self._fds.append(borrowed)
                info = os.fstat(borrowed)
                if not stat.S_ISDIR(info.st_mode):
                    raise RunReadError('Storage descriptor is not a directory')
                name = os.readlink('/proc/self/fd/' + str(borrowed))
                if name.endswith(' (deleted)'):
                    raise RunReadError('Storage directory is unlinked')
                directory = name
                self._borrowed_identity = info.st_dev, info.st_ino
            else:
                self._borrowed_identity = None
            path = Path(directory).absolute()
            if '..' in path.parts or len(path.parts) > 64:
                raise RunReadError('Storage directory ancestry exceeds budget')
            libc = ctypes.CDLL(None, use_errno=True)
            init = libc.inotify_init1
            init.argtypes = [ctypes.c_int]; init.restype = ctypes.c_int
            self._add = libc.inotify_add_watch
            self._add.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
            self._add.restype = ctypes.c_int
            self._watch_fd = init(os.O_NONBLOCK | os.O_CLOEXEC)
            if self._watch_fd < 0:
                self._watch_fd = None
                raise RunReadError('Storage namespace observation is unavailable')
            # Ancestors are only looked up (O_PATH): a sandbox may grant no directory read on / or other parents.
            parts = path.parts[1:]
            lookup = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
            use = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
            parent = os.open('/', lookup if parts else use)
            self._fds.append(parent)
            for index, part in enumerate(parts):
                self._watch(parent, part)
                child = os.open(part, use if index == len(parts) - 1 else lookup, dir_fd=parent)
                self._fds.append(child)
                info = os.fstat(child)
                self._chain.append((parent, part, (info.st_dev, info.st_ino)))
                parent = child
                self._events()
            self._directory_fd = parent
            info = os.fstat(parent)
            if self._borrowed_identity is not None and self._borrowed_identity != (info.st_dev, info.st_ino):
                raise RunReadError('Storage directory identity changed')
            self._watch(parent, 'run.sqlite')
            try:
                self._main_fd = os.open('run.sqlite', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=parent)
            except FileNotFoundError:
                pass
            self.exists = self._main_fd is not None
            if self.exists:
                info = os.fstat(self._main_fd)
                self._regular(info)
                self._identity = info.st_dev, info.st_ino
            self._check()
            self.change_token = self._token()
        except BaseException as original:
            try:
                self.close()
            except BaseException as cleanup:
                original.add_note('Storage cleanup also failed: ' + str(cleanup))
            raise

    def _watch(self, fd, name):
        import os
        if len(self._watches) >= 64:
            raise RunReadError('Storage watch budget exceeded', code='resource_limit')
        wd = self._add(self._watch_fd, os.fsencode('/proc/self/fd/' + str(fd)), self._MUTATION | self._SELF)
        if wd < 0:
            raise RunReadError('Storage namespace watch is unavailable')
        self._watches.setdefault(wd, set()).add(name)

    def _events(self):
        import os
        import struct
        used = 0
        while True:
            try:
                raw = os.read(self._watch_fd, 65536)
            except BlockingIOError:
                break
            if not raw:
                raise RunReadError('Storage namespace watch closed')
            used += len(raw)
            if used > 1024 * 1024:
                raise RunReadError('Storage namespace event budget exceeded', code='resource_limit')
            offset = 0
            while offset < len(raw):
                if len(raw) - offset < 16:
                    raise RunReadError('Invalid storage namespace event')
                wd, mask, _, size = struct.unpack_from('iIII', raw, offset)
                end = offset + 16 + size
                if end > len(raw):
                    raise RunReadError('Invalid storage namespace event')
                name = os.fsdecode(raw[offset + 16:end].split(b'\0', 1)[0])
                if mask & (self._SELF | self._OVERFLOW) or wd not in self._watches or (mask & self._MUTATION and name in self._watches[wd]):
                    raise RunReadError('Storage namespace identity changed')
                offset = end

    @staticmethod
    def _regular(info):
        if not stat.S_ISREG(info.st_mode) or info.st_size > JOURNAL_BYTES:
            raise RunReadError('Historical journal type/size exceeds budget', code='resource_limit')

    def _check(self):
        import os
        if self.deadline is not None and time.monotonic() >= self.deadline:
            raise RunReadError('Storage observation deadline exceeded', code='resource_limit')
        self._events()
        for parent, name, expected in self._chain:
            current = os.stat(name, dir_fd=parent, follow_symlinks=False)
            if not stat.S_ISDIR(current.st_mode) or (current.st_dev, current.st_ino) != expected:
                raise RunReadError('Storage directory identity changed')
        try:
            linked = os.stat('run.sqlite', dir_fd=self._directory_fd, follow_symlinks=False)
        except FileNotFoundError:
            if self.exists:
                raise RunReadError('Storage journal identity changed')
        else:
            if not self.exists:
                raise RunReadError('Storage journal appeared during observation')
            self._regular(linked)
            pinned = os.fstat(self._main_fd); self._regular(pinned)
            if (linked.st_dev, linked.st_ino) != self._identity or (pinned.st_dev,pinned.st_ino) != self._identity:
                raise RunReadError('Storage journal identity changed')
        self._sidecars()
        self._events()

    def _sidecars(self):
        import os
        for name in ('run.sqlite-wal', 'run.sqlite-journal', 'run.sqlite-shm'):
            try:
                info = os.stat(name, dir_fd=self._directory_fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode):
                raise RunReadError('Storage sidecar is not a regular file')

    def _token(self):
        import os
        parts = []
        for name in ('run.sqlite', 'run.sqlite-wal', 'run.sqlite-journal'):
            try:
                st = os.stat(name, dir_fd=self._directory_fd, follow_symlinks=False)
                if not stat.S_ISREG(st.st_mode):
                    raise RunReadError('Storage sidecar is not a regular file')
                parts.append((name,st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns))
            except FileNotFoundError:
                parts.append((name,None))
        return hashlib.sha256(_compact(parts, 8192)).hexdigest()

    def snapshot(self):
        self._check()
        if not self.exists:
            value = dict(state=None, manifest=None, identity=None, object_roots=[], manifest_digest=None, identity_digest=None)
        else:
            try:
                value = storage_snapshot(Path('/proc/self/fd') / str(self._directory_fd),
                                         _file_fd=self._main_fd, _deadline=self.deadline)
            except RecoveryContractError as exc:
                raise RunReadError(str(exc)) from exc
        self._check()
        _checked_native_roots(value)
        return value

    def native_footprint(self):
        self._check()
        value = (storage_snapshot(Path('/proc/self/fd') / str(self._directory_fd),
                                  _file_fd=self._main_fd, _deadline=self.deadline, _footprint_only=True)
                 if self.exists else dict(identity=None, object_roots=[]))
        self._check()
        _checked_native_roots(value)
        return dict(relative_roots=('state','materializations','scratch'),
                    object_roots=tuple(value['object_roots'] or ()),
                    native_run_id=(value['identity'] or {}).get('run_id'))

    def close(self):
        import os
        owned = (self._main_fd, self._watch_fd, *reversed(self._fds))
        self._main_fd = self._watch_fd = self._directory_fd = None
        self._fds = []
        failure = None
        for fd in owned:
            if fd is None:
                continue
            try:
                os.close(fd)
            except BaseException as exc:
                if failure is None:
                    failure = exc
                else:
                    failure.add_note('Storage cleanup also failed: ' + str(exc))
        if failure is not None:
            raise failure


def _checked_native_roots(value):
    """Original namespace ownership algorithm, kept inside its native domain."""
    from demiflow.execution.storage.object_resources import object_namespace
    identity = value['identity']
    run_id = identity.get('run_id') if identity else None
    if identity is not None and (type(run_id) is not str or len(run_id) != 32 or any(c not in '0123456789abcdef' for c in run_id)):
        raise RunReadError('Owned objects have invalid native run identity')
    for record in value['object_roots'] or ():
        if run_id is None or record != object_namespace(run_id, record['logical_root']):
            raise RunReadError('Owned object namespace differs from native identity')


@contextmanager
def observe_storage(directory=None, *, directory_fd=None, deadline=None):
    """Observe one native inode across bounded, independent readonly snapshots."""
    try:
        observation = _StorageObservation(directory, directory_fd, deadline)
    except (OSError, AttributeError) as exc:
        raise RunReadError('Storage namespace observation unavailable: ' + str(exc)) from exc
    try:
        try:
            yield observation
        except BaseException as original:
            try:
                observation._check()
            except BaseException as changed:
                original.add_note('Storage observation also failed: ' + str(changed))
            raise
        else:
            observation._check()
    except BaseException as original:
        try:
            observation.close()
        except BaseException as cleanup:
            original.add_note('Storage cleanup also failed: ' + str(cleanup))
        raise
    else:
        observation.close()


def _check_deadline(deadline):
    import time
    import math
    if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise RecoveryContractError('Invalid publication read deadline')
    if deadline is not None and time.monotonic() >= deadline:
        raise RecoveryContractError('Publication read deadline exceeded')

def _publication_snapshot(directory, action_id, attempt, deadline):
    _check_deadline(deadline)
    with read_run(directory, deadline=deadline) as reader:
        state, _ = reader.state(attempt)
        selected = state.get('attempt', 1)
        projection = reader.output_projection(selected, action_id)
        current, effective, _ = reader._output_selection(selected, action_id)
        return projection, current, effective

def _latest_stream_lance_scope(journal, parent, node):
    """Newest ``stream_lance.v3`` commit scope of one occurrence, or ``None``.

    Old journals have no ``runtime_commit_scopes`` table; that is absence, not
    an error.
    """
    with journal._connection() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            return None
        row = db.execute(
            'SELECT ' + _text_column('scope_id', 128) + ",substr(CAST(declaration AS BLOB),1,65537) FROM runtime_commit_scopes WHERE parent_action_id=? "
            "AND json_extract(declaration,'$.node_id')=? AND json_extract(declaration,'$.schema')=? "
            "ORDER BY CAST(json_extract(declaration,'$.request.ordinal') AS INTEGER) DESC,scope_id DESC LIMIT 1",
            (parent, node, _STREAM_LANCE_SCHEMA)).fetchone()
        if row is None:
            return None
        identifier(row[0])
        if type(row[1]) is not bytes or len(row[1]) > 65536:
            raise RunReadError('Native stream scope exceeds byte budget', code='resource_limit')
        return row[0], row[1].decode('utf-8')

def action_recovery_facts(directory, action_id, *, attempt=None, deadline=None):
    """Journal-only recovery eligibility; never proof that a target is absent."""
    from demiflow.execution.outputs.write_history import create_absence_history_binding
    _check_deadline(deadline)
    # The readonly protocol shares this single transaction for the entire fact.
    with read_run(directory, deadline=deadline) as reader:
        journal = _ReadonlyJournal(directory, attempt=attempt, deadline=deadline,
                                   connection=reader.db)
        state, current = reader.state(attempt)
        selected = state.get('attempt', 1)
        facts, _, _ = reader._output_selection(selected, action_id)
        native = journal.execution_action(action_id)
        identity = journal.recovery_identity()
        absence = journal.source_binding(action_id + '-create-target-absent')
        if absence is not None and (native is None or identity is None):
            raise PublicationMismatch('Create absence has no original native action')
        binding = (create_absence_history_binding(identity['run_id'], action_id,
            native['declaration'], facts.get('intent'), recorded=absence)
            if native is not None and identity is not None else None)
        restricted = journal.source_binding(action_id + '-state-recovery-restriction')
        return dict(action_id=action_id, attempt=selected, current_attempt=current,
                    revision=(reader.document('execution_state', 65536) or {}).get('revision', 0),
                    native_action_present=native is not None,
                    native_completed=native is not None and native['result'] is not None,
                    recovery_restricted=native is not None and native['result'] is None and restricted is not None,
                    absence_eligible=binding is not None and journal.latest_execution_commit(action_id) is None,
                    absence_recorded=absence is not None)


def read_maintenance_snapshot(journal, expected_attempt, expected_revision, *, terminal=False, action_id=None):
    """Read one original maintenance snapshot without claiming or proving a stop."""
    import json
    from demiflow.errors import ExecutionConflict
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.outputs.write_history import create_absence_history_binding
    with read_run(journal.directory, deadline=journal._maintenance_deadline) as reader:
        state = reader.document('execution_state', 65536)
        if (state is None or state.get('attempt') != expected_attempt
                or expected_attempt is not None and type(state.get('attempt')) is not int
                or expected_attempt is None and reader.has_table('attempts')
                or journal.attempt is not None and journal.attempt != expected_attempt):
            raise ExecutionConflict('Stopped execution attempt differs')
        revision = state.get('revision')
        if type(revision) is not int or revision < 0:
            raise ExecutionConflict('Invalid stopped execution revision')
        if (expected_revision is None and (terminal or state.get('status') not in
                {'starting', 'running', 'stopping'}) or expected_revision is not None
                and expected_revision != revision):
            raise ExecutionConflict('Stopped execution revision differs or is required')
        if terminal and state.get('status') not in {'succeeded', 'failed', 'cancelled', 'interrupted'}:
            raise ExecutionConflict('Create absence admission requires a terminal attempt')

        def document(table, column, where='', parameters=()):
            if not reader.has_table(table):
                return None
            row = reader.db.execute('SELECT substr(CAST(' + column + ' AS BLOB),1,?) FROM ' +
                table + where + ' LIMIT 1', (MAX_DOCUMENT_BYTES + 1, *parameters)).fetchone()
            if row is None or row[0] is None:
                return None
            if not isinstance(row[0], bytes) or len(row[0]) > MAX_DOCUMENT_BYTES:
                raise RecoveryContractError('Native maintenance input exceeds document budget')
            value = json.loads(row[0])
            if type(value) is not dict:
                raise RecoveryContractError('Invalid native maintenance document')
            return value

        configuration = document('runtime_identity', 'document')
        if configuration is None:
            for table in ('runtime_owner', 'runtime_dataflow_gc'):
                if reader.has_table(table) and reader.db.execute('SELECT 1 FROM ' + table + ' LIMIT 1').fetchone():
                    raise ExecutionConflict('Native ownership or GC has no execution identity')
        elif expected_attempt is None:
            raise ExecutionConflict('Native maintenance requires an identified attempt')
        binding = None
        if action_id is not None and configuration is not None:
            declaration = document('runtime_actions', 'declaration', ' WHERE action_id=?', (action_id,))
            columns = {row[1] for row in reader.db.execute('PRAGMA table_info(action_events)')}
            intent = (document('action_events', 'document',
                " WHERE attempt=? AND action_id=? AND kind='intent'", (expected_attempt, action_id))
                if 'attempt' in columns else None)
            committed = reader.has_table('runtime_commits') and reader.db.execute(
                'SELECT 1 FROM runtime_commits WHERE action_id=? LIMIT 1', (action_id,)).fetchone()
            recorded = document('runtime_sources', 'document', ' WHERE action_id=?',
                                (action_id + '-create-target-absent',))
            eligible = create_absence_history_binding(configuration['run_id'], action_id,
                declaration, intent, recorded=recorded)
            if not committed:
                binding = eligible
            if binding is not None and recorded is not None and recorded != binding:
                raise RecoveryContractError('Fixed source binding differs')
        else:
            declaration = None
    return state, configuration, binding, declaration


def read_maintenance_owner(journal, fence):
    """Return the existing fence owner fact, without claiming an owner."""
    with journal._connection() as db:
        return db.execute('SELECT 1 FROM runtime_owner WHERE fence=?', (fence,)).fetchone()


def read_runtime_owner(journal):
    """Read the current attempt/fence fact; no claim, maintenance or GC."""
    with journal._connection() as db:
        return db.execute("SELECT attempt,fence FROM runtime_owner").fetchone()


def require_gc_resource_cleanup(journal):
    """Delegate the original resource gate inside this same read snapshot."""
    from demiflow.execution.contracts.errors import UnprovenGC
    from demiflow.resources.contracts import ResourceError
    from demiflow.execution.hosts.run_state import RunResourceState
    with journal._connection() as db:
        if not db.in_transaction:
            db.execute('BEGIN')
        try:
            RunResourceState.require_gc_resource_cleanup(db)
        except ResourceError as error:
            raise UnprovenGC('Original resource cleanup is unproven: ' + str(error)) from error


def gc_root_documents(journal, *, max_document_bytes, bounds):
    """Yield only original declared material/state roots with an explicit role."""
    from .gc_roots import documents
    yield from documents(journal, max_document_bytes=max_document_bytes, bounds=bounds)


def gc_owner_publications(journal, *, maximum):
    """Project original holds without promoting evidence into material authority."""
    from .gc_roots import owners
    yield from owners(journal, maximum=maximum)



def _private_storage_reservation_is_bound(db, key, amount, run):
    """An exact external-cache cap cannot name a run artifact root.

    Keep its charge and files intact. Only the original action's immutable
    declaration can distinguish this cap from unknown artifact staging.
    """
    from pathlib import Path
    from demiflow.execution.contracts.recovery_contract import identity
    query = (" FROM runtime_sources s JOIN runtime_actions a "
             "ON s.action_id=a.action_id || '-private-model-storage'")
    count, size = db.execute('SELECT count(*),COALESCE(sum(length(CAST(s.document AS BLOB))),0)'
                            + query).fetchone()
    if count > run['limits']['max_artifacts'] or size > run['limits']['max_control_bytes']:
        return False
    found = False
    for (raw,) in db.execute('SELECT s.document' + query):
        fact = json.loads(raw)
        if (type(fact) is not dict or set(fact) != {'schema', 'paths'}
                or fact['schema'] != 'demiflow.private_model_storage.v1'
                or type(fact['paths']) is not list
                or len(fact['paths']) > run['limits']['max_artifacts']):
            return False
        for item in fact['paths']:
            if (type(item) is not dict or set(item) != {'path', 'max_disk_bytes', 'classic_lease_files'}
                    or type(item['path']) is not str or not Path(item['path']).is_absolute()
                    or type(item['max_disk_bytes']) is not int
                    or not 0 < item['max_disk_bytes'] <= run['limits']['max_scratch_bytes']):
                return False
            if key == 'private-sqlite-' + identity(item['path']):
                if amount != item['max_disk_bytes']:
                    return False
                found = True
    return found


def has_unowned_staging_reservation(journal):
    """Exclude zero balances, authenticated plans and known external charges.

    Open cuts, unknown writer purposes and historical unowned charges still
    prevent collection. Permanent external challenge bytes keep their charge;
    a settled publication proves their pending file is gone. A next-cut plan
    is free space, never an artifact root.
    """
    from demiflow.execution.contracts.recovery_contract import identity
    with journal._connection() as db:
        run = json.loads(db.execute('SELECT document FROM runtime_identity').fetchone()[0])
        maximum = run['limits']['max_artifacts']
        columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_sources)')}
        if 'checkpoint_plan_key' not in columns:
            return db.execute("SELECT 1 FROM runtime_reservations r "
                "LEFT JOIN runtime_dataflow_settlements s ON s.reservation_id=r.reservation_id "
                "LEFT JOIN runtime_dataflow_staging t ON t.reservation_id=r.reservation_id "
                "WHERE r.name='artifact_staging_bytes' AND r.amount>0 "
                "AND s.reservation_id IS NULL AND t.reservation_id IS NULL LIMIT 1").fetchone() is not None
        count, size = db.execute('SELECT count(*),COALESCE(sum(length(CAST(document AS BLOB))),0) '
                                'FROM runtime_sources WHERE action_id=checkpoint_plan_key').fetchone()
        if count > maximum or size > run['limits']['max_control_bytes']:
            return True
        rows = db.execute("SELECT r.reservation_id,r.amount,p.document FROM runtime_reservations r "
            "LEFT JOIN runtime_dataflow_settlements s ON s.reservation_id=r.reservation_id "
            "LEFT JOIN runtime_dataflow_staging t ON t.reservation_id=r.reservation_id "
            "LEFT JOIN runtime_sources p ON p.action_id=r.reservation_id AND p.action_id=p.checkpoint_plan_key "
            "WHERE r.name='artifact_staging_bytes' AND r.amount>0 AND s.reservation_id IS NULL "
            "AND t.reservation_id IS NULL LIMIT ?", (maximum + 1,)).fetchall()
        if len(rows) > maximum:
            return True
        for key, amount, raw in rows:
            if (key.startswith('private-sqlite-')
                    and _private_storage_reservation_is_bound(db, key, amount, run)):
                continue
            if amount == 32:
                from .artifact_domains import external_challenge_charge_is_settled
                if external_challenge_charge_is_settled(db, key,
                        maximum=min(65536, run['limits']['max_control_bytes'])):
                    continue
            if raw is None or len(raw.encode()) > run['limits']['max_control_bytes']:
                return True
            plan = json.loads(raw)
            if (set(plan) != {'schema', 'action_id', 'physical_digest', 'reserved_bytes'}
                    or plan['schema'] != 'demiflow.checkpoint_plan.v1'
                    or type(plan['reserved_bytes']) is not int or not 0 < amount <= plan['reserved_bytes']
                    or key != identity(['checkpoint-plan-reservation-v1', run['run_id'], plan['action_id'], plan['physical_digest']])):
                return True
            sealed = db.execute('SELECT document FROM runtime_sources WHERE action_id=?',
                                (plan['action_id'] + '-dataflow-sealed',)).fetchone()
            if sealed is None or json.loads(sealed[0]).get('physical_digest') != plan['physical_digest']:
                return True
        return False


def gc_object_page(journal, *, after, mode='run_exclusive', action_id=None, limit=64, exclude_store=None):
    """Read at most 64 candidates; only the original claim transaction authorizes GC."""
    from demiflow.execution.journal.chunk_gc import OBJECT_FIELDS
    from demiflow.execution.contracts.recovery_contract import identifier
    if mode != 'operator_object' and (limit != 64 or exclude_store is not None):
        raise ValueError('Only operator GC supports a reduced page')
    if mode not in ('run_exclusive', 'chunk_object', 'operator_object'):
        raise ValueError('Unsupported GC object page mode')
    if mode in ('chunk_object', 'operator_object') and action_id is None:
        raise ValueError('Chunk candidates require their original action')
    if action_id is not None:
        identifier(action_id)
    with journal._connection() as db:
        if mode == 'run_exclusive':
            rows = db.execute("SELECT store_id,digest,bytes,charge_id,'run_exclusive',NULL,NULL "
                'FROM runtime_dataflow_objects WHERE (store_id,digest)>(?,?) '
                'ORDER BY store_id,digest LIMIT 64', after).fetchall()
        elif mode == 'operator_object':
            from .operator_gc import candidates
            rows = candidates(db, action_id=action_id, after=after, limit=limit, exclude_store=exclude_store)
        else:
            rows = db.execute("SELECT o.store_id,o.digest,o.bytes,o.charge_id,'chunk_object',s.scope_id,s.revision "
                'FROM runtime_dataflow_objects o JOIN runtime_artifact_scope_members m '
                'ON m.store_id=o.store_id AND m.digest=o.digest AND m.charge_id=o.charge_id '
                'JOIN runtime_artifact_scopes s ON s.scope_id=m.scope_id '
                "WHERE s.action_id=? AND s.status IN ('closed','settled') AND s.unused_bytes=0 "
                'AND (o.store_id,o.digest)>(?,?) '
                "AND NOT EXISTS (SELECT 1 FROM runtime_artifact_scope_producers p WHERE p.scope_id=s.scope_id AND p.status!='retired') "
                'AND NOT EXISTS (SELECT 1 FROM artifact_owner a WHERE a.store_id=o.store_id AND a.digest=o.digest) '
                'AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_staging t LEFT JOIN runtime_dataflow_settlements d '
                'USING(reservation_id) WHERE t.allocation_scope_id=s.scope_id AND d.reservation_id IS NULL) '
                "AND NOT EXISTS (SELECT 1 FROM runtime_dataflow_gc g WHERE g.store_id=o.store_id AND g.digest=o.digest AND g.status!='done') "
                'GROUP BY o.store_id,o.digest ORDER BY o.store_id,o.digest LIMIT 64', (action_id, *after)).fetchall()
    return [dict(zip(OBJECT_FIELDS, row)) for row in rows]


def gc_recovery_roots(journal, *, max_document_bytes):
    """Yield bounded original roles; evidence never implies transitive ownership."""
    from demiflow.execution.journal.recovery_generations import current, state_refs, _roles
    from demiflow.execution.contracts.errors import UnprovenGC
    after = ''
    with journal._connection() as db:
        columns = {r[1] for r in db.execute('PRAGMA table_info(runtime_actions)')}
    if 'recovery_commit_id' not in columns:
        return
    while True:
        with journal._connection() as db:
            db.execute('BEGIN')
            row = db.execute('SELECT action_id FROM runtime_actions WHERE action_id>? '
                             'AND recovery_commit_id IS NOT NULL ORDER BY action_id LIMIT 1', (after,)).fetchone()
            if row is None:
                return
            after = row[0]
            generation = current(db, after)
            values = _roles(db, after, generation['confirmed_commit_id'], 16384)
            # Read only current state and independently protected original
            # files, using the existing protection index. Do not rescan every
            # historical generation or its retired carrier.
            commits = [(generation['confirmed_commit_id'],)]
            maximum = db.execute("SELECT json_extract(document,'$.limits.max_artifacts') FROM runtime_identity").fetchone()[0]
            protected = db.execute('SELECT DISTINCT c.commit_id FROM runtime_artifacts a '
                'JOIN runtime_commits c ON c.commit_id=a.reference_commit_id '
                'WHERE a.protected=1 AND c.action_id=? AND c.recovery_generation_revision IS NOT NULL '
                'AND c.commit_id<>? LIMIT ?', (after, generation['confirmed_commit_id'], maximum + 1)).fetchall()
            if len(protected) > maximum:
                raise UnprovenGC('Independent state roots exceed the original artifact bound')
            commits.extend(protected)
            for (commit_id,) in commits:
                values.extend(dict(role='state', reference=ref) for ref in state_refs(db, after, commit_id))
            if len(json.dumps(values).encode()) > max_document_bytes:
                raise UnprovenGC('Recovery root projection exceeds the original control bound')
        yield from values


def native_recovery_commit_scope(journal, fence, scope_id, *, bounds):
    """Read one original declaration without selecting an unbounded SQL value.

    Both native actions and their child commit scopes are supported. The child
    must retain its actual parent, and a duplicated action/scope identity is
    corrupt. Consumers still authenticate the original commit and its material
    through modules 12/13/14; the declaration alone is not adoption evidence.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import admit_workspace
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Recovery declaration requires original bounds')
    identifier(scope_id)
    with journal._execution_read(fence) as db:
        original = db.execute('SELECT length(CAST(declaration AS BLOB)),typeof(declaration) '
                              'FROM runtime_actions WHERE action_id=?', (scope_id,)).fetchone()
        child = None
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
            child = db.execute('SELECT length(CAST(parent_action_id AS BLOB)),typeof(parent_action_id),'
                               'length(CAST(declaration AS BLOB)),typeof(declaration) '
                               'FROM runtime_commit_scopes WHERE scope_id=?', (scope_id,)).fetchone()
        if original is not None and child is not None:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original action and child scope identities overlap')
        if original is None and child is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original commit scope declaration is unavailable')
        size, storage_type = original if child is None else child[2:]
        if (storage_type != 'text' or type(size) is not int or size <= 0
                or child is not None and (child[1] != 'text' or not 1 <= child[0] <= 128)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original commit scope declaration is malformed')
        run_limit = db.execute("SELECT json_extract(document,'$.limits.max_control_bytes') "
                               'FROM runtime_identity').fetchone()[0]
        maximum = min(run_limit, bounds.max_control_bytes, bounds.max_state_bytes)
        if size > min(65536, maximum) or size + 1024 > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Original commit scope declaration exceeds its metadata bound')
        admit_workspace(4096 + size * 8, bounds, resident_bytes=bounds.max_resident_bytes // 16)
        if child is None:
            parent = None
            raw = db.execute('SELECT declaration FROM runtime_actions WHERE action_id=?', (scope_id,)).fetchone()[0]
        else:
            parent, raw = db.execute('SELECT parent_action_id,declaration FROM runtime_commit_scopes '
                                     'WHERE scope_id=?', (scope_id,)).fetchone()
            identifier(parent)
            if parent == scope_id or not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (parent,)).fetchone():
                raise DataflowError('CORRUPT_ARTIFACT', 'Original child scope lost its unique native parent')
        try:
            declaration = json.loads(raw)
        except (ValueError, TypeError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original scope declaration is not valid JSON') from exc
        if type(declaration) is not dict:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original scope declaration is not an object')
        return dict(scope_id=scope_id, parent_action_id=parent, declaration=declaration)


def native_recovery_ids(journal, fence, *, bounds, parent_action_id=None):
    """Enumerate original actions or their native commit scopes, never just ACKs.

    This is a passive identity projection for the original recovery owners.
    Each commit still needs its original coordinator and material inspection;
    enumeration cannot grant a source window or declare a run reconciled.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.execution.contracts.recovery_contract import identifier
    if type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Recovery enumeration requires original bounds')
    if parent_action_id is not None:
        identifier(parent_action_id)
    with journal._execution_read(fence) as db:
        if parent_action_id is None:
            table, column, where, arguments, maximum = 'runtime_actions', 'action_id', '', (), 1024
        else:
            if not db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (parent_action_id,)).fetchone():
                raise DataflowError('FENCED', 'Recovery scope enumeration has no original native action')
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():
                return (parent_action_id,)
            table, column = 'runtime_commit_scopes', 'scope_id'
            where, arguments = ' WHERE parent_action_id=?', (parent_action_id,)
            maximum = db.execute("SELECT json_extract(document,'$.limits.max_commits') FROM runtime_identity").fetchone()[0]
        count, size, widest, bad = db.execute('SELECT count(*),COALESCE(sum(length(CAST(' + column +
            ' AS BLOB))),0),COALESCE(max(length(CAST(' + column + " AS BLOB))),0),"
            "COALESCE(sum(typeof(" + column + ")!='text'),0) FROM " + table + where, arguments).fetchone()
        byte_limit = min(bounds.max_control_bytes, bounds.max_state_bytes)
        if bad or widest > 128:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original recovery identity is malformed or too wide')
        if count > maximum or size + 256 * (count + 1) > byte_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery identity projection exceeds its original metadata bound')
        admit_workspace(4096 + size * 8 + 512 * (count + 1), bounds,
                        resident_bytes=bounds.max_resident_bytes // 16)
        rows = db.execute('SELECT ' + column + ' FROM ' + table + where +
                          ' ORDER BY ' + column + ' LIMIT ?', (*arguments, maximum + 1)).fetchall()
        result = tuple(identifier(row[0]) for row in rows)
        if parent_action_id is not None:
            if parent_action_id in result:
                raise DataflowError('CORRUPT_ARTIFACT', 'Native child scope aliases its original action')
            result = (parent_action_id, *result)
        return result


# Fixed passive projections, never caller-selected SQL or a second custody table.
# Keep original JSON as recorded text for the owning material/effect decoder.
_RECOVERY_MATERIAL = {
    'captures': ('runtime_sources', 'action_id',
        'document checkpoint_cut_key checkpoint_plan_key', 'checkpoint_cut_key IS NOT NULL'),
    'closures': ('runtime_artifact_closures', 'operation_id',
        'store_id digest key owner root_document worker_origin status allocation_scope_id '
        'pending_commit_id pending_operation_id recovery_role recovery_action_id recovery_commit_id '
        'closure_schema closure_role closure_revision closure_state retirement', ''),
    'closure_dependencies': ('runtime_artifact_closure_dependencies', 'operation_id dependency_id',
        'dependency_revision', ''),
    'closure_members': ('runtime_artifact_closure_members', 'operation_id store_id digest key', 'owner', ''),
    'owners': ('artifact_owner', 'digest store_id key owner', 'operation_id direct worker_origin', ''),
    'scopes': ('runtime_artifact_scopes', 'scope_id',
        'action_id domain_id split_ordinal chunk_ordinal start_document physical_digest capability_digest '
        'peak_bytes unused_bytes ceiling status revision chunk_document', ''),
    'producers': ('runtime_artifact_scope_producers', 'scope_id stage_id birth_index',
        'worker_origin owner status transfer_operation_id resume_commit_id resume_revision', ''),
    'scope_members': ('runtime_artifact_scope_members', 'scope_id store_id digest key owner',
        'worker_origin bytes charge_id transferred status takeover_operation_id takeover_commit_id', ''),
    'scope_roots': ('runtime_artifact_scope_roots', 'scope_id owner', 'root_document operation_id', ''),
    'staging': ('runtime_dataflow_staging', 'reservation_id',
        'store_id device inode initial_bytes publication worker_origin allocation_scope_id '
        'physical_proof checkpoint_cut_key checkpoint_capture_id',
        'NOT EXISTS (SELECT 1 FROM runtime_dataflow_settlements d '
        'WHERE d.reservation_id=runtime_dataflow_staging.reservation_id)'),
    'private_artifacts': ('runtime_artifacts', 'path',
        'commit_id protected bytes reference_commit_id checkpoint_cut_key material_store_id material_digest', ''),
    'gc': ('runtime_dataflow_gc', 'gc_id',
        'store_id digest bytes charge_id device inode status mode allocation_scope_id root_revision physical_proof',
        "status!='done'"),
    'effects': ('runtime_effects', 'action_id effect_id', 'document', ''),
    'workers': ('runtime_worker_bindings', 'allocation_id', 'revision document', ''),
}
_RECOVERY_INTEGER_FIELDS = frozenset(('direct', 'birth_index', 'resume_revision', 'bytes',
    'transferred', 'device', 'inode', 'initial_bytes', 'protected', 'root_revision',
    'closure_revision', 'dependency_revision', 'split_ordinal', 'chunk_ordinal', 'peak_bytes',
    'unused_bytes', 'ceiling', 'revision'))


def native_recovery_material_page(journal, fence, *, kind, bounds, after=(), limit=32):
    """Bounded original-run inventory, including rows with no surviving parent.

    A page conveys no adoption, physical exit, cleanup, or source grant. The run
    owner consumes all pages before admitting source work, resolves obligations
    with their original owners, and rechecks the resulting original facts.
    Missing historical fields/tables are explicit unknowns, never empty proof.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import admit_workspace
    if (type(kind) is not str or kind not in _RECOVERY_MATERIAL or type(bounds) is not Bounds
            or type(limit) is not int or not 1 <= limit <= 32 or type(after) is not tuple):
        raise DataflowError('INVALID_CONTRACT', 'Recovery material page requires a closed kind and bounded page')
    table, key_fields, value_fields, condition = _RECOVERY_MATERIAL[kind]
    keys, fields = key_fields.split(), (key_fields + ' ' + value_fields).split()
    if after and (len(after) != len(keys) or any(
            type(value) is not (int if key in _RECOVERY_INTEGER_FIELDS else str)
            or type(value) is str and (not value or len(value) > 8192)
            or type(value) is int and not 0 <= value < 2**63 for key, value in zip(keys, after))):
        raise DataflowError('INVALID_CONTRACT', 'Recovery cursor differs from its original identity fields')
    with journal._execution_read(fence) as db:
        if not db.execute('SELECT 1 FROM sqlite_master WHERE type=\'table\' AND name=?', (table,)).fetchone():
            return dict(available=False, missing_columns=tuple(fields), items=(), next_after=None)
        existing = {row[1] for row in db.execute('PRAGMA table_info(' + table + ')')}
        missing = tuple(field for field in fields if field not in existing)
        if any(key in missing for key in keys):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original material inventory has no complete row identity')
        # Schema gaps must stay visible instead of filtering all old rows out.
        if kind == 'captures' and 'checkpoint_cut_key' in missing:
            return dict(available=False, missing_columns=missing, items=(), next_after=None)
        clauses = [condition] if condition else []
        params = ()
        if after:
            clauses.append('(' + ','.join(keys) + ') > (' + ','.join('?' for _ in keys) + ')')
            params = after
        where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
        projection = ','.join(field if field in existing else 'NULL AS ' + field for field in fields)
        page = 'SELECT ' + projection + ' FROM ' + table + where + ' ORDER BY ' + ','.join(keys) + ' LIMIT ?'
        sizes = '+'.join('COALESCE(length(CAST(' + field + ' AS BLOB)),0)' for field in fields)
        invalid = '+'.join('(typeof(' + field + ") NOT IN ('null','" +
            ('integer' if field in _RECOVERY_INTEGER_FIELDS else 'text') + "'))" for field in fields)
        invalid += '+' + '+'.join('(' + key + ' IS NULL)' for key in keys)
        # This SELECT returns only numeric sizes/types, before SQLite transfers
        # any potentially hostile TEXT/BLOB or JSON value into Python.
        count, size, bad = db.execute('SELECT count(*),COALESCE(sum(' + sizes + '),0),'
            'COALESCE(sum(' + invalid + '),0) FROM (' + page + ')', (*params, limit + 1)).fetchone()
        if bad:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original material inventory has an invalid scalar field')
        run_limit = db.execute("SELECT json_extract(document,'$.limits.max_control_bytes') FROM runtime_identity").fetchone()[0]
        if size + 256 * len(fields) * (count + 1) > min(run_limit, bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Original material inventory exceeds its control byte bound')
        admit_workspace(4096 + size * 8 + 256 * len(fields) * (count + 1), bounds,
                        resident_bytes=bounds.max_resident_bytes // 16)
        rows = db.execute(page, (*params, limit)).fetchall()
        return dict(available=True, missing_columns=missing,
            items=tuple(dict(zip(fields, row)) for row in rows),
            next_after=tuple(rows[-1][:len(keys)]) if count > limit else None)


def read_confirmed_write_material(run_ref, reference, *, max_bytes, memory_admission, deadline=None):
    """Authenticate one exact original graph-write ACK for a read-only material.

    ``run_ref`` explicitly selects the producer run. ``reference`` is the
    closed per-selected-row descriptor; it supplies no authority by itself.
    Reads use original primary keys and bounded single documents, not history
    scans. The caller checks each actual decode peak against its current grant.
    No writer, recovery attempt, domain factory or publication is constructed.
    """
    from demiflow.execution.contracts.recovery_contract import RunRef, identifier
    from demiflow.execution.contracts.write_material import MATERIAL_SCHEMA, material_reference
    from demiflow.execution.contracts.record_codec import metadata_bytes, raw_workspace
    if (type(run_ref) is not RunRef or type(max_bytes) is not int or not 0 < max_bytes <= MAX_DOCUMENT_BYTES
            or not callable(memory_admission)):
        raise RunReadError('Invalid original material read contract', code='invalid_request')
    identifier(run_ref.run_id)
    ref = material_reference(reference, row=True)
    if reference['run_id'] != run_ref.run_id:
        raise RunReadError('Material belongs to a different producer run', code='invalid_request')
    expected = {key: value for key, value in reference.items() if key != 'index'}
    expected['schema'] = MATERIAL_SCHEMA
    # The original reader uses a 2 MiB page cache. Disable statement caching;
    # its one connection/query frame and the bounded reference metadata remain
    # charged alongside each raw/decode workspace in the caller's same grant.
    retained = 2 * 1024**2 + 65536 + 2 * metadata_bytes(reference)
    memory_admission(retained)
    with read_run(run_ref.directory, deadline=deadline, cached_statements=0) as reader:
        def one(sql, args=()):
            # SQLite's returned BLOB and Python bytes can coexist. This check
            # precedes execute/fetch; actual decode admission follows below.
            memory_admission(retained + 2 * (max_bytes + 1))
            row = reader.db.execute(sql, (max_bytes + 1, *args)).fetchone()
            if row is None or type(row[0]) is not bytes or len(row[0]) > max_bytes:
                raise RunReadError('Original material confirmation is absent or exceeds its byte bound')
            raw = row[0]
            memory_admission(retained + raw_workspace(raw, typed=False))
            return _bounded_object(raw)
        configuration = one('SELECT ' + _TEXT_BYTES + ' FROM runtime_identity WHERE singleton=1')
        if configuration.get('run_id') != run_ref.run_id:
            raise RunReadError('Producer journal differs from the original RunRef')
        del configuration
        scope = reference['action_id']
        committed = reader.db.execute('SELECT action_id,status FROM runtime_commits WHERE commit_id=?',
                                      (reference['origin'],)).fetchone()
        if committed != (scope, 'acked'):
            raise RunReadError('Material has no original scope ACK')
        declaration = one('SELECT substr(CAST(declaration AS BLOB),1,?) FROM runtime_commit_scopes WHERE scope_id=?',
                          (scope,))
        if (declaration.get('schema') != 'demiflow.write.v1' or declaration.get('sink_id') != reference['sink_id']
                or declaration.get('node_id') != reference['sink_id'] or declaration.get('no_effect') is not None
                or declaration.get('request', {}).get('scope') != 'batch'):
            raise RunReadError('Material does not belong to an original publishing WriteOp scope')
        batch = declaration.get('batch')
        if type(batch) is not dict or batch.get('finish') is not False:
            raise RunReadError('Material has no original selected batch')
        rows, members = batch.get('rows'), batch.get('selected')
        if (type(rows) is not int or not 0 < rows <= 65536
                or members is not None and type(members) is not list):
            raise RunReadError('Material has invalid original selected members')
        previous = -1
        for index in members or ():
            if type(index) is not int or not previous < index < rows:
                raise RunReadError('Material has invalid original selected members')
            previous = index
        selected = rows if members is None else len(members)
        if selected != reference['rows']:
            raise RunReadError('Material differs from original selected members')
        request_key = declaration['request_key']
        del declaration, batch, members
        receipt = one('SELECT ' + _TEXT_BYTES + ' FROM runtime_receipts WHERE commit_id=? AND sink_id=?',
                      (reference['origin'], reference['sink_id']))
        data = receipt.get('data')
        native = data.get('native') if type(data) is dict else None
        if (set(receipt) != {'commit_id', 'sink_id', 'status', 'data'}
                or receipt['commit_id'] != reference['origin'] or receipt['sink_id'] != reference['sink_id']
                or receipt['status'] != 'committed' or type(native) is not dict
                or set(native) != {'commit_id', 'sink_id', 'status', 'data'}
                or native['commit_id'] != receipt['commit_id'] or native['sink_id'] != receipt['sink_id']
                or native['status'] != 'committed' or native['data'] != expected
                or receipt['data'].get('request_key') != request_key or receipt['data'].get('no_effect') is not None):
            raise RunReadError('Material differs from its exact original confirmed receipt')
    return ref
