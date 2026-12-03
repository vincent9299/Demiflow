"""Prompt semantics over the original bounded request-history store.

The domain owns request identity, compact metadata, references, complete HTTP
retry eligibility and offline values. The store owns the original transactions,
writer leases, page limits and bounded queues; no SQL/connection is exposed here.
"""
from __future__ import annotations

import hashlib
import json
import threading
import uuid
from pathlib import Path

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.request_history import (
    HistoryRequest, RequestHistory, MAX_DISK_BYTES,
)
from .errors import PromptBudgetExceededError, PromptError
from .journal import UncertainPromptCall, canonical, request_key, _failure_record


def _metadata(value):
    """Keep text/options; replace inline binary data with a content digest."""
    if isinstance(value, dict):
        return {key: _metadata(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_metadata(item) for item in value]
    if isinstance(value, str) and value.startswith('data:') and ';base64,' in value:
        return {'data_uri_sha256': hashlib.sha256(value.encode()).hexdigest(),
                'media_type': value[5:value.index(';')], 'data_uri_chars': len(value)}
    return value


def _envelope(request, *, metadata=False):
    return HistoryRequest(request_key(request), canonical(_metadata(request)) if metadata else None)


def _references(position):
    from .call_ref import PromptRecordRef
    return {'request_id': position.key, 'journal_path': position.path,
            **{kind + '_ref': PromptRecordRef(position.path, position.key, kind,
                                             position.attempt).to_dict()
               for kind in ('request', 'response')}}


def _invoke(method, *args, **kwargs):
    """Translate only this history's closed control failures at the domain edge."""
    try:
        return method(*args, **kwargs)
    except DataflowError as error:
        if not error.context.get('request_history'):
            raise
        target = {'UNKNOWN_EFFECT': UncertainPromptCall,
                  'BUDGET_EXCEEDED': PromptBudgetExceededError,
                  'CANCELLED': PromptError}.get(error.code)
        if target is None:
            raise
        raise target(error._message) from error


class SQLitePromptJournal:
    """Keep durable prompt results in one bounded native SQLite history.

    ``path`` and optional finite ``max_requests`` bind this store at construction.
    ``throughput`` retains the original shard/queue limits; ``read_only`` never
    creates or mutates a file. Results and attempts preserve their original keys.
    """
    def __init__(self, path, max_requests=None, *, timeout_s=30, legacy_source=None,
                 read_only=False, throughput=None, max_disk_bytes=None):
        if read_only and legacy_source:
            raise ValueError('A read-only journal cannot import legacy records')
        self._history = RequestHistory(path, max_requests, timeout_s=timeout_s,
            read_only=read_only, throughput=throughput, max_disk_bytes=max_disk_bytes)
        if self._history.shard_count > 1 and legacy_source:
            raise ValueError('Legacy import requires a single journal shard')
        self._legacy_source = legacy_source
        self._import_lock = threading.RLock()

    @classmethod
    def from_history(cls, history, *, legacy_source=None):
        """Interpret a history already bound by the engine's original owner."""
        if type(history) is not RequestHistory:
            raise TypeError('Expected an original bounded request-history handle')
        if history.read_only and legacy_source:
            raise ValueError('A read-only journal cannot import legacy records')
        if history.shard_count > 1 and legacy_source:
            raise ValueError('Legacy import requires a single journal shard')
        result = cls.__new__(cls)
        result._history = history
        result._legacy_source = legacy_source
        result._import_lock = threading.RLock()
        return result

    @property
    def path(self):
        """Return the bound history location; callers cannot retarget the store."""
        return self._history.path

    @property
    def limit(self):
        """Return the original private persistent request ceiling."""
        return self._history.limit

    @limit.setter
    def limit(self, value):
        self._history.limit = value

    @property
    def read_only(self):
        """Whether this handle forbids every storage mutation."""
        return self._history.read_only

    @property
    def shard_count(self):
        """Return the fixed number of original request-key shards."""
        return self._history.shard_count

    def _ready(self):
        with self._import_lock:
            if self._legacy_source:
                source = self._legacy_source
                self.import_lance(**source)
                self._legacy_source = None

    def _lookup(self, request, *, with_references, max_bytes=None, memory_admission=None):
        self._ready()
        envelope = _envelope(request)
        result = _invoke(self._history.lookup_bounded, envelope, max_bytes=max_bytes,
                         with_references=False, memory_admission=memory_admission)
        if result is None:
            return None, None
        if result.intent_missing and not self.read_only:
            intent = _envelope(request, metadata=True)
            _invoke(self._history.fill_intent, intent.key, intent.metadata)
        refs = _references(result.position)
        decode = json.loads if memory_admission is None else memory_admission.decode
        if result.response is None:
            error = UncertainPromptCall('Request reserved without complete response: ' + envelope.key)
            saved = decode(result.error) if result.error else {}
            error.call = {key: value for key, value in (saved.get('call') or {}).items()
                          if key not in {'partial_response', 'partial_body', 'pending_event',
                                         'provider_error', 'last_event'}}
            error.call.update(refs, reused=True, error_ref={**refs['request_ref'], 'kind': 'error'})
            raise error
        value = decode(result.response)
        if result.references:
            value = {**value, '_legacy_refs': decode(result.references)}
        return value, refs if with_references else None

    def lookup(self, request, *, memory_admission=None):
        """Return a complete saved result or reject an uncertain reservation."""
        return self._lookup(request, with_references=False, memory_admission=memory_admission)[0]

    def lookup_with_references(self, request, *, memory_admission=None):
        """Read the complete result and original attempt references together."""
        return self._lookup(request, with_references=True, memory_admission=memory_admission)

    def lookup_bounded(self, request, *, max_bytes, with_references=False, memory_admission=None):
        """Admit original stored UTF-8 bytes before SQL fetch and JSON decode."""
        if type(with_references) is not bool:
            raise ValueError('Journal with_references must be boolean')
        value, refs = self._lookup(request, with_references=with_references,
                                  max_bytes=max_bytes, memory_admission=memory_admission)
        return (value, refs) if with_references else value

    def reserve(self, request):
        """Durably reserve this exact request and own its original writer lease."""
        self._ready()
        return _invoke(self._history.reserve, _envelope(request, metadata=True))

    def reserve_http_retry(self, request, *, expected_attempt, expected_status, max_attempts, memory_admission=None):
        """Retry only an exact complete HTTP error, using attempt/result CAS."""
        if (type(expected_attempt) is not int or expected_attempt < 1
                or type(max_attempts) is not int or not 2 <= max_attempts <= 6
                or type(expected_status) is not int or not 400 <= expected_status <= 599):
            raise ValueError('Invalid bounded HTTP retry reservation')
        if type(self.limit) is not int or self.limit < 0:
            raise ValueError('HTTP retry requires a finite persistent request budget')
        self._ready()
        envelope = _envelope(request, metadata=True)
        original = _invoke(self._history.lookup_bounded, envelope, max_bytes=None, memory_admission=memory_admission)
        decode = json.loads if memory_admission is None else memory_admission.decode
        if (original is None or original.response is None
                or original.position.attempt != expected_attempt
                or decode(original.response).get('status_code') != expected_status):
            raise ValueError('HTTP retry no longer matches the saved complete error')
        return _invoke(self._history.reserve_retry, envelope,
            expected_attempt=expected_attempt,
            expected_digest=hashlib.sha256(original.response.encode()).hexdigest(),
            max_attempts=max_attempts, actor='native-http-retry',
            reason=f'Explicit HTTP {expected_status} retry policy; max_attempts={max_attempts}',
            operation_id=f'http-retry:{envelope.key}:{expected_attempt}', memory_admission=memory_admission)

    def response(self, request, record):
        """Commit the exact complete provider result and release its writer lease."""
        self._ready()
        return _references(_invoke(self._history.response, _envelope(request), canonical(record)))

    def failed(self, request, error, elapsed=None):
        """Save failure evidence without inventing a complete response or refund."""
        self._ready()
        return _references(_invoke(self._history.failed, _envelope(request),
                                   canonical(_failure_record(error, elapsed))))

    def references(self, request):
        """Return stable references for the current original request attempt."""
        self._ready()
        return _references(_invoke(self._history.references, _envelope(request)))

    def registered_keys(self, *, max_keys=100000):
        """Read original keys under the explicit finite key-count bound."""
        self._ready()
        return _invoke(self._history.registered_keys, max_keys=max_keys)

    def read(self, key, kind='response'):
        """Read one component and restore explicitly externalized offline inputs."""
        from .sqlite_offline import restore
        value = self.read_serialized(key, kind=kind)
        return restore(json.loads(value)) if value is not None else None

    def read_serialized(self, key, *, kind='response', max_bytes=None, memory_admission=None):
        """Read one original serialized component through the bounded storage port."""
        self._ready()
        return _invoke(self._history.read_component, key, kind=kind, max_bytes=max_bytes,
                       memory_admission=memory_admission)

    def fill_offline_request(self, key, record, stored):
        """Persist an explicit offline request, comparing any original value by CAS."""
        from .sqlite_offline import restore
        self._ready()
        old = _invoke(self._history.read_component, key, kind='request')
        expected = None
        if old is not None and old != stored:
            if restore(json.loads(old)) != record:
                raise ValueError('Offline request changed')
            expected = hashlib.sha256(old.encode()).hexdigest()
        return _invoke(self._history.fill_intent, key, stored, expected_digest=expected)

    def complete_offline_response(self, key, payload):
        """Commit an explicitly submitted, already validated offline response."""
        self._ready()
        return _invoke(self._history.complete_external, key, payload)

    def request_ids(self):
        """Inspect all request identities in this explicitly selected history."""
        self._ready()
        return _invoke(self._history.request_ids)

    def records(self, kind='response'):
        """Inspect stored components, restoring explicit offline input references."""
        from .sqlite_offline import restore
        self._ready()
        return {key: restore(json.loads(value))
                for key, value in _invoke(self._history.records, kind).items()}

    def calls(self, *, pending_only=False):
        """Explicitly inspect complete or pending records; not a runtime report."""
        self._ready()
        return _invoke(self._history.calls, pending_only=pending_only)

    def call_page(self, **kwargs):
        """Read a page bounded by the original row and encoded-byte limits."""
        self._ready()
        return _invoke(self._history.call_page, **kwargs)

    def stats(self):
        """Read explicit counts of complete and uncertain original reservations."""
        self._ready()
        return _invoke(self._history.stats)

    def inspection_stats(self):
        """Read scalar history inspection counts without decoding record bodies."""
        self._ready()
        return _invoke(self._history.inspection_stats)

    def throughput_metrics(self):
        """Inspect the original storage queue counters on explicit request."""
        return _invoke(self._history.throughput_metrics)

    def requeue_uncertain(self, keys, **kwargs):
        """Explicitly authorize uncertainty recovery only after old writers exit."""
        self._ready()
        return _invoke(self._history.requeue_uncertain, keys, **kwargs)

    def requeue_http_errors(self, keys, *, expected_statuses, actor, reason, operation_id=None):
        """Explicitly recover only original complete errors with listed HTTP statuses."""
        self._ready()
        keys, statuses = sorted(set(keys)), set(expected_statuses)
        if not keys or not actor.strip() or not reason.strip():
            raise ValueError('Explicit request keys, actor and reason are required')
        if not statuses or any(type(s) is not int or not 400 <= s <= 599 for s in statuses):
            raise ValueError('Explicit HTTP error statuses in 400..599 are required')
        operation_id = operation_id or uuid.uuid4().hex
        expected = {}
        for key in keys:
            row = _invoke(self._history.recovery_candidate, key, operation_id=operation_id)
            if row is None or row[0] is None or json.loads(row[0]).get('status_code') not in statuses:
                raise ValueError('Only matching saved HTTP errors can be requeued: ' + key)
            expected[key] = (row[1], hashlib.sha256(row[0].encode()).hexdigest())
        return _invoke(self._history.requeue_completed, keys, expected_records=expected,
                       actor=actor, reason=reason, operation_id=operation_id)

    def recovery_history(self):
        """Read original archived attempts without authorizing another request."""
        self._ready()
        return _invoke(self._history.recovery_history)

    def import_lance(self, *, root, relative_uri, version, batch_size=256, log=None):
        """Import one fixed Lance snapshot without rereading request bodies."""
        if self.read_only:
            raise PermissionError('The prompt journal is read-only: ' + str(self.path))
        if self.shard_count != 1:
            raise ValueError('Legacy import requires a single journal shard')
        source = {'root': str(Path(root).absolute()), 'relative_uri': str(relative_uri), 'version': version}
        def rows():
            import lance
            from ..lance.storage import resolve_local_uri
            ds = lance.dataset(str(resolve_local_uri(Path(root) / relative_uri)), version=version)
            count = 0
            for batch in ds.to_batches(columns=['key', 'written_version'],
                                       filter="starts_with(key, 'request/')", batch_size=batch_size):
                for row in batch.to_pylist():
                    ref = {'relative_uri': str(relative_uri), 'version': row['written_version'], 'key': row['key']}
                    yield row['key'].split('/',1)[1], None, canonical({'request_ref': ref})
                    count += 1
            if log:
                log(f'Legacy call import: {count:,} request keys; reading responses (image bytes are not copied)')
            completed = 0
            for batch in ds.to_batches(columns=['key', 'payload', 'written_version'],
                                       filter="starts_with(key, 'response/')", batch_size=batch_size):
                for row in batch.to_pylist():
                    ref = {'relative_uri': str(relative_uri), 'version': row['written_version'], 'key': row['key']}
                    yield row['key'].split('/',1)[1], row['payload'], canonical({'response_ref': ref})
                    completed += 1
                if log:
                    log(f'Legacy call import: copied {completed:,} complete responses')
        return _invoke(self._history.import_records, marker=canonical(source), rows=rows())

    def close(self):
        """Wait for actual writer completion before releasing leases and connections."""
        return _invoke(self._history.close)
