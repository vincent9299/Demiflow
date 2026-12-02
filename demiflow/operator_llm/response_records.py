"""Optional run response recording, independent of paid-request admission.

``options['response_records']`` is absent/None by default. An explicit mapping
selects bounded best-effort recording; ``reuse=True`` additionally permits exact
same-program/member responses to satisfy a call. Explicit private/offline stores
retain their stronger contracts and cannot be combined with this option.
"""
from __future__ import annotations

import asyncio
import math
from dataclasses import dataclass


@dataclass(frozen=True)
class _ImageBytes:
    """Received, already validated image bytes awaiting optional admission."""
    raw: bytes


_DEFAULTS = dict(reuse=False, max_record_bytes=64 << 10, buffer_bytes=1 << 20,
                 max_pending=2, max_records=128, storage_bytes=1 << 20)
_MAXIMA = dict(max_record_bytes=16 << 20, buffer_bytes=64 << 20,
               max_pending=64, max_records=4096, storage_bytes=64 << 20)


def response_record_policy(options):
    """Validate a closed, finite record policy without allocating resources."""
    options = options or {}
    raw = options.get('response_records')
    if raw is None:
        return None
    if type(raw) is not dict or set(raw) - _DEFAULTS.keys():
        raise ValueError('response_records requires a closed configuration mapping')
    if any(options.get(key) is not None for key in
           ('sqlite_journal', 'journal_dir', 'offline_dir', 'offline_store')):
        raise ValueError('response_records cannot overlap a private journal or offline input')
    policy = {**_DEFAULTS, **raw}
    if type(policy['reuse']) is not bool:
        raise ValueError('response_records.reuse must be boolean')
    for key, maximum in _MAXIMA.items():
        if type(policy[key]) is not int or not 1 <= policy[key] <= maximum:
            raise ValueError(f'response_records.{key} must be an integer from 1 to {maximum}')
    if policy['max_record_bytes'] > min(policy['storage_bytes'], policy['buffer_bytes']):
        raise ValueError('response_records record limit must fit its storage and buffer')
    return policy


def optional_records(journal):
    """Whether this original journal owns a droppable response-record window."""
    return journal is not None and getattr(journal, 'optional_records', None) is not None


def lookup_buffer_bytes(policy):
    """One bounded read slot inside the original shared record buffer."""
    return max(1, policy['buffer_bytes'] // policy['max_pending'])


def _record_shape(value, maximum):
    """Before copying, bound JSON encoding plus all retained encoding copies.

    The closed walk invokes no user serializers. Six bytes per code point covers
    JSON escaping, and a conservative object/container bound covers the retained
    clone. The bounded recursion stack is the only allocation in this scan.
    """
    from .journal import RequestRecord
    nodes = 0

    def walk(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 65536 or depth > 32:
            raise OverflowError
        kind = type(item)
        if kind is _ImageBytes:
            # This closed internal carrier is encoded only after admission.
            # Include the original bytes and base64 bytes/string coexistence.
            size = 4 * ((len(item.raw) + 2) // 3)
            encoded, resident = size + 2, 512 + len(item.raw) + 5 * size
        elif kind is str:
            encoded, resident = 2 + 6 * len(item), 256 + 4 * len(item)
        elif kind is int:
            encoded, resident = 2 + item.bit_length(), 256 + item.bit_length()
        elif kind is float:
            if not math.isfinite(item):
                raise ValueError('Response records require finite JSON values')
            encoded, resident = 32, 256
        elif kind in (bool, type(None)):
            encoded, resident = 5, 256
        elif kind in (dict, RequestRecord, list, tuple):
            encoded, resident = 2, 256 + 128 * len(item)
            if resident > maximum:
                raise OverflowError
            for key, child in (item.items() if kind in (dict, RequestRecord) else enumerate(item)):
                if kind in (dict, RequestRecord):
                    if type(key) is not str:
                        raise ValueError('Response records require string JSON keys')
                    encoded += 4 + 6 * len(key)
                    resident += 256 + 4 * len(key)
                child_encoded, child_resident = walk(child, depth + 1)
                encoded += child_encoded + 1
                resident += child_resident
                if 2 * resident + 10 * encoded + 8192 > maximum:
                    raise OverflowError
        else:
            raise ValueError('Response records require strict JSON values')
        if 2 * resident + 10 * encoded + 8192 > maximum:
            raise OverflowError
        return encoded, resident

    encoded, resident = walk(value, 0)
    return encoded, 2 * resident + 10 * encoded + 8192


def _clone(value):
    # Called only after the complete closed shape has acquired its finite slot.
    if type(value) is _ImageBytes:
        import base64
        return base64.b64encode(value.raw).decode('ascii')
    if isinstance(value, dict):
        return {key: _clone(child) for key, child in value.items()}
    if type(value) in (list, tuple):
        return [_clone(child) for child in value]
    return value


def ordinary_record_failure(error):
    """Only ordinary capacity/I/O loss is droppable; authority errors are not."""
    import errno
    import sqlite3
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    if isinstance(error, ExecutionBudgetExceeded):
        return True
    if isinstance(error, DataflowError):
        return error.code == 'BUDGET_EXCEEDED'
    if isinstance(error, PermissionError):
        return False
    if isinstance(error, OSError):
        return error.errno in (errno.ENOSPC, errno.EDQUOT, errno.EIO, errno.EBUSY, errno.EAGAIN)
    if isinstance(error, sqlite3.OperationalError):
        code = getattr(error, 'sqlite_errorcode', None)
        return code is not None and code & 255 in (
            sqlite3.SQLITE_FULL, sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR)
    return False


class OptionalResponseRecords:
    """One original instance's bounded offer window, using its managed tasks.

    No task/pool exists until the first accepted offer. Bytes remain owned until
    the existing blocking I/O actually completes, even under cancellation.
    """
    def __init__(self, policy, *, create_task, io_workers, wire_record_bytes=None):
        import threading
        self._bytes_lock = threading.Lock()
        self.policy, self._create_task = policy, create_task
        self.record_bytes = min(policy['max_record_bytes'], wire_record_bytes) if wire_record_bytes is not None else policy['max_record_bytes']
        self.capacity = min(policy['max_pending'], max(0, io_workers - 1))
        self.pending, self.bytes = set(), 0
        self.closed, self.failure = False, None
        self.accepted = self.dropped = self.saved = 0

    def check(self):
        if self.failure is not None:
            raise self.failure

    def _reserve_bytes(self, amount):
        with self._bytes_lock:
            if self.bytes + amount > self.policy['buffer_bytes']:
                return False
            self.bytes += amount
            return True

    def _release_bytes(self, amount):
        with self._bytes_lock:
            self.bytes -= amount

    def reserve_lookup(self):
        """Borrow one fixed slot before request/reply conversion.

        Reads and offers use the same original byte account. Each reply must
        fit the same sealed slot on the driver; a full buffer is a miss.
        Original I/O workers bound simultaneous reads without another queue.
        """
        return self._reserve_bytes(lookup_buffer_bytes(self.policy))

    def release_lookup(self):
        self._release_bytes(lookup_buffer_bytes(self.policy))

    def offer(self, journal, operation, request, record, io):
        self.check()
        if self.closed:
            # A late actual response may settle during work close. Its required
            # accounting remains active; a new optional record is simply lost.
            self.dropped += 1
            return
        if len(self.pending) >= self.capacity:
            self.dropped += 1
            return
        try:
            encoded, charge = _record_shape((request, record), self.policy['buffer_bytes'])
        except OverflowError:
            self.dropped += 1
            return
        if encoded > self.record_bytes:
            self.dropped += 1
            return
        # The original CLI journal executor has one shared optional admission
        # window, leaving a worker for necessary quota/read operations.
        shared_slot = getattr(io, 'optional_record_slot', None)
        if shared_slot is not None and not shared_slot.acquire(blocking=False):
            self.dropped += 1
            return
        # The original kernel profile already owns buffer_bytes. Reserve its
        # slot before copying, scheduling or encoding any optional body.
        if not self._reserve_bytes(charge):
            if shared_slot is not None:
                shared_slot.release()
            self.dropped += 1
            return
        try:
            owned_request, owned_record = _clone(request), _clone(record)
            async def save():
                try:
                    stored = await io(journal._save_optional, operation, owned_request, owned_record)
                    if stored:
                        self.saved += 1
                except BaseException as error:
                    if isinstance(error, asyncio.CancelledError) or not ordinary_record_failure(error):
                        self.failure = error.with_traceback(None)
                finally:
                    self._release_bytes(charge)
                    if shared_slot is not None:
                        shared_slot.release()
            coroutine = save()
            try:
                task = self._create_task(coroutine)
            except BaseException:
                coroutine.close()
                raise
            self.pending.add(task)
            task.add_done_callback(self.pending.discard)
            self.accepted += 1
        except BaseException:
            self._release_bytes(charge)
            if shared_slot is not None:
                shared_slot.release()
            raise

    async def drain(self):
        self.closed = True
        # Never cancel a submitted write or drop its owner on deadline. The
        # outer original instance owns cancellation/timeout and actual exit.
        while self.pending:
            done, _ = await asyncio.wait(tuple(self.pending))
            self.pending.difference_update(done)
        return self.failure


async def record_response(journal, request, record, io, *, image_bytes=None):
    """Offer optional records without awaiting disk; preserve strong journals."""
    from .journal import records_enabled
    if not records_enabled(journal):
        return None
    if optional_records(journal):
        if image_bytes is not None:
            if type(image_bytes) is not bytes:
                raise TypeError('Optional image response requires received bytes')
            # A URI is a business output, not durable response content. Keep
            # the received bytes in the existing opaque, bounded document.
            # The clone below encodes only after its complete slot is owned.
            record = {**record, 'body': {
                'image_response': 'demiflow.image-response.v1',
                'sha256': record['body']['image']['sha256'],
                'data': _ImageBytes(image_bytes)}}
        journal.optional_records.offer(journal, 'response', request, record, io)
        return None
    return await io(journal.response, request, record)


async def record_failure(journal, request, error, elapsed, io):
    """Record a bounded error summary without retaining exception graphs."""
    from .journal import records_enabled
    if not records_enabled(journal):
        return
    if optional_records(journal):
        # A failure body is diagnostic only. Do not call arbitrary __str__ or
        # retain traceback/call metadata when offering optional records.
        record = {'type': type(error).__name__}
        if elapsed is not None and math.isfinite(elapsed) and elapsed >= 0:
            record['elapsed_s'] = elapsed
        journal.optional_records.offer(journal, 'failed', request, record, io)
        return
    await io(journal.failed, request, error, elapsed)


async def drain_records(journal):
    """Drain the existing optional owner before its original I/O pool closes."""
    if optional_records(journal):
        return await journal.optional_records.drain()
    return None


def declaration_record_facts(declaration):
    """Project finite buffers and explicit record options from passive factories."""
    from demiflow.execution.operator_bindings.dataflow_model_factory import (
        PromptFactory, EmbeddingFactory, RoutedPromptFactory)
    if declaration is None:
        return 0, None
    if declaration.target is RoutedPromptFactory:
        children = declaration.constructor_args[0]
        return sum(declaration_record_facts(child)[0] for child in children.values()), None
    if declaration.target is PromptFactory:
        options = declaration.constructor_args[0].options
    elif declaration.target is EmbeddingFactory:
        options = declaration.constructor_args[0].get('options')
    else:
        return 0, None
    policy = response_record_policy(options)
    if policy is None:
        return 0, None
    # Buffer includes cloned bodies, optional encoding copies and task shells.
    return policy['buffer_bytes'] + 4096, options['response_records']
