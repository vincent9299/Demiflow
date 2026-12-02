"""Batching of one development turn's provider events before they reach the store.

Every pending entry becomes one stored event, and a turn's events are budgeted
(``Limits.events_per_turn``). Providers stream text a few tokens at a time, so
deltas of the same message item are merged until FLUSH_BYTES of text wait or
WINDOW seconds passed since the last flush; ``due`` flushes what waited that
long while the provider was silent. Usage samples keep their order among
themselves but do not end a merge, because statistics never read them against
message text. Identical consecutive review progress is stored once, and so is a
message item that a provider completes again with the same text (only an
interruption it reports is stored again).
"""
from __future__ import annotations

import hashlib
import threading
import time
from typing import Any, Callable

WINDOW = 0.1
FLUSH_BYTES = 4096
MERGE_BYTES = 16384
PAGE_BYTES = 32768
PAGE_CHARS = 8000
USAGE_BATCH = 16
_TEXT = frozenset({'message.delta', 'message.completed', 'output.delta'})
_DELTAS = frozenset({'message.delta', 'output.delta'})


def _item(data: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in data.items() if key != 'text'}


class TurnEvents:
    """Pending events of one turn. The turn thread and the input bridge may both flush."""

    def __init__(self, store: Any, tid: str, notify: Callable[[], None], *,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._store, self._tid, self._notify, self._clock = store, tid, notify, clock
        self._pending: list[tuple[str, dict[str, Any], bool]] = []
        self._bytes = 0
        self._last_flush = clock()
        self._progress: dict[str, Any] | None = None
        self._completed: dict[str, tuple[Any, str]] = {}
        self._lock = threading.RLock()

    def flush(self) -> None:
        with self._lock:
            if not self._pending:
                return
            batch, self._pending, self._bytes = self._pending, [], 0
            self._last_flush = self._clock()
            self._store.events_batch(self._tid, batch)
            self._notify()

    def due(self) -> None:
        """Flush what waited WINDOW seconds; the provider poll calls this between reads."""
        with self._lock:
            if self._waited():
                self.flush()

    def emit(self, kind: str, data: dict[str, Any]) -> None:
        with self._lock:
            if kind in _TEXT:
                self._text(kind, data)
                return
            self._pending.append((kind, data, False))
            self._bytes += 256
            if kind != 'usage.observed' or len(self._pending) >= USAGE_BATCH or self._waited():
                self.flush()

    def progress(self, payload: dict[str, Any]) -> None:
        with self._lock:
            if payload == self._progress:
                return
            self._progress = dict(payload)
            self.flush()
            self._store.event(self._tid, 'review.progress', payload)
            self._notify()

    def _waited(self) -> bool:
        return bool(self._pending) and self._clock() - self._last_flush >= WINDOW

    def _repeated(self, data: dict[str, Any]) -> bool:
        item = data.get('item_id')
        if not isinstance(item, str):
            return False
        seen = (data.get('channel'), hashlib.sha256(str(data.get('text', '')).encode()).hexdigest())
        repeated = self._completed.get(item) == seen and not data.get('interrupted')
        self._completed[item] = seen
        return repeated

    def _text(self, kind: str, data: dict[str, Any]) -> None:
        if kind == 'message.completed' and self._repeated(data):
            return
        content = data.get('text', '')
        size = len(content.encode())
        if size > PAGE_BYTES:
            if kind == 'message.completed':
                self._pending.append(('message.completed', dict(data, text='', paged=True), False))
                kind = 'output.delta'
            for offset in range(0, len(content), PAGE_CHARS):
                part = content[offset:offset + PAGE_CHARS]
                self._pending.append((kind, dict(data, text=part), False))
                self._bytes += len(part.encode())
            self.flush()
            return
        if kind in _DELTAS:
            index = len(self._pending) - 1
            while index >= 0 and self._pending[index][0] == 'usage.observed':
                index -= 1
            if index >= 0:
                previous_kind, previous, _ = self._pending[index]
                text = previous.get('text', '')
                if previous_kind == kind and _item(previous) == _item(data) and len(text.encode()) + size <= MERGE_BYTES:
                    self._pending[index] = (kind, dict(previous, text=text + content), False)
                    self._bytes += size
                    if self._bytes >= FLUSH_BYTES or self._waited():
                        self.flush()
                    return
        self._pending.append((kind, data, False))
        self._bytes += size
        if kind == 'message.completed' or self._bytes >= FLUSH_BYTES or self._waited():
            self.flush()
