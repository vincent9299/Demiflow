"""Borrow original recovery credit for the lifetime of one real read phase."""
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar

from .contracts import ResourceError

_CURRENT = ContextVar('original_resource_recovery_workspace', default=None)


@contextmanager
def phase(control_memory, *, raw_bytes=0, maximum=None):
    """Keep all decoded objects until this phase's actual consumers finish.

    Nested phases keep the outer scope/account alive. An unresolved remote
    probe owns its separate original hold and is never retired by this stack.
    """
    parent = _CURRENT.get()
    original = (parent[1] if parent is not None else
                dict(port=control_memory, maximum=maximum, used=0))
    if original['port'] != control_memory:
        raise ResourceError('FENCED', 'Recovery phase changed its original control account')
    with ExitStack() as holds:
        def reserve(size):
            if original['maximum'] is not None and original['used'] + size > original['maximum']:
                raise ResourceError('QUOTA_EXCEEDED', 'Recovery exceeds its original available control window')
            held = control_memory(size)
            if held is None:
                raise ResourceError('QUOTA_EXCEEDED', 'Original recovery read credit is unavailable')
            original['used'] += size
            def release():
                held.release()
                original['used'] -= size
            holds.callback(release)
        token = _CURRENT.set((reserve,original))
        try:
            if raw_bytes:
                reserve(raw_bytes)
            yield
        finally:
            _CURRENT.reset(token)


def admit_document(size):
    """Pre-admit one actual bounded JSON decode, not hypothetical future pages.

    64 bytes per encoded byte covers JSON containers/scalars/string backing
    plus raw/text coexistence; 1024 covers the per-document shell. All copies
    parsed in this phase remain charged until the phase closes.
    """
    current = _CURRENT.get()
    if current is not None:
        current[0](1024 + 64 * size)


def admit_retained(size):
    """Keep a closed metadata projection in its original enclosing phase."""
    current = _CURRENT.get()
    if current is not None:
        current[0](size)


def reader_bounds(bounds):
    """Limit a public reader to the unconsumed part of its borrowed hold."""
    from dataclasses import replace
    current = _CURRENT.get()
    if current is None:
        return bounds
    account = current[1]
    available = bounds.max_resident_bytes
    if account['maximum'] is not None:
        available = min(available, account['maximum'] - account['used'])
    if available <= 0:
        raise ResourceError('QUOTA_EXCEEDED', 'Original recovery page has no remaining decode credit')
    return replace(bounds, max_resident_bytes=available)


@contextmanager
def reader_phase(bounds):
    """Borrow one actual public-reader window until its page is consumed.

    Bounds alone is not an account hold. Suballocations below merely debit
    this same retained hold, including08's row beside15's decoding workspace.
    No decoded page may escape; its closed cursor/owner projection is charged
    separately in the enclosing phase. Unknown remote probes keep their holds.
    """
    current = _CURRENT.get()
    if current is None:
        yield bounds
        return
    original = current[1]
    size = bounds.max_resident_bytes
    if original['maximum'] is not None:
        size = min(size, original['maximum'] - original['used'])
    # Another original probe may still hold credit outside this synchronous
    # stack. Try a smaller window without cancelling it or changing its grant.
    held = None
    while size >= 4096:
        held = original['port'](size)
        if held is not None:
            break
        size //= 2
    if held is None:
        raise ResourceError('QUOTA_EXCEEDED', 'Original child page awaits its existing control credit')
    original['used'] += size
    borrowed = dict(port=original['port'], maximum=size, used=0)
    def consume(amount):
        if borrowed['used'] + amount > size:
            raise ResourceError('QUOTA_EXCEEDED', 'Original child page exceeds its borrowed window')
        borrowed['used'] += amount
    token = _CURRENT.set((consume, borrowed))
    try:
        yield reader_bounds(bounds)
    finally:
        _CURRENT.reset(token)
        held.release()
        original['used'] -= size
