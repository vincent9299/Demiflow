"""Minimal Managed Agent Session primitive (`runtime.session`)."""
from __future__ import annotations

from dataclasses import replace

from .contracts import (
    CleanupStatus,
    ManagedSession,
    SessionCallbacks,
    SessionMode,
    SessionOptions,
    ToolInterceptDecision,
    ToolInterceptRequest,
    TurnResult,
)
from .handle import open_session


def run_session_once(
    options: SessionOptions,
    prompt: str,
    *,
    callbacks: SessionCallbacks | None = None,
) -> TurnResult:
    with open_session(options, callbacks=callbacks) as session:
        result = session.send_turn(prompt, callbacks=callbacks)
    if result.cleanup == 'active':
        cleanup = getattr(session, 'cleanup_status', 'complete')
        return replace(result, cleanup=cleanup)
    return result


__all__ = [
    'CleanupStatus',
    'ManagedSession',
    'SessionCallbacks',
    'SessionMode',
    'SessionOptions',
    'ToolInterceptDecision',
    'ToolInterceptRequest',
    'TurnResult',
    'open_session',
    'run_session_once',
]
