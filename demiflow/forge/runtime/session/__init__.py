"""Minimal Managed Agent Session primitive (`runtime.session`)."""
from __future__ import annotations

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


def open_session(
    options: SessionOptions,
    callbacks: SessionCallbacks | None = None,
) -> ManagedSession:
    raise NotImplementedError('Implemented by Subagent 5 in runtime.session.handle')


def run_session_once(
    options: SessionOptions,
    prompt: str,
    *,
    callbacks: SessionCallbacks | None = None,
) -> TurnResult:
    with open_session(options, callbacks=callbacks) as session:
        return session.send_turn(prompt, callbacks=callbacks)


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
