"""Bind a managed turn identity, time budget, and provider to its fixed model channel."""
from __future__ import annotations

import json
import math
from pathlib import Path
import re

from .model_channel import ModelChannel, capabilities

_ID_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z')


def _identifier(value: str) -> str:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise ValueError('Invalid turn identifier')
    return value


def _default_turn_deadline(turn, limits) -> float:
    seconds = getattr(limits, 'turn_seconds', 0) if limits is not None else 0
    if not seconds or seconds <= 0:
        return math.inf
    return float(turn['created']) + float(seconds)


def _quota(home: str | Path, turn: dict) -> tuple[Path, str]:
    raw_options = turn.get('forge_options') or '{}'
    options = json.loads(raw_options) if isinstance(raw_options, str) else raw_options
    owner = _identifier(options.get('quota_turn', turn['id']))
    return Path(home).parent.parent / (owner + '.model-budget.json'), owner


class ModelBroker(ModelChannel):
    """Client-agnostic fixed model channel broker owned by `forge.runtime.sandbox`."""

    def __init__(
        self,
        deployment,
        turn,
        session,
        home,
        *,
        rpc_launch=None,
        turn_deadline_fn=None,
        defer_handshake: bool = False,
        request_seconds: float = 180,
        deadline: float | None = None,
    ):
        provider = session['provider'] if isinstance(session, dict) else str(session)
        providers = deployment.providers if hasattr(deployment, 'providers') else deployment
        config = providers[provider] if isinstance(providers, dict) and provider in providers else providers
        limits = getattr(deployment, 'limits', None)
        self._limits = limits
        self._turn_deadline_fn = turn_deadline_fn or _default_turn_deadline
        expires = self._turn_deadline_fn(turn, limits) if turn is not None else math.inf
        maximum = getattr(limits, 'output_bytes', 16 * 1024**2) if limits is not None else 16 * 1024**2
        stderr_bytes = getattr(limits, 'stderr_bytes', 1024**2) if limits is not None else 1024**2
        super().__init__(
            provider,
            config,
            home,
            deadline=min(expires, deadline) if deadline is not None else expires,
            maximum=maximum,
            stderr_bytes=stderr_bytes,
            quota=_quota(home, turn) if turn is not None else None,
            rpc_launch=rpc_launch,
            defer_handshake=defer_handshake,
            request_seconds=request_seconds,
        )

    def begin_turn(self, turn, limits=None):
        eff_limits = self._limits if limits is None else limits
        self.bind_turn(self._turn_deadline_fn(turn, eff_limits), _quota(self.home, turn))


def start_model_broker(
    deployment,
    turn,
    session,
    home,
    *,
    rpc_launch=None,
    turn_deadline_fn=None,
    defer_handshake: bool = False,
    request_seconds: float = 180,
    deadline: float | None = None,
) -> ModelBroker:
    return ModelBroker(
        deployment,
        turn,
        session,
        home,
        rpc_launch=rpc_launch,
        turn_deadline_fn=turn_deadline_fn,
        defer_handshake=defer_handshake,
        request_seconds=request_seconds,
        deadline=deadline,
    )


__all__ = ['ModelBroker', 'capabilities', 'start_model_broker']
