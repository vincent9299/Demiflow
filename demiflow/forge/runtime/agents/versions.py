"""Qualified Coding Agent client runtime versions (`runtime.agents.versions`).

Only runtime versions that have passed protocol qualification are admitted by default.
Deployments may override qualified versions via environment variables:

    DEMIFLOW_CODEX_VERSIONS=0.164.0,0.170.0
    DEMIFLOW_DEEPSEEK_VERSIONS=0.2.1-rc.2
"""
from __future__ import annotations

import os
import re
from typing import Any

DEFAULT_VERSIONS: dict[str, tuple[str, ...]] = {
    'codex': ('0.164.0',),
    'deepseek': ('0.2.1-rc.2',),
}

_ENV_TEMPLATE = 'DEMIFLOW_{}_VERSIONS'


def qualified_versions(name: str) -> tuple[str, ...]:
    """Return the qualified version tuple for an agent adapter (env override takes precedence)."""
    env_key = _ENV_TEMPLATE.format(name.upper().replace('-', '_'))
    override = os.environ.get(env_key, '')
    values = tuple(item.strip() for item in override.split(',') if item.strip())
    if values:
        return values
    return DEFAULT_VERSIONS.get(name, ())


def is_qualified(name: str, version: Any) -> bool:
    """Return True if exact `version` string is in the qualified set for `name`."""
    return isinstance(version, str) and bool(version) and version in qualified_versions(name)


def matches_user_agent(name: str, user_agent: Any, *, expected_version: str | None = None) -> bool:
    """Match a complete qualified version token inside a reported User-Agent string."""
    if not isinstance(user_agent, str):
        return False
    qualified = qualified_versions(name)
    if expected_version is not None:
        if not isinstance(expected_version, str) or expected_version not in qualified:
            return False
        qualified = (expected_version,)
    return any(
        re.search(r'(?<![\w.+-])' + re.escape(version) + r'(?![\w.+-])', user_agent) is not None
        for version in qualified
    )


__all__ = [
    'DEFAULT_VERSIONS',
    'is_qualified',
    'matches_user_agent',
    'qualified_versions',
]
