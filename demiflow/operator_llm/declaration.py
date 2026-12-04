"""Passive prompt configuration carried by the ordinary callable factory."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, TYPE_CHECKING

from .model import PromptPack

if TYPE_CHECKING:
    from demiflow.data.native_options import NativeOptions


@dataclass(frozen=True)
class PromptCallSpec:
    """Describe one prompt call without creating an execution node or client.

    ``prompt_name`` selects a definition in ``config``; ``inputs`` maps prompt
    arguments to input columns. ``output`` or ``outputs`` describes the original
    result projection. ``options`` and ``max_requests`` retain the model's HTTP
    and cumulative request declarations; ``native_options`` carries its resource
    declaration. The engine binds ``node_id`` from the sealed occurrence.
    Concurrency and lifecycle belong to the enclosing ordinary map declaration.
    """
    prompt_name: str
    config: PromptPack
    inputs: Mapping[str, str]
    output: str | None = None
    outputs: Mapping[str, str] | None = None
    native_options: NativeOptions | None = None
    options: Mapping[str, Any] | None = None
    max_requests: int | None = None
    node_id: str | None = None
