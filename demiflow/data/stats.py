"""Backend-neutral execution metadata."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Tuple


@dataclass(frozen=True)
class StageStats:
    name: str
    rows_input: Optional[int] = None
    rows_output: Optional[int] = None
    elapsed_seconds: Optional[float] = None


@dataclass(frozen=True)
class ExecutionMetadata:
    source_name: str
    stages: Tuple[StageStats, ...] = ()
    rows_read: Optional[int] = None
    rows_output: Optional[int] = None
    bytes_read: Optional[int] = None
    blocks_output: Optional[int] = None
    diagnostics: Mapping[str, Any] = field(default_factory=dict)
    run_ref: Any = None


def observe_execution_metadata(observe, projection: Mapping[str, Any] | None) -> None:
    """Deliver the original engine facts through the existing SDK observer.

    The journal provides a passive projection. Constructing the SDK value and
    invoking the user's observer belong to this API boundary; callback errors
    remain visible to the original caller's cleanup and error handling.
    """
    if observe is not None and projection is not None:
        observe(ExecutionMetadata(**projection))
