"""Passive output receipt value, shared by public sinks and engine contracts."""
from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class WriteResult:
    """Reported row/block counts and target metadata from a completed write.

    Unknown counts are None; known counts must be nonnegative. The output
    module validates the receipt and its JSON metadata. This value does not
    publish data or prove a commit without the original sink's confirmation.
    """
    written_rows: int | None
    failed_rows: int | None = 0
    blocks_written: int | None = 0
    target: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)
