"""Local source-native handoff facts; persisted state remains SourceCapture/Record.

05 produces the original source identities and real parent holdings. 09 must
not borrow terminal row_id lineage or infer identities from Arrow column names.
"""
from dataclasses import dataclass
from typing import Any, Mapping, Protocol


@dataclass(frozen=True)
class SourceNativeIdentity:
    record_id: str
    source_position: Mapping
    sequence: int
    schema_ref: object | None
    material_refs: tuple = ()

    def __post_init__(self):
        from .dataflow import _sha256, _int, _opt_ref, _json_map, validate_record_material_refs
        from .terminal_prefix import _copy
        _sha256(self.record_id, 'Source native record_id')
        _int(self.sequence, 'Source native sequence', maximum=2**63-1)
        _opt_ref(self.schema_ref, 'Source native schema_ref')
        position = _copy(self.source_position)
        object.__setattr__(self, 'source_position', _json_map(position, 'Source native original position'))
        validate_record_material_refs(self.material_refs)


class SourceNativePending(Protocol):
    """Borrowed returned slice. Capture retains every row lacking a real ACK.

    Original reader cursor is exclusive after the slice, while start_sequence
    and identity_at preserve each ordinary Record's exact source lineage. Rows
    may be a full source batch or probe payload; no caller fabricates row_id.
    """
    @property
    def fragment_id(self) -> int: ...
    @property
    def row_offset(self) -> int: ...
    @property
    def start_sequence(self) -> int: ...
    @property
    def row_count(self) -> int: ...
    @property
    def rows(self) -> Any: ...
    def identity_at(self, index: int) -> SourceNativeIdentity:
        """05's original Record identity, without hydrating/copying its payload."""
        ...


class SourceProbe(Protocol):
    def next_probe(self, rows: int, size: int):
        """Advance at most the current row/byte credits, on the same reader cursor."""
        ...
    def matched_records(self, fragment, offset, projection, matches):
        """Hydrate positives with original Record identity and charged temporary owners."""
        ...
    def close(self) -> None:
        """Release only after actual scan/temporary owners exit; failures stay retryable."""
        ...
