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


SOURCE_ROWS_SCHEMA='demiflow.source.rows.v1'
SOURCE_ROWS_KEY=SOURCE_ROWS_SCHEMA.encode('ascii')
RESULT_ROWS_KEY=b'demiflow.result.positions.v1'
_IDENTITY_FIELDS={'record_id','sequence','source_position','schema_ref','material_refs'}


def freeze_source_rows(value, *, bounds):
    """Validate original Record identity leaves; business payload is never scanned."""
    from .bounded_values import copied
    from .local_boundary import _fields, _freeze
    from .buffer_layout import _validate_record_metadata
    from .dataflow_errors import DataflowError
    value=copied(value,bounds=bounds);_fields(value,{'schema','rows'})
    if value['schema']!=SOURCE_ROWS_SCHEMA or type(value['rows']) is not list:
        raise DataflowError('INVALID_CONTRACT','Unknown source identity leaf')
    if len(value['rows'])>bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED','Source identities exceed original row bound')
    for row in value['rows']:
        _fields(row,_IDENTITY_FIELDS)
        _validate_record_metadata(dict(row,encoded_bytes=0,block_partition=None))
    return _freeze(value)


def encode_source_rows(identities, *, bounds):
    """Encode exact source identities in original batch order, with no new row ID."""
    from .dataflow_codec import encode_artifact_reference, encode_record_material_reference
    from .bounded_values import encoded
    from .dataflow import thaw_json
    from .dataflow_errors import DataflowError
    if type(identities) not in (tuple,list) or len(identities)>bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED','Source identity list is not bounded')
    from .control_memory import owned_control_memory
    from .record_codec import admit_workspace
    # Admit the original typed graph before constructing any projected rows.
    size=owned_control_memory(identities,maximum=bounds.max_resident_bytes)
    admit_workspace(4*size+1024,bounds)
    rows=[]
    for identity in identities:
        if type(identity) is not SourceNativeIdentity:
            raise DataflowError('INVALID_CONTRACT','Source leaf needs original typed identities')
        rows.append(dict(record_id=identity.record_id,sequence=identity.sequence,
            source_position=identity.source_position,schema_ref=encode_artifact_reference(identity.schema_ref),
            material_refs=[encode_record_material_reference(ref) for ref in identity.material_refs]))
    return encoded(freeze_source_rows(dict(schema=SOURCE_ROWS_SCHEMA,rows=rows),bounds=bounds),bounds=bounds)


def decode_source_rows(raw, *, bounds):
    """Recover the same ordinary Record identity values from a source leaf."""
    from .bounded_values import decoded
    from .dataflow_codec import decode_artifact_reference, decode_record_material_reference
    from .dataflow import thaw_json
    value=freeze_source_rows(decoded(raw,bounds=bounds),bounds=bounds)
    return tuple(SourceNativeIdentity(row['record_id'],row['source_position'],row['sequence'],
        decode_artifact_reference(thaw_json(row['schema_ref'])),
        tuple(decode_record_material_reference(thaw_json(ref)) for ref in row['material_refs']))
        for row in value['rows'])


def source_rows_metadata(batch, *, bounds):
    """Read source identity metadata only; result/source identity keys are exclusive."""
    from .dataflow_errors import DataflowError
    import pyarrow as pa
    if type(batch) is not pa.RecordBatch:
        raise DataflowError('INVALID_CONTRACT','Source leaf requires the original Arrow RecordBatch')
    metadata=batch.schema.metadata or {}
    if SOURCE_ROWS_KEY in metadata and RESULT_ROWS_KEY in metadata:
        raise DataflowError('INVALID_CONTRACT','Arrow leaf cannot carry two identity authorities')
    if SOURCE_ROWS_KEY not in metadata:return None
    values=decode_source_rows(metadata[SOURCE_ROWS_KEY],bounds=bounds)
    if len(values)!=batch.num_rows:
        raise DataflowError('FENCED','Source identity count differs from its original batch')
    return values
