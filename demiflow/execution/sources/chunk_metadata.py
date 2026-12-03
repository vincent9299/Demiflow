"""Source-owned closed metadata proofs; no reader, filesystem or UDF access."""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, Bounds, SourceCursor, SourceSnapshot, SourceSplit,
    CONTROL_INT_MAX, MAX_RECORD_MATERIAL_REFS, thaw_json,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity

_CONTROL_FIELDS = {
    'range': ('next',), 'items': ('index',), 'materialized': ('index',),
    'datasource': ('index',), 'iterable': ('index',),
    'file': ('file_index', 'record_index'), 'lance': ('row_offset',),
}


def source_control_integer(value, label, *, advance=0, history=False):
    """Check one platform counter 0..C before it is used or advanced.

    ``type(x) is int`` exactly (bool rejected). A malformed or out-of-range
    value is INCOMPATIBLE_HISTORY when it was restored from saved state
    (``history=True``) and INVALID_CONTRACT for a new declaration/argument.
    Advancing a legal value past C is BUDGET_EXCEEDED, checked before the
    caller moves any underlying reader, store or visible position. Opaque
    business positions never pass through here.
    """
    if type(advance) is not int or advance < 0:
        raise DataflowError('INVALID_CONTRACT', label + ' advance requires a nonnegative control integer')
    if type(value) is not int or not 0 <= value <= CONTROL_INT_MAX:
        raise DataflowError('INCOMPATIBLE_HISTORY' if history else 'INVALID_CONTRACT',
                            label + ' requires a control integer within 0..2**63-1')
    if advance > CONTROL_INT_MAX - value:
        raise DataflowError('BUDGET_EXCEEDED', label + ' exceeds the source control integer bound')
    return value + advance


def validate_source_control(snapshot, offset, sequence, *, advance=0, history=False):
    """Guard original source counters before restore, read and cursor publication.

    Version, native fragment IDs and SQL/custom keys are sealed source facts,
    not engine ordinals. They are deliberately not recursively coerced to int63.
    ``history`` classifies a restored cursor's illegal fields.
    """
    source_control_integer(sequence, 'Source next_sequence', advance=advance, history=history)
    for name in _CONTROL_FIELDS.get(snapshot.kind, ()):
        if name not in offset:
            raise DataflowError('INCOMPATIBLE_HISTORY' if history else 'INVALID_CONTRACT',
                                'Source cursor lacks its original ' + name)
        source_control_integer(offset[name], 'Source cursor ' + name, history=history)


def _maximum_ref(*, material=False):
    # Artifact keys forbid URL/traversal syntax, but Unicode/control escaping
    # is legal. U+0001 has the longest canonical JSON width (six bytes).
    return dict(digest='f' * 64, size_bytes=CONTROL_INT_MAX, store_id='s' * 128,
                key='f' * 64 if material else '\x01' * 1024,
                media_type='\x01' * 256)


def _source_templates(snapshot, split):
    if type(snapshot) is not SourceSnapshot or type(split) is not SourceSplit:
        raise DataflowError('INVALID_CONTRACT', 'Source metadata requires sealed source/split values')
    if (split.source_id != snapshot.source_id
            or split.split_id != identity([snapshot.source_id, thaw_json(split.locator)])):
        raise DataflowError('INVALID_CONTRACT', 'Source metadata split identity differs from its snapshot')
    kind = snapshot.kind
    if kind not in _CONTROL_FIELDS:
        return None
    # A Lance snapshot currently does not distinguish a plain scan from the
    # original key reader's native row_id. Its width cannot be guessed from a
    # fragment/version. Keep the ordinary path until that owner seals a proof.
    if kind == 'lance':
        return None
    fields = _CONTROL_FIELDS[kind]
    if set(split.start_cursor) != set(fields):
        return None
    validate_source_control(snapshot, split.start_cursor, 0)
    if kind in ('range', 'items', 'materialized'):
        count = snapshot.immutable_identity.get('count', snapshot.immutable_identity.get('row_count'))
        if type(count) is not int or not 0 <= count <= CONTROL_INT_MAX:
            return None
        for name in ('start', 'end'):
            if type(split.locator.get(name)) is not int or not 0 <= split.locator[name] <= count:
                return None
        if split.locator['start'] > split.locator['end']:
            return None
    ref = _maximum_ref()
    position = {field: CONTROL_INT_MAX for field in fields}
    cursor = dict(split_id=split.split_id, offset=position, next_sequence=CONTROL_INT_MAX,
                  end_of_input=False, lease_ref=ref, pending_refs=[ref])
    # Match record_codec._record_metadata, including every possible original
    # typed-row sidecar. Downstream task/partition annotations belong to 09.
    metadata = dict(v=3, sp=position, eb=CONTROL_INT_MAX, p=None, r=ref, s=ref)
    if kind == 'materialized':
        metadata['v'] = 4
        metadata['mr'] = [_maximum_ref(material=True) for _ in range(MAX_RECORD_MATERIAL_REFS)]
    return cursor, metadata


def source_chunk_metadata_bounds(snapshot: SourceSnapshot, split: SourceSplit,
                                 *, bounds: Bounds) -> tuple[int, int] | None:
    """Return cursor and original Record metadata JSON maxima, or no proof.

    Only registered reader grammars are considered. This query never opens a
    source or inspects sample rows. Its results include complete source cursor
    fields, one pending ref, and legal schema/payload/material references.
    """
    templates = _source_templates(snapshot, split)
    if templates is None:
        return None
    from demiflow.execution.contracts.record_codec import _json_shape
    ceiling = min(bounds.max_control_bytes, bounds.max_state_bytes)
    try:
        sizes = tuple(_json_shape(value, ceiling)[0] for value in templates)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    return sizes


def source_control_memory_bound(snapshot: SourceSnapshot, split: SourceSplit,
                                *, bounds: Bounds) -> int | None:
    """Return this source owner's closed cursor resident bound, without I/O.

    Driver control admission consumes the same grammar as source checkpoint
    admission. It must not derive a resident allowance from average JSON size,
    inspect business rows, or reinterpret a source kind itself. The bound
    counts every leaf independently, including maximum legal reference fields.
    """
    templates = _source_templates(snapshot, split)
    if templates is None:
        return None
    from demiflow.execution.contracts.record_codec import metadata_structure_bound, _json_shape
    try:
        _json_shape(templates[0], min(bounds.max_control_bytes, bounds.max_state_bytes))
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            return None
        raise
    size = metadata_structure_bound(templates[0])
    return size if size <= bounds.max_resident_bytes else None


def validate_source_chunk_metadata(snapshot, split, cursor, record, *, bounds):
    """Verify an actual source value against the same closed proof before framing.

    A caller must still own the original source cursor/materials. This function
    cannot grant chunk eligibility or authorize read/replay of a native source.
    """
    proof = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source metadata has no closed chunk proof')
    if type(cursor) is not SourceCursor or cursor.split_id != split.split_id or len(cursor.pending_refs) > 1:
        raise DataflowError('INVALID_CONTRACT', 'Chunk cursor differs from its original source boundary')
    validate_source_control(snapshot, cursor.offset, cursor.next_sequence)
    for ref in (*cursor.pending_refs, *((cursor.lease_ref,) if cursor.lease_ref else ())):
        source_control_integer(ref.size_bytes, 'Source reference size')
    if set(cursor.offset) != set(_CONTROL_FIELDS[snapshot.kind]):
        raise DataflowError('INVALID_CONTRACT', 'Chunk cursor has undeclared source metadata')
    from demiflow.execution.contracts.record_codec import _json_shape, _record_metadata
    cursor_doc = dict(split_id=cursor.split_id, offset=thaw_json(cursor.offset),
        next_sequence=cursor.next_sequence, end_of_input=cursor.end_of_input,
        lease_ref=None if cursor.lease_ref is None else asdict(cursor.lease_ref),
        pending_refs=[asdict(ref) for ref in cursor.pending_refs])
    if _json_shape(cursor_doc, bounds.max_control_bytes)[0] > proof[0]:
        raise DataflowError('BUDGET_EXCEEDED', 'Source cursor exceeds its sealed metadata proof')
    if record is not None:
        if set(record.source_position) != set(_CONTROL_FIELDS[snapshot.kind]):
            raise DataflowError('INVALID_CONTRACT', 'Source Record has undeclared position metadata')
        validate_source_control(snapshot, record.source_position, record.sequence)
        for ref in (*record.material_refs, record.schema_ref, record.payload_ref):
            if ref is not None:
                source_control_integer(ref.size_bytes, 'Source reference size')
        if _json_shape(_record_metadata(record), bounds.max_control_bytes)[0] > proof[1]:
            raise DataflowError('BUDGET_EXCEEDED', 'Source Record exceeds its sealed metadata proof')
