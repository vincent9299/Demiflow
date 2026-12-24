"""Source-owned closed metadata proofs; no reader, filesystem or UDF access."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict
from functools import wraps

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

_compilation_sources = ContextVar('demiflow_compilation_sources', default=None)
_MAX_CACHED_SPLITS = 1024


@contextmanager
def compilation_source_proofs():
    """Scope source format sizes to a single pure physical compilation."""
    cache = {}
    token = _compilation_sources.set(cache)
    try:
        yield
    finally:
        cache.clear()
        _compilation_sources.reset(token)


def _reuse_source_bound(query):
    """Retain four lazy scalar proofs per sealed split, never templates or rows."""
    field = query.__name__

    @wraps(query)
    def bound(snapshot, split, *, bounds):
        cache = _compilation_sources.get()
        if (cache is None or type(snapshot) is not SourceSnapshot
                or type(split) is not SourceSplit or type(bounds) is not Bounds):
            return query(snapshot, split, bounds=bounds)
        # The locator digest alone does not bind the cursor, snapshot or budgets.
        # Keep one slot per split. Excess splits use the same uncached proof.
        entry = cache.get(split.split_id)
        if entry is None or entry[0] is not snapshot or entry[1] is not split or entry[2] is not bounds:
            if entry is None and len(cache) >= _MAX_CACHED_SPLITS:
                return query(snapshot, split, bounds=bounds)
            entry = (snapshot, split, bounds, {})
            cache[split.split_id] = entry
        facts = entry[3]
        if field not in facts:  # None is a proved absence, exceptions are never cached.
            facts[field] = query(snapshot, split, bounds=bounds)
        return facts[field]
    return bound


def source_inline_payload_bound(snapshot, *, bounds):
    """Bound a row of the original fixed range grammar without opening a reader.

    RangeReader emits exactly ``{'id': i}`` for ``0 <= i < count``. The largest
    nonnegative ID has the widest original tagged encoding. This bounds only
    that payload, not Record metadata, retained parents, codec workspace or a
    complete input. Unknown grammars and rows exceeding the original limit
    have no proof. An empty range uses the same conservative zero-ID bound.
    """
    if type(snapshot) is not SourceSnapshot or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Source payload proof requires original snapshot and Bounds')
    facts = snapshot.immutable_identity
    if (snapshot.kind != 'range' or snapshot.replay != 'seek' or not snapshot.finite
            or set(facts) != {'kind', 'count', 'independent_completion'}
            or facts['kind'] != 'RangeSource' or facts['independent_completion'] is not True):
        return None
    count = source_control_integer(facts['count'], 'Sealed range count')
    from demiflow.execution.contracts.record_codec import _typed_shape
    try:
        return _typed_shape({'id': max(0, count - 1)}, bounds.max_row_bytes,
                            need='encoded')[0]
    except DataflowError as error:
        if error.code != 'BUDGET_EXCEEDED':
            raise
        return None


def source_scalar_file_layout(snapshot, split, *, bounds):
    """Prove file formats whose bounded rows have no shared native parent.

    FileReader's JSON and text decoders yield ordinary mappings, checked by
    the original Record byte/shape limits. The source cursor and provenance
    still require their full closed grammar. This query never opens a file.
    Images, binary buffers and unknown/custom readers are not scalar proofs.
    """
    if type(snapshot) is not SourceSnapshot or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Scalar source proof requires original snapshot and Bounds')
    if (snapshot.kind != 'file' or not snapshot.finite or snapshot.replay != 'seek'
            or snapshot.immutable_identity.get('kind') != 'FileSource'
            or snapshot.immutable_identity.get('format') not in ('json', 'jsonl', 'text')):
        return False
    return source_chunk_metadata_bounds(snapshot, split, bounds=bounds) is not None


def source_native_layout_bound(snapshot, split, *, bounds):
    """Describe the existing bounded native source layout without reading data.

    This is the maximum for one complete source-owned layout and its entire
    original parent, even when a retained Record selects only one row. It also
    covers that layout's construction workspace. Record metadata, decoder
    state, reliable framing and capture/restore coexistence are separate
    owners' obligations; this fact alone never authorizes a chunk candidate.
    Unknown source grammars return no proof, including old Lance snapshots.
    """
    if type(snapshot) is not SourceSnapshot or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Native source proof requires original snapshot and Bounds')
    if not snapshot.finite or snapshot.replay != 'seek':
        return None
    facts = snapshot.immutable_identity
    if snapshot.kind == 'file':
        if facts.get('kind') == 'FileSource' and facts.get('format') in ('binary_files', 'images'):
            if source_chunk_metadata_bounds(snapshot, split, bounds=bounds) is None:
                return None
            # The original reader already seals the complete native parent
            # and layout. Capture/codec coexistence remains in 09's row proof;
            # querying this fact does not read or decode the source again.
            from .native_output import source_checkpoint_output_bound
            return source_checkpoint_output_bound(snapshot, (split,), bounds=bounds)
        if facts.get('kind') != 'FileSource' or facts.get('format') not in ('csv', 'parquet'):
            return None
    elif snapshot.kind == 'lance':
        # Key-only sources currently use key_rows, not native_source_rows.
        if facts.get('position_schema') != 'lance-scan-v1':
            return None
    else:
        return None
    if source_chunk_metadata_bounds(snapshot, split, bounds=bounds) is None:
        return None
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.execution.contracts.record_codec import json_metadata_memory_bound
    encoded = min(1024 * 1024, bounds.max_control_bytes)
    # native_source_rows bounds the complete base+rows layout before creating
    # it and admits three structural copies. BufferBlock's retained charge is
    # also covered. Native decoder buffers remain outside this metadata fact.
    metadata = max(3 * encoded, 3 * json_metadata_memory_bound(encoded))
    return FrozenRowLayoutBound(encoded, metadata, bounds.max_batch_bytes)


def source_control_integer(value, label, *, advance=0, history=False):
    """Check one platform counter 0..C before it is used or advanced.

    ``type(x) is int`` exactly (bool rejected). A restored value (``history``)
    that is malformed or outside 0..C is INCOMPATIBLE_HISTORY. A new
    declaration of the wrong shape is INVALID_CONTRACT, and one beyond C is
    BUDGET_EXCEEDED. Advancing a legal value past C is BUDGET_EXCEEDED, checked before the
    caller moves any underlying reader, store or visible position. Opaque
    business positions never pass through here.
    """
    if type(advance) is not int or advance < 0:
        raise DataflowError('INVALID_CONTRACT', label + ' advance requires a nonnegative control integer')
    if type(value) is not int or value < 0:
        raise DataflowError('INCOMPATIBLE_HISTORY' if history else 'INVALID_CONTRACT',
                            label + ' requires a nonnegative control integer')
    if value > CONTROL_INT_MAX:
        # A saved value beyond C is incompatible history; a new declaration
        # beyond C is over budget before any staging or manifest write.
        raise DataflowError('INCOMPATIBLE_HISTORY' if history else 'BUDGET_EXCEEDED',
                            label + ' exceeds the source control integer bound')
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
    if kind == 'lance':
        return _lance_templates(snapshot, split)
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


def _lance_templates(snapshot, split):
    """The sealed concrete reader grammar, with exact native identifiers."""
    grammar = snapshot.immutable_identity.get('position_schema')
    if grammar not in ('lance-scan-v1', 'lance-key-u64-v1'):
        return None
    version = snapshot.immutable_identity.get('version')
    fields = {'version', 'fragment_id', 'row_offset'}
    if (set(split.start_cursor) != fields or type(version) is not int or version < 0
            or split.start_cursor['version'] != version):
        return None
    fragments = split.locator.get('fragment_ids')
    if split.locator.get('global_query') is True:
        fragments = (0,)
    if type(fragments) not in (tuple, list) or any(type(x) is not int or x < 0 for x in fragments):
        return None
    if not fragments:
        fragments = (0,)
    if split.start_cursor['fragment_id'] not in fragments:
        return None
    source_control_integer(split.start_cursor['row_offset'], 'Lance row_offset')
    # Maximum actual encoded identifier length, never an int63 cast of an
    # opaque version or physical fragment identifier.
    fragment = max(fragments, key=lambda value: len(str(value)))
    position = dict(version=version, fragment_id=fragment, row_offset=CONTROL_INT_MAX)
    ref = _maximum_ref()
    cursor = dict(split_id=split.split_id, offset={**position, 'arrow_batch': ref},
                  next_sequence=CONTROL_INT_MAX, end_of_input=False, lease_ref=ref, pending_refs=[ref])
    if grammar == 'lance-key-u64-v1':
        position['row_id'] = 2**64 - 1
    metadata = dict(v=3, sp=position, eb=CONTROL_INT_MAX, p=None, r=ref, s=ref)
    return cursor, metadata


def _validate_position_shape(snapshot, split, position, *, cursor):
    if snapshot.kind != 'lance':
        if set(position) != set(_CONTROL_FIELDS[snapshot.kind]):
            raise DataflowError('INVALID_CONTRACT', 'Source has undeclared position metadata')
        return
    fields = {'version', 'fragment_id', 'row_offset'}
    grammar = snapshot.immutable_identity.get('position_schema')
    if cursor:
        allowed = (fields, fields | {'arrow_batch'})
    else:
        if grammar == 'lance-key-u64-v1':
            fields.add('row_id')
        allowed = (fields,)
    fragments = split.locator.get('fragment_ids') or (0,)
    if (set(position) not in allowed or type(position.get('version')) is not int
            or type(position.get('fragment_id')) is not int
            or position.get('version') != snapshot.immutable_identity['version']
            or position.get('fragment_id') not in fragments):
        raise DataflowError('INVALID_CONTRACT', 'Lance position differs from its sealed grammar/range')
    if not cursor and grammar == 'lance-key-u64-v1':
        row_id = position['row_id']
        if type(row_id) is not int or not 0 <= row_id < 2**64:
            raise DataflowError('INVALID_CONTRACT', 'Lance row_id differs from its native uint64 proof')
    if cursor and 'arrow_batch' in position:
        try:
            ref = ArtifactRef(**position['arrow_batch'])
        except (TypeError, ValueError) as error:
            raise DataflowError('INVALID_CONTRACT', 'Lance cursor has an invalid Arrow batch reference') from error
        source_control_integer(ref.size_bytes, 'Lance batch reference size')


@_reuse_source_bound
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


@_reuse_source_bound
def source_control_node_bound(snapshot: SourceSnapshot, split: SourceSplit,
                              *, bounds: Bounds) -> int | None:
    """Count the complete cursor grammar's JSON values, independently of text.

    Uses the same maximal cursor as the byte/resident proofs. A long key or
    media string occupies one value node; its bytes are still charged by the
    original byte proof. No source is opened and unknown grammar stays unknown.
    """
    if source_chunk_metadata_bounds(snapshot, split, bounds=bounds) is None:
        return None
    cursor, _ = _source_templates(snapshot, split)
    def count(value):
        if type(value) is dict:
            return 1 + sum(count(child) for child in value.values())
        if type(value) in (tuple, list):
            return 1 + sum(count(child) for child in value)
        return 1
    return count(cursor)


@_reuse_source_bound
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


@_reuse_source_bound
def source_record_memory_bound(snapshot: SourceSnapshot, split: SourceSplit,
                               *, bounds: Bounds) -> int | None:
    """Closed original Record metadata residency, independent of wire escaping.

    Uses all maximal source-owned fields from the same registered grammar as
    the byte proof. Long strings retain their full character cost without
    pretending each encoded byte is a distinct JSON container. No row is read.
    """
    if source_chunk_metadata_bounds(snapshot, split, bounds=bounds) is None:
        return None
    from demiflow.execution.contracts.record_codec import metadata_structure_bound
    def widest(value):
        if type(value) is dict:
            return {key: widest(child) for key, child in value.items()}
        if type(value) in (tuple, list):
            return [widest(child) for child in value]
        if type(value) is str:
            return '\U0010ffff' * len(value)
        return value
    return metadata_structure_bound(widest(_source_templates(snapshot, split)[1]))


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
    _validate_position_shape(snapshot, split, cursor.offset, cursor=True)
    from demiflow.execution.contracts.record_codec import _json_shape, _record_metadata
    cursor_doc = dict(split_id=cursor.split_id, offset=thaw_json(cursor.offset),
        next_sequence=cursor.next_sequence, end_of_input=cursor.end_of_input,
        lease_ref=None if cursor.lease_ref is None else asdict(cursor.lease_ref),
        pending_refs=[asdict(ref) for ref in cursor.pending_refs])
    if _json_shape(cursor_doc, bounds.max_control_bytes)[0] > proof[0]:
        raise DataflowError('BUDGET_EXCEEDED', 'Source cursor exceeds its sealed metadata proof')
    if record is not None:
        _validate_position_shape(snapshot, split, record.source_position, cursor=False)
        validate_source_control(snapshot, record.source_position, record.sequence)
        for ref in (*record.material_refs, record.schema_ref, record.payload_ref):
            if ref is not None:
                source_control_integer(ref.size_bytes, 'Source reference size')
        if _json_shape(_record_metadata(record), bounds.max_control_bytes)[0] > proof[1]:
            raise DataflowError('BUDGET_EXCEEDED', 'Source Record exceeds its sealed metadata proof')


def validate_source_chunk_record(snapshot, split, chunk, record, *, bounds, previous=None):
    """Authenticate one decoded source member against its original closed range.

    The returned coordinate is only for checking the next decoded member. It
    neither advances a source nor authorizes a restored chunk or a live peer.
    Opaque native identifiers retain their sealed source ordering and width.
    """
    validate_source_chunk_metadata(snapshot, split, chunk.start_cursor, None, bounds=bounds)
    validate_source_chunk_metadata(snapshot, split, chunk.end_cursor, record, bounds=bounds)
    if (not chunk.start_cursor.next_sequence <= record.sequence < chunk.end_cursor.next_sequence
            or record.record_id != identity([snapshot.source_id, split.split_id,
                                              thaw_json(record.source_position)])):
        raise DataflowError('CORRUPT_ARTIFACT', 'Source member differs from its original range or identity')

    def coordinate(position):
        if snapshot.kind == 'lance':
            fragments = split.locator.get('fragment_ids') or (0,)
            return (tuple(fragments).index(position['fragment_id']), position['row_offset'])
        return tuple(position[name] for name in _CONTROL_FIELDS[snapshot.kind])

    start, end, actual = (coordinate(value) for value in
        (chunk.start_cursor.offset, chunk.end_cursor.offset, record.source_position))
    if (not start <= actual < end or previous is not None and not previous < actual
            or len(actual) == 1 and (actual[0] != start[0] + record.sequence - chunk.start_cursor.next_sequence
                                    or end[0] - start[0] != chunk.row_count)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Source position is outside its original ordered range')
    return actual
