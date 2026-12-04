"""Immutable source chunk captures, saved by the original bounded Worker slot."""
from dataclasses import dataclass, replace
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ArtifactRef, WorkChunk, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError


@dataclass(frozen=True)
class _ChunkValue:
    ordinal: int
    start: object
    end: object
    rows: int
    size: int
    records: tuple
    roots: tuple
    sealed: ArtifactRef | None


@dataclass(frozen=True)
class _ChunkCapture:
    policy: object
    split_ordinal: int
    building: _ChunkValue | None
    ready: tuple


def _frozen(value):
    if type(value) in (list, tuple):
        return tuple(_frozen(item) for item in value)
    if isinstance(value, dict):
        return MappingProxyType({key: _frozen(item) for key, item in value.items()})
    return value


def capture_chunk_source(reader, *, bounds):
    """Freeze original owners only; no reader I/O or active-tail flush."""
    from .source_readers import _ordinary_source_capture, _register_source_capture
    from .chunk_reader import _cursor
    from demiflow.execution.contracts.record_codec import metadata_bytes, retained_records_bytes
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    base = _ordinary_source_capture(reader.reader, bounds=bounds)
    if base.pending_records:
        raise DataflowError('CAPACITY_PENDING', 'Chunk source has an unadmitted pending original record')
    blocks = reader._blocks
    if blocks is not None and blocks.has_open_tail:
        raise DataflowError('CAPACITY_PENDING', 'Source scratch awaits its original natural seal boundary')
    building = None
    if reader._rows:
        roots, sealed = (), None
        if blocks is not None:
            if len(blocks.blocks) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Source capture cannot change its original block')
            _, forest = next(iter(blocks.blocks.values()))
            # 14 K13-4: the forest's own bounded frozen projection; no I/O.
            roots = forest.snapshot_state()
            sealed = roots['sealed']
        building = _ChunkValue(reader.next_chunk_ordinal, reader._start, _cursor(reader.reader),
            reader._rows, reader._bytes, tuple(reader._records), roots, sealed)
    ready = tuple((value[0], reader._ready_records.get(ordinal, ()))
                  for ordinal, value in sorted(reader._ready.items()))
    records = (() if building is None else building.records) + tuple(
        record for _, owned in ready for record in owned)
    # All positions belong to the original W; no per-history accumulator.
    if len(ready) + int(building is not None) > reader.policy.max_pending_chunks:
        raise DataflowError('BUDGET_EXCEEDED', 'Source capture exceeds its sealed chunk window')
    descriptions = tuple(_project_payload(chunk, 'WorkChunk', bounds=bounds) for chunk, _ in ready)
    metadata = metadata_bytes((descriptions, () if building is None else
        (building.ordinal, building.start, building.end, building.rows, building.size,
         building.roots, building.sealed)))
    retained = base.retained_bytes + metadata + retained_records_bytes(records, bounds)
    if retained > base.resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source chunk capture exceeds its original retained grant')
    state = _ChunkCapture(reader.policy, reader.split_ordinal, building, ready)
    return _register_source_capture(replace(base, retained_bytes=retained, chunk_state=state,
        _metadata_bytes=base._metadata_bytes + metadata), reader, bounds)


def _capture_forest(store, bounds, capture):
    from demiflow.execution.storage.segments import SegmentForest
    from demiflow.execution.contracts.record_codec import metadata_bytes
    # The forest's retained metadata is taken from its own frozen projection,
    # refreshed after every change, never from its internal fields.
    held = [0]
    def frame_call(function, *args, **kwargs):
        return function(*args, resident_bytes=capture.resident_bytes,
            retained=capture.unaccounted_bytes + held[0], **kwargs)
    forest = SegmentForest(store, bounds, frame_call=frame_call)
    def refresh():
        # Metering only: 14 metadata_facts, no state copy (R2 ruling).
        held[0] = forest.metadata_facts(bounds=bounds)['metadata_bytes']
    return forest, refresh, held


def _persist_records(records, *, rows, logical_bytes, store, bounds, capture, maximum_material_bytes):
    from demiflow.execution.storage.segments import RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
    from demiflow.execution.contracts.record_codec import frame_parts, metadata_bytes
    forest, refresh, held = _capture_forest(store, bounds, capture)
    count = logical = 0
    for record in records:
        count += 1
        logical += record.encoded_bytes
        if count > rows or logical > logical_bytes:
            raise DataflowError('CORRUPT_ARTIFACT', 'Captured source records exceed their original declaration')
        size, parts = frame_parts(record, bounds, resident_bytes=capture.resident_bytes,
                                 retained=capture.unaccounted_bytes + held[0])
        try:
            if forest.bytes + size > maximum_material_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Source material exceeds its original capture budget')
            ref = store.put(parts, max_bytes=size,
                            media_type=MATERIAL_RECORDS_MEDIA if record.material_refs else RECORDS_MEDIA)
        finally:
            parts.close()
        forest.append(ref, rows=1)
        refresh()
    if (count, logical) != (rows, logical_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Captured source records omit original rows or logical bytes')
    return forest.seal(), forest.rows, forest.bytes


def persist_chunk_source(capture, *, store, bounds, maximum_material_bytes=None):
    """Project every captured live body to actual reliable material, atomically returned."""
    state = capture.chunk_state
    if type(state) is not _ChunkCapture:
        raise DataflowError('INVALID_CONTRACT', 'Source persistence requires an exact fixed chunk capture')
    if state.policy.handoff_mode == 'memory_incremental':
        if (type(maximum_material_bytes) is not int
                or not 0 < maximum_material_bytes <= bounds.max_spill_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Memory source persistence requires its original candidate budget')
    elif maximum_material_bytes is None:
        maximum_material_bytes = state.policy.max_input_bytes
    elif (type(maximum_material_bytes) is not int
            or not 0 < maximum_material_bytes <= bounds.max_spill_bytes):
        raise DataflowError('INVALID_CONTRACT', 'Source material ceiling must fit its original bounds')
    from demiflow.execution.contracts.chunk_work import validate_chunk_representation
    def saved(value):
        if value.rows > state.policy.max_rows or value.size > state.policy.max_input_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Captured source exceeds its original live chunk proof')
        if value.records:
            ref, rows, size = _persist_records(value.records, rows=value.rows, logical_bytes=value.size,
                store=store, bounds=bounds,
                capture=capture, maximum_material_bytes=maximum_material_bytes)
        else:
            forest, refresh, _ = _capture_forest(store, bounds, capture)
            # 14 K13-4: 14 validates the frozen roots/counts/seal and restores
            # them into this new empty forest under the same store and bounds.
            forest.restore_state(value.roots)
            refresh()
            if forest.rows != value.rows:
                raise DataflowError('CORRUPT_ARTIFACT', 'Captured source forest differs from its row count')
            ref, rows, size = forest.seal(), value.rows, value.size
        if rows != value.rows:
            raise DataflowError('CORRUPT_ARTIFACT', 'Reliable source material changed its captured row count')
        chunk = WorkChunk('demiflow.work_chunk.v1', state.policy.domain_id, state.split_ordinal,
            value.ordinal, ref, value.start, value.end, rows, size, value.end.end_of_input)
        validate_chunk_representation(chunk, policy=state.policy, bounds=bounds)
        return chunk
    building = None if state.building is None else saved(state.building)
    ready = []
    for chunk, records in state.ready:
        if type(chunk.input_ref) is ArtifactRef:
            validate_chunk_representation(chunk, policy=state.policy, bounds=bounds)
            ready.append(chunk)
        else:
            ready.append(saved(_ChunkValue(chunk.chunk_ordinal, chunk.start_cursor, chunk.end_cursor,
                chunk.row_count, chunk.encoded_bytes, records, (), None)))
    return capture.cursor, building, tuple(ready)


def _checked_source_records(chunk, *, policy, snapshot, split, store, bounds,
                            resident_bytes, retained):
    """One shared bounded decoder; callers either retain or discard each member."""
    from demiflow.execution.storage.segments import block_chunks
    from demiflow.execution.storage.streams import frame_stream
    from demiflow.execution.contracts.record_codec import (
        decode_frame, decode_document, line_limit, admit_workspace,
    )
    from .chunk_metadata import validate_source_chunk_record, validate_source_chunk_metadata
    from demiflow.execution.contracts.chunk_work import validate_chunk_representation
    validate_chunk_representation(chunk, policy=policy, bounds=bounds)
    if (type(chunk.input_ref) is not ArtifactRef or split.source_id != snapshot.source_id
            or split.split_id != chunk.start_cursor.split_id
            or chunk.split_ordinal >= len(policy.source_split_ids)
            or policy.source_split_ids[chunk.split_ordinal] != split.split_id):
        raise DataflowError('FENCED', 'Reliable source material lacks its original source and split')
    if (type(resident_bytes) is not int or not 0 < resident_bytes <= bounds.max_resident_bytes
            or type(retained()) is not int or retained() < 0):
        raise DataflowError('INVALID_CONTRACT', 'Source material verification requires its original resident grant')
    admit_workspace(0, bounds, resident_bytes=resident_bytes, retained=retained())
    validate_source_chunk_metadata(snapshot, split, chunk.start_cursor, None, bounds=bounds)
    validate_source_chunk_metadata(snapshot, split, chunk.end_cursor, None, bounds=bounds)
    count, encoded_bytes, index_bytes, logical_bytes, previous = 0, 0, 0, 0, None
    def frame_call(function, *args, **kwargs):
        return function(*args, resident_bytes=resident_bytes, retained=retained() + index_bytes, **kwargs)
    def index_changed(size):
        nonlocal index_bytes
        admit_workspace(size + retained(), bounds, resident_bytes=resident_bytes)
        index_bytes = size
    stream = frame_stream(block_chunks(store, chunk.input_ref, bounds, frame_call=frame_call,
        on_retained=index_changed), bounds, resident_bytes=resident_bytes,
        check_workspace=lambda size: admit_workspace(size + retained() + index_bytes, bounds,
                                                       resident_bytes=resident_bytes))
    try:
        while True:
            raw = stream.readline(line_limit(bounds))
            if not raw:
                break
            encoded_bytes += len(raw)
            if encoded_bytes > chunk.encoded_bytes or count >= chunk.row_count:
                raise DataflowError('CORRUPT_ARTIFACT', 'Source frames exceed their original material counts')
            held = retained() + stream.buffered_bytes + index_bytes
            encoded, metadata = decode_frame(raw, bounds, resident_bytes=resident_bytes, retained=held)
            record = decode_document(encoded, record_id=metadata['record_id'], sequence=metadata['sequence'],
                                     bounds=bounds, resident_bytes=resident_bytes, retained=held + len(raw))
            if record.sequence != chunk.start_cursor.next_sequence + count:
                raise DataflowError('CORRUPT_ARTIFACT', 'Restored source material changed original members')
            previous = validate_source_chunk_record(snapshot, split, chunk, record,
                                                     bounds=bounds, previous=previous)
            logical_bytes += record.encoded_bytes
            if logical_bytes > policy.max_input_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Restored source logical bytes exceed its original chunk')
            count += 1
            del raw, encoded, metadata
            yield record
            del record
    finally:
        stream.close()
    if (count, encoded_bytes) != (chunk.row_count, chunk.encoded_bytes):
        raise DataflowError('CORRUPT_ARTIFACT', 'Restored source material is incomplete')


def restore_chunk_records(chunk, *, store, bounds, resident_bytes, retained_bytes,
                          policy, snapshot, split):
    """Restore a bounded building tail only after complete member validation."""
    from demiflow.execution.contracts.record_codec import retained_records_bytes, admit_workspace
    records, held = [], retained_bytes
    stream = _checked_source_records(chunk, policy=policy, snapshot=snapshot, split=split,
        store=store, bounds=bounds, resident_bytes=resident_bytes, retained=lambda: held)
    try:
        for record in stream:
            held = retained_bytes + retained_records_bytes((*records, record), bounds)
            admit_workspace(held, bounds, resident_bytes=resident_bytes)
            records.append(record)
            del record
    finally:
        stream.close()
    return tuple(records)


def verify_chunk_source_material(chunk, *, policy, snapshot, split, store, bounds,
                                 resident_bytes, retained_bytes=0):
    """Verify actual source material without keeping a second live source window."""
    stream = _checked_source_records(chunk, policy=policy, snapshot=snapshot, split=split,
        store=store, bounds=bounds, resident_bytes=resident_bytes, retained=lambda: retained_bytes)
    try:
        for record in stream:
            del record
    finally:
        stream.close()


def captured_chunk_progress(capture):
    """Read original frozen source ranges without creating a building root.

    The building range has no WorkChunk until persist_chunk_source finishes its
    real forest. Ready values retain their original typed identities.
    """
    from demiflow.execution.contracts.chunk_boundary import source_range_identity
    from demiflow.execution.contracts.checkpoint import cursor_json
    state = capture.chunk_state
    if state is None:
        return (), ()
    if type(state) is not _ChunkCapture:
        raise DataflowError('INVALID_CONTRACT', 'Source progress requires its actual fixed chunk capture')
    ready = tuple(chunk for chunk, _ in state.ready)
    ranges = [source_range_identity(chunk, role='ready') for chunk in ready]
    if state.building is not None:
        value = state.building
        ranges.append(dict(role='building', domain_id=state.policy.domain_id,
            split_ordinal=state.split_ordinal, chunk_ordinal=value.ordinal,
            start_cursor=cursor_json(value.start), end_cursor=cursor_json(value.end),
            row_count=value.rows, last_in_split=value.end.end_of_input))
    return ready, tuple(ranges)
