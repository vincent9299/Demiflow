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
    from .source_readers import capture_source_state
    from .chunk_reader import _cursor
    from demiflow.execution.contracts.record_codec import metadata_bytes, retained_record_bytes
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    base = capture_source_state(reader.reader, bounds=bounds)
    if base.pending_records:
        raise DataflowError('CAPACITY_PENDING', 'Chunk source has an unadmitted pending original record')
    blocks = reader._blocks
    if blocks is not None and blocks._tail is not None:
        raise DataflowError('CAPACITY_PENDING', 'Source scratch awaits its original natural seal boundary')
    building = None
    if reader._rows:
        roots, sealed = (), None
        if blocks is not None:
            if len(blocks.blocks) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Source capture cannot change its original block')
            _, forest = next(iter(blocks.blocks.values()))
            roots, sealed = _frozen(forest.roots), forest._sealed
        building = _ChunkValue(reader.next_chunk_ordinal, reader._start, _cursor(reader.reader),
            reader._rows, reader._bytes, tuple(reader._records), roots, sealed)
    ready = tuple((value[0], reader._ready_records.get(ordinal, ()))
                  for ordinal, value in sorted(reader._ready.items()))
    records = (() if building is None else building.records) + tuple(
        record for _, owned in ready for record in owned)
    # All positions belong to the original W; no per-history accumulator.
    if len(ready) + int(building is not None) > reader.policy.max_pending_chunks:
        raise DataflowError('BUDGET_EXCEEDED', 'Source capture exceeds its sealed chunk window')
    descriptions = tuple(_project_payload(chunk, 'WorkChunk') for chunk, _ in ready)
    metadata = metadata_bytes((descriptions, () if building is None else
        (building.ordinal, building.start, building.end, building.rows, building.size,
         building.roots, building.sealed)))
    retained = base.retained_bytes + metadata + sum(retained_record_bytes(row, bounds) for row in records)
    if retained > base.resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source chunk capture exceeds its original retained grant')
    state = _ChunkCapture(reader.policy, reader.split_ordinal, building, ready)
    return replace(base, retained_bytes=retained, chunk_state=state)


def _capture_forest(store, bounds, capture):
    from demiflow.execution.storage.segments import SegmentForest
    from demiflow.execution.contracts.record_codec import metadata_bytes
    def frame_call(function, *args, **kwargs):
        return function(*args, resident_bytes=capture.resident_bytes,
            retained=capture.retained_bytes + metadata_bytes((forest.roots, forest._sealed)), **kwargs)
    forest = SegmentForest(store, bounds, frame_call=frame_call)
    return forest


def _persist_records(records, *, store, bounds, capture):
    from demiflow.execution.storage.segments import RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
    from demiflow.execution.contracts.record_codec import frame_parts, metadata_bytes
    forest = _capture_forest(store, bounds, capture)
    for record in records:
        size, parts = frame_parts(record, bounds, resident_bytes=capture.resident_bytes,
                                 retained=capture.retained_bytes + metadata_bytes((forest.roots, forest._sealed)))
        ref = store.put(parts, max_bytes=size,
                        media_type=MATERIAL_RECORDS_MEDIA if record.material_refs else RECORDS_MEDIA)
        forest.append(ref, rows=1)
    return forest.seal(), forest.rows, forest.bytes


def persist_chunk_source(capture, *, store, bounds):
    """Project every captured live body to actual reliable material, atomically returned."""
    state = capture.chunk_state
    if type(state) is not _ChunkCapture:
        raise DataflowError('INVALID_CONTRACT', 'Source persistence requires an exact fixed chunk capture')
    def saved(value):
        if value.records:
            ref, rows, size = _persist_records(value.records, store=store, bounds=bounds, capture=capture)
        else:
            forest = _capture_forest(store, bounds, capture)
            forest.roots = thaw_json(value.roots)
            forest.rows, forest.bytes, forest._sealed = value.rows, value.size, value.sealed
            ref, rows, size = forest.seal(), value.rows, value.size
        if rows != value.rows or size > state.policy.max_input_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Reliable source material exceeds its original chunk proof')
        return WorkChunk('demiflow.work_chunk.v1', state.policy.domain_id, state.split_ordinal,
            value.ordinal, ref, value.start, value.end, rows, size, value.end.end_of_input)
    building = None if state.building is None else saved(state.building)
    ready = []
    for chunk, records in state.ready:
        if type(chunk.input_ref) is ArtifactRef:
            ready.append(chunk)
        else:
            ready.append(saved(_ChunkValue(chunk.chunk_ordinal, chunk.start_cursor, chunk.end_cursor,
                chunk.row_count, chunk.encoded_bytes, records, (), None)))
    return capture.cursor, building, tuple(ready)


def restore_chunk_records(chunk, *, store, bounds, resident_bytes):
    """Read original source members from confirmed material, without a source pull."""
    from demiflow.execution.storage.segments import block_chunks
    from demiflow.execution.storage.streams import frame_stream
    from demiflow.execution.contracts.record_codec import (
        decode_frame, decode_document, retained_record_bytes, line_limit, admit_workspace,
    )
    records, retained, index_bytes = [], 0, 0
    def frame_call(function, *args, **kwargs):
        return function(*args, resident_bytes=resident_bytes, retained=retained + index_bytes, **kwargs)
    def index_changed(size):
        nonlocal index_bytes
        admit_workspace(size + retained, bounds, resident_bytes=resident_bytes)
        index_bytes = size
    stream = frame_stream(block_chunks(store, chunk.input_ref, bounds, frame_call=frame_call,
        on_retained=index_changed), bounds, resident_bytes=resident_bytes,
        check_workspace=lambda size: admit_workspace(size + retained + index_bytes, bounds,
                                                       resident_bytes=resident_bytes))
    try:
        while True:
            raw = stream.readline(line_limit(bounds))
            if not raw:
                break
            held = retained + stream.buffered_bytes + index_bytes
            encoded, metadata = decode_frame(raw, bounds, resident_bytes=resident_bytes, retained=held)
            record = decode_document(encoded, record_id=metadata['record_id'], sequence=metadata['sequence'],
                                     bounds=bounds, resident_bytes=resident_bytes, retained=held + len(raw))
            if record.sequence != chunk.start_cursor.next_sequence + len(records) or len(records) >= chunk.row_count:
                raise DataflowError('CORRUPT_ARTIFACT', 'Restored source material changed original members')
            retained += retained_record_bytes(record, bounds)
            if retained > resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Restored source material exceeds original resident proof')
            records.append(record)
            del raw, encoded, metadata, record
    finally:
        stream.close()
    if len(records) != chunk.row_count:
        raise DataflowError('CORRUPT_ARTIFACT', 'Restored source material is incomplete')
    return tuple(records)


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
