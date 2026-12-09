"""Bounded output ranges over original record/Arrow leaves and segment indexes."""
from dataclasses import asdict
from types import SimpleNamespace

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.segments import SegmentForest, SEGMENTS_MEDIA, ARROW_STREAM_MEDIA, range_segments
from demiflow.execution.storage.segment_prefix import verify_segment_head, verify_segment_prefix
from .manifests import WORK_SCHEMA
from .replay import PublishedRecordReader


def _reader(store, bounds, ref, rows, schema_ref, *, retained=None):
    return PublishedRecordReader({'manifest': dict(schema=WORK_SCHEMA, schema_ref=schema_ref,
        partitions=[dict(data_ref=asdict(ref), rows=rows)])}, store=store, bounds=bounds,
        retained=retained, _leaf_projection=True)


def _native_arrow(ref, rows, *, store, bounds, schema_ref):
    """Recognize the original native-writer IPC shape without converting rows."""
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import _uncompressed_ipc
    from demiflow.execution.storage.record_schema import RecordSchemas
    if not 0 < ref.size_bytes <= bounds.max_batch_bytes or 6 * ref.size_bytes + 65536 > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Output Arrow leaf exceeds its original read window')
    raw = b''.join(store.read(ref, max_bytes=ref.size_bytes))
    buffer = pa.py_buffer(raw)
    _uncompressed_ipc(buffer, bounds)
    with pa.ipc.open_stream(buffer, options=pa.ipc.IpcReadOptions(ensure_alignment=pa.ipc.Alignment.DataTypeSpecific)) as stream:
        result = stream.read_next_batch()
        try:
            stream.read_next_batch()
        except StopIteration:
            pass
        else:
            raise DataflowError('CORRUPT_ARTIFACT', 'Output Arrow leaf has more than its original single batch')
    result.validate(full=True)
    if result.num_rows != rows:
        raise DataflowError('CORRUPT_ARTIFACT', 'Output Arrow rows differ from their original descriptor')
    if (b'demiflow.result.positions.v1' in (result.schema.metadata or {})
            or b'demiflow.source.rows.v1' in (result.schema.metadata or {})):
        return None  # The ordinary Record reader authenticates original lineage/identity.
    schema = RecordSchemas(store=store, bounds=bounds).read(ArtifactRef(**schema_ref)) if schema_ref is not None else None
    if schema is None:
        raise DataflowError('CORRUPT_ARTIFACT', 'Native output Arrow schema differs from its descriptor')
    from .output_schema import project_batch
    return project_batch(result, schema, bounds, retained=6 * ref.size_bytes + 65536)


def verify_prefix(previous, current, *, store, bounds, schema_ref):
    def boundary(old, old_rows, new, new_rows):
        if old.media_type == new.media_type == ARROW_STREAM_MEDIA:
            if 6 * (old.size_bytes + new.size_bytes) + 131072 > bounds.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Output prefix Arrow leaves exceed their shared read window')
            old_batch = _native_arrow(old, old_rows, store=store, bounds=bounds, schema_ref=schema_ref)
            new_batch = _native_arrow(new, new_rows, store=store, bounds=bounds, schema_ref=schema_ref)
            if old_batch is not None or new_batch is not None:
                if (old_batch is None or new_batch is None
                        or not old_batch.equals(new_batch.slice(0, old_rows), check_metadata=True)):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Native output boundary changed confirmed records')
                return
        left = right = None
        try:
            left = _reader(store, bounds, old, old_rows, schema_ref,
                           retained=lambda: 0 if right is None else right.buffered_bytes)
            right = _reader(store, bounds, new, new_rows, schema_ref,
                            retained=lambda: left.buffered_bytes)
            for _ in range(old_rows):
                if left.pop() != right.pop():
                    raise DataflowError('CORRUPT_ARTIFACT', 'Output boundary changed already confirmed records')
            try:
                left.peek()
            except StopIteration:
                pass
            else:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed boundary row count differs from its actual leaf')
        except StopIteration as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Output boundary has fewer records than its original range') from exc
        finally:
            try:
                if left is not None:
                    left.close()
            finally:
                if right is not None:
                    right.close()
            left = right = None  # Release the two borrowed-reader callbacks.
    verify_segment_prefix(store, ArtifactRef(**previous['data_ref']), ArtifactRef(**current['data_ref']), bounds,
        previous_rows=previous['rows'], previous_bytes=previous['bytes'], current_rows=current['rows'],
        current_bytes=current['bytes'], compare_boundary=boundary, compare_reblocked=boundary)


def _slice_leaf(ref, rows, start, end, *, store, bounds, schema_ref):
    """Rewrite only a boundary leaf, preserving original row identities/materials."""
    from .terminal_blocks import TerminalBlocks
    from .arrow_rows import PublishedArrowRows, pack_result
    from demiflow.execution.contracts.record_codec import decode_document, encode_frame
    reader = _reader(store, bounds, ref, rows, schema_ref)
    blocks = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None),
                            'boundary', partitioned=False, reconcile_tail=True)
    try:
        native = (_native_arrow(ref, rows, store=store, bounds=bounds, schema_ref=schema_ref)
                  if ref.media_type == ARROW_STREAM_MEDIA else None)
        if native is not None:
            blocks.append_arrow_batch(native.slice(start, end-start))
            return blocks.manifest_partitions()[0]
        first = reader.peek_unit()
        if isinstance(first, PublishedArrowRows) and first.identities is not None:
            # A boundary slice of a source identity leaf keeps the same rows'
            # original identities; nothing is renumbered.
            from .arrow_rows import source_batch_leaf
            blocks.append_arrow_batch(source_batch_leaf(first.batch.slice(start, end-start),
                first.identities[start:end], bounds=bounds))
        elif isinstance(first, PublishedArrowRows):
            lineage = first.lineage
            packed = pack_result(first.batch.slice(start, end-start), first.positions.slice(start, end-start),
                source_id=lineage['source'], split_id=lineage['split'], version=lineage['version'],
                occurrence=lineage['occurrence'], sequence=lineage['sequence'] + start, bounds=bounds)
            blocks.append_arrow_batch(packed)
        else:
            for index in range(rows):
                raw, record_id, sequence, _ = reader.pop()
                if start <= index < end:
                    record = decode_document(raw, record_id=record_id, sequence=sequence, bounds=bounds,
                                             retained=reader.buffered_bytes)
                    blocks.append(record, encode_frame(record, bounds, retained=reader.buffered_bytes))
            try:
                reader.peek()
            except StopIteration:
                pass
            else:
                raise DataflowError('CORRUPT_ARTIFACT', 'Output leaf has more rows than its original range')
        return blocks.manifest_partitions()[0]
    except StopIteration as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Output leaf has fewer rows than its original range') from exc
    finally:
        blocks.close()
        reader.close()


def _verify_leaf(ref, rows, *, store, bounds, schema_ref):
    from .arrow_rows import PublishedArrowRows
    if ref.media_type == ARROW_STREAM_MEDIA and _native_arrow(
            ref, rows, store=store, bounds=bounds, schema_ref=schema_ref) is not None:
        return
    reader = _reader(store, bounds, ref, rows, schema_ref)
    actual = 0
    try:
        while True:
            try:
                value = reader.peek_unit()
            except StopIteration:
                break
            if isinstance(value, PublishedArrowRows):
                actual += value.batch.num_rows
                reader.pop_batch()
            else:
                reader.pop()
                actual += 1
            if actual > rows:
                break
        if actual != rows:
            raise DataflowError('CORRUPT_ARTIFACT', 'Output leaf actual rows differ from its descriptor')
    finally:
        reader.close()


def append_range(forest, part, *, start, end, store, bounds, schema_ref):
    """Append actual new leaves, never an index root disguised as a data leaf."""
    root = ArtifactRef(**part['data_ref'])
    if type(start) is not int or type(end) is not int or not 0 <= start <= end <= part['rows']:
        raise DataflowError('INVALID_CONTRACT', 'Output range is outside its original partition')
    verify_segment_head(store, root, bounds, rows=part['rows'], size=part['bytes'])
    if not part['rows'] and root.media_type != SEGMENTS_MEDIA:
        _verify_leaf(root, 0, store=store, bounds=bounds, schema_ref=schema_ref)
    entries = (range_segments(store, root, bounds, start=start, end=end)
               if root.media_type == SEGMENTS_MEDIA else iter(((root, 0, part['rows']),)))
    copied = 0
    try:
        for ref, offset, rows in entries:
            lo, hi = max(0, start-offset), min(rows, end-offset)
            if lo >= hi:
                continue
            if lo == 0 and hi == rows:
                _verify_leaf(ref, rows, store=store, bounds=bounds, schema_ref=schema_ref)
                forest.append(ref, rows=rows)
            else:
                selected = _slice_leaf(ref, rows, lo, hi, store=store, bounds=bounds, schema_ref=schema_ref)
                # The boundary writer also returns an index, so append its
                # leaves through this same original traversal.
                append_range(forest, selected, start=0, end=hi-lo, store=store, bounds=bounds, schema_ref=schema_ref)
            copied += hi-lo
    finally:
        close = getattr(entries, 'close', None)
        if close is not None:
            close()
    if copied != end-start:
        raise DataflowError('CORRUPT_ARTIFACT', 'Output index did not cover its original new row range')


def range_part(part, *, start, end, store, bounds, schema_ref):
    forest = SegmentForest(store, bounds)
    append_range(forest, part, start=start, end=end, store=store, bounds=bounds, schema_ref=schema_ref)
    return dict(part, data_ref=asdict(forest.seal()), rows=forest.rows, bytes=forest.bytes)


def verify_range(cumulative, original, *, start, store, bounds, schema_ref,
                 original_start=0, original_end=None, retained=0):
    """Compare one current work's actual bounded rows against the ACKed tail.

    Historical bodies before the selected tree range are never scanned. Two
    original leaf readers share the same resident limit; no new material is
    written and equal row counts alone never establish equality.
    """
    end = original['rows'] if original_end is None else original_end
    if (type(original_start) is not int or type(end) is not int
            or not 0 <= original_start <= end <= original['rows']):
        raise DataflowError('FENCED', 'Original output range crosses its authenticated work')
    rows = end - original_start
    if (type(start) is not int or not 0 <= start <= start + rows <= cumulative['rows']
            or original['block_partition'] != cumulative['block_partition']):
        raise DataflowError('FENCED', 'Confirmed output range changed its original layout or boundaries')
    from demiflow.execution.contracts.record_codec import metadata_bytes, _admit
    if type(retained) is not int or retained < 0:
        raise DataflowError('INVALID_CONTRACT', 'Confirmed range requires its caller retained byte count')
    caller = retained + metadata_bytes((cumulative, original)) + 4096
    readers, indexes, yielded = [], [0, 0], [None, None]
    def held():
        return (caller + sum(indexes) + metadata_bytes(yielded)
                + sum(reader.buffered_bytes for reader in readers))
    def frame_call(function, *args, **kwargs):
        return function(*args, retained=held(), **kwargs)
    def records(part, lo, hi, slot):
        root = ArtifactRef(**part['data_ref'])
        if root.media_type == SEGMENTS_MEDIA:
            from demiflow.execution.storage.segments import _read, _ref
            node = _read(store, root, bounds, frame_call=frame_call)
            _admit(held() + 2 * metadata_bytes(node), bounds.max_resident_bytes)
            for child in node['children']:
                _ref(child)
            if (node['rows'] != part['rows'] or node['bytes'] != part['bytes']
                    or sum(child['rows'] for child in node['children']) != node['rows']
                    or sum(child['bytes'] for child in node['children']) != node['bytes']
                    or node['height'] <= max(child['height'] for child in node['children'])):
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed output index differs from its original counters')
            del node, child
        else:
            verify_segment_head(store, root, bounds, rows=part['rows'], size=part['bytes'])
        def retain_index(size):
            indexes[slot] = size
        entries = (range_segments(store, root, bounds, start=lo, end=hi,
                                 frame_call=frame_call, on_retained=retain_index)
                   if root.media_type == SEGMENTS_MEDIA else iter(((root, 0, part['rows']),)))
        actual = 0
        try:
            for ref, offset, count in entries:
                left, right = max(0, lo-offset), min(count, hi-offset)
                if left >= right and count:
                    continue
                reader = _reader(store, bounds, ref, count, schema_ref,
                                 retained=lambda: held() - reader.buffered_bytes)
                readers.append(reader)
                def workspace(size):
                    if size + held() - reader.buffered_bytes > bounds.max_resident_bytes:
                        raise DataflowError('BUDGET_EXCEEDED', 'Confirmed output comparison exceeds its shared read workspace')
                try:
                    for index in range(count):
                        reader.peek(check_workspace=workspace)
                        value = reader.pop()
                        if left <= index < right:
                            actual += 1
                            yielded[slot] = value
                            yield value
                            yielded[slot] = None
                        del value
                    try:
                        reader.peek(check_workspace=workspace)
                    except StopIteration:
                        pass
                    else:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed output leaf exceeds its original row count')
                finally:
                    reader.close()
                    readers.remove(reader)
            if actual != hi-lo:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed output leaf omits its original row range')
        finally:
            yielded[slot] = None
            indexes[slot] = 0
            close = getattr(entries, 'close', None)
            if close is not None:
                close()
    left, right = records(cumulative, start, start + rows, 0), records(original, original_start, end, 1)
    try:
        missing = object()
        while True:
            before, after = next(left, missing), next(right, missing)
            if before is after is missing:
                break
            if before is missing or after is missing or before != after:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed work range differs from the original cumulative records')
            # Do not keep the caller's last pair across the next allocations.
            del before, after
    except StopIteration as error:
        raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed work range ended before its original boundary') from error
    finally:
        left.close()
        right.close()
