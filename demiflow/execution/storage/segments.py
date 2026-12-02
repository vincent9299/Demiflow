"""Immutable append-only terminal segments in the original artifact store.

A binary forest bounds each block's current index by log(segment count). Prior
prefix bytes are never rewritten. Historical direct record refs remain readable.
Pins still belong to the original commit/handle owners; no parallel ledger.
"""

from collections.abc import Mapping
from contextlib import contextmanager
from demiflow.execution.contracts.dataflow import stage_resident_bytes, BlockPartition
from demiflow.execution.storage.scratch import ScratchStream
from dataclasses import asdict
from contextlib import nullcontext
import json

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import line_limit
from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
from demiflow.execution.storage.staging import staging_growth_step

RECORDS_MEDIA = 'application/x-demiflow-records-v3'
MATERIAL_RECORDS_MEDIA = 'application/x-demiflow-material-records.v1'
ARROW_STREAM_MEDIA = 'application/vnd.apache.arrow.stream'
FINITE_RECORDS_MEDIA = 'application/x-demiflow-finite-records-v3'
SEGMENTS_MEDIA = 'application/x-demiflow-terminal-segments.v1'
SCHEMA = 'demiflow.terminal-segments.v1'


def record_tail_storage_bound(*, bounds):
    """The actual ordinary append rotation threshold, including one frame."""
    return min(bounds.max_spill_bytes, max(bounds.max_batch_bytes, line_limit(bounds)))


def finite_spool_storage_bound(rows, producers, bounds):
    """Bound one ordinary finite channel's spool for its routed row count.

    Includes encoded frames, scratch duplication and growth, and index and
    seal publication. Referenced object bodies and other work use their own
    original reservations. The planner still checks the shared run ceiling.
    """
    if (type(rows) is not int or rows < 0 or type(producers) is not int
            or not 0 < producers <= bounds.max_partitions):
        raise DataflowError('INVALID_CONTRACT', 'Finite spool requires bounded rows and producers')
    # Each nonempty tail includes at least one row. Flush publishes a second
    # copy before closing the original scratch; original charges may linger.
    frames_and_staging = rows * (2 * line_limit(bounds) + staging_growth_step(bounds.max_spill_bytes))
    # A tail creates at most one leaf. Binary merges create fewer than one
    # index per leaf in total; each changed seal needs at most one extra root.
    # Reserve one more slot per producer to include empty manifests.
    metadata = (2 * rows + producers) * bounds.max_control_bytes + MAX_DOCUMENT_BYTES
    return frames_and_staging + metadata


def chunk_storage_bound(*, payload_bytes: int, record_count: int, bounds) -> int:
    """Bound existing segment and staging formats for all coexisting chunk frames.

    ``payload_bytes`` is the already-proved *encoded frame* total across source
    and stage outputs; this function never guesses user payload expansion.
    At most one nonempty leaf/tail exists per record. Count old sealed roots,
    binary merge indexes, new leaves and still-charged scratch concurrently.
    With only aggregate inputs this conservatively allows one tail per record;
    the planner may separately use owner-proved smaller writer concurrency.
    Memory business handoff does not allocate this storage. A checkpoint
    saver writing reliable RecordBlocks may query the same physical format
    under its original P reservation, without creating a business chunk scope.
    """
    from .staging import staging_reservation_bound
    if any(type(value) is not int or not 0 <= value < 2**63 for value in (payload_bytes, record_count)):
        raise DataflowError('INVALID_CONTRACT', 'Chunk storage requires bounded encoded totals')
    if bool(payload_bytes) != bool(record_count):
        raise DataflowError('INVALID_CONTRACT', 'Chunk empty frames and record count disagree')
    if not record_count:
        return 0  # SegmentForest seals its actual empty leaf without an index.
    if record_count.bit_length() > bounds.max_depth:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk segment tree exceeds its original depth')
    if payload_bytes > bounds.max_spill_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk frames exceed original spill storage')
    # Every locally produced leaf/index has its content-addressed key. Native
    # external materials are dependencies, not rewritten segment payloads.
    ref = dict(digest='f' * 64, size_bytes=2**63 - 1, store_id='s' * 128,
               key='f' * 64, media_type=max((RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA,
                   ARROW_STREAM_MEDIA, FINITE_RECORDS_MEDIA, SEGMENTS_MEDIA), key=len))
    entry = dict(ref=ref, rows=record_count, bytes=payload_bytes, height=bounds.max_depth)
    children = min(record_count, bounds.max_depth + 1)
    template = dict(schema=SCHEMA, height=bounds.max_depth, rows=record_count,
                    bytes=payload_bytes, children=[entry] * max(2, children))
    from demiflow.execution.contracts.record_codec import _json_shape
    index_bytes = _json_shape(template, bounds.max_control_bytes)[0]
    # Fewer than N merge nodes and at most N published intermediate roots.
    # Keep all of them while their original production scope still owns them.
    retained = payload_bytes + 2 * record_count * index_bytes
    # For positive tails sum S(T) <= sum T + N*(g-1). Include the original
    # per-tail maximum and 64KiB seed; no unconfirmed settlement is subtracted.
    per_tail = staging_reservation_bound(payload_bytes, maximum=bounds.max_spill_bytes,
                                         spill_budget=bounds.max_spill_bytes)
    scratch = min(record_count * per_tail,
                  payload_bytes + record_count * (staging_growth_step(bounds.max_spill_bytes) - 1))
    total = retained + scratch
    if total >= 2**63 or total > bounds.max_spill_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk segment/staging peak exceeds original spill storage')
    return total


def _fail(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)


def _read(store, ref, bounds, *, frame_call=None):
    if ref.media_type != SEGMENTS_MEDIA or ref.size_bytes > bounds.max_control_bytes:
        _fail('terminal segment index is invalid or exceeds its bound')
    if frame_call is None:
        value = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)))
    else:
        from demiflow.execution.storage.streams import read_document
        from demiflow.execution.contracts.record_codec import decode_metadata
        raw = frame_call(read_document, ref, store, bounds, _maximum=bounds.max_control_bytes)
        value = frame_call(decode_metadata, raw, bounds)
        del raw
    if type(value) is not dict or set(value) != {'schema', 'height', 'rows', 'bytes', 'children'} or value['schema'] != SCHEMA:
        _fail('terminal segment index has an unknown shape')
    if any(type(value[k]) is not int or value[k] < 0 for k in ('height', 'rows', 'bytes')):
        _fail('terminal segment index counts must be nonnegative integers')
    if value['height'] > bounds.max_depth:
        _fail('terminal segment depth exceeds bound')
    if type(value['children']) is not list or not 1 <= len(value['children']) <= bounds.max_depth + 1:
        _fail('terminal forest fanout exceeds bound')
    return value


def _entry(ref, *, rows, size, height):
    return {'ref': asdict(ref), 'rows': rows, 'bytes': size, 'height': height}


def _ref(entry):
    if type(entry) is not dict or set(entry) != {'ref', 'rows', 'bytes', 'height'}:
        _fail('terminal tree entry has an unknown shape')
    if any(type(entry[k]) is not int or entry[k] < 0 for k in ('rows', 'bytes', 'height')):
        _fail('terminal tree entry counters are invalid')
    return ArtifactRef(**entry['ref'])


def tree_refs(store, root, bounds, *, leaves_only=False, frame_call=None, on_retained=None,
              row_range=None, with_offsets=False):
    """Depth-first bounded traversal, authenticates metadata and rejects cycles."""
    stack = [(root, None, frozenset(), 0)]
    visited = 0
    # There can be at most one nonempty segment per emitted row, plus empty
    # logical blocks; each binary tree has < 2N nodes. No unbounded visited set.
    ceiling = 4 * (bounds.max_output_rows + bounds.max_partitions + 1)
    while stack:
        ref, expected, ancestors, offset = stack.pop()
        if (row_range is not None and expected is not None
                and (offset >= row_range[1] or offset + expected["rows"] <= row_range[0])):
            continue
        if on_retained is not None:
            from demiflow.execution.contracts.record_codec import metadata_bytes
            on_retained(metadata_bytes((stack, ref, expected, ancestors, offset)))
        visited += 1
        key = (ref.store_id, ref.key)
        if visited > ceiling or len(ancestors) > bounds.max_depth or key in ancestors:
            _fail('terminal tree exceeds node/depth budget or contains a cycle')
        if ref.media_type != SEGMENTS_MEDIA:
            if expected is not None and ref.media_type not in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA,
                                                                 FINITE_RECORDS_MEDIA, ARROW_STREAM_MEDIA):
                _fail('terminal tree leaf must be a record segment')
            if expected is not None and (expected['height'] != 0 or expected['bytes'] != ref.size_bytes):
                _fail('terminal segment size/height disagrees with its parent')
            if with_offsets and expected is None:
                _fail("range source requires an indexed row count")
            yield (ref, offset, expected["rows"]) if with_offsets else ref
            continue
        node = _read(store, ref, bounds, frame_call=frame_call)
        if frame_call is not None:
            from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
            frame_call(admit_workspace, 2 * metadata_bytes(node), bounds)
        if expected is not None and any(node[k] != expected[k] for k in ('rows', 'bytes', 'height')):
            _fail('terminal index counters disagree with its parent')
        children = node['children']
        if expected is not None and len(children) != 2:
            _fail('terminal internal node must be binary')
        for child in children:
            _ref(child)
        if sum(c['rows'] for c in children) != node['rows'] or sum(c['bytes'] for c in children) != node['bytes']:
            _fail('terminal child totals disagree with their index')
        if node['height'] <= max(c['height'] for c in children):
            _fail('terminal child depth is not decreasing')
        if not leaves_only:
            yield ref
        position = offset + node["rows"]
        for child in reversed(children):
            position -= child["rows"]
            stack.append((_ref(child), child, ancestors | {key}, position))
        del node, children, child


def segment_refs(store, root, bounds, *, frame_call=None, on_retained=None):
    try:
        yield from tree_refs(store, root, bounds, leaves_only=True,
                            frame_call=frame_call, on_retained=on_retained)
    finally:
        if on_retained is not None:
            on_retained(0)


def range_segments(store, root, bounds, *, start, end, frame_call=None, on_retained=None):
    """Seek a literal source by original row counts, skipping disjoint subtrees."""
    if type(start) is not int or type(end) is not int or not 0 <= start <= end:
        _fail('segment range must be nonnegative and ordered')
    try:
        if start != end:
            yield from tree_refs(store, root, bounds, leaves_only=True,
                frame_call=frame_call, on_retained=on_retained,
                row_range=(start, end), with_offsets=True)
    finally:
        if on_retained is not None:
            on_retained(0)


def block_chunks(store, root, bounds, *, chunk_bytes=None, frame_call=None, on_retained=None):
    refs = segment_refs(store, root, bounds, frame_call=frame_call, on_retained=on_retained)
    try:
        for ref in refs:
            options = {} if chunk_bytes is None else {'chunk_bytes': chunk_bytes}
            if frame_call is None:
                yield from store.read(ref, max_bytes=max(1, ref.size_bytes), **options)
                continue
            from demiflow.execution.contracts.record_codec import admit_workspace
            chunks = store.read(ref, max_bytes=max(1, ref.size_bytes), **options)
            try:
                while True:
                    # Metadata traversal can grow the held index AFTER the
                    # line reader's first growth check. Recheck before next()
                    # allocates a physical chunk with that index now live.
                    frame_call(admit_workspace, min(ref.size_bytes, chunk_bytes or bounds.max_row_bytes), bounds)
                    try:
                        chunk = next(chunks)
                    except StopIteration:
                        break
                    yield chunk
                    del chunk
            finally:
                chunks.close()
    finally:
        refs.close()


def block_totals(store, root, bounds, *, frame_call=None):
    """Read bounded aggregate metadata; traversal still validates each leaf."""
    if root.media_type == SEGMENTS_MEDIA:
        value = _read(store, root, bounds, frame_call=frame_call)
        return value['rows'], value['bytes']
    return None, root.size_bytes


class SegmentForest:
    def __init__(self, store, bounds, *, frame_call=None, metadata_context=None):
        self.store, self.bounds = store, bounds
        self._frame_call = frame_call
        self._metadata_context = metadata_context
        self.roots = []
        self.rows = self.bytes = 0
        self._sealed = None

    def restore(self, ref, *, rows, size):
        if ref.media_type == SEGMENTS_MEDIA:
            node = _read(self.store, ref, self.bounds, frame_call=self._frame_call)
            if node['rows'] != rows or node['bytes'] != size:
                _fail('restored terminal index differs from its manifest')
            # Full integrity is checked before exposing historical records.
            self.roots = node['children']
        else:
            self.roots = [_entry(ref, rows=rows, size=size, height=0)]
        self.rows, self.bytes, self._sealed = rows, size, ref

    def _put(self, children):
        # append() may already have popped these children from self.roots.
        # They remain live throughout construction, encoding and store.put.
        with self._metadata_context(children) if self._metadata_context is not None else nullcontext():
            if self._metadata_context is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                self._frame_call(admit_workspace, 768, self.bounds)
            value = {'schema': SCHEMA, 'height': 1 + max(c['height'] for c in children),
                     'rows': sum(c['rows'] for c in children),
                     'bytes': sum(c['bytes'] for c in children), 'children': children}
            if value['height'] > self.bounds.max_depth:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal segment index depth exceeds bound')
            with self._metadata_context(value) if self._metadata_context is not None else nullcontext():
                if self._frame_call is not None:
                    from demiflow.execution.contracts.record_codec import _json_shape, admit_workspace
                    size, resident = _json_shape(value, self.bounds.max_control_bytes)
                    if self._metadata_context is not None:
                        resident = 0  # Count the joint tree, including aliased roots, once.
                    self._frame_call(admit_workspace, resident + 2 * size + 512, self.bounds)
                # Admit the real closed index before encoding even when this
                # owner has no shared FrameWorkspace, then reserve exact bytes.
                from demiflow.execution.contracts.record_codec import _json_shape
                _json_shape(value, self.bounds.max_control_bytes)
                raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
                if len(raw) > self.bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Segment index exceeds its original control bound')
                ref = self.store.put(iter([raw]), max_bytes=len(raw), media_type=SEGMENTS_MEDIA)
                del raw
                if self._metadata_context is not None:
                    self._frame_call(admit_workspace, 1024, self.bounds)
                return _entry(ref, rows=value['rows'], size=value['bytes'], height=value['height'])

    def append(self, ref, *, rows):
        entry = _entry(ref, rows=rows, size=ref.size_bytes, height=0)
        self.rows += rows
        self.bytes += ref.size_bytes
        while self.roots and self.roots[-1]['height'] == entry['height']:
            entry = self._put([self.roots.pop(), entry])
        self.roots.append(entry)
        if len(self.roots) > self.bounds.max_depth + 1:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal forest root count exceeds bound')
        self._sealed = None

    def seal(self):
        if self._sealed is not None:
            return self._sealed
        if not self.roots:
            ref = self.store.put(iter(()), max_bytes=1, media_type=RECORDS_MEDIA)
            self._sealed = ref
        else:
            self._sealed = _ref(self._put(self.roots))
        return self._sealed


class RecordBlocks:
    """At most one scratch FD is open; block switches seal only new tail bytes."""
    def __init__(self, store, bounds, partition_id, *, assignment=None, check_stop, partitioned=True, budget=None, frame_call=None,
                 coalesce_allowed=None, metadata_accounted=True, reconcile_tail=False):
        self.store, self.bounds = store, bounds
        self.assignment, self.check_stop = assignment, check_stop
        self.partition_id, self.partitioned = partition_id, partitioned
        self._reference_only = False
        self._workspace_limit = None
        self._frame_call = frame_call
        self._coalesce_allowed = coalesce_allowed
        if type(metadata_accounted) is not bool or type(reconcile_tail) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'Block workspace and tail ownership must be explicit booleans')
        self._metadata_accounted, self._reconcile_tail = metadata_accounted, reconcile_tail
        self._pending_resident = 0
        self._metadata_owners = []
        self.columns = None
        stages = getattr(assignment, 'stages', ())
        granted = sum(max(s.resident_bytes, s.profile.requests['memory_bytes']) for s in stages) if stages else self.bounds.max_resident_bytes
        from demiflow.execution.contracts.dataflow import MIN_TERMINAL_INDEX, MIN_TERMINAL_WORKSPACE
        from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
        if isinstance(budget, Mapping) and budget.get('schema') == TERMINAL_WORKSPACE:
            if (set(budget) != {'schema', 'resident_bytes'}
                    or type(budget['resident_bytes']) is not int
                    or not MIN_TERMINAL_WORKSPACE <= budget['resident_bytes'] <= granted):
                raise DataflowError('INVALID_CONTRACT', 'invalid bounded terminal workspace')
            self._workspace_limit = budget['resident_bytes']
            self._metadata_limit = min(self.bounds.max_state_bytes, self._workspace_limit)
        elif budget is None:
            # Historical sealed plans and finite-channel helpers keep their
            # original window; a new compiler never rewrites their grants.
            self._metadata_limit = min(self.bounds.max_state_bytes, granted // 2)
        else:
            from demiflow.execution.contracts.dataflow import REF_CARRIER
            self._reference_only = isinstance(budget, Mapping) and budget.get('carrier') == REF_CARRIER
            fields = {'payload_bytes', 'metadata_bytes'} | ({'carrier'} if self._reference_only else set())
            if (not isinstance(budget, Mapping) or set(budget) != fields
                    or any(type(budget[k]) is not int for k in ('payload_bytes', 'metadata_bytes'))):
                raise DataflowError('INVALID_CONTRACT', 'invalid sealed terminal memory windows')
            payload, metadata = budget['payload_bytes'], budget['metadata_bytes']
            # New plans may reserve a larger codec workspace within the same
            # grant; historical plans retain their original batch/row window.
            minimum = 4096 if self._reference_only else self.bounds.max_batch_bytes + self.bounds.max_row_bytes
            if (payload < minimum
                    or not MIN_TERMINAL_INDEX <= metadata <= self.bounds.max_state_bytes
                    or payload + metadata > granted):
                raise DataflowError('RESOURCE_INFEASIBLE', 'terminal payload and metadata exceed the original grant')
            self._metadata_limit = metadata
        # Preserve the admitted description for independent capture writers;
        # never infer a fresh allowance from a later worker's current state.
        from types import MappingProxyType
        self._capture_budget = None if budget is None else MappingProxyType(dict(budget))
        self.blocks = {}
        self._layouts = set()
        self.rows = self.bytes = 0
        self._tail = None
        self._tail_key = None
        self._tail_rows = self._tail_bytes = 0
        self._tail_materials = False
        if not metadata_accounted and self._workspace_limit is None:
            # A source spool is absent from the runner's live terminal table.
            # Its own metadata must be added to the same frame owner, not
            # subtracted merely because a frame callback was supplied.
            self._workspace_limit = min(bounds.max_resident_bytes, granted)

    @property
    def retained_bytes(self):
        if self._workspace_limit is None:
            return 0  # Historical windows keep their original interpretation.
        return self._retained_metadata()

    def _retained_metadata(self, extra=()):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        # The fixed charge covers each block/forest and its lookup/layout
        # containers. Count the actual variable trees in one traversal: a
        # restored manifest, its columns and forest leaves may alias strings.
        values = [self.columns, *self._metadata_owners, *extra]
        for tag, forest in self.blocks.values():
            values.extend((forest.roots, forest._sealed))
            if tag is not None:
                values.append(tag.occurrence_id)
        return len(self.blocks) * 1024 + metadata_bytes(values)

    @contextmanager
    def hold_metadata(self, value):
        if self._workspace_limit is None:
            yield
            return
        self._check_workspace(metadata=self._retained_metadata((value,)))
        self._metadata_owners.append(value)
        try:
            yield
        finally:
            self._metadata_owners.pop()

    def retain_columns(self, columns):
        if self._workspace_limit is not None:
            self._check_workspace(metadata=self._retained_metadata((columns,)))
        self.columns = columns



    def _check_workspace(self, extra=0, *, metadata=None):
        if self._workspace_limit is None:
            return
        from demiflow.execution.contracts.record_codec import admit_workspace
        current = self.retained_bytes
        peak = (current if metadata is None else metadata) + self._pending_resident + extra
        if peak > self._workspace_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal index, row and scratch exceed sealed workspace')
        if self._frame_call is not None:
            # Replace the index already included by the shared frame owner;
            # peer buffers, queued commands and readers remain charged there.
            self._frame_call(admit_workspace, peak, self.bounds,
                             _frame_retained=-current if self._metadata_accounted else 0)
        else:
            admit_workspace(peak, self.bounds, resident_bytes=stage_resident_bytes(self.assignment))

    def _admit_metadata(self, *, blocks=0, roots=0):
        # Conservative managed-object charge, in addition to payload/scratch.
        used = (len(self.blocks) + blocks) * 1024
        used += (sum(len(f.roots) for _, f in self.blocks.values()) + roots) * 2048
        if used > self._metadata_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal block index exceeds its admitted state window')
        self._check_workspace(metadata=self.retained_bytes + blocks * 1024 + max(0, roots) * 2048)

    def _index_call(self, function, *args, _frame_retained=0, **kwargs):
        retained = self._pending_resident + _frame_retained
        if self._frame_call is not None:
            if not self._metadata_accounted:
                retained += self.retained_bytes
            return self._frame_call(function, *args, _frame_retained=retained, **kwargs)
        return function(*args, resident_bytes=stage_resident_bytes(self.assignment),
                        retained=self.retained_bytes + retained, **kwargs)

    def _block(self, tag):
        key = (tag.occurrence_id, tag.index) if tag is not None else (self.partition_id, -1)
        if key not in self.blocks:
            if len(self.blocks) >= self.bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal logical blocks exceed max_partitions')
            self._admit_metadata(blocks=1)
            self.blocks[key] = (tag, SegmentForest(self.store, self.bounds,
                frame_call=self._index_call if self._workspace_limit is not None else None,
                metadata_context=self.hold_metadata if self._workspace_limit is not None else None))
        elif self.blocks[key][0] != tag:
            raise DataflowError('INVALID_CONTRACT', 'logical block count changed within an action')
        return key

    def append_arrow_batch(self, batch):
        """Retain one native batch in the same checked forest as the checkpoint."""
        import pyarrow as pa
        from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA
        rows = batch.num_rows
        size = pa.ipc.get_record_batch_size(batch) + len(batch.schema.serialize()) + 8
        if (size > self.bounds.max_batch_bytes or self.rows + rows > self.bounds.max_output_rows
                or self.bytes + size > self.bounds.max_spill_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'terminal Arrow batch exceeds output allowance')
        self._admit_metadata(roots=1)
        self._check_workspace(batch.get_total_buffer_size() + size * 2 + 65536)
        # Exact-size buffer avoids an unbudgeted geometric growth during IPC write.
        encoded = pa.allocate_buffer(size)
        with pa.FixedSizeBufferWriter(encoded) as stream:
            with pa.ipc.new_stream(stream, batch.schema) as writer:
                writer.write_batch(batch)
            size = stream.tell()
        chunks = (encoded.slice(start, min(65536, size - start)).to_pybytes()
                  for start in range(0, size, 65536))
        ref = self.store.put(chunks, max_bytes=size, media_type=ARROW_STREAM_MEDIA)
        key = self._block(None)
        self.blocks[key][1].append(ref, rows=rows)
        self.rows += rows
        self.bytes += size
        return ref

    def append(self, record, raw):
        self.append_parts(record, iter((raw,)), size=len(raw))

    def append_parts(self, record, chunks, *, size):
        if self._workspace_limit is not None:
            from demiflow.execution.contracts.record_codec import _typed_shape, record_material_resident_bytes
            # frame_parts retains the original encoded document and its
            # bounded escaping/suffix buffers while a block switch flushes.
            native = _typed_shape(record.inline, self.bounds.max_row_bytes)[1] if record.inline is not None else 0
            self._pending_resident = native + record_material_resident_bytes(record) + size + 4096
        try:
            self._append_parts(record, chunks, size=size)
        finally:
            self._pending_resident = 0
            close = getattr(chunks, 'close', None)
            if close is not None:
                close()

    def _append_parts(self, record, chunks, *, size):
        if self._reference_only:
            ref = record.payload_ref
            if (record.inline is not None or ref is None or ref.media_type != 'application/octet-stream'
                    or ref.size_bytes != record.encoded_bytes
                    or not 0 <= record.encoded_bytes <= self.bounds.max_row_bytes):
                raise DataflowError('INVALID_CONTRACT', 'compact terminal requires its sealed stored row carrier')
        tag = record.block_partition if self.partitioned else None
        # A concrete count also creates empty blocks. No fake business rows.
        if tag is not None and (tag.occurrence_id, tag.count) not in self._layouts:
            if tag.count > self.bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'logical block count exceeds max_partitions')
            self._layouts.add((tag.occurrence_id, tag.count))
            for index in range(tag.count):
                self._block(BlockPartition(tag.occurrence_id, index, tag.count))
        key = self._block(tag)
        self._check_workspace()
        if size > record_tail_storage_bound(bounds=self.bounds):
            raise DataflowError('BUDGET_EXCEEDED', 'Record frame exceeds its bounded scratch tail')
        if self._tail_bytes and self._tail_bytes + size > record_tail_storage_bound(bounds=self.bounds):
            # Ordinary output work seals an old finite segment before append.
            # Checkpoint capture never flushes or changes business row/batch.
            self.flush()
        if self._tail_key != key:
            self.flush()
            self._tail_key = key
        if self._tail is None:
            self._tail = ScratchStream(self.store, max_bytes=self.bounds.max_spill_bytes,
                max_io_bytes=self.bounds.max_row_bytes + self.bounds.max_control_bytes)
        if self.bytes + size > self.bounds.max_spill_bytes or self.rows >= self.bounds.max_output_rows:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal output exceeds disk/row budget')
        from demiflow.execution.contracts.record_codec import _RecordFrameParts
        joined = (chunks.coalesce(record, self.bounds, size=size, max_write_bytes=self._tail._io,
                                 admit=self._coalescing_fits)
                  if (type(chunks) is _RecordFrameParts
                      and (self._coalesce_allowed is None or self._coalesce_allowed())) else None)
        written = 0
        if joined is not None:
            try:
                self._tail.write(joined)
                written = len(joined)
            finally:
                # Do not add our own full-row reference to an I/O traceback.
                # The original scratch writer still owns its failure frames.
                del joined
        else:
            for raw in chunks:
                if written + len(raw) > size:
                    raise DataflowError('CORRUPT_ARTIFACT', 'record frame exceeds measured size')
                self._tail.write(raw)
                written += len(raw)
        if written != size:
            raise DataflowError('CORRUPT_ARTIFACT', 'record frame differs from measured size')
        self._tail_materials |= bool(record.material_refs)
        self._tail_rows += 1
        self._tail_bytes += size
        self.rows += 1
        self.bytes += size

    def _coalescing_fits(self, workspace, record):
        from demiflow.execution.contracts.record_codec import resident_limit
        # Called after a possible old-tail flush. The proposed workspace
        # includes this row/raw and replaces _pending_resident, not adds to it.
        # Old metadata/payload windows remain unchanged on the fallback path.
        try:
            metadata = self._retained_metadata()
        except DataflowError as error:
            if error.code == 'BUDGET_EXCEEDED':
                return False  # Optional sizing never replaces legacy admission.
            raise
        peak = workspace + metadata
        if self._workspace_limit is not None and peak > self._workspace_limit:
            return False
        if self._frame_call is not None:
            def fits(record, size, bounds, *, resident_bytes, retained):
                return retained + size <= resident_limit(bounds, resident_bytes)
            # The shared owner already counts this terminal's workspace
            # metadata. Finite spools are distinct owners and count theirs here.
            return self._frame_call(fits, record,
                peak - self.retained_bytes if self._metadata_accounted else peak, self.bounds)
        return peak <= resident_limit(self.bounds, stage_resident_bytes(self.assignment))

    def flush(self):
        if self._tail is None:
            return
        forest = self.blocks[self._tail_key][1]
        height, merged = 0, 0
        for entry in reversed(forest.roots):
            if entry['height'] != height:
                break
            height, merged = height + 1, merged + 1
        self._admit_metadata(roots=1-merged)
        # The artifact writer retains the preceding chunk/view while asking
        # for the next. Both chunks share the original batch window; a pending
        # terminal append occupies at most max_row_bytes plus its original
        # newline. Reserve that existing byte without shrinking valid rows.
        batch_window = self.bounds.max_batch_bytes - (1 if self.partitioned else 0)
        chunk_bytes = min(65536, batch_window // 2,
                          self.bounds.max_row_bytes + self.bounds.max_control_bytes)
        if chunk_bytes < 1:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal batch window cannot hold consecutive scratch chunks')
        def room():
            if self._workspace_limit is None:
                return 2 * chunk_bytes
            available = self._workspace_limit - self.retained_bytes - self._pending_resident - 512
            if self._frame_call is not None:
                from demiflow.execution.contracts.record_codec import resident_limit
                def remaining(*, resident_bytes, retained):
                    return resident_limit(self.bounds, resident_bytes) - retained
                # Pure projection of the same live owners, never a grant.
                available = min(available, self._index_call(remaining) - 512)
            return available
        available = room()
        if available < 2:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal workspace cannot hold scratch chunks')
        chunk_bytes = min(chunk_bytes, available // 2)
        stream = self._tail
        stream.flush()
        stream.seek(0)
        def chunks():
            previous = 0
            while True:
                # A bounded control owner can arrive while store.put owns the
                # preceding chunk. Re-query before the next allocation, keep
                # that previous actual chunk charged, and size only the new one.
                current = min(chunk_bytes, max(1, room() - previous))
                self._check_workspace(previous + current + 512)
                chunk = stream.read(current)
                if not chunk:
                    break
                previous = len(chunk)
                yield chunk
                del chunk
        self._check_workspace(metadata=self.retained_bytes + 2048)
        media = MATERIAL_RECORDS_MEDIA if self._tail_materials else RECORDS_MEDIA
        ref = self.store.put(chunks(), max_bytes=max(1, self._tail_bytes), media_type=media)
        self.blocks[self._tail_key][1].append(ref, rows=self._tail_rows)
        if self._reconcile_tail:
            stream.close(reconcile=True)
        else:
            stream.close()
        self._tail = None
        self._tail_rows = self._tail_bytes = 0
        self._tail_materials = False



    def restore(self, manifest):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        with self.hold_metadata(manifest):
            self.blocks.clear()
            self._layouts.clear()
            for part in manifest.get('partitions', [manifest]):
                tag = BlockPartition(**part['block_partition']) if part.get('block_partition') is not None else None
                key = self._block(tag)
                self.blocks[key][1].restore(ArtifactRef(**part['data_ref']), rows=part['rows'], size=part['bytes'])
                self._check_workspace()
            self._admit_metadata()
            self.rows, self.bytes = manifest['rows'], manifest['bytes']
            if sum(f.rows for _, f in self.blocks.values()) != self.rows or sum(f.bytes for _, f in self.blocks.values()) != self.bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'terminal partition totals disagree with manifest')



    def records(self, partitions, *, codec_call):
        """Replay the exact sealed prefix. The consumer shares its retained
        block/state charge with segment traversal, physical reads and decoding.
        """
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, raw_workspace
        from demiflow.execution.contracts.record_codec import _decode_payload
        from demiflow.execution.contracts.record_codec import decode_frame, decode_document, line_limit, read_chunk_bytes
        from demiflow.execution.storage.streams import frame_stream
        from demiflow.execution.storage.streams import read_document
        from demiflow.execution.storage.streams import materialize_row as _materialize_row
        from demiflow.execution.storage.arrow_payload import ArrowBatchCache
        from demiflow.execution.contracts.record_codec import is_arrow_record
        index_bytes = 0
        stream = None
        arrow = ArrowBatchCache(self.store, self.bounds, assignment=self.assignment)

        def reader_bytes():
            return index_bytes + (0 if arrow.ref is None else
                arrow.ref.size_bytes + arrow.batch.get_total_buffer_size() + metadata_bytes(arrow.header))

        def retain_index(size):
            nonlocal index_bytes
            index_bytes = size

        def index_call(function, *args, **kwargs):
            return codec_call(function, *args, retained_input=reader_bytes() + stream.buffered_bytes, **kwargs)

        for part in partitions:
            chunks = block_chunks(self.store, ArtifactRef(**part['data_ref']), self.bounds,
                chunk_bytes=read_chunk_bytes(self.bounds, stage_resident_bytes(self.assignment)),
                frame_call=index_call, on_retained=retain_index)
            stream = frame_stream(chunks, self.bounds, resident_bytes=stage_resident_bytes(self.assignment),
                check_workspace=lambda peak: codec_call(admit_workspace, peak, self.bounds, retained_input=reader_bytes()))
            try:
                while True:
                    self.check_stop()
                    line = stream.readline(line_limit(self.bounds))
                    if not line:
                        break
                    held = reader_bytes() + stream.buffered_bytes
                    raw, item = codec_call(decode_frame, line, self.bounds, retained_input=held)
                    del line
                    # The decoder's admitted reconstruction peak also bounds
                    # the resulting inline record and its later thawed row.
                    measured = []
                    record = codec_call(decode_document, raw, record_id=item['record_id'],
                        sequence=item['sequence'], bounds=self.bounds, retained_input=held,
                        check_workspace=measured.append)
                    del raw, item
                    charge = measured[0]
                    size = record.encoded_bytes
                    if size > min(self.bounds.max_row_bytes, self.bounds.max_batch_bytes):
                        raise DataflowError('BUDGET_EXCEEDED', 'aggregate row exceeds its sealed payload budget')
                    if record.inline is not None:
                        row = _materialize_row(record, store=self.store, bounds=self.bounds, assignment=self.assignment)
                    elif is_arrow_record(record):
                        # IPC authentication, cached parent, and row conversion
                        # share the exact same grant as the aggregate block.
                        codec_call(admit_workspace, charge + 12 * record.payload_ref.size_bytes + 16384,
                                   self.bounds, retained_input=held)
                        row = arrow.row(record)
                        from demiflow.execution.contracts.record_codec import _typed_shape
                        charge = _typed_shape(row, self.bounds.max_resident_bytes)[1] + 512
                    else:
                        raw = codec_call(read_document, record.payload_ref, self.store, self.bounds,
                                         retained_input=held + charge, _maximum=self.bounds.max_row_bytes)
                        charge += raw_workspace(raw)
                        codec_call(admit_workspace, charge, self.bounds, retained_input=held)
                        row = _decode_payload(raw, max_bytes=self.bounds.max_row_bytes)
                        del raw
                    del record
                    yield row, size, charge, reader_bytes() + stream.buffered_bytes
                    del row
            finally:
                stream.close()
                arrow.close()



    def close(self):
        if self._tail is not None:
            self._tail.close(reconcile=self._reconcile_tail)
            self._tail = None

    def prepare_blocks(self):
        self.flush()
        if not self.blocks:
            self._block(None)
        self._check_workspace(64 + 32 * len(self.blocks))
        return sorted(self.blocks)

    def seal_block(self, key):
        tag, forest = self.blocks[key]
        ref = forest.seal()
        self._check_workspace(2048)
        return tag, ref, forest.rows, forest.bytes
