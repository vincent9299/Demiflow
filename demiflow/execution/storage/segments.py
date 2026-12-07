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
import hashlib

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import line_limit, RECORD_FRAMES_MEDIA_TYPE, metadata_bytes
from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
from demiflow.execution.storage.staging import staging_growth_step
from .resident_snapshot import _ResidentProjection, _resident_mutation

RECORDS_MEDIA = 'application/x-demiflow-records-v3'
MATERIAL_RECORDS_MEDIA = 'application/x-demiflow-material-records.v1'
ARROW_STREAM_MEDIA = 'application/vnd.apache.arrow.stream'
FINITE_RECORDS_MEDIA = 'application/x-demiflow-finite-records-v3'
_RECORD_LEAF_MEDIA = (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, FINITE_RECORDS_MEDIA, RECORD_FRAMES_MEDIA_TYPE)
_LEAF_MEDIA = (*_RECORD_LEAF_MEDIA, ARROW_STREAM_MEDIA)
SEGMENTS_MEDIA = 'application/x-demiflow-terminal-segments.v1'
SCHEMA = 'demiflow.terminal-segments.v1'


def _publication_operation(store, digest, media):
    """Stable content operation for14's own writes inside a kernel view."""
    scope = getattr(store, '_kernel_scope', None)
    if scope is None:
        return {}
    from ..contracts.recovery_contract import identity
    return dict(operation_id=identity(['kernel-publication-v1', scope['scope_id'], media, digest]))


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
               key='f' * 64, media_type=max((*_LEAF_MEDIA, SEGMENTS_MEDIA), key=len))
    entry = dict(ref=ref, rows=record_count, bytes=payload_bytes, height=bounds.max_depth)
    children = min(record_count, bounds.max_depth + 1)
    template = dict(schema=SCHEMA, height=bounds.max_depth, rows=record_count,
                    bytes=payload_bytes, children=[entry] * max(2, children))
    from demiflow.execution.contracts.record_codec import json_encoding_shape
    index_bytes = json_encoding_shape(template, max_bytes=bounds.max_control_bytes)[1]
    # Fewer than N merge nodes and at most N published intermediate roots.
    # Keep all of them while their original production scope still owns them.
    retained = payload_bytes + 2 * record_count * index_bytes
    # For positive tails sum S(T) <= sum T + N*(g-1). Include the original
    # per-tail maximum and 64KiB seed; no unconfirmed settlement is subtracted.
    per_tail = staging_reservation_bound(payload_bytes, maximum=bounds.max_spill_bytes,
                                         spill_budget=bounds.max_spill_bytes)
    scratch = min(record_count * per_tail,
                  2 * payload_bytes + record_count * 65536,
                  payload_bytes + record_count * (staging_growth_step(bounds.max_spill_bytes) - 1))
    total = retained + scratch
    if total >= 2**63 or total > bounds.max_spill_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk segment/staging peak exceeds original spill storage')
    return total


def _fail(message):
    raise DataflowError('CORRUPT_ARTIFACT', message)


def _read(store, ref, bounds, *, frame_call=None, workspace_bytes=None, retained=0):
    if ref.media_type != SEGMENTS_MEDIA or ref.size_bytes > bounds.max_control_bytes:
        _fail('terminal segment index is invalid or exceeds its bound')
    if frame_call is None:
        frame_call = lambda function, *args, **kwargs: function(*args, **kwargs)
    from demiflow.execution.storage.streams import read_document
    from demiflow.execution.contracts.record_codec import decode_metadata
    def call(function, *args, **kwargs):
        def bounded(*, resident_bytes=None, retained=0):
            window = min(bounds.max_resident_bytes,
                         bounds.max_resident_bytes if workspace_bytes is None else workspace_bytes,
                         bounds.max_resident_bytes if resident_bytes is None else resident_bytes)
            return function(*args, **kwargs, resident_bytes=window, retained=retained + held)
        return frame_call(bounded)
    held = retained
    raw = frame_call(read_document, ref, store, bounds, _maximum=bounds.max_control_bytes,
                     _workspace_bytes=workspace_bytes, _metadata_retained=held)
    value = call(decode_metadata, raw, bounds)
    del raw
    # Validate child refs only after admitting the decoded page and its
    # temporary typed-reference workspace in the same caller window.
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    call(admit_workspace, 2 * metadata_bytes(value), bounds)
    return _validate_index(value, bounds)


def _validate_index(value, bounds):
    """Validate this exact index before either traversal follows its children."""
    if type(value) is not dict or set(value) != {'schema', 'height', 'rows', 'bytes', 'children'} or value['schema'] != SCHEMA:
        _fail('terminal segment index has an unknown shape')
    if any(type(value[k]) is not int or not 0 <= value[k] < 2**63 for k in ('height', 'rows', 'bytes')):
        _fail('terminal segment index counts must be nonnegative integers')
    if value['height'] > bounds.max_depth:
        _fail('terminal segment depth exceeds bound')
    if type(value['children']) is not list or not 1 <= len(value['children']) <= bounds.max_depth + 1:
        _fail('terminal forest fanout exceeds bound')
    for child in value['children']:
        ref = _ref(child)
        if ref.media_type != SEGMENTS_MEDIA:
            if ref.media_type not in _LEAF_MEDIA:
                _fail('terminal tree leaf must be a record segment')
            if child['height'] != 0 or child['bytes'] != ref.size_bytes:
                _fail('terminal segment size/height disagrees with its parent')
    if (sum(c['rows'] for c in value['children']) != value['rows']
            or sum(c['bytes'] for c in value['children']) != value['bytes']):
        _fail('terminal child totals disagree with their index')
    if value['height'] <= max(c['height'] for c in value['children']):
        _fail('terminal child depth is not decreasing')
    return value


def _entry(ref, *, rows, size, height):
    from demiflow.execution.contracts.dataflow_codec import validate_sink_reference
    validate_sink_reference(ref, what='terminal segment')
    if any(type(v) is not int or not 0 <= v < 2**63 for v in (rows, size, height)):
        raise DataflowError('INVALID_CONTRACT', 'terminal tree counters must be nonnegative int63')
    return {'ref': asdict(ref), 'rows': rows, 'bytes': size, 'height': height}


def inspect_record_index(store, ref, *, bounds):
    """Authenticate one RecordBlocks index and return its declared row count.

    A typed closure traversal must additionally authenticate its descendants
    before the index can become a durable recovery root.
    """
    if ref.media_type != SEGMENTS_MEDIA:
        _fail('record index requires the original terminal segment format')
    value = _read(store, ref, bounds)
    return value['rows']


def _ref(entry):
    if type(entry) is not dict or set(entry) != {'ref', 'rows', 'bytes', 'height'}:
        _fail('terminal tree entry has an unknown shape')
    if any(type(entry[k]) is not int or not 0 <= entry[k] < 2**63 for k in ('rows', 'bytes', 'height')):
        _fail('terminal tree entry counters are invalid')
    return ArtifactRef(**entry['ref'])


def segment_traversal_workspace_bound(*, max_depth, bounds):
    """Bound one closed segment page and its DFS stack, without loading roots.

    max_depth is the caller's proved tree depth, within bounds.max_depth. The
    returned bytes describe the worst structure, not a minimum allocation for
    every traversal. A caller can instead use tree_refs' incremental admission
    in its original frame/control/resident window; small pages need not retain
    every possible largest page and stack at once.
    """
    from demiflow.execution.contracts.record_codec import metadata_structure_bound, json_encoding_shape
    if type(max_depth) is not int or not 0 <= max_depth <= bounds.max_depth:
        raise DataflowError('INVALID_CONTRACT', 'Traversal depth exceeds original bound')
    # Match the existing ArtifactRef and segment-index closed field limits.
    ref = dict(digest='f' * 64, size_bytes=2**63 - 1, store_id='s' * 128,
               key='\U0010ffff' * 1024, media_type='\U0010ffff' * 256)
    entry = dict(ref=ref, rows=2**63 - 1, bytes=2**63 - 1, height=max_depth)
    page = dict(schema=SCHEMA, height=max_depth, rows=2**63 - 1, bytes=2**63 - 1,
                children=[entry] * max(2, max_depth + 1))
    tree, encoded, _ = json_encoding_shape(page)
    encoded = min(bounds.max_control_bytes, 3 * encoded)
    # Alias-free bound: each decoded page and ancestor key can be distinct.
    entry_bytes = metadata_structure_bound(entry)
    stack = (2 * max_depth + 2) * (entry_bytes + 512 + (max_depth + 1) * 5120)
    return stack + max(4 * encoded + 512, 2 * metadata_structure_bound(page) + 4 * encoded, tree) + 4096


def tree_refs(store, root, bounds, *, leaves_only=False, frame_call=None, on_retained=None,
              row_range=None, with_offsets=False, workspace_bytes=None):
    """Authenticate a bounded DFS using the caller's control/resident window.

    workspace_bytes narrows that original window; it never raises max_state_bytes
    or grants an account. frame_call admits every allocation with caller holdings.
    """
    # max_control_bytes limits the encoded page, checked by _read; decoded
    # Python metadata and the live DFS stack spend the original resident grant.
    # Equating those byte categories creates a new minimum control/state size.
    maximum = bounds.max_resident_bytes
    if workspace_bytes is None:
        workspace_bytes = maximum
    if type(workspace_bytes) is not int or not 0 < workspace_bytes <= maximum:
        raise DataflowError('BUDGET_EXCEEDED', 'Traversal workspace exceeds original control/resident window')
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
            if expected is not None and ref.media_type not in _LEAF_MEDIA:
                _fail('terminal tree leaf must be a record segment')
            if expected is not None and (expected['height'] != 0 or expected['bytes'] != ref.size_bytes):
                _fail('terminal segment size/height disagrees with its parent')
            if with_offsets and expected is None:
                _fail("range source requires an indexed row count")
            yield (ref, offset, expected["rows"]) if with_offsets else ref
            continue
        from demiflow.execution.contracts.record_codec import metadata_bytes
        held = metadata_bytes((stack, ref, expected, ancestors, offset))
        node = _read(store, ref, bounds, frame_call=frame_call,
                     workspace_bytes=workspace_bytes, retained=held if on_retained is None else 0)
        if expected is not None and any(node[k] != expected[k] for k in ('rows', 'bytes', 'height')):
            _fail('terminal index counters disagree with its parent')
        children = node['children']
        if expected is not None and len(children) != 2:
            _fail('terminal internal node must be binary')
        from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace
        # Reserve the actual live tree plus child entries and copied ancestor
        # sets before constructing the traversal's next stack slice.
        current = metadata_bytes((stack, node, ancestors, ref, expected, offset))
        growth = len(children) * (512 + 128 * (len(ancestors) + 1))
        if current + growth > workspace_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal traversal metadata exceeds its original window')
        if frame_call is None:
            admit_workspace(current + growth, bounds)
        else:
            # on_retained already charged the existing stack in this frame.
            # Admit only the page/growth which coexist with that holding.
            frame_call(admit_workspace, current + growth - (held if on_retained is not None else 0), bounds)
        position = offset + node["rows"]
        for child in reversed(children):
            position -= child["rows"]
            stack.append((_ref(child), child, ancestors | {key}, position))
        del node, children, child
        if on_retained is not None:
            on_retained(metadata_bytes((stack, ref, expected, ancestors, offset, key, position)))
        if not leaves_only:
            yield ref


def segment_refs(store, root, bounds, *, frame_call=None, on_retained=None, workspace_bytes=None):
    try:
        yield from tree_refs(store, root, bounds, leaves_only=True,
                            frame_call=frame_call, on_retained=on_retained, workspace_bytes=workspace_bytes)
    finally:
        if on_retained is not None:
            on_retained(0)


def range_segments(store, root, bounds, *, start, end, frame_call=None, on_retained=None, workspace_bytes=None):
    """Seek a literal source by original row counts, skipping disjoint subtrees."""
    if type(start) is not int or type(end) is not int or not 0 <= start <= end < 2**63:
        _fail('segment range must be nonnegative and ordered')
    try:
        if start != end:
            yield from tree_refs(store, root, bounds, leaves_only=True,
                frame_call=frame_call, on_retained=on_retained,
                row_range=(start, end), with_offsets=True, workspace_bytes=workspace_bytes)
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
    if type(root.size_bytes) is not int or not 0 <= root.size_bytes < 2**63:
        _fail('terminal block byte count exceeds int63')
    return None, root.size_bytes


def _borrow_block_method(method):
    """A child forest borrows its blocks' meter, without a lifetime cycle."""
    from types import MethodType
    if type(method) is not MethodType or not isinstance(method.__self__, RecordBlocks):
        return method
    from weakref import WeakMethod
    reference = WeakMethod(method)
    def invoke(*args, **kwargs):
        callback = reference()
        if callback is None:
            raise DataflowError('FENCED', 'Original block accounting owner has actually exited')
        return callback(*args, **kwargs)
    return invoke


class SegmentForest:
    def __init__(self, store, bounds, *, frame_call=None, metadata_context=None):
        self.store, self.bounds = store, bounds
        self._frame_call = _borrow_block_method(frame_call)
        self._metadata_context = _borrow_block_method(metadata_context)
        self.roots = []
        self.rows = self.bytes = 0
        self._sealed = None
        self._revision = 0

    def metadata_facts(self, *, bounds):
        """Return frozen revision, root count and retained bytes without a copy.

        This observation of the existing forest grants no storage or memory.
        The caller must charge its tiny snapshot in the original frame account.
        """
        from types import MappingProxyType
        from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace
        if bounds != self.bounds:
            raise DataflowError('INVALID_CONTRACT', 'Forest facts require original bounds')
        admit_workspace(512, bounds)
        return MappingProxyType(dict(revision=self._revision, root_count=len(self.roots),
                                     metadata_bytes=metadata_bytes(self.roots)))

    def snapshot_state(self):
        """Freeze bounded roots/counts/seal without I/O; caller retains its charge.

        The original frame owner admits the copy while the live forest remains
        held. The returned mapping and nested entries are immutable local state,
        not a new durable root or permission to use another allocation scope.
        """
        from types import MappingProxyType
        self._admit_state_copy(len(self.roots))
        state = self._validated_state(dict(roots=self.roots, rows=self.rows,
                                           bytes=self.bytes, sealed=self._sealed))
        return MappingProxyType(dict(roots=tuple(MappingProxyType(dict(entry,
            ref=MappingProxyType(entry['ref']))) for entry in state['roots']),
            rows=state['rows'], bytes=state['bytes'], sealed=state['sealed']))

    def _admit_state_copy(self, count):
        from demiflow.execution.contracts.record_codec import admit_workspace
        if type(count) is not int or not 0 <= count <= self.bounds.max_depth + 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Forest snapshot exceeds original depth')
        charge = 1024 + 4096 * count
        if charge > self.bounds.max_state_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Forest snapshot exceeds original state window')
        call = self._frame_call or (lambda function, *args: function(*args))
        call(admit_workspace, charge, self.bounds)

    def _validated_state(self, state):
        from demiflow.execution.contracts.dataflow_codec import validate_sink_reference
        if (not isinstance(state, Mapping) or set(state) != {'roots', 'rows', 'bytes', 'sealed'}
                or not isinstance(state['roots'], (list, tuple))):
            _fail('Forest snapshot has an unknown shape')
        self._admit_state_copy(len(state['roots']))
        if (any(type(state[k]) is not int or not 0 <= state[k] < 2**63 for k in ('rows', 'bytes'))
                or state['rows'] > self.bounds.max_output_rows or state['bytes'] > self.bounds.max_spill_bytes):
            _fail('Forest snapshot counters exceed original bounds')
        roots = []
        for value in state['roots']:
            if (not isinstance(value, Mapping) or set(value) != {'ref','rows','bytes','height'}
                    or not isinstance(value['ref'], Mapping)):
                _fail('Forest snapshot root has an unknown shape')
            try:
                ref = ArtifactRef(**value['ref'])
                validate_sink_reference(ref, what='forest snapshot')
            except (TypeError, ValueError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Forest snapshot reference is invalid') from exc
            entry = _entry(ref, rows=value['rows'], size=value['bytes'], height=value['height'])
            if (ref.store_id != self.store.store_id or entry['height'] > self.bounds.max_depth
                    or ref.media_type not in (*_LEAF_MEDIA, SEGMENTS_MEDIA)
                    or (ref.media_type != SEGMENTS_MEDIA and (entry['height'] != 0 or entry['bytes'] != ref.size_bytes))):
                _fail('Forest snapshot root differs from original store or format')
            roots.append(entry)
        if (sum(e['rows'] for e in roots) != state['rows']
                or sum(e['bytes'] for e in roots) != state['bytes']):
            _fail('Forest snapshot totals differ from its roots')
        sealed = state['sealed']
        if sealed is not None:
            validate_sink_reference(sealed, what='forest snapshot seal')
            if sealed.store_id != self.store.store_id:
                _fail('Forest snapshot seal belongs to another store')
            if sealed.media_type == SEGMENTS_MEDIA:
                if not roots:
                    _fail('Empty forest cannot have an index seal')
                value = dict(schema=SCHEMA, height=1 + max(e['height'] for e in roots),
                             rows=state['rows'], bytes=state['bytes'], children=roots)
                _validate_index(value, self.bounds)
                from demiflow.execution.contracts.record_codec import json_encoding_shape, admit_workspace
                import hashlib
                call = self._frame_call or (lambda function, *args, **kwargs: function(*args, **kwargs))
                resident, size, _ = json_encoding_shape(value, max_bytes=self.bounds.max_control_bytes)
                # Historical indexes use ensure_ascii=True. UTF-8 sizing may
                # understate escaped non-ASCII keys by up to three times.
                if any(not entry['ref']['key'].isascii() for entry in roots):
                    size *= 3
                call(admit_workspace, resident + 2 * size + 512, self.bounds)
                raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
                if len(raw) != sealed.size_bytes or hashlib.sha256(raw).hexdigest() != sealed.digest:
                    _fail('Forest snapshot seal differs from its exact roots')
            elif roots:
                if len(roots) != 1 or sealed != _ref(roots[0]):
                    _fail('Forest snapshot leaf seal differs from its root')
            elif (sealed.media_type != RECORDS_MEDIA or sealed.size_bytes != 0
                    or sealed.digest != 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'):
                _fail('Empty forest seal is not the original empty Record leaf')
        return dict(roots=roots, rows=state['rows'], bytes=state['bytes'], sealed=sealed)

    def restore_state(self, state):
        """Restore a frozen local projection into a new empty original forest.

        Validate before mutation; no I/O, scope creation or new storage authority.
        Sealed indexes must match the exact canonical metadata and original refs.
        """
        if self.roots or self.rows or self.bytes or self._sealed is not None:
            raise DataflowError('INVALID_CONTRACT', 'Forest state restore requires a new empty forest')
        value = self._validated_state(state)
        self.roots, self.rows, self.bytes, self._sealed = (value[k] for k in ('roots','rows','bytes','sealed'))
        self._revision += 1

    def restore(self, ref, *, rows, size):
        _entry(ref, rows=rows, size=size, height=0)
        if ref.media_type == SEGMENTS_MEDIA:
            node = _read(self.store, ref, self.bounds, frame_call=self._frame_call)
            if node['rows'] != rows or node['bytes'] != size:
                _fail('restored terminal index differs from its manifest')
            # Full integrity is checked before exposing historical records.
            self.roots = node['children']
        else:
            if (ref.media_type not in _LEAF_MEDIA
                    or ref.size_bytes != size):
                _fail('restored terminal leaf differs from its manifest')
            self.roots = [_entry(ref, rows=rows, size=size, height=0)]
        self.rows, self.bytes, self._sealed = rows, size, ref
        self._revision += 1

    def _put(self, children):
        if type(children) is not list or not 1 <= len(children) <= self.bounds.max_depth + 1:
            raise DataflowError('INVALID_CONTRACT', 'terminal index children exceed their original bound')
        for child in children:
            _ref(child)
        # Both the committed roots and candidate children stay live throughout
        # construction, encoding and store.put.
        with self._metadata_context(children) if self._metadata_context is not None else nullcontext():
            if self._metadata_context is not None:
                from demiflow.execution.contracts.record_codec import admit_workspace
                self._frame_call(admit_workspace, 768, self.bounds)
            value = {'schema': SCHEMA, 'height': 1 + max(c['height'] for c in children),
                     'rows': sum(c['rows'] for c in children),
                     'bytes': sum(c['bytes'] for c in children), 'children': children}
            if any(not 0 <= value[k] < 2**63 for k in ('height', 'rows', 'bytes')):
                raise DataflowError('INVALID_CONTRACT', 'terminal index counters exceed int63')
            if value['height'] > self.bounds.max_depth:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal segment index depth exceeds bound')
            with self._metadata_context(value) if self._metadata_context is not None else nullcontext():
                from demiflow.execution.contracts.record_codec import json_encoding_shape, admit_workspace
                resident, size, _ = json_encoding_shape(value, max_bytes=self.bounds.max_control_bytes)
                if any(not entry['ref']['key'].isascii() for entry in children):
                    size *= 3  # Preserve original ASCII-escaped index bytes.
                if self._metadata_context is not None:
                    resident = 0  # Count the joint tree, including aliased roots, once.
                call = self._frame_call or (lambda function, *args: function(*args))
                call(admit_workspace, resident + 2 * size + 512, self.bounds)
                raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
                if len(raw) > self.bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Segment index exceeds its original control bound')
                ref = self.store.put(iter([raw]), max_bytes=len(raw), media_type=SEGMENTS_MEDIA,
                    **_publication_operation(self.store, hashlib.sha256(raw).hexdigest(), SEGMENTS_MEDIA))
                del raw
                if self._metadata_context is not None:
                    self._frame_call(admit_workspace, 1024, self.bounds)
                return _entry(ref, rows=value['rows'], size=value['bytes'], height=value['height'])

    def append(self, ref, *, rows, coalesce=False):
        """Append a held leaf, optionally batching equal-height index entries."""
        if ref.media_type not in _LEAF_MEDIA:
            raise DataflowError('INVALID_CONTRACT', 'terminal append requires a direct record or Arrow leaf')
        if (type(rows) is not int or not 0 <= rows < 2**63
                or type(ref.size_bytes) is not int or not 0 <= ref.size_bytes < 2**63
                or self.rows + rows >= 2**63 or self.bytes + ref.size_bytes >= 2**63):
            raise DataflowError('INVALID_CONTRACT', 'terminal segment counters exceed int63')
        entry = _entry(ref, rows=rows, size=ref.size_bytes, height=0)
        # Keep the original readable prefix until every new index is durable.
        # Failed writes remain under their original artifact producer owner.
        roots = list(self.roots)
        with self._metadata_context(roots) if self._metadata_context is not None else nullcontext():
            if coalesce:
                # A bounded checkpoint window already owns all its leaves.
                # Keep their references in the original root allowance and
                # publish one index at seal instead of one per binary merge.
                if len(roots) >= self.bounds.max_depth + 1:
                    # Only the forest's root may have many children. Fold a
                    # full page into the original binary internal-node format
                    # so historical readers and depth proofs remain valid.
                    compact = []
                    with self._metadata_context(compact) if self._metadata_context is not None else nullcontext():
                        for child in roots:
                            while compact and compact[-1]['height'] == child['height']:
                                child = self._put([compact.pop(), child])
                            compact.append(child)
                    roots = compact
            else:
                while roots and roots[-1]['height'] == entry['height']:
                    entry = self._put([roots.pop(), entry])
            roots.append(entry)
            if len(roots) > self.bounds.max_depth + 1:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal forest root count exceeds bound')
        self.roots = roots
        self.rows += rows
        self.bytes += ref.size_bytes
        self._sealed = None
        self._revision += 1

    def seal(self, *, allow_leaf=False):
        if any(type(v) is not int or not 0 <= v < 2**63 for v in (self.rows, self.bytes)):
            raise DataflowError('INVALID_CONTRACT', 'terminal forest counters exceed int63')
        if self._sealed is not None:
            return self._sealed
        if not self.roots:
            ref = self.store.put(iter(()), max_bytes=1, media_type=RECORDS_MEDIA,
                **_publication_operation(self.store, 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', RECORDS_MEDIA))
            self._sealed = ref
        elif allow_leaf and len(self.roots) == 1 and self.roots[0]['height'] == 0:
            self._sealed = _ref(self.roots[0])
        else:
            self._sealed = _ref(self._put(self.roots))
        self._revision += 1
        return self._sealed


class _NativeBatchState:
    def __init__(self, batch, bound, retained, facts):
        import threading
        self.batch, self.size, self.retained = batch, bound['storage_bytes'], retained
        self.bound, self.facts = bound, facts
        self.rows = batch.num_rows
        self.owners, self.readers = 1, 0
        self.lock = threading.RLock()

    def release(self):
        if not self.owners and not self.readers:
            self.batch = None
            self.facts = None


class _NativeBatchHold:
    """One local borrow of the same immutable parent; no copied Arrow body."""
    def __init__(self, state, changed=None):
        import uuid
        self.state, self.closed = state, False
        self.hold_id = uuid.uuid4().hex
        self.readers = 0
        self.changed = changed

    @property
    def live(self):
        return not self.closed or bool(self.readers)

    def _changed(self):
        if self.changed is not None:
            self.changed(self)

    def fork(self, changed=None):
        with self.state.lock:
            if self.closed or self.state.batch is None:
                raise DataflowError('FENCED', 'Native prefix holder has closed')
            self.state.owners += 1
            result = _NativeBatchHold(self.state, changed)
        try:
            self._changed()
        except BaseException:
            with self.state.lock:
                self.state.owners -= 1
                result.closed = True
                self.state.release()
            raise
        return result

    @contextmanager
    def borrow(self):
        state = self.state
        with state.lock:
            if self.closed or state.batch is None:
                raise DataflowError('FENCED', 'Native prefix holder has closed')
            state.readers += 1
            self.readers += 1
            batch = state.batch
        try:
            yield batch
        finally:
            del batch
            with state.lock:
                state.readers -= 1
                self.readers -= 1
                state.release()
                changed = self.closed and not self.readers
            if changed:
                self._changed()

    def close(self):
        with self.state.lock:
            changed = not self.closed
            if changed:
                self.closed = True
                self.state.owners -= 1
                self.state.release()
        if changed:
            self._changed()


class RecordBlocks:
    """At most one scratch FD is open; block switches seal only new tail bytes."""
    def __init__(self, store, bounds, partition_id, *, assignment=None, check_stop, partitioned=True, budget=None, frame_call=None,
                 coalesce_allowed=None, metadata_accounted=False, reconcile_tail=False, promote_tail=False):
        self.store, self.bounds = store, bounds
        self.assignment, self.check_stop = assignment, check_stop
        self.partition_id, self.partitioned = partition_id, partitioned
        self._reference_only = False
        self._workspace_limit = None
        self._frame_call = frame_call
        self._coalesce_allowed = coalesce_allowed
        if any(type(value) is not bool for value in (metadata_accounted, reconcile_tail, promote_tail)):
            raise DataflowError('INVALID_CONTRACT', 'Block workspace and tail ownership must be explicit booleans')
        self._metadata_accounted, self._reconcile_tail = metadata_accounted, reconcile_tail
        self._promote_tail = promote_tail
        self._pending_resident = 0
        self._metadata_owners = []
        self._native_pending = []
        self._native_holds = {}
        self._native_revision = 0
        self._native_wakeup = None
        self._native_account = None
        self._metadata_revision = 0
        self._cached_metadata_revision = -1
        self._cached_metadata_bytes = 0
        self.columns = None
        stages = getattr(assignment, 'stages', ())
        granted = min(self.bounds.max_resident_bytes,
                      stage_resident_bytes(assignment) or self.bounds.max_resident_bytes)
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
            self._workspace_limit = granted
            self._metadata_limit = min(self.bounds.max_state_bytes, granted)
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
        self._tail_put_operation = None
        self._tail_materials = False
        self._tail_appended = False
        self._tail_close_failed = False
        self._append_failed = False
        self._coalesce_indices = False
        self._resident_projection = _ResidentProjection(self, bounds, self._resident_values)
        if not metadata_accounted and self._workspace_limit is None:
            # A source spool is absent from the runner's live terminal table.
            # Its own metadata must be added to the same frame owner, not
            # subtracted merely because a frame callback was supplied.
            self._workspace_limit = min(bounds.max_resident_bytes, granted)

    @property
    def has_open_tail(self) -> bool:
        """Whether this owner still holds an unclosed ordinary tail."""
        return self._tail is not None

    def bind_frame_accounting(self, frame_call, *, metadata_accounted: bool):
        """Bind the original aggregate meter without granting more memory.

        True requires the caller already counts this object's retained bytes in
        that same live aggregate. None removes a callback only after temporary
        holders exit; remaining forest metadata falls back to local accounting.
        """
        if (frame_call is not None and not callable(frame_call)
                or type(metadata_accounted) is not bool
                or (metadata_accounted and frame_call is None)):
            raise DataflowError('INVALID_CONTRACT', 'Frame accounting needs an explicit original meter')
        if self._pending_resident or self._metadata_owners:
            raise DataflowError('CAPACITY_PENDING', 'Frame accounting cannot change during active borrowing')
        if frame_call is None and (self.has_open_tail or getattr(self, '_native_pending', ())):
            raise DataflowError('CAPACITY_PENDING', 'Frame accounting cannot detach live temporary holders')
        if not metadata_accounted and self._workspace_limit is None:
            self._workspace_limit = min(self.bounds.max_resident_bytes,
                stage_resident_bytes(self.assignment) or self.bounds.max_resident_bytes)
        self._frame_call, self._metadata_accounted = frame_call, metadata_accounted

    @property
    def retained_bytes(self):
        if self._workspace_limit is None:
            return 0  # Historical windows keep their original interpretation.
        if self._metadata_owners:
            # Borrowed lists may grow without changing their identity.
            return self._retained_metadata()
        if self._cached_metadata_revision != self._metadata_revision:
            self._cached_metadata_bytes = self._retained_metadata()
            self._cached_metadata_revision = self._metadata_revision
        return self._cached_metadata_bytes

    def _retained_metadata(self, extra=(), *, native=True):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        # The fixed charge covers each block/forest and its lookup/layout
        # containers. Count the actual variable trees in one traversal: a
        # restored manifest, its columns and forest leaves may alias strings.
        values = [self.columns, tuple(self._layouts), *self._metadata_owners, *extra]
        for tag, forest in self.blocks.values():
            values.extend((forest.roots, forest._sealed))
            if tag is not None:
                values.append(tag.occurrence_id)
        return (len(self.blocks) * 1024 + metadata_bytes(values)
                + (sum(hold.state.retained for hold in self._native_holds.values()) if native
                   else 512 * len(self._native_holds))
                + (512 if self._tail is not None else 0))

    @contextmanager
    def hold_metadata(self, value):
        with self._resident_projection.lock:
            if self._workspace_limit is None:
                yield
                return
            self._check_workspace(metadata=self._retained_metadata((value,)))
            self._resident_projection.admit(extra=metadata_bytes(value))
            self._metadata_owners.append(value)
            self._metadata_revision += 1
            self._resident_projection.changed()
            try:
                yield
            finally:
                self._metadata_owners.pop()
                self._metadata_revision += 1
                self._resident_projection.changed()


    @_resident_mutation
    def retain_columns(self, columns):
        if columns is not None and (not isinstance(columns, (list, tuple))
                                    or any(type(name) is not str for name in columns)
                                    or len(set(columns)) != len(columns)):
            raise DataflowError('INVALID_CONTRACT', 'Columns must be a sequence of string names')
        if self._workspace_limit is not None:
            self._check_workspace(metadata=self._retained_metadata((columns,)))
        self._resident_projection.admit(extra=metadata_bytes(columns))
        self.columns = None if columns is None else tuple(columns)
        self._metadata_revision += 1



    def _check_workspace(self, extra=0, *, metadata=None):
        if self._workspace_limit is None:
            return
        from demiflow.execution.contracts.record_codec import admit_workspace
        current = self.retained_bytes
        peak = (current if metadata is None else metadata) + self._pending_resident + extra
        if peak > self._workspace_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal index, row and scratch exceed sealed workspace',
                context={'required_bytes': peak, 'workspace_bytes': self._workspace_limit})
        if self._resident_projection.account is not None:
            # Metadata growth is admitted by its complete proposed snapshot.
            # Only transient work belongs in the parallel codec peak; charging
            # the retained proposal here as well would count it twice.
            transient = self._pending_resident + extra
            if transient:
                if self._frame_call is not None:
                    self._frame_call(admit_workspace, transient, self.bounds)
                else:
                    admit_workspace(transient, self.bounds, resident_bytes=stage_resident_bytes(self.assignment))
            return
        if self._frame_call is not None:
            # Replace the index already included by the shared frame owner;
            # peer buffers, queued commands and readers remain charged there.
            self._frame_call(admit_workspace, peak, self.bounds,
                             _frame_retained=-current if self._metadata_accounted or self._resident_projection.account is not None else 0)
        else:
            admit_workspace(peak, self.bounds, resident_bytes=stage_resident_bytes(self.assignment))

    def _admit_metadata(self, *, blocks=0, roots=0, account=True):
        if (type(blocks) is not int or not 0 <= blocks < 2**63
                or type(roots) is not int or not -2**63 < roots < 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Metadata deltas must be bounded integers')
        total_blocks = len(self.blocks) + blocks
        total_roots = sum(len(f.roots) for _, f in self.blocks.values()) + roots
        if (not 0 <= total_blocks <= self.bounds.max_partitions
                or not 0 <= total_roots <= total_blocks * (self.bounds.max_depth + 1)
                or any(len(f.roots) > self.bounds.max_depth + 1 for _, f in self.blocks.values())):
            raise DataflowError('BUDGET_EXCEEDED', 'terminal metadata count exceeds block/depth bounds')
        # Conservative managed-object charge, in addition to payload/scratch.
        used = (len(self.blocks) + blocks) * 1024
        used += (sum(len(f.roots) for _, f in self.blocks.values()) + roots) * 2048
        if used > self._metadata_limit:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal block index exceeds its admitted state window')
        self._check_workspace(metadata=self.retained_bytes + blocks * 1024 + max(0, roots) * 2048)
        if account and (blocks or roots > 0):
            self._resident_projection.admit(extra=blocks * 1280 + max(0, roots) * 2048)

    def _index_call(self, function, *args, _frame_retained=0, **kwargs):
        retained = self._pending_resident + _frame_retained
        if self._frame_call is not None:
            if not self._metadata_accounted and self._resident_projection.account is None:
                retained += self.retained_bytes
            return self._frame_call(function, *args, _frame_retained=retained, **kwargs)
        return function(*args, resident_bytes=stage_resident_bytes(self.assignment),
                        retained=retained + (0 if self._resident_projection.account is not None else self.retained_bytes), **kwargs)

    @_resident_mutation
    def _block(self, tag):
        if tag is not None and (type(tag) is not BlockPartition
                or type(tag.count) is not int or not 0 < tag.count <= min(self.bounds.max_partitions, 2**63 - 1)
                or type(tag.index) is not int or not 0 <= tag.index < tag.count):
            raise DataflowError('INVALID_CONTRACT', 'Invalid bounded logical block partition')
        key = (tag.occurrence_id, tag.index) if tag is not None else (self.partition_id, -1)
        if key not in self.blocks:
            if tag is not None and any(old is not None and old.occurrence_id == tag.occurrence_id
                                       and old.count != tag.count for old, _ in self.blocks.values()):
                raise DataflowError('INVALID_CONTRACT', 'logical block count changed within an action')
            if len(self.blocks) >= self.bounds.max_partitions:
                raise DataflowError('BUDGET_EXCEEDED', 'terminal logical blocks exceed max_partitions')
            self._admit_metadata(blocks=1)
            self._metadata_revision += 1
            self.blocks[key] = (tag, SegmentForest(self.store, self.bounds,
                frame_call=self._index_call if self._workspace_limit is not None else None,
                metadata_context=self.hold_metadata if self._workspace_limit is not None else None))
        elif self.blocks[key][0] != tag:
            raise DataflowError('INVALID_CONTRACT', 'logical block count changed within an action')
        return key

    def bind_native_wakeup(self, wakeup):
        """Bind the existing instance wakeup for actual local holding changes."""
        if wakeup is not None and not callable(wakeup):
            raise DataflowError('INVALID_CONTRACT', 'Native wakeup must be callable')
        self._native_wakeup = wakeup
        self._resident_projection.wakeup = wakeup

    def bind_native_accounting(self, account, *, bounds):
        """Bind account(owner, snapshot) to the original physical FrameWorkspace.

        The callback admits additions before exposure and observes removals
        after actual release. It owns the cross-owner span union; this store
        grants no new budget. Binding also submits the current finite snapshot.
        """
        if bounds != self.bounds or not callable(account):
            raise DataflowError('INVALID_CONTRACT', 'Native account requires original bounds and callback')
        self._resident_projection.bind(account)
        self._native_account = account

    def _resident_values(self):
        # Only14-owned ordinary metadata is here. Native parent/layout lives
        # exclusively in16 facts; temporary codec/row peaks remain in the
        # original frame_call rather than being invented as retained state.
        values = []
        for key, hold in self._native_holds.items():
            with hold.state.lock:
                if hold.live and hold.state.facts is not None:
                    values.append((key, hold.state.facts))
        return tuple(values), self._retained_metadata(native=False)

    def _admit_native_hold(self, hold):
        self._resident_projection.admit(extra=512,
            additions=((hold.hold_id, hold.state.facts),))

    def _native_changed(self, hold):
        with self._resident_projection.lock:
            if hold.live:
                self._native_holds[hold.hold_id] = hold
            else:
                self._native_holds.pop(hold.hold_id, None)
            self._native_revision += 1
            self._metadata_revision += 1
            self._resident_projection.changed(force=True)
            if self._native_wakeup is not None:
                self._native_wakeup()


    def native_holdings(self, *, bounds):
        """Return the complete same-revision native/residual resident snapshot.

        Old externally retained snapshots keep their actual original parents
        and projection metadata charged until the last pin leaves. Repeated
        sampling of unchanged state reuses the immutable current projection.
        """
        if bounds != self.bounds:
            raise DataflowError('INVALID_CONTRACT', 'Native facts require original bounds')
        return self._resident_projection.sample()

    @_resident_mutation
    def append_arrow_batch(self, batch, *, durable=True):
        """Append one native batch using the codec's complete fixed IPC proof.

        durable=False retains the full parent without body encoding or I/O;
        capture forks that prefix. Saving uses the same proof and settles actual
        encoded bytes. Failure preserves the original pending holding.
        """
        import pyarrow as pa
        from dataclasses import replace
        from demiflow.execution.contracts.buffer_layout import native_ipc_storage_bound, native_buffer_holding_facts
        if type(durable) is not bool or not isinstance(batch, pa.RecordBatch):
            raise DataflowError('INVALID_CONTRACT', 'Native append requires a batch and explicit durability')
        if self._append_failed:
            raise DataflowError('FENCED', 'terminal tail requires recovery after a partial append')
        if not durable and self._workspace_limit is None:
            raise DataflowError('INVALID_CONTRACT', 'Native pending requires an original bounded aggregate workspace')
        if not durable and self.has_open_tail:
            raise DataflowError('CAPACITY_PENDING', 'Native memory append waits for the earlier Record tail')
        # Let the original aggregate meter narrow the codec's own pre-sizing
        # admissions, before Arrow performs metadata or offset normalization.
        def query(*, resident_bytes=None, retained=0):
            free = min(self._workspace_limit or self.bounds.max_resident_bytes,
                       self.bounds.max_resident_bytes if resident_bytes is None else resident_bytes) - retained
            if free <= 0:
                raise DataflowError('BUDGET_EXCEEDED', 'Native sizing exhausted original frame')
            narrowed = replace(self.bounds, max_resident_bytes=free)
            proof = native_ipc_storage_bound(batch, bounds=self.bounds,
                resident_bytes=min(self._workspace_limit or self.bounds.max_resident_bytes,
                    self.bounds.max_resident_bytes if resident_bytes is None else resident_bytes),
                retained=retained)
            facts = native_buffer_holding_facts(batch, bounds=narrowed)
            from demiflow.execution.contracts.source_native import source_rows_metadata
            metadata_room = free - facts.backing_bytes - facts.layout_bytes
            if metadata_room <= 0:
                raise DataflowError('BUDGET_EXCEEDED', 'Source identity validation has no original workspace')
            source_rows_metadata(batch, bounds=replace(narrowed, max_resident_bytes=metadata_room))
            return proof, facts
        bound, facts = self._index_call(query)
        if bound is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Native batch has no fixed IPC format proof')
        size, rows = bound['storage_bytes'], batch.num_rows
        # 16 already admitted sizing, including the original native basis,
        # before Arrow allocated. An opaque second admission loses that basis.
        retained = facts.backing_bytes + facts.layout_bytes + 512
        if (any(type(v) is not int or not 0 <= v < 2**63 for v in (rows, size, self.rows + rows, self.bytes + size))
                or size > self.bounds.max_batch_bytes or self.rows + rows > self.bounds.max_output_rows
                or self.bytes + size > self.bounds.max_spill_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'terminal Arrow batch exceeds output allowance')
        if not durable:
            if len(self._native_pending) >= self.bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Native pending batches exceed original event bound')
            key = (self.partition_id, -1)
            fresh = key not in self.blocks
            # The empty forest and the native pin are one admission. Rejecting
            # the batch must not leave an otherwise invisible new block behind.
            if fresh:
                self._admit_metadata(blocks=1, account=False)
            self._check_workspace(retained + (1280 if fresh else 0))
            hold = _NativeBatchHold(_NativeBatchState(batch, bound, retained, facts))
            try:
                self._resident_projection.admit(extra=512 + (1280 if fresh else 0),
                    additions=((hold.hold_id, facts),))
            except BaseException:
                hold.close()
                raise
            if fresh:
                self.blocks[key] = (None, SegmentForest(self.store, self.bounds,
                    frame_call=self._index_call, metadata_context=self.hold_metadata))
                self._metadata_revision += 1
            hold.changed = self._native_changed
            self._native_pending.append(hold)
            self.rows += rows
            self.bytes += size
            self._native_changed(hold)
            return None
        self.flush()
        key = self._block(None)
        self._admit_metadata(roots=1)
        if self._resident_projection.account is None:
            self._check_workspace(bound['save_workspace_bytes'])
        ref = self._put_native_batch(batch, bound)
        self.blocks[key][1].append(ref, rows=rows)
        self._metadata_revision += 1
        self.rows += rows
        self.bytes += ref.size_bytes
        return ref

    def _put_native_batch(self, batch, bound):
        import hashlib
        import pyarrow as pa
        from demiflow.execution.contracts.native_ipc import native_ipc_write_options
        if self._resident_projection.account is not None:
            from demiflow.execution.contracts.native_ipc import admit_native_ipc_save
            self._index_call(admit_native_ipc_save, batch, bound, bounds=self.bounds)
        if hashlib.sha256(batch.schema.serialize()).hexdigest() != bound['schema_digest']:
            raise DataflowError('FENCED', 'Native prefix schema changed after its size proof')
        size = bound['storage_bytes']
        encoded = pa.allocate_buffer(size)
        with pa.FixedSizeBufferWriter(encoded) as stream:
            with pa.ipc.new_stream(stream, batch.schema, options=native_ipc_write_options()) as writer:
                writer.write_batch(batch)
            actual = stream.tell()
            if not 0 <= actual <= size:
                raise DataflowError('CORRUPT_ARTIFACT', 'Native encoding exceeded its complete stream proof')
        chunks = (encoded.slice(start, min(65536, actual - start)).to_pybytes()
                  for start in range(0, actual, 65536))
        try:
            return self.store.put(chunks, max_bytes=actual, media_type=ARROW_STREAM_MEDIA,
                **_publication_operation(self.store, hashlib.sha256(memoryview(encoded)[:actual]).hexdigest(), ARROW_STREAM_MEDIA))
        finally:
            chunks.close()

    @_resident_mutation
    def _flush_native(self):
        while self._native_pending:
            hold = self._native_pending[0]
            self._admit_metadata(roots=1)
            # The proof includes this original parent/layout; the pending
            # owner already charges those bytes in retained_bytes. Other
            # parents, frozen metadata and encoder/output peaks still coexist.
            if self._resident_projection.account is None:
                extra = hold.state.bound['save_workspace_bytes'] - (hold.state.retained - 512)
                self._check_workspace(max(0, extra))
            with hold.borrow() as batch:
                ref = self._put_native_batch(batch, hold.state.bound)
                self.blocks[(self.partition_id, -1)][1].append(ref, rows=hold.state.rows)
            self.bytes -= hold.state.size - ref.size_bytes
            self._native_pending.pop(0)
            hold.close()
            self._metadata_revision += 1


    def append(self, record, raw):
        self.append_parts(record, iter((raw,)), size=len(raw))

    @_resident_mutation
    def append_frames_reference(self, reference, *, rows):
        """Append an already durable, externally held original frame block.

        The caller must keep its existing custody until the sealed index's
        typed closure takes over. This only builds an index; it does not pin,
        copy or confirm the frames. Ordinary tails are flushed in order.
        """
        if (self.partitioned or type(reference) is not ArtifactRef
                or reference.media_type != RECORD_FRAMES_MEDIA_TYPE
                or type(rows) is not int or not 0 < rows <= self.bounds.max_pending_events
                or self.rows + rows >= 2**63 or self.bytes + reference.size_bytes >= 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Borrowed frames require a bounded unpartitioned block')
        self.check_stop()
        self._coalesce_indices = True
        self.flush()
        key = self._block(None)
        forest = self.blocks[key][1]
        self._admit_metadata(roots=int(len(forest.roots) < self.bounds.max_depth + 1))
        try:
            forest.append(reference, rows=rows, coalesce=True)
        except BaseException:
            self._append_failed = True
            raise
        self.rows += rows
        self.bytes += reference.size_bytes
        self._metadata_revision += 1

    @_resident_mutation
    def append_parts(self, record, chunks, *, size):
        failure = None
        try:
            if type(size) is not int or not 0 < size < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'Record frame size must be a positive int63')
            if self._append_failed:
                raise DataflowError('FENCED', 'terminal tail requires recovery after a partial append')
            if self._tail_appended:
                self.flush()
            if self._workspace_limit is not None:
                from demiflow.execution.contracts.record_codec import _typed_shape, record_material_resident_bytes
                # The producer can already own a live read lease or encoded
                # frame when preflight fails. Keep every exit inside cleanup.
                native = _typed_shape(record.inline, self.bounds.max_row_bytes)[1] if record.inline is not None else 0
                self._pending_resident = native + record_material_resident_bytes(record) + size + 4096
            self._flush_native()
            self._append_parts(record, chunks, size=size)
        except BaseException as exc:
            failure = exc
            raise
        finally:
            self._pending_resident = 0
            try:
                close = getattr(chunks, 'close', None)
                if close is not None:
                    close()
            except BaseException as cleanup:
                if failure is None:
                    raise
                failure.add_note('Record frame cleanup also failed: ' + str(cleanup))

    def _append_parts(self, record, chunks, *, size):
        if (self.rows + 1 >= 2**63 or self.bytes + size >= 2**63
                or self._tail_rows + 1 >= 2**63 or self._tail_bytes + size >= 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Record block counters exceed int63')
        if self.bytes + size > self.bounds.max_spill_bytes or self.rows >= self.bounds.max_output_rows:
            raise DataflowError('BUDGET_EXCEEDED', 'terminal output exceeds disk/row budget')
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
            for index in range(tag.count):
                self._block(BlockPartition(tag.occurrence_id, index, tag.count))
            self._layouts.add((tag.occurrence_id, tag.count))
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
            self._resident_projection.admit(extra=512)
            self._tail = ScratchStream(self.store, max_bytes=self.bounds.max_spill_bytes,
                max_io_bytes=self.bounds.max_row_bytes + self.bounds.max_control_bytes)
        from demiflow.execution.contracts.record_codec import coalesce_frame_parts
        joined = (coalesce_frame_parts(chunks, record, self.bounds, size=size,
                    max_write_bytes=self._tail._io, admit=self._coalescing_fits)
                  if self._coalesce_allowed is None or self._coalesce_allowed() else None)
        written = 0
        try:
            if joined is not None:
                try:
                    self._tail.write(joined)
                    written = len(joined)
                finally:
                    del joined
            else:
                for raw in chunks:
                    if written + len(raw) > size:
                        raise DataflowError('CORRUPT_ARTIFACT', 'record frame exceeds measured size')
                    self._tail.write(raw)
                    written += len(raw)
            if written != size:
                raise DataflowError('CORRUPT_ARTIFACT', 'record frame differs from measured size')
        except BaseException:
            # A syscall may have written bytes before raising. This tail can
            # only be cleaned up, never published as a complete Record prefix.
            self._append_failed = True
            raise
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
                peak - self.retained_bytes if self._metadata_accounted or self._resident_projection.account is not None else peak, self.bounds)
        return peak <= resident_limit(self.bounds, stage_resident_bytes(self.assignment))

    @_resident_mutation
    def flush(self):
        if self._append_failed:
            raise DataflowError('FENCED', 'terminal tail requires recovery after a partial append')
        self._flush_native()
        if self._tail is None:
            return
        if self._tail_close_failed:
            raise DataflowError('CAPACITY_PENDING', 'terminal tail settlement requires original staging recovery')
        if self._tail_appended:
            self._close_flushed_tail()
            return
        forest = self.blocks[self._tail_key][1]
        height, merged = 0, 0
        for entry in reversed(forest.roots):
            if entry['height'] != height:
                break
            height, merged = height + 1, merged + 1
        self._admit_metadata(roots=(int(len(forest.roots) < self.bounds.max_depth + 1)
                                  if self._coalesce_indices else 1-merged))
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
        if self._promote_tail and isinstance(stream, ScratchStream):
            try:
                ref = stream.promote(media_type=media, chunk_bytes=chunk_bytes)
            except BaseException:
                self._append_failed = True
                raise
        else:
            options = {}
            if getattr(self.store, '_kernel_scope', None) is not None:
                if self._tail_put_operation is None:
                    self._tail_put_operation = self.store._staging_operation()
                options['operation_id'] = self._tail_put_operation
            ref = self.store.put(chunks(), max_bytes=max(1, self._tail_bytes), media_type=media, **options)
        self._metadata_revision += 1
        self.blocks[self._tail_key][1].append(ref, rows=self._tail_rows, coalesce=self._coalesce_indices)
        self._tail_appended = True
        self._close_flushed_tail()

    @_resident_mutation
    def _close_flushed_tail(self):
        stream = self._tail
        try:
            if isinstance(stream, ScratchStream):
                # A capture retains the original charged inode until its last
                # reader leaves. Its reservation is never reported refunded.
                stream.close(reconcile=True)
            else:
                stream.close()  # Borrowed capture prefix, no writer authority.
        except BaseException:
            self._tail_close_failed = True
            raise
        self._tail = None
        self._tail_rows = self._tail_bytes = 0
        self._tail_put_operation = None
        self._tail_materials = False
        self._tail_appended = False



    @_resident_mutation
    def restore(self, manifest):
        from demiflow.execution.contracts.dataflow_codec import validate_sink_reference
        if type(manifest) is not dict:
            _fail('terminal restore requires an explicit manifest')
        from ..contracts.record_codec import metadata_bytes
        self._check_workspace(4 * metadata_bytes(manifest) + 4096)
        if 'partitions' in manifest:
            from ..outputs.manifests import validate_work_shape
            # 12 owns the versioned working projection; storage never guesses
            # a work format from cumulative/publication or anonymous JSON.
            validate_work_shape(manifest, bounds=self.bounds)
            parts = manifest['partitions']
            if type(parts) not in (list, tuple):
                _fail('terminal manifest partitions must be a sequence')
        elif set(manifest) <= {'data_ref', 'rows', 'bytes', 'block_partition'} and 'data_ref' in manifest:
            # Existing internal finite/source prefix carrier. Public combined
            # and publication manifests must be projected by their owner.
            parts = (manifest,)
        else:
            _fail('terminal restore requires work partitions or an explicit prefix')
        if len(parts) > self.bounds.max_partitions:
            raise DataflowError('BUDGET_EXCEEDED', 'restored block count exceeds bound')
        for name, maximum in (('rows', self.bounds.max_output_rows), ('bytes', self.bounds.max_spill_bytes)):
            value = manifest.get(name)
            if type(value) is not int or not 0 <= value <= min(maximum, 2**63 - 1):
                _fail('terminal manifest counters exceed their original bounds')
        columns = manifest.get('columns', self.columns)
        if columns is not None and (type(columns) not in (tuple, list)
                                    or any(type(name) is not str for name in columns)
                                    or len(set(columns)) != len(columns)):
            _fail('terminal manifest columns are invalid')
        blocks, layouts, counts = {}, set(), {}
        held = [columns, counts]
        with self.hold_metadata(manifest), self.hold_metadata(held):
            for part in parts:
                if type(part) is not dict or not {'data_ref', 'rows', 'bytes'} <= set(part):
                    _fail('terminal partition is missing its original counters or reference')
                raw_tag = part.get('block_partition')
                try:
                    tag = BlockPartition(**raw_tag) if raw_tag is not None else None
                    ref = ArtifactRef(**part['data_ref'])
                except (TypeError, ValueError) as exc:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Invalid terminal partition identity') from exc
                validate_sink_reference(ref, what='terminal restore')
                if tag is not None and (type(tag.count) is not int
                        or not 0 < tag.count <= min(self.bounds.max_partitions, 2**63 - 1)
                        or type(tag.index) is not int or not 0 <= tag.index < tag.count):
                    _fail('restored logical block partition exceeds bounds')
                key = (tag.occurrence_id, tag.index) if tag is not None else (self.partition_id, -1)
                if key in blocks:
                    _fail('terminal manifest repeats a logical block')
                if tag is not None:
                    if counts.setdefault(tag.occurrence_id, tag.count) != tag.count:
                        _fail('terminal manifest changes a logical block count')
                self._check_workspace((len(blocks) + 1) * 1024 + 2048)
                forest = SegmentForest(self.store, self.bounds, frame_call=self._index_call,
                                       metadata_context=self.hold_metadata)
                forest.restore(ref, rows=part['rows'], size=part['bytes'])
                blocks[key] = (tag, forest)
                held.extend((forest.roots, forest._sealed))
                if tag is not None:
                    layouts.add((tag.occurrence_id, tag.count))
                    held.append(tag.occurrence_id)
                self._check_workspace(len(blocks) * 1024)
            if (sum(f.rows for _, f in blocks.values()) != manifest['rows']
                    or sum(f.bytes for _, f in blocks.values()) != manifest['bytes']):
                _fail('terminal partition totals disagree with manifest')
            # No live state changes until the entire replacement is validated.
            layouts = {(occurrence, count) for occurrence, count in layouts
                       if all((occurrence, index) in blocks for index in range(count))}
            # The old forest is still live until close succeeds. Submit the
            # complete coexistence charge before replacing any original state.
            self._resident_projection.admit(extra=len(blocks) * 1024 + metadata_bytes(
                [columns, tuple(layouts), *held]))
            self.close()
            self._metadata_revision += 1
            self.blocks, self._layouts = blocks, layouts
            self.columns = None if columns is None else tuple(columns)
            self.rows, self.bytes = manifest['rows'], manifest['bytes']
            self._tail_key = None
            self._tail_rows = self._tail_bytes = 0
            self._tail_put_operation = None
            self._tail_materials = self._tail_appended = self._append_failed = False
            self._tail_close_failed = False



    def records(self, partitions, *, codec_call):
        """Replay the exact sealed prefix. The consumer shares its retained
        block/state charge with segment traversal, physical reads and decoding.
        """
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, raw_workspace
        from demiflow.execution.contracts.record_codec import loads_row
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
            if type(size) is not int or not 0 <= size <= self._metadata_limit:
                raise DataflowError('BUDGET_EXCEEDED', 'Record reader index exceeds its metadata window')
            index_bytes = size

        def index_call(function, *args, retained_input=0, **kwargs):
            return codec_call(function, *args, retained_input=retained_input + reader_bytes()
                              + (0 if stream is None else stream.buffered_bytes), **kwargs)

        def record_chunks(root):
            leaves = segment_refs(self.store, root, self.bounds,
                                  frame_call=index_call, on_retained=retain_index)
            try:
                for leaf in leaves:
                    if leaf.media_type not in _RECORD_LEAF_MEDIA:
                        raise DataflowError('INVALID_CONTRACT', 'Aggregate replay requires Record frame leaves')
                    yield from block_chunks(self.store, leaf, self.bounds,
                        chunk_bytes=read_chunk_bytes(self.bounds, stage_resident_bytes(self.assignment)),
                        frame_call=index_call)
            finally:
                leaves.close()

        try:
            for part in partitions:
                chunks = record_chunks(ArtifactRef(**part['data_ref']))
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
                            row = loads_row(raw)
                            del raw
                        del record
                        yield row, size, charge, reader_bytes() + stream.buffered_bytes
                        del row
                finally:
                    stream.close()
                    stream = None
        finally:
            arrow.close()


    @_resident_mutation
    def close(self):
        pending, self._native_pending = self._native_pending, []
        failure = None
        for hold in pending:
            try:
                hold.close()
            except BaseException as exc:
                if failure is None:
                    failure = exc
        self._metadata_revision += 1
        stream = self._tail
        if stream is not None:
            try:
                if isinstance(stream, ScratchStream):
                    # Honor the original close intent after all captured
                    # readers leave. A failed settlement stays with recovery.
                    stream.close(reconcile=self._reconcile_tail and not self._tail_close_failed)
                else:
                    stream.close()  # The saver owns only a borrowed prefix.
            except BaseException as exc:
                self._tail_close_failed = True
                if failure is None:
                    failure = exc
            else:
                self._tail = None
        if failure is not None:
            raise failure

    def prepare_blocks(self):
        self.flush()
        if not self.blocks:
            self._block(None)
        self._check_workspace(64 + 32 * len(self.blocks))
        return sorted(self.blocks)

    @_resident_mutation
    def seal_block(self, key, *, allow_leaf=False):
        tag, forest = self.blocks[key]
        if forest._sealed is None:
            self._metadata_revision += 1
        ref = forest.seal(allow_leaf=allow_leaf)
        if any(type(v) is not int or not 0 <= v < 2**63 for v in (forest.rows, forest.bytes)):
            _fail('sealed terminal counters exceed int63')
        self._check_workspace(2048)
        return tag, ref, forest.rows, forest.bytes
