"""Large literal inputs are data artifacts, never actor checkpoint state.

Small/old ItemsSource programs keep their original carrier. New large sources
retain the historical protocol-4 identity and use the original store, segment
index, typed row codec and source index cursor. No independent recovery ledger.
"""
from demiflow.execution.contracts.dataflow import stage_resident_bytes
from dataclasses import dataclass, asdict
import hashlib
import pickle

from demiflow.execution.contracts.dataflow import ArtifactRef, Record, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, decode_metadata, decode_frame, decode_document, frame_parts, read_chunk_bytes, line_limit, _typed_shape, _json_shape
from demiflow.execution.storage.streams import read_document, frame_stream
from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, SEGMENTS_MEDIA, range_segments, block_totals
from demiflow.execution.contracts.recovery_contract import document, identity

SCHEMA = 'demiflow.literal-source.v1'
MEDIA = 'application/vnd.demiflow.source-manifest.v3'


def literal_manifest_root(value, *, bounds):
    """Read the original closed literal manifest without opening its data.

    Only data_ref is material. The source identity and content fingerprint
    remain declarations; neither can introduce additional artifact roots.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.record_codec import _digest
    from .chunk_metadata import source_control_integer
    fields = {'schema', 'count', 'items_digest', 'kind', 'source_id', 'data_ref'}
    if (type(bounds) is not Bounds or type(value) is not dict or set(value) != fields
            or value['schema'] != SCHEMA or type(value['kind']) is not str
            or value['kind'] not in ('items', 'materialized')):
        raise DataflowError('CORRUPT_ARTIFACT', 'literal source manifest has an unknown shape')
    source_control_integer(value['count'], 'Literal manifest count', history=True)
    _digest(value['items_digest'], 'Literal fingerprint')
    _digest(value['source_id'], 'Literal source identity')
    raw = value['data_ref']
    if type(raw) is not dict or set(raw) != {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
        raise DataflowError('CORRUPT_ARTIFACT', 'literal source root requires an original ArtifactRef')
    root = ArtifactRef(**raw)
    if (root.media_type != SEGMENTS_MEDIA
            and not (value['count'] == 0 and root.media_type == RECORDS_MEDIA and root.size_bytes == 0)):
        raise DataflowError('CORRUPT_ARTIFACT', 'literal source root has an unknown encoding')
    _json_shape(value, bounds.max_control_bytes)
    return root


def items_fingerprint(items):
    """Exact old pickle protocol-4 bytes, hashed without an all-input bytes copy.

    Pickle retains its original alias memo; this is not a claim of constant
    memory for arbitrary Python declarations. Existing literal structural
    admission still applies before execution. Large bytes are borrowed writes.
    """
    class DigestWriter:
        def __init__(self):
            self.digest, self.size = hashlib.sha256(), 0
        def write(self, chunk):
            self.digest.update(chunk)
            self.size += len(chunk)
            return len(chunk)
    writer = DigestWriter()
    pickle.Pickler(writer, protocol=4).dump(items)
    return writer.digest.hexdigest(), writer.size


@dataclass(frozen=True)
class LiteralSourceReference:
    count: int
    items_digest: str
    schema: str = SCHEMA
    kind: str = "items"


def _small_passive_values(value, bounds):
    """Only builtin data can share the tiny passive program representation.

    Rich scalars use the existing typed row codec even when their pickle
    fingerprint is small. Inspect no user attributes or serialization hooks.
    The size check at this call site already bounds the small declaration.
    """
    pending, seen, count = [(value, 0)], set(), 0
    while pending:
        item, depth = pending.pop()
        count += 1
        if count > bounds.max_nodes or depth > bounds.max_depth:
            return False
        kind = type(item)
        if kind in (type(None), bool, int, float, str, bytes):
            continue
        if kind not in (dict, list, tuple, set, frozenset):
            return False
        if id(item) in seen:
            continue
        seen.add(id(item))
        if len(item) + len(pending) > bounds.max_nodes:
            return False
        if kind is dict:
            for key, child in item.items():
                pending.append((key, depth + 1))
                pending.append((child, depth + 1))
        else:
            pending.extend((child, depth + 1) for child in item)
    return True


def literal_reference(source, bounds):
    from demiflow.data.sources import ItemsSource, MaterializedSource
    from demiflow.execution.sources.materialized_input import InputMaterializedHandle
    if type(source) is ItemsSource:
        value, count, kind = source.items, len(source.items), 'items'
    elif type(source) is MaterializedSource and type(source.handle) is InputMaterializedHandle:
        value, count, kind = source.handle, source.handle.row_count, 'materialized'
    else:
        return None
    from .chunk_metadata import source_control_integer
    source_control_integer(count, 'Literal source count')
    digest, size = items_fingerprint(value)
    # Both program and snapshot select the identical representation. Basic
    # tiny values retain their historical no-data-artifact path; date/decimal/
    # array values belong to the typed data carrier, not program constructors.
    if size <= min(65536, max(1, bounds.max_state_bytes // 4)):
        plain = value if kind == 'items' else value._value if value._format == 'items' else None
        if (kind == 'items' or value._format == 'items') and _small_passive_values(plain, bounds):
            return None
    return LiteralSourceReference(count, digest, kind=kind)


def _forest_workspace(forest, reference, bounds):
    # 14 ForestMetadataFacts (R2 ruling): revision/root_count/metadata_bytes of
    # the live forest, without copying roots or taking any holding right.
    facts = forest.metadata_facts(bounds=bounds)
    root_count, root_bytes = facts['root_count'], facts['metadata_bytes']
    # Only one bounded index document is built at a time. Its largest fanout is
    # the final forest (or a two-child merge). Use the declared upper counts and
    # fixed artifact-reference field widths, not the unrelated full control cap.
    ref = ArtifactRef('f' * 64, bounds.max_spill_bytes, forest.store.store_id,
                      'f' * 64, SEGMENTS_MEDIA)
    entry = {'ref': asdict(ref), 'rows': reference.count,
             'bytes': bounds.max_spill_bytes, 'height': bounds.max_depth}
    value = {'schema': 'demiflow.terminal-segments.v1', 'height': bounds.max_depth,
             'rows': reference.count, 'bytes': bounds.max_spill_bytes,
             'children': [entry] * max(2, root_count + 1)}
    encoded, tree = _json_shape(value, bounds.max_control_bytes)
    # Existing roots, prospective JSON tree, ASCII text and encoded bytes coexist.
    return root_bytes + tree + 2 * encoded


def stage_literal(source, reference, *, source_id, store, bounds):
    from .chunk_metadata import source_control_integer
    source_control_integer(reference.count, 'Literal source count')
    forest = SegmentForest(store, bounds)
    index = 0
    pending = None
    from demiflow.data.sources import ItemsSource
    from demiflow.execution.storage.record_schema import RecordSchemas
    schemas = RecordSchemas(store=store, bounds=bounds)
    source_rows = ((row, None) for row in source.items) if type(source) is ItemsSource else source.handle.typed_rows()
    rows_per_segment = min(1024, bounds.max_pending_events)
    # A frame's control/escaping bytes are not its business row byte allowance.
    target = max(bounds.max_batch_bytes, line_limit(bounds))
    while index < reference.count or pending is not None:
        rows = 0
        def chunks():
            nonlocal index, pending, rows
            size = 0
            while pending is not None or index < reference.count:
                if pending is None:
                    # index/rows advance only after the frame is accepted; both
                    # are proven advanceable before the row is read or framed.
                    source_control_integer(index, 'Literal staged index', advance=1)
                    source_control_integer(rows, 'Literal segment rows', advance=1)
                    row, schema = next(source_rows)
                    schema_ref = schemas.put(schema)
                    encoded, native, _ = _typed_shape(row, bounds.max_row_bytes)
                    admit_workspace(2 * native + 512 + _forest_workspace(forest, reference, bounds), bounds)
                    record = Record(identity([source_id, 'literal', index]), {'index': index},
                                    None, row, encoded, index, schema_ref)
                    total, parts = frame_parts(record, bounds,
                        retained=_forest_workspace(forest, reference, bounds))
                    pending = total, parts
                    del record, row
                total, parts = pending
                if rows and (rows >= rows_per_segment or size + total > target):
                    return
                source_control_integer(size, 'Literal segment bytes', advance=total)
                pending = None
                yield from parts
                size += total
                rows += 1
                index += 1
                del parts
        ref = store.put(chunks(), max_bytes=target, media_type=RECORDS_MEDIA)
        forest.append(ref, rows=rows)
    root = forest.seal()
    manifest = {'schema': SCHEMA, 'count': reference.count,
                'items_digest': reference.items_digest, 'kind': reference.kind, 'source_id': source_id,
                'data_ref': asdict(root)}
    raw = document(manifest, bounds.max_control_bytes)
    return store.put(iter((raw,)), max_bytes=bounds.max_control_bytes, media_type=MEDIA)


class LiteralRows:
    """One owned source cursor; its buffer shares the original worker grant."""
    def __init__(self, snapshot, reference, *, services, start, end, frame_call, retention=None):
        from .chunk_metadata import source_control_integer
        for value, label in ((reference.count, 'Literal source count'), (start, 'Literal start'),
                             (end, 'Literal end')):
            source_control_integer(value, label)
        if not start <= end <= reference.count:
            raise DataflowError('INVALID_CONTRACT', 'Literal range lies outside its sealed count')
        self.snapshot, self.reference, self.services = snapshot, reference, services
        self.index, self.end = start, end
        self._frame_call = frame_call
        self._stream = self._segments = None
        self._index_bytes = 0
        self._metadata_bytes = 0
        # Owner hook (Q3): residual growth is proposed before it takes effect.
        self._retention = retention
        self._segment_index = self._segment_end = 0
        self._closed = False

    @property
    def buffered_bytes(self):
        return self._stream.buffered_bytes if self._stream is not None else 0

    @property
    def retained_bytes(self):
        return self.buffered_bytes + self._index_bytes + self._metadata_bytes

    def _call(self, function, *args, growth=False, **kwargs):
        return self._frame_call(function, *args, source_growth=growth, **kwargs)

    def _retained(self, name, size):
        old = getattr(self, name)
        def mutate():
            setattr(self, name, size)
        def undo():
            setattr(self, name, old)
        if self._retention is None:
            mutate()
        else:
            self._retention(mutate, undo)

    def _retain_index(self, size):
        self._retained('_index_bytes', size)

    def _open(self):
        bounds, store = self.services.bounds, self.services.store
        ref = self.snapshot.manifest_ref
        if ref is None or ref.media_type != MEDIA:
            raise DataflowError('CORRUPT_ARTIFACT', 'literal source has no versioned manifest')
        raw = self._call(read_document, ref, store, bounds, _maximum=bounds.max_control_bytes)
        manifest = self._call(decode_metadata, raw, bounds)
        del raw
        self._retained('_metadata_bytes', metadata_bytes(manifest))
        # The decoded declaration and its typed root coexist during conversion.
        root_bytes = metadata_bytes(manifest.get('data_ref')) if type(manifest) is dict else 0
        self._call(admit_workspace, root_bytes + 512, bounds)
        # Pure closed-shape validation of the already admitted declaration;
        # it takes no workspace, so it is not routed through the frame meter.
        root = literal_manifest_root(manifest, bounds=bounds)
        if (manifest['source_id'] != self.snapshot.source_id
                or manifest['count'] != self.reference.count or manifest['kind'] != self.reference.kind
                or manifest['items_digest'] != self.reference.items_digest):
            raise DataflowError('SOURCE_CHANGED', 'literal input manifest differs from its original declaration')
        del manifest
        self._retained('_metadata_bytes', metadata_bytes((root, self.reference.count, self.reference.items_digest)))
        self._call(admit_workspace, 0, bounds)
        total, _ = block_totals(store, root, bounds, frame_call=self._call)
        from .chunk_metadata import source_control_integer
        source_control_integer(total, 'Literal stored row count', history=True)
        if total != self.reference.count:
            raise DataflowError('CORRUPT_ARTIFACT', 'literal root count differs from its original declaration')
        # N1/R3 closure (#bounded-workspace): no future worst-case page/depth
        # total is pre-admitted as co-resident. 14 range_segments reads each
        # page bounded, admits its actual parse/stack growth through this
        # reader's original frame (self._call) before allocating, and reports
        # the live index through on_retained; old pages are reused only after
        # their real release. max_state_bytes is not a traversal heap limit.
        self._segments = range_segments(store, root, bounds, start=self.index, end=self.end,
            frame_call=self._call, on_retained=self._retain_index)

    def _chunks(self, ref):
        bounds, store = self.services.bounds, self.services.store
        width = read_chunk_bytes(bounds, stage_resident_bytes(getattr(self.services, 'assignment', None)))
        # Authenticate the immutable leaf before exposing any business input.
        for expose in (False, True):
            chunks = store.read(ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=width)
            try:
                while True:
                    self._call(admit_workspace, 2 * width, bounds)
                    try:
                        chunk = next(chunks)
                    except StopIteration:
                        break
                    if expose:
                        yield chunk
                    del chunk
            finally:
                chunks.close()

    def next_row(self):
        if self._closed or self.index >= self.end:
            self.close()
            raise StopIteration
        bounds = self.services.bounds
        try:
            if self._segments is None:
                self._open()
            while True:
                if self._stream is None:
                    try:
                        ref, start, rows = next(self._segments)
                    except StopIteration as exc:
                        raise DataflowError('SOURCE_CHANGED', 'literal source ended before its sealed row count') from exc
                    from .chunk_metadata import source_control_integer
                    source_control_integer(start, 'Literal segment start', history=True)
                    end = source_control_integer(rows, 'Literal segment rows', history=True)
                    end = source_control_integer(start, 'Literal segment end', advance=rows)
                    self._segment_index, self._segment_end = start, end
                    self._stream = frame_stream(self._chunks(ref), bounds, resident_bytes=stage_resident_bytes(getattr(self.services, 'assignment', None)),
                        check_workspace=lambda size: self._call(admit_workspace, size, bounds, growth=True))
                line = self._stream.readline(line_limit(bounds))
                if not line:
                    if self._segment_index != self._segment_end:
                        raise DataflowError('CORRUPT_ARTIFACT', 'literal segment row count differs')
                    self._stream.close()
                    self._stream = None
                    continue
                current = self._segment_index
                if current >= self._segment_end:
                    raise DataflowError('CORRUPT_ARTIFACT', 'literal segment exceeds declared row count')
                self._segment_index = current + 1
                if current < self.index:
                    del line
                    continue
                raw, item = self._call(decode_frame, line, bounds)
                del line
                if item != {'record_id':identity([self.snapshot.source_id, 'literal', current]), 'sequence':current}:
                    raise DataflowError('CORRUPT_ARTIFACT', 'literal row position differs')
                record = self._call(decode_document, raw, record_id=item['record_id'], sequence=current, bounds=bounds)
                del raw, item
                if thaw_record_value(record.source_position) != {'index':current}:
                    raise DataflowError('CORRUPT_ARTIFACT', 'literal source position differs')
                # Retain the already typed immutable value. The source's normal
                # Record boundary owns its final container; do not thaw/copy a
                # second business tree merely to refreeze it immediately.
                row = record.inline
                self.last_encoded_bytes = record.encoded_bytes
                self.last_schema_ref = record.schema_ref
                del record
                from .chunk_metadata import source_control_integer
                self.index = source_control_integer(self.index, 'Literal index', advance=1)
                if self.index == self.end:
                    self.close()
                return row
        except BaseException:
            self.close()
            raise

    def close(self):
        """Close stream and segment walk independently; keep the first error."""
        self._closed = True
        first = None
        for name in ('_stream', '_segments'):
            handle = getattr(self, name)
            if handle is None:
                continue
            try:
                handle.close()
            except BaseException as error:
                # Keep the failed handle and its holding for a retried close.
                if first is None:
                    first = error
                else:
                    first.add_note('Additional literal source close failed: ' + type(error).__name__)
                continue
            setattr(self, name, None)
        if first is not None:
            raise first
        self._index_bytes = self._metadata_bytes = 0
