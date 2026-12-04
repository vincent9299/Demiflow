"""Bounded, lazy decoding of the original ACKed terminal record frames.

This is a read cursor, not a recovery or charging authority. Original manifests,
segments and record bytes remain unchanged and are read through their store lease.
"""
from demiflow.execution.contracts.record_codec import record_encoded_bytes
from demiflow.execution.storage.streams import _ReplayLines
import json
import sys

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError


def work_publication(value, *, work, action_id, sink_id, bounds):
    """Verify a current work against identities supplied by the original driver.

    Historical v3 outputs are readable only through their confirmed-result
    readers. A live terminal never reconstructs authority from a manifest.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.recovery_contract import document
    from .manifests import validate_work_manifest
    if type(work) is not PartitionWork or work.chunk is None:
        raise DataflowError('FENCED', 'Terminal requires its authenticated original chunk work')
    document(value, bounds.max_control_bytes)
    if type(value) is not dict or set(value) != {'work_id', 'chunk', 'manifest'} or value['work_id'] != work.work_id:
        raise DataflowError('FENCED', 'Terminal publication differs from its original work')
    chunk = decode_wire_document(dict(schema='demiflow.runtime_wire.v6', type='WorkChunk', payload=value['chunk']),
                                 type_name='WorkChunk', bounds=bounds)
    if chunk != work.chunk:
        raise DataflowError('FENCED', 'Terminal chunk differs from its authenticated original source range')
    manifest = validate_work_manifest(value['manifest'], action_id=action_id, sink_id=sink_id,
                                     expected_work=work, bounds=bounds)
    if manifest['rows'] > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Terminal chunk exceeds its complete row window')
    return value, manifest['rows']


class PublishedRecordReader:
    def __init__(self, publication, *, store, bounds, retained=None, _leaf_projection=False):
        self._store, self._bounds = store, bounds
        self._chunk_bytes = min(4096, bounds.max_row_bytes, max(1, bounds.max_resident_bytes // 32))
        # The caller authenticated this publication on its own path. This
        # cursor still refuses a shape it could only misread; that grants no
        # publication or consumption authority.
        manifest = publication.get('manifest') if type(publication) is dict else None
        partitions = manifest.get('partitions') if type(manifest) is dict else None
        if (type(partitions) not in (list, tuple)
                or manifest.get('schema_ref') is not None and type(manifest['schema_ref']) is not dict
                or any(type(part) is not dict or type(part.get('rows')) is not int or part['rows'] < 0
                       or type(part.get('data_ref')) is not dict for part in partitions)):
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal replay publication has an invalid shape')
        from .manifests import COMBINED_SCHEMA, WORK_SCHEMA, output_material, MANIFEST_MEDIA
        try:
            if _leaf_projection:
                if (set(manifest) != {'schema', 'schema_ref', 'partitions'}
                        or manifest['schema'] != WORK_SCHEMA or len(partitions) != 1
                        or set(partitions[0]) != {'data_ref', 'rows'}):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Invalid internal output leaf projection')
            elif manifest.get('schema') in (COMBINED_SCHEMA, WORK_SCHEMA):
                output_material(manifest, media_type=MANIFEST_MEDIA, bounds=bounds)
            elif manifest.get('schema') not in (None, 'demiflow.dataflow_sink_manifest.v3',
                                                'demiflow.dataflow_sink_combined.v3'):
                raise DataflowError('CORRUPT_ARTIFACT', 'Terminal replay has an unknown output schema')
            for part in partitions:
                value = part['data_ref']
                if set(value) != {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Terminal replay requires a closed material reference')
                ArtifactRef(**value)
            if manifest.get('schema_ref') is not None:
                ArtifactRef(**manifest['schema_ref'])
        except (TypeError, ValueError, DataflowError) as error:
            raise DataflowError('CORRUPT_ARTIFACT', 'Terminal replay publication has an invalid closed shape') from error
        self._frames = self._read_frames(publication)
        # A read-window boundary only: actual EOF and artifact authentication
        # still run after these rows leave the caller's prefetched window.
        self.remaining_rows = sum(part['rows'] for part in partitions)
        self._arrow_record = None
        self._pending = None
        self._stream = None
        self._raw_bytes = 0
        from demiflow.execution.contracts.record_codec import metadata_bytes
        self._metadata_bytes = metadata_bytes(publication)
        self._index_bytes = 0
        self._retained = retained
        self._check = lambda size: None

    @property
    def buffered_bytes(self):
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        arrow = self._pending.bytes if isinstance(self._pending, PublishedArrowRows) else 0
        return (arrow + self._raw_bytes + self._metadata_bytes + self._index_bytes
                + (self._stream.buffered_bytes if self._stream is not None else 0))

    def _workspace(self, size):
        self._check(size + self._metadata_bytes + self._index_bytes)

    def _retain_index(self, size):
        self._index_bytes = size

    def _codec_call(self, function, *args, **kwargs):
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        held = self._raw_bytes + (self._stream.buffered_bytes if self._stream is not None else 0)
        outside = self._retained() if self._retained is not None else 0
        ambient = outside + self._metadata_bytes + self._index_bytes
        # Observe every branch's actual admission, including the native outer
        # decoder; its peak can exceed the initial generic JSON estimate.
        with codec_workspace_scope(self._codec_admission(ambient)):
            return function(*args, retained=ambient + held + kwargs.pop('retained', 0), **kwargs)

    def _codec_admission(self, ambient):
        """The codec's one admission callback for this replay read.

        The codec states which original native body or layout its peak already
        contains. This reader keeps no native union to compose that with, so the
        complete peak, basis included, is charged here; only the ambient amount
        the caller already charged around this call is not counted twice.
        """
        def admit(peak, retained, maximum, *, native_basis):
            if type(native_basis) is not tuple:
                raise DataflowError('INVALID_CONTRACT', 'Codec admission requires its original native basis')
            self._workspace(peak - ambient)
        return admit

    def _read_frames(self, publication):
        from itertools import groupby
        from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA, tree_refs, SEGMENTS_MEDIA
        from demiflow.execution.storage.record_schema import RecordSchemas
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        schemas = None
        schema_ref = publication['manifest'].get('schema_ref')
        from .manifests import WORK_SCHEMA, COMBINED_SCHEMA
        scoped_sequences = publication['manifest'].get('schema') in (WORK_SCHEMA, COMBINED_SCHEMA)
        for partition in publication['manifest']['partitions']:
            root = ArtifactRef(**partition['data_ref'])
            entries = (tree_refs(self._store, root, self._bounds, leaves_only=True, with_offsets=True,
                                frame_call=self._codec_call, on_retained=self._retain_index)
                       if root.media_type == SEGMENTS_MEDIA
                       else iter(((root, 0, partition['rows']),)))
            try:
                for arrow, leaves in groupby(entries, key=lambda item: item[0].media_type == ARROW_STREAM_MEDIA):
                    if arrow:
                        if schema_ref is None:
                            raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow results require their original schema')
                        if schemas is None:
                            schemas = RecordSchemas(store=self._store, bounds=self._bounds)
                        for ref, offset, rows in leaves:
                            self._workspace(6 * ref.size_bytes + 65536)
                            # v4 concatenates original works. A record's original
                            # sequence is independent of this cumulative row offset.
                            yield PublishedArrowRows(ref, rows=rows, first=None if scoped_sequences else offset, schema_ref=ArtifactRef(**schema_ref),
                                                     schemas=schemas, nullable_projection=scoped_sequences)
                    else:
                        def chunks(leaves=leaves):
                            for ref, _, _ in leaves:
                                leaf = self._store.read(ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=self._chunk_bytes)
                                try:
                                    yield from leaf
                                finally:
                                    leaf.close()
                        source = chunks()
                        lines = self._record_lines(source)
                        try:
                            yield from lines
                        finally:
                            # An early close ends the frame cursor, then the
                            # leaf stream and its store lease, in that order.
                            try:
                                lines.close()
                            finally:
                                source.close()
            finally:
                # The segment index walk holds its own stream/lease; an outer
                # early close must end it here rather than through collection.
                close = getattr(entries, 'close', None)
                if close is not None:
                    close()

    def _record_lines(self, chunks):
        from demiflow.execution.contracts.record_codec import decode_frame, document_limit, line_limit, raw_workspace
        stream = _ReplayLines(chunks, chunk_bytes=self._chunk_bytes, check=self._workspace)
        self._stream = stream
        try:
            while True:
                line = stream.readline(line_limit(self._bounds))
                if not line:
                    break
                self._workspace(stream.buffered_bytes + raw_workspace(line, typed=False))
                raw, item = self._codec_call(decode_frame, line, self._bounds)
                record_id, sequence = item['record_id'], item['sequence']
                del line, item
                size = record_encoded_bytes(raw, maximum=self._bounds.max_row_bytes,
                                            frame_maximum=document_limit(self._bounds))
                self._raw_bytes = len(raw)
                yield raw, record_id, sequence, size
                del raw
                self._raw_bytes = 0
        finally:
            stream.close()
            self._stream = None

    def peek_unit(self, *, check_workspace=None):
        self._check = check_workspace if check_workspace is not None else lambda size: None
        try:
            if self._pending is None:
                self._pending = next(self._frames)
            return self._pending
        finally:
            # A suspended reader must not retain the callback's already
            # delivered Record window while the caller converts/consumes it.
            self._check = lambda size: None

    def peek(self, *, check_workspace=None):
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        unit = self.peek_unit(check_workspace=check_workspace)
        if not isinstance(unit, PublishedArrowRows):
            return unit
        if self._arrow_record is None:
            from demiflow.execution.contracts.record_codec import encode_document, row_upper, metadata_bytes
            self._check = check_workspace if check_workspace is not None else lambda size: None
            try:
                upper = row_upper(unit.batch, unit.index)
                if upper is None:
                    raise DataflowError('BUDGET_EXCEEDED', 'Terminal Arrow row lacks a bounded pre-conversion workspace')
                lineage = metadata_bytes(unit.lineage)
                self._workspace(unit.bytes + 8 * upper + lineage + 4096)
                # The Python row itself is admitted at its structural bound,
                # beside the retained parent, before to_pylist builds it.
                record = unit.record(admit=lambda amount: self._workspace(unit.bytes + amount + lineage))
                raw = self._codec_call(encode_document, record, self._bounds, retained=unit.bytes)
                self._raw_bytes = len(raw)
                self._arrow_record = raw, record.record_id, record.sequence, record.encoded_bytes
            finally:
                self._check = lambda size: None
        return self._arrow_record

    def pop_batch(self):
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        unit = self._pending
        if not isinstance(unit, PublishedArrowRows):
            return None
        self.remaining_rows -= unit.batch.num_rows - unit.index
        if self.remaining_rows < 0:
            raise DataflowError('CORRUPT_ARTIFACT', 'terminal replay exceeds declared rows')
        self._pending = self._arrow_record = None
        self._raw_bytes = 0
        return unit

    def pop(self):
        from demiflow.execution.outputs.arrow_rows import PublishedArrowRows
        frame = self.peek()
        self.remaining_rows -= 1
        if self.remaining_rows < 0:
            raise DataflowError('CORRUPT_ARTIFACT', 'terminal replay exceeds declared rows')
        if isinstance(self._pending, PublishedArrowRows):
            self._pending.index += 1
            self._arrow_record = None
            self._raw_bytes = 0
            if self._pending.index < self._pending.batch.num_rows:
                return frame
        self._pending = None
        return frame

    def close(self):
        self._pending = self._arrow_record = None
        self._raw_bytes = 0
        try:
            self._frames.close()
        finally:
            # The range callback can close over this reader and its peer.
            # Physical close must end that hold without waiting for cycle GC.
            self._retained = None
            self._metadata_bytes = self._index_bytes = 0
