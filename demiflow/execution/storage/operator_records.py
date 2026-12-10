"""Bounded original record reads for independently saved operator segments."""
from .segments import segment_refs, inspect_record_index, RecordBlocks, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, SEGMENTS_MEDIA
from .streams import frame_stream
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import (
    RECORD_FRAMES_MEDIA_TYPE, admit_workspace, decode_frame, decode_document, validate_record_document,
    line_limit, metadata_bytes, read_chunk_bytes,
)


class OperatorRecords:
    """Iterate original Records while exposing retained reader memory.

    The caller already holds the segment's original typed closure. ``verify``
    authenticates every frame/count before exposing a record, then reopens the
    immutable bodies. Cancellation closes both stream and traversal. Returned
    Records retain their original IDs, sequence, partition tag and payload refs.
    """

    def __init__(self, store, reference, *, bounds, frame_call=None, verify=True, expected_rows=None):
        self.store, self.reference, self.bounds = store, reference, bounds
        self.frame_call, self.verify = frame_call, verify
        if expected_rows is not None and (type(expected_rows) is not int
                or not 0 < expected_rows <= bounds.max_pending_events):
            raise DataflowError('INVALID_CONTRACT', 'Output reader requires a bounded original row count')
        if reference.media_type != SEGMENTS_MEDIA and expected_rows is None and not verify:
            raise DataflowError('INVALID_CONTRACT', 'Unverified direct output requires its original position count')
        self.expected_rows = expected_rows
        self._index_bytes = self._reader_bytes = 0
        self._closed = False
        self._iterator = self._iterate()

    @property
    def retained_bytes(self):
        """Current reader/index ownership, excluding the Record yielded to 09."""
        return self._index_bytes + self._reader_bytes

    def _call(self, function, *args, retained=0, **kwargs):
        retained += self.retained_bytes
        if self.frame_call is not None:
            return self.frame_call(function, *args, retained=retained, **kwargs)
        return function(*args, retained=retained, **kwargs)

    def _scan(self, *, materialize=True):
        refs = segment_refs(self.store, self.reference, self.bounds, frame_call=self._call,
            on_retained=lambda size: setattr(self, '_index_bytes', size))
        try:
            for ref in refs:
                if ref.media_type not in (RECORD_FRAMES_MEDIA_TYPE, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Operator output requires original typed Record frames')
                self._call(admit_workspace, read_chunk_bytes(self.bounds), self.bounds)
                chunks = self.store.read(ref, max_bytes=max(1, ref.size_bytes), chunk_bytes=read_chunk_bytes(self.bounds))
                lines = frame_stream(chunks, self.bounds,
                    check_workspace=lambda size: self._call(admit_workspace, size, self.bounds))
                try:
                    while True:
                        # The frame reader admits its own growth; do not charge
                        # the previous sample twice during the next read.
                        self._reader_bytes = 0
                        line = lines.readline(line_limit(self.bounds))
                        if not line:
                            break
                        self._reader_bytes = lines.buffered_bytes
                        raw, metadata = self._call(decode_frame, line, self.bounds)
                        del line
                        record = self._call(decode_document if materialize else validate_record_document,
                            raw, record_id=metadata['record_id'],
                            sequence=metadata['sequence'], bounds=self.bounds)
                        del raw, metadata
                        yield record
                        del record
                finally:
                    lines.close()
                    self._reader_bytes = 0
        finally:
            refs.close()
            self._index_bytes = 0

    def _iterate(self, *, count_only=False):
        expected = (inspect_record_index(self.store, self.reference, bounds=self.bounds)
                    if self.reference.media_type == SEGMENTS_MEDIA else self.expected_rows)
        if expected is not None and expected > self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator segment exceeds its bounded position map')
        if self.expected_rows is not None and expected != self.expected_rows:
            raise DataflowError('CORRUPT_ARTIFACT', 'Output index differs from its original position count')
        for expose in ((False,) if count_only else (False, True) if self.verify else (True,)):
            scan, count = self._scan(materialize=expose), 0
            try:
                for record in scan:
                    count += 1
                    if count > (self.bounds.max_pending_events if expected is None else expected):
                        raise DataflowError('CORRUPT_ARTIFACT', 'Operator body exceeds its original index count')
                    if expose or count_only:
                        yield record
                    del record
            finally:
                scan.close()
            if expected is None:
                expected = count
            if count != expected:
                raise DataflowError('CORRUPT_ARTIFACT', 'Operator body is shorter than its original index count')

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        try:
            return next(self._iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        """Close physical readers before refunding their reported holdings."""
        if not self._closed:
            self._iterator.close()
            self._index_bytes = self._reader_bytes = 0
            self._closed = True


def inspect_operator_records(store, reference, *, bounds, expected_rows, frame_call=None):
    """Validate complete stored bodies and return their exact original count."""
    reader = OperatorRecords(store, reference, bounds=bounds, frame_call=frame_call,
                             verify=False, expected_rows=expected_rows)
    scan = reader._iterate(count_only=True)
    try:
        return sum(1 for _ in scan)
    finally:
        scan.close()
        reader.close()


class OperatorRecordWriter:
    """Save one independent output segment through original RecordBlocks.

    The Worker's existing saver owns this writer until ``close`` succeeds.
    Each instance contains only a new delta; its index never references an
    earlier segment. Ordinals are logical output positions, independent of
    the original Record.sequence and Record identity preserved in every frame.
    """

    def __init__(self, store, *, bounds, partition_id, check_stop, frame_call=None, assignment=None,
                 max_frame_bytes=None):
        if max_frame_bytes is not None and (type(max_frame_bytes) is not int
                or not 0 < max_frame_bytes <= bounds.max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Output frame requires its sealed positive reader capacity')
        self.store, self.bounds, self.frame_call = store, bounds, frame_call
        self.max_frame_bytes = max_frame_bytes
        self.positions = []
        self.blocks = RecordBlocks(store, bounds, partition_id, check_stop=check_stop,
            partitioned=False, frame_call=self._call, assignment=assignment, reconcile_tail=True, promote_tail=True)
        self.result = None
        self.segment = None
        self.producer = None
        self.failed = False
        self.closed = False

    def _call(self, function, *args, retained=0, _frame_retained=0, **kwargs):
        retained += _frame_retained + 256 + 64 * len(self.positions)
        if self.frame_call is not None:
            return self.frame_call(function, *args, retained=retained, **kwargs)
        kwargs.setdefault('resident_bytes', self.bounds.max_resident_bytes)
        return function(*args, retained=retained, **kwargs)

    @property
    def retained_bytes(self):
        """Actual writer metadata and original scratch/native holders."""
        return self.blocks.retained_bytes + 256 + 64 * len(self.positions)

    def append(self, ordinal, record):
        """Encode the original Record under the caller's asynchronous save scope."""
        if self.closed or self.producer is not None or self.failed:
            raise DataflowError('FENCED', 'Output segment writer is already sealed or closed')
        if (type(ordinal) is not int or not 0 <= ordinal < 2**63 - 1
                or self.positions and ordinal <= self.positions[-1]):
            raise DataflowError('INVALID_CONTRACT', 'Output segment positions must strictly advance')
        if len(self.positions) >= self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Output segment exceeds its bounded position map')
        from ..contracts.record_codec import frame_parts
        self._call(admit_workspace, 64, self.bounds)
        size, parts = self._call(frame_parts, record, self.bounds)
        if self.max_frame_bytes is not None and size > self.max_frame_bytes:
            # A cold reader must hold this complete original frame before
            # decoding. Reject an impossible frame before it consumes P;
            # confirmation still proves the larger actual reconstruction.
            parts.close()
            self.failed = True
            raise DataflowError('BUDGET_EXCEEDED', 'Output frame exceeds its sealed reader capacity')
        try:
            self.blocks.append_parts(record, parts, size=size)
        except BaseException:
            self.failed = True
            raise
        self.positions.append(ordinal)

    def _seal_records(self, *, unit_id, output_port):
        if self.closed or self.failed or not self.positions:
            raise DataflowError('FENCED', 'Output segment requires an open nonempty original writer')
        from dataclasses import asdict
        from ..contracts.operator_checkpoint import (SEGMENT_SCHEMA, DIRECT_SEGMENT_SCHEMA,
            decode_operator_segment)
        from ..contracts.local_boundary import _digest, _id
        _digest(unit_id); _id(output_port)
        if self.producer is not None and self.producer != (unit_id, output_port):
            raise DataflowError('FENCED', 'Output segment cannot change its original producer during save')
        if self.segment is not None:
            return self.segment
        self.producer = unit_id, output_port
        keys = self.blocks.prepare_blocks()
        if len(keys) != 1:
            raise DataflowError('CORRUPT_ARTIFACT', 'Independent output segment has multiple physical partitions')
        _, reference, rows, _ = self.blocks.seal_block(keys[0], allow_leaf=True)
        if rows != len(self.positions):
            raise DataflowError('CORRUPT_ARTIFACT', 'Output positions differ from original Record frames')
        body = dict(schema=SEGMENT_SCHEMA if reference.media_type == SEGMENTS_MEDIA else DIRECT_SEGMENT_SCHEMA,
                    producer_unit_id=unit_id, output_port=output_port,
                    positions=self.positions, records_ref=asdict(reference))
        self._call(admit_workspace, 3 * metadata_bytes(body), self.bounds)
        self.segment = decode_operator_segment(body, bounds=self.bounds)
        return self.segment

    def seal_inline(self, *, unit_id, output_port):
        """Seal original data once; return its bounded contiguous-position fact.

        The caller embeds this metadata in its existing checkpoint descriptor.
        Sparse producer positions keep the historical separate segment format.
        No new file, writer, ownership or confirmation is created for metadata.
        """
        from ..contracts.operator_checkpoint import INLINE_SEGMENT_SCHEMA, decode_operator_segment
        segment = self._seal_records(unit_id=unit_id, output_port=output_port)
        positions = segment['positions']
        start = positions[0]
        if any(position != start + index for index, position in enumerate(positions)):
            return None
        return decode_operator_segment(dict(schema=INLINE_SEGMENT_SCHEMA, producer_unit_id=unit_id,
            output_port=output_port, position_range=[start, start + len(positions)],
            records_ref=segment['records_ref']), bounds=self.bounds)

    def seal(self, *, unit_id, output_port):
        """Persist one typed segment; this reference grants no confirmation."""
        from ..contracts.operator_checkpoint import operator_segment_media
        from ..contracts.recovery_contract import document
        from ..contracts.dataflow import thaw_json
        segment = self._seal_records(unit_id=unit_id, output_port=output_port)
        if self.result is not None:
            return self.result[2]
        raw = document(thaw_json(segment), self.bounds.max_control_bytes)
        reference = self.store.put(iter((raw,)), max_bytes=len(raw), media_type=operator_segment_media(segment))
        self.result = unit_id, output_port, reference
        return reference

    def append_frames_reference(self, reference, *, start, rows):
        """Index an intact original delivery at consecutive output positions.

        The original transport writer must remain held until checkpoint
        ownership transfers. No payload serialization or publication occurs.
        """
        if (self.closed or self.producer is not None or self.failed
                or type(start) is not int or type(rows) is not int or rows <= 0
                or not 0 <= start < start + rows < 2**63
                or self.positions and start <= self.positions[-1]
                or len(self.positions) + rows > self.bounds.max_pending_events):
            raise DataflowError('INVALID_CONTRACT', 'Borrowed output positions exceed their original segment')
        self._call(admit_workspace, 64 * rows, self.bounds)
        try:
            self.blocks.append_frames_reference(reference, rows=rows)
        except BaseException:
            self.failed = True
            raise
        self.positions.extend(range(start, start + rows))

    def close(self):
        """Close actual scratch owners before allowing their workspace refund."""
        if not self.closed:
            self.blocks.close()
            self.closed = True
