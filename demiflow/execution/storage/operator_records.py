"""Bounded original record reads for independently saved operator segments."""
from .segments import segment_refs, inspect_record_index
from .streams import frame_stream
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import (
    RECORD_FRAMES_MEDIA_TYPE, admit_workspace, decode_frame, decode_document,
    line_limit, metadata_bytes, read_chunk_bytes,
)


class OperatorRecords:
    """Iterate original Records while exposing retained reader memory.

    The caller already holds the segment's original typed closure. ``verify``
    authenticates every frame/count before exposing a record, then reopens the
    immutable bodies. Cancellation closes both stream and traversal. Returned
    Records retain their original IDs, sequence, partition tag and payload refs.
    """

    def __init__(self, store, reference, *, bounds, frame_call=None, verify=True):
        self.store, self.reference, self.bounds = store, reference, bounds
        self.frame_call, self.verify = frame_call, verify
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

    def _scan(self):
        refs = segment_refs(self.store, self.reference, self.bounds, frame_call=self._call,
            on_retained=lambda size: setattr(self, '_index_bytes', size))
        try:
            for ref in refs:
                if ref.media_type != RECORD_FRAMES_MEDIA_TYPE:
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
                        record = self._call(decode_document, raw, record_id=metadata['record_id'],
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

    def _iterate(self):
        expected = inspect_record_index(self.store, self.reference, bounds=self.bounds)
        if expected > self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator segment exceeds its bounded position map')
        for expose in ((False, True) if self.verify else (True,)):
            scan, count = self._scan(), 0
            try:
                for record in scan:
                    count += 1
                    if count > expected:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Operator body exceeds its original index count')
                    if expose:
                        yield record
                    del record
            finally:
                scan.close()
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
