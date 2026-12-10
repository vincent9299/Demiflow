"""Pre-admitted fixed Record frames on the existing immutable store format."""
import hashlib

from demiflow.execution.contracts.dataflow import Record, validate_record_material_refs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identifier, identity
from demiflow.execution.contracts.record_codec import (
    admit_row_copies, admit_workspace, frame_parts, frame_storage_bound, metadata_bytes, row_bytes,
)
from .segments import RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA


def record_leaf_metadata_bound(*, origin, rows, payload_bytes, material_refs, bounds):
    """Exact closed metadata ceiling for already fixed original dependencies."""
    from demiflow.execution.contracts.record_codec import _record_metadata, _json_shape
    record = Record(record_id='f' * 64, source_position={'scope': origin, 'ordinal': rows - 1},
        inline={}, payload_ref=None, encoded_bytes=payload_bytes, sequence=rows - 1,
        material_refs=material_refs)
    return _json_shape(_record_metadata(record), bounds.max_control_bytes)[0]


class ReservedRecordLeaf:
    """One fixed-count typed leaf; the original scratch owns all disk capacity.

    ``payload_bytes`` is the owner's proved per-row typed payload ceiling, not
    a sample. The original codec controls metadata/framing and resident copies.
    No row can be appended until the complete future frame extent is admitted.
    Values follow Record's original non-null inline contract: nested nulls are
    allowed; a bare None means absent inline payload in that existing format.
    """
    def __init__(self, store, bounds, *, rows, payload_bytes, origin, retained=0, metadata_limit=None):
        identifier(origin)
        if (type(rows) is not int or not 0 < rows <= bounds.max_output_rows
                or type(payload_bytes) is not int or not 0 < payload_bytes <= bounds.max_row_bytes
                or type(retained) is not int or retained < 0):
            raise DataflowError('INVALID_CONTRACT', 'Fixed record leaf has an invalid original extent')
        self.store, self.bounds = store, bounds
        self.rows, self.payload_bytes, self.origin = rows, payload_bytes, origin
        self.retained = retained
        from demiflow.execution.contracts.record_codec import _json_shape
        outer = _json_shape(dict(record_id='f' * 64, sequence=rows - 1), bounds.max_control_bytes)[0]
        self._metadata_limit = bounds.max_control_bytes if metadata_limit is None else metadata_limit
        self.maximum = frame_storage_bound(rows, rows * payload_bytes, bounds=bounds,
            metadata_bytes=self._metadata_limit, outer_metadata_bytes=outer)
        if self.maximum > bounds.max_spill_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Fixed record leaf exceeds original storage')
        self.count = 0
        self._scratch = None
        self._digest = hashlib.sha256()
        self._ref = None
        self._materials = False
        self._failed = False

    def __enter__(self):
        if self._scratch is not None or self._ref is not None:
            raise DataflowError('INVALID_CONTRACT', 'Fixed record leaf cannot be reopened')
        scratch = self.store.scratch(max_bytes=max(1, self.maximum),
                                     max_io_bytes=self.bounds.max_resident_bytes)
        scratch.__enter__()
        try:
            scratch.reserve_capacity(self.maximum)
        except BaseException:
            import sys
            scratch.__exit__(*sys.exc_info())
            raise
        self._scratch = scratch
        return self

    def append(self, value, *, material_refs=()):
        """Encode one actual original value, using only the approved Record codec."""
        if self._failed:
            raise DataflowError('FENCED', 'Fixed record leaf has an incomplete original append')
        if self._scratch is None or self._ref is not None or self.count >= self.rows:
            raise DataflowError('INVALID_CONTRACT', 'Fixed record leaf has no remaining admitted member')
        if value is None:
            raise DataflowError('INVALID_CONTRACT', 'Fixed record leaf requires an original non-null inline value')
        validate_record_material_refs(material_refs)
        material_bytes = metadata_bytes(material_refs) if material_refs else 0
        admit_workspace(self.retained + material_bytes, self.bounds)
        admit_row_copies(value, self.bounds, resident_bytes=self.bounds.max_resident_bytes,
                         retained=self.retained + material_bytes)
        size = row_bytes(value, max_bytes=self.payload_bytes)
        record = Record(record_id=identity([self.origin, self.count]),
                        source_position={'scope': self.origin, 'ordinal': self.count},
                        inline=value, payload_ref=None, encoded_bytes=size, sequence=self.count,
                        material_refs=material_refs)
        from demiflow.execution.contracts.record_codec import _record_metadata, _json_shape
        _json_shape(_record_metadata(record), self._metadata_limit)
        _, parts = frame_parts(record, self.bounds, resident_bytes=self.bounds.max_resident_bytes,
                               retained=self.retained)
        try:
            try:
                for part in parts:
                    self._scratch.append(part)
                    self._digest.update(part)
            finally:
                parts.close()
        except BaseException:
            self._failed = True
            raise
        self.count += 1
        self._materials = self._materials or bool(material_refs)

    def seal(self):
        """Promote the same admitted inode only after every fixed member exists."""
        if self._failed:
            raise DataflowError('FENCED', 'Fixed record leaf has an incomplete original append')
        if self._scratch is None or self.count != self.rows:
            raise DataflowError('INVALID_CONTRACT', 'Fixed record leaf lacks its complete original members')
        if self._ref is None:
            media = MATERIAL_RECORDS_MEDIA if self._materials else RECORDS_MEDIA
            self._ref = self._scratch.promote(digest=self._digest.hexdigest(), media_type=media)
        return self._ref

    def __exit__(self, kind, value, traceback):
        scratch, self._scratch = self._scratch, None
        if scratch is not None:
            scratch.__exit__(kind, value, traceback)


def read_record_leaf(store, bounds, ref, *, rows, origin, check_stop, retained=0, retained_extra=None):
    """Read and authenticate the original leaf under its existing workspace.

    ``retained_extra`` reports additional bytes kept by the caller between
    yields, such as selected material references awaiting full authentication.
    Every reader and codec allocation includes that live amount and the fixed
    ``retained`` base. Exhaust the iterator before acting on selected members.
    """
    from .streams import frame_stream
    from demiflow.execution.contracts.record_codec import (
        decode_document, decode_frame, line_limit, read_chunk_bytes,
    )
    identifier(origin)
    if (type(retained) is not int or retained < 0
            or retained_extra is not None and not callable(retained_extra)):
        raise DataflowError('INVALID_CONTRACT', 'Fixed record reader requires bounded retained bytes')

    def retained_now():
        extra = 0 if retained_extra is None else retained_extra()
        if type(extra) is not int or extra < 0:
            raise DataflowError('INVALID_CONTRACT', 'Fixed record reader retained bytes must be a nonnegative integer')
        return retained + extra

    if ref.media_type not in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA) or type(rows) is not int or not 0 < rows <= bounds.max_output_rows:
        raise DataflowError('CORRUPT_ARTIFACT', 'Fixed record material has an invalid original extent')
    stream = frame_stream(store.read(ref, max_bytes=max(1, ref.size_bytes),
                                    chunk_bytes=read_chunk_bytes(bounds)), bounds,
                          check_workspace=lambda size: admit_workspace(size, bounds, retained=retained_now()))
    count = 0
    try:
        while True:
            check_stop()
            line = stream.readline(line_limit(bounds))
            if not line:
                break
            if count >= rows:
                raise DataflowError('CORRUPT_ARTIFACT', 'Fixed record material has extra members')
            raw, item = decode_frame(line, bounds, retained=retained_now() + stream.buffered_bytes)
            del line
            record = decode_document(raw, record_id=item['record_id'], sequence=item['sequence'],
                                     bounds=bounds, retained=retained_now() + stream.buffered_bytes)
            del raw, item
            if (record.sequence != count or record.source_position != {'scope': origin, 'ordinal': count}
                    or record.record_id != identity([origin, count]) or record.payload_ref is not None or record.inline is None
                    or (record.material_refs and ref.media_type != MATERIAL_RECORDS_MEDIA)
                    or record.schema_ref is not None or record.block_partition is not None):
                raise DataflowError('CORRUPT_ARTIFACT', 'Fixed record material changed its original member order')
            count += 1
            yield record
            del record
        if count != rows:
            raise DataflowError('CORRUPT_ARTIFACT', 'Fixed record material is missing original members')
    finally:
        stream.close()
