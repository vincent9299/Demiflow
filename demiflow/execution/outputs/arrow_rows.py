"""A bounded terminal IPC leaf containing original values and their pinned row positions."""
import json

from ..contracts.dataflow import Record
from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity

_POSITION_FIELDS = ('fragment_id', 'row_offset', 'row_id')


def pack_result(batch, positions, *, source_id, split_id, version, occurrence, sequence, bounds):
    import pyarrow as pa
    if (positions.num_rows != batch.num_rows or tuple(positions.schema.names) != _POSITION_FIELDS
            or any(not pa.types.is_integer(col.type) or col.null_count for col in positions.columns)):
        raise DataflowError('INVALID_CONTRACT', 'terminal Arrow rows need one pinned source position per row')
    lineage = {'source': source_id, 'split': split_id, 'version': version, 'occurrence': occurrence,
               'sequence': sequence}
    fields = [pa.field('value', pa.struct(list(batch.schema)), metadata=batch.schema.metadata),
              pa.field('position', pa.struct(list(positions.schema)))]
    schema = pa.schema(fields, metadata={b'demiflow.result.positions.v1': document(lineage, bounds.max_control_bytes)})
    return pa.RecordBatch.from_arrays([batch.to_struct_array(), positions.to_struct_array()], schema=schema)


_SOURCE_ROWS_KEY = b'demiflow.source.rows.v1'
_RESULT_ROWS_KEY = b'demiflow.result.positions.v1'


def source_batch_leaf(batch, identities, *, bounds):
    """Label one original source batch with its rows' original Record identities.

    The returned Arrow batch shares the body: only the schema metadata gains the
    source identity leaf (``demiflow.source.rows.v1``), encoded by the
    contracts codec in batch order. No row is copied, no identity is derived
    and the business schema is unchanged. One identity per row, one schema for
    the whole batch, and the original row and metadata bounds are checked
    before the labelled batch exists.
    """
    import pyarrow as pa
    from demiflow.execution.contracts.source_native import SourceNativeIdentity, encode_source_rows
    if type(batch) is not pa.RecordBatch:
        raise DataflowError('INVALID_CONTRACT', 'Source leaf requires the original Arrow RecordBatch')
    if type(identities) not in (tuple, list) or len(identities) != batch.num_rows:
        raise DataflowError('FENCED', 'Source identity count differs from its original batch')
    if any(type(identity) is not SourceNativeIdentity for identity in identities):
        raise DataflowError('INVALID_CONTRACT', 'Source leaf needs original typed identities')
    metadata = dict(batch.schema.metadata or {})
    if _SOURCE_ROWS_KEY in metadata or _RESULT_ROWS_KEY in metadata:
        raise DataflowError('INVALID_CONTRACT', 'Arrow leaf cannot carry two identity authorities')
    if len({identity.schema_ref for identity in identities}) > 1:
        raise DataflowError('INVALID_CONTRACT', 'One source batch has one original schema')
    if batch.num_rows > bounds.max_output_rows or batch.get_total_buffer_size() > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source batch exceeds its original read window')
    validate_row_sizes(batch, bounds.max_row_bytes)
    raw = encode_source_rows(tuple(identities), bounds=bounds)
    if len(raw) > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Source identities exceed the original control budget')
    metadata[_SOURCE_ROWS_KEY] = raw
    return batch.replace_schema_metadata(metadata)


def validate_row_sizes(batch, maximum):
    """Prove existing typed-row limits in bulk. Ambiguous rows use the original exact codec."""
    from demiflow.execution.contracts.record_codec import _value_upper
    from demiflow.execution.contracts.record_codec import _encode_payload
    names = sum(8 + len(json.dumps(name, ensure_ascii=False).encode()) for name in batch.schema.names)
    def check(start, count):
        part = batch.slice(start, count)
        upper = (32 + names) * count
        for col in part.columns:
            amount = _value_upper(col)
            if amount is None:
                break
            upper += amount
        else:
            if upper <= maximum:
                return
        if count == 1:
            _encode_payload(part.to_pylist()[0], max_bytes=maximum)
        else:
            half = count // 2
            check(start, half)
            check(start + half, count - half)
    if batch.num_rows:
        check(0, batch.num_rows)


class PublishedArrowRows:
    """One authenticated result batch; Record consumers can reconstruct original provenance."""
    def __init__(self, ref, *, rows, first, schema_ref, schemas, nullable_projection=False):
        import pyarrow as pa
        from demiflow.execution.contracts.record_codec import _uncompressed_ipc
        from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA
        bounds = schemas.bounds
        if (ref.media_type != ARROW_STREAM_MEDIA or type(rows) is not int or not 0 < rows <= bounds.max_output_rows
                or not 0 < ref.size_bytes <= bounds.max_batch_bytes
                or 6 * ref.size_bytes + 65536 > bounds.max_resident_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'terminal Arrow result exceeds original read window')
        schema = schemas.read(schema_ref)
        raw = b''.join(schemas.store.read(ref, max_bytes=ref.size_bytes))
        buf = pa.py_buffer(raw)
        _uncompressed_ipc(buf, bounds)
        with pa.ipc.open_stream(buf, options=pa.ipc.IpcReadOptions(ensure_alignment=pa.ipc.Alignment.DataTypeSpecific)) as reader:
            result = reader.read_next_batch()
            if next(reader, None) is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow leaf contains additional batches')
        result.validate(full=True)
        self.identities = None
        if _SOURCE_ROWS_KEY in (result.schema.metadata or {}):
            # A source identity leaf: the body is the business batch itself and
            # every row carries its original Record identity verbatim.
            self._read_source_leaf(result, rows=rows, schema=schema, schema_ref=schema_ref, ref=ref,
                                   bounds=bounds, nullable_projection=nullable_projection)
            return
        if (schema is None or result.num_rows != rows or result.schema.names != ['value', 'position']
                or not pa.types.is_struct(result.column(0).type) or not pa.types.is_struct(result.column(1).type)
                or result.column(0).null_count or result.column(1).null_count):
            raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow batch shape differs from its publication')
        value = pa.RecordBatch.from_struct_array(result.column(0))
        value = value.replace_schema_metadata(result.schema.field(0).metadata)
        if nullable_projection:
            from .output_schema import project_batch
            self.batch = project_batch(value, schema, bounds, retained=6 * ref.size_bytes + 65536)
        else:
            if not value.schema.equals(schema, check_metadata=True):
                raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow batch differs from its declared schema')
            self.batch = value
        self.positions = pa.RecordBatch.from_struct_array(result.column(1))
        if (tuple(self.positions.schema.names) != _POSITION_FIELDS
                or any(not pa.types.is_integer(col.type) or col.null_count for col in self.positions.columns)):
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid terminal source positions')
        try:
            self.lineage = json.loads((result.schema.metadata or {})[b'demiflow.result.positions.v1'])
            if (set(self.lineage) != {'source','split','version','occurrence','sequence'}
                    or type(self.lineage['sequence']) is not int or not 0 <= self.lineage['sequence'] < 2**63
                    or first is not None and self.lineage['sequence'] != first
                    or type(self.lineage['version']) is not int
                    or any(not isinstance(self.lineage[k], str) or not self.lineage[k]
                           for k in ('source','split','occurrence'))):
                raise ValueError('invalid lineage')
        except (KeyError, TypeError, ValueError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'invalid terminal Arrow lineage') from exc
        self.schema_ref = schema_ref
        self.bounds = bounds
        self.index = 0
        self.bytes = self.batch.get_total_buffer_size() + self.positions.get_total_buffer_size() + ref.size_bytes

    def _read_source_leaf(self, result, *, rows, schema, schema_ref, ref, bounds, nullable_projection):
        from demiflow.execution.contracts.source_native import source_rows_metadata
        if schema is None or result.num_rows != rows:
            raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow batch shape differs from its publication')
        # The contracts codec refuses a leaf carrying both identity authorities
        # and an identity count that differs from the rows.
        identities = source_rows_metadata(result, bounds=bounds)
        if any(identity.schema_ref != schema_ref for identity in identities):
            raise DataflowError('CORRUPT_ARTIFACT', 'source identity differs from its declared schema')
        metadata = {key: value for key, value in (result.schema.metadata or {}).items()
                    if key != _SOURCE_ROWS_KEY}
        value = result.replace_schema_metadata(metadata or None)
        if nullable_projection:
            from .output_schema import project_batch
            self.batch = project_batch(value, schema, bounds, retained=6 * ref.size_bytes + 65536)
        else:
            if not value.schema.equals(schema, check_metadata=True):
                raise DataflowError('CORRUPT_ARTIFACT', 'terminal Arrow batch differs from its declared schema')
            self.batch = value
        self.identities, self.positions, self.lineage = identities, None, {}
        self.schema_ref, self.bounds, self.index = schema_ref, bounds, 0
        # The decoded identities stay alive beside the batch and its IPC body.
        self.bytes = (self.batch.get_total_buffer_size() + ref.size_bytes
                      + 4 * len(result.schema.metadata[_SOURCE_ROWS_KEY]))

    def row_workspace(self):
        """Bound the current row's Python value, position and typed encoding.

        The value bound comes from Arrow offsets and type metadata before any
        scalar is built. A type without that structural bound is refused here
        (UNSUPPORTED_CAPABILITY), before conversion; no byte estimate is
        admitted in its place.
        """
        from sys import getsizeof
        from .row_memory import arrow_row_bound
        current = self.batch.slice(self.index, 1)
        cells = len(current.schema)
        value = arrow_row_bound(self.batch, self.index)
        # Typed JSON: every Arrow byte expands at most sixfold (escapes), every
        # cell adds a bounded scalar/tag, and the producer already proved the
        # row inside max_row_bytes (validate_row_sizes).
        names = sum(8 + 4 * len(name) for name in current.schema.names)
        encoded = min(self.bounds.max_row_bytes, 6 * current.nbytes + 64 * cells + names + 256)
        position = 256 + 32 * 4 + 4 * (getsizeof('row_offset') + getsizeof(2**63))
        return value + encoded + position + 1024

    def record(self, *, admit=None):
        from demiflow.execution.contracts.record_codec import _encode_payload
        i, lineage = self.index, self.lineage
        if admit is not None:
            # Before to_pylist: the caller composes this bound with its own
            # retained window and this batch's authenticated parent buffers.
            admit(self.row_workspace())
        value = self.batch.slice(i, 1).to_pylist()[0]
        if self.identities is not None:
            # The original Record, exactly: nothing is derived from the terminal.
            from demiflow.execution.contracts.dataflow import thaw_json
            original = self.identities[i]
            return Record(original.record_id, thaw_json(original.source_position), None, value,
                          len(_encode_payload(value, max_bytes=self.bounds.max_row_bytes)), original.sequence,
                          original.schema_ref, material_refs=original.material_refs)
        position = self.positions.slice(i, 1).to_pylist()[0]
        position['version'] = lineage['version']
        source_record = identity([lineage['source'], lineage['split'], position])
        return Record(identity([lineage['occurrence'], source_record]), position, None, value,
                      len(_encode_payload(value, max_bytes=self.bounds.max_row_bytes)), lineage['sequence'] + i,
                      self.schema_ref)

    def values(self, *, retained=None):
        # The fast path admits primitive Arrow columns only. Charge values, containers,
        # and the authenticated IPC batch before retaining converted Python rows.
        # ``retained`` reports the caller's other live read holdings at each
        # chunk, so both share one resident grant instead of two full ones.
        start = self.index
        while start < self.batch.num_rows:
            count = min(256, self.batch.num_rows - start)
            available = self.bounds.max_resident_bytes - self.bytes - (retained() if retained is not None else 0)
            while True:
                batch = self.batch.slice(start, count)
                workspace = 8 * batch.nbytes + count * (256 + 128 * len(batch.schema))
                if workspace <= available:
                    break
                if count == 1:
                    raise DataflowError('BUDGET_EXCEEDED', 'terminal Python row exceeds read workspace')
                count //= 2
            rows = batch.to_pylist()
            yield from rows
            del rows
            start += count
