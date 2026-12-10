"""Bounded shared Arrow batches behind the original, still per-row Record.

Only this versioned MIME changes ref payload interpretation. Old row bytes,
identity, source positions and commit/cursor authorities remain unchanged.
"""
from demiflow.execution.storage.streams import store_mapped_arrow
from demiflow.execution.storage.streams import put_arrow_batch
from demiflow.execution.contracts.record_codec import ArrowPayload, _MAX_ROWS, _resident_budget, _window, row_upper

from demiflow.execution.contracts.record_codec import ARROW_BATCH_MEDIA


import hashlib
import json


from demiflow.execution.contracts.dataflow_errors import DataflowError


def publish_batch(batch, *, reader, fragment_id, start):
    """Return one shared ref or None for the original row fallback.

    All preallocation checks precede IPC serialization. Arrow native scanner
    allocation is additionally constrained by its existing row/batch admission.
    """
    import pyarrow as pa
    from demiflow.execution.contracts.record_schema import encode_schema
    bounds, services = reader._services.bounds, reader._services
    if not 0 < batch.num_rows <= _MAX_ROWS or batch.get_total_buffer_size() > _window(bounds, getattr(services, 'assignment', None)):
        return None
    sizes = [row_upper(batch, i) for i in range(batch.num_rows)]
    # A conservative estimate must not reject an otherwise legal row.
    if any(n is None or n > bounds.max_row_bytes for n in sizes):
        return None
    schema = encode_schema(batch.schema, bounds=bounds)
    header = dict(v=1, source_id=reader._snapshot.source_id, split_id=reader._split.split_id,
        version=reader._version, fragment_id=fragment_id, start=start, count=batch.num_rows,
        schema=hashlib.sha256(schema).hexdigest(), sizes=sizes)
    raw_header = json.dumps(header, sort_keys=True, separators=(',', ':')).encode()
    if len(raw_header) > min(8192, bounds.max_control_bytes):
        return None
    # Arrow's size helper includes the record message metadata and padding;
    # serialized schema includes its encapsulation. Add frame/EOS/alignment
    # headroom, not an unrelated 64 KiB floor that disables ordinary batches.
    estimate = pa.ipc.get_record_batch_size(batch) + len(schema) + len(raw_header) + 256
    prefetched = min(bounds.max_batch_bytes,
                     reader._arrow_scan_rows * bounds.max_row_bytes)
    peak = prefetched + batch.get_total_buffer_size() + _window(bounds, getattr(services, 'assignment', None)) + 8*estimate
    if estimate > _window(bounds, getattr(services, 'assignment', None)) or peak > _resident_budget(bounds, getattr(services, 'assignment', None)):
        return None
    # Ref/provenance metadata can be wider than a tiny legal inline row. Check
    # both the original transfer and terminal/pending frame before publishing
    # any batch artifact. The dummy digest/key have the original store's fixed
    # 64-hex shape; maximum offset/sequence/bytes conservatively bound this batch.
    from demiflow.execution.contracts.dataflow import ArtifactRef, Record
    from demiflow.execution.contracts.record_codec import _encode_record_document
    from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
    position = dict(version=reader._version, fragment_id=fragment_id,
                    row_offset=start + batch.num_rows - 1)
    probe = Record('0'*64, position,
        ArtifactRef('0'*64, estimate, reader._schema_ref.store_id, '0'*64, ARROW_BATCH_MEDIA),
        None, max(sizes), reader._next_sequence + batch.num_rows - 1, reader._schema_ref)
    try:
        transfer = _encode_record_document(probe, max_bytes=bounds.max_row_bytes)
        document(dict(record_id=probe.record_id, sequence=probe.sequence,
                      document=transfer.decode()), min(bounds.max_row_bytes, bounds.max_control_bytes))
    except DataflowError as exc:
        if exc.code != 'BUDGET_EXCEEDED':
            raise
        return None
    except RecoveryContractError:
        return None
    ref = put_arrow_batch(batch, raw_header, estimate, ARROW_BATCH_MEDIA, services.store)
    return ref, sizes


def publish_source_rows(batch, *, reader, position_at, retained_bytes):
    """Share fixed-source columns under the original per-record identities and cursors."""
    from types import SimpleNamespace
    from demiflow.execution.contracts.recovery_contract import identity
    offset = 0
    while offset < batch.num_rows:
        reader._services.check_stop()
        count = min(_MAX_ROWS, batch.num_rows - offset)
        while True:
            part = batch.slice(offset, count)
            bindings = []
            for index in range(count):
                position = position_at(offset + index)
                key = identity([reader._snapshot.source_id, reader._split.split_id, position])
                bindings.append((key, SimpleNamespace(source_position=position, sequence=0)))
            records = store_mapped_arrow(part, bindings, reader._schema_ref, store=reader._services.store, bounds=reader._services.bounds, assignment=getattr(reader._services, "assignment", None),
                                        retained_bytes=batch.get_total_buffer_size() + retained_bytes)
            if records is not None:
                for record in records:
                    yield ArrowPayload(record.payload_ref, record.encoded_bytes)
                break
            if count == 1:
                if part.nbytes > reader._services.bounds.max_row_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'source row exceeds max_row_bytes')
                yield fallback_row(part, 0)
                break
            count //= 2
        offset += count


def compact_scan_batches(batches, *, services, target_rows):
    """Coalesce adjacent native pieces of one ordered fragment under its existing grant."""
    import pyarrow as pa
    target_rows = min(_MAX_ROWS, target_rows)
    maximum = _window(services.bounds, getattr(services, 'assignment', None))
    pieces = []
    rows = retained = 0
    def flush():
        if len(pieces) == 1:
            return pieces.pop()
        table = pa.Table.from_batches(pieces).combine_chunks()
        pieces.clear()
        return table.to_batches()[0]
    try:
        for batch in batches:
            services.check_stop()
            if not batch.num_rows:
                continue
            size = batch.get_total_buffer_size()
            if pieces and (rows + batch.num_rows > target_rows or retained + size > maximum):
                yield flush()
                rows = retained = 0
            pieces.append(batch)
            rows += batch.num_rows
            retained += size
            if rows >= target_rows or retained >= maximum:
                yield flush()
                rows = retained = 0
        if pieces:
            yield flush()
    finally:
        batches.close()


def fallback_row(batch, index):
    """The existing typed-row path, also the pure-copy negative-test seam."""
    return batch.slice(index, 1).to_pylist()[0]


# Yielded in place of a row when the owner account refused a new native
# hold (CAPACITY_PENDING): nothing advanced, the same block is retried on the
# next pull. Every layer passes it through without moving its position.
NATIVE_PENDING = object()


def native_source_rows(batch, *, reader, extra_fields=(), layout_target_bytes=None):
    """Keep fixed Arrow parents in bounded, unbound native row layouts.

    None permits the original fallback for unsupported physical types. An
    invalid layout or exceeded budget is an error. No artifact, column copy,
    fabricated source identity or transport is created here.
    """
    import pyarrow as pa
    from demiflow.execution.contracts.record_schema import encode
    from demiflow.execution.contracts.record_codec import _encode_value
    bounds = reader._services.bounds
    schemas = {}

    def supported(array):
        kind = array.type
        if pa.types.is_struct(kind):
            if array.offset or any(not supported(array.field(i)) for i in range(kind.num_fields)):
                return False
        elif pa.types.is_list(kind) or pa.types.is_large_list(kind):
            if not supported(array.values):
                return False
        elif not (pa.types.is_boolean(kind) or pa.types.is_integer(kind) or pa.types.is_floating(kind)
                  or pa.types.is_decimal(kind) or pa.types.is_temporal(kind)
                  or pa.types.is_fixed_size_binary(kind) or pa.types.is_binary(kind)
                  or pa.types.is_string(kind) or pa.types.is_large_binary(kind) or pa.types.is_large_string(kind)):
            return False
        schemas[kind] = encode(pa.schema([pa.field('value', kind)]), bounds=bounds)
        return True

    if len(set(batch.schema.names)) != len(batch.schema.names):
        return None
    if any(not supported(column) for column in batch.columns):
        return None
    additions = tuple((name, _encode_value(value)) for name, value in extra_fields)
    replaced = {name for name, _ in additions}

    def rows():
        from demiflow.execution.contracts.buffer_layout import (
            BufferBlock, BufferRowRef, retained_buffer_bytes, layout_bytes, validate_buffer_layout)
        from demiflow.execution.contracts.record_codec import metadata_structure_bound, admit_workspace
        from demiflow.execution.contracts.dataflow_codec import _walk_budget
        from demiflow.execution.contracts.dataflow import stage_resident_bytes
        from .source_readers import FileReader
        values, buffers, spans, indices = [], [], [], {}

        def array_node(array):
            kind = array.type
            children = ([array_node(array.field(i)) for i in range(kind.num_fields)]
                        if pa.types.is_struct(kind) else [array_node(array.values)]
                        if pa.types.is_list(kind) or pa.types.is_large_list(kind) else [])
            slots = []
            for buffer in array.buffers()[:kind.num_buffers]:
                if buffer is None:
                    slots.append(None)
                    continue
                key = buffer.address, buffer.size
                if key not in indices:
                    indices[key] = len(buffers)
                    buffers.append(memoryview(buffer).cast('B').toreadonly())
                    spans.append(dict(length=buffer.size, alignment=1))
                slots.append(indices[key])
            values.append(dict(kind='arrow_array', type_schema=schemas[kind], length=len(array),
                offset=array.offset, null_count=array.null_count, buffer_indices=slots, children=children))
            return len(values) - 1

        columns = [(name, array_node(column)) for name, column in zip(batch.schema.names, batch.columns)]
        columns = [(name, column) for name, column in columns if name not in replaced]
        extras = []
        for name, value in additions:
            values.append(dict(kind='scalar', value=value))
            extras.append([name, len(values) - 1])
        views = tuple(buffers)
        # Include projected-away columns retained by the original batch owner.
        backing = max(batch.get_total_buffer_size(), retained_buffer_bytes(views))
        if backing > bounds.max_batch_bytes:
            raise DataflowError('BUDGET_EXCEEDED',
                                'Native source backing exceeds max_batch_bytes')
        base = dict(schema='demiflow.buffer_layout.v1', records=[], values=values, buffers=spans)
        maximum = 2**63 - 1
        row_nodes = [dict(kind='arrow_element', array_index=maximum, row_index=maximum)
                     for _ in columns]
        row_nodes.append(dict(kind='mapping', fields=[[name, maximum] for name, _ in columns] + extras))
        row_template = [dict(value_index=maximum), row_nodes]
        def nodes(value):
            if type(value) is dict:
                return 1 + sum(nodes(key) + nodes(item) for key, item in value.items())
            if type(value) in (tuple, list):
                return 1 + sum(nodes(item) for item in value)
            return 1
        base_nodes, row_count = nodes(base), nodes(row_template)
        base_bytes = max(len(layout_bytes(base)), _walk_budget(base, bounds.max_depth)[1])
        row_bytes = max(len(layout_bytes(row_template)), _walk_budget(row_template, bounds.max_depth)[1]) + 2
        count = min(512, (min(65536, bounds.max_nodes) - base_nodes) // row_count,
                    (min(1024 * 1024, bounds.max_control_bytes) - base_bytes) // row_bytes)
        if layout_target_bytes is not None:
            # A wider decoder batch need not give each row its whole layout.
            # This is a grouping target; the original hard count still proves
            # that even a single wide descriptor fits the control/node limits.
            count = min(count, max(1, (layout_target_bytes - base_bytes) // row_bytes))
        if count < 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Arrow source layout cannot fit one bounded row')
        base_memory = metadata_structure_bound(base)
        row_memory = metadata_structure_bound(row_template)
        previous_block = reader._native_source_block
        previous_hold = reader._native_source_hold
        block_hold = None
        try:
            for start in range(0, batch.num_rows, count):
                reader._services.check_stop()
                size = min(count, batch.num_rows - start)
                metadata = 3 * (base_memory + size * row_memory)
                # FileReader already holds this batch in its decoder window.
                extra = metadata + (0 if isinstance(reader, FileReader) else backing)
                peak = reader.buffered_bytes + extra
                shared = getattr(reader, '_shared_frame_call', None)
                if shared is not None:
                    shared(admit_workspace, peak, bounds, _frame_source_reader_growth=reader)
                else:
                    admit_workspace(peak, bounds,
                        resident_bytes=stage_resident_bytes(getattr(reader._services, 'assignment', None)),
                        retained=reader.retained_bytes - reader.buffered_bytes)
                current, records = list(values), []
                for index in range(start, start + size):
                    fields = []
                    for name, column in columns:
                        current.append(dict(kind='arrow_element', array_index=column, row_index=index))
                        fields.append([name, len(current) - 1])
                    current.append(dict(kind='mapping', fields=fields + extras))
                    records.append(dict(value_index=len(current) - 1))
                layout = dict(schema='demiflow.buffer_layout.v1', records=records, values=current, buffers=spans)
                validate_buffer_layout(layout, views, bounds=bounds, allow_unbound=True)
                block = BufferBlock(layout, views, batch, backing)
                # The previous chunk's block is released by this reader first
                # (its exposed rows are held by their downstream owners).
                def release_previous():
                    reader._native_source_block = previous_block
                    reader._native_source_hold = previous_hold
                reader._native_remove(block_hold, release_previous)
                # The block is a hold before any row of it is exposed; its
                # workspace was admitted in the frame just above. It stands for
                # the block layout charge and the body: the reader's own
                # backing, or for FileReader the decoder-held batch body that is
                # already charged (it moves from the residual to this hold).
                file_body = batch.get_total_buffer_size() if isinstance(reader, FileReader) else 0
                def install():
                    reader._native_source_block = block
                    reader._native_source_hold = metadata + (0 if isinstance(reader, FileReader) else backing)
                block_hold = None
                while block_hold is None:
                    try:
                        block_hold = reader._native_add(block, 'block', admitted=True, install=install,
                            represented=metadata + (file_body if isinstance(reader, FileReader) else backing),
                            preinstalled=file_body)
                    except DataflowError as error:
                        if error.code != 'CAPACITY_PENDING':
                            raise
                        # Refused before exposure: no row of this block exists
                        # yet; retry the same block after a real wake.
                        yield NATIVE_PENDING
                del current, records, layout
                for index in range(size):
                    yield BufferRowRef(block, index)
                del block
        finally:
            def release():
                reader._native_source_block = previous_block
                reader._native_source_hold = previous_hold
            if block_hold is None:
                release()
            reader._native_remove(block_hold, release)

    return rows()
