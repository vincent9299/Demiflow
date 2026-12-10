"""Map an original terminal Arrow batch to existing native Record views.

Only platform layout/lineage adaptation lives here. The source algorithm is
not called again, and the original packed result remains its backing owner.
"""

def native_arrow_records(packed, *, schema_ref, bounds, admit):
    import json
    import pyarrow as pa
    from demiflow.execution.contracts.buffer_layout import BufferBlock, BufferRowRef, retained_buffer_bytes
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_schema import encode
    from demiflow.execution.contracts.record_codec import _typed_shape
    from demiflow.execution.contracts.recovery_contract import identity

    batch = pa.RecordBatch.from_struct_array(packed.column(0))
    positions = pa.RecordBatch.from_struct_array(packed.column(1))
    lineage = json.loads(packed.schema.metadata[b'demiflow.result.positions.v1'])
    def make_record(index, row, size):
        position = {name: column[index].as_py() for name, column in zip(positions.schema.names, positions.columns)}
        position['version'] = lineage['version']
        source = identity([lineage['source'], lineage['split'], position])
        return Record(identity([lineage['occurrence'], source]), position, None, row,
            size, lineage['sequence'] + index, schema_ref)
    return _native_batch_records(batch, owner=packed, bounds=bounds, admit=admit, make_record=make_record)


def native_source_records(pending, *, bounds, admit):
    """Keep 05's ordinary Record identity over its original native slice."""
    from demiflow.execution.contracts.dataflow import Record
    def make_record(index, row, size):
        original = pending.identity_at(index)
        if original.schema_ref is None:
            from demiflow.execution.contracts.dataflow_errors import DataflowError
            raise DataflowError('UNSUPPORTED_CAPABILITY',
                'Native source has no original ordinary Record schema identity')
        return Record(original.record_id, original.source_position, None, row, size,
            original.sequence, original.schema_ref, material_refs=original.material_refs)
    return _native_batch_records(pending.rows, owner=pending.rows, bounds=bounds,
                                 admit=admit, make_record=make_record)


def _native_batch_records(batch, *, owner, bounds, admit, make_record):
    import pyarrow as pa
    from demiflow.execution.contracts.buffer_layout import BufferBlock, BufferRowRef, retained_buffer_bytes
    from demiflow.execution.contracts.record_schema import encode
    from demiflow.execution.contracts.record_codec import _typed_shape
    arrays, schemas = [], {}

    def supported(array):
        kind = array.type
        if pa.types.is_struct(kind):
            # A sliced struct's child offset needs a separate layout proof.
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
        arrays.append(array)
        schemas[kind] = encode(pa.schema([pa.field('value', kind)]), bounds=bounds)
        return True

    if any(not supported(column) for column in batch.columns):
        return None  # Existing durable reader supports this non-native Arrow type.
    # Bound the finite layout and Record shells before constructing them. Full
    # parent buffers remain pinned even when this batch is a small slice.
    backing = owner.get_total_buffer_size()
    metadata = (8192 + sum(1024 + 8 * len(schemas[array.type]) for array in arrays)
                + batch.num_rows * (2048 + sum(512 + 8 * len(name) for name in batch.schema.names)))
    admit(backing + 3 * metadata)
    values, buffers, spans = [], [], []
    backing_indices = {}

    def array_node(array):
        kind = array.type
        children = ([array_node(array.field(i)) for i in range(kind.num_fields)]
                    if pa.types.is_struct(kind) else [array_node(array.values)]
                    if pa.types.is_list(kind) or pa.types.is_large_list(kind) else [])
        indices = []
        for buffer in array.buffers()[:kind.num_buffers]:
            if buffer is None:
                indices.append(None)
                continue
            key = buffer.address, buffer.size
            if key not in backing_indices:
                backing_indices[key] = len(buffers)
                buffers.append(memoryview(buffer).cast('B').toreadonly())
                spans.append({'length': buffer.size, 'alignment': 1})
            indices.append(backing_indices[key])
        values.append(dict(kind='arrow_array', type_schema=schemas[kind], length=len(array),
            offset=array.offset, null_count=array.null_count, buffer_indices=indices, children=children))
        return len(values) - 1

    columns = [array_node(column) for column in batch.columns]
    rows = []
    for index in range(batch.num_rows):
        fields = []
        for name, column in zip(batch.schema.names, columns):
            values.append(dict(kind='arrow_element', array_index=column, row_index=index))
            fields.append([name, len(values) - 1])
        values.append(dict(kind='mapping', fields=fields))
        rows.append({'value_index': len(values) - 1})
    layout = dict(schema='demiflow.buffer_layout.v1', records=rows, values=values, buffers=spans)
    views = tuple(buffers)
    block = BufferBlock(layout, views, owner, max(backing, retained_buffer_bytes(views)))
    result = []
    for index in range(batch.num_rows):
        row = BufferRowRef(block, index)
        size = _typed_shape(row, bounds.max_row_bytes, need='encoded')[0]
        result.append(make_record(index, row, size))
    return tuple(result)
