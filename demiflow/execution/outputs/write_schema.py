"""Target-owned overwrite structure and bounded, nullable column completion.

Existing typed fields keep their physical types and metadata. Text CSV has only
column names; JSON has observable value types but no stored nonnull constraint.
No source rows, progress or publication authority are stored here.
"""
from types import SimpleNamespace

import pyarrow as pa

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_schema import encode_schema


def schema_bounds(limits):
    return SimpleNamespace(max_control_bytes=limits['max_control_bytes'],
        max_batch_bytes=limits['max_batch_bytes'], max_nodes=limits.get('max_nodes', 2048),
        max_depth=limits.get('max_depth', 16))


def check_schema(schema, limits):
    if len(schema.names) != len(set(schema.names)):
        raise DataflowError('INVALID_CONTRACT', 'Write schema has duplicate field names')
    encode_schema(schema, bounds=schema_bounds(limits))
    return schema


def overwrite_schema(target, incoming, limits, *, names_only=False):
    """Keep old columns, rejecting type changes and absent nonnullable fields."""
    check_schema(target, limits)
    check_schema(incoming, limits)
    fields = []
    for field in target:
        index = incoming.get_field_index(field.name)
        if index < 0:
            if not field.nullable:
                raise DataflowError('INVALID_CONTRACT', 'Overwrite omits nonnullable field: ' + field.name)
        else:
            offered = incoming.field(index)
            if names_only:
                field = offered.with_nullable(True)
            elif offered.type != field.type and not pa.types.is_null(offered.type):
                raise DataflowError('INVALID_CONTRACT', 'Overwrite changes existing field type: ' + field.name)
        fields.append(field)
    for field in incoming:
        if field.name not in target.names:
            if not field.nullable or pa.types.is_null(field.type):
                raise DataflowError('INVALID_CONTRACT', 'New overwrite fields require a nullable, explicit type')
            fields.append(field)
    return check_schema(pa.schema(fields, metadata=target.metadata), limits)


def _null_allocation(dtype, rows, depth=0):
    if depth > 16:
        raise DataflowError('BUDGET_EXCEEDED', 'Nullable padding exceeds type depth')
    align = lambda n: 64 * ((n + 63) // 64)
    validity = align((rows + 7) // 8)
    if pa.types.is_null(dtype):
        return 0
    if pa.types.is_struct(dtype):
        return validity + sum(_null_allocation(f.type, rows, depth + 1) for f in dtype)
    if pa.types.is_fixed_size_list(dtype):
        return validity + _null_allocation(dtype.value_type, rows * dtype.list_size, depth + 1)
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_map(dtype):
        width = 8 if pa.types.is_large_list(dtype) else 4
        return validity + align((rows + 1) * width) + _null_allocation(dtype.field(0).type, 0, depth + 1)
    if pa.types.is_string(dtype) or pa.types.is_binary(dtype):
        return validity + align((rows + 1) * 4)
    if pa.types.is_large_string(dtype) or pa.types.is_large_binary(dtype):
        return validity + align((rows + 1) * 8)
    if pa.types.is_fixed_size_binary(dtype):
        # Arrow's bit_width is a signed C int and may overflow for a wide
        # declared binary value. Python byte arithmetic preserves this bound.
        return validity + align(rows * dtype.byte_width)
    try:
        return validity + align((rows * dtype.bit_width + 7) // 8)
    except (ValueError, AttributeError):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'No bounded null padding for ' + str(dtype)) from None


def complete_overwrite(block, schema, limits):
    """Borrow matching columns and allocate only pre-admitted null buffers."""
    if set(block.schema.names) - set(schema.names):
        raise DataflowError('INVALID_CONTRACT', 'Overwrite input structure changed after the first batch')
    allocation, columns = 0, []
    for field in schema:
        index = block.schema.get_field_index(field.name)
        column = block.column(index) if index >= 0 else None
        if column is None or pa.types.is_null(column.type):
            if not field.nullable and block.num_rows:
                raise DataflowError('INVALID_CONTRACT', 'Overwrite needs a nonnull value: ' + field.name)
            allocation += _null_allocation(field.type, block.num_rows)
            columns.append(None)
        else:
            if column.type != field.type:
                raise DataflowError('INVALID_CONTRACT', 'Overwrite changes existing field type: ' + field.name)
            if not field.nullable and column.null_count:
                raise DataflowError('INVALID_CONTRACT', 'Overwrite has null in nonnullable field: ' + field.name)
            columns.append(column)
    # All missing fields coexist with the original input; admit the sum before
    # allocating even the first array. Existing columns keep their backing owner.
    if block.get_total_buffer_size() + allocation > limits['memory_bytes']:
        raise DataflowError('BUDGET_EXCEEDED', 'Overwrite nullable padding exceeds batch workspace')
    columns = [pa.nulls(block.num_rows, type=field.type) if column is None else column
               for field, column in zip(schema, columns)]
    constructor = pa.RecordBatch.from_arrays if isinstance(block, pa.RecordBatch) else pa.Table.from_arrays
    result = constructor(columns, schema=schema)
    logical = limits['max_row_bytes' if result.num_rows == 1 else 'max_batch_bytes']
    if result.nbytes > logical:
        raise DataflowError('BUDGET_EXCEEDED', 'Overwrite output exceeds logical row/batch budget')
    return result


def check_declared_row_fields(row, schema):
    """Reject fields Arrow's explicit nested schema would otherwise discard."""
    import pyarrow as pa

    def fields(value, declared, path):
        if type(value) is not dict:
            return  # Native conversion reports ordinary type mismatches.
        for key in value:
            if key not in declared.names:
                raise ValueError('Lance output has undeclared fields: ' + path + key)
        for field in declared:
            if field.name not in value and not field.nullable:
                raise ValueError('Write omits nonnullable fields: ' + path + field.name)
            visit(value.get(field.name), field.type, path + field.name + '.')

    def visit(value, dtype, path):
        if value is None:
            return
        if pa.types.is_struct(dtype):
            fields(value, dtype, path)
        elif (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)
                or pa.types.is_fixed_size_list(dtype)) and type(value) in (list, tuple):
            for item in value:
                visit(item, dtype.value_type, path)
        elif pa.types.is_map(dtype):
            items = value.items() if type(value) is dict else value
            if type(value) in (dict, list, tuple):
                for item in items:
                    if type(item) in (tuple, list) and len(item) == 2:
                        visit(item[1], dtype.item_type, path)

    fields(row, schema, '')


def complete_nullable(block, schema, limits):
    """Pad target-owned missing fields without projecting or recasting values."""
    extra = set(block.schema.names) - set(schema.names)
    if extra:
        raise ValueError('Lance schema has undeclared fields: ' + ', '.join(sorted(extra)))
    missing = [field for field in schema if block.schema.get_field_index(field.name) < 0]
    if not missing:
        return block
    if any(not field.nullable for field in missing):
        raise ValueError('Write omits nonnullable fields: ' + ', '.join(
            field.name for field in missing if not field.nullable))
    allocation = sum(_null_allocation(field.type, block.num_rows) for field in missing)
    if block.get_total_buffer_size() + allocation > limits['memory_bytes']:
        raise DataflowError('BUDGET_EXCEEDED', 'Nullable fields and retained input exceed publication memory')
    columns, fields = [], []
    for field in schema:
        index = block.schema.get_field_index(field.name)
        column = (pa.nulls(block.num_rows, type=field.type) if index < 0 else block.column(index))
        columns.append(column)
        fields.append(field.with_type(column.type))
    constructor = pa.RecordBatch.from_arrays if isinstance(block, pa.RecordBatch) else pa.Table.from_arrays
    result = constructor(columns, schema=pa.schema(fields, metadata=block.schema.metadata))
    logical = limits['max_row_bytes' if result.num_rows == 1 else 'max_batch_bytes']
    if result.nbytes > logical:
        raise DataflowError('BUDGET_EXCEEDED', 'Nullable output exceeds logical row/batch budget')
    return result


def unify_inferred_nullable(left, right, limits):
    """Unify only previously unknown null types within one finite write scope.

    Field order, metadata and known types stay fixed. This is not numeric
    promotion, schema evolution, projection, or an external target mutation.
    """
    check_schema(left, limits)
    check_schema(right, limits)
    if left.equals(right, check_metadata=True):
        return left

    def fields(a, b):
        return (len(a) == len(b) and all(
            x.name == y.name and x.nullable == y.nullable and x.metadata == y.metadata
            and types(x.type, y.type) for x, y in zip(a, b)))

    def types(a, b):
        if a.equals(b, check_metadata=True) or pa.types.is_null(a) or pa.types.is_null(b):
            return True
        if pa.types.is_struct(a) and pa.types.is_struct(b):
            return fields(a, b)
        if ((pa.types.is_list(a) and pa.types.is_list(b))
                or (pa.types.is_large_list(a) and pa.types.is_large_list(b))
                or (pa.types.is_fixed_size_list(a) and pa.types.is_fixed_size_list(b)
                    and a.list_size == b.list_size)):
            return fields((a.value_field,), (b.value_field,))
        if pa.types.is_map(a) and pa.types.is_map(b):
            return a.keys_sorted == b.keys_sorted and fields((a.key_field, a.item_field),
                                                            (b.key_field, b.item_field))
        return False

    if left.metadata != right.metadata or not fields(left, right):
        raise ValueError('Lance inferred schema changed a known type, field, or metadata')
    return check_schema(pa.unify_schemas((left, right)), limits)


def cast_inferred_nullable(block, schema, limits, *, retained_bytes=0):
    """Cast a staged null-bearing batch before allocation under its same grant."""
    if type(retained_bytes) is not int or retained_bytes < 0:
        raise DataflowError('INVALID_CONTRACT', 'Previous native batch retention must be finite bytes')
    if block.schema.equals(schema, check_metadata=True):
        return block
    if not unify_inferred_nullable(block.schema, schema, limits).equals(schema, check_metadata=True):
        raise ValueError('Lance staged schema differs from its prepared inference')
    from demiflow.execution.contracts.record_codec import cast_allocation
    from .batch_conversion import native_writer_workspace
    allocation = cast_allocation(pa.Table.from_batches([block]) if isinstance(block, pa.RecordBatch)
                                 else block, schema)
    # Retained input, cast output and the two original writer copies coexist.
    output = block.nbytes + allocation
    required = retained_bytes + block.get_total_buffer_size() + allocation + 2*output
    required += native_writer_workspace(schema, schema_bounds(limits))
    logical = limits['max_row_bytes' if block.num_rows == 1 else 'max_batch_bytes']
    if required > limits['memory_bytes'] or output > logical:
        raise DataflowError('BUDGET_EXCEEDED', 'Inferred nullable cast exceeds original publication workspace')
    result = block.cast(schema, safe=True)
    if result.nbytes > logical:
        raise DataflowError('BUDGET_EXCEEDED', 'Inferred nullable cast exceeds logical row/batch bound')
    return result
