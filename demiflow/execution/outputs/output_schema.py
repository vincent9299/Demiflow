"""One bounded output schema, preserving types and adding only nullable fields.

This is a read/format projection over original immutable leaves. It creates no
work, progress, commit, schema registry or replacement for original row identity.
"""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_schema import encode_schema


def _changed(message):
    raise DataflowError('SOURCE_CHANGED', message)


def merge_schema(left, right, bounds):
    import pyarrow as pa
    for schema in (left, right):
        if schema is not None:
            encode_schema(schema, bounds=bounds)
            if len(set(schema.names)) != len(schema):
                _changed('Output schema has duplicate field names')
    if left is None:
        return right
    if left.equals(right, check_metadata=True):
        # One unchanged declaration already supplies its canonical field order.
        # Sorting is needed when reconciling different schemas, not when
        # publishing the same typed source or explicit projection unchanged.
        return left
    if left.metadata != right.metadata:
        _changed('Output schema metadata changed')
    a, b = {f.name: f for f in left}, {f.name: f for f in right}
    fields = []
    for name in sorted(a.keys() | b.keys()):
        if name in a and name in b:
            if not a[name].equals(b[name], check_metadata=True):
                _changed('Output field type, nullability or metadata changed: ' + name)
        else:
            field = a.get(name, b.get(name))
            if not field.nullable or pa.types.is_null(field.type):
                _changed('Missing output fields require an explicit nullable type: ' + name)
        fields.append(a.get(name, b.get(name)))
    result = pa.schema(fields, metadata=left.metadata)
    encode_schema(result, bounds=bounds)
    return result


def check_subset(incoming, target, bounds):
    merged = merge_schema(target, incoming, bounds)
    if set(merged.names) != set(target.names):
        _changed('Output leaf contains a field outside its sealed output schema')


def project_batch(batch, target, bounds, *, retained=0):
    """Borrow original arrays and admit all missing-column buffers before allocation."""
    import pyarrow as pa
    from .write_schema import _null_allocation
    check_subset(batch.schema, target, bounds)
    allocation = sum(_null_allocation(f.type, batch.num_rows)
                     for f in target if f.name not in batch.schema.names)
    if (batch.get_total_buffer_size() + allocation > bounds.max_batch_bytes
            or retained + batch.get_total_buffer_size() + allocation > bounds.max_resident_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Output nullable projection exceeds its original read window')
    columns = [batch.column(batch.schema.get_field_index(f.name)) if f.name in batch.schema.names
               else pa.nulls(batch.num_rows, type=f.type) for f in target]
    factory = pa.RecordBatch.from_arrays if isinstance(batch, pa.RecordBatch) else pa.Table.from_arrays
    return factory(columns, schema=target)


def project_row(row, incoming, target, bounds):
    """Complete only missing nullable fields; never infer or cast existing types."""
    from collections.abc import Mapping
    from demiflow.data.runtime_contract import check_size
    if incoming is not None:
        check_subset(incoming, target, bounds)
    if not isinstance(row, Mapping) or set(row) - set(target.names):
        _changed('Output row differs from its sealed mapping schema')
    for field in target:
        if row.get(field.name) is None and not field.nullable:
            _changed('Output row omits a nonnullable field: ' + field.name)
    size = check_size(row, bounds.max_resident_bytes)
    if 2 * size + 128 * len(target) > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Output nullable row projection exceeds its read window')
    result = {field.name: row.get(field.name) for field in target}
    check_size(result, bounds.max_row_bytes)
    return result


class OutputFormat:
    """Accumulate current bounded schema facts, never a list of historical schemas."""
    def __init__(self, store, bounds):
        from demiflow.execution.storage.record_schema import RecordSchemas
        self.schemas = RecordSchemas(store=store, bounds=bounds)
        self.bounds, self.schema, self.columns = bounds, None, None
        self.non_mapping = False

    def add(self, value):
        if value['non_mapping_values']:
            self.non_mapping, self.schema, self.columns = True, None, None
        if self.non_mapping:
            return
        columns = value['columns']
        current = self.schemas.read(ArtifactRef(**value['schema_ref'])) if value['schema_ref'] is not None else None
        if current is not None:
            if columns is not None and set(columns) != set(current.names):
                _changed('Output column names differ from their declared schema')
            if self.schema is None and self.columns is not None and set(self.columns) != set(current.names):
                _changed('Untyped output columns cannot silently disappear during schema growth')
            self.schema = merge_schema(self.schema, current, self.bounds)
        elif self.columns is not None and columns is not None and set(self.columns) != set(columns):
            _changed('Changed output columns require explicit nullable schema facts')
        self.columns = self.schema.names if self.schema is not None else (
            self.columns if columns is None else columns)

    def fields(self):
        ref = self.schemas.put(self.schema)
        return dict(columns=self.columns, schema_ref=asdict(ref) if ref is not None else None,
                    non_mapping_values=self.non_mapping)
