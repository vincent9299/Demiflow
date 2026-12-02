"""Public row copy bounds without encoding or constructing another payload."""
from collections.abc import Mapping
from sys import getsizeof

from ..contracts.dataflow_errors import DataflowError


def thaw_bound(value, bounds):
    """Input native storage plus mutable-container growth covers the owned copy.

    Mapping proxies and frozen lists are smaller than public dict/list values.
    Reuse the native measurement and add the same closed container ceilings
    used by the JSON workspace proof. Native leaf bytes are never copied here.
    """
    from ..contracts.record_codec import _typed_shape
    from ..contracts.dataflow import _FrozenRowList, _FrozenRowSet, BufferRowRef
    native = _typed_shape(value, bounds.max_row_bytes, need='native')[1]
    if type(value) is BufferRowRef:
        # Validated native backing and layout are already included. Traversing
        # descriptors avoids __getitem__ copying a bytes leaf merely to size it.
        extra = 0
        for node in value.block.layout['values']:
            if node['kind'] == 'mapping':
                extra += 256 + 32*len(node['fields'])
            elif node['kind'] in ('list', 'tuple'):
                extra += 64 + 16*len(node['items'])
            elif node['kind'] in ('ndarray', 'arrow_array', 'arrow_element'):
                extra += 256
        return native + extra
    pending = [value]
    extra = 0
    while pending:
        item = pending.pop()
        if isinstance(item, Mapping):
            extra += max(0, 256 + 32*len(item) - getsizeof(item))
            pending.extend(item.values())
        elif type(item) in (list, tuple, _FrozenRowList):
            extra += max(0, 64 + 16*len(item) - getsizeof(item))
            pending.extend(item)
        elif type(item) in (set, frozenset, _FrozenRowSet):
            extra += max(0, 256 + 128*len(item) - getsizeof(item))
            pending.extend(item)
        else:
            from ..contracts.array_values import numpy_value
            if numpy_value(item) is not None:
                # The native retained-value meter includes both an owning
                # ndarray shell and its byte extent. Match that same meter for
                # the public owned copy; a frozen borrowed shell is smaller.
                extra += int(item.nbytes)
    return native + extra


def _storage_extensions():
    """Built-in extension types whose Python value is their storage value.

    UUID wraps sixteen storage bytes, bool8 one integer, a fixed-shape tensor
    and an opaque or JSON value are exactly their storage. A user-registered
    extension may build any scalar object, so it has no ceiling here.
    """
    import pyarrow as pa
    return tuple(getattr(pa, name) for name in
                 ('UuidType', 'Bool8Type', 'FixedShapeTensorType', 'OpaqueType', 'JsonType') if hasattr(pa, name))


def _view_length(array, position):
    # The first four bytes of each sixteen-byte view are its value length.
    start = (array.offset + position) * 16
    return int.from_bytes(memoryview(array.buffers()[1])[start:start + 4], 'little')


def arrow_row_bound(batch, index):
    """Bound one Arrow row's Python conversion from offsets and type metadata.

    Every supported type has a ceiling read from Arrow layout alone. A type
    without one reports UNSUPPORTED_CAPABILITY and callers must refuse the row
    before converting it; no byte-ratio estimate stands in for a bound.
    """
    import pyarrow as pa
    visited = 0
    def item(array, position, depth=0):
        nonlocal visited
        visited += 1
        if depth > 32 or visited > 65536:
            raise DataflowError('BUDGET_EXCEEDED', 'Arrow row conversion exceeds structural budget')
        # is_valid on a one-element slice allocates one bounded bit, never the
        # complete column's validity array or a business value.
        if not array.slice(position, 1).is_valid()[0].as_py():
            return 16
        kind = array.type
        if pa.types.is_dictionary(kind):
            return item(array.dictionary, array.indices[position].as_py(), depth+1)
        if pa.types.is_boolean(kind): return getsizeof(True)
        if pa.types.is_integer(kind): return getsizeof(2**64-1)
        if pa.types.is_floating(kind): return getsizeof(0.0)
        if pa.types.is_decimal(kind) or pa.types.is_temporal(kind): return 256
        if pa.types.is_string(kind) or pa.types.is_large_string(kind):
            return 80 + 4*array.slice(position, 1).nbytes
        if pa.types.is_binary(kind) or pa.types.is_large_binary(kind) or pa.types.is_fixed_size_binary(kind):
            return 33 + array.slice(position, 1).nbytes
        if pa.types.is_struct(kind):
            return 256 + 32*len(kind) + sum(getsizeof(field.name) + item(array.field(i), position, depth+1)
                for i, field in enumerate(kind))
        if pa.types.is_list(kind) or pa.types.is_large_list(kind) or pa.types.is_map(kind):
            first, last = array.offsets[position].as_py(), array.offsets[position+1].as_py()
            if last-first > 65536-visited:
                raise DataflowError('BUDGET_EXCEEDED', 'Arrow row conversion exceeds structural budget')
            if pa.types.is_map(kind):
                return 64 + 16*(last-first) + sum(64 + item(array.keys, i, depth+1)
                    + item(array.items, i, depth+1) for i in range(first,last))
            return 64 + 16*(last-first) + sum(item(array.values, i, depth+1) for i in range(first,last))
        if pa.types.is_fixed_size_list(kind):
            first=(array.offset+position)*kind.list_size
            if kind.list_size > 65536-visited:
                raise DataflowError('BUDGET_EXCEEDED', 'Arrow row conversion exceeds structural budget')
            return 64 + 16*kind.list_size + sum(item(array.values, i, depth+1)
                for i in range(first,first+kind.list_size))
        if pa.types.is_string_view(kind):
            return 80 + 4*_view_length(array, position)
        if pa.types.is_binary_view(kind):
            return 33 + _view_length(array, position)
        if pa.types.is_list_view(kind) or pa.types.is_large_list_view(kind):
            first, size = array.offsets[position].as_py(), array.sizes[position].as_py()
            if size > 65536-visited:
                raise DataflowError('BUDGET_EXCEEDED', 'Arrow row conversion exceeds structural budget')
            return 64 + 16*size + sum(item(array.values, i, depth+1) for i in range(first,first+size))
        if pa.types.is_run_end_encoded(kind):
            # One logical row is one physical value of the run it lies in.
            return item(array.values, array.slice(position, 1).find_physical_offset(), depth+1)
        if type(kind) in _storage_extensions():
            # The storage value, once more for a tensor's nested lists, plus
            # the small wrapper object (UUID).
            return 256 + 2*item(array.storage, position, depth+1)
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Arrow row conversion has no bound for ' + str(kind))
    return 256 + 32*len(batch.schema) + sum(getsizeof(field.name) + item(column,index)
        for field,column in zip(batch.schema,batch.columns))


def arrow_rows_bound(batch, start, count):
    """Bound ``batch.slice(start, count).to_pylist()`` without visiting rows.

    Only offsets, slice byte extents and type metadata are read, so the cost
    does not grow with the row count. The per-value ceilings are the ones
    ``arrow_row_bound`` uses. A type with no vectorised ceiling (dictionary,
    view, run-end) reports UNSUPPORTED_CAPABILITY; the caller then bounds
    those rows one at a time with ``arrow_row_bound``, which either proves a
    ceiling or refuses the row. Nothing here estimates.
    """
    import pyarrow as pa
    if type(start) is not int or type(count) is not int or start < 0 or count < 0 or start + count > batch.num_rows:
        raise DataflowError('INVALID_CONTRACT', 'Arrow row range lies outside its batch')

    def column(array, first, rows, depth=0):
        if depth > 32:
            raise DataflowError('BUDGET_EXCEEDED', 'Arrow row conversion exceeds structural budget')
        if not rows:
            return 0
        kind = array.type
        if pa.types.is_null(kind): return 16*rows
        if pa.types.is_boolean(kind): return getsizeof(True)*rows
        if pa.types.is_integer(kind): return getsizeof(2**64-1)*rows
        if pa.types.is_floating(kind): return getsizeof(0.0)*rows
        if pa.types.is_decimal(kind) or pa.types.is_temporal(kind): return 256*rows
        if pa.types.is_string(kind) or pa.types.is_large_string(kind):
            return 80*rows + 4*array.slice(first, rows).nbytes
        if pa.types.is_binary(kind) or pa.types.is_large_binary(kind) or pa.types.is_fixed_size_binary(kind):
            return 33*rows + array.slice(first, rows).nbytes
        if pa.types.is_struct(kind):
            return rows*(256 + 32*len(kind) + sum(getsizeof(field.name) for field in kind)) + sum(
                column(array.field(i), first, rows, depth+1) for i in range(len(kind)))
        if pa.types.is_list(kind) or pa.types.is_large_list(kind) or pa.types.is_map(kind):
            low, high = array.offsets[first].as_py(), array.offsets[first+rows].as_py()
            if pa.types.is_map(kind):
                return (64*rows + (16 + 64)*(high-low) + column(array.keys, low, high-low, depth+1)
                        + column(array.items, low, high-low, depth+1))
            return 64*rows + 16*(high-low) + column(array.values, low, high-low, depth+1)
        if pa.types.is_fixed_size_list(kind):
            size = kind.list_size
            return 64*rows + 16*size*rows + column(array.values, (array.offset+first)*size, size*rows, depth+1)
        if type(kind) in _storage_extensions():
            return 256*rows + 2*column(array.storage, first, rows, depth+1)
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Arrow row conversion has no bound for ' + str(kind))

    return (getsizeof([]) + 8*count + count*(256 + 32*len(batch.schema)
            + sum(getsizeof(field.name) for field in batch.schema))
            + sum(column(item, start, count) for item in batch.columns))
