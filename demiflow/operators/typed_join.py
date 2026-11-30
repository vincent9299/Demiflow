"""Bounded in-memory matching of already-bound Arrow keys."""
from __future__ import annotations

import sys
from collections.abc import Callable, Iterator, Sequence

import pyarrow as pa

from demiflow.operators.relational import group_key


# Charge the old and new container allocations together during growth. Index
# entries include a bucket/list header, and each stored position covers the
# Python integer and both copies of its slot during a resize.
_INDEX_ENTRY_BYTES = 512
_RIGHT_POSITION_BYTES = 96
_PAIR_BYTES = 256
_MATCHER_BYTES = 16 << 10
_COLUMN_METADATA_BYTES = 512
_VALUE_CODEC_BYTES = 1024
_TEXT_CODEC_MULTIPLIER = 128
_MAX_TYPE_NODES = 128
_MAX_TYPE_DEPTH = 16
# A bound Record schema is at most 64 KiB. Allow the decoded field names
# and Arrow/Python copies while inspecting one nested type or chunk.
_NESTED_SCHEMA_WORKSPACE = 512 << 10


def _string_type(dtype: pa.DataType) -> bool:
    return pa.types.is_string(dtype) or pa.types.is_large_string(dtype)


def _list_type(dtype: pa.DataType) -> bool:
    return (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype))


def supports_typed_join_key(dtype: pa.DataType) -> bool:
    """Report whether the matcher can prove equivalence for this Arrow type."""
    return _key_type_nodes(dtype) is not None


def _key_type_nodes(dtype: pa.DataType) -> int | None:
    pending = [(dtype, 0)]
    visited = 0
    while pending:
        dtype, depth = pending.pop()
        visited += 1
        if (depth > _MAX_TYPE_DEPTH
                or visited + len(pending) + dtype.num_fields > _MAX_TYPE_NODES):
            return None
        if _list_type(dtype):
            pending.append((dtype.value_type, depth + 1))
        elif pa.types.is_struct(dtype):
            names = set()
            for field in dtype:
                name = field.name
                if name in names:
                    return None
                names.add(name)
                pending.append((field.type, depth + 1))
        elif not (pa.types.is_null(dtype) or pa.types.is_boolean(dtype)
                  or pa.types.is_integer(dtype) or pa.types.is_floating(dtype)
                  or _string_type(dtype)):
            return None
    return visited


def _nested_codec_bytes(chunk: pa.Array) -> int:
    # Bound one scalar by all the slots in its chunk. A child can be a null
    # array with no buffers even when as_py() would create a large list.
    dtype = chunk.type
    slots = len(chunk) * _VALUE_CODEC_BYTES
    if _list_type(dtype):
        return slots + _nested_codec_bytes(chunk.values)
    if pa.types.is_struct(dtype):
        return slots + sum(
            len(chunk) * _TEXT_CODEC_MULTIPLIER * len(field.name)
            + _nested_codec_bytes(chunk.field(index))
            for index, field in enumerate(dtype)
        )
    if _string_type(dtype):
        data = chunk.buffers()[2]
        return slots + _TEXT_CODEC_MULTIPLIER * (data.size if data is not None else 0)
    return slots


def _column_slots(column: pa.ChunkedArray) -> Iterator[tuple[pa.Array, int, int]]:
    dtype = column.type
    for chunk_index in range(column.num_chunks):
        chunk = column.chunk(chunk_index)
        if not len(chunk):
            continue
        if _string_type(dtype):
            # Extracting an Arrow string scalar itself copies the value. Read
            # native offsets without copying data, including for sliced chunks.
            _, offsets, data = chunk.buffers()
            data_size = data.size if data is not None else 0
            offsets = memoryview(offsets).cast("q" if pa.types.is_large_string(dtype) else "i")
            for index in range(len(chunk)):
                absolute = chunk.offset + index
                start, end = offsets[absolute], offsets[absolute + 1]
                if not 0 <= start <= end <= data_size:
                    raise ValueError("invalid string offsets in typed join keys")
                yield chunk, index, _VALUE_CODEC_BYTES + _TEXT_CODEC_MULTIPLIER * (end - start)
            continue
        codec_bytes = (_nested_codec_bytes(chunk)
                       if _list_type(dtype) or pa.types.is_struct(dtype) else _VALUE_CODEC_BYTES)
        for index in range(len(chunk)):
            yield chunk, index, codec_bytes


def _encode_key(slots: tuple[tuple[pa.Array, int, int], ...], fields: tuple[str, ...]) -> str | None:
    scalars = [chunk[index] for chunk, index, _ in slots]
    if any(not value.is_valid for value in scalars):
        return None
    if len(scalars) == 1 and _string_type(scalars[0].type):
        return scalars[0].as_py()
    # The same codec as finite spool keys preserves NaN, signed zero and
    # nested values. Homogeneous Arrow types rule out mixed-type comparisons.
    return group_key({field: value.as_py() for field, value in zip(fields, scalars)}, fields)


def typed_join_positions(
    left_keys: Sequence[pa.ChunkedArray],
    right_keys: Sequence[pa.ChunkedArray],
    *,
    how: str,
    max_resident_bytes: int,
    retained_bytes: int,
    check_stop: Callable[[], None],
) -> tuple[list[tuple[int, int | None]], int] | None:
    """Return complete position pairs and the peak charge, or decline before delivery.

    Columns use each finite port's bounded Record schema and original order.
    ``retained_bytes`` is the caller's live input charge, including Arrow backing.
    Both the bound and the returned peak include it. A declined candidate
    leaves the original finite ports available to the caller.
    """
    check_stop()
    if how not in ("inner", "left", "semi", "anti"):
        raise ValueError("unsupported typed join")
    if not left_keys or len(left_keys) != len(right_keys):
        raise ValueError("typed join key arity must be nonzero and equal")
    if min(max_resident_bytes, retained_bytes) < 0:
        raise ValueError("invalid typed join memory bound")
    metadata = _MATCHER_BYTES + 2 * len(left_keys) * _COLUMN_METADATA_BYTES
    if retained_bytes + metadata > max_resident_bytes:
        return None
    left_count, right_count = len(left_keys[0]), len(right_keys[0])
    arrow_bytes = 0
    schema_workspace = 0
    for left, right in zip(left_keys, right_keys):
        check_stop()
        if len(left) != left_count or len(right) != right_count:
            raise ValueError("misaligned typed join key columns")
        if left.type != right.type:
            return None
        if (_list_type(left.type) or pa.types.is_struct(left.type)) and not schema_workspace:
            schema_workspace = _NESTED_SCHEMA_WORKSPACE
            metadata += schema_workspace
        if max(retained_bytes, arrow_bytes) + metadata > max_resident_bytes:
            return None
        type_nodes = _key_type_nodes(left.type)
        if type_nodes is None:
            return None
        # Arrow reads the backing buffer graph to count unique buffers.
        metadata += (left.num_chunks + right.num_chunks) * type_nodes * _COLUMN_METADATA_BYTES
        if max(retained_bytes, arrow_bytes) + metadata > max_resident_bytes:
            return None
        arrow_bytes += left.get_total_buffer_size() + right.get_total_buffer_size()
        if arrow_bytes + metadata > max_resident_bytes:
            return None
    baseline = max(retained_bytes, arrow_bytes) + metadata
    peak_bytes = baseline
    pairs: list[tuple[int, int | None]] = []
    if not left_count or not right_count:
        count = left_count if how in ("left", "anti") else 0
        if baseline + count * _PAIR_BYTES > max_resident_bytes:
            return None
        for position in range(count):
            check_stop()
            pairs.append((position, None))
        return pairs, baseline + count * _PAIR_BYTES

    fields = tuple(str(index) for index in range(len(left_keys)))
    existence = how in ("semi", "anti")
    index: dict[str, list[int] | None] = {}
    held = baseline
    for right_position, slots in enumerate(zip(*map(_column_slots, right_keys))):
        check_stop()
        codec_bytes = sum(slot[2] for slot in slots)
        if held + codec_bytes > max_resident_bytes:
            return None
        peak_bytes = max(peak_bytes, held + codec_bytes)
        key = _encode_key(slots, fields)
        if key is None:
            continue
        new_key = key not in index
        growth = _INDEX_ENTRY_BYTES + sys.getsizeof(key) if new_key else 0
        if not existence:
            growth += _RIGHT_POSITION_BYTES
        if held + growth + codec_bytes > max_resident_bytes:
            return None
        peak_bytes = max(peak_bytes, held + growth + codec_bytes)
        if existence:
            index[key] = None
        else:
            if new_key:
                index[key] = []
            index[key].append(right_position)
        held += growth
        del key

    for left_position, slots in enumerate(zip(*map(_column_slots, left_keys))):
        check_stop()
        codec_bytes = sum(slot[2] for slot in slots)
        if held + codec_bytes > max_resident_bytes:
            return None
        peak_bytes = max(peak_bytes, held + codec_bytes)
        key = _encode_key(slots, fields)
        matched = key is not None and key in index
        matches = index[key] if matched and not existence else ()
        del key
        if ((how == "semi" and matched) or (how == "anti" and not matched)
                or (how == "left" and not matched)):
            matches = (None,)
        growth = len(matches) * _PAIR_BYTES
        if held + growth > max_resident_bytes:
            return None
        for right_position in matches:
            check_stop()
            pairs.append((left_position, right_position))
        held += growth
        peak_bytes = max(peak_bytes, held)
    check_stop()
    return pairs, peak_bytes
