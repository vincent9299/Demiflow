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


def _string_type(dtype: pa.DataType) -> bool:
    return pa.types.is_string(dtype) or pa.types.is_large_string(dtype)


def _binary_type(dtype: pa.DataType) -> bool:
    return pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype) or pa.types.is_fixed_size_binary(dtype)


def supports_typed_join_key(dtype: pa.DataType) -> bool:
    """Report whether the matcher can prove equivalence for this Arrow type."""
    return pa.types.is_boolean(dtype) or pa.types.is_integer(dtype) or _string_type(dtype) or _binary_type(dtype)


def _column_slots(column: pa.ChunkedArray) -> Iterator[tuple[pa.Array, int, int]]:
    dtype = column.type
    for chunk_index in range(column.num_chunks):
        chunk = column.chunk(chunk_index)
        if not len(chunk):
            continue
        if _string_type(dtype) or pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
            # Extracting an Arrow string scalar itself copies the value. Read
            # native offsets without copying data, including for sliced chunks.
            _, offsets, data = chunk.buffers()
            data_size = data.size if data is not None else 0
            offsets = memoryview(offsets).cast("q" if pa.types.is_large_string(dtype) or pa.types.is_large_binary(dtype) else "i")
            for index in range(len(chunk)):
                absolute = chunk.offset + index
                start, end = offsets[absolute], offsets[absolute + 1]
                if not 0 <= start <= end <= data_size:
                    raise ValueError("invalid string offsets in typed join keys")
                yield chunk, index, _VALUE_CODEC_BYTES + _TEXT_CODEC_MULTIPLIER * (end - start)
            continue
        codec_bytes = (_VALUE_CODEC_BYTES + _TEXT_CODEC_MULTIPLIER * dtype.byte_width
                       if pa.types.is_fixed_size_binary(dtype) else _VALUE_CODEC_BYTES)
        for index in range(len(chunk)):
            yield chunk, index, codec_bytes


def _encode_key(slots: tuple[tuple[pa.Array, int, int], ...], fields: tuple[str, ...]) -> str | None:
    scalars = [chunk[index] for chunk, index, _ in slots]
    if any(not value.is_valid for value in scalars):
        return None
    if len(scalars) == 1 and _string_type(scalars[0].type):
        return scalars[0].as_py()
    # The same codec as finite spool keys preserves exact scalar types and
    # binary bytes. Other Arrow types stay on the canonical spool path.
    return group_key({field: value.as_py() for field, value in zip(fields, scalars)}, fields)


def typed_join_positions(
    left_keys: Sequence[pa.ChunkedArray],
    right_keys: Sequence[pa.ChunkedArray],
    *,
    how: str,
    max_resident_bytes: int,
    retained_bytes: int,
    check_stop: Callable[[], None],
) -> tuple[Iterator[tuple[int, int | None]], int] | None:
    """Preflight both sides, then stream pairs, or decline before delivery.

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
    for left, right in zip(left_keys, right_keys):
        check_stop()
        if len(left) != left_count or len(right) != right_count:
            raise ValueError("misaligned typed join key columns")
        if left.type != right.type:
            return None
        if max(retained_bytes, arrow_bytes) + metadata > max_resident_bytes:
            return None
        if not supports_typed_join_key(left.type):
            return None
        # Arrow reads the backing buffer graph to count unique buffers.
        metadata += (left.num_chunks + right.num_chunks) * _COLUMN_METADATA_BYTES
        if max(retained_bytes, arrow_bytes) + metadata > max_resident_bytes:
            return None
        arrow_bytes += left.get_total_buffer_size() + right.get_total_buffer_size()
        if arrow_bytes + metadata > max_resident_bytes:
            return None
    baseline = max(retained_bytes, arrow_bytes) + metadata
    peak_bytes = baseline
    if not left_count or not right_count:
        count = left_count if how in ("left", "anti") else 0
        peak_bytes = baseline + (_PAIR_BYTES if count else 0)
        if peak_bytes > max_resident_bytes:
            return None
        def unmatched():
            for position in range(count):
                check_stop()
                yield position, None
        return unmatched(), peak_bytes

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

    # Prove every left scalar's decode workspace before exposing any output.
    # Re-reading these immutable key columns never replays an upstream callback.
    for slots in zip(*map(_column_slots, left_keys)):
        check_stop()
        codec_bytes = sum(slot[2] for slot in slots)
        if held + codec_bytes + _PAIR_BYTES > max_resident_bytes:
            return None
        peak_bytes = max(peak_bytes, held + codec_bytes + _PAIR_BYTES)
        key = _encode_key(slots, fields)
        del key
    check_stop()
    def pairs():
        try:
            for left_position, slots in enumerate(zip(*map(_column_slots, left_keys))):
                check_stop()
                key = _encode_key(slots, fields)
                matched = key is not None and key in index
                matches = index[key] if matched and not existence else ()
                del key
                if ((how == 'semi' and matched) or (how == 'anti' and not matched)
                        or (how == 'left' and not matched)):
                    matches = (None,)
                for right_position in matches:
                    check_stop()
                    yield left_position, right_position
        finally:
            index.clear()
    return pairs(), peak_bytes
