"""Ordering implementation."""
from __future__ import annotations

from demiflow.execution.contracts.dataflow_errors import DataflowError

from contextlib import closing

import hashlib
import heapq
import struct
import sys
from collections.abc import Iterator, Mapping
from typing import Any
from dataclasses import dataclass, replace
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import canonical_record_json as _canonical


SHUFFLE_DOMAIN = "demiflow-shuffle-v3"

def shuffle_key_bytes(record_id: str, *, seed: int, occurrence_id: str) -> bytes:
    # Single versioned formula; ordering.shuffle_key is the public wrapper.
    return hashlib.sha256(
        _canonical([SHUFFLE_DOMAIN, seed, occurrence_id, record_id]).encode("utf-8")
    ).digest()


MAX_SORT_MERGE_FAN_IN = 32
_SORT_RUN_METADATA_BYTES = 4096


@dataclass(frozen=True)
class SortWindow:
    """Private subwindow of an already admitted worker, never a new grant.

    Each merge reader holds a frame, its decoded comparison key and a buffer;
    two more frame windows cover heap/output/codec temporaries. Build reserves
    six row windows for the current key/record/codec in addition to its run.
    key_only is for internal key/offset carriers, never public business rows.
    """
    resident_bytes: int
    run_bytes: int
    frame_bytes: int
    read_chunk_bytes: int
    merge_fan_in: int = 2
    key_only: bool = False
    merge_resident_bytes: int | None = None
    # New private callers may admit the actual typed codec tree instead of
    # reserving six maximum rows. Legacy windows retain the original rule.
    codec_bytes: int | None = None
    merge_codec_bytes: int | None = None
    merge_frame_multiplier: int = 3
    max_runs: int | None = None
    merge_reader_bytes: int | None = None
    run_metadata_bytes: int | None = None

    def validate(self, bounds):
        values = (self.resident_bytes, self.run_bytes, self.frame_bytes,
                  self.read_chunk_bytes, self.merge_fan_in)
        if any(type(value) is not int or value < 1 for value in values) or type(self.key_only) is not bool:
            raise DataflowError('INVALID_CONTRACT', 'sort subwindow values must be positive integers')
        merge_window = self.resident_bytes if self.merge_resident_bytes is None else self.merge_resident_bytes
        codec = 6 * bounds.max_row_bytes if self.codec_bytes is None else self.codec_bytes
        merge_codec = codec if self.merge_codec_bytes is None else self.merge_codec_bytes
        if type(merge_window) is not int or not 1 <= merge_window <= self.resident_bytes:
            raise DataflowError('INVALID_CONTRACT', 'invalid sort merge subwindow')
        if (type(codec) is not int or codec < 1
                or type(merge_codec) is not int or not 1 <= merge_codec <= codec
                or type(self.merge_frame_multiplier) is not int or self.merge_frame_multiplier < 3
                or self.max_runs is not None and (type(self.max_runs) is not int or self.max_runs < 1)
                or self.run_metadata_bytes is not None and (
                    type(self.run_metadata_bytes) is not int or self.run_metadata_bytes < 1)):
            raise DataflowError('INVALID_CONTRACT', 'invalid sort codec/metadata subwindow')
        reader = (self.merge_fan_in * (self.merge_frame_multiplier * self.frame_bytes + self.read_chunk_bytes)
                  + 2 * self.frame_bytes if self.merge_reader_bytes is None else self.merge_reader_bytes)
        if type(reader) is not int or reader < self.frame_bytes:
            raise DataflowError('INVALID_CONTRACT', 'invalid measured merge reader subwindow')
        if (self.resident_bytes + (self.run_metadata_bytes or 0) > bounds.max_resident_bytes
                or self.frame_bytes > self.run_bytes
                or self.read_chunk_bytes > min(1 << 20, bounds.max_row_bytes)
                or self.merge_fan_in > min(MAX_SORT_MERGE_FAN_IN, bounds.max_open_files)
                or self.run_bytes + codec > self.resident_bytes
                or reader + (merge_codec if self.codec_bytes is not None else 0) > merge_window):
            raise DataflowError('RESOURCE_INFEASIBLE', 'sort subwindow exceeds its admitted live-object window')


def reducer_sort_window(bounds, *, key_only):
    row = bounds.max_row_bytes
    chunk = min(65536, max(1, row // 64))
    # Keep the original eight-row grant: one row for run descriptors, one
    # for sorting, and six for codec work; merge readers share the latter seven.
    return SortWindow(resident_bytes=7 * row, run_bytes=row,
        frame_bytes=max(1,(7 * row - 2 * chunk)//8), read_chunk_bytes=chunk,
        merge_fan_in=2, key_only=key_only, merge_resident_bytes=7 * row,
        run_metadata_bytes=row)


def measured_reducer_sort_window(bounds, grant):
    """Reducer ordering inside a measured grant: proportional subwindows, two-way merge passes."""
    run, codec = max(1, grant // 8), max(1, 3 * grant // 8)
    return SortWindow(resident_bytes=max(run + codec, 7 * grant // 8), run_bytes=run, frame_bytes=run,
        read_chunk_bytes=min(4096, bounds.max_row_bytes, max(1, run // 16)), merge_fan_in=2,
        key_only=False, merge_resident_bytes=2 * codec, codec_bytes=codec, merge_reader_bytes=codec,
        run_metadata_bytes=max(1, grant // 8))


SORT_FRAME_OVERHEAD = 256


def _ordering_error(code, message, **context):
    return DataflowError(code, message, context=context)


def retained_frame_bytes(key, provenance, encoded):
    # Encoded bytes and decoded comparison tokens coexist in the retained run.
    # Count the actual closed builtin tree (including container allocation),
    # without invoking user methods or pretending encoding is its only copy.
    def size(value):
        if type(value) is tuple:
            return sys.getsizeof(value) + sum(size(item) for item in value)
        if type(value) in (bytes, str, int):
            return sys.getsizeof(value)
        raise _ordering_error('INTERNAL_PROTOCOL', 'unexpected sort comparison token')
    return size(key) + size(provenance) + sys.getsizeof(encoded) + SORT_FRAME_OVERHEAD


def shuffle_key(record_id: str, *, seed: int, occurrence_id: str) -> bytes:
    """K011: host/attempt/partition-count independent global random sort key."""
    if not isinstance(record_id, str) or not record_id:
        raise _ordering_error("INVALID_CONTRACT", "record_id must be a non-empty string")
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise _ordering_error("INVALID_CONTRACT", "seed must be an integer")
    return shuffle_key_bytes(record_id, seed=seed, occurrence_id=occurrence_id)


def _int_token(value: int) -> bytes:
    negative = value < 0
    magnitude = abs(value)
    mag = magnitude.to_bytes((magnitude.bit_length() + 7) // 8 or 1, "big")
    length = struct.pack(">Q", len(mag))
    if negative:
        return b"\x00" + bytes(b ^ 0xFF for b in length + mag)
    return b"\x01" + length + mag


def _float_token(value: float) -> bytes:
    raw = struct.pack(">d", value)
    if raw[0] & 0x80:
        return bytes(b ^ 0xFF for b in raw)
    return bytes([raw[0] ^ 0x80]) + raw[1:]


def sort_value_token(value: Any) -> bytes:
    if value is None:
        return b"\x00"
    if isinstance(value, bool):
        return b"\x01" + (b"\x01" if value else b"\x00")
    if isinstance(value, int):
        return b"\x02" + _int_token(value)
    if isinstance(value, float):
        return b"\x03" + _float_token(value)
    if isinstance(value, str):
        return b"\x04" + value.encode("utf-8")
    if isinstance(value, bytes):
        return b"\x05" + value
    if isinstance(value, (tuple, list)):
        tag = b"\x06" if isinstance(value, tuple) else b"\x07"
        parts = []
        for item in value:
            token = sort_value_token(item)
            parts.append(struct.pack(">Q", len(token)) + token)
        return tag + b"".join(parts)
    if isinstance(value, Mapping):
        items = sorted(value.items(), key=lambda kv: sort_value_token(kv[0]))
        parts = []
        for key, item in items:
            kt = sort_value_token(key)
            vt = sort_value_token(item)
            parts.append(struct.pack(">Q", len(kt)) + kt + struct.pack(">Q", len(vt)) + vt)
        return b"\x08" + b"".join(parts)
    raise _ordering_error("INVALID_CONTRACT", "unsupported sort value type", type=type(value).__name__)


def sort_field_token(value: Any, descending: bool) -> tuple[int, bytes]:
    if value is None:
        return (1, b"")
    token = sort_value_token(value)
    if descending:
        token = bytes(b ^ 0xFF for b in token)
    return (0, token)


def encode_sort_frame(key: tuple, prov: tuple, rec_bytes: bytes, *, encode_payload, typed_shape, frame_limit=None, admit=None) -> bytes:
    limit = len(rec_bytes) * 4 + 1024 if frame_limit is None else frame_limit
    if admit is not None:
        ks, _, kt = typed_shape({'value': key}, limit)
        ps, _, pt = typed_shape({'value': prov}, limit)
        # Existing key/provenance/record bytes are retained by the merge.
        # Admit the tagged trees, JSON/string bytes and final joined frame
        # before encoding. These three phases do not coexist with each other.
        admit(max(kt + 2 * ks, ks + pt + 2 * ps,
                  2 * (ks + ps) + len(rec_bytes) + 12) + 512)
    key_bytes = encode_payload({"value": key}, max_bytes=limit)
    prov_bytes = encode_payload({"value": prov}, max_bytes=limit)
    if frame_limit is not None and len(key_bytes)+len(prov_bytes)+len(rec_bytes)+12+SORT_FRAME_OVERHEAD > frame_limit:
        raise _ordering_error('BUDGET_EXCEEDED', 'single sort frame exceeds the resident budget')
    return b''.join((struct.pack(">I", len(key_bytes)), key_bytes,
        struct.pack(">I", len(prov_bytes)), prov_bytes,
        struct.pack(">I", len(rec_bytes)), rec_bytes))


class MergeReadBudget:
    """Actual held frames/buffers inside one already admitted merge window."""
    def __init__(self, window, count):
        self.limit = window.merge_reader_bytes
        self.total_limit = window.merge_resident_bytes or window.resident_bytes
        self.frames = [0] * count
        self.buffers = [0] * count
        self.working = [0] * count

    def check(self, extra=0, *, total=False):
        # Fixed readers/heap/slot tables are small and bounded by fan-in.
        used = 4096 + sum(self.frames) + sum(self.buffers) + sum(self.working) + extra
        if used > (self.total_limit if total else self.limit):
            raise _ordering_error('BUDGET_EXCEEDED', 'sort merge frames exceed their measured resident subwindow')

    def external(self, extra):
        self.check(extra, total=True)

    def finish(self, slot, size):
        # The old heap frame and the newly decoded frame coexist until next()
        # returns. Check both before replacing the slot's retained charge.
        self.check(size)
        self.frames[slot] = size
        self.working[slot] = 0

    def close(self, slot):
        self.frames[slot] = self.buffers[slot] = self.working[slot] = 0


class SortFrameReader:
    """Streaming length-prefixed frame reader over bounded store chunks."""

    def __init__(self, chunks: Iterator[bytes], *, decode_payload, max_frame_bytes: int,
                 budget=None, slot=0, chunk_bytes=0) -> None:
        self._decode_payload = decode_payload
        self._max_frame_bytes = max_frame_bytes
        self._chunks = iter(chunks)
        self._buffer = bytearray()
        self._eof = False
        self._budget, self._slot, self._chunk_bytes = budget, slot, chunk_bytes
        if budget is not None:
            budget.buffers[slot] = sys.getsizeof(self._buffer)
            budget.check()

    def _fill(self, needed: int) -> None:
        while len(self._buffer) < needed and not self._eof:
            if self._budget is not None:
                # read()'s next chunk, bytearray growth, and an old chunk can
                # overlap. The configured read chunk is a hard upper bound.
                self._budget.check(sys.getsizeof(self._buffer) + 3 * self._chunk_bytes + 256)
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self._eof = True
                break
            self._buffer.extend(chunk)
            if self._budget is not None:
                self._budget.buffers[self._slot] = sys.getsizeof(self._buffer)

    def _read_exact(self, count: int) -> bytes:
        self._fill(count)
        if len(self._buffer) < count:
            raise _ordering_error("CORRUPT_ARTIFACT", "truncated sort run frame")
        if self._budget is not None:
            self._budget.check(2 * count + 256)
        data = bytes(self._buffer[:count])
        del self._buffer[:count]
        if self._budget is not None:
            self._budget.buffers[self._slot] = sys.getsizeof(self._buffer)
        return data

    def _decode(self, size):
        raw = self._read_exact(size)
        if self._budget is not None:
            from demiflow.execution.contracts.record_codec import raw_workspace
            self._budget.check(raw_workspace(raw))
        return self._decode_payload(raw, max_bytes=self._max_frame_bytes)['value']

    def next_frame(self) -> tuple | None:
        self._fill(4)
        if not self._buffer:
            if self._budget is not None:
                self._budget.finish(self._slot, 0)
            return None
        (key_len,) = struct.unpack(">I", self._read_exact(4))
        if key_len > self._max_frame_bytes:
            raise _ordering_error("BUDGET_EXCEEDED", "sort key frame exceeds the resident budget")
        key = self._decode(key_len)
        if self._budget is not None:
            self._budget.working[self._slot] = retained_frame_bytes(key, (), b'')
        (prov_len,) = struct.unpack(">I", self._read_exact(4))
        if key_len + prov_len + 12 > self._max_frame_bytes:
            raise _ordering_error("BUDGET_EXCEEDED", "sort provenance frame exceeds the resident budget")
        prov = self._decode(prov_len)
        if self._budget is not None:
            self._budget.working[self._slot] = retained_frame_bytes(key, prov, b'')
        (rec_len,) = struct.unpack(">I", self._read_exact(4))
        if key_len + prov_len + rec_len + 12 > self._max_frame_bytes:
            raise _ordering_error("BUDGET_EXCEEDED", "sort record frame exceeds the resident budget")
        rec_bytes = self._read_exact(rec_len)
        if self._budget is not None:
            self._budget.finish(self._slot, retained_frame_bytes(key, prov, rec_bytes))
        return (key, prov, rec_bytes)


def build_sort_runs(records, *, bounds, window=None, input_size, prepare_frame,
                    check_stop, write_run, release_runs, body_bytes=None, metadata_usage=None):
    """Original bounded run-sort over prepared frames and bound storage calls.

    The opaque retained input returned by prepare_frame stays alive until the
    original end-of-iteration release. No Record or runtime service is inspected.
    body_bytes observes the current shared extent after frame preparation.
    """
    if window is not None:
        window.validate(bounds)
        if window.run_metadata_bytes is not None and metadata_usage is None:
            raise _ordering_error('INVALID_CONTRACT', 'sort run metadata requires its original size projection')
    run_budget = bounds.max_resident_bytes if window is None else window.run_bytes
    if run_budget < 1:
        raise _ordering_error("RESOURCE_INFEASIBLE", "max_resident_bytes must be positive")
    refs: list = []
    frames: list[tuple] = []
    used = 0
    spill_total = 0
    unadopted = None

    def flush() -> None:
        nonlocal frames, used, spill_total, unadopted
        if not frames:
            return
        if window is not None and window.max_runs is not None and len(refs) >= window.max_runs:
            raise _ordering_error('BUDGET_EXCEEDED', 'sort run references exceed the metadata window')
        frames.sort(key=lambda item: (item[0], item[1]))
        total = sum(len(frame[2]) for frame in frames)
        if spill_total + total + (body_bytes() if body_bytes is not None else 0) > bounds.max_spill_bytes:
            raise _ordering_error("BUDGET_EXCEEDED", "sort spill exceeds max_spill_bytes", bytes=spill_total + total)
        unadopted = write_run(frames)
        if window is not None and window.run_metadata_bytes is not None:
            # Reserve a second measured reference set for merge output and
            # list slots. Actual merge coexistence is checked again below.
            # A fixed 4 KiB per tiny ArtifactRef was a count limit, not the
            # resident size of these original immutable descriptors.
            if 2 * metadata_usage((*refs, unadopted)) > window.run_metadata_bytes:
                raise _ordering_error('BUDGET_EXCEEDED', 'sort run references exceed the metadata window')
        refs.append(unadopted)
        unadopted = None
        spill_total += total
        frames = []
        used = 0

    ordinal = 0
    try:
        for record in records:
            check_stop()
            size = input_size(record)
            if size > bounds.max_row_bytes:
                raise _ordering_error("BUDGET_EXCEEDED", "single row exceeds max_row_bytes", size=size)
            key, prov, encoded, saved_record = prepare_frame(record, ordinal, spill_total)
            frame_bytes = len(encoded) + SORT_FRAME_OVERHEAD
            if frame_bytes > (run_budget if window is None else window.frame_bytes):
                raise _ordering_error("BUDGET_EXCEEDED", "single sort frame exceeds the resident budget")
            resident = frame_bytes if window is None else retained_frame_bytes(key, prov, encoded)
            if resident > run_budget:
                raise _ordering_error('BUDGET_EXCEEDED', 'single retained sort frame exceeds the resident budget')
            if frames and used + resident > run_budget:
                flush()
            frames.append((key, prov, encoded))
            used += resident
            ordinal += 1
            # The input reader charges a single decoded row. Drop this one
            # before requesting the next row from the port.
            del saved_record, record, key, prov, encoded
        flush()
    except BaseException:
        release_runs(refs if unadopted is None else (*refs, unadopted))
        raise
    return tuple(refs)


def merge_sorted_frames(readers, *, check_stop, budget=None):
    """Original heap merge; bound readers keep their original lazy open/close."""
    try:
        if budget is None:
            for frame in heapq.merge(*readers, key=lambda item: (item[0], item[1])):
                check_stop()
                yield frame
        else:
            # heapq.merge's final-reader shortcut keeps its first value and
            # exhausted heap entry alive while yielding the remaining reader.
            # These are no longer the frames charged to the reader slots.
            # Advance explicitly so every retained frame has one live slot.
            heap = []
            for index, reader in enumerate(readers):
                frame = next(reader, None)
                if frame is not None:
                    heap.append((frame[0], frame[1], index, frame))
                del frame
            heapq.heapify(heap)
            while heap:
                entry = heapq.heappop(heap)
                index, frame = entry[2], entry[3]
                del entry
                check_stop()
                yield frame
                del frame
                frame = next(readers[index], None)
                if frame is not None:
                    heapq.heappush(heap, (frame[0], frame[1], index, frame))
                del frame
    finally:
        for reader in readers:
            reader.close()


def sort_workspace_floor(bounds):
    """Necessary algorithm window before the original finite spool partition.

    The planner must solve for a whole working grant whose execution window
    meets this floor. It is not a full-input proof or a maximum-row guarantee;
    the existing byte, file and run limits still apply during execution.
    """
    floor = 16 * _SORT_RUN_METADATA_BYTES
    sort_windows(bounds, floor)
    return floor


def closed_sort_run_bound(*, rows, payload_bytes, record_bytes, material_bytes,
                          key_count, bounds, grant):
    """Prove original run generation and finite-pass merge storage.

    The caller proves closed original Records and retains the complete input
    separately, possibly using the worker's proved spool. A key token emits
    one tag and at most two uint64 child lengths
    per visited node; a leaf's content is no longer than its encoded input.
    Each such node consumes at least one input byte. This is a grammar bound,
    not an average compression/heap factor. Every full run contains at least
    floor(run_bytes / largest_retained_frame) rows. This bounds receipts even
    when the actual row sizes differ; it does not assume average fill.
    """
    from demiflow.execution.contracts.record_codec import (
        dumps_row, frozen_payload_memory_bound, metadata_structure_bound,
    )
    from demiflow.execution.contracts.dataflow import ArtifactRef
    _, metadata, window = sort_windows(bounds, grant)
    if not rows:
        return 0
    if min(payload_bytes, record_bytes, material_bytes, key_count) <= 0:
        return None
    token_per_byte = 2 + 2 * struct.calcsize('>Q')
    key_token = token_per_byte * payload_bytes
    position_token = token_per_byte * record_bytes
    key = tuple((0, b'') for _ in range(key_count))
    provenance = (b'', 2**63 - 1, 'f' * 64)
    saved = {'record_id': 'f' * 64, 'sequence': 2**63 - 1, 'document': b''}
    def encoded(value):
        return len(dumps_row({'value': value}, max_bytes=bounds.max_control_bytes))
    def base64_bytes(size):
        return 4 * ((size + 2) // 3)
    key_wire = encoded(key) + key_count * base64_bytes(key_token)
    provenance_wire = encoded(provenance) + base64_bytes(position_token)
    saved_wire = len(dumps_row(saved, max_bytes=bounds.max_control_bytes)) + base64_bytes(record_bytes)
    # The wide-body carrier is smaller than a document only for sufficiently
    # large bodies. Reserve its exact metadata even for a tiny source proof.
    extent_saved = {'record_id': 'f' * 64, 'sequence': 2**63 - 1,
                    'offset': 2**63 - 1, 'length': record_bytes, 'sha256': b'f' * 32}
    saved_wire = max(saved_wire, len(dumps_row(extent_saved, max_bytes=bounds.max_control_bytes)))
    wire = 12 + key_wire + provenance_wire + saved_wire
    tokens = key_count * key_token + position_token
    retained = retained_frame_bytes(key, provenance, b'') + tokens + wire
    # Bound all original decode/encode phases together: frozen and decoded
    # payloads, tagged trees, JSON strings, UTF-8/base64 buffers and joined frame.
    native, tree = frozen_payload_memory_bound(wire)
    codec = material_bytes + retained + 2 * native + 3 * tree + 6 * wire
    if (retained > window.run_bytes or wire + SORT_FRAME_OVERHEAD > window.frame_bytes
            or codec > window.codec_bytes
            or retained + window.read_chunk_bytes > window.merge_reader_bytes):
        return None
    minimum_run_rows = window.run_bytes // retained
    runs = (rows + minimum_run_rows - 1) // minimum_run_rows
    # The un-narrowed original merge fan-in is an upper bound for both normal
    # sort and the body-reference path's measured_merge_window. The reader
    # owns a decoded head, old/new frame, bytearray growth and codec buffers.
    readers = min(runs, window.merge_fan_in)
    if (runs > 1 and window.merge_fan_in < 2
            or 4096 + readers * (4 * retained + 4 * window.read_chunk_bytes + 1024)
            + 2 * native + 3 * tree + 6 * wire
            > window.merge_reader_bytes):
        return None
    receipt = ArtifactRef('f' * 64, 2**63 - 1, 's' * 128,
                          '\U0010ffff' * 1024, 'application/x-demiflow-record-v1')
    # Initial, current, owned, pending receipt and container copies coexist.
    if 8 * (runs + 1) * metadata_structure_bound(dict(digest=receipt.digest, size_bytes=receipt.size_bytes,
            store_id=receipt.store_id, key=receipt.key, media_type=receipt.media_type)) > metadata:
        return None
    # Original runs remain caller-owned through all merge passes. A pass may
    # also hold the preceding and new intermediate sets plus an unpublished
    # copy of the current write. Each set contains each input frame at most
    # once, so four full frame sets cover any number of passes, including a
    # failed write/retirement. The optional body extent and its copy coexist.
    # A single run has no merge output. Input/checkpoint storage is composed
    # separately by finite_input_residency, never hidden in this algorithm sum.
    storage = rows * ((2 if runs == 1 else 4) * wire + 2 * record_bytes)
    return storage if storage <= min(bounds.max_spill_bytes, 2**63 - 1) else None


def sort_windows(bounds, grant):
    """Original build/merge subwindows of an already admitted grant."""
    metadata = grant // 16
    run = grant // 8
    codec = 3 * grant // 8
    if metadata < _SORT_RUN_METADATA_BYTES:
        raise _ordering_error('RESOURCE_INFEASIBLE', 'ordering lacks space for run metadata')
    window = SortWindow(resident_bytes=7 * grant // 8, run_bytes=run, frame_bytes=run,
        read_chunk_bytes=min(4096, bounds.max_row_bytes, max(1, run // 16)),
        merge_fan_in=min(MAX_SORT_MERGE_FAN_IN, bounds.max_open_files),
        codec_bytes=codec, merge_reader_bytes=codec, merge_resident_bytes=2 * codec,
        run_metadata_bytes=metadata)
    window.validate(bounds)
    return 7 * grant // 16, metadata, window

def merge_sort_runs(runs, *, bounds, fan_in, final_fan_in, window,
                    body_bytes, check_stop, merge_frames, put_frames,
                    release_run, owned, read_frames, ref_size, metadata_usage=None):
    """Original finite fan-in passes over bound immutable runs.

    Inputs remain caller-owned; only successfully published intermediate runs
    belong to this invocation. Actual file admission and record decoding are
    supplied by the partition owner.
    """
    if final_fan_in < 1 or (len(runs)>1 and final_fan_in<2) or (len(runs)>final_fan_in and fan_in<2):
        raise _ordering_error("BUDGET_EXCEEDED", "sort merge requires at least two input file slots plus owned leases/output")
    max_spill = bounds.max_spill_bytes
    live = body_bytes + sum(ref_size(run) for run in runs)
    if live > max_spill:
        raise _ordering_error("BUDGET_EXCEEDED", "live sort inputs exceed max_spill_bytes")
    current = tuple(runs)
    def check_metadata(*values):
        if window is not None and window.run_metadata_bytes is not None:
            if metadata_usage is None:
                raise _ordering_error('INVALID_CONTRACT', 'sort merge metadata requires its original size projection')
            if metadata_usage((runs, current, owned, *values)) > window.run_metadata_bytes:
                raise _ordering_error('BUDGET_EXCEEDED', 'sort merge references exceed the metadata window')
    check_metadata()
    while len(current) > final_fan_in:
        merged: list = []
        for start in range(0, len(current), fan_in):
            check_stop()
            group = current[start:start + fan_in]
            check_metadata(merged, group)
            if len(group) == 1:
                merged.append(group[0])
                continue
            remaining = max_spill - live
            if sum(ref_size(ref) for ref in group) > remaining:
                raise _ordering_error("BUDGET_EXCEEDED", "merge spill exceeds max_spill_bytes")

            with closing(merge_frames(group, window)) as output_frames:
                # A merge only reorders the same canonical frames. Reserve
                # their exact encoded sum, not every remaining spill byte: the
                # same kernel scope also holds the original input spools.
                ref = put_frames(output_frames, sum(ref_size(item) for item in group))
            owned.append(ref)
            check_metadata(merged, group, ref)
            merged.append(ref)
            live += ref_size(ref)
            for source in group:
                if source in owned:
                    release_run(source)
                    owned.remove(source)
                    live -= ref_size(source)
        current = tuple(merged)
    with closing(read_frames(current, window)) as source_frames:
        yield from source_frames


def descending_flags(value, count: int) -> tuple[bool, ...]:
    if isinstance(value, bool):
        return (value,) * count
    flags = tuple(value)
    if len(flags) != count or any(not isinstance(flag, bool) for flag in flags):
        raise _ordering_error("INVALID_CONTRACT", "descending must be a bool or one bool per key")
    return flags

def repartition_sort_key(row, configuration):
    from demiflow.operators.relational import group_key as _group_key, group_key_row
    keys = tuple(configuration.get('keys') or ())
    row = group_key_row(row, keys)
    bucket = int.from_bytes(hashlib.sha256(_group_key(row, keys).encode()).digest()[:8], 'big') % configuration['num_blocks']
    fields = tuple(sort_field_token(row[key], False) for key in keys) if configuration.get('sort') else ()
    return ((0, bucket), *fields)


def field_sort_key(row, keys, descending):
    flags = descending_flags(descending, len(keys))
    try:
        fields = tuple(sort_field_token(row[key], desc) for key, desc in zip(keys, flags))
    except KeyError as exc:
        raise _ordering_error("INVALID_CONTRACT", "sort key field missing", field=str(exc)) from exc
    return fields


def wide_sort_body_reference(encoded_bytes, rows, grant):
    """Original body-once eligibility within an already admitted grant."""
    threshold = max(1024, min(65536, grant // 16))
    return encoded_bytes >= threshold and encoded_bytes * rows > grant


def measured_merge_window(window, largest):
    """Narrow only the existing fan-in using measured retained frame size."""
    per_reader = 4 * largest + 4 * window.read_chunk_bytes + 1024
    fan = max(2, (window.merge_reader_bytes - 4096) // per_reader)
    return replace(window, merge_fan_in=min(window.merge_fan_in, fan))


def sample_fraction(value):
    fraction = float(value)
    if not 0.0 <= fraction <= 1.0:
        raise DataflowError('INVALID_CONTRACT', 'sample fraction must be in [0, 1]')
    return fraction


def sample_record(record_id, fraction, *, seed, occurrence_id):
    key = shuffle_key_bytes(record_id, seed=seed, occurrence_id=occurrence_id)
    return int.from_bytes(key[:8], 'big') / float(1 << 64) < fraction
