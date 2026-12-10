"""Bounded ordinary source readers (lane S, C04).

Each reader owns its snapshot, split, next-read cursor, read-but-not-sent refs
and a bounded decoder/FD. ``next_record`` advances at most one bounded record;
``snapshot`` reports the next read position plus pending refs (the sent frontier
lives in the channel, never here).
"""
from __future__ import annotations

from dataclasses import dataclass, replace, field
from demiflow.execution.contracts.dataflow import stage_resident_bytes

import gzip
import io
import json
import pickle
import itertools
import sys
from collections import deque
from pathlib import Path
from typing import Any, Iterator, Mapping

from demiflow.data.sources import DatasourceSource, FileSource, ItemsSource, IterableSource, LanceSource, MaterializedSource, RangeSource, SqlSource
from demiflow.execution.contracts.dataflow import ArtifactRef, Record, RuntimeServices, SourceCursor, SourcePoll, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_record_value
from demiflow.execution.contracts.recovery_contract import identity

from .chunk_metadata import (
    source_chunk_metadata_bounds, validate_source_chunk_metadata,
    validate_source_control, source_control_integer,
)

_RECORD_MEDIA_TYPE = "application/vnd.demiflow.record.v3"

# Engine control fields every built-in reader's Record.source_position carries.
_POSITION_FIELDS = {
    'range': ('next',), 'items': ('index',), 'materialized': ('index',),
    'file': ('file_index', 'record_index'), 'lance': ('row_offset',),
    'datasource': ('index',), 'iterable': ('index',),
}


@dataclass(frozen=True)
class SourceCapture:
    """One reader boundary; pending records are not durable cursors yet.

    Only immutable values and their native backing owners survive here. The
    reader, iterator, source service and live work are deliberately not held.
    """
    source_id: str
    cursor: SourceCursor
    pending_records: tuple[Record, ...]
    resident_bytes: int
    retained_bytes: int
    chunk_state: object | None = None
    _metadata_bytes: int = field(default=0, repr=False, compare=False)
    _projection: object = field(default=None, repr=False, compare=False)
    _closed: bool = field(default=False, repr=False, compare=False)

    def _holding_parts(self):
        from demiflow.execution.contracts.record_codec import record_holding_components
        records = self.pending_records
        if self.chunk_state is not None:
            state = self.chunk_state
            records += (() if state.building is None else state.building.records)
            records += tuple(record for _, rows in state.ready for record in rows)
        facts, ordinary = record_holding_components(records, bounds=self._projection.bounds)
        return tuple(('capture-' + str(i), fact) for i, fact in enumerate(facts)), ordinary + self._metadata_bytes

    @property
    def native_holdings(self):
        """Complete original body/residual snapshot; old queries retain their pins."""
        return self._projection.sample()

    @property
    def non_native_retained_bytes(self):
        """Ordinary capture fields in the same complete holding projection."""
        return self.native_holdings.non_native_retained_bytes

    @property
    def unaccounted_bytes(self):
        """Standalone charge only when no original physical callback is bound."""
        return self.retained_bytes if self._projection is None or self._projection.account is None else 0

    def close(self):
        """Drop actual captured bodies; retry a failed release notification."""
        if not self._closed:
            object.__setattr__(self, 'pending_records', ())
            object.__setattr__(self, 'chunk_state', None)
            from demiflow.execution.contracts.record_codec import metadata_bytes
            object.__setattr__(self, '_metadata_bytes', metadata_bytes((self.source_id,
                self.cursor.offset, self.cursor.pending_refs, self.cursor.lease_ref)))
            object.__setattr__(self, '_closed', True)
        if self._projection is not None:
            self._projection.changed(force=True)


def _close_sync_capture(reader):
    # A failed release remains reachable from the original reader for retry.
    capture = getattr(reader, '_sync_capture', None)
    if capture is not None:
        capture.close()
        reader._sync_capture = None


def _register_source_capture(capture, reader, bounds):
    from demiflow.execution.contracts.resident_projection import ResidentProjection
    # _holding_parts reads the projection's original bounds during construction.
    from types import SimpleNamespace
    object.__setattr__(capture, '_projection', SimpleNamespace(bounds=bounds))
    projection = ResidentProjection(capture, bounds, capture._holding_parts)
    object.__setattr__(capture, '_projection', projection)
    account = getattr(reader, '_native_account', None)
    if account is not None:
        projection.bind(account)
    return capture


@dataclass(frozen=True)
class SourceNativePending:
    """Rows a native batch/probe step returned whose delivery is unconfirmed.

    The cursor already stands after them. ``rows`` covers the sealed source
    columns and shares the real parent buffers the reader still counts in
    ``buffered_bytes``. Each row keeps the ordinary LanceReader identity:
    position {version, fragment_id, row_offset} at ``row_offset + i`` and
    sequence ``start_sequence + i``; no row_id or new hash is derived.
    """
    fragment_id: int
    row_offset: int
    start_sequence: int
    rows: Any
    # Original Record identity context of this reader (16 SourceNativePending).
    version: int = 0
    source_id: str = ''
    split_id: str = ''
    schema_ref: Any = None
    material_refs: tuple = ()

    @property
    def row_count(self) -> int:
        return self.rows.num_rows

    def identity_at(self, index: int):
        """05's original Record identity of row ``index``; no payload hydration."""
        from demiflow.execution.contracts.source_native import SourceNativeIdentity
        from demiflow.execution.contracts.recovery_contract import identity as _identity
        if type(index) is not int or not 0 <= index < self.row_count:
            raise DataflowError('INVALID_CONTRACT', 'Native identity index lies outside the returned slice')
        offset = source_control_integer(self.row_offset, 'Native pending row_offset', advance=index)
        sequence = source_control_integer(self.start_sequence, 'Native pending sequence', advance=index)
        position = {'version': self.version, 'fragment_id': self.fragment_id, 'row_offset': offset}
        return SourceNativeIdentity(_identity([self.source_id, self.split_id, position]), position,
                                    sequence, self.schema_ref, self.material_refs)

    def advanced(self, count: int) -> 'SourceNativePending':
        """The same slice without its first ``count`` actually transferred rows."""
        return replace(self,
            row_offset=source_control_integer(self.row_offset, 'Native pending row_offset', advance=count),
            start_sequence=source_control_integer(self.start_sequence, 'Native pending sequence', advance=count),
            rows=self.rows.slice(count))


def _native_pending(reader, fragment_id, row_offset, start_sequence, rows):
    return SourceNativePending(fragment_id, row_offset, start_sequence, rows, reader._version,
        reader._snapshot.source_id, reader._split.split_id, reader._schema_ref, reader._material_refs)


def _native_pending_records(reader, native, bounds):
    """Hydrate unconfirmed native rows into their original Record form."""
    from demiflow.execution.sources.arrow_payload import fallback_row
    records = []
    for index in range(native.row_count):
        lineage = native.identity_at(index)
        from demiflow.execution.contracts.record_codec import (
            arrow_row_hydration_bound, admit_workspace, retained_records_bytes)
        peak = arrow_row_hydration_bound(native.rows, index, bounds=bounds)
        held = retained_records_bytes(records, bounds)
        frame = getattr(reader, '_shared_frame_call', None)
        if frame is not None:
            frame(admit_workspace, peak, bounds, _frame_retained=held)
        else:
            admit_workspace(peak, bounds, resident_bytes=stage_resident_bytes(
                getattr(reader._services, 'assignment', None)), retained=reader.retained_bytes + held)
        row = fallback_row(native.rows, index)
        encoded = _encoded_size(row, max_bytes=bounds.max_row_bytes)
        records.append(Record(lineage.record_id, dict(lineage.source_position), None, row, encoded,
                              lineage.sequence, lineage.schema_ref, material_refs=lineage.material_refs))
    return tuple(records)


def capture_source_state(reader, *, bounds) -> SourceCapture:
    """Called under the original work advance lock; never flush or write."""
    if isinstance(reader, SourceChunkReader):
        from .chunk_capture import capture_chunk_source
        return capture_chunk_source(reader, bounds=bounds)
    return _register_source_capture(_ordinary_source_capture(reader, bounds=bounds), reader, bounds)


def _ordinary_source_capture(reader, *, bounds):
    if not isinstance(reader, _BaseReader):
        raise DataflowError('INVALID_CONTRACT', 'Source does not provide a stable capture adapter')
    reader._check_open()
    validate_source_control(reader._snapshot, reader._offset, reader._next_sequence)
    cursor = SourceCursor(reader._split.split_id, reader._offset, reader._next_sequence,
                          reader._eoi, reader._lease_ref, tuple(reader._pending))
    pending = () if reader._pending_record is None else (reader._pending_record,)
    native = reader._native_pending
    if native is not None:
        # A returned but unconfirmed native slice is captured as its original
        # per-row pending Records, persisted through the same pending refs.
        if pending:
            raise DataflowError('INVALID_CONTRACT', 'Source holds both a pending record and a native slice')
        pending = _native_pending_records(reader, native, bounds)
    if pending and (pending[-1].sequence + 1 != cursor.next_sequence
                    or any(b.sequence != a.sequence + 1 for a, b in zip(pending, pending[1:]))):
        raise DataflowError('INVALID_CONTRACT', 'Source pending record differs from its read boundary')
    from demiflow.execution.contracts.record_codec import metadata_bytes, retained_record_bytes, resident_limit
    resident = resident_limit(bounds, stage_resident_bytes(getattr(reader._services, 'assignment', None)))
    metadata = metadata_bytes((reader._snapshot.source_id, cursor.offset, cursor.pending_refs, cursor.lease_ref))
    from demiflow.execution.contracts.record_codec import retained_records_bytes
    retained = metadata + retained_records_bytes(pending, bounds)
    # Hydrated rows are independent ordinary bodies. The original reader keeps
    # its Arrow parent charged for its own actual lifetime, not this capture's.
    if (retained > resident
            or len(cursor.pending_refs) + (len(pending) if native is not None else 0) > bounds.max_pending_events):
        raise DataflowError('BUDGET_EXCEEDED', 'Source capture exceeds its original retained budget')
    return SourceCapture(reader._snapshot.source_id, cursor, pending, resident, retained, _metadata_bytes=metadata)


def persist_source_state(capture: SourceCapture, *, store, bounds, maximum_material_bytes=None):
    """Save only a fixed source value through its registered candidate view."""
    if type(capture) is not SourceCapture:
        raise DataflowError('INVALID_CONTRACT', 'Source persistence requires an original capture')
    if capture._closed:
        raise DataflowError('FENCED', 'Source capture has already released its original bodies')
    if capture.chunk_state is not None:
        from .chunk_capture import persist_chunk_source
        return persist_chunk_source(capture, store=store, bounds=bounds,
                                    maximum_material_bytes=maximum_material_bytes)
    from demiflow.execution.contracts.record_codec import frame_parts
    pending = list(capture.cursor.pending_refs)
    for record in capture.pending_records:
        size, chunks = frame_parts(record, bounds, resident_bytes=capture.resident_bytes,
                                   retained=capture.unaccounted_bytes, newline=False)
        try:
            pending.append(store.put(chunks, max_bytes=size,
                                     media_type='application/vnd.demiflow.source-pending.v3'))
        finally:
            chunks.close()
    cursor = replace(capture.cursor, offset=thaw_record_value(capture.cursor.offset),
                     pending_refs=tuple(pending))
    return cursor, None, ()


def _load_row(ref: ArtifactRef, store: Any, max_bytes: int) -> Any:
    raw = b"".join(store.read(ref, max_bytes=max_bytes))
    from demiflow.execution.contracts.record_codec import _decode_payload
    return _decode_payload(raw, max_bytes=max_bytes)


def _source_plan(snapshot: SourceSnapshot, services: RuntimeServices) -> Any:
    program = services.programs.get(snapshot.source_id)
    if program is None:
        raise DataflowError("INVALID_CONTRACT", "no verified source program for this occurrence")
    return program.value


def _encoded_size(row: Any, *, max_bytes: int) -> int:
    """Original typed payload size, without encoding or building a typed tree.

    A trusted Record reuses its frozen body facts; a BufferRowRef or a new
    plain value is measured by the original shape walk.
    """
    from demiflow.execution.contracts.record_codec import _typed_shape, record_body_facts
    if type(row) is Record:
        from types import SimpleNamespace
        facts = record_body_facts(row, SimpleNamespace(max_row_bytes=max_bytes), need='encoded')
        return facts.typed_bytes if row.inline is not None else row.encoded_bytes
    return _typed_shape(row, max_bytes, need='encoded')[0]


def _native_hold_pending():
    from .arrow_payload import NATIVE_PENDING
    return NATIVE_PENDING


def _close_source_handles(reader, names):
    """Close this reader's bounded independent handles, keeping the first error.

    Every handle is attempted even after an earlier failure. A handle is
    detached only after its own close returned, so a failed one stays on the
    reader, still counted, and the next close retries exactly that handle;
    handles already closed are never closed twice. One object reachable under
    several names is closed once and detached from all of them.
    """
    first, done, failed = None, set(), set()
    for name in names:
        handle = getattr(reader, name, None)
        if handle is None:
            continue
        key = id(handle)
        if key in failed:
            continue
        if key not in done:
            close = getattr(handle, 'close', None)
            if callable(close):
                try:
                    close()
                except BaseException as error:
                    failed.add(key)
                    if first is None:
                        first = error
                    else:
                        first.add_note('Additional source close failed: ' + type(error).__name__)
                    continue
            done.add(key)
        setattr(reader, name, None)
    if first is not None:
        raise first


class _BaseReader:
    """Shared cursor/sequence/pending bookkeeping; subclasses read one row at a time."""

    def __init__(self, snapshot: SourceSnapshot, *, services: RuntimeServices) -> None:
        self._snapshot = snapshot
        self._services = services
        from demiflow.execution.contracts.record_codec import resident_limit
        bounds = services.bounds
        self._measure_row_copies = (getattr(services, 'measured_workspace', False)
            or resident_limit(bounds, stage_resident_bytes(getattr(services, 'assignment', None))) < bounds.max_batch_bytes + bounds.max_row_bytes)
        self._split: SourceSplit | None = None
        self._offset: dict[str, Any] = {}
        self._next_sequence = 0
        self._eoi = False
        self._pending: tuple[ArtifactRef, ...] = ()
        self._replay_pending = deque()
        self._native_source_block = None
        self._native_source_hold = 0
        self._pending_record = None
        self._native_pending = None
        self._native_batch_hold = 0
        self._native_parent = None
        self._pinned_scan = None
        self._hydration_bytes = 0
        # Local monotonic revision of this reader's native holdings: accept,
        # slice handoff, acknowledgement and real release each advance it.
        self._native_revision = 0
        # hold_id -> the live original parent (Arrow batch or BufferBlock).
        self._native_holds = {}
        self._native_represented = {}
        self._held_pull = None
        self._native_sampled = ((), 0)
        self._native_hold_sequence = 0
        self._native_parent_hold = None
        self._native_account = None
        self._native_wakeup = None
        self._lease_ref: ArtifactRef | None = None
        # _stopped: no further read/open/scope switch. _closed: physical
        # cleanup finished. A failed cleanup leaves _stopped without _closed,
        # so close() can be retried on the same owner.
        self._stopped = False
        self._closed = False
        self._opened = False
        self._chunk_setup_pending = False
        from demiflow.execution.storage.record_schema import RecordSchemas
        self._schemas = RecordSchemas(services)
        self._schema_ref = None
        self._material_refs = ()
        self._chunk_services_base = None
        self._chunk_detached = False
        self._chunk_schema = None

    @property
    def _pending_record(self):
        return self._pending_record_value

    # Readers that publish their own pending holding to the Worker frame window.
    # Items does so for literal rows; FileReader for every row it decoded.
    _counts_pending = False

    @_pending_record.setter
    def _pending_record(self, record):
        # A source owns exactly one pending shell. Its immutable metadata is
        # measured on replacement, not every time the worker asks for holding.
        self._pending_record_value = record
        self._pending_hold_bytes = 0
        if record is not None and (self._counts_pending or getattr(self, '_literal_rows', None) is not None):
            self._pending_hold_bytes = self._pending_shell_bytes(record)

    def _pending_shell_bytes(self, record):
        from demiflow.execution.contracts.record_codec import retained_record_bytes, _body_facts_bytes
        return retained_record_bytes(record, self._services.bounds) - _body_facts_bytes(record)

    @property
    def pending_record_bytes(self):
        record = self._pending_record
        if record is None:
            return 0
        from demiflow.execution.contracts.record_codec import retained_record_bytes, _record_native_bytes
        size = retained_record_bytes(record, self._services.bounds)
        from demiflow.execution.contracts.dataflow import BufferRowRef
        if (type(record.inline) is BufferRowRef
                and record.inline.block is self._native_source_block):
            size -= _record_native_bytes(record, self._services.bounds)
        return size

    @property
    def buffered_bytes(self):
        return self._native_source_hold + self._native_batch_hold

    @property
    def hydration_bytes(self):
        """Live source/probe hydration objects, excluding native_holdings."""
        return self._hydration_bytes

    # -- M09-M16-PUBLIC-BACKING-HOLDING-FACTS / Q3: 16 NativeHoldingSnapshot --
    @property
    def non_native_retained_bytes(self) -> int:
        """Every live resident charge of this reader not represented by holds.

        Each hold records the exact part of this reader's own retained charge
        that its real native body/layout facts stand for (the parent batch,
        probe batch, or native block body and layout, including a FileReader
        decoder-held batch). The residual is the rest: pending record,
        hydration, decoder/stream buffers, literal index and metadata. It is a
        sum of this reader's own components, never retained minus 16 facts,
        and is non-negative by construction.
        """
        residual = self.retained_bytes - sum(self._native_represented.values())
        if residual < 0:
            raise DataflowError('INVALID_CONTRACT', 'Source native representation exceeds its retained charge')
        return residual

    @property
    def native_holdings(self):
        """16 NativeHoldingSnapshot(revision, holdings, non_native_retained_bytes).

        One complete sample: hold facts and the residual are taken together,
        and any change of either advances this reader's local monotonic
        revision, so one revision never carries two different values.
        """
        # The snapshot shell and pins are short-lived caller workspace; they
        # are admitted before facts are built (a plain check, as 14 does: the
        # aggregate meter itself gathers these snapshots and must not recurse).
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(512 + 256 * len(self._native_holds), self._services.bounds)
        residual = self.non_native_retained_bytes
        key = (tuple(self._native_holds), residual)
        if key != self._native_sampled:
            self._native_revision += 1
            self._native_sampled = key
        return self._native_snapshot(self._native_revision, residual)

    def _native_snapshot(self, revision, residual, extra=()):
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
        return NativeHoldingSnapshot(revision, tuple(
            (hold_id, self._native_facts(value)) for hold_id, value in self._native_holds.items()) + extra,
            non_native_retained_bytes=residual)

    def _native_facts(self, value):
        from demiflow.execution.contracts.buffer_layout import (
            BufferBlock, buffer_block_holding_facts, native_buffer_holding_facts)
        if type(value) is BufferBlock:
            return buffer_block_holding_facts(value)
        return native_buffer_holding_facts(value, bounds=self._services.bounds)

    def bind_native_accounting(self, account, *, bounds) -> None:
        """Bind account(owner, snapshot) of the original physical frame (09).

        Additions and residual growth are proposed as the complete next
        snapshot before they take effect (a rejection changes no hold,
        residual or revision); decreases are reported after the real release.
        Binding submits the current snapshot; None unbinds. No budget is made.
        """
        if (account is not None and not callable(account)) or bounds != self._services.bounds:
            raise DataflowError('INVALID_CONTRACT', 'Native account requires original bounds and callback')
        if account is not None:
            account(self, self.native_holdings)
        self._native_account = account

    def bind_native_wakeup(self, wakeup) -> None:
        """Bind the existing instance wakeup for actual local holding changes."""
        if wakeup is not None and not callable(wakeup):
            raise DataflowError('INVALID_CONTRACT', 'Native wakeup must be callable')
        self._native_wakeup = wakeup

    def _native_add(self, value, kind, *, represented, install=None, preinstalled=0, admitted=False):
        """Admit one new live parent before it is exposed; return its hold_id.

        ``represented`` is the part of this reader's retained charge that the
        hold's facts stand for once ``install`` ran; ``preinstalled`` is the
        part of it already charged (it moves from residual to the hold). The
        complete proposed snapshot goes to the bound account first; without
        an account the full parent passes the original frame admission.
        """
        hold_id = 'source-%s-%d' % (kind, self._native_hold_sequence + 1)
        facts = self._native_facts(value)
        residual = self.non_native_retained_bytes - preinstalled
        if residual < 0 or preinstalled > represented:
            raise DataflowError('INVALID_CONTRACT', 'Source native hold claims more than its charge')
        if self._native_account is not None:
            self._native_account(self, self._native_snapshot(self._native_revision + 1, residual,
                                                             ((hold_id, facts),)))
        elif not admitted:
            self._admit_decode(facts.backing_bytes + facts.layout_bytes)
        if install is not None:
            install()
        self._native_hold_sequence += 1
        self._native_holds[hold_id] = value
        self._native_represented[hold_id] = represented
        self._native_revision += 1
        actual = self.non_native_retained_bytes
        self._native_sampled = (tuple(self._native_holds), actual)
        self._native_notify(report=actual != residual)
        return hold_id

    def _native_remove(self, hold_id, uninstall=None):
        """Report one hold's real release (after it happened)."""
        if hold_id is None or hold_id not in self._native_holds:
            return
        del self._native_holds[hold_id]
        del self._native_represented[hold_id]
        if uninstall is not None:
            uninstall()
        self._native_revision += 1
        self._native_sampled = (tuple(self._native_holds), self.non_native_retained_bytes)
        self._native_notify()

    def _native_changed(self):
        """Slice handoff / acknowledgement: same parents, new local revision."""
        self._native_revision += 1
        self._native_sampled = (tuple(self._native_holds), self.non_native_retained_bytes)
        self._native_notify()

    def _residual_change(self, mutate, undo):
        """Apply one residual change; growth is proposed first and rolled back.

        The complete next snapshot (same holds, new residual) is proposed to
        the bound account before the grown state is observable; a rejection
        restores the old state. A decrease is reported after it happened.
        """
        before = self.non_native_retained_bytes
        mutate()
        after = self.non_native_retained_bytes
        if after == before:
            return
        if after > before and self._native_account is not None:
            try:
                self._native_account(self, self._native_snapshot(self._native_revision + 1, after))
            except BaseException:
                undo()
                raise
            self._native_revision += 1
            self._native_sampled = (tuple(self._native_holds), after)
            self._native_notify(report=False)
            return
        self._native_revision += 1
        self._native_sampled = (tuple(self._native_holds), after)
        self._native_notify()

    def _native_sync(self):
        """Report a residual change that took effect inside a provider (14
        stream buffers) or a release, after it happened, at a step boundary."""
        if self._native_account is None and self._native_wakeup is None:
            return
        key = (tuple(self._native_holds), self.non_native_retained_bytes)
        if key != self._native_sampled:
            self._native_revision += 1
            self._native_sampled = key
            self._native_notify()

    def _set_hydration(self, size):
        old = self._hydration_bytes
        def mutate():
            self._hydration_bytes = size
        def undo():
            self._hydration_bytes = old
        self._residual_change(mutate, undo)

    def _native_notify(self, *, report=True):
        if report and self._native_account is not None:
            self._native_account(self, self._native_snapshot(self._native_revision, self._native_sampled[1]))
        if self._native_wakeup is not None:
            self._native_wakeup()

    @property
    def retained_bytes(self):
        return self.buffered_bytes + self.pending_record_bytes + self._hydration_bytes

    # -- D16 public ports for the Worker (09); no caller reads private state --
    def bind_frame_call(self, frame_call) -> None:
        """Bind the Worker's original shared frame accounting call, or None.

        Every later decode/conversion admission of this reader composes with
        the same grant through it; binding creates no budget or authority.
        """
        if frame_call is not None and not callable(frame_call):
            raise DataflowError('INVALID_CONTRACT', 'Source frame accounting requires a callable original hook')
        self._shared_frame_call = frame_call

    @property
    def end_of_input(self) -> bool:
        """True once the real source end has been read (replay may remain)."""
        return self._eoi

    @property
    def input_exhausted(self) -> bool:
        """Real end read and every restored pending frame already replayed."""
        return self._eoi and not self._replay_pending

    @property
    def pending_record(self):
        """The one read-but-not-handed-off Record this reader still holds."""
        return self._pending_record

    @property
    def read_sequence(self) -> int:
        """Next source sequence (exclusive count of records read so far)."""
        return self._next_sequence

    @property
    def pending_native(self):
        """The unconfirmed native batch/probe slice (SourceNativePending) or None."""
        return self._native_pending

    def acknowledge_native_rows(self, count: int) -> None:
        """Confirm delivery of the first ``count`` rows of the native slice.

        Only that real prefix leaves the pending set; the rest keeps its
        original positions and sequences for capture or a later confirmation.
        """
        self._check_open()
        native = self._native_pending
        if (native is None or type(count) is not int
                or not 0 < count <= native.row_count):
            raise DataflowError('INVALID_CONTRACT', 'Native acknowledgement exceeds the returned slice')
        self._native_pending = None if count == native.row_count else native.advanced(count)
        self._native_changed()
        self._native_released()

    def _native_released(self) -> None:
        """Hook: drop a native parent hold once no slice or remainder uses it."""

    def _require_native_transferred(self) -> None:
        """A later read waits until the prior native slice actually transferred."""
        if self._native_pending is not None:
            raise DataflowError('CAPACITY_PENDING', 'Source native slice awaits its actual transfer acknowledgement')

    def _pending_window(self) -> int:
        """Rows a native step may return and still be captured as pending refs."""
        window = self._services.bounds.max_pending_events - len(self._pending)
        if window <= 0:
            raise DataflowError('CAPACITY_PENDING', 'Source pending window is full')
        return window

    def _admit_decode(self, peak):
        """Admit a decoder/conversion peak that already includes this reader's holding.

        Within a Worker the original shared frame call composes it with every
        other admitted owner of the same grant; standalone readers use the
        assignment's resident grant. Neither path creates another budget.
        """
        from demiflow.execution.contracts.record_codec import admit_workspace
        bounds = self._services.bounds
        shared = getattr(self, '_shared_frame_call', None)
        if shared is not None:
            if type(peak) is not int or peak < 0:
                raise DataflowError('INVALID_CONTRACT', 'Source decoder requires its nonnegative byte peak')
            # A parser can retire a container before publishing its next hold.
            # The shared frame still charges that older, larger buffer. Keep
            # that charge through this admission instead of subtracting more
            # than the proposed peak; the next actual hold retires it normally.
            shared(admit_workspace, max(peak, self.buffered_bytes), bounds,
                   _frame_source_reader_growth=self)
            return
        admit_workspace(peak, bounds,
                        resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)),
                        retained=self.retained_bytes - self.buffered_bytes)

    def bind_chunk_services(self, services: RuntimeServices | None) -> None:
        """Bind one durable source scope before any write; detach preserves type.

        This only borrows the original work's narrow services. Actual scope
        admission and material custody remain with the original artifact port.
        It never closes the parent writer or releases the old scope's owners.
        """
        if self._stopped or self._pending_record is not None or self._replay_pending:
            raise DataflowError('FENCED', 'Source scope switch requires an actual idle read boundary')
        if services is None:
            if self._chunk_detached:
                return
            if self._chunk_services_base is None:
                raise DataflowError('FENCED', 'Ordinary source has no chunk scope to detach')
            schema = self._schemas.output_schema
            if schema is None and self._schema_ref is not None:
                schema = self._schemas.read(self._schema_ref)
            if schema is not None:
                # At most one schema value survives detach, within the
                # original <=64KiB schema/control bound.
                from demiflow.execution.contracts.record_schema import encode_schema
                encode_schema(schema, bounds=self._services.bounds)
            self._chunk_schema = schema
            self._schema_ref = None
            self._schemas.clear_cache()
            self._chunk_detached = True
            return
        base = self._services if self._chunk_services_base is None else self._chunk_services_base
        if (services.bounds != base.bounds or services.assignment != base.assignment
                or services.work != base.work or services.assignment_epoch != base.assignment_epoch
                or not services.store.allocation_scope_id):
            raise DataflowError('FENCED', 'Source scope must retain its original work and narrow bounds')
        if self._chunk_services_base is not None and not self._chunk_detached:
            if services.store is self._services.store:
                return
            raise DataflowError('FENCED', 'Source must detach its original chunk view before replacement')
        from demiflow.execution.storage.record_schema import RecordSchemas
        schemas = RecordSchemas(services)
        ref = schemas.put(self._chunk_schema) if self._chunk_schema is not None else None
        self._chunk_services_base = base
        self._services, self._schemas, self._schema_ref = services, schemas, ref
        self._chunk_detached = False

    # -- lifecycle ---------------------------------------------------------
    def open(self, split: SourceSplit, cursor: SourceCursor | None) -> None:
        self._open_position(split, cursor)
        try:
            self._setup(split)
            validate_source_control(self._snapshot, self._offset, self._next_sequence,
                                    history=cursor is not None)
        except BaseException as error:
            # A failed setup closes whatever it already created and keeps the
            # original error; the reader never becomes pullable.
            try:
                self.close()
            except BaseException as cleanup:
                error.add_note('Source setup cleanup failed: ' + type(cleanup).__name__)
            raise
        self._opened = True

    def restore_chunk_position(self, split: SourceSplit, cursor: SourceCursor) -> None:
        """Restore checked source coordinates without opening a decoder or writer.

        The source owner calls this only after validating the original full W.
        It grants no read: the existing admitted building scope must be bound
        before resume_chunk_setup performs the original adapter's setup.
        """
        if type(cursor) is not SourceCursor:
            raise DataflowError('FENCED', 'Deferred source reopen requires its original cursor')
        self._open_position(split, cursor)
        self._chunk_setup_pending = True
        self._opened = True

    def resume_chunk_setup(self) -> None:
        """Run the original setup once, under the admitted next chunk's store."""
        if not self._chunk_setup_pending:
            return
        self._check_open()
        if not self._services.store.allocation_scope_id or self._chunk_detached:
            raise DataflowError('FENCED', 'Deferred source setup requires its original admitted chunk scope')
        # If setup raises after acquiring a resource, ordinary close still runs
        # its teardown; a failed setup never becomes a successful source pull.
        self._chunk_setup_pending = False
        self._setup(self._split)
        validate_source_control(self._snapshot, self._offset, self._next_sequence, history=True)

    def _open_position(self, split: SourceSplit, cursor: SourceCursor | None) -> None:
        if self._stopped:
            raise DataflowError('CANCELLED', 'Closed source reader cannot reopen')
        if self._opened:
            raise DataflowError("INVALID_CONTRACT", "reader is already open")
        if split.source_id != self._snapshot.source_id:
            raise DataflowError("INVALID_CONTRACT", "split belongs to another source")
        if split.split_id != identity([self._snapshot.source_id, thaw_record_value(split.locator)]):
            raise DataflowError("INVALID_CONTRACT", "split_id does not match its locator")
        self._restoring = cursor is not None
        if cursor is not None:
            if cursor.split_id != split.split_id:
                raise DataflowError("INVALID_CONTRACT", "cursor belongs to another split")
            if self._snapshot.replay == "attempt_only":
                raise DataflowError("INVALID_CONTRACT", "attempt_only source cannot resume from a cursor")
            offset = thaw_record_value(cursor.offset)
            # A restored cursor's counters are saved facts: illegal values are
            # incompatible history, never a fresh read from the beginning.
            validate_source_control(self._snapshot, offset, cursor.next_sequence, history=True)
            pending = tuple(cursor.pending_refs)
            if len(pending) > cursor.next_sequence:
                raise DataflowError('INCOMPATIBLE_HISTORY',
                                    'Source pending records exceed their saved read sequence')
            # Pending media and count are checked before setup, not lazily on
            # the first replay pull.
            if (len(pending) > self._services.bounds.max_pending_events
                    or any(type(ref) is not ArtifactRef
                           or ref.media_type != 'application/vnd.demiflow.source-pending.v3'
                           for ref in pending)):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Source pending records lack their original provenance')
            self._offset = offset
            self._next_sequence = cursor.next_sequence
            self._eoi = cursor.end_of_input
            self._pending = pending
            self._replay_pending.extend(pending)
            # Pending frames are the most recent unhanded reads, in order.
            self._replay_sequence = cursor.next_sequence - len(pending)
            self._lease_ref = cursor.lease_ref
        else:
            self._offset = dict(split.start_cursor)
            self._next_sequence = 0
            self._eoi = False
            self._pending = ()
            self._lease_ref = None
            validate_source_control(self._snapshot, self._offset, self._next_sequence)
        self._split = split

    def next_record(self) -> SourcePoll:
        try:
            return self._next_record()
        finally:
            self._native_sync()

    def _next_record(self) -> SourcePoll:
        self._check_open()
        if self._chunk_detached or self._chunk_setup_pending:
            raise DataflowError('FENCED', 'Detached source cannot pull or write pending material')
        if self._replay_pending:
            from demiflow.execution.storage.streams import read_pending_frame
            from demiflow.execution.contracts.record_codec import decode_document
            ref = self._replay_pending.popleft()
            if ref.media_type != "application/vnd.demiflow.source-pending.v3":
                raise DataflowError("INCOMPATIBLE_HISTORY", "pending source record lacks provenance")
            if getattr(self, '_literal_rows', None) is not None:
                from demiflow.execution.storage.streams import read_document
                from demiflow.execution.contracts.record_codec import decode_frame, line_limit
                raw = self._literal_frame_call(read_document, ref, self._services.store,
                    self._services.bounds, _maximum=line_limit(self._services.bounds))
                encoded, saved = self._literal_frame_call(decode_frame, raw, self._services.bounds, newline=False)
                del raw
                record = self._literal_frame_call(decode_document, encoded,
                    record_id=saved['record_id'], sequence=saved['sequence'], bounds=self._services.bounds)
            else:
                encoded, saved = read_pending_frame(ref, self._services.store,
                    self._services.bounds, resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)))
                record = decode_document(encoded,
                    record_id=saved["record_id"], sequence=saved["sequence"],
                    bounds=self._services.bounds, resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)))
            self._check_replayed(record)
            # Retain the replayed item until the next successful pull confirms
            # ordered publication, just as on the original attempt.
            self._pending = (ref, *self._replay_pending)
            return SourcePoll("record", record, 0)
        if self._eoi:
            return SourcePoll("eoi", None, 0)
        # Pulling again confirms the previous record reached the ordered output.
        self._require_native_transferred()
        self._pending = ()
        self._pending_record = None
        validate_source_control(self._snapshot, self._offset, self._next_sequence, advance=1)
        before = self._pull_state()
        if self._held_pull is not None:
            # A row whose publication the owner account refused: reuse it with
            # its post-pull position instead of pulling the source again.
            result, after = self._held_pull
            self._held_pull = None
            self._restore_pull_state(after)
        else:
            result = self._advance()
            if result is _native_hold_pending():
                return SourcePoll('pending', None, 1)
            after = self._pull_state()
        validate_source_control(self._snapshot, self._offset, self._next_sequence)
        if result is None:
            self._eoi = True
            return SourcePoll("eoi", None, 0)
        row, position = result
        sequence = self._next_sequence
        record_id = identity([self._snapshot.source_id, self._split.split_id, position])
        from demiflow.execution.contracts.record_codec import ArrowPayload
        if isinstance(row, ArrowPayload):
            record = Record(record_id, position, row.ref, None, row.encoded_bytes, sequence, self._schema_ref,
                            material_refs=self._material_refs)
        else:
            encoded_bytes = getattr(self, '_decoded_row_bytes', None)
            self._decoded_row_bytes = None
            if encoded_bytes is None:
                encoded_bytes = self.measured_row_size(row)
            else:
                # The decoded immutable row and the source Record's frozen
                # containers/array copy briefly coexist before publication.
                from demiflow.execution.contracts.record_codec import admit_workspace, _typed_shape
                native = _typed_shape(row, self._services.bounds.max_row_bytes)[1]
                self._literal_frame_call(admit_workspace, 2 * native + 512, self._services.bounds)
            record = Record(record_id, position, None, row, encoded_bytes, sequence, self._schema_ref,
                            material_refs=self._material_refs)
        previous = (self._pending_record, self._next_sequence, self._eoi)
        def publish():
            if self._snapshot.replay != "attempt_only":
                # Keep one bounded in-flight row. Persist it only if a snapshot
                # precedes its downstream acknowledgement, not on every seek read.
                self._pending_record = record
            self._next_sequence += 1
            # Some immutable sources prove exhaustion from the sealed split alone.
            # Do not require a post-checkpoint pull merely to discover that the last
            # published row was already the end. Keep its pending replay reference
            # until the normal downstream acknowledgement, even with EOI known.
            if self._at_known_end():
                self._eoi = True
        def unpublish():
            self._pending_record, self._next_sequence, self._eoi = previous
        # Q3: the pending record is residual growth, proposed before exposure.
        # A refusal restores the pre-pull cursor (a capture then re-reads this
        # row) and keeps the pulled row for the next attempt.
        try:
            self._residual_change(publish, unpublish)
        except BaseException:
            self._restore_pull_state(before)
            self._held_pull = (result, after)
            raise
        return SourcePoll("record", record, 0)

    _PULL_ATTRS = ('_offset', '_next_sequence', '_eoi', '_index', '_value', '_record_index',
                   '_file_index', '_row_offset', '_fragment_id', '_spool_index', '_last_key',
                   '_decoded_row_bytes', '_material_refs', '_schema_ref')

    def _pull_state(self):
        from copy import copy
        return {name: copy(getattr(self, name)) for name in self._PULL_ATTRS if hasattr(self, name)}

    def _restore_pull_state(self, state):
        for name, value in state.items():
            setattr(self, name, value)

    def _check_replayed(self, record):
        """A restored pending frame must be this split's original next record.

        Its sequence continues the saved prefix exactly, its position carries
        this source's legal control fields, and its record_id is the original
        identity(source, split, position). Anything else is incompatible
        history: it is neither delivered nor silently re-read.
        """
        expected = self._replay_sequence
        position = record.source_position
        try:
            if not isinstance(position, Mapping):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'pending source position is not a mapping')
            fields = _POSITION_FIELDS.get(self._snapshot.kind, ())
            for name in fields:
                if name not in position:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'pending source position lacks ' + name)
                source_control_integer(position[name], 'Pending source ' + name, history=True)
        except DataflowError as error:
            raise DataflowError('INCOMPATIBLE_HISTORY', str(error)) from error
        if (record.sequence != expected
                or record.record_id != identity([self._snapshot.source_id, self._split.split_id,
                                                 thaw_record_value(position)])):
            raise DataflowError('INCOMPATIBLE_HISTORY',
                                'pending source record differs from its original split sequence/identity')
        self._replay_sequence = expected + 1

    def measured_row_size(self, row):
        """Apply the same row copy and byte budgets for each emitted source record.

        A validated BufferRowRef's backing is already held by its 09 output
        owner; only its row shell is new, so no private copy is admitted.
        """
        from demiflow.execution.contracts.dataflow import BufferRowRef
        if type(row) is BufferRowRef:
            # The complete backing must already be held: either this reader's
            # own native source window or a block sealed from this work's 09
            # output allocation. Any other native row has no proven owner.
            output, self._output_block = getattr(self, '_output_block', None), None
            if row.block is not self._native_source_block and (output is None or output() is not row.block):
                raise DataflowError('INVALID_CONTRACT', 'Native source row backing is not held by its original owner')
            if self._measure_row_copies:
                from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
                shell = sys.getsizeof(row) + (metadata_bytes(row.field_map) if row.field_map is not None else 0)
                shared = getattr(self, '_shared_frame_call', None)
                if shared is not None:
                    shared(admit_workspace, shell, self._services.bounds)
                else:
                    admit_workspace(shell, self._services.bounds,
                                    resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)))
            return _encoded_size(row, max_bytes=self._services.bounds.max_row_bytes)
        if self._measure_row_copies:
            from demiflow.execution.contracts.record_codec import admit_row_copies
            bounds = self._services.bounds
            shared = getattr(self, '_shared_frame_call', None)
            if shared is not None:
                shared(admit_row_copies, row, bounds)
            else:
                admit_row_copies(row, bounds, resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)))
        return _encoded_size(row, max_bytes=self._services.bounds.max_row_bytes)

    def acknowledge_output(self) -> None:
        """Release pending rows after the original execution owner takes them.

        The caller has either captured the legacy downstream boundary or
        retained all routed rows in this source unit's independent output
        owner. This local ownership handoff is not a durable checkpoint ACK.
        Restored rows still awaiting replay remain part of the source cursor.
        """
        self._check_open()
        self._pending_record = None
        if self._native_pending is not None:
            self._native_pending = None
            self._native_released()
        self._pending = tuple(ref for ref in self._pending
            if ref.media_type != "application/vnd.demiflow.source-pending.v3" or ref in self._replay_pending)
        self._native_sync()

    def snapshot(self) -> SourceCursor:
        _close_sync_capture(self)
        capture = capture_source_state(self, bounds=self._services.bounds)
        self._sync_capture = capture
        try:
            cursor, _, _ = persist_source_state(capture, store=self._services.store, bounds=self._services.bounds)
            if capture.pending_records:
                # Only this synchronous wrapper owns the advance boundary.
                self._pending = cursor.pending_refs
                self._pending_record = None
                if self._native_pending is not None:
                    self._native_pending = None
                    self._native_released()
            return cursor
        finally:
            _close_sync_capture(self)

    @property
    def cleanup_complete(self) -> bool:
        """True only after close() finished every physical source cleanup."""
        return self._closed

    def close(self) -> None:
        """Stop reading at once; finish cleanup or stay retryable.

        Reads are refused from the first call. A teardown failure keeps the
        failed handles and this reader's local holdings reachable and raises;
        a later close() retries only what is still open.
        """
        if self._closed:
            return
        self._stopped = True
        _close_sync_capture(self)
        if not self._chunk_setup_pending:
            self._teardown()
        self._pending_record = None
        self._native_pending = None
        self._native_batch_hold = 0
        self._native_parent = self._native_parent_hold = None
        self._hydration_bytes = 0
        if self._native_holds:
            # Cleanup finished: every original parent reference is released.
            self._native_holds.clear()
            self._native_represented.clear()
        self._native_sync()
        self._replay_pending.clear()
        self._pending = ()
        self._schema_ref = None
        self._material_refs = ()
        self._chunk_schema = None
        self._schemas.clear_cache()
        self._closed = True

    # -- hooks -------------------------------------------------------------
    def _setup(self, split: SourceSplit) -> None:
        raise NotImplementedError

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        raise NotImplementedError

    def _at_known_end(self) -> bool:
        # File/materialized/task iterators may authenticate/flush on exhaustion;
        # a claimed row count must never skip that actual final read.
        return False

    def _teardown(self) -> None:
        _close_source_handles(self, ('_rows',))

    def _check_open(self) -> None:
        if self._stopped:
            raise DataflowError("CANCELLED", "reader is closed")
        if not self._opened:
            raise DataflowError("INVALID_CONTRACT", "reader is not open")


class ItemsReader(_BaseReader):
    """Materialized list or Arrow/numpy/pandas block read by reference and index."""

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        restoring = getattr(self, '_restoring', False)
        self._start = source_control_integer(split.locator.get("start", 0), 'Items split start')
        self._index = source_control_integer(self._offset.get("index", self._start), 'Items cursor index',
                                             history=restoring)
        self._typed_rows = False
        self._material_rows = False
        self._literal_rows = None
        from demiflow.execution.sources.literal_source import LiteralSourceReference, LiteralRows
        self._literal_items = isinstance(plan, (ItemsSource, LiteralSourceReference))
        if isinstance(plan, LiteralSourceReference) or self._snapshot.manifest_ref is not None and isinstance(plan, (ItemsSource, MaterializedSource)):
            facts = self._snapshot.immutable_identity
            count = facts.get('count') if facts['kind'] == 'ItemsSource' else facts.get('row_count')
            digest = facts.get('items_digest') if facts['kind'] == 'ItemsSource' else facts.get('handle_digest')
            kind = 'items' if facts['kind'] == 'ItemsSource' else 'materialized'
            reference = (plan if isinstance(plan, LiteralSourceReference) else
                         LiteralSourceReference(count, digest, kind=kind))
            if (reference.schema != 'demiflow.literal-source.v1'
                    or reference.count != count or reference.kind != kind
                    or reference.items_digest != digest):
                raise DataflowError('SOURCE_CHANGED', 'literal source program differs from its snapshot')
            source_control_integer(reference.count, 'Literal source count')
            self._end = source_control_integer(split.locator.get('end', reference.count), 'Items split end')
            if not self._start <= self._end <= reference.count:
                raise DataflowError('INVALID_CONTRACT', 'items split outside its sealed count')
            if not self._start <= self._index <= self._end:
                raise DataflowError('INCOMPATIBLE_HISTORY' if restoring else 'INVALID_CONTRACT',
                                    'items cursor outside split range')
            self._literal_rows = LiteralRows(self._snapshot, reference, services=self._services,
                start=self._index, end=self._end, frame_call=self._literal_frame_call,
                retention=self._residual_change)
            self._rows = self._literal_rows
            return
        if isinstance(plan, ItemsSource):
            count = len(plan.items)
            rows = iter(plan.items)
        elif isinstance(plan, MaterializedSource):
            # A materialized handle may contain many disk blocks: never turn its
            # entire row iterator into a tuple merely to seek to this split.
            count = plan.handle.row_count
            from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle, MaterializedSourceReference
            self._material_rows = type(plan.handle) in (StoredMaterializedHandle, MaterializedSourceReference)
            self._typed_rows = hasattr(plan.handle, 'typed_rows')
            rows = (plan.handle.material_rows() if self._material_rows else
                    plan.handle.typed_rows() if self._typed_rows else plan.handle.rows())
        else:
            raise DataflowError("INVALID_CONTRACT", "ItemsReader requires items/materialized source")
        source_control_integer(count, 'Items source count')
        facts = self._snapshot.immutable_identity
        if count != facts.get('count', facts.get('row_count')):
            raise DataflowError('SOURCE_CHANGED', 'Items source count differs from its sealed snapshot')
        self._end = source_control_integer(split.locator.get("end", count), 'Items split end')
        if not self._start <= self._end <= count:
            raise DataflowError("INVALID_CONTRACT", "items split outside its sealed count")
        if not self._start <= self._index <= self._end:
            raise DataflowError('INCOMPATIBLE_HISTORY' if restoring else 'INVALID_CONTRACT',
                                "items cursor outside split range")
        self._rows = rows
        self._iterator = itertools.islice(rows, self._index, self._end)

    def suspend_storage(self):
        # Only this owner's known immutable artifact iterator is restartable.
        # Keep the in-flight Record/cursor; closing is not acknowledgement.
        if self._literal_rows is not None and not getattr(self, '_storage_suspended', False):
            self._literal_rows.close()
            self._storage_suspended = True

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        if getattr(self, '_storage_suspended', False):
            self._setup(self._split)
            self._storage_suspended = False
        if self._index >= self._end:
            return None
        # Prove the next index before reading, publishing a schema or moving.
        following = source_control_integer(self._index, 'Source index', advance=1)
        try:
            row = (self._literal_rows.next_row() if self._literal_rows is not None
                   else next(self._iterator))
            if self._literal_rows is not None:
                self._decoded_row_bytes = self._literal_rows.last_encoded_bytes
                self._schema_ref = self._literal_rows.last_schema_ref
        except StopIteration as exc:
            raise DataflowError("SOURCE_CHANGED", "materialized input ended before its sealed row count") from exc
        if self._material_rows:
            row, schema, self._material_refs = row
            self._schema_ref = self._schemas.put(schema)
        elif self._typed_rows:
            row, schema = row
            self._schema_ref = self._schemas.put(schema)
        position = {"index": self._index}
        self._index = following
        self._offset = {"index": following}
        return row, position

    @property
    def pending_inline_bytes(self):
        record = self._pending_record
        if self._literal_rows is None or record is None or record.inline is None:
            return 0
        from demiflow.execution.contracts.record_codec import record_body_facts
        return record_body_facts(record, self._services.bounds, need='native').native_bytes

    @property
    def pending_record_bytes(self):
        record = self._pending_record
        if self._literal_rows is None or record is None:
            return 0
        from demiflow.execution.contracts.record_codec import _body_facts_bytes
        # Lazy fact fields may grow after source publication. Recount only that
        # fixed three-integer cache; an old cached total would omit this growth.
        return self._pending_hold_bytes + _body_facts_bytes(record)

    @property
    def retained_bytes(self):
        return ((self._literal_rows.retained_bytes + self.pending_record_bytes)
                if self._literal_rows is not None else 0)

    @property
    def buffered_bytes(self):
        return self._literal_rows.buffered_bytes if self._literal_rows is not None else 0

    def _literal_frame_call(self, function, *args, source_growth=False, **kwargs):
        shared = getattr(self, '_shared_frame_call', None)
        if shared is not None:
            return shared(function, *args,
                _frame_source_reader_growth=self if source_growth else None, **kwargs)
        retained = self.retained_bytes - (self.buffered_bytes if source_growth else 0)
        if any(value is self._pending_record for value in args):
            retained -= self.pending_inline_bytes
        return function(*args,
            resident_bytes=stage_resident_bytes(getattr(self._services, 'assignment', None)),
            retained=retained, **kwargs)

    def _teardown(self) -> None:
        _close_source_handles(self, ('_rows', '_literal_rows'))
        self._iterator = None

    def _at_known_end(self) -> bool:
        return self._literal_items and self._index == self._end


class RangeReader(_BaseReader):
    """Range shard determined by split start/end; no full expansion."""

    def measured_row_size(self, row):
        shared = getattr(self, '_shared_frame_call', None)
        if self._measure_row_copies and shared is not None:
            from demiflow.execution.contracts.record_codec import admit_row_copies, admit_workspace
            bounds = self._services.bounds
            # The fixed integer row must fit its own source grant. The shared
            # check also retains every other live Worker owner; those owners
            # must not be charged against this small source-local window.
            # Range has no native parent or decoder buffer to alias/deduct.
            native = admit_row_copies(row, bounds, resident_bytes=bounds.max_resident_bytes)
            shared(admit_workspace, 2 * native, getattr(self._services, 'sealed_bounds', bounds))
            return _encoded_size(row, max_bytes=bounds.max_row_bytes)
        return super().measured_row_size(row)

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, RangeSource):
            raise DataflowError("INVALID_CONTRACT", "RangeReader requires a range source")
        restoring = getattr(self, '_restoring', False)
        count = source_control_integer(plan.count, 'Range count')
        if count != self._snapshot.immutable_identity.get('count'):
            raise DataflowError('SOURCE_CHANGED', 'Range count differs from its sealed snapshot')
        self._start = source_control_integer(split.locator.get("start", 0), 'Range split start')
        self._end = source_control_integer(split.locator.get("end", count), 'Range split end')
        if not self._start <= self._end <= count:
            raise DataflowError("INVALID_CONTRACT", "range split outside its sealed count")
        value = source_control_integer(self._offset.get("next", self._start), 'Range cursor next',
                                       history=restoring)
        if value < self._start or value > self._end:
            raise DataflowError('INCOMPATIBLE_HISTORY' if restoring else 'INVALID_CONTRACT',
                                "range cursor outside split range")
        self._value = value

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        if self._value >= self._end:
            return None
        # The increment is proven before the row or its position exists.
        following = source_control_integer(self._value, 'Range next', advance=1)
        position = {"next": self._value}
        row = {"id": self._value}
        self._value = following
        self._offset = {"next": following}
        return row, position

    def _at_known_end(self) -> bool:
        return self._value == self._end


# TextIOWrapper reads and decodes 8 KiB per refill (its default _CHUNK_SIZE).
_TEXT_CHUNK = 8192


def _csv_field_width(pa, types):
    """Largest decoded bytes per CSV field over ``types`` (inference: <= 8)."""
    width = 8
    for kind in types:
        if pa.types.is_dictionary(kind):
            kind = kind.index_type
        if pa.types.is_large_string(kind) or pa.types.is_large_binary(kind):
            size = 8
        elif pa.types.is_string(kind) or pa.types.is_binary(kind):
            size = 4
        else:
            try:
                size = max(1, (kind.bit_width + 7) // 8)
            except ValueError:
                size = 32
        width = max(width, size)
    return width


_EOF = object()


class FileReader(_BaseReader):
    """Fixed file manifest with a per-format bounded decoder and one open FD."""

    # Bytes the suspended format generator still retains (stream workspace,
    # decoded Arrow batch, row-group pages, partial text line). It is reset only
    # when that generator or stream actually exits.
    _decode_hold = 0
    _counts_pending = True

    def _pending_shell_bytes(self, record):
        from demiflow.execution.contracts.dataflow import BufferRowRef
        from demiflow.execution.contracts.record_codec import retained_record_bytes, _record_native_bytes
        if type(record.inline) is BufferRowRef:
            # Native image/binary backing belongs to its 09 output owner and is
            # already in that holding set; this reader keeps only the shell.
            bounds = self._services.bounds
            return retained_record_bytes(record, bounds) - _record_native_bytes(record, bounds)
        return super()._pending_shell_bytes(record)

    @property
    def pending_inline_bytes(self):
        from demiflow.execution.contracts.dataflow import BufferRowRef
        record = self._pending_record
        if record is None or record.inline is None or type(record.inline) is BufferRowRef:
            return 0
        from demiflow.execution.contracts.record_codec import record_body_facts
        return record_body_facts(record, self._services.bounds, need='native').native_bytes

    @property
    def pending_record_bytes(self):
        record = self._pending_record
        if record is None:
            return 0
        from demiflow.execution.contracts.record_codec import _body_facts_bytes
        return self._pending_hold_bytes + _body_facts_bytes(record)

    @property
    def buffered_bytes(self):
        return self._decode_hold + self._native_source_hold

    @property
    def retained_bytes(self):
        return self.buffered_bytes + self.pending_record_bytes

    def _hold_decode(self, size):
        old = self._decode_hold
        def mutate():
            self._decode_hold = size
        def undo():
            self._decode_hold = old
        self._residual_change(mutate, undo)

    def _format_io(self):
        from demiflow.execution.contracts.record_codec import resident_limit
        from .file_formats import read_chunk
        bounds = self._services.bounds
        resident = resident_limit(bounds, stage_resident_bytes(getattr(self._services, 'assignment', None)))
        return dict(admit=self._admit_decode, hold=self._hold_decode,
                    check_stop=self._services.check_stop), read_chunk(bounds, resident)

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, FileSource):
            raise DataflowError("INVALID_CONTRACT", "FileReader requires a file source")
        from .snapshots import _read_source_manifest, _options_digest
        facts = self._snapshot.immutable_identity
        if (facts.get('format') != plan.format or facts.get('options_digest') != _options_digest(plan.options)
                or self._snapshot.manifest_ref is None
                or facts.get('manifest_digest') != self._snapshot.manifest_ref.digest):
            raise DataflowError('SOURCE_CHANGED', 'File declaration differs from its sealed snapshot')
        manifest = _read_source_manifest(self._snapshot, store=self._services.store, bounds=self._services.bounds)
        files = manifest.get('files')
        if (type(files) is not list or len(files) != facts.get('file_count')
                or len(files) != len(plan.paths)
                or any(type(entry) is not dict or entry.get('path') != str(Path(path))
                       for entry, path in zip(files, plan.paths))):
            raise DataflowError('SOURCE_CHANGED', 'Sealed file path differs from its declaration or manifest membership')
        self._plan = plan
        self._display_paths = tuple(str(Path(path)) for path in plan.paths)
        self._paths = tuple(entry.get('read_path', entry['path']) for entry in files)
        if any(not Path(path).is_absolute() for path in self._paths):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Relative historical file source lacks a sealed read location')
        self._format = plan.format
        self._options = dict(plan.options)
        self._is_csv = self._format == 'csv'
        restoring = getattr(self, '_restoring', False)
        start = source_control_integer(split.locator.get('file_index', 0), 'File split ordinal')
        offset = source_control_integer(self._offset.get('file_index', start), 'File cursor ordinal',
                                        history=restoring)
        ordinal = source_control_integer(self._offset.get('record_index', 0), 'File record ordinal',
                                         history=restoring)
        count = source_control_integer(len(files), 'File manifest count')
        self._entries = tuple(files)
        empty = split.locator.get('empty', False)
        if type(empty) is not bool or (empty and (count or start or offset or ordinal)):
            raise DataflowError('INVALID_CONTRACT', 'Empty file split differs from its sealed range')
        self._file_start, self._file_index, self._record_index = start, offset, ordinal
        self._file_stop = min(count, start + 1)
        self._binary_fact = ((files[start].get('size'), files[start].get('sha256'))
                             if self._format == 'binary_files' and start < count else None)
        if not empty and not start < count:
            raise DataflowError('INVALID_CONTRACT', 'File split outside its sealed manifest')
        if (not start <= offset <= self._file_stop or offset == self._file_stop and ordinal
                or self._eoi and offset != self._file_stop):
            raise DataflowError('INCOMPATIBLE_HISTORY' if restoring else 'INVALID_CONTRACT',
                                'File cursor outside assigned split')
        self._iter: Iterator[Any] | None = None
        self._stream: Any = None
        self._csv_read_path = None
        empty = split.locator.get("empty", False)
        if self._is_csv:
            from demiflow.execution.sources.snapshots import open_csv_split
            self._csv_read_path, self._stream = open_csv_split(
                self._snapshot, plan, index=self._file_start, empty=empty, services=self._services)
        if self._file_index < self._file_stop and not empty and not (self._is_csv and self._eoi):
            self._open_file(skip=self._record_index)
        elif self._is_csv:
            self._close_stream()

    def _open_file(self, *, skip: int) -> None:
        """Reopen the current file and re-read exactly ``skip`` original rows.

        Skipped rows still pass every decoder/size check, so a resume cannot
        bypass a bad row. ``skip`` is the saved record_index of this file.
        """
        if type(skip) is not int or skip != self._record_index:
            raise DataflowError('INVALID_CONTRACT', 'File reopen skip differs from its record cursor')
        source_control_integer(skip, 'File reopen skip', history=getattr(self, '_restoring', False))
        # Close any previous decoder first. A CSV split keeps its one verified
        # stream from _setup; every other format opens its own descriptor.
        _close_source_handles(self, ('_iter', '_input'))
        path = self._paths[self._file_index]
        if self._format != 'csv':
            # Prove content now, before open() returns or any row is decoded;
            # the decoder then reads only this descriptor (binary_files fills
            # its output buffer from it and re-checks the same FD). CSV proves
            # its split stream in open_csv_split.
            self._input = self._verified_input(path)
        self._iter = self._file_rows(path)
        try:
            for done in range(skip):
                self._services.check_stop()
                source_control_integer(done, 'File skipped rows', advance=1)
                if next(self._iter, _EOF) is _EOF:
                    raise StopIteration
        except StopIteration as exc:
            error = DataflowError("SOURCE_CHANGED", "source file ended before its saved cursor")
            try:
                self._close_stream()
            except BaseException as cleanup:
                error.add_note('File seek cleanup failed: ' + type(cleanup).__name__)
            raise error from exc
        except BaseException as error:
            try:
                self._close_stream()
            except BaseException as cleanup:
                error.add_note('File seek cleanup failed: ' + type(cleanup).__name__)
            raise
        self._record_index = skip

    def _file_rows(self, path: str) -> Iterator[Any]:
        fmt = self._format
        options = self._options
        display_path = self._display_paths[self._file_index]
        from . import file_formats
        io_hooks, chunk = self._format_io()
        maximum = self._services.bounds.max_row_bytes
        if fmt in ("json", "jsonl"):
            stream, raw = self._binary_input(path)
            with raw, stream:
                prefix = stream.read(1)
                while prefix and prefix.isspace():
                    self._services.check_stop()
                    prefix = stream.read(1)
                stream.seek(0)
                if prefix == b"[":
                    # Each selected item stays raw and bounded until the original
                    # raw_workspace admission; ijson validates only the skeleton.
                    rows = file_formats.json_items(stream, options.get("item_prefix") or "item",
                                                   max_bytes=maximum, chunk=chunk, **io_hooks)
                else:
                    rows = file_formats.json_lines(stream, max_bytes=maximum, **io_hooks)
                try:
                    for row in rows:
                        if not isinstance(row, dict):
                            raise DataflowError("INVALID_CONTRACT", "JSON Dataset requires object rows")
                        if options.get("include_paths"):
                            # A new mapping shell coexists with the parsed row.
                            self._admit_decode(self._decode_hold + sys.getsizeof(row) + 256)
                            row = {**row, "path": display_path}
                        box = [row]
                        del row
                        yield box.pop()
                finally:
                    rows.close()
            return
        if fmt == "records":
            rows = file_formats.located_records(
                path, format=options.get("format", "jsonl"), item_prefix=options.get("item_prefix"),
                max_records=options.get("max_records"), missing=options.get("missing", "error"),
                max_bytes=maximum, chunk=chunk, open_input=self._binary_input, **io_hooks)
            try:
                yield from rows
            finally:
                rows.close()
            return
        if fmt == "text":
            encoding = str(options.get("encoding", "utf-8"))
            drop_empty = bool(options.get("drop_empty_lines", True))
            stream, raw = self._binary_input(path)
            with raw, stream:
                # {"text": line} encodes at least one byte per code point.
                lines = file_formats.text_lines(stream, encoding=encoding, max_chars=maximum,
                                                chunk=chunk, **io_hooks)
                try:
                    for text in lines:
                        box = [{"text": text}] if text or not drop_empty else []
                        del text
                        if box:
                            yield box.pop()
                finally:
                    lines.close()
            return
        if fmt == "binary_files":
            from .binary_rows import read_binary_row
            box = [read_binary_row(self, path, display_path=display_path, chunk=chunk)]
            self._note_output_block(box[0])
            yield box.pop()
            return
        if fmt == "csv":
            if any(options.get(key) is not None for key in
                   ('read_options', 'parse_options', 'convert_options')):
                yield from self._native_csv_rows(path)
                return
            from demiflow.execution.contracts.record_codec import resident_limit
            from demiflow.execution.sources.csv_source import string_csv_rows
            bounds = self._services.bounds
            resident = resident_limit(bounds, stage_resident_bytes(getattr(self._services, 'assignment', None)))
            workspace = min(bounds.max_batch_bytes,
                            resident - bounds.max_row_bytes - self._stream.raw.workspace_bytes)
            self._stream.raw.check_version()
            # Verified split stream plus our TextIOWrapper's decoded chunk
            # (8 KiB of bytes decode to at most 8 Ki code points).
            stream_bytes = (self._stream.raw.workspace_bytes + _TEXT_CHUNK
                            + 4 * _TEXT_CHUNK + sys.getsizeof(''))
            payload = self._stream
            if self._csv_read_path.endswith(".gz"):
                payload = gzip.GzipFile(fileobj=payload, mode="rb")
            # The verified split stream's buffers stay held between rows; each
            # logical record's parser workspace is admitted before every read.
            self._admit_decode(stream_bytes)
            self._hold_decode(stream_bytes)
            try:
                with io.TextIOWrapper(payload, newline="", encoding="utf-8") as stream:
                    for row in string_csv_rows(stream, record_bytes=bounds.max_row_bytes,
                                               workspace_bytes=workspace, check_stop=self._services.check_stop,
                                               admit=lambda peak: self._admit_decode(stream_bytes + peak),
                                               hold=lambda header: self._hold_decode(stream_bytes + header)):
                        if options.get('include_paths'):
                            row['path'] = self._display_paths[self._file_index]
                        box = [row]
                        del row
                        yield box.pop()
            finally:
                self._hold_decode(0)
            return
        if fmt == "parquet":
            from .arrow_payload import native_source_rows
            rows = file_formats.parquet_rows(
                path, columns=options.get("columns"), bounds=self._services.bounds, chunk=chunk,
                open_input=self._take_input,
                on_schema=lambda schema: setattr(self, '_schema_ref', self._schemas.put(schema)),
                native_rows=lambda batch: native_source_rows(batch, reader=self),
                **io_hooks)
            try:
                yield from rows
            finally:
                rows.close()
            return
        if fmt == "images":
            yield from self._image_rows(path)
            return
        raise DataflowError("UNSUPPORTED_CAPABILITY", f"unsupported file format: {fmt}")

    def _native_csv_rows(self, path: str) -> Iterator[Any]:
        """Preserve Arrow CSV semantics with one streamed batch and one row.

        The native reader's block size controls type inference, so an explicit
        value is never silently reduced. Admit room for its input blocks before
        opening; check retained Arrow buffers before Python conversion. Arrow's
        parser/decompressor internals are not a hard process-RSS allocator.
        """
        import pyarrow as pa
        import pyarrow.csv as pacsv
        from demiflow.execution.contracts.record_codec import resident_limit
        from demiflow.execution.sources.csv_source import arrow_csv_input

        options, bounds = self._options, self._services.bounds
        read_options = options.get('read_options')
        if read_options is None:
            read_options = pacsv.ReadOptions()
        if type(read_options) is not pacsv.ReadOptions:
            raise DataflowError('INVALID_CONTRACT', 'CSV read_options must be Arrow ReadOptions')
        block_bytes = read_options.block_size
        # The source profile owns max_batch_bytes + max_row_bytes. Keep the
        # input block and lookahead together with the converted batch within
        # the first window; the yielded Python row uses the second window.
        resident = resident_limit(bounds, stage_resident_bytes(getattr(self._services, 'assignment', None)))
        batch_window = min(bounds.max_batch_bytes,
                           resident - bounds.max_row_bytes - self._stream.raw.workspace_bytes)
        if 2 * block_bytes >= batch_window:
            raise DataflowError('BUDGET_EXCEEDED',
                                'CSV input blocks leave no decoded batch budget')
        self._stream.raw.check_version()
        from demiflow.execution.outputs.row_memory import arrow_row_bound
        # The verified split stream and Arrow's input block plus lookahead are
        # held for the whole scan; admit them before open_csv reads the first
        # block (which it does to infer the schema).
        input_hold = self._stream.raw.workspace_bytes + 2 * block_bytes
        self._admit_decode(input_hold)
        self._hold_decode(input_hold)
        try:
            yield from self._native_csv_batches(pa, pacsv, read_options, block_bytes, batch_window,
                                                input_hold, arrow_row_bound)
        finally:
            self._hold_decode(0)

    def _native_csv_batches(self, pa, pacsv, read_options, block_bytes, batch_window,
                            input_hold, arrow_row_bound):
        from demiflow.execution.sources.csv_source import arrow_csv_input
        options, bounds = self._options, self._services.bounds
        # Each input byte ends at most one field. A decoded batch built from
        # the current block plus its carried partial row therefore holds at
        # most 2*block fields of the widest fixed/offset column type, its
        # variable-length bytes and validity bits. Arrow decodes the first
        # block inside open_csv for inference (types <= 8 bytes unless the
        # explicit column_types are wider), so admit that before opening.
        convert = options.get('convert_options')
        width = _csv_field_width(pa, (convert.column_types.values()
                                      if convert is not None and convert.column_types else ()))
        self._admit_decode(input_hold + 2 * block_bytes * (width + 2))
        with (arrow_csv_input(self._stream, self._csv_read_path) as input_stream,
              pacsv.open_csv(input_stream, read_options=read_options,
                             parse_options=options.get('parse_options'),
                             convert_options=convert) as reader):
            schema = reader.schema
            # Later batches also add the per-column buffer alignment padding.
            decode_bound = (2 * block_bytes * (max(width, _csv_field_width(pa, schema.types)) + 2)
                            + 3 * 64 * max(1, len(schema)))
            if options.get('include_paths'):
                index = schema.get_field_index('path')
                field = pa.field('path', pa.string())
                schema = schema.set(index, field) if index >= 0 else schema.append(field)
            self._schema_ref = self._schemas.put(schema)
            ordinal = 0
            while True:
                self._services.check_stop()
                self._admit_decode(input_hold + decode_bound)
                try:
                    batch = reader.read_next_batch()
                except StopIteration:
                    return
                try:
                    # Total buffer size includes dictionary values and parent
                    # buffers retained by slices; logical nbytes is insufficient.
                    if batch.get_total_buffer_size() + 2 * block_bytes > batch_window:
                        raise DataflowError('BUDGET_EXCEEDED',
                                            'CSV decoded buffers and input blocks exceed batch budget')
                    held = input_hold + batch.get_total_buffer_size()
                    self._hold_decode(held)
                    following = source_control_integer(ordinal, 'CSV record_index', advance=batch.num_rows)
                    from demiflow.execution.sources.arrow_payload import native_source_rows
                    extra = (('path', self._display_paths[self._file_index]),) if options.get('include_paths') else ()
                    native = native_source_rows(batch, reader=self, extra_fields=extra)
                    if native is not None:
                        yield from native
                        ordinal = following
                        continue
                    if self._snapshot.immutable_identity.get('record_carrier_v1') == 'mapped_arrow':
                        from demiflow.execution.sources.arrow_payload import publish_source_rows
                        yield from publish_source_rows(batch, reader=self, retained_bytes=2 * block_bytes,
                            position_at=lambda i: {'file_index':self._file_index, 'record_index':ordinal + i})
                        ordinal = following
                        continue
                    for index in range(batch.num_rows):
                        self._services.check_stop()
                        part = batch.slice(index, 1)
                        try:
                            if part.nbytes > bounds.max_row_bytes:
                                raise DataflowError('BUDGET_EXCEEDED', 'CSV row exceeds max_row_bytes')
                            # The Python row coexists with the held batch; bound
                            # it from offsets/types before to_pylist allocates.
                            self._admit_decode(held + arrow_row_bound(part, 0) + 256)
                            row = part.to_pylist()[0]
                        finally:
                            del part
                        if options.get('include_paths'):
                            row['path'] = self._display_paths[self._file_index]
                        box = [row]
                        del row
                        yield box.pop()
                    ordinal = following
                finally:
                    # Do not retain a previous batch while asking Arrow to
                    # allocate and decode the next one.
                    del batch
                    self._hold_decode(input_hold)

    def _verified_input(self, path):
        """This split file, content-proven on the descriptor decoders read."""
        from .snapshots import open_verified_file
        io_hooks, chunk = self._format_io()
        return open_verified_file(path, self._entries[self._file_index], chunk=chunk,
                                  admit=io_hooks['admit'], check_stop=io_hooks['check_stop'])

    def _take_input(self, path):
        raw, self._input = getattr(self, '_input', None), None
        return raw if raw is not None else self._verified_input(path)

    def _binary_input(self, path):
        """Buffered (optionally gzip) view over the verified descriptor."""
        raw = self._take_input(path)
        try:
            if path.endswith('.gz'):
                return gzip.GzipFile(fileobj=raw, mode='rb'), raw
            return io.BufferedReader(raw), raw
        except BaseException:
            raw.close()
            raise

    def _image_rows(self, path: str) -> Iterator[Any]:
        from .image_rows import read_image_row
        # Pillow decodes from the very descriptor whose content was proven.
        with self._take_input(path) as stream:
            box = [read_image_row(self, stream, display_path=self._display_paths[self._file_index])]
        self._note_output_block(box[0])
        yield box.pop()

    def _note_output_block(self, row):
        """Remember, without owning, a block sealed from this work's 09 output.

        Only a weak reference is kept: the reader must not become another
        holder of the output allocation, whose publication requires that the
        work keeps no alias besides the row itself.
        """
        import weakref
        from demiflow.execution.contracts.dataflow import BufferRowRef
        self._output_block = weakref.ref(row.block) if type(row) is BufferRowRef else None

    def _close_stream(self) -> None:
        _close_source_handles(self, ('_iter', '_input', '_stream'))

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        while self._file_index < self._file_stop:
            # Both counters are proven advanceable before any decoder read.
            following = source_control_integer(self._record_index, 'File record_index', advance=1)
            if self._iter is None:
                self._open_file(skip=0)
            row = next(self._iter, _EOF)
            if row is _native_hold_pending():
                return row  # refused native hold: nothing advanced, retried
            if row is None:
                raise DataflowError('INVALID_CONTRACT', 'File source produced a None row')
            if row is not _EOF:
                position = {"file_index": self._file_index, "record_index": self._record_index}
                self._record_index = following
                self._offset = {"file_index": self._file_index, "record_index": following}
                return row, position
            next_file = source_control_integer(self._file_index, 'File file_index', advance=1)
            if next_file > self._file_stop:
                raise DataflowError('INVALID_CONTRACT', 'File cursor would leave its assigned split')
            self._close_stream()
            self._file_index = next_file
            self._record_index = 0
            self._offset = {"file_index": next_file, "record_index": 0}
        return None

    def _teardown(self) -> None:
        self._close_stream()


def _fixed_lance_batch_rows(query, schema, bounds, ordinary):
    """Group fixed-width scan rows without assuming an average variable row.

    Only the projected physical schema can tighten the original worst-row
    estimate. Keep a small parent window, the original native/query row caps,
    and the actual parent-buffer check before any row is exposed.
    """
    import pyarrow as pa

    if any(schema.get_field_index(name) < 0 for name in query.columns):
        return ordinary  # Let the original scanner report invalid columns.
    fields = (schema.field(name) for name in query.columns) if query.columns else schema
    width = 0
    for field in fields:
        kind = field.type
        if not (pa.types.is_integer(kind) or pa.types.is_boolean(kind)
                or pa.types.is_floating(kind) or pa.types.is_decimal(kind)
                or pa.types.is_temporal(kind) or pa.types.is_fixed_size_binary(kind)):
            return ordinary
        # Round validity and bit-packed values upward for each individual row.
        width += max(1, (kind.bit_width + 7) // 8) + 1
    if not width or width > bounds.max_row_bytes:
        return ordinary
    return max(ordinary, min(256, min(8192, bounds.max_batch_bytes) // width))


class LanceReader(_BaseReader):
    batch_carrier = 'original_scan_batches'

    """Fixed-version fragment/row offset; projection/filter/search keep original semantics."""

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, LanceSource):
            raise DataflowError("INVALID_CONTRACT", "LanceReader requires a Lance source")
        self._plan = plan
        self._version = self._snapshot.immutable_identity["version"]
        if (type(self._offset.get('version', self._version)) is not int
                or self._offset.get('version', self._version) != self._version):
            raise DataflowError("INCOMPATIBLE_HISTORY", "Lance cursor differs from the pinned source version")
        locator = thaw_record_value(split.locator)
        fragments = locator.get("fragment_ids", ())
        if (type(fragments) not in (list, tuple) or len(set(fragments)) != len(fragments)
                or any(type(f) is not int or f < 0 for f in fragments)
                or type(locator.get('global_query', False)) is not bool
                or 'version' in locator and locator['version'] != self._version):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Lance split differs from its fixed version/fragments')
        source_control_integer(locator.get('partition_index', 0), 'Lance split partition', history=True)
        self._fragment_ids = tuple(fragments)
        self._global = locator.get("global_query", False) is True
        self._arrow_cursor = None
        restoring = getattr(self, '_restoring', False)
        target_fragment = self._offset.get('fragment_id', 0)
        target_offset = source_control_integer(self._offset.get('row_offset', 0), 'Lance row offset',
                                               history=restoring)
        if (type(target_fragment) is not int or target_fragment < 0
                or not self._global and self._fragment_ids and target_fragment not in self._fragment_ids
                or (self._global or not self._fragment_ids) and target_fragment != 0):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Lance cursor names a fragment outside its sealed split')
        if not self._global and not self._fragment_ids and target_offset:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Empty Lance split has a nonempty cursor')
        self._fragment_id = target_fragment
        self._row_offset = target_offset
        saved = self._offset.get('arrow_batch')
        if saved is not None and self._chunk_services_base is not None:
            # A whole-run shared batch artifact cannot be re-entered by a
            # chunked source whose payloads must stay inside one chunk scope.
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Chunked Lance source cannot resume a whole arrow_batch cursor')
        self._scan_rows = self._iter_rows()
        self._rows = self._scan_rows
        prefix = None
        if saved is not None:
            from demiflow.execution.storage.arrow_payload import ArrowBatchCache
            from demiflow.execution.contracts.record_codec import ArrowPayload
            ref = ArtifactRef(**saved)
            cache = ArrowBatchCache(self._services.store, self._services.bounds, assignment=getattr(self._services, 'assignment', None))
            from demiflow.execution.contracts.record_codec import ARROW_BATCH_MEDIA
            if ref.media_type != ARROW_BATCH_MEDIA:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Lance cursor does not reference a source batch')
            try:
                batch, header = cache.load(ref)
                if (header['source_id'] != self._snapshot.source_id or header['split_id'] != split.split_id
                        or header['version'] != self._version or header['fragment_id'] != target_fragment
                        or not header['start'] <= target_offset <= header['start'] + header['count']):
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Arrow cursor differs from the original source binding')
                source_control_integer(header['count'], 'Lance batch count', history=True)
                source_control_integer(header['start'], 'Lance batch start', advance=header['count'], history=True)
                sizes = header.get('sizes')
                if (type(sizes) not in (list, tuple) or len(sizes) != header['count']
                        or any(type(size) is not int or size < 0 for size in sizes)):
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Arrow cursor batch sizes differ from its count')
                self._schema_ref = self._schemas.put(batch.schema)
                begin = target_offset
                target_offset = header['start'] + header['count']
                prefix = ((target_fragment, offset, ArrowPayload(ref, header['sizes'][offset - header['start']]))
                          for offset in range(begin, target_offset))
                del batch
            finally:
                cache.close()
        if target_fragment or target_offset:
            self._rows = self._resume_rows(self._scan_rows, target_fragment, target_offset)
        if prefix is not None:
            self._rows = self._prepend_rows(prefix, self._rows)

    def _resume_rows(self, rows, fragment, offset):
        order = {value: index for index, value in enumerate(self._fragment_ids)}
        target = (0 if self._global else order[fragment], offset)
        seen = 0
        try:
            for item in rows:
                rank = 0 if self._global else order[item[0]]
                if rank == target[0]:
                    seen = item[1] + 1
                if (rank, item[1]) >= target:
                    if rank > target[0] and seen != offset:
                        raise DataflowError('SOURCE_CHANGED', 'Lance source ended before its saved row cursor')
                    yield item
                    yield from rows
                    return
            if seen != offset:
                raise DataflowError('SOURCE_CHANGED', 'Lance source ended before its saved row cursor')
        finally:
            rows.close()

    @staticmethod
    def _prepend_rows(prefix, rows):
        try:
            yield from prefix
            yield from rows
        finally:
            rows.close()

    def pinned_keys(self, field, *, positions):
        if self._chunk_services_base is not None or getattr(self, '_chunk_wrapped', False):
            # Chunked sources advance only through the per-record chunk boundary.
            raise DataflowError('FENCED', 'Chunked source cannot bypass its record chunk boundary')
        return PinnedKeyScan.open(self, field, positions=positions)

    def supports_native_batches(self):
        """Only an exact pinned table with ordinary Arrow values may skip the row codec."""
        import pyarrow as pa
        from demiflow.lance.storage import open_lance_dataset
        from demiflow.lance.model import LanceScanSpec
        query = self._plan.query
        if self._chunk_services_base is not None or getattr(self, '_chunk_wrapped', False):
            return False  # Chunked sources keep the per-record boundary.
        if (type(query) is not LanceScanSpec or self._global or self._replay_pending
                or self._offset.get('arrow_batch') is not None
                or query.version != self._version or self._version != self._snapshot.immutable_identity['version']):
            return False
        # The ordinary Record path narrows to a sealed read_columns binding;
        # the native slice must keep the very same rows and schema identity.
        binding = self._services.constants.get('constants', {}).get(self._snapshot.source_id, {})
        if binding.get('read_columns') and tuple(binding['read_columns']) != tuple(query.columns or ()):
            return False
        dataset = open_lance_dataset(query.uri, self._version, query.storage_options)
        fields = [dataset.schema.field(name) for name in query.columns] if query.columns else dataset.schema
        if all(pa.types.is_integer(f.type) or pa.types.is_boolean(f.type)
               or pa.types.is_string(f.type) or pa.types.is_binary(f.type) for f in fields):
            self._native_dataset = dataset
            return True
        return False

    def _native_batches(self):
        from dataclasses import replace
        from demiflow.lance.read import _iter_scan
        from demiflow.execution.scheduler.native_limits import limit_value
        from demiflow.execution.contracts.record_codec import _window
        query = self._plan.query
        workspace = _window(self._services.bounds, getattr(self._services, 'assignment', None))
        if workspace <= 0:
            raise DataflowError('BUDGET_EXCEEDED', 'native scan requires an admitted byte window')
        count = min(65536, workspace, self._services.bounds.max_output_rows,
                    limit_value(self._services, 'batch_rows', query.batch_size or 256))
        query = replace(query, version=self._version, batch_size=count, batch_readahead=1, fragment_readahead=1)
        dataset = self._native_dataset
        by_id = {int(f.fragment_id): f for f in dataset.get_fragments()}
        if self._next_sequence and self._fragment_id not in self._fragment_ids:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'native scan cursor names a fragment outside its split')
        first = self._fragment_ids.index(self._fragment_id) if self._next_sequence else 0
        for index, frag_id in enumerate(self._fragment_ids[first:]):
            offset = self._row_offset if index == 0 else 0
            if frag_id not in by_id:
                raise DataflowError('SOURCE_CHANGED', 'pinned source fragment disappeared')
            batches = _iter_scan(query, dataset=dataset, batch_size=count, batch_bytes=workspace,
                                 fragments=[by_id[frag_id]], offset=offset)
            try:
                for batch in batches:
                    if batch.num_rows:
                        # The batch's end offset is proven before it is visible.
                        following = source_control_integer(offset, 'Lance row_offset', advance=batch.num_rows)
                        yield frag_id, offset, batch
                        offset = following
            finally:
                close = getattr(batches, 'close', None)
                if close is not None:
                    close()

    def next_arrow_batch(self, max_rows, max_bytes):
        """Advance to the next unread source row only for the returned contiguous slice."""
        from demiflow.execution.contracts.record_codec import _value_upper, row_upper
        self._check_open()
        if self._chunk_services_base is not None or getattr(self, '_chunk_wrapped', False):
            # Chunked sources advance only through the per-record chunk boundary.
            raise DataflowError('FENCED', 'Chunked source cannot bypass its record chunk boundary')
        if self._eoi:
            return None
        if (type(max_rows) is not int or type(max_bytes) is not int
                or max_rows <= 0 or max_bytes <= 0):
            raise DataflowError('INVALID_CONTRACT', 'native scan needs positive integer row and byte credit')
        # 16 SourceReader: a later read is allowed only after the prior slice
        # actually transferred (acknowledge_native_rows / acknowledge_output).
        self._require_native_transferred()
        window = self._pending_window()
        if not hasattr(self, '_batch_scan'):
            self._batch_scan = self._native_batches()
            self._batch_remainder = None
        bounds = self._services.bounds
        if self._batch_remainder is None:
            # A parent fetched by an earlier attempt whose admission or schema
            # store failed is retried as-is: no row is skipped or exposed.
            item = getattr(self, '_batch_fetched', None)
            if item is None:
                item = self._batch_fetched = next(self._batch_scan, None)
            if item is None:
                self._native_released()
                self._eoi = True
                return None
            parent = item[2]
            backing = parent.get_total_buffer_size()
            if backing > bounds.max_batch_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'decoded scan batch exceeds retained buffer allowance')
            # Same schema the ordinary Record path stores for these rows
            # (09 Q4): established before the cursor moves or pending exists.
            self._schema_ref = self._schemas.put(parent.schema)
            # A new live parent is admitted (physical account or original
            # frame) before any reference to it is exposed or counted held.
            def install():
                self._native_batch_hold = backing
            self._native_parent_hold = self._native_add(parent, 'parent', represented=backing, install=install)
            self._batch_remainder, self._native_parent = item, parent
            self._batch_fetched = None
        fragment, offset, batch = self._batch_remainder
        size = min(max_rows, batch.num_rows, 65536, window)
        piece = batch.slice(0, size)
        while size > 1 and piece.nbytes > max_bytes:
            size = max(1, size // 2)
            piece = batch.slice(0, size)
        if piece.nbytes > max_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'source row exceeds unconfirmed byte allowance')
        # A whole-column upper bound cheaply proves that every row fits.
        # An ambiguous upper bound falls back to the original individual check.
        aggregate = 32 + sum(len(json.dumps(f.name).encode()) + 8 + _value_upper(col)
                             for f, col in zip(piece.schema, piece.columns))
        if aggregate > bounds.max_row_bytes:
            from demiflow.execution.sources.arrow_payload import fallback_row
            for index in range(size):
                if row_upper(piece, index) > bounds.max_row_bytes:
                    _encoded_size(fallback_row(piece, index), max_bytes=bounds.max_row_bytes)
        # Every counter is proven before any reader state moves; a failure
        # leaves the remainder and cursor exactly where they were.
        following_sequence = source_control_integer(self._next_sequence, 'Source next_sequence', advance=size)
        following = source_control_integer(offset, 'Lance row_offset', advance=size)
        start_sequence = self._next_sequence
        self._batch_remainder = ((fragment, following, batch.slice(size))
                                 if size < batch.num_rows else None)
        self._fragment_id, self._row_offset = fragment, following
        self._offset = {'version': self._version, 'fragment_id': fragment, 'row_offset': following}
        self._next_sequence = following_sequence
        self._native_pending = _native_pending(self, fragment, offset, start_sequence, piece)
        self._native_changed()  # slice handed off
        return piece

    def _native_released(self) -> None:
        if (self._native_pending is None and getattr(self, '_batch_remainder', None) is None
                and self._native_parent is not None):
            self._native_batch_hold = 0
            self._native_parent = None
            hold, self._native_parent_hold = self._native_parent_hold, None
            self._native_remove(hold)  # real release of the last parent reference

    def _iter_rows(self) -> Iterator[tuple[int, int, Any]]:
        from dataclasses import replace

        from demiflow.lance.model import LanceScanSpec, LanceVectorSearchSpec
        from demiflow.lance.read import _iter_scan, _iter_vector
        from demiflow.lance.storage import open_lance_dataset

        from demiflow.execution.sources.lance_key_source import LanceKeySource

        if isinstance(self._plan, LanceKeySource):
            yield from key_rows(self)
            return
        exact = replace(self._plan.query, version=self._version)
        binding = self._services.constants.get('constants', {}).get(self._snapshot.source_id, {})
        columns = binding.get('read_columns')
        dataset = None
        if columns:
            if exact.projection:
                dataset = open_lance_dataset(exact.uri, self._version, exact.storage_options)
                fields = set(dataset.schema.names)
                # A computed projection may fail on real data. Lance must still
                # evaluate it even when the anti join never needs its value.
                projection = tuple((name, expr) for name, expr in exact.projection
                                   if name in columns or not (expr.isidentifier() and expr in fields))
                exact = replace(exact, projection=projection)
            else:
                exact = replace(exact, columns=columns)
        if hasattr(exact, 'batch_readahead'):
            # One native prefetch plus the current batch fits the same source
            # grant; do not inherit Lance's larger implicit prefetch window.
            exact = replace(exact, batch_readahead=1, fragment_readahead=1)
        batch_rows = max(1, min(256, self._services.bounds.max_batch_bytes // self._services.bounds.max_row_bytes))
        ordinary_batch_rows = batch_rows
        if type(exact) is LanceScanSpec and not exact.projection:
            if dataset is None:
                dataset = open_lance_dataset(exact.uri, self._version, exact.storage_options)
            batch_rows = _fixed_lance_batch_rows(exact, dataset.schema, self._services.bounds, batch_rows)
        from demiflow.execution.scheduler.native_limits import limit_value
        batch_rows = limit_value(self._services, 'batch_rows', batch_rows)
        if getattr(exact, 'batch_size', None) is not None:
            exact = replace(exact, batch_size=min(exact.batch_size, batch_rows))
        self._arrow_scan_rows = getattr(exact, 'batch_size', None) or batch_rows
        widened = self._arrow_scan_rows > ordinary_batch_rows
        layout_target = min(8192, self._services.bounds.max_batch_bytes) if widened else None
        def rows(batch, fragment_id, start):
            if batch.get_total_buffer_size() > self._services.bounds.max_batch_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Lance decoded backing exceeds max_batch_bytes')
            # Every position this batch can publish is proven before any
            # schema, carrier or row exists.
            source_control_integer(start, 'Lance row_offset', advance=batch.num_rows)
            if columns and exact.projection:
                batch = batch.select(columns)
            self._schema_ref = self._schemas.put(batch.schema)
            from demiflow.execution.sources.arrow_payload import native_source_rows
            native = native_source_rows(batch, reader=self, layout_target_bytes=layout_target)
            if native is not None:
                yield from native
                return
            from demiflow.execution.sources.arrow_payload import publish_batch
            from demiflow.execution.contracts.record_codec import ArrowPayload
            from demiflow.execution.sources.arrow_payload import fallback_row
            if self._snapshot.immutable_identity.get('record_carrier_v1') == 'mapped_arrow':
                from demiflow.execution.sources.arrow_payload import publish_source_rows
                yield from publish_source_rows(batch, reader=self,
                    retained_bytes=min(self._services.bounds.max_batch_bytes,
                                       self._arrow_scan_rows * self._services.bounds.max_row_bytes),
                    position_at=lambda i: {'version':self._version, 'fragment_id':fragment_id, 'row_offset':start + i})
                return
            carrier = (publish_batch(batch, reader=self, fragment_id=fragment_id, start=start)
                       if (self.batch_carrier is not None or (batch.num_rows > 1 and
                           self._snapshot.immutable_identity.get('record_carrier_v1') == 'arrow_batch')) else None)
            if carrier is not None:
                ref, sizes = carrier
                for size in sizes:
                    yield ArrowPayload(ref, size)
                return
            for index in range(batch.num_rows):
                part = batch.slice(index, 1)
                if part.nbytes > self._services.bounds.max_row_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Lance row exceeds max_row_bytes')
                yield fallback_row(batch, index)
        def scan_batches(fragments=None):
            batches = _iter_scan(exact, batch_size=batch_rows, fragments=fragments, dataset=dataset,
                batch_bytes=self._services.bounds.max_batch_bytes if widened else None)
            try:
                if self.batch_carrier == 'mapped_arrow.v1':
                    # A scanner may admit just one worst-case row per fetch. Group
                    # its *actual* small buffers before creating an IPC artifact.
                    from demiflow.execution.contracts.record_codec import _MAX_ROWS as ARROW_MAX_ROWS
                    from demiflow.execution.sources.arrow_payload import compact_scan_batches
                    target = limit_value(self._services, 'batch_rows', self._plan.query.batch_size or ARROW_MAX_ROWS)
                    yield from compact_scan_batches(batches, services=self._services, target_rows=target)
                else:
                    yield from batches
            finally:
                close = getattr(batches, 'close', None)
                if close is not None:
                    close()

        if isinstance(exact, LanceVectorSearchSpec):
            index = 0
            for batch in _iter_vector(exact, batch_size=batch_rows):
                for row in rows(batch, 0, index):
                    if row is _native_hold_pending():
                        yield 0, index, row
                        continue
                    following = source_control_integer(index, 'Lance row_offset', advance=1)
                    yield 0, index, row
                    index = following
            return
        if self._global:
            row_offset = 0
            for batch in scan_batches():
                for row in rows(batch, 0, row_offset):
                    if row is _native_hold_pending():
                        yield 0, row_offset, row
                        continue
                    following = source_control_integer(row_offset, 'Lance row_offset', advance=1)
                    yield 0, row_offset, row
                    row_offset = following
            return
        if dataset is None:
            dataset = open_lance_dataset(exact.uri, self._version, exact.storage_options)
        by_id = {int(fragment.fragment_id): fragment for fragment in dataset.get_fragments()}
        for fragment_id in self._fragment_ids:
            fragment = by_id.get(fragment_id)
            if fragment is None:
                raise DataflowError("SOURCE_CHANGED", f"Lance fragment missing: {fragment_id}")
            row_offset = 0
            for batch in scan_batches([fragment]):
                for row in rows(batch, fragment_id, row_offset):
                    if row is _native_hold_pending():
                        yield fragment_id, row_offset, row
                        continue
                    following = source_control_integer(row_offset, 'Lance row_offset', advance=1)
                    yield fragment_id, row_offset, row
                    row_offset = following

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        # The scan generator proves each batch's offsets before publishing a
        # carrier; the current cursor must also still be advanceable.
        source_control_integer(self._row_offset, 'Lance row_offset', advance=1)
        item = next(self._rows, None)
        if item is None:
            return None
        if item[2] is _native_hold_pending():
            return item[2]
        fragment_id, row_offset, row = item
        following = source_control_integer(row_offset, 'Lance row_offset', advance=1)
        position = {"version": self._version, "fragment_id": fragment_id, "row_offset": row_offset}
        from demiflow.execution.sources.lance_key_source import LanceKeySource
        if isinstance(self._plan, LanceKeySource):
            row = dict(row)
            position["row_id"] = row.pop("_rowid")
            if type(position['row_id']) is not int or not 0 <= position['row_id'] < 2**64:
                raise DataflowError('SOURCE_CHANGED', 'Lance native row_id is not its fixed uint64 value')
        self._fragment_id = fragment_id
        self._row_offset = following
        self._offset = {"version": self._version, "fragment_id": fragment_id,
                        "row_offset": following}
        from demiflow.execution.contracts.record_codec import ArrowPayload
        from demiflow.execution.contracts.record_codec import ARROW_BATCH_MEDIA
        if isinstance(row, ArrowPayload) and row.ref.media_type == ARROW_BATCH_MEDIA:
            from dataclasses import asdict
            self._offset['arrow_batch'] = asdict(row.ref)
        return row, position

    def _teardown(self):
        # The remainder, dataset and cursor stay while a scan handle is still
        # open; they are dropped only after every scan close returned.
        _close_source_handles(self, ('_batch_scan', '_rows', '_scan_rows'))
        self._batch_remainder = self._native_dataset = self._arrow_cursor = None
        self._batch_fetched = None
        self._native_pending, self._native_batch_hold, self._native_parent = None, 0, None


class SqlReader(_BaseReader):
    """Fixed snapshot + stable keyset; otherwise the snapshot declares durable spool."""

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, SqlSource):
            raise DataflowError("INVALID_CONTRACT", "SqlReader requires a SQL source")
        self._plan = plan
        if self._snapshot.replay not in ('attempt_only', 'durable_spool'):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Ordinary SQL cannot resume an unproven seek snapshot')
        if self._snapshot.replay == 'durable_spool' and self._restoring and self._offset.get('spool') is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'SQL recovery requires its already completed spool')
        self._snapshot_id = self._offset.get("snapshot_id")
        self._keyset = self._snapshot.immutable_identity.get("keyset")
        self._last_key = self._offset.get("last_key")
        self._connection = None
        self._cursor = None
        self._capture_cursor = self._capture_connection = None
        self._columns: tuple[str, ...] = ()
        self._spooled: Iterator[Any] | None = None
        self._spool_index = source_control_integer(
            0 if self._offset.get('last_key') is None else self._offset['last_key'], 'SQL source ordinal',
            history=getattr(self, '_restoring', False))
        if self._snapshot.replay == "durable_spool":
            self._open_spool()
        else:
            self._open_cursor()

    def _open_spool(self) -> None:
        from demiflow.execution.storage.streams import _ChunkStream
        from demiflow.execution.contracts.record_codec import _encode_payload, _decode_payload
        store, bounds = self._services.store, self._services.bounds
        spool = self._offset.get("spool")
        media_type = "application/vnd.demiflow.sql-rows.v3+ndjson"
        if spool is None:
            def chunks():
                rows = self._capture()
                written = 0
                try:
                    for row in rows:
                        self._services.check_stop()
                        chunk = _encode_payload(row, max_bytes=bounds.max_row_bytes) + b'\n'
                        # Cumulative encoded bytes are a control count: proven
                        # before the chunk reaches the store.
                        written = source_control_integer(written, 'SQL spool encoded bytes', advance=len(chunk))
                        yield chunk
                        del chunk
                finally:
                    rows.close()
            # put reserves the disk allowance before the generator queries SQL.
            # It charges only published bytes and releases a failed capture.
            ref = store.put(chunks(), max_bytes=bounds.max_spill_bytes, media_type=media_type)
            self._offset = {**self._offset, "spool": {
                "digest": ref.digest, "size_bytes": ref.size_bytes, "store_id": ref.store_id,
                "key": ref.key, "media_type": ref.media_type}}
        else:
            ref = ArtifactRef(**dict(spool))
        position = self._offset.get('last_key')
        self._spool_index = source_control_integer(0 if position is None else position, 'SQL spool ordinal',
                                                   history=getattr(self, '_restoring', False))
        if ref.media_type == "application/vnd.demiflow.sql-spool.v3":
            # Already sealed legacy images keep their identity. Admit their
            # whole-object format before decoding; new captures never use it.
            raw = b''.join(store.read(ref, max_bytes=bounds.max_batch_bytes))
            self._spooled = iter(pickle.loads(raw))
        elif ref.media_type == media_type:
            stream = _ChunkStream(store.read(ref, max_bytes=bounds.max_spill_bytes))
            def rows():
                try:
                    while True:
                        raw = stream.readline(bounds.max_row_bytes + 1)
                        if not raw:
                            return
                        if not raw.endswith(b'\n'):
                            raise DataflowError('CORRUPT_ARTIFACT', 'SQL spool row is incomplete')
                        yield _decode_payload(raw[:-1], max_bytes=bounds.max_row_bytes)
                finally:
                    stream.close()
            self._spooled = rows()
        else:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown SQL spool encoding')
        for _ in range(self._spool_index):
            self._services.check_stop()
            try:
                next(self._spooled)
            except StopIteration:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'SQL cursor exceeds its sealed spool')

    def _connect(self) -> Any:
        return self._plan.connection_factory()

    @staticmethod
    def _column_names(cursor):
        description = cursor.description
        if type(description) not in (tuple, list) or not 0 < len(description) <= 65536:
            raise DataflowError('INVALID_CONTRACT', 'SQL cursor has no complete column description')
        if any(type(item) not in (tuple, list) or not item for item in description):
            raise DataflowError('INVALID_CONTRACT', 'SQL cursor column description is incomplete')
        names = tuple(item[0] for item in description)
        if (any(type(name) is not str or not name for name in names)
                or len(set(names)) != len(names)):
            raise DataflowError('INVALID_CONTRACT', 'SQL column names must be unique strings')
        return names

    def _capture(self) -> Iterator[Any]:
        # The capture handles live on the reader until each close returned,
        # so a failed close stays reachable for the reader's retried close.
        self._capture_connection = connection = self._connect()
        failure = None
        try:
            self._capture_cursor = cursor = connection.cursor()
            params = self._plan.options.get('sql_params') or ()
            cursor.execute(self._plan.sql, params)
            names = self._column_names(cursor)
            count = 0
            while True:
                following = source_control_integer(count, 'SQL captured rows', advance=1)
                self._services.check_stop()
                values = cursor.fetchone()
                if values is None:
                    return
                if len(values) != len(names):
                    raise DataflowError('INVALID_CONTRACT', 'SQL row does not cover its declared columns')
                count = following
                yield dict(zip(names, values))
        except BaseException as error:
            failure = error
            raise
        finally:
            cleanup = None
            try:
                _close_source_handles(self, ('_capture_cursor', '_capture_connection'))
            except BaseException as error:
                cleanup = error
            if cleanup is not None:
                if failure is None or isinstance(failure, GeneratorExit):
                    raise cleanup
                failure.add_note('SQL capture cleanup failed: ' + type(cleanup).__name__)

    def _open_cursor(self) -> None:
        self._connection = self._connect()
        self._cursor = self._connection.cursor()
        params = self._plan.options.get('sql_params') or ()
        self._cursor.execute(self._plan.sql, params)
        self._columns = self._column_names(self._cursor)

    def suspend_storage(self):
        if self._snapshot.replay == 'durable_spool' and self._spooled is not None:
            close = getattr(self._spooled, 'close', None)
            if close is not None:
                close()
            self._spooled = None
            self._storage_suspended = True

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        following = source_control_integer(self._spool_index, 'SQL source ordinal', advance=1)
        if getattr(self, '_storage_suspended', False):
            self._open_spool()
            self._storage_suspended = False
        if self._spooled is not None:
            try:
                row = next(self._spooled)
            except StopIteration:
                return None
        else:
            values = self._cursor.fetchone()
            if values is None:
                return None
            if len(values) != len(self._columns):
                raise DataflowError('INVALID_CONTRACT', 'SQL row does not cover its declared columns')
            row = dict(zip(self._columns, values))
        position = {'snapshot_id': self._snapshot_id, 'partition': '0', 'last_key': self._spool_index}
        self._spool_index = following
        self._offset = {**self._offset, 'last_key': following}
        return row, position

    def _teardown(self) -> None:
        _close_source_handles(self, ('_spooled', '_cursor', '_connection',
                                     '_capture_cursor', '_capture_connection'))


class TaskReader(_BaseReader):
    """Bounded execution of an existing Datasource/ReadTask with a declared cursor."""

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, DatasourceSource):
            raise DataflowError("INVALID_CONTRACT", "TaskReader requires a datasource source")
        from .task_plan import checked_task
        restoring = getattr(self, '_restoring', False)
        self._index = source_control_integer(self._offset.get('index', split.locator.get('start_position', 0)),
                                             'Task resume index', history=restoring)
        task = checked_task(plan, self._snapshot, split, self._index, bounds=self._services.bounds,
                            history=restoring)
        self._plan = plan
        self._rows = iter(()) if task is None else self._task_rows(task)
        skip = self._index - split.locator['start_position']
        for _ in range(skip):
            try:
                next(self._rows)
            except StopIteration as exc:
                raise DataflowError('SOURCE_CHANGED', 'Task ended before its original resume position') from exc

    def _task_rows(self, task: Any) -> Iterator[Any]:
        if task.per_task_row_limit == 0:
            return
        blocks = iter(task.read_fn())
        emitted = 0
        try:
            while task.per_task_row_limit is None or emitted < task.per_task_row_limit:
                self._services.check_stop()
                try:
                    block = next(blocks)
                except StopIteration:
                    return
                rows = _block_rows(block, max_rows=self._services.bounds.max_output_rows,
                                   max_bytes=self._services.bounds.max_batch_bytes,
                                   admit=self._admit_decode)
                try:
                    while True:
                        next_count = source_control_integer(emitted, 'Task emitted rows', advance=1)
                        try:
                            row = next(rows)
                        except StopIteration:
                            break
                        emitted = next_count
                        yield row
                        if task.per_task_row_limit is not None and emitted == task.per_task_row_limit:
                            return
                finally:
                    rows.close()
        finally:
            close = getattr(blocks, 'close', None)
            if callable(close):
                close()

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        following = source_control_integer(self._index, 'Source index', advance=1)
        try:
            row = next(self._rows)
        except StopIteration:
            return None
        if row is None:
            raise DataflowError('INVALID_CONTRACT', 'Task source yielded a null row')
        position = {"index": self._index}
        self._index = following
        self._offset = {"index": self._index}
        return row, position


class IteratorReader(_BaseReader):
    """Zero-arg iterator factory invoked on the worker; one-shot unless re-openable."""

    def _setup(self, split: SourceSplit) -> None:
        plan = _source_plan(self._snapshot, self._services)
        if not isinstance(plan, IterableSource):
            raise DataflowError("INVALID_CONTRACT", "IteratorReader requires an iterable source")
        self._index = source_control_integer(self._offset.get('index', 0), 'Iterator start index')
        if self._index:
            raise DataflowError('INVALID_CONTRACT', 'Attempt-only iterator must start at zero')
        _precheck_factory(plan.factory)
        self._generator_closed = False
        self._iterator = iter(plan.factory())

    def _advance(self) -> tuple[Any, dict[str, Any]] | None:
        following = source_control_integer(self._index, 'Source index', advance=1)
        try:
            row = next(self._iterator)
        except StopIteration:
            return None
        if row is None:
            raise DataflowError('INVALID_CONTRACT', 'Iterator source yielded a null row')
        position = {"index": self._index}
        self._index = following
        self._offset = {"index": self._index}
        return row, position

    def _teardown(self) -> None:
        # The iterator is detached and marked closed only after its own close
        # returned; a failed close keeps it for the retried reader close.
        if not getattr(self, '_generator_closed', False):
            iterator = getattr(self, '_iterator', None)
            close = getattr(iterator, "close", None)
            if callable(close):
                close()
            self._iterator = None
            self._generator_closed = True


def _precheck_factory(factory: Any) -> None:
    closure = getattr(factory, "__closure__", None) or ()
    for cell in closure:
        try:
            value = cell.cell_contents
        except ValueError:
            continue
        module = type(value).__module__
        if module.startswith("demiflow.execution.executors") or hasattr(value, "_executor"):
            raise DataflowError(
                "INVALID_CONTRACT",
                "iterator factory captures a live executor; move construction into the worker",
            )








def _block_rows(block: Any, *, max_rows: int, max_bytes: int, admit=None) -> Iterator[Any]:
    """Convert an already received finite block without materializing all rows.

    ``admit`` receives each Arrow row conversion peak (the received block's
    real buffers plus that Python row) before slice(1).to_pylist allocates,
    so the conversion stays within the reader's original grant.
    """
    if type(max_rows) is not int or max_rows <= 0 or type(max_bytes) is not int or max_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Source block needs positive finite row/byte bounds')
    from demiflow.execution.contracts.record_codec import _typed_shape
    def row_limit(count):
        source_control_integer(count, 'Source block row count')
        if count > max_rows:
            raise DataflowError('BUDGET_EXCEEDED', 'Source block exceeds its row bound')
    if isinstance(block, Mapping):
        names = tuple(block)
        if not names:
            return
        if any(type(name) is not str for name in names):
            raise DataflowError('INVALID_CONTRACT', 'Source block column names must be strings')
        columns = [block[name] for name in names]
        try:
            lengths = {len(column) for column in columns}
        except TypeError as exc:
            raise DataflowError('INVALID_CONTRACT', 'Source block columns must be finite sequences') from exc
        if len(lengths) != 1:
            raise DataflowError('INVALID_CONTRACT', 'block columns must have equal lengths')
        count = lengths.pop()
        row_limit(count)
        rows = ({name: column[index] for name, column in zip(names, columns)} for index in range(count))
    elif type(block).__module__.split('.')[0] == 'pyarrow':
        import pyarrow as pa
        if not isinstance(block, (pa.Table, pa.RecordBatch)):
            raise DataflowError('INVALID_CONTRACT', 'Source Arrow block must be a table or batch')
        row_limit(block.num_rows)
        if block.get_total_buffer_size() > max_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Source Arrow backing exceeds the block byte bound')
        held = block.get_total_buffer_size()
        def arrow_rows():
            from demiflow.execution.outputs.row_memory import arrow_row_bound
            batches = block.to_batches() if isinstance(block, pa.Table) else (block,)
            for batch in batches:
                for index in range(batch.num_rows):
                    part = batch.slice(index, 1)
                    if admit is not None:
                        admit(held + arrow_row_bound(part, 0) + 256)
                    box = [part.to_pylist()[0]]
                    del part
                    yield box.pop()
        rows = arrow_rows()
    elif type(block).__module__.split('.')[0] == 'pandas':
        import pandas as pd
        if not isinstance(block, pd.DataFrame):
            raise DataflowError('INVALID_CONTRACT', 'Source Pandas block must be a dataframe')
        row_limit(len(block))
        if int(block.memory_usage(index=True, deep=True).sum()) > max_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Source Pandas frame exceeds the block byte bound')
        names = tuple(block.columns)
        if any(type(name) is not str for name in names) or len(set(names)) != len(names):
            raise DataflowError('INVALID_CONTRACT', 'Source Pandas columns must be unique strings')
        rows = (dict(zip(names, values)) for values in block.itertuples(index=False, name=None))
    elif type(block) in (list, tuple):
        row_limit(len(block))
        rows = iter(block)
    else:
        row_limit(1)
        rows = iter((block,))
    size = 0
    try:
        for row in rows:
            if row is None:
                raise DataflowError('INVALID_CONTRACT', 'Source block contains a null row')
            size += _typed_shape(row, max_bytes, need='encoded')[0]
            if size > max_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Source block exceeds its aggregate byte bound')
            yield row
    finally:
        close = getattr(rows, 'close', None)
        if callable(close):
            close()


__all__ = [
    "ItemsReader", "RangeReader", "FileReader", "LanceReader", "SqlReader",
    "TaskReader", "IteratorReader",
]


def key_rows(reader):
    """Read actual Lance row IDs from the original frozen version, never offsets."""
    from demiflow.lance.storage import open_lance_dataset
    query = replace(reader._plan.query, version=reader._version)
    dataset = open_lance_dataset(query.uri, query.version, query.storage_options)
    bounds = reader._services.bounds
    batch_rows = max(1, min(query.batch_size or 256,
        bounds.max_batch_bytes // bounds.max_row_bytes))
    fragments = {int(f.fragment_id): f for f in dataset.get_fragments()}
    missing = [f for f in reader._fragment_ids if f not in fragments]
    if missing and not reader._global:
        raise DataflowError('SOURCE_CHANGED', f'Lance key fragment missing: {missing[0]}')
    scopes = [(0, None)] if reader._global else [(f, [fragments[f]]) for f in reader._fragment_ids]
    for fragment_id, selected in scopes:
        scanner = dataset.scanner(columns=list(query.columns), filter=query.filter,
            limit=query.limit, fragments=selected, with_row_id=True, scan_in_order=True,
            batch_size=batch_rows, batch_readahead=1, fragment_readahead=1)
        offset = 0
        batches = scanner.to_batches()
        try:
            for batch in batches:
                reader._services.check_stop()
                if batch.nbytes > bounds.max_batch_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Lance key batch exceeds max_batch_bytes')
                source_control_integer(offset, 'Lance key row_offset', advance=batch.num_rows)
                reader._schema_ref = reader._schemas.put(batch.schema.remove(batch.schema.get_field_index('_rowid')))
                for index in range(batch.num_rows):
                    part = batch.slice(index, 1)
                    if part.nbytes > bounds.max_row_bytes:
                        raise DataflowError('BUDGET_EXCEEDED', 'Lance key row exceeds max_row_bytes')
                    box = [part.to_pylist()[0]]
                    del part
                    yield fragment_id, offset, box.pop()
                    offset += 1
        finally:
            close = getattr(batches, 'close', None)
            if close is not None:
                close()

def _hydration_rows(schema, services, requested):
    """Choose a bulk read before allocation. Variable-width values retain the sealed row ceiling."""
    from demiflow.execution.contracts.record_codec import resident_limit

    bounds = services.bounds
    width = 0
    for field in schema:
        try:
            width += max(1, (field.type.bit_width + 7) // 8) + 1
        except (ValueError, AttributeError):
            # Variable-width or nested buffers cannot be bounded by the schema.
            width = bounds.max_row_bytes
            break
    python_row = 256 + 128 * len(schema) + 8 * width
    return max(1, min(requested, bounds.max_batch_bytes // max(1, width),
                      resident_limit(bounds, stage_resident_bytes(getattr(services, 'assignment', None))) // (2 * python_row)))

class PinnedKeyScan:
    """Project one fixed-width key from the original split, with its real row IDs on the left."""
    @classmethod
    def open(cls, reader, field, *, positions):
        import pyarrow as pa
        from demiflow.lance.model import LanceScanSpec
        from demiflow.lance.storage import open_lance_dataset
        from demiflow.execution.scheduler.native_limits import limit_value
        q = reader._plan.query
        if (type(q) is not LanceScanSpec or reader._global or q.filter or q.limit or q.projection
                or reader._replay_pending or reader._offset.get('arrow_batch')
                or q.columns and field not in q.columns):
            return None
        ds = open_lance_dataset(q.uri, reader._version, q.storage_options)
        if field not in ds.schema.names or not pa.types.is_integer(ds.schema.field(field).type):
            return None
        fragments = {int(f.fragment_id): f for f in ds.get_fragments()}
        if any(f not in fragments for f in reader._fragment_ids):
            raise DataflowError('SOURCE_CHANGED', 'a pinned key scan lost an assigned fragment')
        bounds = reader._services.bounds
        width = (ds.schema.field(field).type.bit_width // 8 + 1) + 8 * positions
        if width > bounds.max_row_bytes:
            return None
        rows = min(q.batch_size or 1024, bounds.max_batch_bytes // width)
        from .lance_key_source import LanceKeySource
        binding = reader._services.constants.get('constants', {}).get(reader._snapshot.source_id, {})
        columns = (q.columns if isinstance(reader._plan, LanceKeySource) else
                   binding.get('read_columns') or q.columns or ds.schema.names)
        if not columns or field not in columns or any(name not in ds.schema.names for name in columns):
            return None
        rows = min(rows, _hydration_rows([ds.schema.field(name) for name in columns],
                                        reader._services, rows))
        rows = limit_value(reader._services, 'batch_rows', rows)
        if rows < 1:
            return None
        return cls(reader, ds, [fragments[f] for f in reader._fragment_ids], field, positions, rows,
                   tuple(columns))

    def __init__(self, reader, dataset, fragments, field, positions, rows, columns):
        self.reader, self.dataset, self.fragments = reader, dataset, fragments
        self.field, self.positions, self.batch_rows = field, positions, rows
        self.columns = columns
        self._previous_native_hold = reader._native_source_hold
        self.dtype = dataset.schema.field(field).type
        source_control_integer(rows, 'Pinned key batch rows')
        if rows < 1:
            raise DataflowError('INVALID_CONTRACT', 'Pinned key batch rows must be positive')
        self.counts, total, chunks = [], 0, 0
        for fragment in fragments:
            n = source_control_integer(fragment.count_rows(), 'Pinned fragment row count')
            total = source_control_integer(total, 'Pinned source row count', advance=n)
            chunks = source_control_integer(chunks, 'Pinned key chunk bound', advance=-(-n // rows))
            self.counts.append(n)
        self.count, self.chunk_bound = total, chunks
        self._replay = source_control_integer(reader._next_sequence, 'Pinned key replay sequence')
        self._pending = None
        self._current_parent = self._current_hold = None
        self._probe_components = {}
        reader._pinned_scan = self
        self._scan = self._batches()

    def _batches(self):
        for fragment in self.fragments:
            offset = 0
            scan = self.dataset.scanner(columns=list(self.columns), fragments=[fragment], scan_in_order=True,
                with_row_id=self.positions, batch_size=self.batch_rows, strict_batch_size=True,
                io_buffer_size=self.reader._services.bounds.max_batch_bytes, batch_readahead=1, fragment_readahead=1)
            batches = scan.to_batches()
            try:
                for batch in batches:
                    if not batch.num_rows:
                        continue
                    backing = batch.get_total_buffer_size()
                    if backing > self.reader._services.bounds.max_batch_bytes:
                        raise DataflowError('BUDGET_EXCEEDED', 'decoded key projection exceeds its batch window')
                    following = source_control_integer(offset, 'Lance row_offset', advance=batch.num_rows)
                    yield int(fragment.fragment_id), offset, batch
                    offset = following
            finally:
                close = getattr(batches, 'close', None)
                if close is not None:
                    close()

    def close(self):
        """Close the scan; pending/hydration holding is kept until it closed."""
        self._scan.close()
        hold, self._current_hold = self._current_hold, None
        self._pending = self._admitted = self._current_parent = None
        components = self._probe_components
        def uninstall():
            components.pop(hold, None)
            self.reader._native_source_hold = self._previous_native_hold + sum(components.values())
        self.reader._native_remove(hold, uninstall)
        self.reader._native_pending = None
        self.reader._hydration_bytes = 0
        if self.reader._pinned_scan is self:
            self.reader._pinned_scan = None
        self.reader._native_source_hold = self._previous_native_hold

    def _projection(self, batch):
        return batch.select([self.field, '_rowid'] if self.positions else [self.field])

    def _admit_workspace(self, size):
        from demiflow.execution.contracts.record_codec import admit_workspace
        shared = getattr(self.reader, '_shared_frame_call', None)
        if shared is not None:
            shared(admit_workspace, size, self.reader._services.bounds)
        else:
            admit_workspace(size, self.reader._services.bounds,
                resident_bytes=stage_resident_bytes(getattr(self.reader._services, 'assignment', None)),
                retained=self.reader.retained_bytes)

    def _row_bytes(self, batch, index):
        """Measure the original source payload, including a negative probe row.

        The scan reads the same sealed column binding as ordinary LanceReader.
        Physical row IDs remain source positions. This uses the original row
        codec and admits materialization before allocating its one Python row.
        """
        from demiflow.execution.outputs.row_memory import arrow_row_bound
        part = batch.select(self.columns).slice(index, 1)
        workspace = arrow_row_bound(part, 0) + 256
        self._admit_workspace(workspace)
        row = part.to_pylist()[0]
        return self.reader.measured_row_size(row)

    def advance(self, max_rows, max_bytes):
        """Return (new keys, accepted rows, exact original payload bytes).

        Replay consumes no fresh input credit. Every newly accepted row,
        including one later excluded by the algorithm, is measured through
        the original source codec before the cursor moves. The last value is
        never native buffer size or a match-rate estimate.
        """
        if (type(max_rows) is not int or type(max_bytes) is not int
                or max_rows <= 0 or max_bytes <= 0):
            raise DataflowError('INVALID_CONTRACT', 'pinned key scan needs positive integer row and byte credit')
        self.reader._services.check_stop()
        source_control_integer(self.reader._next_sequence, 'Source next_sequence', advance=1)
        # A later read waits until the prior probe slice actually transferred.
        self.reader._require_native_transferred()
        window = self.reader._pending_window()
        new = None
        if self._pending is None:
            if self._replay or self.reader._next_sequence < self.count:
                # Current batch and one native prefetch; the prior batch is
                # still in reader.retained_bytes until the iterator advances.
                self._admit_workspace(2 * self.reader._services.bounds.max_batch_bytes)
            item = next(self._scan, None)
            if item is None:
                if self._replay or self.reader._next_sequence != self.count:
                    raise DataflowError('SOURCE_CHANGED', 'pinned key count differs from the source cursor')
                self.reader._eoi = True
                return None
            frag, start, batch = item
            # Ordinary-path schema of the full sealed columns for this batch,
            # established before any probe slice or cursor move (09 Q4).
            self.reader._schema_ref = self.reader._schemas.put(batch.select(self.columns).schema)
            # The scanner workspace was admitted above; the live parent is now
            # proposed as a hold before any projection or probe slice exists.
            backing = batch.get_total_buffer_size()
            components = self._probe_components
            def install_new():
                components['pending'] = backing
                self.reader._native_source_hold = self._previous_native_hold + sum(components.values())
            hold = self.reader._native_add(batch, 'probe', represented=backing, install=install_new,
                                           admitted=True)
            components[hold] = components.pop('pending')
            old = self._current_hold
            def uninstall():
                components.pop(old, None)
                self.reader._native_source_hold = self._previous_native_hold + sum(components.values())
            self.reader._native_remove(old, uninstall)
            self._current_parent, self._current_hold = batch, hold
            self._pending = (frag, start, batch, 0)
            new = frag, start, self._projection(batch)
        frag, start, batch, consumed = self._pending
        if self._replay:
            n = min(self._replay, batch.num_rows - consumed)
            self._replay -= n
            if not self._replay and (frag != self.reader._fragment_id or
                                     start + consumed + n != self.reader._row_offset):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'fixed key replay differs from the sealed cursor')
            charged = size = 0
        else:
            limit = min(batch.num_rows - consumed, max_rows, window)
            n = size = 0
            while n < limit:
                encoded = self._row_bytes(batch, consumed + n)
                if size + encoded > max_bytes:
                    break
                size += encoded
                n += 1
            if not n:
                raise DataflowError('BUDGET_EXCEEDED', 'a projected key row exceeds its credit')
            charged = n
            following_sequence = source_control_integer(self.reader._next_sequence, 'Source next_sequence', advance=n)
            following = source_control_integer(start + consumed, 'Lance row_offset', advance=n)
            # The accepted rows stay a pending native slice (full sealed
            # columns over the same parent batch) until the next advance or
            # an acknowledgement confirms their probe output.
            self.reader._native_pending = _native_pending(self.reader, frag, start + consumed,
                self.reader._next_sequence, batch.select(self.columns).slice(consumed, n))
            self.reader._native_changed()
            self.reader._next_sequence = following_sequence
            self.reader._fragment_id, self.reader._row_offset = frag, following
            self.reader._offset = {'version': self.reader._version, 'fragment_id': frag,
                                   'row_offset': self.reader._row_offset}
        consumed += n
        self._pending = (frag, start, batch, consumed) if consumed < batch.num_rows else None
        self._admitted = ((frag, start + consumed - n,
                           self._projection(batch).slice(consumed - n, n)) if charged else None)
        return new, charged, size

    def probe_payload_is_bounded(self):
        """Skipping negative rows must not hide a source row validation failure."""
        import json
        import pyarrow as pa
        fields = self.columns
        encoded = 64
        for name in fields:
            dtype = self.dataset.schema.field(name).type
            if pa.types.is_integer(dtype) or pa.types.is_boolean(dtype):
                width = 48
            elif pa.types.is_fixed_size_binary(dtype):
                width = 32 + 4 * ((dtype.byte_width + 2) // 3)
            else:
                # Variable output or nonfinite floats need the ordinary row codec.
                return False
            encoded += len(json.dumps(name, ensure_ascii=True).encode()) + width
            if encoded > self.reader._services.bounds.max_row_bytes:
                return False
        from demiflow.execution.contracts.record_codec import resident_limit
        # Conservatively include the row dict, typed codec tree, source/frozen
        # copies and per-field containers in the existing stage grant.
        return 8 * encoded + 2048 * (1 + len(fields)) <= resident_limit(
            self.reader._services.bounds, stage_resident_bytes(getattr(self.reader._services, 'assignment', None)))

    def next_probe(self, rows, size):
        """Read original keys/row IDs with the cursor advanced by exactly this slice."""
        step = self.advance(rows, size)
        if step is None:
            return None
        if self._admitted is None:
            return (), 0, 0
        return self._admitted, step[1], step[2]

    def matched_records(self, fragment, offset, projection, matches):
        """Restore original row, ID, schema and sequence only for probe positives."""
        from demiflow.execution.contracts.dataflow import Record
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.sources.arrow_payload import fallback_row
        import pyarrow.compute as pc
        reader = self.reader
        query = reader._plan.query
        columns = list(self.columns)
        schema = self.dataset.schema
        requested = query.batch_size or 1024
        maximum = _hydration_rows([schema.field(c) for c in columns], reader._services, requested)
        sequence = reader._next_sequence - projection.num_rows
        source_control_integer(sequence, 'Pinned projection sequence')
        source_control_integer(offset, 'Pinned projection row_offset')
        try:
            for start in range(0, len(matches), maximum):
                indices = matches.slice(start, maximum)
                table = _take_pinned(self.dataset, columns, pc.take(projection.column('_rowid'), indices),
                                     reader._services)
                # The hydrated table is live temporary source holding until its
                # rows were handed over; it is published as hydration_bytes.
                reader._set_hydration(table.get_total_buffer_size())
                reader._schema_ref = reader._schemas.put(table.schema)
                ordinal = 0
                for batch in table.to_batches():
                    for i in range(batch.num_rows):
                        reader._services.check_stop()
                        local = indices[ordinal].as_py()
                        if type(local) is not int or not 0 <= local < projection.num_rows:
                            raise DataflowError('INVALID_CONTRACT', 'pinned match lies outside its admitted projection')
                        row_offset = source_control_integer(offset, 'Pinned match row_offset', advance=local)
                        record_sequence = source_control_integer(sequence, 'Pinned match sequence', advance=local)
                        pos = {'version': reader._version, 'fragment_id': fragment, 'row_offset': row_offset}
                        row = fallback_row(batch, i)
                        encoded = reader.measured_row_size(row)
                        box = [Record(identity([reader._snapshot.source_id,reader._split.split_id,pos]), pos,
                            None,row,encoded,record_sequence,reader._schema_ref)]
                        del row
                        yield box.pop()
                        ordinal += 1
                table = batch = None
                reader._set_hydration(0)
        finally:
            # Exit (or close) of this generator ends every temporary hydration.
            reader._set_hydration(0)

def _take_pinned(dataset, columns, row_ids, services):
    services.check_stop()
    table = dataset._take_rows(row_ids, columns=columns)
    if table.num_rows != len(row_ids):
        raise DataflowError('SOURCE_CHANGED', 'Pinned Lance row IDs did not resolve one-for-one')
    # Real parent buffers (dictionaries, slices) are retained, not logical nbytes.
    if table.get_total_buffer_size() > services.bounds.max_batch_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Lance payload hydration exceeds batch budget')
    return table

class PinnedKeyPayload:
    """Read surviving row IDs from the exact source version sealed for this partition."""
    def __init__(self, spec, services):
        import pyarrow as pa
        from demiflow.lance.storage import open_lance_dataset
        from demiflow.execution.contracts.dataflow import thaw_record_value

        self.services = services
        source_id = spec.configuration['lance_key_source']
        snapshots = services.source_snapshots
        snapshot = snapshots.get(source_id) if snapshots is not None else None
        if snapshot is None or snapshot.kind != 'lance':
            raise DataflowError('INCOMPATIBLE_HISTORY', 'exclude_keys requires its sealed Lance snapshot')
        query = thaw_record_value(snapshot.immutable_identity['query'])
        self.version = snapshot.immutable_identity['version']
        self.dataset = open_lance_dataset(query['uri'], self.version, query.get('storage_options'))
        self.columns = list(spec.configuration.get('payload_columns') or self.dataset.schema.names)
        self.schema = pa.schema([self.dataset.schema.field(c) for c in self.columns], metadata=self.dataset.schema.metadata)
        self.fragment_order = {int(f.fragment_id): i for i, f in enumerate(self.dataset.get_fragments())}
        self.requested = min(query.get('batch_size') or 1024, 8192)

    def validate_position(self, pos):
        """Complete fixed-position proof: version, real row_id, fragment and offset."""
        if (not isinstance(pos, Mapping) or pos.get('version') != self.version
                or type(pos.get('row_id')) is not int or pos['row_id'] < 0):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Lance anti join lost pinned row identity')
        if type(pos.get('fragment_id')) is not int or pos['fragment_id'] not in self.fragment_order:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Lance pinned position names an unknown fragment')
        source_control_integer(pos.get('row_offset'), 'Lance pinned row_offset', history=True)

    def scan_order(self, pos):
        self.validate_position(pos)
        return self.fragment_order[pos['fragment_id']], pos['row_offset']

    def hydration_rows(self, *, bulk):
        from demiflow.execution.scheduler.native_limits import limit_value
        bounds = self.services.bounds
        rows = _hydration_rows(self.schema, self.services, self.requested) if bulk else (
            max(1, min(256, bounds.max_batch_bytes // bounds.max_row_bytes)))
        return limit_value(self.services, 'batch_rows', rows)

    def supports_batch_output(self):
        import pyarrow as pa
        return all(pa.types.is_integer(f.type) or pa.types.is_boolean(f.type)
                   or pa.types.is_string(f.type) or pa.types.is_binary(f.type)
                   or pa.types.is_fixed_size_binary(f.type) for f in self.schema)

    def read_table(self, row_ids):
        return _take_pinned(self.dataset, self.columns, row_ids, self.services)

    def read_rows(self, row_ids, *, bulk):
        """Python rows from one pinned take, admitted with their native parent.

        The native table's real buffers and every Python row that coexists with
        it (all rows for bulk, one row otherwise) are admitted against the
        original resident grant before to_pylist allocates.
        """
        from demiflow.execution.contracts.record_codec import admit_workspace
        from demiflow.execution.outputs.row_memory import arrow_row_bound
        services = self.services
        resident = stage_resident_bytes(getattr(services, 'assignment', None))
        table = self.read_table(row_ids)
        held = table.get_total_buffer_size()
        batch = table.combine_chunks().to_batches()
        bounds_rows = []
        for part in batch:
            for index in range(part.num_rows):
                services.check_stop()
                if part.slice(index, 1).nbytes > services.bounds.max_row_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Lance payload hydration exceeds row budget')
                bounds_rows.append(arrow_row_bound(part, index))
        if bulk:
            admit_workspace(held + sum(bounds_rows) + 64 + 8 * len(bounds_rows), services.bounds,
                            resident_bytes=resident)
            rows = table.to_pylist()
            del table, batch
            rows.reverse()
            while rows:
                services.check_stop()
                yield rows.pop()
            return
        ordinal = 0
        for part in batch:
            for index in range(part.num_rows):
                services.check_stop()
                admit_workspace(held + bounds_rows[ordinal] + 64, services.bounds, resident_bytes=resident)
                ordinal += 1
                yield part.slice(index, 1).to_pylist()[0]


# Keep the source adapter in the existing owner package. Its implementation
# does not import an executor, scheduler, driver or journal authority.
from .chunk_reader import SourceChunkReader
