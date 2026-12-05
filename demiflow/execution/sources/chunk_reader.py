"""Original source cursor and bounded chunk material; no scheduling authority."""
from dataclasses import asdict

from demiflow.execution.contracts.dataflow import (
    ArtifactRef, ChunkPolicy, SourceCursor, WorkChunk, TransferBlock, WORK_CHUNK_MEDIA,
    CONTROL_INT_MAX, stage_resident_bytes, thaw_json,
)
from demiflow.execution.contracts.dataflow_codec import (
    compute_chunk_allocation_scope_id, decode_wire, encode_wire,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from .chunk_metadata import source_chunk_metadata_bounds, validate_source_chunk_metadata
from demiflow.execution.contracts.chunk_work import validate_chunk_representation


class _ChunkServices:
    """Borrow the same work/epoch/ports with only its authenticated store view."""
    def __init__(self, original, store):
        self._original, self.store = original, store

    def __getattr__(self, name):
        return getattr(self._original, name)


def _cursor(reader):
    return SourceCursor(reader._split.split_id, reader._offset, reader._next_sequence,
                        reader._eoi, reader._lease_ref, tuple(reader._pending))


def validate_chunk_source_open(snapshot, split, policy, *, bounds, next_chunk_ordinal,
                               consumed_through, put_peer, restored_window=(), restore_frontier=None,
                               building=None, cursor=None, store=None):
    """Reject unknown capability or a full W before opening any source adapter."""
    if (type(policy) is not ChunkPolicy or split.split_id not in policy.source_split_ids
            or split.source_id not in policy.occurrences or snapshot.replay == 'attempt_only'):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source lacks its sealed chunk domain')
    if (type(next_chunk_ordinal) is not int or not 0 <= next_chunk_ordinal < CONTROL_INT_MAX
            or type(consumed_through) is not int or not -1 <= consumed_through < next_chunk_ordinal):
        raise DataflowError('INVALID_CONTRACT', 'Source chunk ordinals require an original bounded window')
    if restore_frontier is not None:
        _validate_restored_window(snapshot, split, policy, frontier=restore_frontier, chunks=restored_window,
            building=building, cursor=cursor, next_ordinal=next_chunk_ordinal,
            consumed=consumed_through, store=store, bounds=bounds)
    elif restored_window:
        raise DataflowError('FENCED', 'Source material cannot independently authorize an occupied window')
    elif next_chunk_ordinal - consumed_through - 1 >= policy.max_pending_chunks:
        raise DataflowError('CAPACITY_PENDING', 'Chunk source open requires an original free building slot')
    if (policy.handoff_mode == 'memory_incremental') != callable(put_peer):
        raise DataflowError('INVALID_CONTRACT', 'Memory chunks require the original peer callback only')
    proof = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    if proof is None or proof[0] > policy.source_cursor_metadata_bytes or proof[1] > policy.source_record_metadata_bytes:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source lacks its sealed chunk metadata proof')
    if _row_reservation(policy, bounds, proof) > policy.max_input_bytes:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk cannot admit one complete source frame')


def _row_reservation(policy, bounds, proof):
    """Per-row input reservation in the chunk's actual handoff representation.

    M05-K2-2 with 09 K2-1: memory chunks count original Record.encoded_bytes,
    so one row reserves its original logical bound max_row_bytes; durable
    chunks append complete frames and keep the full F0 frame bound. Parent,
    layout, live retention and reliable save peaks stay in their own proofs.
    """
    if policy.handoff_mode == 'memory_incremental':
        return bounds.max_row_bytes
    # Durable F0 (R1 ruling): the sealed policy.source_record_metadata_bytes
    # (05's proof, never a smaller closed-record fallback) and the original
    # record codec worst case: frame_storage_bound(1, max_row_bytes,
    # metadata_bytes=sealed, outer_metadata_bytes=|{record_id, sequence=C}|).
    from demiflow.execution.contracts.record_codec import frame_storage_bound, _json_shape
    outer = _json_shape(dict(record_id='f' * 64, sequence=CONTROL_INT_MAX), bounds.max_control_bytes)[0]
    return frame_storage_bound(1, bounds.max_row_bytes, bounds=bounds,
                               metadata_bytes=policy.source_record_metadata_bytes,
                               outer_metadata_bytes=outer)


def _validate_restored_window(snapshot, split, policy, *, frontier, chunks, building,
                              cursor, next_ordinal, consumed, store, bounds):
    """Check original occupied slots before adapter open; never authorize a pull."""
    from demiflow.execution.contracts.dataflow import ChunkFrontier
    from demiflow.execution.storage.segments import block_totals
    ordinal = policy.source_split_ids.index(split.split_id)
    if (type(frontier) is not ChunkFrontier or frontier.domain_id != policy.domain_id
            or type(chunks) is not tuple or store is None
            or frontier.released_position != (ordinal, consumed + 1)
            or tuple(c for c in frontier.source_cursors if c.split_id == split.split_id) != (cursor,)
            or len(chunks) != next_ordinal - consumed - 1
            or len(chunks) + int(building is not None) > policy.max_pending_chunks
            or tuple(frontier.building_chunks) != (() if building is None else (building,))):
        raise DataflowError('FENCED', 'Source restore changed its original occupied window or cursor')
    by_position = {(chunk.split_ordinal, chunk.chunk_ordinal): chunk for chunk in chunks}
    expected = [work.chunk for work in frontier.ready_work]
    for ref in (*frontier.completed.values(), *frontier.retained_deliveries.values()):
        from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
        if type(ref) is not ArtifactRef or ref.media_type != WORK_COMPLETION_MEDIA:
            raise DataflowError('FENCED', 'Source restore cannot use an unconfirmed live completion')
        completion = decode_wire(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)),
                                 type_name='WorkCompletion', bounds=bounds)
        expected.append(completion.chunk)
    for chunk in expected:
        if chunk is None or by_position.get((chunk.split_ordinal, chunk.chunk_ordinal)) != chunk:
            raise DataflowError('FENCED', 'Source material differs from its confirmed frontier role')
    previous = None
    for index, chunk in enumerate((*chunks, *((building,) if building is not None else ()))):
        if (type(chunk) is not WorkChunk or chunk.domain_id != policy.domain_id
                or chunk.split_ordinal != ordinal or chunk.chunk_ordinal != consumed + 1 + index
                or chunk.start_cursor.split_id != split.split_id or type(chunk.input_ref) is not ArtifactRef
                or previous is not None and previous.end_cursor != chunk.start_cursor
                or chunk.last_in_split and (chunk != chunks[-1] or building is not None)):
            raise DataflowError('FENCED', 'Restored source material is not its original contiguous window')
        validate_chunk_representation(chunk, policy=policy, bounds=bounds)
        if block_totals(store, chunk.input_ref, bounds) != (chunk.row_count, chunk.encoded_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Restored source material differs from its saved counts')
        previous = chunk
    if previous is not None and previous.end_cursor != cursor:
        raise DataflowError('FENCED', 'Restored source cursor is not covered by actual saved material')
    if building is not None and (building.last_in_split or building.chunk_ordinal != next_ordinal):
        raise DataflowError('FENCED', 'Restored building tail changed its original slot')


def source_chunk_view(services, policy, split, *, split_ordinal, chunk_ordinal, start):
    """Attach the original source scope before opening or writing its reader."""
    assignment = services.assignment
    scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
        policy.domain_id, split_ordinal, chunk_ordinal)
    proposal = dict(domain_id=policy.domain_id, split_ordinal=split_ordinal,
                    chunk_ordinal=chunk_ordinal)
    proposal['start'] = dict(split_id=start.split_id, offset=thaw_json(start.offset),
        next_sequence=start.next_sequence, end_of_input=start.end_of_input,
        lease_ref=None if start.lease_ref is None else asdict(start.lease_ref),
        pending_refs=[asdict(ref) for ref in start.pending_refs])
    return _ChunkServices(services, services.store.scoped(scope,
        bounds=services.bounds, scope_proposal=proposal))


class SourceChunkReader:
    """Wrap one original reader, retaining at most the sealed domain window.

    Accepted chunks transfer custody, while only the coordinator's actual
    released prefix opens a new slot. The peer callback is the original
    Worker's transport port; it does not create another source or executor.
    """
    def __init__(self, reader, split, *, split_ordinal, policy, services, put_peer=None,
                 next_chunk_ordinal=0, consumed_through=-1, building=None, ready_refs=(),
                 opening=None):
        from .source_readers import _BaseReader
        # Cleanup state exists before any check, so a partially constructed
        # wrapper adopted by its opening owner can always be closed.
        self.reader, self._blocks, self._view = reader, None, None
        self._closed, self._stopped, self._closed_owners = False, False, set()
        self._resident_projection = None
        self._native_account = None
        self._inner_proposal = None
        self._publication_hold = 0
        if opening is not None:
            opening._adopt_chunk(self)
        if (not isinstance(reader, _BaseReader) or type(policy) is not ChunkPolicy
                or type(split_ordinal) is not int or not 0 <= split_ordinal < len(policy.source_split_ids)
                or policy.source_split_ids[split_ordinal] != split.split_id
                or split.source_id not in policy.occurrences or reader._split != split):
            raise DataflowError('FENCED', 'Chunk reader differs from its original source domain')
        if (type(next_chunk_ordinal) is not int or not 0 <= next_chunk_ordinal < CONTROL_INT_MAX
                or type(consumed_through) is not int or not -1 <= consumed_through < next_chunk_ordinal
                or next_chunk_ordinal - consumed_through - 1 > policy.max_pending_chunks):
            raise DataflowError('INVALID_CONTRACT', 'Chunk source window is not a bounded original range')
        if (policy.handoff_mode == 'memory_incremental') != callable(put_peer):
            raise DataflowError('INVALID_CONTRACT', 'Memory chunks require the original peer callback only')
        if reader._chunk_setup_pending and (policy.handoff_mode != 'durable_incremental'
                or next_chunk_ordinal - consumed_through - 1 != policy.max_pending_chunks
                or building is not None or ready_refs):
            raise DataflowError('FENCED', 'Deferred source setup requires the original full confirmed window')
        proof = source_chunk_metadata_bounds(reader._snapshot, split, bounds=services.bounds)
        if proof is None or proof[0] > policy.source_cursor_metadata_bytes or proof[1] > policy.source_record_metadata_bytes:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Source lacks its sealed chunk metadata proof')
        self.reader, self.split, self.policy, self.services = reader, split, policy, services
        # The wrapped reader may only advance through next_chunk's per-record
        # boundary; whole-batch native scans are refused from now on.
        reader._chunk_wrapped = True
        self.split_ordinal, self.next_chunk_ordinal = split_ordinal, next_chunk_ordinal
        self.consumed_through, self._put_peer = consumed_through, put_peer
        self._ready, self._unsent, self._ready_records = {}, [], {}
        self._records = []
        self._rows = self._bytes = 0
        self._start = None
        self._source_eof = reader._eoi and next_chunk_ordinal > 0
        self._building_started_ms = None
        # Memory: original logical row bound; durable: complete F0 frame.
        self._frame_bound = _row_reservation(policy, services.bounds, proof)
        if self._frame_bound > policy.max_input_bytes:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk cannot admit one complete source frame')
        if type(ready_refs) is not tuple or len(ready_refs) > policy.max_pending_chunks:
            raise DataflowError('INVALID_CONTRACT', 'Chunk source ready set exceeds its sealed window')
        for ref in ready_refs:
            chunk = self._read_descriptor(ref)
            self._validate_chunk(chunk)
            if not consumed_through < chunk.chunk_ordinal < next_chunk_ordinal or chunk.chunk_ordinal in self._ready:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Ready chunk is outside the original source window')
            self._ready[chunk.chunk_ordinal] = (chunk, ref)
            self._unsent.append(chunk.chunk_ordinal)
        self._unsent.sort()
        previous = None
        for ordinal in self._unsent:
            value = self._ready[ordinal][0]
            if (value.end_cursor.next_sequence > reader._next_sequence
                    or previous is not None and previous.chunk_ordinal + 1 == ordinal
                    and previous.end_cursor != value.start_cursor
                    or value.last_in_split and (ordinal != next_chunk_ordinal - 1
                                               or value.end_cursor != _cursor(reader))):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Ready source ranges differ from their original cursor')
            previous = value
        if policy.handoff_mode == 'durable_incremental' and not reader._chunk_setup_pending:
            expected = compute_chunk_allocation_scope_id(services.assignment.run_id,
                services.assignment.action_id, policy.domain_id, split_ordinal, next_chunk_ordinal)
            if reader._services.store.allocation_scope_id != expected:
                raise DataflowError('FENCED', 'Durable source was opened before its original chunk scope')
            self._view = reader._services.store
        if building is not None:
            self._validate_chunk(building)
            if (building.chunk_ordinal != next_chunk_ordinal or building.last_in_split
                    or building.end_cursor != _cursor(reader) or type(building.input_ref) is not ArtifactRef):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Building chunk lacks its original reliable read boundary')
            if next_chunk_ordinal - consumed_through - 1 >= policy.max_pending_chunks:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Restored building exceeds the original domain window')
            self._start = building.start_cursor
            self._open_building()
            if self._blocks is None:
                from .chunk_capture import restore_chunk_records
                from demiflow.execution.contracts.record_codec import resident_limit
                self._records = list(restore_chunk_records(building, store=services.store,
                    bounds=services.bounds, resident_bytes=min(policy.max_chunk_resident_bytes,
                        resident_limit(services.bounds, stage_resident_bytes(services.assignment))),
                    retained_bytes=reader.retained_bytes,
                    policy=policy, snapshot=reader._snapshot, split=split))
                self._rows, self._bytes = len(self._records), sum(row.encoded_bytes for row in self._records)
            else:
                self._blocks.restore(dict(data_ref=asdict(building.input_ref),
                                          rows=building.row_count, bytes=building.encoded_bytes))
                self._rows, self._bytes = building.row_count, building.encoded_bytes
        if self._ready:
            self._source_eof = any(item[0].last_in_split for item in self._ready.values())

    def _holding_parts(self):
        from demiflow.execution.contracts.record_codec import record_holding_components, metadata_bytes
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        inner = self._inner_proposal or self.reader.native_holdings
        records = tuple(self._records) + tuple(row for rows in self._ready_records.values() for row in rows)
        facts, ordinary = record_holding_components(records, bounds=self.services.bounds)
        descriptions = tuple((_project_payload(chunk, 'WorkChunk', bounds=self.services.bounds),
            None if ref is chunk else ref) for chunk, ref in self._ready.values())
        ordinary += metadata_bytes((descriptions, tuple(self._unsent), self._start,
            self.next_chunk_ordinal, self.consumed_through, self._rows, self._bytes))
        ordinary += self._publication_hold
        ordinary += self._blocks.retained_bytes if self._blocks is not None else 0
        return (tuple(('inner-' + key, value) for key, value in inner.holdings)
            + tuple(('chunk-' + str(i), value) for i, value in enumerate(facts)),
            inner.non_native_retained_bytes + ordinary)

    def _projection(self):
        if self._resident_projection is None:
            from demiflow.execution.contracts.resident_projection import ResidentProjection
            self._resident_projection = ResidentProjection(self, self.services.bounds, self._holding_parts)
        return self._resident_projection

    def _holding_changed(self):
        if getattr(self, '_resident_projection', None) is not None:
            self._resident_projection.changed()

    def _append_record(self, record):
        from demiflow.execution.contracts.record_codec import record_holding_components
        facts, ordinary = record_holding_components((record,), bounds=self.services.bounds)
        projection = self._projection()
        projection.admit(extra=ordinary + 64, additions=tuple(
            ('next-row-' + str(i), value) for i, value in enumerate(facts)))
        self._records.append(record)
        self._holding_changed()

    def _admit_peer_descriptor(self, locator):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        end = _cursor(self.reader)
        ref = TransferBlock('demiflow.transfer_block.v1', identity(['source-chunk-block-v1',
            self.policy.domain_id, self.split_ordinal, self.next_chunk_ordinal]),
            self._rows, self._bytes, None, locator)
        chunk = WorkChunk('demiflow.work_chunk.v1', self.policy.domain_id, self.split_ordinal,
            self.next_chunk_ordinal, ref, self._start, end, self._rows, self._bytes, end.end_of_input)
        charge = 4 * metadata_bytes(_project_payload(chunk, 'WorkChunk', bounds=self.services.bounds)) + 1024
        self._projection().admit(extra=charge)
        self._publication_hold = charge

    def _read_descriptor(self, ref):
        if type(ref) is not ArtifactRef or ref.media_type != WORK_CHUNK_MEDIA:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source ready requires its durable typed descriptor')
        return decode_wire(b''.join(self.services.store.read(ref,
            max_bytes=self.services.bounds.max_control_bytes)), type_name='WorkChunk', bounds=self.services.bounds)

    def _validate_chunk(self, chunk):
        if (type(chunk) is not WorkChunk or chunk.domain_id != self.policy.domain_id
                or chunk.split_ordinal != self.split_ordinal
                or chunk.start_cursor.split_id != self.split.split_id):
            raise DataflowError('FENCED', 'Chunk material differs from the sealed source range')
        validate_chunk_representation(chunk, policy=self.policy, bounds=self.services.bounds)
        if type(chunk.input_ref) is not ArtifactRef:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source recovery cannot revive a live peer')
        from demiflow.execution.storage.segments import block_totals
        actual = block_totals(self.services.store, chunk.input_ref, self.services.bounds)
        if chunk.row_count == 0 and chunk.input_ref.size_bytes == 0:
            actual = (0, 0)
        if actual != (chunk.row_count, chunk.encoded_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Source chunk statistics differ from actual material')

    def _open_building(self):
        if self.next_chunk_ordinal >= CONTROL_INT_MAX:
            raise DataflowError('BUDGET_EXCEEDED', 'Source chunk ordinal cannot advance within int63')
        if self._start is None:
            start = _cursor(self.reader)
            from demiflow.execution.contracts.record_codec import metadata_bytes
            self._projection().admit(extra=metadata_bytes(start) + 256)
            self._start = start
            self._holding_changed()
        if self._building_started_ms is None:
            self._building_started_ms = self.services.clock_ms()
        if self.policy.handoff_mode == 'memory_incremental' or self._blocks is not None:
            return
        if self._view is None:
            view = source_chunk_view(self.services, self.policy, self.split,
                split_ordinal=self.split_ordinal, chunk_ordinal=self.next_chunk_ordinal, start=self._start)
            self.reader.bind_chunk_services(view)
            self._view = view.store
        self.reader.resume_chunk_setup()
        from demiflow.execution.storage.segments import RecordBlocks
        self._blocks = RecordBlocks(self._view, self.services.bounds, self.services.work.partition_id,
            assignment=self.services.assignment, check_stop=self.services.check_stop,
            partitioned=False, metadata_accounted=False, reconcile_tail=True,
            frame_call=getattr(self.reader, '_shared_frame_call', None))
        frame = getattr(self.reader, '_shared_frame_call', None)
        if frame is not None:
            # Once bound, this reader's index is part of the same runner's
            # retained source set (14 K13-3 accounting port).
            self._blocks.bind_frame_accounting(frame, metadata_accounted=True)

    def next_chunk(self, *, max_records, deadline_ms, flush=False,
                   before_source_read=None, after_source_accept=None):
        """Advance only admitted rows; yielding never changes durable membership."""
        if self._stopped:
            raise DataflowError('CANCELLED', 'Chunk source is closed')
        if (type(max_records) is not int or not 0 < max_records <= CONTROL_INT_MAX
                or type(deadline_ms) is not int or deadline_ms <= 0 or type(flush) is not bool):
            raise DataflowError('INVALID_CONTRACT', 'Chunk step requires bounded records and deadline')
        if any(callback is not None and not callable(callback)
               for callback in (before_source_read, after_source_accept)):
            raise DataflowError('INVALID_CONTRACT', 'Source admission requires callable original worker hooks')
        if self._unsent:
            return 'chunk', self._ready[self._unsent.pop(0)][0], 0
        if self._source_eof:
            # Source EOF may finish its work once custody is accepted. This
            # never refunds the coordinator's W or the instance's live body.
            return ('pending', None, 1) if self._ready else ('eoi', None, 0)
        if (self.policy.handoff_mode == 'memory_incremental' and self._rows
                and self._building_started_ms is not None
                and self.services.clock_ms() - self._building_started_ms >= 10):
            return 'chunk', self._seal(), 0
        if flush:
            if self.policy.handoff_mode == 'memory_incremental' and self._rows:
                return 'chunk', self._seal(), 0
            return 'pending', None, 1
        if self.next_chunk_ordinal - self.consumed_through - 1 >= self.policy.max_pending_chunks:
            return 'pending', None, 1
        self._open_building()
        self.services.check_stop()
        for _ in range(max_records):
            # Both modes count actually admitted bytes (memory: original
            # encoded_bytes; durable: real frames) and reserve one more row.
            if self._rows and (self._rows >= self.policy.max_rows
                    or self._bytes + self._frame_bound > self.policy.max_input_bytes):
                return 'chunk', self._seal(), 0
            if self.services.clock_ms() >= deadline_ms:
                return 'pending', None, 1
            self.services.check_stop()
            if before_source_read is not None:
                admitted = before_source_read()
                if type(admitted) is not bool:
                    raise DataflowError('INVALID_CONTRACT', 'Source admission must return an exact boolean')
                if not admitted:
                    return 'pending', None, 1
            poll = self.reader.next_record()
            if poll.status == 'pending':
                return 'pending', None, poll.retry_after_ms
            if poll.status == 'eoi':
                return 'chunk', self._seal(), 0
            record = poll.record
            validate_source_chunk_metadata(self.reader._snapshot, self.split, _cursor(self.reader),
                                           record, bounds=self.services.bounds)
            if self._blocks is None:
                from demiflow.execution.contracts.record_codec import retained_records_bytes
                retained = retained_records_bytes((*self._records, record), self.services.bounds)
                if retained > min(self.policy.max_chunk_resident_bytes, self.services.bounds.max_resident_bytes):
                    raise DataflowError('BUDGET_EXCEEDED', 'Source records exceed sealed chunk resident proof')
                size = record.encoded_bytes
                if size > self._frame_bound or self._bytes + size > self.policy.max_input_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Actual source record exceeds its sealed proof')
                self._append_record(record)
            else:
                from demiflow.execution.contracts.record_codec import frame_parts
                size, parts = frame_parts(record, self.services.bounds,
                    resident_bytes=stage_resident_bytes(self.services.assignment),
                    retained=self._blocks.retained_bytes)
                if size > self._frame_bound or self._bytes + size > self.policy.max_input_bytes:
                    parts.close()
                    raise DataflowError('BUDGET_EXCEEDED', 'Actual source frame exceeds its sealed proof')
                self._blocks.append_parts(record, parts, size=size)
            self._rows += 1
            self._bytes += size
            if after_source_accept is not None:
                # The original Record is the source charge. Durable framing
                # has different bytes and cannot substitute for that fact.
                # A failed accounting callback stops this work; it does not
                # undo the accepted material or refund its original owner.
                after_source_accept(record)
            self.reader.acknowledge_output()
            if self.reader._eoi or self._rows == self.policy.max_rows:
                return 'chunk', self._seal(), 0
        return 'pending', None, 1

    def _seal(self):
        end = _cursor(self.reader)
        start = self._start if self._start is not None else end
        # A chunk's rows are exactly the original sequences it consumed. A
        # replayed pending prefix re-delivers earlier sequences without
        # advancing next_sequence, so only a replay-free start is exact.
        span = end.next_sequence - start.next_sequence
        if (span < 0 or (not start.pending_refs and span != self._rows)
                or start.pending_refs and span > self._rows):
            raise DataflowError('INVALID_CONTRACT', 'Source chunk rows differ from their cursor sequence span')
        if self._blocks is None:
            records = tuple(self._records)
            try:
                locator = self._put_peer(records, format='records',
                    row_count=self._rows, encoded_bytes=self._bytes,
                    before_publish=self._admit_peer_descriptor)
            except BaseException:
                self._publication_hold = 0
                self._holding_changed()
                raise
            ref = TransferBlock('demiflow.transfer_block.v1',
                identity(['source-chunk-block-v1', self.policy.domain_id,
                          self.split_ordinal, self.next_chunk_ordinal]),
                self._rows, self._bytes, None, locator)
            self._ready_records[self.next_chunk_ordinal] = records
        else:
            keys = self._blocks.prepare_blocks()
            if len(keys) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Source chunk cannot repartition its original records')
            _, ref, rows, size = self._blocks.seal_block(keys[0])
            if (rows, size) != (self._rows, self._bytes):
                raise DataflowError('CORRUPT_ARTIFACT', 'Source material differs from admitted records')
        chunk = WorkChunk('demiflow.work_chunk.v1', self.policy.domain_id, self.split_ordinal,
            self.next_chunk_ordinal, ref, self._start, end, self._rows, self._bytes, end.end_of_input)
        descriptor = chunk
        if self._view is not None:
            raw = encode_wire(chunk, type_name='WorkChunk', bounds=self.services.bounds)
            descriptor = self._view.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_CHUNK_MEDIA)
            self._view.retain_closure(descriptor, owner=self._owner())
            self.reader.bind_chunk_services(None)
            self._blocks.close()
            self._view.close()
        self._ready[self.next_chunk_ordinal] = (chunk, descriptor)
        self.next_chunk_ordinal += 1
        self._source_eof = end.end_of_input
        self._start, self._blocks, self._view = None, None, None
        self._building_started_ms = None
        self._records, self._rows, self._bytes = [], 0, 0
        self._publication_hold = 0
        self._holding_changed()
        return chunk

    def _owner(self):
        a, work = self.services.assignment, self.services.work
        return identity(['work-completion-owner-v1', a.run_id, a.action_id,
            a.lease.allocation_id, a.lease.boot_id, work.work_id, self.services.assignment_epoch])

    # -- D16 public ports for the Worker (09) ---------------------------------
    def ready_chunk(self, descriptor):
        """Return (ordinal, chunk) for the one held ready whose exact descriptor matches."""
        found = [(ordinal, item[0]) for ordinal, item in self._ready.items() if item[1] == descriptor]
        if len(found) != 1:
            raise DataflowError('FENCED', 'Source acceptance lacks its exact original ready material')
        return found[0]

    @property
    def owner_identity(self):
        """The original work-completion owner that holds this source's scopes."""
        return self._owner()

    @property
    def read_sequence(self):
        return self.reader.read_sequence

    @property
    def end_of_input(self):
        return self.reader.end_of_input

    @property
    def input_exhausted(self):
        return self.reader.input_exhausted

    @property
    def pending_record(self):
        return self.reader.pending_record

    @property
    def pending_native(self):
        """Always None: a chunk source never returns native slices."""
        return None

    def acknowledge_native_rows(self, count):
        raise DataflowError('INVALID_CONTRACT', 'Chunk source has no native slice to acknowledge')

    @property
    def native_holdings(self):
        """Complete wrapper/reader bodies and metadata under one outer owner."""
        return self._projection().sample()

    @property
    def non_native_retained_bytes(self):
        return self.native_holdings.non_native_retained_bytes

    def bind_native_accounting(self, account, *, bounds):
        if bounds != self.services.bounds or account is not None and not callable(account):
            raise DataflowError('INVALID_CONTRACT', 'Chunk holdings require original account and bounds')
        projection = self._projection()
        if account is not None:
            projection.bind(account)
        else:
            projection.account = None
        self._native_account = account
        def inner_changed(owner, snapshot):
            from .source_readers import SourceCapture
            if type(owner) is SourceCapture:
                if (owner.source_id != self.reader._snapshot.source_id
                        or owner.cursor.split_id != self.reader._split.split_id):
                    raise DataflowError('FENCED', 'Chunk capture changed its original source owner')
                # A frozen capture outlives the mutable inner reader. Keep its
                # independent owner in the original physical account; folding
                # it into the wrapper would lose its charge at wrapper close.
                return account(owner, snapshot)
            if owner is not self.reader:
                raise DataflowError('FENCED', 'Chunk projection changed its original inner owner')
            self._inner_proposal = snapshot
            try:
                # The inner reader submits its full next state before growth.
                # The physical account always receives this exposed wrapper.
                projection.admit()
            finally:
                self._inner_proposal = None
        self.reader.bind_native_accounting(inner_changed if account is not None else None, bounds=bounds)

    def bind_native_wakeup(self, wakeup):
        self._projection().wakeup = wakeup
        self.reader.bind_native_wakeup(wakeup)

    @property
    def hydration_bytes(self):
        return 0 if self.reader._chunk_setup_pending else self.reader.hydration_bytes

    def ready_reference(self, chunk):
        """Return the exact held descriptor for the original Worker's event."""
        found = self._ready.get(chunk.chunk_ordinal)
        if found is None or found[0] != chunk:
            raise DataflowError('FENCED', 'Source chunk is not its original held ready description')
        return found[1]

    def accept_chunk(self, chunk_ref):
        """Move only an exact ready description; actual release is separate."""
        matches = [ordinal for ordinal, (_, ref) in self._ready.items() if ref == chunk_ref]
        if len(matches) != 1:
            raise DataflowError('FENCED', 'Accepted source chunk is not its original ready material')
        ordinal, = matches
        # 09 must first apply the receiving closure receipt through the
        # original retire_scope command. That transaction owns the one release
        # operation; a second release here would split original custody.
        del self._ready[ordinal]
        self._ready_records.pop(ordinal, None)
        if ordinal in self._unsent:
            self._unsent.remove(ordinal)
        self._holding_changed()

    def advance_consumed(self, *, domain_id, split_ordinal, through_chunk_ordinal):
        """Mirror the original coordinator's contiguous actual release proof."""
        if (self._stopped or domain_id != self.policy.domain_id or split_ordinal != self.split_ordinal
                or type(through_chunk_ordinal) is not int or not 0 <= through_chunk_ordinal < self.next_chunk_ordinal
                or any(ordinal <= through_chunk_ordinal for ordinal in self._ready)):
            raise DataflowError('FENCED', 'Source release is not an accepted original chunk prefix')
        self.consumed_through = max(self.consumed_through, through_chunk_ordinal)

    def snapshot(self, *, maximum_material_bytes=None):
        """Synchronous wrapper; the Worker uses separate capture and persistence."""
        from .source_readers import capture_source_state, persist_source_state, _close_sync_capture
        _close_sync_capture(self)
        capture = capture_source_state(self, bounds=self.services.bounds)
        self._sync_capture = capture
        try:
            return persist_source_state(capture, store=self.services.store, bounds=self.services.bounds,
                                        maximum_material_bytes=maximum_material_bytes)
        finally:
            _close_sync_capture(self)

    @property
    def retained_bytes(self):
        """Current building records and descriptors; published bodies belong to 11."""
        from demiflow.execution.contracts.record_codec import metadata_bytes, retained_records_bytes
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        descriptors = tuple(_project_payload(value[0], 'WorkChunk', bounds=self.services.bounds) for value in self._ready.values())
        return ((0 if self.reader._chunk_setup_pending else self.reader.retained_bytes) + metadata_bytes(descriptors)
                + retained_records_bytes(self._records, self.services.bounds)
                + (self._blocks.retained_bytes if self._blocks is not None else 0))

    @property
    def buffered_bytes(self):
        """Original source decoder buffering, never the whole chunk window."""
        return 0 if self.reader._chunk_setup_pending else self.reader.buffered_bytes

    @property
    def _eoi(self):
        return self.reader._eoi

    @property
    def _replay_pending(self):
        return self.reader._replay_pending

    def bind_frame_call(self, frame_call):
        """Use the existing Worker's accounting hook for the original reader."""
        self.reader.bind_frame_call(frame_call)
        if self._blocks is not None:
            # Accounted by the same aggregate only while an original meter is bound.
            self._blocks.bind_frame_accounting(frame_call, metadata_accounted=frame_call is not None)

    def acknowledge_output(self):
        """Confirm no ordinary pending row remains outside the chunk owner."""
        if self.reader._pending_record is not None:
            raise DataflowError('CAPACITY_PENDING', 'Chunk source still holds an unadmitted source record')

    def suspend_storage(self):
        """Suspend the original input decoder without sealing a new chunk."""
        if not self.reader._chunk_setup_pending:
            self.reader.suspend_storage()

    @property
    def cleanup_complete(self) -> bool:
        """True only after every owner of this wrapper finished its close."""
        return self._closed

    def close(self):
        """Stop reading; no peer, domain-slot or unresolved staging refund.

        Reading stops at the first call. Each owner closes independently and
        the first failure is raised after all of them ran; owners that closed
        are not closed again, a failed one stays reachable with this wrapper's
        local records, and a later close() retries only the failed owners.
        """
        if self._closed:
            if getattr(self, '_resident_projection', None) is not None:
                self._resident_projection.changed(force=True)
            return
        self._stopped = True
        first = None
        for name, owner in (('capture', getattr(self, '_sync_capture', None)),
                            ('reader', self.reader), ('blocks', self._blocks), ('view', self._view)):
            close = getattr(owner, 'close', None) if owner is not None else None
            if close is None or name in self._closed_owners:
                continue
            try:
                close()
            except BaseException as error:
                if first is None:
                    first = error
                else:
                    first.add_note('Additional source chunk close failed: ' + type(error).__name__)
                continue
            self._closed_owners.add(name)
        if first is not None:
            raise first
        self._sync_capture = None
        self._records = []
        self._ready_records = {}
        self._ready = {}
        self._unsent = []
        self._publication_hold = 0
        self._closed = True
        self._holding_changed()
