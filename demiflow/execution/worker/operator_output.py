"""Bounded original outputs between one unit's independent asynchronous saves.

09 owns the live and frozen Record roots. 14 writes only in the existing saver;
11 still owns route/range semantics and 15 alone confirms recoverable coverage.
"""
from dataclasses import asdict
from types import MappingProxyType

from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    decode_operator_output, decode_operator_outputs, merge_operator_ranges,
    operator_candidate_id, operator_stream_id,
)
from ..contracts.record_codec import admit_workspace, metadata_bytes
from ..kernels.operator import _SpoolHolding


class OperatorOutputBuffer:
    """Hold original Record references until an admitted capture takes them.

    The caller holds its unit mutation lock and precomputes all routes before
    publishing any of them. Counters describe logical output, never Record IDs
    or user sequence numbers. A full buffer backpressures only that unit.
    """

    def __init__(self, *, unit_id, bounds, memory_bytes, max_rows, frame_call,
                 workspace=None, next_positions=None, limits=None, previous=()):
        from ..contracts.local_boundary import _digest, _id, _uint
        _digest(unit_id)
        if (type(memory_bytes) is not int or not 1024 <= memory_bytes <= bounds.max_resident_bytes
                or type(max_rows) is not int or not 1 <= max_rows <= bounds.max_pending_events):
            raise DataflowError('INVALID_CONTRACT', 'Operator outputs require their original finite window')
        positions = dict(next_positions or {})
        if len(positions) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Output counter table exceeds its original bound')
        for port, position in positions.items():
            _id(port); _uint(position)
        self.unit_id, self.bounds, self.memory_bytes, self.max_rows = unit_id, bounds, memory_bytes, max_rows
        self.frame_call, self.workspace = frame_call, workspace
        self.limits = limits
        self.next_positions = positions
        self.next_stream_positions = {}
        for output in decode_operator_outputs(previous, unit_id=unit_id, bounds=bounds):
            coverage = output['coverage']
            if coverage and (len(coverage) != 1 or coverage[0][0] != 0):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Output restore requires dense original stream progress')
            self.next_stream_positions[operator_stream_id(output['stream'])] = coverage[0][1] if coverage else 0
        maximum = bounds.max_pending_events if limits is None else limits['output_streams']
        if len(self.next_stream_positions) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored output streams exceed their original window')
        self.position_bytes = 256 + 320 * len(self.next_stream_positions)
        self.rows, self.streams = [], {}
        self.frame_blocks = {}
        self.payload_bytes = 0
        self.holding = _SpoolHolding(bounds, workspace)
        self.metadata = 256
        self.generation = 0
        self.needs_save = False
        self.closed = False

    @property
    def retained_bytes(self):
        """Live descriptors; native parents remain in the original shared meter."""
        return 0 if self.closed else self.holding.physical_size + self.metadata + self.position_bytes

    def append(self, record, *, streams):
        """Retain a full routed output before any consumer can receive it."""
        if self.closed:
            raise DataflowError('FENCED', 'Operator output owner is closed')
        if len(self.rows) >= self.max_rows:
            self.needs_save = True
            raise DataflowError('CAPACITY_PENDING', 'Operator output awaits its independent save', retryable=True)
        payload_limit = 0 if self.limits is None else self.limits.get('output_payload_bytes', 0)
        if payload_limit and self.payload_bytes + record.encoded_bytes > payload_limit:
            self.needs_save = bool(self.rows)
            raise DataflowError('CAPACITY_PENDING' if self.rows else 'BUDGET_EXCEEDED',
                'Operator output awaits its admitted cumulative payload window', retryable=bool(self.rows))
        if not isinstance(streams, (tuple, list)) or not 1 <= len(streams) <= self.bounds.max_pending_events:
            raise DataflowError('INVALID_CONTRACT', 'Output requires its bounded complete route selection')
        detached, ports = {}, set()
        for stream in streams:
            stream_id = operator_stream_id(stream)
            if stream['producer_unit_id'] != self.unit_id or stream_id in detached:
                raise DataflowError('FENCED', 'Output route changed its original producer or repeated a target')
            detached[stream_id] = dict(stream)
            ports.add(stream['output_port'])
        if len(ports) != 1:
            raise DataflowError('INVALID_CONTRACT', 'One emitted Record belongs to one original output port')
        port = ports.pop()
        position = self.next_positions.get(port, 0)
        if position >= 2**63 - 1 or port not in self.next_positions and len(self.next_positions) >= self.bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator output position table exhausted')
        new_streams = {key: value for key, value in detached.items() if key not in self.streams}
        maximum = self.bounds.max_pending_events if self.limits is None else self.limits['output_streams']
        if len(self.streams) + len(new_streams) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator route table exceeds its original bound')
        new_positions = detached.keys() - self.next_stream_positions.keys()
        if len(self.next_stream_positions) + len(new_positions) > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator stream counters exceed their original bound')
        routes = tuple((key, self.next_stream_positions.get(key, 0)) for key in detached)
        if any(ordinal >= 2**63 - 1 for _, ordinal in routes):
            raise DataflowError('BUDGET_EXCEEDED', 'Operator stream ordinal exhausted')
        position_bytes = self.position_bytes + 320 * len(new_positions)
        metadata = self.metadata + 256 + 256 * len(detached) + metadata_bytes(new_streams)
        size, update = self.holding.prepare(record)
        if size + metadata + position_bytes > self.memory_bytes:
            self.needs_save = bool(self.rows)
            code = 'CAPACITY_PENDING' if self.rows else 'BUDGET_EXCEEDED'
            raise DataflowError(code, 'Original output exceeds its remaining independent save window',
                                retryable=bool(self.rows))
        self.frame_call(admit_workspace, max(0, self.holding.physical_growth(size, update))
                        + metadata - self.metadata + position_bytes - self.position_bytes, self.bounds)
        self.holding.commit(update)
        self.rows.append((port, position, record, routes))
        self.payload_bytes += record.encoded_bytes
        self.streams.update(new_streams)
        self.metadata = metadata
        self.next_positions[port] = position + 1
        self.next_stream_positions.update((key, ordinal + 1) for key, ordinal in routes)
        self.position_bytes = position_bytes
        self.generation += 1
        self.needs_save = len(self.rows) >= self.max_rows
        # Return the original route positions in the supplied stream order.
        # They were authenticated and retained in this same mutation; callers
        # need neither a second identity hash nor a later counter lookup.
        return position, routes

    def reuse_delivery(self, reference, records, *, stream, first):
        """Remember an intact durable delivery inside the existing byte window.

        Called under the unit lock, before exposing the delivery. The original
        transport writer keeps custody through producer confirmation. Partial,
        interleaved, already captured or overlapping blocks take the normal
        saver path; this optimization never waits or changes output progress.
        """
        from ..contracts.dataflow import ArtifactRef
        from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
        if (self.closed or type(reference) is not ArtifactRef
                or reference.media_type != RECORD_FRAMES_MEDIA_TYPE or not records
                or type(first) is not int or first < 0):
            raise DataflowError('INVALID_CONTRACT', 'Output reuse requires the original durable delivery')
        stream_id = operator_stream_id(stream)
        if self.streams.get(stream_id) != stream:
            return False
        selected = [row for row in self.rows if any(key == stream_id and first <= ordinal < first + len(records)
                    for key, ordinal in row[3])]
        if (len(selected) != len(records) or any(row[2] is not record
                or (stream_id, first + index) not in row[3]
                or row[1] != selected[0][1] + index
                for index, (row, record) in enumerate(zip(selected, records)))):
            return False
        port, start = selected[0][:2]
        end = start + len(records)
        if any(key[0] == port and key[1] < end and start < key[1] + value[1]
               for key, value in self.frame_blocks.items()):
            return False
        # Fixed shell headroom plus full reference strings. Optional metadata
        # shares the original output allowance; no sealed grant is enlarged.
        extra = 1024 + metadata_bytes(asdict(reference))
        if self.retained_bytes + extra > self.memory_bytes:
            return False
        try:
            self.frame_call(admit_workspace, extra, self.bounds)
        except DataflowError as error:
            if error.code != 'BUDGET_EXCEEDED':
                raise
            return False
        self.frame_blocks[(port, start)] = reference, len(records)
        self.metadata += extra
        self.generation += 1
        return True

    def capture(self):
        """Create immutable delta references without changing the live owner."""
        if self.closed:
            raise DataflowError('FENCED', 'Closed output owner cannot capture')
        # The enclosing checkpoint capture has admitted its sealed peak.
        return FrozenOperatorOutputs(self, self.generation, tuple(self.rows),
                                     {key: dict(value) for key, value in self.streams.items()})

    def check_segment_window(self, staged):
        """Admit new segment descriptors before any physical writer starts."""
        if self.limits is not None and (sum(len(value['segments']) for value in staged)
                + len(self.streams) > self.limits['output_segments']):
            raise DataflowError('BUDGET_EXCEEDED', 'Operator output save exceeds its sealed candidate segment window',
                context={'unit_id': self.unit_id, 'segments': sum(len(value['segments']) for value in staged),
                         'streams': len(self.streams), 'maximum': self.limits['output_segments']})

    def accept(self, frozen):
        """Transfer roots once capture admission succeeds, under the unit lock."""
        if (self.closed or frozen.owner is not self or frozen.generation != self.generation
                or frozen.closed or frozen.accepted):
            raise DataflowError('FENCED', 'Output capture no longer matches its original live delta')
        replacement = _SpoolHolding(self.bounds, self.workspace)
        frozen.holding = self.holding
        frozen.accepted = True
        self.holding = replacement
        self.rows, self.streams, self.metadata = [], {}, 256
        self.frame_blocks = {}
        self.payload_bytes = 0
        self.needs_save = False
        self.generation += 1
        frozen.owner = None

    def close(self):
        """Drop original Record roots before reporting their physical release."""
        if not self.closed:
            self.rows.clear()
            self.holding.clear()
            self.holding = None
            self.streams.clear()
            self.frame_blocks.clear()
            self.next_stream_positions.clear()
            self.metadata = 0
            self.closed = True


def merge_operator_output_deltas(previous, delta, *, unit_id, bounds):
    """Combine only new saved segments; preserve exact per-route selections.

    The complete metadata is bounded by the original manifest contract. A
    fragmented oversized candidate fails explicitly; it cannot become an
    unbounded in-memory list or be silently reduced to its largest ordinal.
    """
    old = decode_operator_outputs(previous, unit_id=unit_id, bounds=bounds)
    new = decode_operator_outputs(delta, unit_id=unit_id, bounds=bounds)
    if len(old) + len(new) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Saved output deltas exceed their original metadata bound')
    by_stream = {operator_stream_id(value['stream']): value for value in old}
    for value in new:
        key = operator_stream_id(value['stream'])
        prior = by_stream.get(key)
        if prior is None:
            by_stream[key] = value
            continue
        if len(prior['segments']) + len(value['segments']) > bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Saved segments exceed their original candidate bound')
        by_stream[key] = dict(stream=value['stream'],
            coverage=merge_operator_ranges((*prior['coverage'], *value['coverage']), bounds=bounds),
            segments=sorted((*prior['segments'], *value['segments']), key=lambda part: part['segment_id']))
    return decode_operator_outputs([by_stream[key] for key in sorted(by_stream)], unit_id=unit_id, bounds=bounds)


class OperatorOutputSpool:
    """Stage full output windows before a long input reaches a safe state point.

    This uses the same registered candidate and physical Saver as the final
    state save. Staged deltas are original durable material, never a confirmed
    head. ``save`` only writes the supplied frozen delta and returns descriptors;
    it must use that candidate's existing staging purpose and original deadline.
    """

    def __init__(self, buffer, *, save, metadata_bytes):
        if (buffer.workspace is None or type(metadata_bytes) is not int
                or not 4096 <= metadata_bytes <= buffer.bounds.max_resident_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Output spool requires its original fixed metadata workspace')
        if not buffer.workspace.hold_queue(metadata_bytes):
            raise DataflowError('CAPACITY_PENDING', 'Original output-spool metadata workspace is occupied', retryable=True)
        self.buffer, self.save = buffer, save
        self.metadata_bytes = metadata_bytes
        self.closed = False
        self.outputs = ()
        self.candidate_id = None

    def ready(self):
        """Whether an actual finite output window needs asynchronous drainage."""
        return not self.closed and self.buffer.needs_save and bool(self.buffer.rows)

    def capture(self, candidate):
        """Freeze only output roots; do not inspect a live input or kernel."""
        key = operator_candidate_id(candidate, bounds=self.buffer.bounds)
        if self.closed or self.candidate_id not in (None, key):
            raise DataflowError('FENCED', 'Output spool changed its original pending candidate')
        self.buffer.check_segment_window(self.outputs)
        self.candidate_id = key
        frozen = self.buffer.capture()
        frozen.spool_previous = self.outputs
        return frozen

    def accept_capture(self, frozen):
        """Transfer the admitted full window to the same existing Saver."""
        self.buffer.accept(frozen)

    def persist(self, frozen, *, candidate, deadline):
        """Write immutable deltas without capturing or calling the live kernel."""
        options = {}
        if self.buffer.limits is not None and self.buffer.limits.get('spool_index_roots', 0):
            options = dict(previous=frozen.spool_previous, index_metadata_bytes=self.metadata_bytes)
        return self.save(frozen, candidate=candidate, deadline=deadline, **options)

    def close_capture(self, frozen):
        """Release original output holders only after their physical write exits."""
        frozen.close()

    def saved(self, delta, *, candidate):
        """Adopt bounded descriptors after physical save exit; advance no head."""
        if self.closed or operator_candidate_id(candidate, bounds=self.buffer.bounds) != self.candidate_id:
            raise DataflowError('FENCED', 'Saved output spool has another original candidate')
        from ..contracts.control_memory import json_memory
        peak = 4096 + 6 * json_memory((self.outputs, delta), maximum=self.metadata_bytes)
        if peak > self.metadata_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Saved output descriptors exceed their admitted original workspace')
        indexed = self.buffer.limits is not None and self.buffer.limits.get('spool_index_roots', 0)
        merged = (decode_operator_outputs(delta, unit_id=self.buffer.unit_id, bounds=self.buffer.bounds) if indexed
            else merge_operator_output_deltas(self.outputs, delta,
                unit_id=self.buffer.unit_id, bounds=self.buffer.bounds))
        if self.buffer.limits is not None:
            from ..contracts.operator_checkpoint_spec import validate_operator_output_limits
            validate_operator_output_limits(merged, limits=self.buffer.limits)
        self.outputs = merged

    def accept_checkpoint(self, captured):
        """Move exact staged descriptors into an already admitted final capture.

        09 includes the current ``outputs`` tuple in its immutable capture,
        then calls this under the same unit lock after capture admission. New
        output ownership may begin only with a subsequently registered candidate.
        """
        if self.closed or captured is not self.outputs:
            raise DataflowError('FENCED', 'Final checkpoint did not capture the original output spool')
        self.outputs = ()
        self.candidate_id = None

    def close(self):
        """Release metadata after 09 has joined the Saver and stopped capture."""
        if not self.closed:
            self.outputs = ()
            self.buffer.workspace.release_queue(self.metadata_bytes)
            self.candidate_id = None
            self.closed = True


class FrozenOperatorOutputs:
    """One admitted delta; failed physical writers stay attached until close."""

    def __init__(self, owner, generation, rows, streams):
        self.owner, self.generation, self.rows = owner, generation, rows
        self.streams = MappingProxyType({key: MappingProxyType(value) for key, value in streams.items()})
        self.frame_blocks = MappingProxyType(dict(owner.frame_blocks))
        self.unit_id, self.bounds = owner.unit_id, owner.bounds
        self.save_bytes = (owner.limits['save_bytes'] if owner.limits is not None
            and 'format_capacity_bytes' in owner.limits else None)
        capacity = None if owner.limits is None else owner.limits.get('format_capacity_bytes')
        # The sealed reader ceiling applies to all stages. A producer with a
        # tighter local grant can write only frames that fit both bounds.
        self.frame_capacity_bytes = None if capacity is None else min(capacity, self.bounds.max_resident_bytes)
        self.descriptor_bytes = owner.metadata + 128 + 16 * len(rows)
        self.holding = self.writer = None
        self.accepted = self.closed = False
        self.saved = None
        self.candidate_store = None

    @property
    def retained_bytes(self):
        """Ordinary immutable capture roots; native parents use the shared meter."""
        if self.closed:
            return 0
        holding = self.holding if self.accepted else self.owner.holding
        return holding.physical_size + self.descriptor_bytes

    def persist(self, *, store, partition_id, check_stop, frame_call, assignment=None):
        """Write new segments in the original saver; return only saved facts."""
        if self.closed or not self.accepted or self.writer is not None:
            raise DataflowError('FENCED', 'Output save has no admitted clean original capture')
        if self.saved is not None:
            return self.saved
        from ..storage.operator_records import OperatorRecordWriter
        output = []
        for port in dict.fromkeys(row[0] for row in self.rows):
            check_stop()
            # Positions, route selections, descriptors and previously sealed
            # port results coexist in this one saver, before their allocation.
            frame_call(admit_workspace, 2048 + metadata_bytes(output) + metadata_bytes(self.streams)
                + sum(256 + 256 * len(row[3]) for row in self.rows if row[0] == port), self.bounds)
            self.writer = OperatorRecordWriter(store, bounds=self.bounds, partition_id=partition_id,
                check_stop=check_stop, frame_call=frame_call, assignment=assignment,
                max_frame_bytes=self.frame_capacity_bytes)
            selections = {}
            primary = None
            try:
                physical_row = 0
                borrowed_end = -1
                for row_port, ordinal, record, routes in self.rows:
                    if row_port != port:
                        continue
                    check_stop()
                    borrowed = self.frame_blocks.get((port, ordinal))
                    if borrowed is not None:
                        reference, count = borrowed
                        self.writer.append_frames_reference(reference, start=ordinal, rows=count)
                        borrowed_end = ordinal + count
                    elif ordinal >= borrowed_end:
                        self.writer.append(ordinal, record)
                    for stream_id, route_ordinal in routes:
                        selected, coverage = selections.setdefault(stream_id, ([], []))
                        for ranges, position in ((selected, physical_row), (coverage, route_ordinal)):
                            if ranges and ranges[-1][1] == position:
                                ranges[-1][1] += 1
                            else:
                                ranges.append([position, position + 1])
                    physical_row += 1
                from ..contracts.operator_checkpoint import INLINE_DESCRIPTOR_SCHEMA, operator_segment_id
                inline = self.writer.seal_inline(unit_id=self.unit_id, output_port=port)
                if inline is None:
                    reference = self.writer.seal(unit_id=self.unit_id, output_port=port)
                    segment_id, material, fields = reference.digest, asdict(reference), {}
                else:
                    segment_id, material = operator_segment_id(inline, bounds=self.bounds), inline['records_ref']
                    fields = dict(schema=INLINE_DESCRIPTOR_SCHEMA, position_range=inline['position_range'])
                for stream_id, (selection, coverage) in selections.items():
                    output.append(dict(stream=self.streams[stream_id], coverage=coverage, segments=[dict(
                        segment_id=segment_id, material=material, selection=selection, coverage=coverage,
                        route_start=coverage[0][0], **fields)]))
            except BaseException as error:
                primary = error
                raise
            finally:
                try:
                    self.writer.close()
                except BaseException as cleanup:
                    if primary is None:
                        raise
                    primary.add_note('Original output writer cleanup remains pending: ' + repr(cleanup))
                else:
                    self.writer = None
        self.saved = tuple(decode_operator_output(value, bounds=self.bounds)
            for value in sorted(output, key=lambda value: operator_stream_id(value['stream'])))
        return self.saved

    def persist_candidate(self, *, store, candidate, capture_bytes, deadline, assignment=None,
                          previous=(), index_metadata_bytes=None):
        """Save an output-only window using its registered candidate's original port.

        The scoped writer remains attached through failed native/cache cleanup.
        The caller already holds capture_bytes on the original Saver workspace;
        no live runner accounting or business callback is used here.
        """
        from ..contracts.operator_checkpoint import operator_unit_id
        import time
        if (operator_unit_id(candidate['unit'], bounds=self.bounds) != self.unit_id
                or self.candidate_store is not None):
            raise DataflowError('FENCED', 'Output persistence changed its original candidate owner')
        def check():
            if time.monotonic() >= deadline:
                raise DataflowError('DEADLINE_EXCEEDED', 'Output save exceeded its original candidate deadline')
        def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            check()
            capacity = self.bounds.max_resident_bytes if self.save_bytes is None else min(
                self.bounds.max_resident_bytes, capture_bytes + self.save_bytes)
            return function(*args, resident_bytes=capacity,
                retained=capture_bytes + retained + _frame_retained, **kwargs)
        check()
        self.candidate_store = store.scoped(None, bounds=self.bounds,
            operator_candidate_id=operator_candidate_id(candidate, bounds=self.bounds))
        delta = self.persist(store=self.candidate_store, partition_id=candidate['unit']['partition_id'],
            check_stop=check, frame_call=frame_call, assignment=assignment)
        if index_metadata_bytes is None:
            return delta
        from .operator_output_index import compact_output_descriptors
        from ..contracts.control_memory import json_memory
        def admit(size):
            check()
            if size > index_metadata_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Output index exceeds its original spool metadata window')
            frame_call(admit_workspace, size, self.bounds)
        admit(4096 + 6 * json_memory((previous, delta), maximum=index_metadata_bytes))
        merged = merge_operator_output_deltas(previous, delta, unit_id=self.unit_id, bounds=self.bounds)
        return compact_output_descriptors(merged, unit_id=self.unit_id, store=self.candidate_store,
            bounds=self.bounds, admit=admit, check=check)

    def close(self):
        """Keep the frozen originals until every physical save root exits."""
        if not self.closed:
            if self.writer is not None:
                self.writer.close()
                self.writer = None
            if self.candidate_store is not None:
                self.candidate_store.close()
                self.candidate_store = None
            self.rows = ()
            self.spool_previous = ()
            if self.holding is not None:
                self.holding.clear()
                self.holding = None
            self.owner = self.saved = None
            self.streams = {}
            self.frame_blocks = {}
            self.closed = True
