"""Bounded original outputs between one unit's independent asynchronous saves.

09 owns the live and frozen Record roots. 14 writes only in the existing saver;
11 still owns route/range semantics and 15 alone confirms recoverable coverage.
"""
from dataclasses import asdict
from types import MappingProxyType

from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    decode_operator_output, operator_segment_id, operator_stream_id,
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
                 workspace=None, next_positions=None):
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
        self.next_positions = positions
        self.rows, self.streams = [], {}
        self.holding = _SpoolHolding(bounds, workspace)
        self.metadata = 256
        self.generation = 0
        self.closed = False

    @property
    def retained_bytes(self):
        """Live descriptors; native parents remain in the original shared meter."""
        return 0 if self.closed else self.holding.physical_size + self.metadata

    def append(self, record, *, streams):
        """Retain a full routed output before any consumer can receive it."""
        if self.closed:
            raise DataflowError('FENCED', 'Operator output owner is closed')
        if len(self.rows) >= self.max_rows:
            raise DataflowError('CAPACITY_PENDING', 'Operator output awaits its independent save', retryable=True)
        if not isinstance(streams, (tuple, list)) or not 1 <= len(streams) <= self.bounds.max_edges:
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
        if len(self.streams) + len(new_streams) > self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Operator route table exceeds its original bound')
        metadata = self.metadata + 256 + 96 * len(detached) + metadata_bytes(new_streams)
        size, update = self.holding.prepare(record)
        if size + metadata > self.memory_bytes:
            code = 'CAPACITY_PENDING' if self.rows else 'BUDGET_EXCEEDED'
            raise DataflowError(code, 'Original output exceeds its remaining independent save window',
                                retryable=bool(self.rows))
        self.frame_call(admit_workspace, max(0, self.holding.physical_growth(size, update))
                        + metadata - self.metadata, self.bounds)
        self.holding.commit(update)
        self.rows.append((port, position, record, tuple(detached)))
        self.streams.update(new_streams)
        self.metadata = metadata
        self.next_positions[port] = position + 1
        self.generation += 1
        return position

    def capture(self):
        """Create immutable delta references without changing the live owner."""
        if self.closed:
            raise DataflowError('FENCED', 'Closed output owner cannot capture')
        # The enclosing checkpoint capture has admitted its sealed peak.
        return FrozenOperatorOutputs(self, self.generation, tuple(self.rows),
                                     {key: dict(value) for key, value in self.streams.items()})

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
        self.generation += 1
        frozen.owner = None

    def close(self):
        """Drop original Record roots before reporting their physical release."""
        if not self.closed:
            self.rows.clear()
            self.holding.clear()
            self.streams.clear()
            self.metadata = 0
            self.closed = True


class FrozenOperatorOutputs:
    """One admitted delta; failed physical writers stay attached until close."""

    def __init__(self, owner, generation, rows, streams):
        self.owner, self.generation, self.rows = owner, generation, rows
        self.streams = MappingProxyType({key: MappingProxyType(value) for key, value in streams.items()})
        self.unit_id, self.bounds = owner.unit_id, owner.bounds
        self.holding = self.writer = None
        self.accepted = self.closed = False
        self.saved = None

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
                check_stop=check_stop, frame_call=frame_call, assignment=assignment)
            selections = {}
            primary = None
            try:
                physical_row = 0
                for row_port, ordinal, record, routes in self.rows:
                    if row_port != port:
                        continue
                    check_stop()
                    self.writer.append(ordinal, record)
                    for stream_id in routes:
                        selected, coverage = selections.setdefault(stream_id, ([], []))
                        for ranges, position in ((selected, physical_row), (coverage, ordinal)):
                            if ranges and ranges[-1][1] == position:
                                ranges[-1][1] += 1
                            else:
                                ranges.append([position, position + 1])
                    physical_row += 1
                reference = self.writer.seal(unit_id=self.unit_id, output_port=port)
                segment_id = operator_segment_id(self.writer.segment, bounds=self.bounds)
                for stream_id, (selection, coverage) in selections.items():
                    output.append(dict(stream=self.streams[stream_id], coverage=coverage, segments=[dict(
                        segment_id=segment_id, material=asdict(reference), selection=selection, coverage=coverage)]))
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

    def close(self):
        """Keep the frozen originals until every physical save root exits."""
        if not self.closed:
            if self.writer is not None:
                self.writer.close()
                self.writer = None
            self.rows = ()
            if self.holding is not None:
                self.holding.clear()
                self.holding = None
            self.owner = self.saved = None
            self.streams = {}
            self.closed = True
