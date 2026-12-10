"""Exact logical input progress at one operator's own semantic safe points."""
from bisect import bisect_right
from dataclasses import dataclass

from demiflow.resources.contracts import is_plain_mapping

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    decode_operator_inputs, decode_operator_input_tokens, decode_operator_unit,
    merge_operator_ranges, operator_input_progress_bound, operator_ranges_difference,
    operator_stream_id,
)


@dataclass(frozen=True)
class _Admission:
    token: tuple
    stream: object
    input_port: str
    represented: tuple


class OperatorInputProgress:
    """Keep input receipt distinct from absorption and actual completion.

    09 calls ``begin`` before advancing the original input iterator and
    ``absorbed`` only when that iterator reaches its legal end. Capture uses
    10's exact pending tokens. A received input still in a continuation cannot
    appear in a saved boundary. The caller holds this unit's mutation lock;
    this object never locks a neighboring operator or inspects business data.

    ``admit`` must charge the supplied finite metadata peak on the original
    Worker workspace before construction. Its hold lasts for this object's
    lifetime; captures additionally belong to the original Saver workspace.
    """

    def __init__(self, unit, *, bounds, max_streams, max_ranges, max_pending, admit, initial=(),
                 progress_revision=0):
        proof = operator_input_progress_bound(streams=max_streams, ranges=max_ranges,
                                              pending=max_pending, bounds=bounds, revision=progress_revision)
        admit(proof.peak_bytes)
        self.unit, self.bounds = decode_operator_unit(unit, bounds=bounds), bounds
        self.max_streams, self.max_ranges, self.max_pending = max_streams, max_ranges, max_pending
        self.reserved_bytes = proof.peak_bytes
        self._streams = {}
        self._ranges = 0
        self.active = None
        self._closed = False
        # Check member counts before copying a restored image into this
        # unit's smaller sealed subwindow. Outer 16 bounds are not enough.
        if not isinstance(initial, (tuple, list)) or len(initial) > max_streams:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored input streams exceed this original unit')
        counts = [0, 0, 0]
        for item in initial:
            if not is_plain_mapping(item):
                raise DataflowError('INVALID_CONTRACT', 'Restored input progress requires closed original values')
            for index, key in enumerate(('represented', 'completed', 'pending')):
                value = item.get(key)
                if not isinstance(value, (tuple, list)):
                    raise DataflowError('INVALID_CONTRACT', 'Restored input range requires an array')
                counts[index] += len(value)
        if counts[0] > max_ranges or counts[1] > max_ranges + max_pending or counts[2] > max_pending:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored ranges exceed this unit metadata proof')
        inputs = decode_operator_inputs(initial, unit=self.unit, bounds=bounds)
        if sum(end - start for item in inputs for start, end in item['pending']) > max_pending:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored pending membership exceeds this unit proof')
        for item in inputs:
            key = operator_stream_id(item['stream'])
            if key in self._streams:
                raise DataflowError('FENCED', 'One original stream cannot enter two input ports')
            self._streams[key] = item['stream'], item['input_port'], item['represented']
            self._ranges += len(item['represented'])

    @property
    def safe(self):
        """Whether the original input continuation has actually reached its end."""
        return not self._closed and self.active is None

    def close(self):
        """Drop local progress after its caller has stopped the original work.

        This confirms no input and returns no grant. 09 releases the original
        fixed metadata hold only after all corresponding work owners close.
        """
        self._streams.clear()
        self._ranges = 0
        self.active = None
        self._closed = True

    def represented_prefix(self, stream, input_port):
        """Read the exact absorbed prefix for an ordered original finite input.

        Pending calls already belong to the restored kernel and remain in
        this prefix. This query neither completes them nor admits new input.
        """
        if self._closed:
            raise DataflowError('FENCED', 'Closed operator progress cannot restore finite input')
        value = self._streams.get(operator_stream_id(stream))
        if value is None:
            return 0
        original, port, represented = value
        if original != stream or port != input_port:
            raise DataflowError('FENCED', 'Finite input changed its original stream or port')
        if not represented:
            return 0
        if len(represented) != 1 or represented[0][0] != 0:
            raise DataflowError('FENCED', 'Ordered finite input lacks a contiguous represented prefix')
        return represented[0][1]

    def begin(self, stream, input_port, ordinal):
        """Admit an exact input before kernel mutation, without marking it done."""
        if self._closed:
            raise DataflowError('FENCED', 'Closed operator progress cannot admit another input')
        key = operator_stream_id(stream)
        token, = decode_operator_input_tokens(((key, ordinal),), bounds=self.bounds)
        if self.active is not None:
            if (self.active.token, self.active.input_port, self.active.stream) == (token, input_port, stream):
                return self.active
            raise DataflowError('CAPACITY_PENDING', 'Original operator input still has a live continuation', retryable=True)
        previous = self._streams.get(key)
        if previous is None:
            if len(self._streams) >= self.max_streams:
                raise DataflowError('BUDGET_EXCEEDED', 'Input streams exceed this unit metadata proof')
            value, = decode_operator_inputs([dict(stream=thaw_json(stream), input_port=input_port,
                represented=[[ordinal, ordinal + 1]], completed=[[ordinal, ordinal + 1]], pending=[])],
                unit=self.unit, bounds=self.bounds)
            stream, represented = value['stream'], ()
        else:
            original, port, represented = previous
            if original != stream or port != input_port:
                raise DataflowError('FENCED', 'Input changed its original stream or port')
            stream = original
        # Merge a singleton without enumerating preceding rows or gaps. The
        # fixed proof covers this prospective tuple beside the original one.
        index = bisect_right(represented, (ordinal, 2**63))
        left = index > 0 and represented[index - 1][1] == ordinal
        right = index < len(represented) and represented[index][0] == ordinal + 1
        if index > 0 and represented[index - 1][1] > ordinal:
            raise DataflowError('FENCED', 'Original input was already absorbed by this operator')
        size = self._ranges + 1 - int(left) - int(right)
        if size > self.max_ranges:
            raise DataflowError('BUDGET_EXCEEDED', 'Input range fragmentation exceeds this unit metadata proof')
        start = represented[index - 1][0] if left else ordinal
        end = represented[index][1] if right else ordinal + 1
        represented = represented[:index - int(left)] + ((start, end),) + represented[index + int(right):]
        self.active = _Admission(token, stream, input_port, represented)
        return self.active

    def absorbed(self, admission):
        """Advance represented input only after its original iterator ends."""
        if admission is not self.active or admission is None:
            raise DataflowError('FENCED', 'Input absorption requires its exact original continuation')
        key = admission.token[0]
        old = self._streams.get(key)
        self._ranges += len(admission.represented) - (0 if old is None else len(old[2]))
        self._streams[key] = admission.stream, admission.input_port, admission.represented
        self.active = None

    def represented_streams(self):
        """Borrow immutable absorbed ranges while the caller holds this unit lock.

        This is a local scheduling hint, not a capture or durable receipt.
        Pending invocation membership remains part of the real capture path.
        """
        for stream, port, represented in self._streams.values():
            yield stream, represented

    def capture(self, pending_tokens):
        """Partition absorbed positions using actual pending batch/call facts."""
        if self._closed:
            raise DataflowError('FENCED', 'Closed operator progress cannot capture a new version')
        if self.active is not None:
            raise DataflowError('CAPACITY_PENDING', 'Cannot capture a partially advanced input continuation', retryable=True)
        if not isinstance(pending_tokens, (tuple, list)) or len(pending_tokens) > self.max_pending:
            raise DataflowError('BUDGET_EXCEEDED', 'Pending input membership exceeds this unit proof')
        tokens = decode_operator_input_tokens(pending_tokens, bounds=self.bounds)
        pending = {}
        for key, ordinal in tokens:
            original = self._streams.get(key)
            if original is None:
                raise DataflowError('FENCED', 'Pending kernel input has no original represented stream')
            ranges = original[2]
            index = bisect_right(ranges, (ordinal, 2**63))
            if not index or ranges[index - 1][1] <= ordinal:
                raise DataflowError('FENCED', 'Pending kernel input was not absorbed by this operator')
            pending.setdefault(key, []).append([ordinal, ordinal + 1])
        result = []
        for key, (stream, port, represented) in sorted(self._streams.items()):
            waiting = merge_operator_ranges(pending.get(key, ()), bounds=self.bounds)
            completed = operator_ranges_difference(represented, waiting, bounds=self.bounds)
            result.append(dict(stream=stream, input_port=port, represented=represented,
                               completed=completed, pending=waiting))
        return decode_operator_inputs(result, unit=self.unit, bounds=self.bounds)

    def absorb_finite(self, stream, input_port, count):
        """Record a whole original borrowed port already installed in state.

        A finite owner retains the authenticated immutable input in its image;
        its algorithm need not have emitted all outputs yet. No row enumeration
        or remote acknowledgement is needed. The caller owns the local lock.
        """
        if not self.safe:
            raise DataflowError('FENCED', 'Finite absorption requires its original safe input boundary')
        if type(count) is not int or not 0 <= count < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Finite absorption requires its exact input row count')
        key = operator_stream_id(stream)
        previous = self._streams.get(key)
        ranges = () if not count else ((0, count),)
        if previous is not None:
            if previous != (stream, input_port, ranges):
                raise DataflowError('FENCED', 'Finite absorption changed its already represented original port')
            return
        if not count:
            return
        if len(self._streams) >= self.max_streams or self._ranges >= self.max_ranges:
            raise DataflowError('BUDGET_EXCEEDED', 'Finite input exceeds this original progress window')
        value, = decode_operator_inputs([dict(stream=thaw_json(stream), input_port=input_port,
            represented=ranges, completed=ranges, pending=())], unit=self.unit, bounds=self.bounds)
        self._streams[key] = value['stream'], input_port, value['represented']
        self._ranges += 1
