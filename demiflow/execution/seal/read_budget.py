"""One caller's remaining memory and deadline while authenticating a seal.

This is local accounting, not an allocation or a store capability. Closed DTO
and JSON measurements and decode admission remain owned by module 16.
"""
from contextlib import contextmanager
from dataclasses import replace
from math import isfinite
from time import monotonic
import json

from demiflow.execution.contracts.control_memory import owned_control_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import (
    _check_bounds, _measure_document, _no_duplicate_keys, _reject_constant,
    _scan_depth, decode_wire,
)
from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
from demiflow.execution.storage.reading import read_sealed_chunks


class SealReadBudget:
    """Keep original facts and returned plans charged during nested reads."""

    def __init__(self, bounds, *, deadline=None, max_carrier_bytes=None):
        _check_bounds(bounds)
        if deadline is not None and (type(deadline) not in (float, int) or not isfinite(deadline)):
            raise DataflowError('INVALID_CONTRACT', 'Seal read deadline must be finite')
        if max_carrier_bytes is not None and (type(max_carrier_bytes) is not int or max_carrier_bytes <= 0):
            raise DataflowError('INVALID_CONTRACT', 'Invalid carrier read budget')
        self.bounds = bounds
        self.deadline = deadline
        self.max_carrier_bytes = max_carrier_bytes
        self.retained = 0
        self.check()

    def check(self, extra=0):
        if self.deadline is not None and monotonic() >= self.deadline:
            raise DataflowError('BUDGET_EXCEEDED', 'Sealed plan read deadline exceeded')
        admit_workspace(extra, self.bounds,
                        resident_bytes=self.bounds.max_resident_bytes, retained=self.retained)

    def measure(self, value):
        self.check()
        return owned_control_memory(value, maximum=self.bounds.max_resident_bytes)

    def retain(self, value):
        amount = self.measure(value)
        self.check(amount)
        self.retained += amount

    @contextmanager
    def holding(self, value):
        before = self.retained
        self.retain(value)
        try:
            yield
        finally:
            self.retained = before

    def remaining_bounds(self):
        self.check()
        remaining = self.bounds.max_resident_bytes - self.retained
        if remaining <= 0:
            raise DataflowError('BUDGET_EXCEEDED', 'No remaining sealed plan read workspace')
        return replace(self.bounds, max_resident_bytes=remaining)

    def validate(self, callback, *args, **kwargs):
        # Identity projection, constructor validation and their encoded form
        # may coexist with the original closed values. Do not infer heap from
        # the carrier's byte length or from the store's private bounds.
        self.check(4 * self.measure((args, kwargs)))
        result = callback(*args, **kwargs)
        self.check()
        return result

    def read_bytes(self, store, ref, *, media_type, max_bytes):
        if self.max_carrier_bytes is not None:
            max_bytes = min(max_bytes, self.max_carrier_bytes)
        if ref.size_bytes > min(max_bytes, self.bounds.max_control_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Sealed carrier exceeds caller byte limit')
        # A public reader can yield the entire body. Account for that chunk,
        # the destination and the immutable return before starting any I/O.
        self.check(4096 + 3 * ref.size_bytes)
        buffer = bytearray(ref.size_bytes)
        chunks = read_sealed_chunks(store, ref, media_type=media_type, max_bytes=max_bytes)
        position = 0
        failure = None
        try:
            for chunk in chunks:
                self.check()
                end = position + len(chunk)
                if end > ref.size_bytes:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Sealed carrier exceeds its extent')
                buffer[position:end] = chunk
                position = end
                del chunk
            self.check()
            if position != ref.size_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'Sealed carrier has an incomplete extent')
            return bytes(buffer)
        except BaseException as exc:
            failure = exc
            raise
        finally:
            try:
                chunks.close()
            except BaseException as cleanup:
                if failure is None:
                    raise
                failure.add_note('Sealed carrier cleanup also failed: ' + str(cleanup))

    def read_wire(self, store, ref, *, media_type, type_name):
        raw = self.read_bytes(store, ref, media_type=media_type,
                              max_bytes=self.bounds.max_control_bytes)
        self.check()
        result = decode_wire(raw, type_name=type_name, bounds=self.bounds,
                             resident_bytes=self.bounds.max_resident_bytes,
                             retained=self.retained)
        self.check()
        return result

    def read_json(self, store, ref, *, media_type, max_bytes):
        raw = self.read_bytes(store, ref, media_type=media_type, max_bytes=max_bytes)
        # A program manifest is an original recovery document, not a runtime
        # wire frame. Its identity already has the recovery contract's depth
        # 32/node 65536 limits (document starts at depth zero). Applying the
        # graph/wire depth here rejects ordinary original callable identities.
        # Keep that original format limit; do not replace or enlarge Bounds.
        program = media_type in ('application/x-demiflow-program-v4',
                                 'application/x-demiflow-program-v3')
        _scan_depth(raw, 33 if program else self.bounds.max_depth)
        hooks = 72 * raw.count(b':') + 64 * raw.count(b'{')
        self.check(raw_workspace(raw, typed=False) + hooks)
        try:
            value = json.loads(raw, object_pairs_hook=_no_duplicate_keys,
                               parse_constant=_reject_constant)
        except (ValueError, UnicodeError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Sealed artifact is not strict JSON') from exc
        self.check(len(raw) + self.measure(value))
        if program:
            from demiflow.execution.contracts.recovery_contract import document
            document(value, min(max_bytes, self.bounds.max_control_bytes))
        else:
            _measure_document(value, self.bounds)
        self.check()
        return value
