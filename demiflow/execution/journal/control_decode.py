"""Narrow decode port for a dispatch's already owned control reservation."""
import json

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import raw_workspace


class ControlDecode:
    """Charge raw SQL/artifact values and decoded copies on the original hold.

    Domain readers receive only this port, not the scheduler account or any
    authority. Raw text is admitted before the SELECT returns it to Python.
    Decoded business responses are held through the original reply ACK.
    """
    def __init__(self, hold):
        self._hold = hold
        self._frame_peak = 0

    def _grow(self, amount):
        if not self._hold.grow(amount):
            raise DataflowError('BUDGET_EXCEEDED', 'Concurrent original control responses exhaust resident room')

    def admit_value(self, value):
        """Admit bounded JSON output copies before validation and encoding."""
        from demiflow.execution.contracts.control_memory import json_memory
        size = json_memory(value, maximum=self._hold._budget.capacities[self._hold.lane])
        self._grow(3 * size)

    def reserve_raw(self, encoded_bytes):
        """Cover text, UTF-8 conversion and bounded shells before materializing."""
        if type(encoded_bytes) is not int or encoded_bytes < 0:
            raise DataflowError('INVALID_CONTRACT', 'Control raw size must be an exact nonnegative byte count')
        # SQLite returns Unicode: at most four bytes per source UTF-8 byte.
        # Its UTF-8 copy coexists with raw text and the original row tuple.
        self._grow(4096 + 6 * encoded_bytes)

    def decode(self, raw, *, object_pairs_hook=None):
        """Admit the actual lexical structure before constructing a JSON tree."""
        if type(raw) not in (str, bytes):
            raise DataflowError('INVALID_CONTRACT', 'Control decoder requires an original JSON value')
        encoded = raw.encode('utf-8') if type(raw) is str else raw
        # Parsing, immutable reply reconstruction and JSON encoding coexist.
        # The raw/read conversion was separately reserved before its read.
        self._grow(3 * raw_workspace(encoded, typed=False))
        return json.loads(raw, object_pairs_hook=object_pairs_hook)

    def decode_wire(self, raw, *, type_name, bounds):
        """Keep an original closed DTO's parse/reconstruction on this same hold."""
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        self._grow(3 * raw_workspace(raw, typed=False))
        return decode_wire(raw, type_name=type_name, bounds=bounds)

    def frame_call(self, function, *args, retained=0, _frame_retained=0, **kwargs):
        """Borrow the existing metadata codec's before-allocation hook.

        The existing reader supplies its simultaneously retained metadata and
        actual next workspace. Only the maximum coexisting workspace is held;
        sequential segment validation does not accumulate the entire dataset.
        The codec's native_basis is already included in peak. This control
        hold has no native-union account, so it charges the complete peak.
        """
        from demiflow.execution.contracts.record_codec import codec_workspace_scope
        def admit(peak, retained, maximum, *, native_basis):
            if peak > self._frame_peak:
                self._grow(peak - self._frame_peak)
                self._frame_peak = peak
        with codec_workspace_scope(admit):
            return function(*args, resident_bytes=self._hold._budget.capacities[self._hold.lane],
                            retained=retained + max(0, _frame_retained), **kwargs)
