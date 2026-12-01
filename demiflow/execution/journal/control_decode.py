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

    def _grow(self, amount):
        if not self._hold.grow(amount):
            raise DataflowError('BUDGET_EXCEEDED', 'Concurrent original control responses exhaust resident room')

    def reserve_raw(self, encoded_bytes):
        """Cover text, UTF-8 conversion and bounded shells before materializing."""
        if type(encoded_bytes) is not int or encoded_bytes < 0:
            raise DataflowError('INVALID_CONTRACT', 'Control raw size must be an exact nonnegative byte count')
        # SQLite returns Unicode: at most four bytes per source UTF-8 byte.
        # Its UTF-8 copy coexists with raw text and the original row tuple.
        self._grow(4096 + 6 * encoded_bytes)

    def decode(self, raw):
        """Admit the actual lexical structure before constructing a JSON tree."""
        if type(raw) not in (str, bytes):
            raise DataflowError('INVALID_CONTRACT', 'Control decoder requires an original JSON value')
        encoded = raw.encode('utf-8') if type(raw) is str else raw
        # Parsing, immutable reply reconstruction and JSON encoding coexist.
        # The raw/read conversion was separately reserved before its read.
        self._grow(3 * raw_workspace(encoded, typed=False))
        return json.loads(raw)
