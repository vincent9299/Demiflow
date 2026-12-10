"""Original typed Record fixture without a retired execution API import."""
from hashlib import sha256

from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.record_codec import row_bytes


def record(row, bounds, *, materials=(), position=None):
    return Record(sha256(b'id').hexdigest(), position or {}, None, row,
                  row_bytes(row, max_bytes=bounds.max_row_bytes), 0,
                  material_refs=materials)
