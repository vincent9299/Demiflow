"""Internal bounded JSON value construction shared by neutral contracts."""
from types import SimpleNamespace

from .dataflow_errors import DataflowError


def limits(bounds=None):
    return bounds if bounds is not None else SimpleNamespace(max_control_bytes=1 << 20,
        max_resident_bytes=256 << 20, max_depth=32, max_nodes=16384,
        max_edges=16384, max_partitions=16384, max_pending_events=16384)


def measured(value, *, bounds=None):
    from .dataflow_codec import _Projection
    bounds = limits(bounds)
    proof = _Projection(bounds, emit=False, exact_only=True)
    proof.json(value, 1)
    resident = 2048 * proof.nodes + 8 * proof.size
    peak = 6 * resident + 4 * proof.size
    if peak >= 2**63 or peak > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Contract copy/encode/decode peak exceeds its original workspace')
    return dict(encoded_bytes=proof.size, resident_bytes=resident, peak_bytes=peak)


def copied(value, *, bounds=None):
    from .dataflow_codec import _Projection
    measured(value, bounds=bounds)
    return _Projection(limits(bounds), emit=True, exact_only=True).json(value, 1)


def encoded(value, *, bounds):
    from .recovery_contract import document
    measured(value, bounds=bounds)
    return document(copied(value, bounds=bounds), maximum=bounds.max_control_bytes)


def decoded(raw, *, bounds):
    from .dataflow_codec import _decode_control_document
    return _decode_control_document(raw, bounds=bounds, resident_bytes=bounds.max_resident_bytes)
