"""Internal bounded JSON value construction shared by neutral contracts."""
from .dataflow_errors import DataflowError


def limits(bounds=None):
    if bounds is not None:return bounds
    from .dataflow import Bounds
    # Default DTO shape admission only; never an execution or IO allowance.
    return Bounds(max_control_bytes=1<<20,max_resident_bytes=256<<20,max_depth=32,
        max_nodes=16384,max_edges=16384,max_partitions=16384,max_pending_events=16384,
        max_row_bytes=1<<20,max_batch_bytes=1<<20,max_spill_bytes=1<<20,
        max_state_bytes=1<<20,max_open_files=32,max_output_rows=16384,timeout_ms=1)


def measured(value, *, bounds=None):
    from .dataflow_codec import _Projection
    bounds = limits(bounds)
    proof = _Projection(bounds, emit=False, exact_only=True)
    proof.json(value, 1)
    from .completion_bounds import control_value_format_bound
    value = control_value_format_bound(encoded_bytes=proof.size, nodes=proof.nodes)
    if value is None or value.peak_bytes > bounds.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Contract copy/encode/decode peak exceeds its original workspace')
    return dict(encoded_bytes=proof.size, resident_bytes=value.decoded_resident_bytes, peak_bytes=value.peak_bytes)


def copied(value, *, bounds=None):
    from .dataflow_codec import _Projection
    measured(value, bounds=bounds)
    return _Projection(limits(bounds), emit=True, exact_only=True).json(value, 1)


def encoded(value, *, bounds):
    from .recovery_contract import document
    # copied already proves the complete original resident/encode peak.
    # document still checks the detached canonical tree before encoding.
    return document(copied(value, bounds=bounds), maximum=bounds.max_control_bytes)


def decoded(raw, *, bounds):
    from .dataflow_codec import _decode_control_document
    return _decode_control_document(raw, bounds=bounds, resident_bytes=bounds.max_resident_bytes)


def copied_metadata(value, *, bounds=None):
    """Copy closed metadata while sharing its already immutable scalar leaves.

    The projection and freeze rebuild containers, not strings/integers. Count
    the original graph once and four worst-case container trees (projection,
    freeze, validation and its nested DTO shells). Shared containers are counted
    at every occurrence because a copied alias is a distinct container. This
    path performs neither byte serialization nor parsing.
    """
    from .dataflow_codec import _Projection
    from .control_memory import owned_control_memory
    from types import MappingProxyType
    import sys
    b=limits(bounds)
    shape=_Projection(b,emit=False,exact_only=True);shape.json(value,1)
    original=owned_control_memory(value,maximum=b.max_resident_bytes,unique=True)
    containers=0
    def visit(item):
        nonlocal containers
        if type(item) in (dict,MappingProxyType,list,tuple):
            containers+=max(sys.getsizeof(item),256+128*len(item))
            if original+4*containers+1024*(b.max_depth+1)>b.max_resident_bytes:
                raise DataflowError('BUDGET_EXCEEDED','Metadata copy exceeds its original resident workspace')
            children=item.values() if type(item) in (dict,MappingProxyType) else item
            for child in children:visit(child)
    try:visit(value)
    finally:visit=None
    if original+4*containers+1024*(b.max_depth+1)>b.max_resident_bytes:
        raise DataflowError('BUDGET_EXCEEDED','Metadata copy exceeds its original resident workspace')
    return _Projection(b,emit=True,exact_only=True).json(value,1)
