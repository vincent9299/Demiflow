"""11's ordinary allocations, separate from public native body/layout facts.

This walks only this owner's validated body and metadata, never another
owner's accounting. Native bytes are excluded by their actual type; no old
retained total is subtracted from a differently defined native projection.
"""
import sys
from collections.abc import Mapping
from ..contracts.dataflow import BufferBlock, Record
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import metadata_structure_bound, record_material_resident_bytes


def ordinary_body_bytes(value, *, bounds):
    import numpy as np
    import pyarrow as pa
    from ..contracts.buffer_layout import BufferRowRef
    pending, seen, amount = [(value, 0)], set(), 0
    while pending:
        item, depth = pending.pop()
        if id(item) in seen: continue
        seen.add(id(item))
        if depth > bounds.max_depth or len(seen) > 4 * bounds.max_nodes * max(1, bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Peer ordinary body exceeds original structural bounds')
        if type(item) is BufferBlock:
            # Its native query descriptor is a distinct frozen layout. This
            # original object/descriptor still lives with the stored body.
            amount += 256 + metadata_structure_bound(item.layout) + 192 * len(item.buffers)
            # describe_buffer_block retains original Record/container roots.
            # They can contain ordinary values absent from the native layout.
            # Traverse only public supported value types, never opaque owner
            # internals belonging to another module's lifetime/account.
            owner = item.owner
            if (type(owner) in (tuple, list, Record, BufferBlock, BufferRowRef, np.ndarray, bytes, memoryview)
                    or isinstance(owner, Mapping)):
                pending.append((owner, depth + 1))
        elif type(item) is BufferRowRef:
            amount += 256
            pending.append((item.block, depth + 1))
        elif type(item) is Record:
            amount += 256 + record_material_resident_bytes(item)
            pending.append((item.inline, depth + 1))
        elif type(item) is np.ndarray:
            amount += sys.getsizeof(item) - (item.nbytes if item.flags.owndata else 0)
            if type(item.base) in (np.ndarray, bytes, bytearray, memoryview):
                pending.append((item.base, depth + 1))
            if not item.flags.c_contiguous:
                parent = item
                while type(parent.base) is np.ndarray: parent = parent.base
                # A strided record has no native transport descriptor. Its
                # actual retained allocation therefore belongs in residual.
                amount += parent.nbytes
        elif isinstance(item, (pa.Array, pa.ChunkedArray, pa.RecordBatch)):
            # Arrow's __sizeof__ includes payload; wrappers are original
            # bounded native holders, while public facts carry the buffers.
            amount += 256
            if isinstance(item, pa.ChunkedArray): amount += 256 * len(item.chunks)
        elif type(item) in (bytes, bytearray):
            amount += sys.getsizeof(item) - len(item)
        elif type(item) is memoryview:
            amount += sys.getsizeof(item)
            if type(item.obj) in (np.ndarray, bytes, bytearray, memoryview):
                pending.append((item.obj, depth + 1))
        elif isinstance(item, Mapping):
            amount += max(sys.getsizeof(item), 64 + 32 * len(item))
            pending.extend((child, depth + 1) for pair in item.items() for child in pair)
        elif type(item) in (tuple, list):
            amount += sys.getsizeof(item)
            pending.extend((child, depth + 1) for child in item)
        else:
            amount += sys.getsizeof(item)
        if amount > bounds.max_resident_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Peer ordinary body exceeds original resident grant')
    return amount


def non_native_retained_bytes(peer, *, entries=None):
    """Called under the original peer lock at the snapshot's own revision."""
    amount = peer._snapshot_metadata_bytes + peer._query_bytes
    if peer.control is not None:
        amount += peer.control.charge
    if entries is None: entries = (*peer._buffers.values(), *peer._borrows.values())
    for entry in entries:
        if getattr(entry, 'cleanup_resident_bytes', 0) and not entry.closed:
            # Physical close owns these bytes outside the peer lock. Keep the
            # last complete entry charge without pinning the closing mapping.
            amount += entry.cleanup_resident_bytes
            continue
        body = entry.body if hasattr(entry, 'body') else entry.core
        # Original entry/index, views, reader/borrow holders and descriptors.
        amount += 512 + 192 * len(entry.views)
        amount += 256 * len(getattr(entry, 'readers', ()))
        amount += 256 * getattr(entry, 'roots', 0) + getattr(entry, 'exported_metadata', 0)
        if body is not None: amount += ordinary_body_bytes(body, bounds=peer._bounds)
        if entry.layout is not None: amount += metadata_structure_bound(entry.layout)
    for state in peer._allocations.values():
        amount += 512 + 256 * state.view_pins
        if state.body is None: amount += state.size  # An admitted in-progress allocation.
        if state.pending_layout is not None: amount += metadata_structure_bound(state.pending_layout)
    amount += sum(size + 256 for _, size in peer._receiving.values())
    # Transport probe descriptors own ordinary metadata, not native bodies.
    amount += sum(metadata_structure_bound(value) + 128 for value in peer._probes.values())
    if not 0 <= amount < 2**63:
        raise DataflowError('BUDGET_EXCEEDED', 'Peer residual exceeds int63')
    return amount


def borrow_cleanup_residency(entry, *, bounds):
    """Freeze a conservative scalar charge before physical cleanup starts."""
    from ..contracts.buffer_layout import retained_buffer_bytes
    from .dataflow_transport import _record_body_views
    amount = (512 + 192 * len(entry.views) + 256 * entry.roots + entry.exported_metadata
              + ordinary_body_bytes(entry.core, bounds=bounds))
    if entry.layout is not None:
        amount += metadata_structure_bound(entry.layout)
    if not entry.shared_backing:
        views = entry.views or (_record_body_views(entry.core) if type(entry.core) is tuple else ())
        amount += retained_buffer_bytes(tuple(views))
    return amount


def native_and_residual_bytes(holdings, residual):
    """Same-owner union for standalone admission before a snapshot escapes."""
    blocks, spans, opaque = {}, [], 0
    for _, facts in holdings:
        if facts.identity in blocks: continue
        blocks[facts.identity] = facts.layout_bytes
        if facts.body_charge:
            if facts.parent_spans: spans.extend(facts.parent_spans)
            else: opaque += facts.body_charge
    high = None
    amount = residual + sum(blocks.values()) + opaque
    for low, stop in sorted(spans):
        if high is None or stop > high:
            amount += stop - max(low, high if high is not None else low)
        high = stop if high is None else max(stop, high)
    return amount


def full_residency(peer, *, extra=None, after_published_release=False):
    """Complete original-window resident preflight without creating query pins."""
    from ..contracts.buffer_layout import retained_buffer_bytes, buffer_block_resident_charge, BufferRowRef
    from .dataflow_transport import _record_body_views
    entries = (() if after_published_release else tuple(peer._buffers.values())) + tuple(
        e for e in peer._borrows.values() if not (after_published_release and e.ready))
    if extra is not None: entries += (extra,)
    views = []
    for entry in entries:
        if getattr(entry, 'cleanup_resident_bytes', 0) and not entry.closed:
            continue  # Its unchanged closing charge is already in residual.
        if getattr(entry, 'shared_backing', False): continue
        body = entry.body if hasattr(entry, 'body') else entry.core
        if type(body) is BufferBlock and buffer_block_resident_charge(body) == 0: continue
        if entry.views: views.extend(entry.views)
        elif type(body) is tuple:
            records = tuple(r for r in body if not (type(r.inline) is BufferRowRef
                and buffer_block_resident_charge(r.inline.block) == 0))
            views.extend(_record_body_views(records))
    views.extend(memoryview(state.body) for state in peer._allocations.values() if state.body is not None)
    # Layouts belong to still-live query descriptors, including old external
    # pins retained after their original owner's retirement began.
    return non_native_retained_bytes(peer, entries=entries) + peer._snapshot_layout_bytes + retained_buffer_bytes(tuple(views))
