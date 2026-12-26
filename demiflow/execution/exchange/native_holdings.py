"""Short lived pins of 11's original native allocations and transport borrows."""
from dataclasses import fields
import weakref

from ..contracts.dataflow import Bounds, BufferBlock, describe_buffer_block
from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace, metadata_structure_bound


class _SnapshotPin:
    """A query pin delays only physical cleanup, never a business ACK."""
    def __init__(self, peer, entry, cost):
        peer._reserve_bytes(cost)
        peer._snapshot_bytes += cost
        peer._snapshot_metadata_bytes += 512
        peer._snapshot_layout_bytes += cost - 512
        entry.snapshot_pins += 1
        peer._holding_changed()
        weakref.finalize(self, self._release, peer, entry, cost)

    @staticmethod
    def _release(peer, entry, cost):
        release_or_defer(peer, _apply_release, entry, cost)


def _apply_release(peer, entry, cost):
    if entry is None:
        peer._query_bytes -= cost
    else:
        entry.snapshot_pins -= 1
        peer._snapshot_bytes -= cost
        peer._snapshot_metadata_bytes -= 512
        peer._snapshot_layout_bytes -= cost - 512


def release_or_defer(peer, apply, *args):
    """Finalize bounded owner metadata under the peer lock, never the body or ACK."""
    # A finalizer can run while 09 holds its codec-account lock. The peer's
    # synchronous accounting callback takes that lock in the other direction.
    # Never wait here. A contended release stays fully charged to its original
    # owner until this peer's existing release pump applies it.
    if not peer._lock.acquire(blocking=False):
        peer._native_releases.put((apply, args))
        peer._wake()
        return
    try:
        apply(peer, *args)
        peer._holding_changed()
        peer._lock.notify_all()
    finally:
        peer._lock.release()
    peer._wake()


def drain_native_releases(peer):
    """Apply owner changes under the original peer lock; release no body."""
    changed = False
    # Only the locked owner consumes; finalizers only append. Queue entries
    # replace the finalized owner's already charged descriptor, not a new hold.
    while not peer._native_releases.empty():
        apply, args = peer._native_releases.get_nowait()
        apply(peer, *args)
        changed = True
    return changed


def native_holdings(peer, *, bounds, query=True):
    """Pin bounded current native parents until the returned snapshot is discarded."""
    from ..contracts.buffer_layout import (NativeHoldingSnapshot, buffer_block_holding_facts,
        retained_buffer_bytes, _shared_backing_owner, buffer_block_resident_charge)
    from .dataflow_transport import _record_body_views

    if type(bounds) is not Bounds or any(getattr(bounds, f.name) > getattr(peer._bounds, f.name) for f in fields(bounds)):
        raise DataflowError('FENCED', 'Native holding query cannot enlarge its original limits')
    with peer._lock:
        peer._drain_native_releases()
        previous = None if peer._query_snapshot is None else peer._query_snapshot()
        if query and previous is not None and previous.revision == peer._holding_revision:
            from .peer_residual import native_and_residual_bytes
            if native_and_residual_bytes(previous.holdings, previous.non_native_retained_bytes) > bounds.max_resident_bytes:
                raise DataflowError('CAPACITY_PENDING', 'Native query exceeds its original reduced resident grant')
            return previous
        previous = None
        count = len(peer._buffers) + len(peer._borrows) + len(peer._allocations)
        if count > min(65536, 3 * bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Native holding snapshot exceeds original entry budget')
        # Query shells and layout copies are admitted before pins escape. No
        # body is copied. 09 merges these spans inside the same FrameWorkspace.
        metadata = 1024 + 2048 * count
        admit_workspace(metadata, bounds)
        # Cached BufferBlocks already own their frozen layout. Hold the exact
        # objects through this query so the sizing proof and construction use
        # the same cache entries, even if another external pin disappears.
        cached_values = {}
        for entry in (*peer._buffers.values(), *peer._borrows.values(), *peer._allocations.values()):
            previous = getattr(entry, 'snapshot_weak', None)
            previous = None if previous is None else previous()
            if previous is not None:
                cached_values[id(entry)] = previous
        metadata += sum(8 * metadata_structure_bound(entry.layout) for entry in
                        (*peer._buffers.values(), *peer._borrows.values())
                        if entry.layout is not None and id(entry) not in cached_values)
        from .peer_residual import full_residency
        if metadata + full_residency(peer) > bounds.max_resident_bytes:
            raise DataflowError('CAPACITY_PENDING', 'Native query workspace exceeds original resident grant')
        # Existing bodies are already represented by the owner's native
        # account. The codec hook admits only this new ordinary workspace.
        admit_workspace(metadata, bounds)
        result = []
        def add(name, block, entry, *, shared=False, owner=None, transient=False, cache=True):
            if transient:
                if shared:
                    owner = _shared_backing_owner(owner, backing_bytes=block.resident_bytes, buffers=block.buffers)
                    block = BufferBlock(block.layout, block.buffers, owner, block.resident_bytes)
                result.append((name, buffer_block_holding_facts(block)))
                return
            pin = _SnapshotPin(peer, entry, buffer_block_holding_facts(block).layout_bytes + 512)
            owner = (pin, block.owner if owner is None else owner)
            if shared or buffer_block_resident_charge(block) == 0:
                owner = _shared_backing_owner(owner, backing_bytes=block.resident_bytes, buffers=block.buffers)
            value = BufferBlock(block.layout, block.buffers, owner, block.resident_bytes)
            # The original owner caches its stable descriptor while business
            # can still retain the body. Retirement drops this owner reference;
            # external snapshots then alone delay physical cleanup.
            if cache: entry.snapshot_value = value
            entry.snapshot_weak = weakref.ref(value)
            result.append((name, buffer_block_holding_facts(value)))
        def raw_block(views, owner):
            views = tuple(memoryview(v).toreadonly() for v in views)
            values = [dict(kind='bytes', buffer_index=i, offset=0, length=v.nbytes) for i,v in enumerate(views)]
            values.append(dict(kind='mapping', fields=[[str(i),i] for i in range(len(views))]))
            layout = dict(schema='demiflow.buffer_layout.v1', records=[dict(value_index=len(views))],
                values=values, buffers=[dict(length=v.nbytes, alignment=1) for v in views])
            return BufferBlock(layout, views, owner, retained_buffer_bytes(views))
        def cached(name, entry):
            value = cached_values.get(id(entry))
            if value is None:
                return False
            result.append((name, buffer_block_holding_facts(value)))
            return True
        for key, entry in peer._buffers.items():
            if cached('published:' + key, entry):
                continue
            if entry.retiring and query:
                raise DataflowError('CAPACITY_PENDING', 'Native publication awaits its original physical release pump')
            if type(entry.body) is BufferBlock:
                block = entry.body
            elif entry.format == 'buffer_views':
                block = BufferBlock(entry.layout, entry.views, entry, retained_buffer_bytes(entry.views))
            elif entry.format == 'records':
                views = _record_body_views(entry.body)
                if not views:
                    continue
                block = describe_buffer_block(entry.body, bounds=bounds)
                if block is None:
                    # A mixed typed row can use the ordinary record codec
                    # while still owning native bytes. Describe those actual
                    # parents only; residual accounting keeps its containers.
                    block = raw_block(views, entry)
            else:
                block = raw_block(entry.views, entry)
            add('published:' + key, block, entry, transient=entry.retiring)
        for key, entry in peer._borrows.items():
            if entry.closed:
                continue  # Only the ACK notification remains.
            if entry.cleanup_resident_bytes:
                if query:
                    raise DataflowError('CAPACITY_PENDING', 'Native physical cleanup is still in progress')
                continue  # The original scalar closing charge remains in residual.
            if cached('borrowed:' + key, entry):
                continue
            if entry.ready and query:
                raise DataflowError('CAPACITY_PENDING', 'Native borrow awaits its original physical release pump')
            if entry.format == 'buffer_views':
                block = BufferBlock(entry.layout, entry.views, entry, retained_buffer_bytes(entry.views))
            elif entry.format == 'records':
                views = _record_body_views(entry.core)
                if not views:
                    continue
                block = describe_buffer_block(entry.core, bounds=bounds)
                if block is None:
                    block = raw_block(views, entry)
            else:
                block = raw_block(entry.views, entry)
            add('borrowed:' + key, block, entry, shared=entry.shared_backing, owner=entry, transient=entry.ready)
        for key, state in peer._allocations.items():
            name = 'allocation:' + key + ':' + str(state.native_generation)
            if state.body is not None and not cached(name, state):
                add(name, raw_block((state.body,), state), state,
                    transient=state.ready and not query, cache=not state.ready)
        from .peer_residual import non_native_retained_bytes, native_and_residual_bytes
        # Account callbacks are synchronous borrowed projections: their shells
        # are admitted workspace, and must not be retained by the callback.
        # Public queries own persistent shells until that actual DTO dies.
        cost = 512 + sum(256 + 64 * len(f.parent_spans) for _, f in result) if query else 0
        residual = non_native_retained_bytes(peer) + cost
        if native_and_residual_bytes(result, residual) > bounds.max_resident_bytes:
            raise DataflowError('CAPACITY_PENDING', 'Complete native holding awaits original resident capacity')
        if query:
            peer._query_bytes += cost
            peer._holding_changed()
        try:
            snapshot = NativeHoldingSnapshot(peer._holding_revision, tuple(result), non_native_retained_bytes=residual)
            if query: weakref.finalize(snapshot, _release_query, peer, cost)
        except BaseException:
            if query:
                peer._query_bytes -= cost
                peer._holding_changed()
            raise
        if query:
            if peer._native_account is not None:
                peer._native_account(peer, snapshot)
                peer._native_dirty = False
            # A refused proposal may remain in an exception traceback. It
            # cannot become a reusable, implicitly admitted public query.
            peer._query_snapshot = weakref.ref(snapshot)
        return snapshot


def _release_query(peer, cost):
    release_or_defer(peer, _apply_release, None, cost)
