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
        entry.snapshot_pins += 1
        weakref.finalize(self, self._release, peer, entry, cost)

    @staticmethod
    def _release(peer, entry, cost):
        with peer._lock:
            entry.snapshot_pins -= 1
            peer._snapshot_bytes -= cost
            peer._holding_changed()
            peer._lock.notify_all()
        peer._wake()


def native_holdings(peer, *, bounds):
    """Pin bounded current native parents until the returned snapshot is discarded."""
    from ..contracts.buffer_layout import (NativeHoldingSnapshot, buffer_block_holding_facts,
        retained_buffer_bytes, _shared_backing_owner, buffer_block_resident_charge)
    from .dataflow_transport import _record_body_views

    if type(bounds) is not Bounds or any(getattr(bounds, f.name) > getattr(peer._bounds, f.name) for f in fields(bounds)):
        raise DataflowError('FENCED', 'Native holding query cannot enlarge its original limits')
    with peer._lock:
        count = len(peer._buffers) + len(peer._borrows) + len(peer._allocations)
        if count > min(65536, 3 * bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Native holding snapshot exceeds original entry budget')
        # Query shells and layout copies are admitted before pins escape. No
        # body is copied. 09 merges these spans inside the same FrameWorkspace.
        metadata = 1024 + 2048 * count
        metadata += sum(8 * metadata_structure_bound(entry.layout) for entry in
                        (*peer._buffers.values(), *peer._borrows.values()) if entry.layout is not None)
        admit_workspace(metadata, bounds, retained=peer._retained_cost())
        result = []
        def add(name, block, entry, *, shared=False, owner=None):
            pin = _SnapshotPin(peer, entry, buffer_block_holding_facts(block).layout_bytes + 512)
            owner = (pin, block.owner if owner is None else owner)
            if shared or buffer_block_resident_charge(block) == 0:
                owner = _shared_backing_owner(owner, backing_bytes=block.resident_bytes, buffers=block.buffers)
            value = BufferBlock(block.layout, block.buffers, owner, block.resident_bytes)
            # The original owner caches its stable descriptor while business
            # can still retain the body. Retirement drops this owner reference;
            # external snapshots then alone delay physical cleanup.
            entry.snapshot_value = value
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
            value = getattr(entry, 'snapshot_weak', None)
            value = None if value is None else value()
            if value is None:
                return False
            result.append((name, buffer_block_holding_facts(value)))
            return True
        for key, entry in peer._buffers.items():
            if cached('published:' + key, entry):
                continue
            if entry.retiring:
                raise DataflowError('CAPACITY_PENDING', 'Native publication awaits its original physical release pump')
            if type(entry.body) is BufferBlock:
                block = entry.body
            elif entry.format == 'buffer_views':
                block = BufferBlock(entry.layout, entry.views, entry, retained_buffer_bytes(entry.views))
            elif entry.format == 'records':
                if not _record_body_views(entry.body):
                    continue
                block = describe_buffer_block(entry.body, bounds=bounds)
            else:
                block = raw_block(entry.views, entry)
            add('published:' + key, block, entry)
        for key, entry in peer._borrows.items():
            if entry.closed:
                continue  # Only the ACK notification remains.
            if entry.draining:
                raise DataflowError('CAPACITY_PENDING', 'Native physical cleanup is still in progress')
            if cached('borrowed:' + key, entry):
                continue
            if entry.ready:
                raise DataflowError('CAPACITY_PENDING', 'Native borrow awaits its original physical release pump')
            if entry.format == 'buffer_views':
                block = BufferBlock(entry.layout, entry.views, entry, retained_buffer_bytes(entry.views))
            elif entry.format == 'records':
                if not _record_body_views(entry.core):
                    continue
                block = describe_buffer_block(entry.core, bounds=bounds)
            else:
                block = raw_block(entry.views, entry)
            add('borrowed:' + key, block, entry, shared=entry.shared_backing, owner=entry)
        for key, state in peer._allocations.items():
            name = 'allocation:' + key + ':' + str(state.native_generation)
            if state.body is not None and not cached(name, state):
                if state.ready:
                    raise DataflowError('CAPACITY_PENDING', 'Native allocation awaits its original release pump')
                add(name, raw_block((state.body,), state), state)
        return NativeHoldingSnapshot(peer._holding_revision, tuple(result))
