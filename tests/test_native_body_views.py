from dataclasses import replace

import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import describe_buffer_block, restore_buffer_block
from demiflow.execution.contracts.buffer_layout import retained_buffer_bytes
from demiflow.execution.exchange.dataflow_transport import _record_body_views
from test_d11_transports import bounds, record


def test_many_native_rows_enumerate_each_block_once_and_charge_complete_parent(bounds):
    parent = np.arange(4096)
    source = tuple(replace(record({'array': parent[index:index + 1]}), sequence=index)
                   for index in range(32))
    block = describe_buffer_block(source, bounds=bounds)
    # Record construction detaches mutable arrays. Rebind the admitted views
    # to actual slices of one original parent, as a native source does.
    block = replace(block, buffers=tuple(memoryview(parent).cast('B')[i * 8:(i + 1) * 8].toreadonly()
        for i in range(32)), owner=parent, resident_bytes=parent.nbytes)
    rows = restore_buffer_block(block.layout, block.buffers, owner=block.owner, bounds=bounds)
    views = _record_body_views(rows)
    # The rows share one block, including buffers of rows not yet consumed.
    # Enumeration must stay proportional to buffers, not rows times buffers.
    assert len(views) == len(rows[0].inline.block.buffers)
    assert retained_buffer_bytes(views) == parent.nbytes
    assert retained_buffer_bytes(_record_body_views(rows[-1:])) == parent.nbytes


@pytest.mark.parametrize('shared_parent', [False, True])
def test_distinct_blocks_with_same_owner_keep_all_original_ranges(bounds, shared_parent):
    first = np.arange(4096)
    second = first if shared_parent else np.arange(2048)
    owner = object()
    rows = []
    for value in (first[-2:], second[:2]):
        block = describe_buffer_block((record({'array': value}),), bounds=bounds)
        block = replace(block, buffers=(memoryview(value).cast('B').toreadonly(),), owner=owner,
                        resident_bytes=retained_buffer_bytes((memoryview(value),)))
        rows.extend(restore_buffer_block(block.layout, block.buffers, owner=owner, bounds=bounds))
    assert rows[0].inline.block is not rows[1].inline.block
    views = _record_body_views(tuple(rows) * 32)
    assert len(views) == sum(len(row.inline.block.buffers) for row in rows)
    assert retained_buffer_bytes(views) == first.nbytes + (0 if shared_parent else second.nbytes)
