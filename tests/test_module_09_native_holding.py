"""The original16 parent proof feeds09's incremental local holding index."""
from dataclasses import replace

from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block, clone_record
from demiflow.execution.contracts.buffer_layout import buffer_block_holding_facts
from demiflow.execution.kernels.operator import _SpoolHolding
from test_module_09_finite_memory import memory_port
from test_runtime_v3_k import rec


def test_distinct_native_layout_owners_share_only_their_proven_complete_parent():
    port = memory_port()
    source = rec({'body': b'x' * 30000})
    block = describe_buffer_block((source,), bounds=port._services.bounds)
    # The same original trusted buffers retain their actual full parent,
    # despite an additional layout owner. This is not business array aliasing.
    other = replace(block, owner=object())
    first, second = buffer_block_holding_facts(block), buffer_block_holding_facts(other)
    assert first.parent_spans == second.parent_spans
    assert first.identity != second.identity and first.block is block and second.block is other
    one = clone_record(source, inline=BufferRowRef(block, 0))
    two = clone_record(source, inline=BufferRowRef(other, 0))
    port.push(one)
    held = port.retained_resident_bytes
    port.push(two)
    assert port.retained_resident_bytes - held < block.resident_bytes
    index = port._holding
    assert index.backing_bytes == sum(high - low for low, high in first.parent_spans)
    _, update = index.prepare(one, remove=True)
    index.commit(update)
    assert index.backing_bytes == sum(high - low for low, high in second.parent_spans)
    _, update = index.prepare(two, remove=True)
    index.commit(update)
    assert index.backing_bytes == 0 and not index.blocks and not index.spans


def test_incremental_parent_spans_match_actual_union_during_non_fifo_owner_exit():
    spans, actual = [], 0
    owners = [(20, 80), (10, 30), (70, 120), (20, 80), (40, 60)]
    live = []
    for low, high in owners:
        spans, delta = _SpoolHolding._change_span(spans, low, high, 1)
        actual += delta
        live.append((low, high))
        assert actual == len(set().union(*(set(range(a, b)) for a, b in live)))
    for original in (2, 0, 4, 1, 3):
        low, high = owners[original]
        spans, delta = _SpoolHolding._change_span(spans, low, high, -1)
        actual += delta
        live.remove((low, high))
        assert actual == len(set().union(*(set(range(a, b)) for a, b in live)))
    assert not spans
