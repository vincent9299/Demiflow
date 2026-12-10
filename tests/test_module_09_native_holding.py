"""The original16 parent proof feeds09's incremental local holding index."""
from dataclasses import replace
import pytest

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


@pytest.mark.parametrize('timed', [False, True])
def test_all_original_partial_batches_count_native_parent_once(timed):
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_module_09_kernel_work_binding import bound_services
    from test_runtime_v3_k import spec, program, InputPort
    service = bound_services(programs={'fn': program(lambda rows: rows)})
    config = {'program': 'fn', 'batch_size': 8, 'batch_format': 'rows'}
    if timed:
        config['flush_interval'] = 60
    kernel = OperatorKernel(spec('MapBatchesOp', config,
        inputs=(InputPort('input', 'incremental'),)), services=service, partition_id='p0')
    original = tuple(rec({'body': b'x' * 30000}, sequence=i) for i in range(3))
    block = describe_buffer_block(original, bounds=service.bounds)
    rows = tuple(clone_record(row, inline=BufferRowRef(block, i)) for i, row in enumerate(original))
    kernel.start()
    try:
        assert list(kernel.push('input', rows[0])) == []
        first = kernel.retained_resident_bytes
        assert first >= buffer_block_holding_facts(block).body_charge
        for row in rows[1:]:
            assert list(kernel.push('input', row)) == []
        assert 0 < kernel.retained_resident_bytes - first < block.resident_bytes
        holding = kernel._batch_holding
        # The runner's repeated aggregate queries do not inspect old bodies.
        assert all(kernel.retained_resident_bytes == holding.size for _ in range(10))
        kernel._replace_batch((rows[-1],))
        assert kernel.retained_resident_bytes >= buffer_block_holding_facts(block).body_charge
        assert kernel._batch == [rows[-1]]
    finally:
        kernel.close()
    assert kernel.retained_resident_bytes == 0 and not kernel._batch_holding.blocks
    assert rows[0].inline['body'] == b'x' * 30000


def test_failed_original_batch_close_does_not_refund_held_parent():
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_module_09_kernel_work_binding import bound_services
    from test_runtime_v3_k import spec, program, InputPort
    class Actor:
        attempts = 0
        async def __call__(self, rows):
            return rows
        async def aclose(self):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError('original batch client still owns resources')
    actor = Actor()
    service = bound_services(programs={'fn': program(actor)})
    kernel = OperatorKernel(spec('MapBatchesOp', {'program': 'fn', 'batch_size': 8,
        'batch_format': 'rows', 'flush_interval': 60}, inputs=(InputPort('input', 'incremental'),)),
        services=service, partition_id='p0')
    row = rec({'body': b'x' * 30000})
    block = describe_buffer_block((row,), bounds=service.bounds)
    row = clone_record(row, inline=BufferRowRef(block, 0))
    kernel.start()
    assert list(kernel.push('input', row)) == []
    held = kernel.retained_resident_bytes
    try:
        with pytest.raises(RuntimeError, match='original batch client'):
            kernel.close()
        assert kernel._batch == [row] and kernel.retained_resident_bytes == held
        assert not kernel._closed and kernel._batch_holding.blocks
    finally:
        kernel.close()
    assert kernel.retained_resident_bytes == 0 and actor.attempts == 2


def test_batch_holding_refusal_preserves_original_rows_and_parent_index():
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.contracts.dataflow import ResourceProfile
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_module_09_kernel_work_binding import bound_services
    from test_runtime_v3_k import spec, program, InputPort
    service = bound_services(programs={'fn': program(lambda rows: rows)})
    original = tuple(rec({'body': bytes([index]) * 30000}, sequence=index) for index in (1, 2))
    rows = tuple(clone_record(row, inline=BufferRowRef(
        describe_buffer_block((row,), bounds=service.bounds), 0)) for row in original)
    facts = _SpoolHolding(service.bounds)
    first_size, _ = facts.prepare(rows[0])
    kernel = OperatorKernel(spec('MapBatchesOp', {'program': 'fn', 'batch_size': 8,
        'batch_format': 'rows'}, inputs=(InputPort('input', 'incremental'),),
        profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': first_size + 1})),
        services=service, partition_id='p0')
    kernel.start()
    try:
        assert list(kernel.push('input', rows[0])) == []
        held, parents = kernel.retained_resident_bytes, dict(kernel._batch_holding.blocks)
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            list(kernel.push('input', rows[1]))
        assert kernel._batch == [rows[0]] and kernel.retained_resident_bytes == held
        assert kernel._batch_holding.blocks == parents
        assert rows[1].inline['body'] == bytes([2]) * 30000
    finally:
        kernel.close()
