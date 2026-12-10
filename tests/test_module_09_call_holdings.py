"""All live call inputs/outputs share original parent accounting until real exit."""
import threading
import time
from dataclasses import replace
import pytest
from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block, clone_record
from demiflow.execution.contracts.buffer_layout import buffer_block_holding_facts
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls, _CallHoldings
from test_runtime_v3_k import rec
from test_runtime_v3_x import make_bounds


def native_rows(bounds):
    import pyarrow as pa
    from demiflow.execution.worker.arrow_output import _native_batch_records
    batch = pa.record_batch({'body': [b'x' * 30000] * 3})
    rows = _native_batch_records(batch, owner=batch, bounds=bounds, admit=lambda _:None,
        make_record=lambda index, row, size: clone_record(rec({'body': b'x'}, sequence=index),
            inline=row, encoded_bytes=size))
    block = rows[0].inline.block
    # Another layout shell borrows the same proven native parent spans.
    other = replace(block, owner=batch.slice(1))
    rows = (rows[0], clone_record(rows[1],inline=BufferRowRef(other,1)), rows[2])
    return block, rows


def test_multiple_live_calls_queued_output_and_failed_close_keep_one_parent():
    bounds = make_bounds(max_resident_bytes=4 << 20)
    block, rows = native_rows(bounds)
    go, producing = threading.Event(), [threading.Event(),threading.Event()]
    calls = ConcurrentCalls(2, check_stop=lambda:None, bounds=bounds,resident_limit=bounds.max_resident_bytes)
    def compute(slot):
        assert go.wait(3)
        for i in range(4):
            producing[slot].set()
            yield rows[i % 3]
    try:
        for i in range(2):
            assert list(calls.submit(compute,scope=lambda slot:'a'*64,input=rows[i])) == []
        facts = buffer_block_holding_facts(block)
        parents = sum(high-low for low,high in facts.parent_spans)
        assert calls.retained_bytes >= facts.body_charge
        assert calls._holdings.index.backing_bytes == parents
        initial = calls.retained_bytes
        go.set()
        assert all(e.wait(1) for e in producing)
        # Producer, queued row and suspended delivery share one output. The
        # next generator call waits for its actual handoff, not just dequeue.
        deadline = time.monotonic()+1
        while len(calls._holdings.roots) < 6 and time.monotonic()<deadline:
            time.sleep(.005)
        assert len(calls._holdings.roots) == 6
        assert initial <= calls.retained_bytes < initial+facts.body_charge
        assert calls._holdings.index.backing_bytes == parents
        # A real blocked callback outlives stop; timeout must not refund input.
        # Existing producers are waiting in their bounded queue. They will
        # actually exit after stop; inspect the suspended output before it.
        delivery = calls.poll(max_records=1)
        item = next(delivery)
        assert item.inline.block is block and calls.retained_bytes >= facts.body_charge
        delivery.close()
        calls.close(timeout=2)
        assert calls.retained_bytes == 0 and not calls._holdings.index.blocks
    finally:
        go.set(); calls.close(timeout=2)


def test_timeout_keeps_real_input_and_restore_checks_all_roots_before_adoption():
    bounds = make_bounds(max_resident_bytes=4 << 20)
    block, rows = native_rows(bounds)
    first = _CallHoldings(bounds,bounds.max_resident_bytes)
    first.replace(('input',0),(rows[0],))
    size = first.size
    denied = ConcurrentCalls(1,check_stop=lambda:None,bounds=bounds,resident_limit=size-1)
    try:
        with pytest.raises(DataflowError,match='native holdings'):
            list(denied.submit(lambda _:pytest.fail('unadmitted callback'),scope=lambda _: 'a'*64,input=rows[0]))
        assert not denied.jobs and list(denied.slots)==[0] and denied.retained_bytes==0
        with pytest.raises(DataflowError,match='native holdings'):
            denied.restore([dict(slot=0,input=rows[0],scope='a'*64,emitted=0)], slots=[],
                compute=lambda *args:pytest.fail('unadmitted restore'),defer=True)
        assert denied._deferred_restore is None and denied.retained_bytes == 0
    finally:denied.close(timeout=1)
    release, entered = threading.Event(),threading.Event()
    calls = ConcurrentCalls(1,check_stop=lambda:None,bounds=bounds,resident_limit=bounds.max_resident_bytes)
    def work(_):
        entered.set(); assert release.wait(3)
        yield rows[0]
    try:
        list(calls.submit(work,scope=lambda _:'b'*64,input=rows[0]))
        assert entered.wait(1)
        before=calls.retained_bytes
        with pytest.raises(DataflowError,match='did not drain'):calls.close(timeout=0)
        assert calls.retained_bytes==before and calls.jobs
        release.set();calls.close(timeout=2)
        assert calls.retained_bytes==0
    finally:release.set();calls.close(timeout=2)


def test_returned_oversize_output_remains_charged_until_its_real_owner_closes():
    bounds = make_bounds(max_resident_bytes=4 << 20)
    block, rows = native_rows(bounds)
    small = rec({'body': 'small'})
    admitted = _CallHoldings(bounds, bounds.max_resident_bytes)
    admitted.replace(('input',0),(small,))
    calls = ConcurrentCalls(1,check_stop=lambda:None,bounds=bounds,resident_limit=admitted.size)
    try:
        with pytest.raises(DataflowError, match='Actual invocation output'):
            # A fast real producer can fail during submit's opportunistic poll.
            # Both paths must retain the oversized native owner until close.
            list(calls.submit(lambda _: iter((rows[0],)),scope=lambda _:'a'*64,input=small))
            list(calls.poll(wait_for=True))
        assert calls.retained_bytes > calls._holdings.limit
        assert calls._holdings.roots[('producer',0)][0] is rows[0]
        assert calls._holdings.index.backing_bytes > 0
        calls.close(timeout=2)
        assert calls.retained_bytes == 0
    finally:
        calls.close(timeout=2)
