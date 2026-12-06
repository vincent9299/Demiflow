"""Actual kernel pending/zero-output boundaries and exact range restoration."""
from dataclasses import replace
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
from demiflow.execution.exchange.operator_progress import OperatorInputProgress
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from test_operator_checkpoint_contract import unit
from test_operator_checkpoint_kernel import batch_kernel, stream
from test_runtime_v3_k import rec
from test_runtime_v3_x import make_bounds


def progress(*, bounds=None, max_ranges=8, max_pending=4, initial=()):
    admitted = []
    result = OperatorInputProgress(unit(), bounds=bounds or make_bounds(max_resident_bytes=4 << 20),
        max_streams=2, max_ranges=max_ranges, max_pending=max_pending, admit=admitted.append, initial=initial)
    assert admitted == [result.reserved_bytes]
    return result


def positions(ranges):
    return {value for start, end in ranges for value in range(start, end)}


def test_real_partial_batch_is_represented_but_not_completed_until_iterator_ends():
    kernel = batch_kernel()
    kernel.start()
    facts = progress(bounds=kernel._services.bounds)
    original = stream()
    try:
        for ordinal in (0, 1):
            admission = facts.begin(original, 'input', ordinal)
            assert list(kernel.push('input', rec({'v': ordinal}), input_token=admission.token)) == []
            facts.absorbed(admission)
        captured, = facts.capture(kernel.pending_input_tokens())
        assert captured['represented'] == captured['pending'] == ((0, 2),)
        assert captured['completed'] == ()
        admission = facts.begin(original, 'input', 2)
        iterator = kernel.push('input', rec({'v': 2}), input_token=admission.token)
        output = next(iterator)
        assert tuple(output.inline['members']) == (0, 1, 2)
        with pytest.raises(DataflowError, match='partially advanced'):
            facts.capture(kernel.pending_input_tokens())
        with pytest.raises(StopIteration):
            next(iterator)
        facts.absorbed(admission)
        captured, = facts.capture(kernel.pending_input_tokens())
        assert captured['represented'] == captured['completed'] == ((0, 3),)
        assert captured['pending'] == ()
    finally:
        kernel.close()


def test_real_out_of_order_zero_output_calls_advance_exact_completed_inputs():
    bounds = make_bounds(max_resident_bytes=4 << 20)
    facts = progress(bounds=bounds)
    calls = ConcurrentCalls(2, check_stop=lambda: None, bounds=bounds, resident_limit=bounds.max_resident_bytes)
    gate, entered = threading.Event(), threading.Event()
    original = stream()
    def slow(_):
        entered.set()
        assert gate.wait(3)
        return iter(())
    try:
        for ordinal, callback in ((0, slow), (1, lambda _: iter(()))):
            admission = facts.begin(original, 'input', ordinal)
            assert list(calls.submit(callback, scope=lambda _: str(ordinal)*64,
                input=rec({'same': True}, sequence=999), input_tokens=(admission.token,))) == []
            facts.absorbed(admission)
        assert entered.wait(1)
        deadline = time.monotonic()+2
        while len(calls.pending_input_tokens()) == 2:
            assert time.monotonic() < deadline
            assert list(calls.poll(wait_for=True)) == []
        captured, = facts.capture(calls.pending_input_tokens())
        assert captured['represented'] == ((0, 2),)
        assert captured['completed'] == ((1, 2),) and captured['pending'] == ((0, 1),)
        gate.set()
        assert list(calls.finish()) == []
        complete, = facts.capture(calls.pending_input_tokens())
        assert complete['completed'] == ((0, 2),) and complete['pending'] == ()
    finally:
        gate.set()
        calls.close(timeout=3)


def test_range_gaps_and_restored_pending_match_a_set_model_without_row_counts():
    facts = progress()
    original, received = stream(), set()
    key = operator_stream_id(original)
    for ordinal in (5, 1, 3, 0, 2, 4, 9, 8, 7, 6):
        admission = facts.begin(original, 'input', ordinal)
        assert facts.begin(original, 'input', ordinal) is admission
        facts.absorbed(admission)
        received.add(ordinal)
        waiting = sorted(received)[-3:]
        captured, = facts.capture([(key, value) for value in reversed(waiting)])
        assert positions(captured['represented']) == received
        assert positions(captured['pending']) == set(waiting)
        assert positions(captured['completed']) == received-set(waiting)
    restored = progress(initial=(captured,))
    assert restored.capture([(key, value) for value in waiting]) == (captured,)
    admission = restored.begin(original, 'input', 10)
    restored.absorbed(admission)
    complete, = restored.capture(())
    assert complete['completed'] == ((0, 11),)
    with pytest.raises(DataflowError, match='already absorbed'):
        restored.begin(original, 'input', 0)
    with pytest.raises(DataflowError, match='not absorbed'):
        restored.capture(((key, 12),))


def test_progress_refuses_growth_before_business_and_never_expands_huge_prefix():
    facts = progress(max_ranges=1)
    original = stream()
    first = facts.begin(original, 'input', 0)
    with pytest.raises(DataflowError, match='live continuation'):
        facts.begin(original, 'input', 1)
    facts.absorbed(first)
    with pytest.raises(DataflowError, match='fragmentation'):
        facts.begin(original, 'input', 2)
    assert facts.safe
    for ordinal in range(1, 1000):
        facts.absorbed(facts.begin(original, 'input', ordinal))
    represented, = facts.capture(())
    assert represented['completed'] == ((0, 1000),)
    restored = progress(max_ranges=1, initial=({**represented,
        'represented': [[0, 2**62]], 'completed': [[0, 2**62]], 'pending': []},))
    restored.absorbed(restored.begin(original, 'input', 2**62))
    huge, = restored.capture(())
    assert huge['completed'] == ((0, 2**62+1),)
    with pytest.raises(DataflowError, match='stream or port'):
        restored.begin(original, 'another-input', 2**62+1)


def test_progress_bound_is_a_full_grammar_and_malformed_restore_cannot_grow_it():
    small = replace(make_bounds(), max_resident_bytes=4096)
    with pytest.raises(DataflowError, match='metadata workspace'):
        progress(bounds=small)
    original = stream()
    with pytest.raises(DataflowError, match='Restored ranges'):
        progress(max_ranges=1, initial=[dict(stream=original, input_port='input',
            represented=[[0, 1], [2, 3]], completed=[[0, 1], [2, 3]], pending=[])])


def test_borrowed_finite_progress_keeps_a_large_prefix_without_per_row_tokens():
    facts = progress(max_ranges=1, max_pending=0)
    original = stream()
    facts.absorb_finite(original, 'input', 2**62)
    saved, = facts.capture(())
    assert saved['represented'] == saved['completed'] == ((0, 2**62),) and not saved['pending']
    restored = progress(max_ranges=1, max_pending=0, initial=(saved,))
    restored.absorb_finite(original, 'input', 2**62)
    assert restored.capture(()) == (saved,)
    assert restored.represented_prefix(original, 'input') == 2**62
    with pytest.raises(DataflowError, match='already represented'):
        restored.absorb_finite(original, 'input', 2**62 - 1)
    with pytest.raises(DataflowError, match='already absorbed'):
        restored.begin(original, 'input', 0)
    assert restored.capture(()) == (saved,)


def test_finite_reader_prefix_includes_restored_pending_and_rejects_gaps():
    original = stream()
    key = operator_stream_id(original)
    facts = progress()
    assert facts.represented_prefix(original, 'input') == 0
    for ordinal in range(3):
        facts.absorbed(facts.begin(original, 'input', ordinal))
    saved = facts.capture(((key, 1), (key, 2)))
    restored = progress(initial=saved)
    assert restored.represented_prefix(original, 'input') == 3
    assert restored.capture(((key, 1), (key, 2))) == saved
    with pytest.raises(DataflowError, match='stream or port'):
        restored.represented_prefix(original, 'foreign')
    restored.close()
    with pytest.raises(DataflowError, match='Closed'):
        restored.represented_prefix(original, 'input')
    for positions in ((1,), (0, 2)):
        sparse = progress()
        for ordinal in positions:
            sparse.absorbed(sparse.begin(original, 'input', ordinal))
        with pytest.raises(DataflowError, match='contiguous'):
            sparse.represented_prefix(original, 'input')
