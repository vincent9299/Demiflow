"""Invocation windows preserve ordered results and original recovery members."""
import threading

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from test_runtime_v3_inflight_calls import row


@pytest.mark.parametrize('options', [dict(count=True), dict(count=0), dict(ordered=1),
    dict(byte_limit=True), dict(byte_limit=0), dict(output_reserve=-1), dict(output_reserve=2**63)])
def test_invalid_window_rejected_before_creating_pool(options):
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        ConcurrentCalls(**({'count': 2, 'check_stop': lambda: None} | options))


def test_ordered_results_without_shared_slots_keep_input_order():
    release, ready = threading.Event(), threading.Event()
    calls = ConcurrentCalls(2, check_stop=lambda: None, ordered=True)
    def first(slot):
        assert release.wait(2)
        yield row(0)
    def second(slot):
        ready.set()
        yield row(1)
    try:
        assert list(calls.submit(first, scope=lambda _: 'a' * 64, input=row(0))) == []
        assert list(calls.submit(second, scope=lambda _: 'b' * 64, input=row(1))) == []
        assert ready.wait(1)
        assert list(calls.poll()) == []
        release.set()
        assert list(calls.finish()) == [row(0), row(1)]
        with pytest.raises(DataflowError, match='input is closed'):
            list(calls.submit(second, scope=lambda _: 'c' * 64, input=row(2)))
    finally:
        release.set()
        calls.close(timeout=2)


def test_batch_restore_keeps_members_ordinal_and_exact_window():
    batch = (row(0), row(1))
    size = sum(record.encoded_bytes for record in batch) + 7
    calls = ConcurrentCalls(1, check_stop=lambda: None, byte_limit=size, output_reserve=7, ordered=True)
    seen = []
    image = [{'slot': 0, 'input': batch, 'scope': 'a' * 64, 'emitted': 1, 'ordinal': 8}]
    try:
        calls.restore(image, slots=[], compute=lambda slot, members: seen.append(members) or iter(members), defer=True)
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            list(calls.finish())
        assert calls.pending and not seen
        calls.activate_restored()
        assert calls.bytes_in_flight == size
        calls.jobs[0][3]['permit'] = object()
        assert set(calls.snapshot()[0]) == {'slot', 'input', 'scope', 'emitted', 'ordinal'}
        assert calls.snapshot()[0]['ordinal'] == 8
        assert list(calls.finish()) == [row(1)] and seen == [batch]
        assert calls.bytes_in_flight == 0
    finally:
        calls.close(timeout=2)


@pytest.mark.parametrize('value', [None, (), (row(0), object()), object()])
def test_invalid_call_input_never_launches(value):
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    try:
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            list(calls.submit(lambda _: pytest.fail('invalid input was executed'), scope=lambda _: 'a' * 64, input=value))
        assert not calls.pending and list(calls.slots) == [0]
    finally:
        calls.close(timeout=1)


def test_restore_overflow_rejects_before_any_call_starts():
    calls = ConcurrentCalls(1, check_stop=lambda: None)
    try:
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            calls.restore([{'slot': 0, 'input': row(0), 'scope': 'a' * 64, 'emitted': 2**63}],
                          slots=[], compute=lambda *args: pytest.fail('corrupt history was executed'))
        assert not calls.pending and list(calls.slots) == [0]
    finally:
        calls.close(timeout=1)
