"""Original ACK, actual producer exit, and source consumed jointly return W."""
import time

import pytest
from demiflow import data
from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_memory_window_advances_beyond_W_only_after_actual_confirmed_release(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        ex.start()
        state, = ex._chunk_domains.values()
        policy, = ex._physical.chunk_policies.values()
        values, requested = [], set()
        deadline = time.monotonic() + 15
        while len(values) < 10 and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
            head = state['next_delivery']
            if (len(state['retained']) == policy.max_pending_chunks and head not in requested
                    and ex._cut is None and ex._capture_round is None):
                requested.add(head)
                ex.request_checkpoint()
            if state['released_position'] != (0, 0):
                assert ex._restore_image is not None
                assert state['released_position'] <= (ex._restore_image.chunk_frontiers[policy.domain_id].next_split_ordinal,
                                                      ex._restore_image.chunk_frontiers[policy.domain_id].next_chunk_ordinal)
                assert not any(entry.chunk_position is not None
                    and entry.chunk_position[0] == policy.domain_id
                    and entry.chunk_position[1:] < state['released_position']
                    for entry in ex._exchange._inflight.values())
        assert values == list(range(10))
        assert ex._restore_image.drained_outputs
        assert ex._restore_image.cut.sequence >= 2 and state['released_position'] > (0, policy.max_pending_chunks)
        assert len(state['ready']) + len(state['active']) + len(state['completed']) + len(state['retained']) <= policy.max_pending_chunks


def test_confirmed_memory_window_waits_for_its_last_real_material_holder(tmp_path, monkeypatch):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        ex.start()
        state, = ex._chunk_domains.values()
        policy, = ex._physical.chunk_policies.values()
        values = []
        deadline = time.monotonic() + 10
        while not state['retained'] and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
        assert (0, 0) in state['retained']
        entry = state['retained'][(0, 0)]
        source_work, (allocation, _, epoch) = entry['source_owner']
        executor = ex._endpoints[allocation]._connector._host(allocation)._runtime._v3_executor
        held = executor._transport.capture_published(entry['chunk'].input_ref, owner=(source_work, epoch))
        try:
            while len(state['retained']) < policy.max_pending_chunks and time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
                rows = ex._terminal.read(max_records=1, deadline_ms=1)
                if rows:
                    values.extend(dict(row.inline)['id'] for row in rows)
                    ex._terminal.mark_consumed(len(rows))
                    rows = ()
            assert len(state['retained']) == policy.max_pending_chunks
            original = next(iter(state['source_cursors'].values())).next_sequence
            ex.request_checkpoint()
            deadline = time.monotonic() + 10
            while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
            assert ex._restore_image is not None and ex._restore_image.drained_outputs
            for _ in range(30):
                ex.pump(deadline_ms=2)
            assert state['released_position'] == (0, 0)
            assert next(iter(state['source_cursors'].values())).next_sequence == original
            assert any(item.chunk_position == (policy.domain_id, 0, 0) and item.pending_release
                       for item in ex._exchange._inflight.values())
        finally:
            held.close()
            held = None
        deadline = time.monotonic() + 10
        while len(values) <= original and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
        assert values == list(range(len(values))) and len(values) > original
        assert state['released_position'] > (0, 0)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_full_W_requests_the_original_cut_without_waiting_for_larger_trigger(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        ex.start()
        state, = ex._chunk_domains.values()
        values = []
        deadline = time.monotonic() + 15
        while len(values) < 10 and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
        assert values == list(range(10))
        assert state['released_position'] > (0, 2)
        assert ex._restore_image.cut.sequence >= 2
