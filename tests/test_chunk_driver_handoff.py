"""Real private sealed candidate through the original source/work/output owners.

The ordinary planner stays closed until C5 recovery is complete. This seam
runs actual prepare/load/assign/services/peers, then stops at partial delivery.
"""
import time

import pytest
from demiflow import data
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_checkpoint_work_window import prepared
from test_chunk_physical_candidate import LIMITS


def candidate_compile(monkeypatch):
    from demiflow.execution.action_driver import dataflow
    original = dataflow.compile_physical_dataflow
    def compile(*args, **kwargs):
        whole = original(*args, **kwargs)
        value = _compile_chunk_candidate(args[0], whole, hosts=kwargs['hosts'], source_domains=kwargs['source_domains'])
        assert value.chunk_policies
        return value
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile)


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_real_private_memory_chunk_reads_through_original_work_and_terminal(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(3).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.handoff_mode == 'memory_incremental'
        ex.start()
        rows = ()
        deadline = time.monotonic() + 12
        while not rows and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
        assert len(rows) == 1 and dict(rows[0].inline) == {'id': 0}
        ex._terminal.mark_consumed(1)
        rows = ()
        ex.pump(deadline_ms=1)
        state = ex._chunk_domains[cp.domain_id]
        assert state['next_delivery'] == state['released_position'] == (0, 0)
        assert state['head_output_rows'] == 1
        assert state['completed'] and not state['finished']
        assert ex._terminal.poll_drained_work() is None
        assert len(ex._scheduler.leases) == 3


@pytest.mark.parametrize("mode", ["thread", "process"])
def test_two_chunks_reuse_original_workers_without_returning_domain_W(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        assert cp.handoff_mode == 'memory_incremental' and cp.max_pending_chunks == 2
        assert cp.max_rows > 1
        ex.start()
        values, first_work = [], None
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            progress = ex._terminal.publication_progress()
            if progress is None:
                continue
            if first_work is None:
                first_work = progress[0]
            elif progress[0] != first_work:
                break
            records = ex._terminal.read(max_records=1, deadline_ms=1)
            if records:
                values.append(dict(records[0].inline)['id'])
                ex._terminal.mark_consumed(1)
                records = ()
        state = ex._chunk_domains[cp.domain_id]
        assert state['next_delivery'] == (0, 1) and state['head_output_rows'] == 0
        first = state['retained'][(0, 0)]['chunk']
        second = state['completed'][(0, 1)]['chunk']
        assert values == list(range(first.row_count))
        assert state['released_position'] == (0, 0)
        assert len(state['retained']) == 1 and not state['finished']
        assert next(iter(state['source_cursors'].values())).next_sequence == first.row_count + second.row_count
        assert not state['source_closed']
        assert len(ex._scheduler.leases) == 3
        works = [work for work in ex._works.values() if work.chunk is not None]
        assert {work.chunk.chunk_ordinal for work in works} == {0, 1}
        for position in ((0, 0), (0, 1)):
            assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=position)
        # Both stages' work-local exit is independent of original body/domain
        # custody. These live roots remain readable by a future C5 capture.
        deliveries = [entry for entry in ex._exchange._inflight.values()
                      if entry.chunk_position == (cp.domain_id, 0, 0)]
        assert len(deliveries) == 2
        assert all(entry.admitted and entry.domain_retained and not entry.pending_release
                   for entry in deliveries)
