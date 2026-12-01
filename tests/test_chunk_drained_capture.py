"""Actual drained output shares the original capture, ACK and physical W gates."""
from dataclasses import replace
import time

import pytest
from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS
from test_chunk_cold_restore import capture, resumed, collect_window


def test_live_ACK_before_consumption_compacts_only_new_output_and_cold_replays_once(tmp_path, monkeypatch):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        reference = ex._action.context.ref
        ex.start()
        state, = ex._chunk_domains.values()
        policy, = ex._physical.chunk_policies.values()
        deadline = time.monotonic() + 12
        while len(state['completed']) != policy.max_pending_chunks and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert len(state['completed']) == policy.max_pending_chunks
        first = capture(ex)
        assert not first.drained_outputs  # ACK is not consumption.
        count = sum(entry['completion'].chunk.row_count for entry in state['completed'].values())
        rows = ex._terminal.read(max_records=1, deadline_ms=1)
        assert len(rows) == 1
        ex._terminal.mark_consumed(1)
        rows = ()
        ex.pump(deadline_ms=1)
        assert not state['retained'] and state['head_output_rows'] == 1
        values = [0]
        while (len(values) < count or ex._restore_image.cut.sequence == first.cut.sequence) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
        assert values == list(range(count))
        image = ex._restore_image
        output, = image.drained_outputs
        assert image.cut.sequence > first.cut.sequence and output.row_count == 0
        assert image.chunk_frontiers[policy.domain_id].retained_deliveries
        assert not ex._terminal._prepared_outputs
        from demiflow.execution.checkpoint.drained import validate
        completions = ex._checkpoint.confirmed_chunk_completions(image)
        validate(ex._checkpoint, output, image.cut, completions, store=ex._store, confirmed=True)
        with pytest.raises(DataflowError, match='continuous consumed source range'):
            validate(ex._checkpoint, replace(output, start_cursors=output.end_cursors), image.cut,
                     completions, store=ex._store, confirmed=True)
        with pytest.raises(DataflowError, match='actual original extent'):
            validate(ex._checkpoint, replace(output, row_count=1), image.cut,
                     completions, store=ex._store, confirmed=True)
        with pytest.raises(DataflowError, match='memory domain'):
            validate(ex._checkpoint, replace(output, domain_id='f' * 64), image.cut,
                     completions, store=ex._store, confirmed=True)
    with resumed(reference, data.range(256).select_columns(['id']), 'thread') as ex:
        ex.start()
        collect_window(ex, count + 2)
        assert ex._restore_image.cut.sequence >= image.cut.sequence
