"""A finite audit ceiling stops continuation but preserves original ACK bytes."""
import time

import pytest
from demiflow import data
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS
from test_chunk_cold_restore import capture, resumed


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_one_MiB_control_ceiling_keeps_ACK_readable_without_new_work(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        reference = ex._action.context.ref
        ex.start()
        state, = ex._chunk_domains.values()
        policy, = ex._physical.chunk_policies.values()
        deadline = time.monotonic() + 12
        while len(state['completed']) < policy.max_pending_chunks and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert len(state['completed']) == policy.max_pending_chunks
        capture(ex)
    with resumed(reference, data.range(256).select_columns(['id']), mode) as ex:
        ex.start()
        values = []
        deadline = time.monotonic() + 12
        failure = None
        while time.monotonic() < deadline:
            try:
                ex.pump(deadline_ms=10)
                rows = ex._terminal.read(max_records=1, deadline_ms=1)
                if rows:
                    values.extend(dict(row.inline)['id'] for row in rows)
                    ex._terminal.mark_consumed(len(rows))
                    rows = ()
            except Exception as exc:
                failure = exc
                break
        assert failure is not None and ex._failure is failure
        causes = []
        while failure is not None:
            causes.append(failure)
            failure = failure.__cause__
        assert any(isinstance(exc, ExecutionBudgetExceeded) and exc.budget == 'max_control_bytes'
                   for exc in causes), [repr(exc) for exc in causes]
        assert values == list(range(len(values))) and len(values) < 10
        run = ex._action.context
        image = ex._restore_image
        assert run.journal.execution_commit(image.commit_id)['status'] == 'acked'
        assert run.limits['max_control_bytes'] == 1024**2
        with run.journal._connection() as db:
            assert 0 < db.execute('PRAGMA page_count').fetchone()[0] <= 256
            before = tuple(db.execute('SELECT * FROM ' + table).fetchall() for table in
                ('runtime_resource_events', 'runtime_dataflow_objects', 'runtime_dataflow_settlements'))
        works = tuple(ex._phase_work_assignments.items())
        from demiflow.execution.outputs.replay import PublishedRecordReader
        from demiflow.execution.contracts.record_codec import decode_document
        reader = PublishedRecordReader(ex._publication(image), store=ex._store, bounds=ex._bounds)
        confirmed = []
        try:
            while True:
                try:
                    raw, key, sequence, _ = reader.pop()
                except StopIteration:
                    break
                row = decode_document(raw, record_id=key, sequence=sequence, bounds=ex._bounds)
                confirmed.append(dict(row.inline)['id'])
        finally:
            reader.close()
        assert confirmed == list(range(len(confirmed))) and len(confirmed) >= 4
        assert tuple(ex._phase_work_assignments.items()) == works
        with run.journal._connection() as db:
            after = tuple(db.execute('SELECT * FROM ' + table).fetchall() for table in
                ('runtime_resource_events', 'runtime_dataflow_objects', 'runtime_dataflow_settlements'))
        assert after == before
