"""Original durable ACKs return W only after real domain responsibility ends."""
import time
import pytest

from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS
from test_chunk_durable_reopen import items
from test_chunk_cold_restore import resumed


def _read(ex, values, count, *, seconds=18):
    deadline = time.monotonic() + seconds
    while len(values) < count and time.monotonic() < deadline:
        ex.pump(deadline_ms=10)
        rows = ex._terminal.read(max_records=1, deadline_ms=1)
        if rows:
            values.extend(dict(row.inline)['id'] for row in rows)
            ex._terminal.mark_consumed(len(rows))
            rows = ()
    assert values == list(range(count))


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_durable_consumed_ACK_cold_continues_beyond_two_windows(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, items(),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000,
                    'max_control_bytes': 8 * 1024**2},
            options={'max_active_workers': 1, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        reference = ex._action.context.ref
        policy, = ex._physical.chunk_policies.values()
        assert policy.handoff_mode == 'durable_incremental'
        window = policy.max_pending_chunks * policy.max_rows
        assert 3 * window < 256
        ex.start()
        values = []
        _read(ex, values, window)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            image = ex._restore_image
            if image is not None:
                frontier = image.chunk_frontiers[policy.domain_id]
                if frontier.next_chunk_ordinal >= policy.max_pending_chunks and ex._capture_round is None:
                    break
            # Reading the final row does not itself exhaust the original
            # publication cursor; observe its real empty read before the ACK.
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            assert not rows
        assert frontier.next_chunk_ordinal >= policy.max_pending_chunks
        first_commit = image.commit_id
        births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
    with resumed(reference, items(), mode, workers=1) as ex:
        ex.start()
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        values = []  # The public confirmed prefix replays exactly once in this fresh birth.
        _read(ex, values, 3 * window)
        assert ex._restore_image.commit_id != first_commit
        assert ex._restore_image.cut.sequence <= 16
        state, = ex._chunk_domains.values()
        assert state['released_position'] >= (0, 2 * policy.max_pending_chunks)
        with ex._action.context.journal._connection() as db:
            settled = db.execute("SELECT count(*) FROM runtime_artifact_scopes WHERE status='settled'").fetchone()[0]
            assert db.execute('PRAGMA page_count').fetchone()[0] * db.execute('PRAGMA page_size').fetchone()[0] <= 8 * 1024**2
        assert settled >= 2 * policy.max_pending_chunks
