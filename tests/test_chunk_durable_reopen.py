"""A full confirmed durable source window reopens without a new writer scope."""
import time

import pytest
from demiflow import data
from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS
from test_chunk_cold_restore import capture, resumed, _source_restore_guards


def items():
    # Exercise the actual sealed ItemsSource/ItemsReader contract. The public
    # from_items now uses MaterializedSource and needs its separate material-ref
    # proof before C6; do not disguise that shape as this source capability.
    from demiflow.data.sources import ItemsSource
    base = data.range(0)
    return base._replace_plan(ItemsSource(tuple({'id': i} for i in range(256))), base._plan).select_columns(['id'])


def test_real_items_durable_source_fills_original_W_before_capture(tmp_path, monkeypatch):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, items(),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 1, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        policy, = ex._physical.chunk_policies.values()
        assert policy.handoff_mode == 'durable_incremental'
        reference = ex._action.context.ref
        ex.start()
        state, = ex._chunk_domains.values()
        deadline = time.monotonic() + 8
        while len(state['ready']) < policy.max_pending_chunks and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert len(state['ready']) == policy.max_pending_chunks
        image = capture(ex)
        assert image.cut.chunk_frontiers[policy.domain_id].ready_work
        _source_restore_guards(ex, image)

        saved_sequence = image.source_vector[0].next_sequence
        births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
    with resumed(reference, items(), 'thread', workers=1) as ex:
        ex.start()
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        state, = ex._chunk_domains.values()
        assert len(state['ready']) == policy.max_pending_chunks
        endpoint, = ex._endpoints.values()
        executor = endpoint._connector._host(endpoint._allocation_id)._runtime._v3_executor
        reader, = executor._readers.values()
        assert reader.reader._chunk_setup_pending
        assert reader.reader._next_sequence == saved_sequence
        assert reader._view is None and reader._blocks is None
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with pytest.raises(DataflowError, match='Detached source'):
            reader.reader.next_record()
        with pytest.raises(DataflowError, match='admitted chunk scope'):
            reader.reader.resume_chunk_setup()
        with ex._action.context.journal._connection() as db:
            scopes_before = db.execute('SELECT scope_id,status FROM runtime_artifact_scopes ORDER BY scope_id').fetchall()
        for _ in range(20):
            ex.pump(deadline_ms=2)
        with ex._action.context.journal._connection() as db:
            assert db.execute('SELECT scope_id,status FROM runtime_artifact_scopes ORDER BY scope_id').fetchall() == scopes_before
        assert reader.reader._chunk_setup_pending and reader.reader._next_sequence == saved_sequence
        assert reader._view is None and reader._blocks is None
