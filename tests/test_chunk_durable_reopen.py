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
        # Preserve the detached-reader guard independently of placement. A
        # full durable W now cold-starts its ready consumer, so a new source
        # Worker is deliberately absent from that phase.
        from demiflow.execution.sources.source_readers import ItemsReader
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        reader = ItemsReader(ex._physical.sources[0], services=ex.services)
        reader.restore_chunk_position(ex._physical.splits[0], image.source_vector[0])
        try:
            assert reader._chunk_setup_pending and reader._next_sequence == saved_sequence
            with pytest.raises(DataflowError, match='Detached source'):
                reader.next_record()
            with pytest.raises(DataflowError, match='admitted chunk scope'):
                reader.resume_chunk_setup()
        finally:
            reader.close()
    reopened = []
    original_setup, original_next = ItemsReader._setup, ItemsReader.next_record
    def setup(reader, split):
        reopened.append('setup')
        return original_setup(reader, split)
    def pull(reader):
        reopened.append('pull')
        return original_next(reader)
    monkeypatch.setattr(ItemsReader, '_setup', setup)
    monkeypatch.setattr(ItemsReader, 'next_record', pull)
    with resumed(reference, items(), 'thread', workers=1) as ex:
        ex.start()
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        state, = ex._chunk_domains.values()
        assert len(state['ready']) == policy.max_pending_chunks
        endpoint, = ex._endpoints.values()
        executor = endpoint._connector._host(endpoint._allocation_id)._runtime._v3_executor
        assert not executor._readers
        assert executor.assignment.lease.stage_id != state['stages'][0]
        assert state['source_cursors'][image.source_vector[0].split_id].next_sequence == saved_sequence
        with ex._action.context.journal._connection() as db:
            scopes_before = db.execute('SELECT scope_id FROM runtime_artifact_scopes ORDER BY scope_id').fetchall()
        for _ in range(20):
            ex.pump(deadline_ms=2)
        with ex._action.context.journal._connection() as db:
            assert db.execute('SELECT scope_id FROM runtime_artifact_scopes ORDER BY scope_id').fetchall() == scopes_before
        assert reopened == []
        assert state['source_cursors'][image.source_vector[0].split_id].next_sequence == saved_sequence
