"""The original source ACK survives actual durable phase retirement."""
import time
import json

import pytest

from test_checkpoint_work_window import prepared
from test_chunk_driver_handoff import candidate_compile
from test_chunk_physical_candidate import LIMITS
from test_chunk_durable_reopen import items
from test_chunk_cold_restore import resumed


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_durable_compute_cut_inherits_source_without_a_new_capture(tmp_path, monkeypatch, mode):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    original_register = DataflowCheckpointCoordinator.register_capture
    registrations = []
    def observe(coordinator, cut_id, **kwargs):
        value = original_register(coordinator, cut_id, **kwargs)
        registrations.append((cut_id, frozenset(kwargs['works'])))
        return value
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'register_capture', observe)
    from demiflow.execution.journal import chunk_custody
    original_retire = chunk_custody.retire
    retired_stages = set()
    def retired(journal, fence, scope_id, **kwargs):
        result = original_retire(journal, fence, scope_id, **kwargs)
        with journal._connection() as db:
            stage, status, origin = db.execute(
                'SELECT stage_id,status,worker_origin FROM runtime_artifact_scope_producers '
                'WHERE scope_id=? AND owner=?', (scope_id, kwargs['owner'])).fetchone()
            assert status == 'retired'
            if kwargs['binding'] is not None:
                assert json.loads(origin) == list(kwargs['binding'][:4])
            assert db.execute('SELECT 1 FROM runtime_dataflow_staging s '
                'LEFT JOIN runtime_dataflow_settlements d USING(reservation_id) '
                'WHERE s.allocation_scope_id=? AND s.worker_origin=? '
                'AND d.reservation_id IS NULL LIMIT 1', (scope_id, origin)).fetchone() is None
        retired_stages.add(stage)
        return result
    monkeypatch.setattr(chunk_custody, 'retire', retired)
    candidate_compile(monkeypatch)
    with prepared(tmp_path, items(),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 1, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        ex.start()
        reference = ex._action.context.ref
        source_births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
        deadline = time.monotonic() + 18
        images = []
        while time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            image = ex._restore_image
            if image is not None and (not images or images[-1] is not image):
                images.append(image)
            if len(images) >= 2 and ex._capture_round is None:
                break
        assert len(images) >= 2
        first, second = images[:2]
        original, = (value for value in first.contributions if value.sources)
        inherited, = (value for value in second.contributions if value.sources)
        assert first.source_vector == second.source_vector
        assert original.sources == inherited.sources
        assert original.operator_states == inherited.operator_states
        assert original.boot_id == inherited.boot_id
        assert inherited.cut_id == second.cut.cut_id != original.cut_id
        assert inherited.work_id in second.resume_work_ids
        assert not source_births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        assert any(cut == second.cut.cut_id for cut, _ in registrations)
        assert not any(cut == second.cut.cut_id and inherited.work_id in members
                       for cut, members in registrations)
        count = sum(work.chunk.row_count for work in first.chunk_frontiers[next(iter(first.chunk_frontiers))].ready_work)
        assert count > 0
    with resumed(reference, items(), mode, workers=1) as ex:
        ex.start()
        values = []
        deadline = time.monotonic() + 12
        while len(values) < count and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
                rows = ()
        assert values == list(range(count))
        domain, = ex._chunk_domains.values()
        assert domain['stages'][-1] in retired_stages
