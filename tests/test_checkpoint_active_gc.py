"""Actual original two-generation retirement, live pause and physical refund."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.gc import collect_retired_checkpoint_material
from demiflow.execution.storage.staging import DriverArtifactPort, StagingLease, staging_paths, recover_staging
from test_checkpoint_plan_storage import root_for


class FirstGeneration(Exception):
    pass


def test_only_retired_p_material_is_removed_during_original_live_action(tmp_path, monkeypatch):
    begin, project, finish = (DataflowCheckpointCoordinator.begin,
        DataflowCheckpointCoordinator._project_whole_image, DataflowExecution._finish_publication)
    old, pinned, ordinary, evidence, cuts = [], [], [], [], []
    def extra(coordinator, *args):
        image = project(coordinator, *args)
        action, physical = coordinator._action, coordinator._physical
        run, bounds = action.context, physical.bounds
        run.journal.reserve_checkpoint_plan(run.fence, action.action_id, physical_digest=physical.plan_id)
        root = root_for(SimpleNamespace(_physical=physical, _action=action), 'original-publication')
        root['cut_id'] = image.cut.cut_id
        cut = run.journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        cuts.append(cut)
        store = coordinator._store.with_journal(DriverArtifactPort(action, bounds=bounds).for_checkpoint(cut))
        a = store.put(iter((b'retired checkpoint allocation',)), max_bytes=128, media_type='application/octet-stream')
        b = store.put(iter((b'independently retained checkpoint allocation',)), max_bytes=128, media_type='application/octet-stream')
        coordinator._store.retain(b, owner='independent-live-owner')
        old.append(a); pinned.append(b)
        run.journal.close_checkpoint_storage(run.fence, cut_key=cut, bounds=bounds)
        assert not run.journal.retire_checkpoint_storage(run.fence, cut_key=cut, bounds=bounds, contributions={})
        store.close()
        return replace(image, material_roots=(*image.material_roots, a, b))
    def stop(execution, image):
        run = execution._action.context
        assert run.journal.retire_checkpoint_storage(run.fence, cut_key=cuts[0],
            bounds=execution._bounds, contributions={})
        evidence.append(image)
        raise FirstGeneration()
    with pytest.raises(FirstGeneration):
        with RunContext.start(tmp_path / 'run') as run, data.local_execution(worker_mode='thread', workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, '_project_whole_image', extra)
                patch.setattr(DataflowExecution, '_finish_publication', stop)
                def nonfinal(coordinator, **kwargs):
                    return begin(coordinator, **dict(kwargs, final=False))
                patch.setattr(DataflowCheckpointCoordinator, 'begin', nonfinal)
                data.range(4).take_all(max_rows=10, max_bytes=65536)
    assert len(old) == 1
    checked = []
    def collect(execution, image):
        run, action, store, bounds = execution._action.context, execution._action, execution._store, execution._bounds
        generation = run.journal.recovery_generation(action.action_id)
        assert generation['revision'] == 2
        ordinary.append(store.put(iter((b'ordinary orphan is outside active GC',)), max_bytes=128,
                                  media_type='application/octet-stream'))
        scratch = store.scratch(max_bytes=65536, max_io_bytes=32)
        scratch.__enter__()
        scratch.append(b'live ordinary tail')
        unknown_id = identity('original unknown staging')
        owner, pending = staging_paths(store.root, store.store_id, unknown_id)
        unknown = StagingLease.create(owner)
        run.journal.begin_dataflow_staging(run.fence, unknown_id, store.store_id, unknown.inode, 64,
                                          ceiling=bounds.max_spill_bytes, driver_action_id=action.action_id)
        pending.write_bytes(b'held by unknown original owner')
        pause = identity('actual generation two pause')
        run.journal.begin_checkpoint_storage_pause(run.fence, action.action_id,
            pause_id=pause, expected_revision=2, confirmed_commit_id=image.commit_id, bindings=(), bounds=bounds)
        facts = store.pause_checkpoint_storage(pause)
        try:
            missing = collect_retired_checkpoint_material(action, pause_id=pause, bounds=bounds)
            assert missing['blocked'] and missing['bytes'] == 0
            run.journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=facts, bounds=bounds)
            unresolved = collect_retired_checkpoint_material(action, pause_id=pause, bounds=bounds)
            assert unresolved['blocked'] and 'UNKNOWN' in unresolved['blocked'] and unresolved['bytes'] == 0
            unknown.close()
            unknown = None
            recovered = recover_staging(action, bounds=bounds)
            assert recovered['reconciled'] >= 1
            before = run.journal.storage_usage()
            result = collect_retired_checkpoint_material(action, pause_id=pause, bounds=bounds)
            assert result['blocked'] is None, result
            assert result['bytes'] >= old[0].size_bytes
            assert run.journal.storage_usage() == before - result['bytes']
            with run.journal._connection() as db:
                receipt = db.execute('SELECT bytes,status FROM runtime_dataflow_gc WHERE digest=?', (old[0].digest,)).fetchone()
                assert receipt == (old[0].size_bytes, 'done')
                for keep in (pinned[0], ordinary[0]):
                    assert db.execute('SELECT 1 FROM runtime_dataflow_objects WHERE digest=?', (keep.digest,)).fetchone()
            assert run.journal.ensure_checkpoint_plan_capacity(run.fence, action.action_id,
                physical_digest=execution._physical.plan_id)
            checked.append(True)
        finally:
            facts = store.resume_checkpoint_storage(pause)
            assert run.journal.end_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=facts, bounds=bounds)
            if unknown is not None:
                unknown.close()
            assert scratch.read_at(0, 18) == b'live ordinary tail'
            scratch.__exit__(None, None, None)
        assert not store.inspect(old[0])
        assert store.inspect(pinned[0]) and store.inspect(ordinary[0])
        execution._checkpoint._verify_whole_material(image)
        return finish(execution, image)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', collect)
    with RunContext.resume(ref) as run, data.local_execution(worker_mode='thread', workers=1):
        assert data.range(4).take_all(max_rows=10, max_bytes=65536) == [{'id': i} for i in range(4)]
    assert checked
