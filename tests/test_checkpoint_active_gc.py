"""Actual original two-generation retirement, live pause and physical refund."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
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
from demiflow.execution.storage.state_artifacts import StateArtifacts
from test_checkpoint_plan_storage import root_for


class FirstGeneration(Exception):
    pass


@pytest.mark.parametrize('missing_native', [False, True])
def test_only_retired_p_material_is_removed_during_original_live_action(tmp_path, monkeypatch, missing_native):
    begin, project, finish = (DataflowCheckpointCoordinator.begin,
        DataflowCheckpointCoordinator._project_whole_image, DataflowExecution._finish_publication)
    old, pinned, ordinary, evidence, cuts, state_refs, state_scopes = [], [], [], [], [], [], []
    state_put = StateArtifacts.put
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
        state_scopes.append(store.checkpoint_context())
        a = store.put(iter((b'retired checkpoint allocation',)), max_bytes=128, media_type='application/octet-stream')
        b = store.put(iter((b'independently retained checkpoint allocation',)), max_bytes=128, media_type='application/octet-stream')
        coordinator._store.retain(b, owner='independent-live-owner')
        old.append(a); pinned.append(b)
        assert not run.journal.retire_checkpoint_storage(run.fence, cut_key=cut, bounds=bounds, contributions={})
        store.close()
        return replace(image, material_roots=(*image.material_roots, a, b))
    def stop(execution, image):
        run = execution._action.context
        run.journal.close_checkpoint_storage(run.fence, cut_key=cuts[0], bounds=execution._bounds)
        assert run.journal.retire_checkpoint_storage(run.fence, cut_key=cuts[0],
            bounds=execution._bounds, contributions={})
        evidence.append(image)
        raise FirstGeneration()
    def save_state(artifacts, state_id, value):
        if state_id == 'dataflow-cut-v3' and state_scopes:
            scoped = StateArtifacts(artifacts.context, checkpoint=state_scopes[-1])
            reference = state_put(scoped, state_id, value)
            state_refs.append(reference)
            return reference
        return state_put(artifacts, state_id, value)
    with pytest.raises(FirstGeneration):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, '_project_whole_image', extra)
                patch.setattr(DataflowExecution, '_finish_publication', stop)
                patch.setattr(StateArtifacts, 'put', save_state)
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
        assert len(state_refs) == 1 and (run.directory / state_refs[0]['path']).exists()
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
            if missing_native:
                path = run.directory / state_refs[0]['path']
                hidden = path.with_suffix('.held-for-test')
                path.rename(hidden)
                try:
                    missing = collect_retired_checkpoint_material(action, pause_id=pause, bounds=bounds)
                    assert missing['blocked']
                    with run.journal._connection() as db:
                        assert db.execute('SELECT bytes FROM runtime_artifacts WHERE path=?',
                            (state_refs[0]['path'],)).fetchone() == (state_refs[0]['bytes'],)
                finally:
                    hidden.rename(path)
            before = run.journal.storage_usage()
            result = collect_retired_checkpoint_material(action, pause_id=pause, bounds=bounds)
            assert result['blocked'] is None, result
            assert result['bytes'] >= old[0].size_bytes
            assert not (run.directory / state_refs[0]['path']).exists()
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
        fact = run.journal.execution_commit(image.commit_id)
        StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
        return finish(execution, image)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', collect)
    with RunContext.resume(ref) as run, _local_execution(worker_mode='thread', workers=1):
        assert data.range(4).take_all(max_rows=10, max_bytes=65536) == [{'id': i} for i in range(4)]
    assert checked
