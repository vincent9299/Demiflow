"""A real ACKed SDK generation and real inode facts authorize only one pause."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from dataclasses import replace
from contextlib import ExitStack
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, WorkerAssignment, WorkerEvent, WorkerLease
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort


def _in_generation(tmp_path, monkeypatch, check):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    finish = DataflowExecution._finish_publication
    checked = []
    def inspect(execution, image):
        if not checked:
            run = execution._action.context
            generation = run.journal.recovery_generation(execution._action.action_id)
            assert generation and generation['confirmed_commit_id'] == image.commit_id
            check(execution, generation)
            checked.append(True)
        return finish(execution, image)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', inspect)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        assert data.range(3).take_all(max_rows=10, max_bytes=65536) == [{'id': i} for i in range(3)]
    assert checked


def _begin(execution, generation, *, pause_id, bindings=()):
    run, action = execution._action.context, execution._action
    return run.journal.begin_checkpoint_storage_pause(run.fence, action.action_id,
        pause_id=pause_id, expected_revision=generation['revision'],
        confirmed_commit_id=generation['confirmed_commit_id'], bindings=bindings, bounds=execution._bounds)


def test_driver_pause_is_generation_bound_and_actual_resume_reopens_publication(tmp_path, monkeypatch):
    def check(execution, generation):
        run, action, store, bounds = execution._action.context, execution._action, execution._store, execution._bounds
        journal, pause = run.journal, identity('driver generation pause')
        with pytest.raises(DataflowError, match='generation'):
            _begin(execution, {**generation, 'revision': generation['revision'] + 1}, pause_id=pause)
        _begin(execution, generation, pause_id=pause)
        assert _begin(execution, generation, pause_id=pause)
        assert store.put(iter((b'original callback may drain',)), max_bytes=32,
                         media_type='application/octet-stream').size_bytes == 27
        facts = store.pause_checkpoint_storage(pause)
        try:
            wrong = {**facts, 'lease_identity': [1, 2]}
            with pytest.raises(DataflowError, match='inode'):
                journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                    pause_id=pause, binding=None, facts=wrong, bounds=bounds)
            journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=facts, bounds=bounds)
            from demiflow.execution.journal.checkpoint_gc import require_publication_open
            with journal.execution_guard(run.fence) as db:
                with pytest.raises(DataflowError, match='Quiesced driver'):
                    require_publication_open(db, None, driver_action_id=action.action_id)
                require_publication_open(db, None, driver_action_id='another-active-action')
            journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=facts, bounds=bounds)
        finally:
            resumed = store.resume_checkpoint_storage(pause)
            assert journal.end_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=resumed, bounds=bounds)
        assert journal.end_checkpoint_storage_pause(run.fence, action.action_id,
            pause_id=pause, binding=None, facts=resumed, bounds=bounds)
        with pytest.raises(DataflowError, match='reopened'):
            _begin(execution, generation, pause_id=pause)
        assert store.put(iter((b'after actual resume',)), max_bytes=32, media_type='application/octet-stream').size_bytes == 19
    _in_generation(tmp_path, monkeypatch, check)


def test_revision_projection_rejects_inflight_work_change_but_same_birth_can_resume(tmp_path, monkeypatch):
    def check(execution, generation):
        run, action, root, bounds = execution._action.context, execution._action, execution._store, execution._bounds
        from demiflow.execution.journal.dataflow_authority import DriverJournalService
        # A separate real journal participant exercises revision fencing; the
        # active SDK driver continues to own its own admitted ingress slots.
        service = DriverJournalService(action, store=root, bounds=bounds)
        with ExitStack() as cleanup:
            cleanup.callback(service.close, deadline_ms=1000)
            stage = execution._physical.stages[0]
            grant = ArtifactRef('a' * 64, 1, root.store_id, 'a' * 64, 'application/octet-stream')
            lease = WorkerLease('pause-test-allocation', 'pause-test-boot', stage.stage_id, stage.partitions,
                'pause-host', 'endpoint', grant, int(time.time() * 1000) + 100000)
            work = PartitionWork('demiflow.partition_work.v1', identity('pause-test-work'), stage.stage_id,
                stage.partitions[0], (), ())
            service.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1)
            bindings = service.checkpoint_storage_bindings(((lease, work.work_id, 1),))
            assert bindings == ((lease.allocation_id, lease.boot_id, work.work_id, 1, 1),)
            with pytest.raises(DataflowError):
                service.checkpoint_storage_bindings(((lease, work.work_id, True),))
            pause = identity('worker revision pause')
            _begin(execution, generation, pause_id=pause, bindings=bindings)
            from test_release_work_authority import _Loopback
            from demiflow.execution.worker.runtime import WorkerJournalClient
            original = next(endpoint.execution_view().assignment for endpoint in execution._endpoints.values()
                            if stage in endpoint.execution_view().assignment.stages)
            # This journal-only participant owns its separate test lease. Reuse
            # the sealed stage membership without copying another physical birth.
            assignment = WorkerAssignment('demiflow.dataflow_assignment.v3', run.ref.run_id, action.action_id,
                run.attempt, run.fence, original.plan_id, original.plan_revision, lease,
                original.sealed, original.stages, (), (), (), (), bounds)
            client = WorkerJournalClient(transport=_Loopback(root, service), lease=lease, bounds=bounds,
                action_id=action.action_id, assignment=assignment)
            client._grant_doc = dict(run_id=run.ref.run_id, attempt=run.attempt, fence=run.fence,
                                    scope_id='pause-scope', controller_epoch=run.attempt)
            worker_store = RunArtifactStore(root=root.root, store_id=root.store_id,
                journal=client.bind_work(work, assignment_epoch=1), bounds=bounds)
            assert worker_store.put(iter((b'original active callback drains after begin',)),
                max_bytes=64, media_type='application/octet-stream').size_bytes > 0
            facts = worker_store.pause_checkpoint_storage(pause)
            driver = root.pause_checkpoint_storage(pause)
            run.journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                pause_id=pause, binding=None, facts=driver, bounds=bounds)
            def event(kind, value=None):
                value = facts if value is None else value
                return WorkerEvent('demiflow.dataflow_event.v4', kind, identity([pause, kind]),
                    run.ref.run_id, run.attempt, run.fence, lease.allocation_id, lease.boot_id,
                    execution._physical.plan_revision, 'pause-scope', run.attempt, None, value, work.work_id, 1)
            try:
                with pytest.raises(DataflowError, match='physical birth'):
                    service.record_checkpoint_storage_event(replace(event('checkpoint_storage_quiesced'), boot_id='wrong', payload=facts))
                # One participant can resume its original business before the
                # driver's final receipt. Its reacquired SH already prevents GC.
                service.record_checkpoint_storage_event(event('checkpoint_storage_quiesced'))
                resumed = worker_store.resume_checkpoint_storage(pause)
                service.record_checkpoint_storage_event(event('checkpoint_storage_resumed', resumed))
                assert worker_store.put(iter((b'original callback after actual resume',)), max_bytes=64,
                                        media_type='application/octet-stream').size_bytes > 0
                root.resume_checkpoint_storage(pause)
                assert run.journal.end_checkpoint_storage_pause(run.fence, action.action_id,
                    pause_id=pause, binding=None, facts=driver, bounds=bounds)
                pause = identity('worker revision race after resumed round')
                _begin(execution, generation, pause_id=pause, bindings=bindings)
                facts = worker_store.pause_checkpoint_storage(pause)
                driver = root.pause_checkpoint_storage(pause)
                run.journal.record_checkpoint_storage_pause(run.fence, action.action_id,
                    pause_id=pause, binding=None, facts=driver, bounds=bounds)
                service.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1, business_enabled=False)
                with pytest.raises(DataflowError, match='changed while'):
                    service.record_checkpoint_storage_event(event('checkpoint_storage_quiesced'))
                with pytest.raises(DataflowError, match='changed while'):
                    _begin(execution, generation, pause_id=identity('stale projection'), bindings=bindings)
                # Resuming the original physical store is required even though the
                # stale quiesced reply no longer proves a safe GC generation.
                resumed = worker_store.resume_checkpoint_storage(pause)
                service.record_checkpoint_storage_event(event('checkpoint_storage_resumed', resumed))
            finally:
                root.resume_checkpoint_storage(pause)
                assert run.journal.end_checkpoint_storage_pause(run.fence, action.action_id,
                    pause_id=pause, binding=None, facts=driver, bounds=bounds)
                worker_store.close()
            service.record_checkpoint_storage_event(event('checkpoint_storage_resumed', resumed))
    _in_generation(tmp_path, monkeypatch, check)
