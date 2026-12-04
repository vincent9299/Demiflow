"""Original SQLite generations, native state files and actual quiescent object GC."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.state_artifacts import StateArtifacts
from demiflow.execution.storage.gc import collect_published_orphans


class AfterAck(Exception):
    pass


def test_two_actual_generations_release_old_objects_and_native_state_after_gc(tmp_path, monkeypatch):
    begin = DataflowCheckpointCoordinator.begin
    finish = DataflowExecution._finish_publication
    project = DataflowCheckpointCoordinator._project_whole_image
    executions, old_images, dropped = [], [], []
    prepare = DataflowExecution.prepare

    def record_prepare(execution):
        result = prepare(execution)
        executions.append(execution)
        return result

    def first_extra(coordinator, *args):
        image = project(coordinator, *args)
        # A real candidate-owned intermediate becomes unnecessary in the next
        # generation. It has an original publication charge and complete hold.
        ref = coordinator._store.put(iter((b'prior generation intermediate',)), max_bytes=128,
                                     media_type='application/octet-stream')
        dropped.append(ref)
        return replace(image, material_roots=(*image.material_roots, ref))

    def leave_nonfinal(coordinator, *, final, **kwargs):
        return begin(coordinator, final=False, **kwargs)

    def stop_after_ack(execution, image):
        if len(image.completed_work) == sum(len(s.partitions) for s in execution._physical.stages):
            old_images.append(image)
            raise AfterAck()
        return finish(execution, image)

    def pipeline():
        return data.range(8)

    monkeypatch.setattr(DataflowExecution, 'prepare', record_prepare)
    with pytest.raises(AfterAck):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread'):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowCheckpointCoordinator, 'begin', leave_nonfinal)
                patch.setattr(DataflowCheckpointCoordinator, '_project_whole_image', first_extra)
                patch.setattr(DataflowExecution, '_finish_publication', stop_after_ack)
                pipeline().take_all(max_rows=100, max_bytes=1024**2)
    assert old_images and dropped
    old_commit = old_images[-1].commit_id
    old_fact = run.journal.execution_commit(old_commit)
    old_state = old_fact['prepared']['state']['dataflow-cut-v3']
    assert run.journal.recovery_generation('action-1')['confirmed_commit_id'] == old_commit
    assert run.journal.recovery_state_refs('action-1', old_commit) == (old_state,)

    advance = RunJournal.advance_recovery_generation
    rejected = []

    def check_cas(journal, fence, action_id, previous, commit_id):
        if commit_id != old_commit:
            before = journal.recovery_generation(action_id)
            with pytest.raises(Exception):
                advance(journal, 'wrong-fence', action_id, previous, commit_id)
            with pytest.raises(RecoveryContractError, match='CAS conflict'):
                advance(journal, fence, action_id, None, commit_id)
            assert journal.recovery_generation(action_id) == before
            assert journal.recovery_state_refs(action_id, old_commit) == (old_state,)
            rejected.append(commit_id)
        return advance(journal, fence, action_id, previous, commit_id)

    with RunContext.resume(ref) as run, _local_execution(worker_mode='thread'):
        with monkeypatch.context() as patch:
            patch.setattr(RunJournal, 'advance_recovery_generation', check_cas)
            assert pipeline().take_all(max_rows=100, max_bytes=1024**2) == [{'id': i} for i in range(8)]
        latest = run.journal.recovery_generation('action-1')
        assert rejected and latest['revision'] > 1 and latest['confirmed_commit_id'] != old_commit
        assert run.journal.recovery_state_refs('action-1', old_commit) == ()
        # Same original adoption is idempotent, including an old successful one.
        assert advance(run.journal, run.fence, 'action-1', None, old_commit)['revision'] == 1
        current = run.journal.execution_commit(latest['confirmed_commit_id'])
        current_refs = run.journal.recovery_state_refs('action-1', current['commit_id'])
        assert current_refs == tuple(current['prepared']['state'].values())
        before = run.journal.storage_usage()
        run.journal.clean_orphans(run.fence)
        assert not (run.directory / old_state['path']).exists()
        assert run.journal.storage_usage() < before
        for state in current_refs:
            StateArtifacts(run).read(state)
        execution = executions[-1]
        for prior in executions:
            prior._store.close()
        result = collect_published_orphans(execution._action, bounds=execution._bounds)
        assert result['blocked'] is None, result
        # Normal action cleanup may already have run the same actual collector.
        # The original physical GC receipt proves deletion and exact refund.
        with run.journal._connection() as db:
            receipt = db.execute('SELECT bytes,status,charge_id FROM runtime_dataflow_gc WHERE digest=?',
                                 (dropped[-1].digest,)).fetchone()
            assert receipt[:2] == (dropped[-1].size_bytes, 'done')
            assert db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' AND reservation_id=?",
                              (receipt[2],)).fetchone() == (0,)
        assert not execution._store.inspect(dropped[-1])
        assert run.journal.recovery_state_refs('action-1', old_commit) == ()
        # Real old sink inspection continues even though its intermediate state
        # file is now physically absent and its storage charge was removed.
        CommitCoordinator(execution._action).inspect_completed(old_fact, execution._sinks)
        execution._checkpoint._verify_whole_material(execution._checkpoint._last_image)


def test_ack_is_required_and_missing_material_keeps_previous_generation(tmp_path, monkeypatch):
    finish = CommitCoordinator._finish
    advance = RunJournal.advance_recovery_generation
    failures = []

    def require_ack(coordinator, fact, sinks, acknowledge, *, initial_dispatch=False):
        if fact['status'] != 'acked':
            with pytest.raises(RecoveryContractError, match='ACKed'):
                advance(coordinator.journal, coordinator.run.fence, coordinator.action.action_id, None, fact['commit_id'])
            failures.append('unacked')
        return finish(coordinator, fact, sinks, acknowledge, initial_dispatch=initial_dispatch)

    def missing(journal, fence, action_id, previous, commit_id):
        from demiflow.execution.journal.recovery_generations import _read_image
        decoded = _read_image(journal, action_id, commit_id, journal.execution_commit(commit_id)['prepared'])
        material = decoded[2]
        candidate = material[0]
        path = journal.directory / '.dataflow-store' / candidate.store_id / 'objects' / candidate.key
        raw = path.read_bytes()
        path.unlink()
        try:
            with pytest.raises(Exception):
                advance(journal, fence, action_id, previous, commit_id)
            assert journal.recovery_generation(action_id) is None
            with journal._connection() as db:
                assert db.execute('SELECT recovery_generation_revision FROM runtime_commits WHERE commit_id=?',
                                  (commit_id,)).fetchone() == (None,)
            failures.append('missing')
        finally:
            path.write_bytes(raw)  # Restore only the private test's deliberately corrupted object.
        return advance(journal, fence, action_id, previous, commit_id)

    monkeypatch.setattr(CommitCoordinator, '_finish', require_ack)
    monkeypatch.setattr(RunJournal, 'advance_recovery_generation', missing)
    with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread'):
        assert data.range(4).take_all(max_rows=16, max_bytes=65536) == [{'id': i} for i in range(4)]
        assert {'unacked', 'missing'} <= set(failures)
        assert run.journal.recovery_generation('action-1')['revision'] == 1


def test_failed_prepared_handoff_keeps_actual_pending_cut_holds(tmp_path, monkeypatch):
    import demiflow.execution.checkpoint.commit as commit_module

    def fail(point, commit_id):
        if point == 'after_prepare_before_record':
            raise AfterAck('before prepared')

    monkeypatch.setattr(commit_module, 'fault_point', fail)
    with pytest.raises(AfterAck):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread'):
            data.range(4).take_all(max_rows=16, max_bytes=65536)
    fact = run.journal.execution_commits('action-1')[-1]
    assert fact['status'] == 'pending' and fact['prepared'] is None
    with run.journal._connection() as db:
        holds = db.execute('SELECT status,pending_operation_id FROM runtime_artifact_closures '
                           'WHERE pending_commit_id=?', (fact['commit_id'],)).fetchall()
        assert holds and all(status == 'complete' and op for status, op in holds)
    assert run.journal.recovery_generation('action-1') is None


def test_final_completion_evidence_keeps_bytes_without_pinning_old_channel_frontiers(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.dataflow_codec import decode_wire
    from test_runtime_v3_public_budgets import _require_separate_stages
    _require_separate_stages(monkeypatch)
    original = DataflowCheckpointCoordinator._project_whole_image
    final = []

    def project(coordinator, *args):
        image = original(coordinator, *args)
        if image.cut.final:
            # Only this closed, entirely finished test graph is downgraded.
            # Every mandatory source/sink/channel root remains independently
            # material, and the original 13 validation is still executed.
            assert not image.resume_work_ids
            completed = set(image.completed_work.values())
            image = replace(image, material_roots=tuple(set(image.material_roots) - completed),
                            evidence_refs=tuple(completed))
            children = set()
            for ref in completed:
                work = decode_wire(b''.join(coordinator._store.read(ref, max_bytes=ref.size_bytes)),
                                   type_name='WorkCompletion', bounds=coordinator._physical.bounds)
                children.update(ArtifactRef(**dict(frontier['state_ref'])) for frontier in work.channels.values())
            final.append((coordinator, image, children))
        return image

    monkeypatch.setattr(DataflowCheckpointCoordinator, '_project_whole_image', project)
    with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', workers=8):
        assert data.range(5).map(lambda row: {'id': row['id'] + 1}).take_all(
            max_rows=16, max_bytes=65536) == [{'id': i} for i in range(1, 6)]
        coordinator, image, children = final[-1]
        assert children and image.evidence_refs
        coordinator._store.close()
        result = collect_published_orphans(coordinator._action, bounds=coordinator._physical.bounds)
        assert result['blocked'] is None, result
        for ref in image.evidence_refs:
            assert coordinator._store.inspect(ref)
        assert any(not coordinator._store.inspect(ref) for ref in children)
        # The original evidence is still read and authenticated; its audit-only
        # old channel carrier is no longer a transitive restore prerequisite.
        coordinator._verify_whole_material(image)
        with run.journal._connection() as db:
            assert db.execute("SELECT 1 FROM runtime_artifact_closures WHERE recovery_role='evidence' "
                              "AND status='complete'").fetchone()


def test_unknown_sink_publication_cannot_retire_candidate_material(tmp_path, monkeypatch):
    import demiflow.execution.checkpoint.commit as commit_module

    def fail(point, commit_id):
        if point == 'after_sink_commit_before_receipt':
            raise AfterAck('publication outcome not recorded')

    monkeypatch.setattr(commit_module, 'fault_point', fail)
    with pytest.raises(AfterAck):
        with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread'):
            data.range(3).take_all(max_rows=8, max_bytes=65536)
    fact = run.journal.execution_commits('action-1')[-1]
    assert fact['status'] == 'prepared' and fact['prepared'] is not None and not fact['receipts']
    assert run.journal.recovery_generation('action-1') is None
    with run.journal._connection() as db:
        assert db.execute("SELECT 1 FROM runtime_artifact_closures WHERE pending_commit_id=? AND status='complete'",
                          (fact['commit_id'],)).fetchone()
        assert db.execute('SELECT recovery_generation_revision FROM runtime_commits WHERE commit_id=?',
                          (fact['commit_id'],)).fetchone() == (None,)
    with pytest.raises(RecoveryContractError, match='ACKed'):
        run.journal.recovery_state_refs('action-1', fact['commit_id'])
