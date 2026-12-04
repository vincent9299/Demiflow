"""Q13: illegal original P, then independent legal no-P/P save/GC/cold paths."""
import pytest
from test_module_13_native_fixture import _bound_worker
from test_checkpoint_capture_registration import _coordinator, _membership
from demiflow.execution.contracts.dataflow_errors import DataflowError


@pytest.mark.parametrize('amount', [1024, 65536, 1048576])
def test_original_small_p_full_plan_is_rejected(tmp_path, amount):
    with _bound_worker(tmp_path) as (store, service, lease, work, client, worker_store):
        with pytest.raises(DataflowError, match='Sealed checkpoint P') as failed:
            _coordinator(store, service, work, checkpoint_storage_bytes=amount, transaction=False)
        assert failed.value.code == 'INVALID_CONTRACT'
        with service._journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_sources WHERE checkpoint_plan_key IS NOT NULL').fetchone() == (0,)


@pytest.mark.parametrize('proved_p', [False, True], ids=['no-P', 'proved-P'])
def test_proved_plan_save_ack_retirement_gc_and_cold_restore(tmp_path, proved_p):
    from demiflow.execution.contracts import local_boundary as local
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, encode_wire, compute_participant_id
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.storage.gc import collect_published_orphans
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import DriverArtifactPort
    from test_work_completion_contract import completion
    from test_runtime_v3_d import make_adapter, SINK_ID
    from test_module_13_checkpoint_alignment import _discard_original_unsubmitted_fixture_worker
    from output_v4_fixtures import write_rows
    # This independent positive has its own original storage budget. No legacy
    # small-P or 1 MiB prefix scenario has its inputs or bounds enlarged.
    with _bound_worker(tmp_path, ceiling=1024**3 if proved_p else 4*1024**2) as (store, service, lease, work, worker, worker_store):
        owner = _coordinator(store, service, work, transaction=False, proved_p=proved_p)
        physical, run = owner._physical, service._action.context
        graph, bounds = owner._boundary_graph(), physical.bounds
        amount = physical.checkpoint_storage_bytes
        if proved_p:
            assert amount > 0
            assert run.journal.checkpoint_plan_capacity(service._action.action_id,
                physical_digest=physical.plan_id) == amount
        manifest = write_rows([{'v':7}, {'v':8}], action_id=graph.action_id, sink_id=SINK_ID,
                              work=work, store=store, bounds=bounds)
        output = dict(output_id='0'*64, occurrence_id=graph.terminals[0], partition_id=work.partition_id,
            output_port='main', start_output=0, end_output=2, rows=2,
            data_ref=artifact_reference_fields(manifest), input_slices=[], blocks=[])
        output['output_id'] = local.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
        boundary = persist_completion_boundary(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
            prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
        done = completion(schema='demiflow.work_completion.v2', boundary_ref=boundary,
            run_id=run.ref.run_id, action_id=graph.action_id, attempt=run.attempt, fence=run.fence,
            plan_id=physical.plan_id, stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
            participant_id=compute_participant_id(work.stage_id, work.partition_id), allocation_id=lease.allocation_id,
            boot_id=lease.boot_id, assignment_epoch=3, sinks={SINK_ID:manifest})
        raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        store.retain_closure(ref, owner='original-natural-producer')
        cut = owner.begin(final=False, checkpoint_storage_bytes=amount, **_membership(work, lease))
        if proved_p:
            capture = owner.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
                works={work.work_id:work}, assignments={}, completed={work.work_id:ref})
        else:
            owner.contribute_completion(cut.cut_id, ref)
        sink = make_adapter(service._action, physical, store)
        image = owner.commit(cut.cut_id, sinks={SINK_ID:sink})
        assert run.journal.execution_commit(image.commit_id)['status'] == 'acked'
        assert ref in image.material_roots and image.contributions[0].local_boundary_ref in image.material_roots
        if proved_p:
            assert run.journal.source_binding(capture.capture_id) is None
            assert run.journal.ensure_checkpoint_plan_capacity(run.fence, graph.action_id, physical_digest=physical.plan_id)
        final = owner.begin(final=True, participants=(), work_specs={}, work_assignments={},
            completed_work={}, chunk_frontiers={}, handoff_completions={}, checkpoint_storage_bytes=amount)
        latest = owner.commit(final.cut_id, sinks={SINK_ID:sink})
        assert latest.contributions == image.contributions
        store.release_closure(ref, owner='original-natural-producer')
        _discard_original_unsubmitted_fixture_worker(service, lease)
        owner.close(); worker_store.close(); worker.close_work(); service.close(deadline_ms=1000)
        orphan = store.put(iter((b'actual-unreferenced-object',)), max_bytes=26, media_type='application/octet-stream')
        store.close()
        result = collect_published_orphans(service._action, bounds=bounds, max_objects=min(64,bounds.max_pending_events))
        assert not result['blocked'] and result['removed'] >= 1, result
        reopened = RunArtifactStore(root=store.root, store_id=store.store_id,
            journal=DriverArtifactPort(service._action, bounds=bounds), bounds=bounds)
        cold = DataflowCheckpointCoordinator(service._action, physical, store=reopened)
        before = run.journal.execution_commits(graph.action_id)
        try:
            assert not reopened.inspect(orphan)
            assert reopened.inspect(ref) and reopened.inspect(boundary) and reopened.inspect(manifest)
            recovered = cold.recover(sinks={SINK_ID:make_adapter(service._action, physical, reopened)})
            assert recovered == latest and recovered.contributions[0].sinks == {SINK_ID:manifest}
            assert run.journal.execution_commits(graph.action_id) == before
        finally:
            cold.close(); reopened.close()
