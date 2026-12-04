"""13 proves actual local material before original publication and recovery."""
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import WorkerEvent, thaw_json
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_checkpoint_capture_registration import _coordinator, _contribution, _membership
from test_module_13_native_fixture import _bound_worker
from test_runtime_v3_d import make_record, make_adapter, SINK_ID


@contextmanager
def saved_boundary(tmp_path, *, rows=(), legacy_manifest=False, storage_bytes=1 << 20):
    with _bound_worker(tmp_path) as (store, service, lease, work, _, worker_store):
        coordinator = _coordinator(store, service, work, checkpoint_storage_bytes=storage_bytes)
        bounds = coordinator._physical.bounds
        graph = coordinator._boundary_graph()
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=storage_bytes, **_membership(work, lease))
        registration = coordinator.register_capture(cut.cut_id,
            logical_unit=(work.stage_id, work.partition_id), works={work.work_id: work},
            assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)}, completed={})
        from demiflow.execution.contracts.record_codec import encode_frame
        from demiflow.execution.contracts.recovery_contract import document
        from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
        from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
        writer = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None),
                                work.partition_id, partitioned=False)
        try:
            for i, row in enumerate(rows):
                record = make_record(i, row, bounds)
                writer.append(record, encode_frame(record, bounds))
            manifest = build_work_manifest(action_id=graph.action_id, sink_id=SINK_ID, work=work,
                partitions=writer.manifest_partitions(), columns=list(rows[0]) if rows else None,
                schema_ref=None, non_mapping_values=False, bounds=bounds)
            if legacy_manifest:
                from demiflow.execution.contracts.dataflow_codec import _MANIFEST_SCHEMA, MANIFEST_MEDIA
                manifest = dict(schema=_MANIFEST_SCHEMA, sink_id=SINK_ID, partition_id=work.partition_id,
                    rows=manifest['rows'], bytes=manifest['bytes'], columns=manifest['columns'],
                    data_ref=manifest['partitions'][0]['data_ref'])
            raw = document(manifest, bounds.max_control_bytes)
            sink = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        finally:
            writer.close()
        output = dict(output_id=identity('placeholder'), occurrence_id=graph.terminals[0],
            partition_id=work.partition_id, output_port='main', start_output=0,
            end_output=len(rows), rows=len(rows), data_ref=artifact_reference_fields(sink) if rows else None,
            input_slices=[], blocks=[])
        output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
        boundary = dict(schema=contract.LOCAL_BOUNDARY_SCHEMA, cut_id=cut.cut_id,
            work_id=work.work_id, plan_revision=0, inputs=[], outputs=[output],
            pending_inputs=[], gaps=[], state_ids=[])
        raw = contract.encode_local_boundary(boundary, bounds=bounds)
        saver_store = worker_store.scoped(None, bounds=bounds, checkpoint_id=cut.cut_id,
                                         checkpoint_capture_id=registration.capture_id)
        try:
            ref = saver_store.put(iter((raw,)), max_bytes=len(raw), media_type=contract.LOCAL_BOUNDARY_MEDIA)
        finally:
            saver_store.close()
        contribution = replace(_contribution({'cut_id': cut.cut_id}, lease, work),
            schema='demiflow.dataflow_cut_contribution.v5', sinks={SINK_ID: sink}, local_boundary_ref=ref)
        digest = contract.local_boundary_digest(**{key: boundary[key] for key in
            ('cut_id', 'work_id', 'plan_revision', 'inputs', 'outputs', 'pending_inputs')}, state_digests={}, bounds=bounds)
        run = service._action.context
        payload = dict(cut_id=cut.cut_id, capture_id=registration.capture_id, boundary_digest=digest,
            output_frontier=dict(work_id=work.work_id, outputs=[{k: v for k, v in output.items() if k != 'data_ref'}]))
        captured = WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_captured', identity('captured'),
            run.ref.run_id, run.attempt, run.fence, lease.allocation_id, lease.boot_id, 0,
            'scope', 1, None, payload, work.work_id, 3)
        saved = replace(captured, kind='checkpoint_saved', operation_id=identity('saved'),
            payload=dict(cut_id=cut.cut_id, capture_id=registration.capture_id, boundary_digest=digest,
                contribution_wire=encode_wire(contribution, type_name='CutContribution', bounds=bounds).decode()))
        try:
            yield coordinator, registration, captured, saved, contribution, store, service
        finally:
            coordinator.close()


def test_transaction_saved_boundary_uses_original_lease_and_fixed_digest_before_contribution(tmp_path):
    with saved_boundary(tmp_path) as (coordinator, registration, captured, saved, value, _, _):
        with pytest.raises(DataflowError, match='authenticated saved capture'):
            coordinator.contribute(value)
        with pytest.raises(DataflowError, match='original captured frontier'):
            coordinator.contribute_saved(registration.capture_id, value, event=saved)
        with pytest.raises(DataflowError, match='registered original owner'):
            coordinator.observe_captured(replace(captured, attempt=captured.attempt + 1,
                payload=thaw_json(captured.payload)))
        coordinator.observe_captured(captured)
        coordinator.observe_captured(captured)
        with pytest.raises(DataflowError, match='fixed capture digest'):
            coordinator.contribute_saved(registration.capture_id, value,
                event=replace(saved, payload={**thaw_json(saved.payload), 'boundary_digest': 'a' * 64}))
        assert not coordinator._pending[value.cut_id].contributions
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        with pytest.raises(DataflowError, match='authenticated saved capture'):
            coordinator.contribute(value)  # Cache presence must not open a second entry.
        coordinator.abort_pending(registration.request, reason='end test')


@pytest.mark.parametrize('rows', [(), ({'value': 4}, {'value': 5})])
def test_transaction_original_ack_and_recovery_recheck_saved_boundary_and_terminal_manifest(tmp_path, rows):
    with saved_boundary(tmp_path, rows=rows) as (coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        sink = make_adapter(service._action, coordinator._physical, store)
        with pytest.raises(DataflowError, match='original confirmed boundary'):
            coordinator.confirmed_prefix(None, value.work_id)
        from test_module_13_native_fixture import receipt_driver
        driver = receipt_driver(coordinator, registration, value)
        image = coordinator.commit(value.cut_id, sinks={SINK_ID: sink},
                                   preflight_receipts=driver._preflight_publication_receipts)
        assert service._journal.execution_commit(image.commit_id)['status'] == 'acked'
        assert value.local_boundary_ref in image.material_roots
        assert image.resume_work_ids == (value.work_id,)
        prefix = coordinator.confirmed_prefix(image, value.work_id)
        assert sum(item['end_output'] for item in prefix['output_positions']) == len(rows)
        with pytest.raises(DataflowError, match='original confirmed boundary'):
            coordinator.confirmed_prefix(replace(image), value.work_id)
        recovered = coordinator.recover(sinks={SINK_ID: sink})
        assert recovered == image
        assert coordinator.confirmed_prefix(recovered, value.work_id) == prefix


@pytest.mark.parametrize('kind', ['captured', 'completed'])
def test_transaction_active_checkpoint_rejects_legacy_manifest_without_original_work_identity(tmp_path, kind):
    from demiflow.execution.outputs.checkpoint_evidence import completed_terminal_evidence
    from test_work_completion_contract import completion
    with saved_boundary(tmp_path, rows=({'value': 4},), legacy_manifest=True) as (
            coordinator, registration, captured, saved, value, store, service):
        if kind == 'captured':
            coordinator.observe_captured(captured)
            coordinator.contribute_saved(registration.capture_id, value, event=saved)
            with pytest.raises(DataflowError, match='Sink artifact media type differs'):
                coordinator.commit(value.cut_id, sinks={SINK_ID:
                    make_adapter(service._action, coordinator._physical, store)})
        else:
            context = service._action.context
            work = registration.request.work_specs[value.work_id]
            done = completion(run_id=context.ref.run_id, action_id=service._action.action_id,
                attempt=context.attempt, fence=context.fence, plan_id=coordinator._physical.plan_id,
                stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
                participant_id=value.participant_id, allocation_id=value.allocation_id, boot_id=value.boot_id,
                assignment_epoch=value.assignment_epoch, sinks=value.sinks)
            with pytest.raises(DataflowError, match='Sink artifact media type differs'):
                completed_terminal_evidence(done, graph=coordinator._boundary_graph(),
                    physical=coordinator._physical, store=store, bounds=coordinator._physical.bounds)
            assert not coordinator._pending[value.cut_id].contributions
        assert not service._journal.execution_commits(service._action.action_id)
        coordinator.abort_pending(registration.request, reason='legacy output rejected')


def test_transaction_actual_natural_completion_can_finish_unused_capture_but_not_replace_fixed_boundary(tmp_path):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from test_work_completion_contract import completion
    with saved_boundary(tmp_path) as (coordinator, registration, captured, _, value, store, service):
        context = service._action.context
        work = registration.request.work_specs[value.work_id]
        done = completion(run_id=context.ref.run_id, action_id=service._action.action_id,
            attempt=context.attempt, fence=context.fence, plan_id=coordinator._physical.plan_id,
            stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
            participant_id=value.participant_id, allocation_id=value.allocation_id, boot_id=value.boot_id,
            assignment_epoch=value.assignment_epoch, sinks=value.sinks)
        raw = encode_wire(done, type_name='WorkCompletion', bounds=coordinator._physical.bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        event = replace(captured, kind='checkpoint_completed', payload=dict(cut_id=value.cut_id,
            capture_id=registration.capture_id, completion_ref=artifact_reference_fields(ref)))
        result = coordinator.contribute_completed_capture(event)
        assert result.completion_ref == ref and result.local_boundary_ref is None
        coordinator.abort(registration.request.cut_id, reason='complete test')
        assert service._journal.source_binding(registration.capture_id) is None
    with saved_boundary(tmp_path / 'fixed') as (coordinator, registration, captured, _, value, store, service):
        coordinator.observe_captured(captured)
        event = replace(captured, kind='checkpoint_completed', payload=dict(cut_id=value.cut_id,
            capture_id=registration.capture_id, completion_ref=artifact_reference_fields(ref)))
        with pytest.raises(DataflowError, match='already fixed local capture'):
            coordinator.contribute_completed_capture(event)
