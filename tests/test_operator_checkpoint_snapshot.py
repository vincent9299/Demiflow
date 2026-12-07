"""One source unit saves real candidate-scoped files and confirms exact deltas."""
from types import SimpleNamespace
from copy import deepcopy

import pytest

from demiflow.data.sources import RangeSource
from demiflow.execution.checkpoint.operator_validation import validate_saved_operator_manifest
from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
from demiflow.execution.contracts.operator_runtime import SCHEMA, decode_operator_runtime, validate_operator_runtime_head
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_progress import OperatorInputProgress
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.sources.source_readers import RangeReader
from demiflow.execution.storage.streams import read_document
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpointSlot
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from demiflow.execution.worker.operator_snapshot import OperatorSnapshot
from demiflow.execution.worker.operator_unit import OperatorUnitBinding
from demiflow.execution.worker.source_chunks import SourceWindowUse
from demiflow.execution.contracts.execution_shares import SourceWindowGrant, source_unit_window_bound
from test_operator_checkpoint_journal import persist
from test_operator_checkpoint_storage import worker_store
from test_operator_checkpoint_worker import controller, receive


def test_two_independent_source_versions_use_real_worker_storage_and_exact_new_output(tmp_path):
    with worker_store(tmp_path, kind='source') as (execution, ledger, candidate, work, client, _, wire):
        bounds = execution._bounds
        original = execution._store.with_journal(client)
        controls = None
        def register(value):
            ledger.register(value, work=work)
            controls.registered(value)
        controls, workspace, wake, received = controller(size=8 << 20, bounds=bounds, register=register)
        slot = OperatorCheckpointSlot(candidate['unit'], bounds=bounds, origin=candidate['origin'],
            capture=lambda _: None, persist=lambda *a, **kw: None, close_capture=lambda _: None,
            safe=lambda: True, capture_bytes=1 << 20, flush_delay_seconds=1)
        progress = OperatorInputProgress(slot.unit, bounds=bounds, max_streams=0, max_ranges=0,
            max_pending=0, admit=lambda size: workspace.hold_queue(size) or (_ for _ in ()).throw(AssertionError('budget')))
        source_bytes = 4096 + source_unit_window_bound(bounds=bounds).peak_bytes
        assert workspace.hold_queue(source_bytes)
        def admit_source(size):
            assert size <= source_bytes
        source_window = SourceWindowUse(bounds=bounds, admit=admit_source)
        outputs = OperatorOutputBuffer(unit_id=slot.unit_id, bounds=bounds, memory_bytes=1 << 20,
            max_rows=4, frame_call=lambda function, *a, **kw: function(*a, **kw), workspace=workspace)
        unit = OperatorUnitBinding(slot=slot, inputs=progress, outputs=outputs, kernel=None,
                                   source_window=source_window)
        source = slot.unit['occurrence_id']
        snapshot = next(value for value in execution._physical.sources if value.source_id == source)
        split = next(value for value in execution._physical.splits if value.split_id == slot.unit['scope_id'])
        reader = RangeReader(snapshot, services=SimpleNamespace(store=original, bounds=bounds,
            assignment=None, check_stop=lambda: None,
            programs={source: SimpleNamespace(value=RangeSource(3))}))
        reader.open(split, None)
        edge = next(value for value in execution._graph.edges if value.producer == source)
        target = ledger.stages[edge.consumer].partitions[0]
        stream = dict(producer_unit_id=operator_unit_id(slot.unit, bounds=bounds), edge_id=edge.edge_id,
            output_port=edge.output_port, target_partition=target, route_epoch=0)
        def runtime():
            return dict(schema=SCHEMA, output_positions=outputs.next_positions,
                metrics=dict(rows_input=0, rows_output=sum(outputs.next_positions.values())),
                finished=False, closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[],
                input_eoi=[], input_drained=[])
        saver = OperatorSnapshot(unit, store=original, workspace=workspace, runtime=runtime,
            metadata_bytes=256 << 10, image_bytes=0, image_workspace=0, source=reader, source_window=source_window)
        controls.add(slot)
        try:
            previous = None
            for ordinal in range(2):
                with slot.mutation():
                    source_window.install(SourceWindowGrant(str(ordinal + 1), 1, bounds.max_row_bytes))
                    record = reader.next_record().record
                    source_window.accept(record)
                    outputs.append(record, streams=[stream])
                    reader.acknowledge_output()
                assert not controls.schedule()  # The exact original candidate registers first.
                assert controls.schedule()
                assert not source_window.can_read() and source_window._current is None
                receive(controls, wake)
                saved_candidate, reference = received[-1]
                value = validate_saved_operator_manifest(reference, store=original, bounds=bounds)
                assert value['candidate'] == saved_candidate
                assert value['candidate']['version'] == ordinal + 1
                assert value['source_cursor']['next_sequence'] == ordinal + 1
                assert not value['source_cursor']['pending_refs']
                output, = value['outputs']
                assert output['coverage'] == ((0, ordinal + 1),)
                part, = output['segments']
                assert part['coverage'] == ((ordinal, ordinal + 1),)
                replay = list(OperatorReplay(part, stream=stream, represented=[], store=original, bounds=bounds))
                assert replay == [(record, ordinal)]
                from demiflow.execution.contracts.operator_checkpoint import inline_operator_runtime
                restored_runtime = inline_operator_runtime(value, bounds=bounds)
                assert 'runtime' not in value['state_refs']
                assert restored_runtime['output_positions'] == {edge.output_port: ordinal + 1}
                usage, = restored_runtime['source_window_usage']
                assert usage['grant']['grant_id'] == str(ordinal + 1)
                assert usage['consumed_rows'] == 1 and usage['consumed_bytes'] == record.encoded_bytes
                key, checked_ref, _ = persist(execution, ledger, value)
                assert checked_ref == reference and ledger.confirm(key)
                ledger.finish(key)
                controls.confirm(saved_candidate)
                assert slot.version == ordinal + 1 and saver.pending is None
                assert not source_window.snapshot()
                assert not saver.previous[0]['segments']  # Never pin the entire historic output chain.
                previous = value
            assert previous is not None and set(wire.frames) == {'demiflow.runtime_wire.v15'}
        finally:
            controls.stop(deadline=controls.deadline)
            saver.close()
            reader.close()
            outputs.close()
            workspace.release_queue(progress.reserved_bytes)
            workspace.release_queue(source_bytes)
            original.close()
            assert workspace.query() == workspace.limit


def test_runtime_cannot_hide_material_change_output_position_or_drop_eoi():
    from test_runtime_v3_x import make_bounds
    from test_operator_checkpoint_contract import manifest
    bounds = make_bounds()
    value = dict(schema=SCHEMA, output_positions={'main': 80},
        metrics=dict(rows_input=80, rows_output=80), finished=False,
        closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[],
        input_eoi=[['in', 'producer']], input_drained=[])
    head = manifest()
    assert validate_operator_runtime_head(value, head, bounds=bounds)
    changed = deepcopy(value)
    changed['material_ref'] = head['outputs'][0]['segments'][0]['material']
    with pytest.raises(DataflowError, match='unexpected or missing fields'):
        decode_operator_runtime(changed, bounds=bounds)
    changed = deepcopy(value)
    changed['output_positions']['main'] = 79
    with pytest.raises(DataflowError, match='coverage exceeds'):
        validate_operator_runtime_head(changed, head, bounds=bounds)
    changed = deepcopy(value)
    changed['finished'] = True
    with pytest.raises(DataflowError, match='completion differs'):
        validate_operator_runtime_head(changed, head, bounds=bounds)
    changed = deepcopy(value)
    changed['input_eoi'] = []
    with pytest.raises(DataflowError, match='regressed'):
        validate_operator_runtime_head(changed, head, bounds=bounds, previous=value)


def test_completion_capture_detaches_evidence_before_background_persistence():
    from demiflow.execution.contracts.operator_checkpoint import decode_operator_completion
    from test_runtime_v3_x import make_bounds
    from test_operator_checkpoint_contract import manifest
    value = dict(reason='input_exhausted', evidence_refs=[
        deepcopy(manifest()['outputs'][0]['segments'][0]['material'])])
    captured = decode_operator_completion(value, bounds=make_bounds())
    digest = captured['evidence_refs'][0]['digest']
    value['reason'] = 'demand_satisfied'
    value['evidence_refs'][0]['digest'] = '0' * 64
    value['evidence_refs'].clear()
    assert captured['reason'] == 'input_exhausted'
    assert captured['evidence_refs'][0]['digest'] == digest


def test_sealed_kernel_snapshot_restores_original_input_membership_and_output_counter(tmp_path):
    from demiflow import data
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_module_09_kernel_work_binding import bound_services
    from test_operator_checkpoint_journal import participants, output, cursor, saved_value
    with worker_store(tmp_path, dataset=data.range(3).select_columns(['id'])) as (
            execution, ledger, candidate, work, client, _, wire):
        bounds = execution._bounds
        original = execution._store.with_journal(client)
        _, members = participants(execution)
        source, _ = members['source']
        upstream, port, _, _ = output(execution, source, [0], payload=lambda position: {'id': position})
        key, _, _ = persist(execution, ledger, saved_value(source, outputs=[upstream], cursor=cursor(source, 1)))
        assert ledger.confirm(key)
        ledger.finish(key)
        record, ordinal = next(iter(OperatorReplay(upstream['segments'][0], stream=upstream['stream'],
            represented=[], store=original, bounds=bounds)))
        node = next(node for node in execution._graph.nodes if node.occurrence_id == candidate['unit']['occurrence_id'])
        from demiflow.execution.kernels.operator_image_budget import operator_image_memory
        from demiflow.execution.worker.checkpoint_budget import checkpoint_row_format_bound
        frame, body, codec, _ = checkpoint_row_format_bound(execution._graph,
            exchanges=execution._physical.exchanges, sources=execution._physical.sources,
            splits=execution._physical.splits, policy=execution._physical.policy, bounds=bounds)
        image_memory = operator_image_memory(node.kernel, occurrence_id=node.occurrence_id,
            partition_id=work.partition_id, bounds=bounds, record_bytes=frame, record_memory_bytes=body + codec)
        assert image_memory is not None and image_memory.pending_inputs == 0
        svc = bound_services(store=original, bounds=bounds)
        svc.work, svc.assignment_epoch = work, 1
        svc.assignment = client._root._grant_assignment
        controls = None
        def register(value):
            ledger.register(value, work=work)
            controls.registered(value)
        controls, workspace, wake, received = controller(size=16 << 20, bounds=bounds, register=register)
        kernel = OperatorKernel(node.kernel, services=svc, partition_id=work.partition_id)
        slot = OperatorCheckpointSlot(candidate['unit'], bounds=bounds, origin=candidate['origin'],
            capture=lambda _: None, persist=lambda *a, **kw: None, close_capture=lambda _: None,
            safe=lambda: True, capture_bytes=2 << 20)
        progress = OperatorInputProgress(slot.unit, bounds=bounds, max_streams=1, max_ranges=8,
            max_pending=1, admit=lambda size: workspace.hold_queue(size) or (_ for _ in ()).throw(AssertionError('budget')))
        outputs = OperatorOutputBuffer(unit_id=slot.unit_id, bounds=bounds, memory_bytes=1 << 20,
            max_rows=4, frame_call=lambda function, *a, **kw: function(*a, **kw), workspace=workspace)
        unit = OperatorUnitBinding(slot=slot, inputs=progress, outputs=outputs, kernel=kernel)
        edge = next(edge for edge in execution._graph.edges if edge.producer == node.occurrence_id)
        stream = dict(producer_unit_id=slot.unit_id, edge_id=edge.edge_id, output_port=edge.output_port,
            target_partition=ledger.stages[edge.consumer].partitions[0], route_epoch=0)
        def runtime():
            return dict(schema=SCHEMA, output_positions=outputs.next_positions,
                metrics=dict(rows_input=1, rows_output=1), finished=False, closed_inputs=[],
                closed_outputs=[], emitted_eoi=[], finished_ports=[], input_eoi=[], input_drained=[])
        saver = OperatorSnapshot(unit, store=original, workspace=workspace, runtime=runtime,
            metadata_bytes=256 << 10, image_bytes=image_memory.image_bytes,
            image_workspace=image_memory.workspace_bytes)
        controls.add(slot)
        restored = None
        try:
            kernel.start()
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED: (.*capture subwindow|kernel image exceeds state byte budget)'):
                kernel.snapshot(capture_bytes=1, capture_workspace=image_memory.workspace_bytes)
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED: (.*capture subwindow|record frame codec workspace exceeds original resident budget.*)'):
                kernel.snapshot(capture_bytes=image_memory.image_bytes, capture_workspace=1)
            admitted = []
            image = kernel.snapshot(capture_bytes=image_memory.image_bytes,
                capture_workspace=image_memory.workspace_bytes, capture_admit=admitted.append)
            assert len(image) <= image_memory.image_bytes and admitted
            assert max(admitted) <= image_memory.workspace_bytes
            with slot.mutation():
                admission = progress.begin(upstream['stream'], port, ordinal)
                emitted = list(kernel.push(port, record, input_token=admission.token))
                assert len(emitted) == 1
                outputs.append(emitted[0], streams=[stream])
                progress.absorbed(admission)
            assert not controls.schedule()
            assert controls.schedule()
            receive(controls, wake)
            saved_candidate, reference = received[-1]
            value = validate_saved_operator_manifest(reference, store=original, bounds=bounds)
            assert value['inputs'][0]['completed'] == ((0, 1),)
            key, _, _ = persist(execution, ledger, value)
            assert ledger.confirm(key)
            ledger.finish(key)
            controls.confirm(saved_candidate)
            kernel.close()
            restored = OperatorKernel(node.kernel, services=svc, partition_id=work.partition_id)
            restored.bind_operator_inputs()
            image = reference if 'kernel' in value else ArtifactRef(**value['state_refs']['kernel'])
            if 'kernel' in value:
                from dataclasses import replace
                with pytest.raises(DataflowError, match='authenticated head'):
                    restored._bind_operator_restore(replace(image, key='foreign-key'),
                        unit=slot.unit, manifest=value, manifest_ref=reference)
            restored._bind_operator_restore(image, unit=slot.unit, manifest=value, manifest_ref=reference)
            restored.restore(image)
            restored.start()
            from demiflow.execution.contracts import state_codec
            image = state_codec.loads(restored.snapshot(), max_bytes=bounds.max_state_bytes)
            assert image['output_cursor'] == 1
            assert restored.pending_input_tokens() == ()
            assert list(OperatorReplay(value['outputs'][0]['segments'][0], stream=stream,
                represented=[], store=original, bounds=bounds)) == [(emitted[0], 0)]
        finally:
            controls.stop(deadline=controls.deadline)
            if restored is not None:
                restored.close()
            kernel.close()
            saver.close()
            outputs.close()
            workspace.release_queue(progress.reserved_bytes)
            original.close()
            assert workspace.query() == workspace.limit
