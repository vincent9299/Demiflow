"""Original terminal prefixes saved independently through real Worker storage."""
from dataclasses import asdict
from types import SimpleNamespace
import threading

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.operator_runtime import SCHEMA
from demiflow.execution.contracts.record_codec import decode_metadata, encode_frame
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.operator_progress import OperatorInputProgress
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.outputs.replay import PublishedRecordReader
from demiflow.execution.storage.streams import read_document
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpointSlot
from demiflow.execution.worker.operator_output import OperatorOutputBuffer
from demiflow.execution.worker.operator_snapshot import OperatorSnapshot, OperatorSnapshotHandle
from demiflow.execution.worker.operator_terminal import capture_operator_terminal
from demiflow.execution.worker.operator_unit import OperatorUnitBinding
from demiflow.execution.checkpoint.operator_validation import (
    validate_saved_operator_manifest, validate_saved_operator_runtime_transition,
)
from test_operator_checkpoint_journal import participants, output, cursor, saved_value, persist
from test_operator_checkpoint_storage import worker_store
from test_operator_checkpoint_worker import controller, receive
from test_runtime_v3_d import make_record


@pytest.mark.parametrize('remember', [True, False])
def test_terminal_keeps_original_prefix_while_next_input_runs_and_restores(tmp_path, monkeypatch, remember):
    with worker_store(tmp_path, kind='terminal', dataset=data.range(3)) as (
            execution, ledger, candidate, work, client, _, wire):
        bounds = execution._bounds
        from demiflow.execution.compiler_support.capabilities import operator_checkpoint_unit_limits
        physical = execution._physical
        limits = operator_checkpoint_unit_limits(execution._graph, stages=physical.stages,
            exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
            policy=physical.policy, bounds=bounds, output_rows=4)[candidate['unit']['occurrence_id']]
        original = execution._store.with_journal(client)
        _, members = participants(execution)
        source, _ = members['source']
        upstream, port, _, _ = output(execution, source, [0, 1], payload=lambda value: {'id': value})
        key, _, _ = persist(execution, ledger, saved_value(source, outputs=[upstream], cursor=cursor(source, 2)))
        assert ledger.confirm(key)
        ledger.finish(key)
        controls = None
        def register(value):
            ledger.register(value, work=work)
            controls.registered(value)
        controls, workspace, wake, received = controller(size=64 << 20, bounds=bounds, register=register)
        slot = OperatorCheckpointSlot(candidate['unit'], bounds=bounds, origin=candidate['origin'],
            capture=lambda _: None, persist=lambda *a, **kw: None, close_capture=lambda _: None,
            safe=lambda: True, capture_bytes=limits['capture_bytes'])
        progress = OperatorInputProgress(slot.unit, bounds=bounds, max_streams=1, max_ranges=8,
            max_pending=1, admit=lambda size: workspace.hold_queue(size) or (_ for _ in ()).throw(AssertionError('budget')))
        def frame_call(function, *args, retained=0, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=bounds.max_resident_bytes,
                            retained=retained + _frame_retained, **kwargs)
        outputs = OperatorOutputBuffer(unit_id=slot.unit_id, bounds=bounds, memory_bytes=1 << 20,
            max_rows=4, frame_call=frame_call, workspace=workspace)
        unit = OperatorUnitBinding(slot=slot, inputs=progress, outputs=outputs, kernel=None)
        services = SimpleNamespace(work=work, assignment=client._root._grant_assignment,
            store=original, bounds=bounds, check_stop=lambda: None)
        blocks = TerminalBlocks(services, work.partition_id, partitioned=False, frame_call=frame_call)
        from functools import partial
        blocks.bind_native_accounting(partial(workspace.account_native, bounds=bounds), bounds=bounds)
        occurrence = slot.unit['occurrence_id']
        node = ledger.nodes[occurrence]
        runner = SimpleNamespace(bounds=bounds, services=services, _operator_units={occurrence: unit},
            e=SimpleNamespace(_node_specs={occurrence: node}, _frame_workspace=workspace),
            _terminal_spec=node.kernel, _terminal_blocks=blocks, _terminal_rows=0, _terminal_bytes=0,
            _terminal_schema_ref=None, _terminal_non_mapping_values=False,
            _work_binding=(work, 1), _frame_call=frame_call)
        def runtime():
            return dict(schema=SCHEMA, output_positions={},
                metrics=dict(rows_input=runner._terminal_rows, rows_output=runner._terminal_rows),
                finished=False, closed_inputs=[], closed_outputs=[], emitted_eoi=[],
                finished_ports=[], input_eoi=[], input_drained=[])
        snapshot = OperatorSnapshot(unit, store=original, workspace=workspace, runtime=runtime,
            metadata_bytes=256 << 10 if remember else 10240, image_bytes=0, image_workspace=0,
            terminal=lambda: capture_operator_terminal(runner, occurrence))
        controls.add(slot)
        saved, release = threading.Event(), threading.Event()
        actual_persist = OperatorSnapshotHandle.persist
        bases = []
        def wait_first(handle):
            bases.append(handle.terminal_base)
            if handle.candidate['version'] == 1:
                saved.set()
                assert release.wait(5)
            return actual_persist(handle)
        monkeypatch.setattr(OperatorSnapshotHandle, 'persist', wait_first)
        def append(position):
            with slot.mutation():
                token = progress.begin(upstream['stream'], port, position)
                record = make_record(position, {'id': position}, bounds)
                blocks.append(record, encode_frame(record, bounds))
                runner._terminal_rows, runner._terminal_bytes = blocks.rows, blocks.bytes
                progress.absorbed(token)
        restored = None
        corrupt = None
        try:
            append(0)
            assert not controls.schedule() and controls.schedule()
            assert saved.wait(2)
            append(1)  # Business advances while the first original snapshot is saving.
            release.set()
            previous = first_head = None
            for version in (1, 2):
                if version == 2:
                    assert not controls.schedule() and controls.schedule()
                receive(controls, wake)
                saved_candidate, reference = received[-1]
                reads, read = [], original.read
                def observed(ref, **kwargs):
                    reads.append(ref)
                    return read(ref, **kwargs)
                with monkeypatch.context() as observe:
                    observe.setattr(original, 'read', observed)
                    head = validate_saved_operator_manifest(reference, store=original, bounds=bounds,
                        node=node, previous=previous)
                assert set(head['state_refs']) == {'terminal'}
                assert 'runtime' in head
                terminal_ref = ArtifactRef(**head['state_refs']['terminal'])
                assert reads.count(terminal_ref) == 1
                terminal = decode_metadata(read_document(terminal_ref, original, bounds), bounds)
                assert terminal['rows'] == version and head['inputs'][0]['completed'] == ((0, version),)
                if remember:
                    assert snapshot.pending_terminal_base.reference == terminal_ref
                else:
                    assert snapshot.pending_terminal_base is None
                assert snapshot.terminal_base is bases[-1]  # Saving alone confers no confirmation.
                key, _, _ = persist(execution, ledger, head)
                assert ledger.confirm(key)
                ledger.finish(key)
                controls.confirm(saved_candidate)
                if remember:
                    assert snapshot.terminal_base.reference == terminal_ref
                else:
                    assert snapshot.terminal_base is None
                assert snapshot.pending_terminal_base is None
                previous = head
                if version == 1:
                    first_head = head
            assert runner._capture_cleanup_roots == []
            assert bases[0] is None
            assert bases[1].rows == 1 if remember else bases[1] is None
            from demiflow.execution.storage.segments import _read
            index = _read(original, ArtifactRef(**terminal['partitions'][0]['data_ref']), bounds)
            assert [entry['rows'] for entry in index['children']] == ([1, 1] if remember else [2])
            # Existing terminal restore consumes the exact original persisted prefix.
            restored = TerminalBlocks(services, work.partition_id, partitioned=False, frame_call=frame_call)
            restored.restore(terminal)
            assert restored.rows == 2
            reader = PublishedRecordReader({'manifest': terminal}, store=original, bounds=bounds)
            try:
                assert [reader.pop()[2] for _ in range(2)] == [0, 1]
                with pytest.raises(StopIteration):
                    reader.peek()
            finally:
                reader.close()
            changed = thaw_json(previous)
            changed['candidate']['origin']['work_id'] = 'f' * 64
            from demiflow.execution.checkpoint.operator_validation import _terminal
            with pytest.raises(DataflowError, match='original candidate work'):
                _terminal(changed, store=original, bounds=bounds)
            # Row counts alone cannot replace an already confirmed Agent result.
            corrupt = TerminalBlocks(services, work.partition_id, partitioned=False, frame_call=frame_call)
            for position in (0, 1):
                record = make_record(position, {'id': 999 if position == 0 else position}, bounds)
                corrupt.append(record, encode_frame(record, bounds))
            bad_manifest = dict(terminal, partitions=corrupt.manifest_partitions())
            for part in bad_manifest['partitions']:
                part.setdefault('block_partition', None)
            bad_manifest['bytes'] = sum(part['bytes'] for part in bad_manifest['partitions'])
            from demiflow.execution.contracts.recovery_contract import document
            raw = document(bad_manifest)
            ref = original.put(iter((raw,)), max_bytes=len(raw), media_type=terminal_ref.media_type)
            changed = thaw_json(previous)
            changed['state_refs']['terminal'] = asdict(ref)
            with pytest.raises(DataflowError, match='confirmed records|immutable output leaf changed'):
                validate_saved_operator_runtime_transition(first_head, changed, store=original, bounds=bounds)
            from demiflow.execution.contracts.operator_checkpoint import encode_operator_manifest, operator_manifest_media
            raw = encode_operator_manifest(changed, bounds=bounds)
            ref = original.put(iter((raw,)), max_bytes=len(raw), media_type=operator_manifest_media(changed))
            with pytest.raises(DataflowError, match='confirmed records|immutable output leaf changed'):
                validate_saved_operator_manifest(ref, store=original, bounds=bounds, previous=first_head)
            # A new sealed terminal cannot omit the durable terminal state.
            missing = thaw_json(previous)
            del missing['state_refs']['terminal']
            raw = encode_operator_manifest(missing, bounds=bounds)
            ref = original.put(iter((raw,)), max_bytes=len(raw), media_type=operator_manifest_media(missing))
            with pytest.raises(DataflowError, match='sealed state adapter'):
                validate_saved_operator_manifest(ref, store=original, bounds=bounds,
                    unit_spec=dict(state_adapter='terminal', stage_id=work.stage_id,
                        limits=dict(output_streams=0, output_ranges=0, output_segments=0)), node=node)
        finally:
            release.set()
            controls.stop(deadline=controls.deadline)
            snapshot.close()
            if restored is not None:
                restored.close()
            if corrupt is not None:
                corrupt.close()
            blocks.close()
            outputs.close()
            workspace.release_queue(progress.reserved_bytes)
            original.close()
            # Closed forest metadata remains an actual holding until its
            # original business owner is released, just as in runner cleanup.
            runner._terminal_blocks = None
            blocks = restored = None
            import gc
            gc.collect()
            assert workspace.query() == workspace.limit
