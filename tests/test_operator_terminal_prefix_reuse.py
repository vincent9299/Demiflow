"""Confirmed terminal deltas retain original bytes and transactional custody."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    encode_operator_manifest, operator_manifest_media, operator_candidate_id, operator_unit_id,
)
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.contracts.record_codec import encode_frame, decode_metadata
from demiflow.execution.storage.segments import RecordBlocks, SegmentForest, RECORDS_MEDIA, _read
from demiflow.execution.storage.block_capture import capture_record_blocks
from demiflow.execution.storage.streams import read_document
from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
from demiflow.execution.worker.snapshot import frozen_terminal_outputs, _CompletionTerminalCapture
from demiflow.execution.worker.dataflow_graph_runner import _capture_sink_manifests
from demiflow.execution.worker.operator_terminal import TerminalPrefixBase
from demiflow.execution.checkpoint.operator_control import OperatorCheckpointControl
from demiflow.execution.checkpoint.operator_workspace import OperatorVerificationWorkspace
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_d import make_record
from test_runtime_v3_c import make
from _operator_ledger_fixture import prepared
from test_operator_checkpoint_journal import participants, saved_value


@pytest.mark.parametrize('rotate', [False, True])
@pytest.mark.parametrize('small_index', [False, True])
def test_incremental_saver_preserves_existing_forests_and_folds_full_index_page(tmp_path, rotate, small_index):
    with store_fixture(tmp_path) as (_, store, _):
        bounds = replace(store._bounds, max_depth=4)
        work = PartitionWork('demiflow.partition_work.v1', identity('work'), 'stage', 'partition', (), ())
        services = NS(store=store, bounds=bounds, work=work,
            assignment=NS(action_id='action-1', plan_id=identity('plan'), plan_revision=0))
        def frame(function, *args, retained=0, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=bounds.max_resident_bytes,
                            retained=retained + _frame_retained, **kwargs)
        budget = (dict(payload_bytes=bounds.max_batch_bytes + bounds.max_row_bytes, metadata_bytes=8192)
                  if small_index else None)
        blocks = RecordBlocks(store, bounds, work.partition_id, partitioned=False, check_stop=lambda: None,
                              budget=budget)
        base, observed, previous = None, [], None
        try:
            for position in range(13):
                if position < 12:  # The last capture has an empty new suffix.
                    record = make_record(position, {'id': position}, bounds)
                    blocks.append(record, encode_frame(record, bounds))
                if position == 0 or rotate and position == 7:
                    blocks.flush()  # Existing forest; later rotation invalidates the local hint.
                captured = capture_record_blocks(blocks, bounds=bounds)
                frozen = frozen_terminal_outputs(work=work, services=services,
                    terminal_spec=make('KernelSpec', kind='write_lance', configuration={}),
                    blocks=captured, schema_ref=None, non_mapping_values=False,
                    prepared_sinks={}, metadata_bytes=0)
                owner = _CompletionTerminalCapture(frozen, services, frame)
                try:
                    saved = _capture_sink_manifests(frozen, services=services, final=False,
                        retained_metadata=(), save_owner=owner, terminal_base=base)['write_lance']
                    base = TerminalPrefixBase.saved(frozen, saved)
                    manifest = decode_metadata(read_document(saved, store, bounds), bounds)
                    assert manifest['rows'] == min(position + 1, 12)
                    if previous is not None:
                        from demiflow.execution.outputs.ranges import verify_prefix
                        verify_prefix(previous['partitions'][0], manifest['partitions'][0],
                                      store=store, bounds=bounds, schema_ref=None)
                    previous = manifest
                    observed.append(_read(store, ArtifactRef(**manifest['partitions'][0]['data_ref']), bounds))
                finally:
                    owner.close()
            def codec(function, *args, retained_input=0, **kwargs):
                return frame(function, *args, retained=retained_input, **kwargs)
            records = blocks.records(manifest['partitions'], codec_call=codec)
            try:
                assert [row[0] for row in records] == [{'id': i} for i in range(12)]
            finally:
                records.close()
            assert max(len(node['children']) for node in observed) <= bounds.max_depth + 1
            if not small_index:
                assert any(any(child['height'] > 0 for child in node['children']) for node in observed)
        finally:
            blocks.close()


def terminal_value(execution, candidate, work, *, count=2):
    store, bounds = execution._store, execution._bounds
    forest = SegmentForest(store, bounds)
    for position in range(count):
        raw = encode_frame(make_record(position, {'original': position}, bounds), bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORDS_MEDIA)
        forest.append(ref, rows=1, coalesce=True)
    node = next(node for node in execution._graph.nodes if node.occurrence_id == candidate['unit']['occurrence_id'])
    manifest = build_work_manifest(action_id=execution._action.action_id,
        sink_id=node.kernel.configuration.get('sink_id', node.kernel.kind), work=work,
        partitions=[dict(partition_id=work.partition_id, data_ref=asdict(forest.seal()), rows=count, bytes=forest.bytes)],
        columns=['original'], schema_ref=None, non_mapping_values=False, bounds=bounds)
    raw = document(manifest)
    terminal = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    from demiflow.execution.contracts.operator_runtime import SCHEMA, MEDIA
    runtime = dict(schema=SCHEMA, output_positions={}, metrics=dict(rows_input=count, rows_output=count),
        finished=False, closed_inputs=[], closed_outputs=[], emitted_eoi=[], finished_ports=[],
        input_eoi=[], input_drained=[])
    raw = document(runtime)
    state = store.put(iter((raw,)), max_bytes=len(raw), media_type=MEDIA)
    value = saved_value(candidate, states={'terminal': asdict(terminal), 'runtime': asdict(state)})
    raw = encode_operator_manifest(value, bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=operator_manifest_media(value))
    return value, ref


@pytest.mark.parametrize('failure', ['before_confirmation', 'rollback', 'lost_commit_reply'])
@pytest.mark.parametrize('count', [2, 40])
def test_terminal_subroot_custody_survives_failed_confirmation_and_cold_retry(tmp_path, monkeypatch, failure, count):
    with prepared(tmp_path, data.range(count)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['terminal']
        value, ref = terminal_value(execution, candidate, work, count=count)
        key = operator_candidate_id(candidate, bounds=ledger.bounds)
        control = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=8 << 20, deadline=None)
        def save(owner):
            with OperatorVerificationWorkspace(capacity=8 << 20, bounds=ledger.bounds,
                    deadline=time.monotonic() + 20).scope() as workspace:
                return owner._saved(candidate, key, ref, workspace=workspace)
        with monkeypatch.context() as patch:
            method = {'before_confirmation': 'saved', 'rollback': '_finish_in_transaction',
                      'lost_commit_reply': '_finish_committed'}[failure]
            original = getattr(ledger, method)
            def fail(*args, **kwargs):
                if failure != 'before_confirmation':
                    original(*args, **kwargs)
                raise RuntimeError('interrupted terminal confirmation')
            patch.setattr(ledger, method, fail)
            with pytest.raises(RuntimeError, match='interrupted terminal confirmation'):
                save(control)
        committed = failure == 'lost_commit_reply'
        with ledger.journal._connection() as db:
            rows = db.execute('SELECT operation_id,root_document,status,closure_state FROM runtime_artifact_closures '
                              'WHERE owner=?', (key,)).fetchall()
            helpers = [row for row in rows if row[0] == identity(['operator-terminal-root-v1', key, row[1]])]
            assert len(helpers) == min(count, 32)
            assert all(row[2] == ('released' if committed else 'complete') for row in helpers)
            assert all(row[3] == 'live' for row in helpers)
        cold = OperatorCheckpointJournal(ledger.journal, ledger.fence, ledger.action_id)
        control.ledger = cold
        save(control)
        assert dict(cold.head(operator_unit_id(candidate['unit'], bounds=ledger.bounds))['state_refs']['terminal']) == value['state_refs']['terminal']
        with ledger.journal._connection() as db:
            for operation, _, _, _ in helpers:
                assert db.execute('SELECT status,closure_state FROM runtime_artifact_closures WHERE operation_id=?',
                                  (operation,)).fetchone() == ('released', 'live')
            assert db.execute('SELECT count(*) FROM artifact_owner WHERE owner=?', (key,)).fetchone()[0] > 0
        # Replaying the same receipt does not create another version or owner.
        save(control)


def test_subroot_proof_cannot_hide_a_replaced_physical_result(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(2)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['terminal']
        value, ref = terminal_value(execution, candidate, work)
        key = operator_candidate_id(candidate, bounds=ledger.bounds)
        control = OperatorCheckpointControl(execution._action, ledger=ledger, store=execution._store,
            workspace_bytes=8 << 20, deadline=None)
        original = ledger.journal.retain_artifact_closure
        leaves = []
        def change(fence, root, **kwargs):
            if root == ref:
                assert len(leaves) == 2
                path = execution._store._object_path(leaves[0])
                replacement = path.with_name('replacement')
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            result = original(fence, root, **kwargs)
            if root.media_type == RECORDS_MEDIA:
                leaves.append(root)
            return result
        monkeypatch.setattr(ledger.journal, 'retain_artifact_closure', change)
        with OperatorVerificationWorkspace(capacity=8 << 20, bounds=ledger.bounds,
                deadline=time.monotonic() + 20).scope() as workspace:
            with pytest.raises(DataflowError) as failure:
                control._saved(candidate, key, ref, workspace=workspace)
        assert failure.value.code in {'CORRUPT_ARTIFACT', 'FENCED'}
        assert ledger.head(operator_unit_id(candidate['unit'], bounds=ledger.bounds)) is None
