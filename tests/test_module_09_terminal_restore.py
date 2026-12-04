"""Terminal recovery checks current work and v4 metadata before data adoption."""
from collections import deque
from dataclasses import replace
from types import SimpleNamespace as NS
import threading

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, CutContribution, PartitionWork, TERMINAL_WORKSPACE
from demiflow.execution.contracts.chunk_checkpoint import participant
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA_V3
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_chunk_contract import chunk
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_c import bounds, make
from test_runtime_v3_small_terminal_metadata import unfinished


def terminal_owner(store, *, chunked=False, mutation=None):
    """Original typed contribution handoff; no claim of journal authentication."""
    _, old = unfinished(store, columns=2)
    work = PartitionWork('demiflow.partition_work.v1', identity('terminal-work'),
        'terminal-stage', 'worker', (), (), chunk() if chunked else None)
    limits = bounds(max_resident_bytes=131072, max_control_bytes=8192,
                    max_row_bytes=8192, max_batch_bytes=16384, max_state_bytes=131072)
    manifest = build_work_manifest(action_id='action-1', sink_id='write_lance', work=work,
        partitions=old['partitions'], columns=old['columns'], schema_ref=None,
        non_mapping_values=False, bounds=limits)
    if mutation is not None:
        mutation(manifest)
    raw = document(manifest, limits.max_control_bytes)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    contribution = CutContribution(cut_id=identity('original-cut'), participant_id=participant(work),
        boot_id='old-boot', sources=(), operator_states={}, channels={}, buffers=(), effects=(),
        sinks={'write_lance': ref}, final=False, schema='demiflow.dataflow_cut_contribution.v6',
        work_id=work.work_id, allocation_id='old-allocation', assignment_epoch=1,
        chunk=work.chunk, local_boundary_ref=ArtifactRef('e'*64, 1, 'store', 'boundary', LOCAL_BOUNDARY_MEDIA_V3))
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.bounds, runner.partition = limits, work.partition_id
    runner.services = NS(store=store, bounds=limits, work=work, assignment_epoch=2,
        assignment=NS(action_id='action-1', plan_id=identity('original-plan'), plan_revision=0), check_stop=lambda: None)
    runner._work_binding = (work, 2)
    runner._source_readers = {}
    runner._restore_contribution = contribution
    runner.e = NS(_work_binding=runner._work_binding, _restore_contribution=contribution,
        _work_restore_ref=ArtifactRef('f'*64, 1, 'store', 'restore', 'application/json'),
        _kernels={}, _readers={}, _frame_workspace=FrameWorkspace(limits.max_resident_bytes, lambda _: None))
    runner._terminal_spec = make('KernelSpec', kind='write_lance', configuration={})
    runner._terminal_rows = runner._terminal_bytes = runner._terminal_delivery_sequence = 0
    runner._terminal_columns = runner._terminal_schema_ref = None
    runner._restored_terminal = False
    runner._checkpoint_window = None
    runner._checkpoint_metadata_bytes = runner._wake_generation = 0
    runner._condition, runner._queue = threading.Condition(), deque()
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
    class EmptyPeer:
        """Test-only closed Q3 owner: no transport bodies in this restore fixture."""
        retained_bytes = 0
    runner._peer = EmptyPeer()
    runner.e._frame_workspace.account_native(runner._peer, NativeHoldingSnapshot(0, (),
        non_native_retained_bytes=0), bounds=limits)
    runner._terminal_blocks = TerminalBlocks(runner.services, work.partition_id,
        budget={'schema': TERMINAL_WORKSPACE, 'resident_bytes': limits.max_resident_bytes},
        frame_call=runner._frame_call)
    from functools import partial
    runner._terminal_blocks.bind_frame_accounting(runner._frame_call, metadata_accounted=True)
    runner._terminal_blocks.bind_native_accounting(partial(runner.e._frame_workspace.account_native,
        bounds=limits), bounds=limits)
    return runner, ref, manifest


@pytest.mark.parametrize('chunked', [False, True])
def test_actual_v4_restore_retains_partition_prefix_and_continuous_ordinal(tmp_path, chunked):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, manifest = terminal_owner(store, chunked=chunked)
        try:
            runner._restore_terminal()
            assert runner._restored_terminal
            assert runner._terminal_rows == runner._terminal_delivery_sequence == 2
            assert runner._terminal_bytes == manifest['bytes']
            assert runner._terminal_columns is runner._terminal_blocks.columns
            assert len(runner._terminal_blocks.blocks) == 2
            runner._set_terminal_columns(manifest['columns'])
            assert runner._terminal_columns is runner._terminal_blocks.columns
            saved = runner._terminal_manifests(final=False, retained=())['write_lance']
            import json
            assert json.loads(b''.join(store.read(saved, max_bytes=runner.bounds.max_control_bytes))) == manifest
        finally:
            from demiflow.execution.worker.snapshot import close_capture_cleanup_roots
            close_capture_cleanup_roots(runner)
            runner._terminal_blocks.close()


@pytest.mark.parametrize('fault', ['work', 'participant', 'chunk', 'epoch', 'ref', 'contribution'])
def test_unbound_contribution_rejects_before_any_io(tmp_path, monkeypatch, fault):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, _ = terminal_owner(store, chunked=True)
        contribution = runner._restore_contribution
        if fault in ('work', 'participant', 'chunk'):
            changes = {'work': {'work_id': identity('foreign-work')},
                'participant': {'participant_id': 'foreign-participant'},
                'chunk': {'chunk': chunk(1)}}[fault]
            runner._restore_contribution = runner.e._restore_contribution = replace(contribution, **changes)
        elif fault == 'epoch':
            runner.services.assignment_epoch += 1
        elif fault == 'ref':
            runner.e._work_restore_ref = None
        else:
            runner.e._restore_contribution = None
        try:
            with monkeypatch.context() as patch:
                patch.setattr(store, 'read', lambda *a, **kw: pytest.fail('unauthenticated body read'))
                patch.setattr(store, 'read_into', lambda *a, **kw: pytest.fail('unauthenticated body read_into'))
                with pytest.raises(DataflowError, match='authenticated work contribution'):
                    runner._restore_terminal()
            assert not runner._restored_terminal and not runner._terminal_blocks.blocks
        finally:
            runner._terminal_blocks.close()


@pytest.mark.parametrize('field,bad', [('work_id', 'b'*64), ('stage_id', 'foreign-stage'),
    ('partition_id', 'foreign-partition'), ('action_id', 'foreign-action'), ('sink_id', 'foreign-sink'),
    ('chunk', None), ('rows', True), ('rows', 3), ('bytes', -1), ('schema', 'demiflow.dataflow_sink_manifest.v3')])
def test_foreign_or_corrupt_manifest_rejects_before_data_root_read(tmp_path, monkeypatch, field, bad):
    with store_fixture(tmp_path) as (_, store, _):
        runner, ref, _ = terminal_owner(store, chunked=True, mutation=lambda value: value.update({field: bad}))
        reads = []
        original = store.read
        def checked(value, *args, **kwargs):
            assert value == ref, 'invalid manifest reached a data/schema root'
            reads.append(value)
            return original(value, *args, **kwargs)
        try:
            with monkeypatch.context() as patch:
                patch.setattr(store, 'read', checked)
                patch.setattr(store, 'read_into', lambda *a, **kw: pytest.fail('invalid manifest read_into'))
                with pytest.raises(DataflowError):
                    runner._restore_terminal()
            assert reads == [ref]
            assert not runner._terminal_blocks.blocks and not runner._terminal_blocks._metadata_owners
            assert not runner._restored_terminal and runner._terminal_rows == runner._terminal_bytes == 0
        finally:
            runner._terminal_blocks.close()
