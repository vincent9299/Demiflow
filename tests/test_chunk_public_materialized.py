"""The public compiler selects bounded parking without executing source code."""
import pytest
import time
from demiflow import data
from test_checkpoint_work_window import prepared
from test_chunk_cold_restore import capture, resumed
from test_chunk_durable_window import _read
from test_chunk_physical_candidate import LIMITS


def dataset():
    return data.from_items([{'id': index, 'audit': 'source-only'} for index in range(256)]).select_columns(['id'])


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_public_materialized_partial_ACK_cold_continues_three_windows(tmp_path, monkeypatch, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.sources.source_readers import ItemsReader
    from demiflow.execution.sources.materialized_input import InputMaterializedHandle
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    original = dataflow.compile_physical_dataflow
    choices = []
    def forbidden(*args, **kwargs):
        raise AssertionError('Passive compilation executed a source or Worker')
    def passive(*args, **kwargs):
        with monkeypatch.context() as patch:
            for owner, name in ((ItemsReader, '_setup'), (ItemsReader, 'next_record'),
                    (InputMaterializedHandle, 'rows'), (InputMaterializedHandle, 'typed_rows'),
                    (DataflowWorkerExecutor, '__init__')):
                patch.setattr(owner, name, forbidden)
            result = original(*args, **kwargs)
        choices.append(result)
        return result
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', passive)
    with prepared(tmp_path, dataset(),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000,
                    'max_control_bytes': 8 * 1024**2},
            options={'max_active_workers': 1, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        assert choices and ex._physical is choices[-1]
        policy, = ex._physical.chunk_policies.values()
        assert policy.handoff_mode == 'durable_incremental'
        assert ex._physical.sources[0].kind == 'materialized'
        source, = (node for node in ex._graph.nodes if node.kind == 'source')
        assert source.kernel.configuration['record_material_refs_max'] == 0
        window = policy.max_rows * policy.max_pending_chunks
        assert window >= 4
        reference = ex._action.context.ref
        ex.start()
        values = []
        _read(ex, values, 3)
        previous = ex._restore_image.commit_id
        ex.request_checkpoint()
        deadline = time.monotonic() + 12
        while (ex._restore_image.commit_id == previous or ex._capture_round is not None) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        image = ex._restore_image
        assert image.commit_id != previous and ex._capture_round is None
        assert image.commit_id and not image.cut.final
        births = {endpoint._boot_id for endpoint in ex._endpoints.values()}
    with resumed(reference, dataset(), mode, workers=1) as ex:
        ex.start()
        assert not births.intersection(endpoint._boot_id for endpoint in ex._endpoints.values())
        values = []
        _read(ex, values, 3 * window)
        assert ex._restore_image.cut.sequence <= 16
        state, = ex._chunk_domains.values()
        assert state['released_position'] >= (0, 2 * policy.max_pending_chunks)


def test_material_sidecar_bound_covers_original_record_codec_and_unknown_handle():
    from demiflow.data.sources import MaterializedSource
    from demiflow.execution.sources.materialized_input import materialized_record_materials_bound
    from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
    from demiflow.execution.contracts.dataflow import ArtifactRef, Record, MAX_RECORD_MATERIAL_REFS
    from demiflow.execution.contracts.record_codec import encode_frame, retained_record_bytes, row_bytes
    from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
    from test_runtime_v3_x import make_bounds
    from demiflow.planning.dataflow_policy import resolve_runtime_policy, RECOVERY_LIMITS
    bounds = make_bounds(max_row_bytes=128)
    policy, _ = resolve_runtime_policy({}, RECOVERY_LIMITS, provider='local')
    # Type identity is passive; the proof never constructs or opens the handle.
    stored = object.__new__(StoredMaterializedHandle)
    assert materialized_record_materials_bound(MaterializedSource(stored, 1)) == MAX_RECORD_MATERIAL_REFS
    class Unknown:
        row_count = 1
        def rows(self):
            raise AssertionError('Unknown handle must not be sampled')
    assert materialized_record_materials_bound(MaterializedSource(Unknown(), 1)) is None
    refs = tuple(ArtifactRef(f'{index:064x}', 2**63 - 1, 's' * 128, f'{index:064x}', '\x01' * 256)
                 for index in range(MAX_RECORD_MATERIAL_REFS))
    record = Record('f' * 64, {'index': 2**63 - 1, 'dataflow_task': {'group': 'f' * 128,
        'ordinal': 2**63 - 1}}, None, {'id': 1}, row_bytes({'id': 1}, max_bytes=bounds.max_row_bytes),
        2**63 - 1, material_refs=refs)
    frame, body, _, layout = _closed_row_sizes(bounds=bounds, policy=policy, material_refs=len(refs))
    assert len(encode_frame(record, bounds)) <= frame
    assert retained_record_bytes(record, bounds) <= body
    empty = _closed_row_sizes(bounds=bounds, policy=policy)
    assert frame > empty[0] and body > empty[1] and layout.metadata_bytes > empty[3].metadata_bytes


def test_public_unproved_source_refuses_unproved_parking(tmp_path):
    # An attempt-only iterator lacks a finite replayable source proof; a row
    # count observed by sampling it cannot manufacture a legal one-Worker path.
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        with prepared(tmp_path, data.from_iter(lambda: iter([{'id': 1}])).select_columns(['id']),
                limits=LIMITS, options={'max_active_workers': 1, 'default_partitions': 1}):
            pytest.fail('Unknown source was admitted as a parked chunk')


@pytest.mark.parametrize('branch', ['active', 'ready'])
def test_original_ACK_work_reenters_only_after_real_exit_without_refunding_bytes(tmp_path, monkeypatch, branch):
    from dataclasses import replace
    from demiflow.execution.worker.chunk_input import ChunkInput
    from demiflow.execution.journal import chunk_recovery, chunk_custody
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    original_step, paused = ChunkInput.step, []
    def stop_after_one(reader, *, max_records, deadline_ms):
        if reader.drain.runner.e._output_specs and reader.position and reader.work.chunk.chunk_ordinal == 0:
            if not paused:
                paused.append(reader.work.work_id)
            return 0
        return original_step(reader, max_records=1, deadline_ms=deadline_ms)
    with monkeypatch.context() as patch:
        if branch == 'active':
            patch.setattr(ChunkInput, 'step', stop_after_one)
        with prepared(tmp_path, dataset(),
                limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000,
                        'max_control_bytes': 8 * 1024**2},
                options={'max_active_workers': 1, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
            reference = ex._action.context.ref
            policy, = ex._physical.chunk_policies.values()
            ex.start()
            if branch == 'active':
                deadline = time.monotonic() + 12
                while not paused and time.monotonic() < deadline:
                    ex.pump(deadline_ms=10)
                assert paused
                previous = ex._restore_image.commit_id
                ex.request_checkpoint()
                while (ex._restore_image.commit_id == previous or ex._capture_round is not None) and time.monotonic() < deadline:
                    ex.pump(deadline_ms=10)
                image = ex._restore_image
                assert image.commit_id != previous
                work = image.cut.work_specs[paused[0]]
                contribution, = (v for v in image.contributions if v.work_id == work.work_id)
                assert contribution.completion_ref is None and contribution.local_boundary_ref
            else:
                _read(ex, [], 3)
                image = ex._restore_image  # Explicit previous ACK, before this ready work started.
                frontier, = image.chunk_frontiers.values()
                work = frontier.ready_work[0]
                assert work.work_id not in image.cut.work_specs
            original_input = work.chunk.input_ref
    adopted, adopt = [], chunk_recovery.adopt_resume
    def checked(journal, db, context, **kwargs):
        before = db.execute('SELECT * FROM runtime_dataflow_objects ORDER BY store_id,digest').fetchall()
        history = db.execute('SELECT scope_id,stage_id,worker_origin,owner,status,transfer_operation_id,birth_index '
            'FROM runtime_artifact_scope_producers ORDER BY scope_id,stage_id,birth_index').fetchall()
        wrong = dict(context.resume, generation={**context.resume['generation'],
                     'revision': context.resume['generation']['revision'] - 1})
        with pytest.raises(DataflowError, match='current active ACK'):
            adopt(journal, db, replace(context, resume=wrong), **kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(chunk_custody, '_cleanup', lambda *args: False)
            with pytest.raises(DataflowError, match='physically exited'):
                adopt(journal, db, context, **kwargs)
        assert db.execute('SELECT * FROM runtime_dataflow_objects ORDER BY store_id,digest').fetchall() == before
        adopt(journal, db, context, **kwargs)
        assert db.execute('SELECT * FROM runtime_dataflow_objects ORDER BY store_id,digest').fetchall() == before
        after = db.execute('SELECT scope_id,stage_id,worker_origin,owner,status,transfer_operation_id,birth_index '
            'FROM runtime_artifact_scope_producers ORDER BY scope_id,stage_id,birth_index').fetchall()
        assert all(value in after for value in history) and len(after) == len(history) + 1
        adopted.append(context.resume['work_id'])
    monkeypatch.setattr(chunk_recovery, 'adopt_resume', checked)
    with resumed(reference, dataset(), 'thread', workers=1) as ex:
        ex.start()
        _read(ex, [], 3 * policy.max_rows * policy.max_pending_chunks)
        assert work.work_id in adopted
        assert ex._restore_image.cut.sequence <= 16
        assert not ex._store.inspect(original_input)  # Distinct audit input was actually GC'd.
