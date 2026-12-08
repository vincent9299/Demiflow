"""Independent versions reuse original finite spools and borrowed input seals."""
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits


def independent_finite(graph, snapshots, splits, **kwargs):
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    kwargs['policy'] = replace(kwargs['policy'], durability='durable', fusion=False)
    return compile_operator_checkpoint_dataflow(graph, snapshots, splits, **kwargs)


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize(('mode', 'workers', 'count', 'partitions'), [
    ('thread', 3, 24, 1), ('thread', 1, 0, 1), ('process', 1, 24, 1), ('thread', 4, 12, 2)])
def test_original_finite_seal_is_consumed_without_an_independent_cut(
        tmp_path, monkeypatch, operator_store_capability, mode, workers, count, partitions, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite seal requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20}
    if partitions > 1:
        # Keep every producer's legal frame and checkpoint beside its peers.
        # A 64 MiB control envelope permits 192 MiB frames, which cannot fit
        # these concurrent original owners in this 2 GiB storage declaration.
        declared['max_control_bytes'] = 32 << 20
    with RunContext.start(tmp_path / 'run', limits={} if default_resources else declared,
            execution=ExecutionConfig(workers=workers, partitions=partitions, worker_mode=mode)) as run:
        assert data.range(count).sort('id', descending=True).take_all(max_rows=24, max_bytes=1048576) == [
            dict(id=i) for i in reversed(range(count))]
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        if default_resources:
            assert sealed['physical'].bounds.max_resident_bytes == 256 << 20
            assert sealed['physical'].bounds.max_row_bytes == 16 << 20
        assert any(spec.mode == 'finite_sealed' for spec in sealed['physical'].exchanges)
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        assert len(heads) == sum(len(stage.partitions) for stage in sealed['physical'].stages)
        assert all(head['completion'] for head in heads)
        sources = [head for head in heads if head['source_cursor'] is not None]
        from demiflow.execution.contracts.operator_checkpoint import INLINE_MANIFEST_SCHEMA
        from demiflow.execution.contracts.operator_routes import operator_finite_outputs
        assert sources
        for source in sources:
            assert source['schema'] == INLINE_MANIFEST_SCHEMA and 'runtime' in source
            assert set(source['state_refs']) == set(operator_finite_outputs(sealed['physical'],
                sealed['graph'], source['candidate']['unit']['occurrence_id']))
        occurrence, = [node.occurrence_id for node in sealed['graph'].nodes if node.kernel.kind == 'SortOp']
        sort, = [head for head in heads if head['candidate']['unit']['occurrence_id'] == occurrence]
        assert sum(end - start for item in sort['inputs'] for start, end in item['completed']) == count
        assert all(not item['pending'] and item['represented'] == item['completed'] for item in sort['inputs'])


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize(('mode', 'workers', 'phase'), [
    ('thread', 3, 'producer'), ('thread', 3, 'consumer'), ('process', 1, 'consumer')])
def test_finite_cold_restore_keeps_original_spool_and_borrowed_finish_cursor(
        tmp_path, monkeypatch, operator_store_capability, mode, workers, phase, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.kernels.operator import OperatorKernel
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    if phase == 'consumer':
        from demiflow.execution.worker import operator_plan
        original_limits = operator_plan.operator_checkpoint_limits
        def narrow(*args, **kwargs):
            return original_limits(*args, **{**kwargs, 'output_rows': 1})
        # Force actual output pressure at a partial original finish boundary.
        # A fast 24-row Sort can legitimately finish within its flush delay.
        monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'SortOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if head['completion'] is not None:
                continue
            cursor = head['source_cursor']
            emitted = sum(end - start for item in head['outputs'] for start, end in item['coverage'])
            if (phase == 'producer' and cursor is not None and 0 < cursor['next_sequence'] < 24
                    or phase == 'consumer' and head['candidate']['unit']['occurrence_id'] == occurrence
                    and 0 < emitted < 24):
                selected.append(head)
                raise RuntimeError('interrupt independent finite material')
        return result
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20}
    execution = ExecutionConfig(workers=workers, partitions=1, worker_mode=mode)
    def pipeline():
        return data.range(24).sort('id', descending=True).take_all(max_rows=24, max_bytes=1048576)
    from test_operator_checkpoint_state import hold_source_after
    release_source = (hold_source_after(monkeypatch, 2, max_grant_rows=2)
        if default_resources and phase == 'producer' else lambda: None)
    with pytest.raises(RuntimeError, match='independent finite material') as failure:
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else declared, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
    release_source()
    restored, restore = [], OperatorKernel.restore
    def observed(kernel, reference):
        result = restore(kernel, reference)
        if kernel._spec.kind == 'SortOp':
            restored.append((kernel._ports['main'].count, len(kernel._ports['main']._borrowed),
                None if kernel._finish_cursor is None else dict(kernel._finish_cursor)))
        return result
    monkeypatch.setattr(OperatorKernel, 'restore', observed)
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == [dict(id=i) for i in reversed(range(24))]
    if mode == 'thread' and phase == 'consumer':
        assert restored and restored[0][0:2] == (24, 1)
        assert restored[0][2] is not None and restored[0][2]['emitted'] > 0


def test_finite_recovery_uses_original_confirmed_nondeterministic_results(
        tmp_path, monkeypatch, operator_store_capability):
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    audit = str(tmp_path / 'original-results.jsonl')
    def paid(row):
        import uuid
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as target:
            target.write(json.dumps(result) + '\n')
        return result
    def pipeline():
        return data.range(9).map(paid, concurrency=1, node_concurrency=1).sort(
            'id', descending=True).take_all(max_rows=9, max_bytes=1048576)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        if any(head['candidate']['unit']['occurrence_id'] == occurrence and head['completion']
               for head in heads):
            selected.append(True)
            raise RuntimeError('interrupt confirmed original finite results')
        return result
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20}
    execution = ExecutionConfig(workers=4, partitions=1, worker_mode='thread')
    with pytest.raises(RuntimeError, match='original finite results') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
    original = Path(audit).read_text()
    expected = sorted((json.loads(line) for line in original.splitlines()), key=lambda row: -row['id'])
    assert len(expected) == 9
    def forbidden(*args, **kwargs):
        raise AssertionError('Finite recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == expected
    assert Path(audit).read_text() == original


def test_finite_continuation_rejects_rewritten_original_frames_with_equal_counts(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.exchange.finite_boundary import verify_finite_spool_prefix
    from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_finite_borrow import record
    with store_fixture(tmp_path) as (_, store, _):
        def save(values):
            chunks = []
            for index, value in enumerate(values):
                _, parts = frame_parts(record(dict(value=value), index), store._bounds, target='c0')
                chunks.extend(parts)
            raw = b''.join(chunks)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=FINITE_RECORDS_MEDIA)
            return dict(ref=asdict(ref), count=len(values), bytes=len(raw))
        first = save(['original'])
        valid = save(['original', 'next'])
        rewritten = save(['changed!', 'next'])
        verify_finite_spool_prefix(first, valid, store=store, bounds=store._bounds)
        verify_finite_spool_prefix(first, first, store=store, bounds=store._bounds)
        with pytest.raises(DataflowError, match='changed already confirmed'):
            verify_finite_spool_prefix(first, rewritten, store=store, bounds=store._bounds)
        with pytest.raises(DataflowError, match='moved backwards'):
            verify_finite_spool_prefix(valid, first, store=store, bounds=store._bounds)


@pytest.mark.parametrize('phase', ['oversize', 'append', 'legacy'])
def test_finite_capture_rejects_irreducible_metadata_before_copy_or_io(tmp_path, monkeypatch, phase):
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.worker.operator_finite import capture_operator_finite
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_c import bounds
    with store_fixture(tmp_path) as (_, store, _):
        limits = bounds(max_state_bytes=1 << 20)
        live = RecordBlocks(store, limits, 'p', check_stop=None)
        live.retain_columns(['x' * 8192])
        if phase == 'append':
            live._append_failed = True
        spec = NS(mode='finite_sealed', edge_id='edge', channel_id='channel')
        runner = NS(bounds=limits, services=NS(assignment=object()), _work_binding=(object(), 1),
            _operator_units={'producer': NS(safe=lambda: True,
                outputs=NS(limits={} if phase == 'legacy' else {'format_capacity_bytes': 4096}))},
            _finite={'channel': live}, _finite_buffer=lambda _: live,
            e=NS(_output_specs=[spec], _graph=NS(edges=[NS(edge_id='edge', producer='producer')]),
                _channels=NS(routing=NS(values=lambda: {}))))
        frozen = None
        try:
            def no_io(*args, **kwargs):
                pytest.fail('Finite capture performed material I/O')
            monkeypatch.setattr(store, 'read', no_io)
            monkeypatch.setattr(store, 'put', no_io)
            if phase == 'legacy':
                frozen = capture_operator_finite(runner, 'producer')
                assert frozen.blocks[0][1].retained_bytes > 4096
            else:
                with pytest.raises(DataflowError) as failure:
                    capture_operator_finite(runner, 'producer')
                assert failure.value.code == ('BUDGET_EXCEEDED' if phase == 'oversize' else 'CAPACITY_PENDING')
            assert runner._capture_cleanup_roots == []
        finally:
            if frozen is not None:
                frozen.close()
            live.close()
