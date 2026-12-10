"""Whole targets retain their original transaction under independent heads."""
import csv
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_finite_sealed import independent_finite


@pytest.mark.parametrize(('format', 'mode', 'workers', 'count', 'partitions'), [
    ('csv', 'thread', 3, 7, 1), ('parquet', 'process', 1, 7, 1), ('parquet', 'thread', 1, 0, 1),
    ('csv', 'thread', 3, 7, 2)])
def test_whole_file_publishes_original_finite_input_from_independent_heads(
        tmp_path, monkeypatch, operator_store_capability, format, mode, workers, count, partitions):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.outputs.write_operator import GraphWriteService
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    def forbidden(*args, **kwargs):
        raise AssertionError('Whole write requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    checked, verify = [], GraphWriteService._confirmed_producers
    def observed(service, *args):
        assert service.execution._checkpoint is None
        result = verify(service, *args)
        checked.append(result)
        if format == 'csv':
            from demiflow.execution.checkpoint import operator_finite
            ledger, read = service.execution._operator_checkpoint, operator_finite.read_finite_spool
            head = ledger.head
            with monkeypatch.context() as patch:
                patch.setattr(ledger, 'head', lambda *args, **kwargs: None)
                assert verify(service, *args) is False
            with monkeypatch.context() as patch:
                patch.setattr(ledger, 'head', lambda *args, **kwargs: {**head(*args, **kwargs), 'completion': None})
                assert verify(service, *args) is False
            with monkeypatch.context() as patch:
                def changed(*args, **kwargs):
                    saved = read(*args, **kwargs)
                    return {**saved, 'count': saved['count'] + 1}
                patch.setattr(operator_finite, 'read_finite_spool', changed)
                assert verify(service, *args) is False
        return result
    monkeypatch.setattr(GraphWriteService, '_confirmed_producers', observed)
    target = tmp_path / ('output.' + format)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=workers, partitions=partitions, worker_mode=mode)) as run:
        rows = data.range(count).write(data.FileWriteTarget(format, str(target)), mode='create').take_all(
            max_rows=7, max_bytes=1048576)
        assert rows == [dict(id=i) for i in range(count)]
        physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert physical.operator_checkpoint and checked == [True]
        with run.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        assert all(head['completion'] is not None for head in heads)
        if format == 'csv':
            _check_private_file_proof(run, physical.bounds)
    if format == 'csv':
        with target.open(newline='') as stream:
            stored = [dict(id=int(row['id'])) for row in csv.DictReader(stream)]
    else:
        import pyarrow.parquet as pq
        stored = pq.read_table(target).to_pylist()
    assert stored == [dict(id=i) for i in range(count)]


def _check_private_file_proof(run, bounds):
    from copy import deepcopy
    from hashlib import sha256
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.outputs.write_history import confirmed_private_artifact_reference as project
    page = run.journal.native_recovery_material_page(run.fence, kind='private_artifacts', bounds=bounds)
    artifact, = [dict(row) for row in page['items'] if row['path'].endswith('.prepared')]
    fact = run.journal.execution_commit(artifact['commit_id'])
    declaration = run.journal.native_recovery_commit_scope(run.fence, fact['action_id'], bounds=bounds)['declaration']
    path = run.journal.confirmed_private_artifact_path(run.fence, artifact['path'],
        commit_id=fact['commit_id'], size_bytes=artifact['bytes'])
    expected = dict(
        path=artifact['path'], bytes=artifact['bytes'], sha256=sha256(path.read_bytes()).hexdigest())
    assert project(artifact, declaration=declaration, commit=fact, bounds=bounds) == expected
    enveloped = deepcopy(fact)
    enveloped['prepared']['sinks']['file'] = dict(schema='demiflow.object-write.v1',
        parent_action_id='action-1', scope_id=fact['action_id'], objects={},
        rows=enveloped['prepared']['sinks']['file'])
    # This port projects only row-file bytes. Object custody remains the
    # separate original material-root proof; no object grant is claimed here.
    assert project(artifact, declaration=declaration, commit=enveloped, bounds=bounds) == expected
    enveloped['prepared']['sinks']['file']['scope_id'] = 'foreign'
    with pytest.raises(DataflowError, match='original object write scope'):
        project(artifact, declaration=declaration, commit=enveloped, bounds=bounds)
    for change in ('target', 'receipt', 'size', 'digest', 'parent', 'commit', 'unacked'):
        row, original, declared = deepcopy((artifact, fact, declaration))
        prepared = original['prepared']['sinks']['file']
        if change == 'target':
            declared['target']['path'] += '.different'
        elif change == 'receipt':
            original['receipts']['file']['data']['rows'] += 1
        elif change == 'size':
            row['bytes'] += 1
        elif change == 'digest':
            prepared['sha256'] = 'wrong'
        elif change == 'parent':
            row['path'] = prepared['path'] = 'materializations/../unowned.prepared'
        elif change == 'commit':
            row['commit_id'] = 'foreign'
        else:
            original['status'] = 'prepared'
        if change in ('commit', 'unacked'):
            assert project(row, declaration=declared, commit=original, bounds=bounds) is None
        else:
            with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
                project(row, declaration=declared, commit=original, bounds=bounds)
    with pytest.raises(DataflowError, match='confirmed registration'):
        run.journal.confirmed_private_artifact_path(run.fence, artifact['path'],
            commit_id=fact['commit_id'], size_bytes=artifact['bytes'] + 1)


@pytest.mark.parametrize(('mode', 'window'), [('thread', 'effect'), ('process', 'receipt')])
def test_whole_file_recovery_reconciles_original_publication(
        tmp_path, monkeypatch, operator_store_capability, mode, window):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.outputs.file_sink import FileSink
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    published, publish, interrupted = [], FileSink.commit, []
    def counted(sink, prepared, context):
        result = publish(sink, prepared, context)
        published.append(result)
        return result
    monkeypatch.setattr(FileSink, 'commit', counted)
    target = tmp_path / 'output.parquet'
    def pipeline():
        return data.range(7).write(data.FileWriteTarget('parquet', str(target)), mode='create').take_all(
            max_rows=7, max_bytes=1048576)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with pytest.raises(Exception, match='interrupt original whole write') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
            reference = run.ref
            def fault(point, commit_id):
                fact = run.journal.execution_commit(commit_id)
                expected = 'after_sink_commit_before_receipt' if window == 'effect' else 'after_sink_receipt'
                if point == expected and fact is not None and fact['action_id'] != 'action-1':
                    interrupted.append(fact)
                    raise RuntimeError('interrupt original whole write')
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', fault)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    assert interrupted and len(published) == 1
    import pyarrow.parquet as pq
    expected = [dict(id=i) for i in range(7)]
    assert pq.read_table(target).to_pylist() == expected
    def forbidden(*args, **kwargs):
        raise AssertionError('Whole recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == expected
    assert len(published) == 1
    assert pq.read_table(target).to_pylist() == expected


@pytest.mark.parametrize('with_selection', [False, True])
def test_whole_write_restores_partial_output_without_republishing(tmp_path, monkeypatch, operator_store_capability, with_selection):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    from demiflow.execution.outputs.file_sink import FileSink
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    limits_for = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return limits_for(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    target = tmp_path / 'rows.csv'
    trace = tmp_path / 'selected.txt'
    from write_selection_fixture import AlternatingSelection
    published, publish = [], FileSink.commit
    def counted(*args):
        result = publish(*args)
        published.append(result)
        return result
    monkeypatch.setattr(FileSink, 'commit', counted)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'WriteOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            emitted = sum(end - start for item in head['outputs'] for start, end in item['coverage'])
            if head['candidate']['unit']['occurrence_id'] == occurrence and head['completion'] is None and 0 < emitted < 7:
                selected.append(head)
                raise RuntimeError('interrupt partial whole output')
        return result
    def pipeline():
        return data.range(7).write(data.FileWriteTarget('csv', str(target)), mode='create',
            when=AlternatingSelection(trace) if with_selection else None).take_all(
            max_rows=7, max_bytes=1048576)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='process')
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with pytest.raises(RuntimeError, match='interrupt partial whole output') as failure:
        with RunContext.start(tmp_path / 'run', limits=declared, execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert selected and run._lease is None, getattr(failure.value, '__notes__', ())
    def forbidden(*args, **kwargs):
        raise AssertionError('Whole recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        assert pipeline() == [dict(id=i) for i in range(7)]
    assert len(published) == 1
    if with_selection:
        assert trace.read_text().splitlines() == ['selected'] * 7
        with target.open(newline='') as stream:
            assert [int(row['id']) for row in csv.DictReader(stream)] == [0, 2, 4, 6]


@pytest.mark.parametrize('kind', ['lance', 'custom'])
def test_whole_targets_keep_original_receipts_and_lifecycle(tmp_path, monkeypatch, operator_store_capability, kind):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    target = tmp_path / ('output.' + kind)
    if kind == 'lance':
        import pyarrow as pa
        from demiflow.lance.model import LanceWriteSpec
        declaration = LanceWriteSpec(str(target), mode='create', schema=pa.schema([('id', pa.int64())]))
        mode = 'create'
    else:
        from test_graph_custom_write import Callback
        declaration, mode = Callback(target), 'append'
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        result = data.range(3).write(declaration, mode=mode).run()
        receipt, = result.write_receipts.values()
        assert receipt['status'] == 'committed'
    if kind == 'lance':
        import lance
        dataset = lance.dataset(str(target))
        assert dataset.version == 1
        assert dataset.to_table().to_pylist() == [dict(id=i) for i in range(3)]
    else:
        from pathlib import Path
        assert [json.loads(line) for line in target.read_text().splitlines()] == [dict(id=i) for i in range(3)]
        assert Path(str(target) + '.events').read_text().splitlines() == ['start', 'write', 'complete']


def test_final_result_rechecks_original_whole_target(tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    target = tmp_path / 'output.csv'
    publish = operator_execution._publish
    def damaged(*args):
        assert target.exists()
        target.unlink()
        return publish(*args)
    monkeypatch.setattr(operator_execution, '_publish', damaged)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    with pytest.raises(DataflowError, match='whole write receipt differs'):
        with RunContext.start(tmp_path / 'run', limits=declared,
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
            data.range(3).write(data.FileWriteTarget('csv', str(target)), mode='create').run()
    assert run.journal.latest_execution_commit('action-1') is None
