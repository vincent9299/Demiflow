"""Original fixed target batches survive independent checkpoint recovery."""
import json
import sqlite3

import pytest

from demiflow import data
from demiflow.collect import DocumentLibraryTarget
from demiflow.collect.document_library import DocumentLibrary
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_document_write_target import text_request
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_remote import independent_unfused


def declaration(tmp_path):
    return DocumentLibraryTarget(DocumentLibrary(tmp_path / 'library/index.sqlite', tmp_path / 'library/objects'),
        'request', batch_rows=2, max_bytes=4096, max_document_bytes=4096,
        max_receipt_bytes=2048, index_cache_mb=1)


def pipeline(target, *, rows=5, when=None):
    inputs = [dict(id=index, request=text_request('document ' + str(index))) for index in range(rows)]
    written = data.from_items(inputs).write(target, mode='append', when=when, output_ref='receipt_ref')
    return written.select_columns(['id', 'receipt_ref']) if when is None else written.drop_columns(['request'])


class CountedSelection:
    def __init__(self, trace):
        self.trace, self.seen = str(trace), 0

    def __call__(self, row):
        with open(self.trace, 'a') as stream:
            stream.write(str(row['id']) + '\n')
        self.seen += 1
        return self.seen % 2 == 1


@pytest.mark.parametrize(('mode', 'independent'), [('thread', True), ('process', True), ('thread', False)])
def test_stateful_write_reuses_selection_after_durable_target_receipt(
        tmp_path, monkeypatch, operator_store_capability, mode, independent):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    if independent:
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    target, trace = declaration(tmp_path), tmp_path / 'selection.calls'
    execution = ExecutionConfig(workers=4, partitions=1, worker_mode=mode)
    interrupted = []
    with pytest.raises(Exception, match='interrupt selected receipt'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            reference = run.ref
            def fault(point, commit_id):
                fact = run.journal.execution_commit(commit_id)
                if point == 'after_sink_receipt' and fact is not None and fact['action_id'] != 'action-1':
                    interrupted.append(fact)
                    raise RuntimeError('interrupt selected receipt')
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', fault)
                pipeline(target, rows=9, when=CountedSelection(trace)).take_all(max_rows=10, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert interrupted and run._lease is None
    assert trace.read_text().splitlines() == ['0', '1']
    def forbidden(*args, **kwargs):
        raise AssertionError('Selected write requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    if independent:
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline(target, rows=9, when=CountedSelection(trace)).take_all(max_rows=10, max_bytes=1048576)
    assert [row['id'] for row in rows] == list(range(9))
    assert [row['id'] for row in rows if row.get('receipt_ref') is not None] == [0, 2, 4, 6, 8]
    assert trace.read_text().splitlines() == [str(i) for i in range(9)]
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 5


def limits():
    return dict(memory_bytes=4 << 30, max_scratch_bytes=2 << 30,
        max_state_bytes=1 << 20, max_control_bytes=64 << 20,
        max_row_bytes=8192, max_batch_bytes=65536, timeout_s=120,
        checkpoint_unconfirmed_rows=2, checkpoint_unconfirmed_bytes=16384)


def test_stateful_write_fits_256_mib_run_with_original_small_row_limits(tmp_path, operator_store_capability):
    target, trace = declaration(tmp_path), tmp_path / 'default.calls'
    budget = {**limits(), 'memory_bytes': 256 << 20}
    with RunContext.start(tmp_path / 'run', limits=budget, execution=ExecutionConfig(
            workers=2, partitions=1, worker_mode='thread')):
        rows = pipeline(target, when=CountedSelection(trace)).take_all(max_rows=6, max_bytes=1048576)
    assert [row['id'] for row in rows if row.get('receipt_ref') is not None] == [0, 2, 4]
    assert trace.read_text().splitlines() == ['0', '1', '2', '3', '4']


def test_fixed_write_capability_does_not_infer_unproved_state_or_target(tmp_path):
    from dataclasses import replace
    from demiflow.execution.pipeline.managed_native import capture_pipeline
    from demiflow.execution.outputs.write_batches import write_batch_checkpoint_capability
    from demiflow.execution.contracts.dataflow import thaw_json
    captured = capture_pipeline(lambda: pipeline(declaration(tmp_path)).take_all(
        max_rows=6, max_bytes=1048576), {})
    spec, = [node.kernel for node in captured.compiled.graph.nodes if node.kernel.kind == 'WriteOp']
    assert write_batch_checkpoint_capability(spec) == dict(input_rows=2, material_refs=1)
    assert not (tmp_path / 'library').exists()
    original = thaw_json(spec.configuration)
    stateful = {**original, 'execution_contract': {**original['execution_contract'],
        'state_ownership': 'semantic_owner', 'snapshot_mode': 'quiescent'}}
    assert write_batch_checkpoint_capability(replace(spec, configuration=stateful, state='adapter')) is None
    assert write_batch_checkpoint_capability(replace(spec, configuration=original, effect='pure')) is None
    for changed in (dict(commit_scope='whole'), dict(target_kind='unproved_target'),
                    dict(callable_scope='worker'), dict(batch_size=0), dict(task_batch_rows=3), dict(concurrency=2)):
        assert write_batch_checkpoint_capability(replace(spec, configuration={**original, **changed})) is None


@pytest.mark.parametrize(('mode', 'independent'), [('thread', True), ('process', True), ('thread', False)])
def test_fixed_write_keeps_original_batches_receipts_and_completion(
        tmp_path, monkeypatch, operator_store_capability, mode, independent):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.outputs.write_batches import GraphWriteBatches
    if independent:
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    def forbidden(*args, **kwargs):
        raise AssertionError('Fixed write requested a global checkpoint')
    if independent:
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    original, batches = GraphWriteBatches.request, []
    def observe(owner, command, body, ref):
        batch = owner._input(body, ref)
        batches.append((body['ordinal'], batch['rows'], batch['finish']))
        return original(owner, command, body, ref)
    monkeypatch.setattr(GraphWriteBatches, 'request', observe)
    target = declaration(tmp_path)
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=4, partitions=1, worker_mode=mode)) as run:
        rows = pipeline(target).take_all(max_rows=6, max_bytes=1048576)
        assert [row['id'] for row in rows] == list(range(5))
        assert [row['receipt_ref']['index'] for row in rows] == [0, 1, 0, 1, 0]
        if independent:
            with run.journal._connection() as db:
                heads = [json.loads(row[0]) for row in db.execute(
                    'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
                assert len(heads) == 4 and all(head['completion'] is not None for head in heads)
    assert batches == [(0, 2, False), (1, 2, False), (2, 1, False), (3, 0, True)]
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 5


@pytest.mark.parametrize(('mode', 'window'), [('thread', 'head'), ('process', 'receipt')])
def test_fixed_write_cold_recovery_keeps_original_publication_and_receipts(
        tmp_path, monkeypatch, operator_store_capability, mode, window):
    from demiflow.collect import document_publication
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    published, publish = [], document_publication.publish_document_batch
    def counted(target, items, **kwargs):
        result = publish(target, items, **kwargs)
        published.extend(result)
        return result
    monkeypatch.setattr(document_publication, 'publish_document_batch', counted)
    original, selected = dataflow.DataflowExecution._pump_once, []
    # The sealed writer is also visible directly in the real Driver. Avoid
    # changing any target or batch invocation while injecting its interruption.
    def interrupted(owner, **kwargs):
        result = original(owner, **kwargs)
        writer = {node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'WriteOp'}
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        head = next((head for head in heads if head['candidate']['unit']['occurrence_id'] in writer
            and head['completion'] is None and any(item['completed'] for item in head['inputs'])), None)
        if head is not None:
            selected.append(head)
            raise RuntimeError('interrupt original confirmed write head')
        return result
    target = declaration(tmp_path)
    execution = ExecutionConfig(workers=4, partitions=1, worker_mode=mode)
    with pytest.raises(Exception, match='interrupt original') as failure:
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            reference = run.ref
            def fault(point, commit_id):
                fact = run.journal.execution_commit(commit_id)
                if point == 'after_sink_receipt' and fact is not None and fact['action_id'] != 'action-1':
                    selected.append(fact)
                    raise RuntimeError('interrupt original durable write receipt')
            with monkeypatch.context() as patch:
                if window == 'head':
                    patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupted)
                else:
                    patch.setattr(commit, 'fault_point', fault)
                pipeline(target, rows=9).take_all(max_rows=10, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    assert selected and 0 < len(published) < 9
    def forbidden(*args, **kwargs):
        raise AssertionError('Fixed write recovery requested a common cut or recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline(target, rows=9).take_all(max_rows=10, max_bytes=1048576)
    assert [row['id'] for row in rows] == list(range(9))
    assert [row['receipt_ref']['index'] for row in rows] == [0, 1] * 4 + [0]
    assert len(published) == 9
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 9


def test_fixed_write_does_not_repeat_an_external_effect_without_its_receipt(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.collect import document_publication
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    published, publish = [], document_publication.publish_document_batch
    def counted(target, items, **kwargs):
        result = publish(target, items, **kwargs)
        published.extend(result)
        return result
    monkeypatch.setattr(document_publication, 'publish_document_batch', counted)
    target = declaration(tmp_path)
    execution = ExecutionConfig(workers=4, partitions=1, worker_mode='thread')
    with pytest.raises(Exception, match='lost original external write receipt') as failure:
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            reference = run.ref
            def fault(point, commit_id):
                fact = run.journal.execution_commit(commit_id)
                if point == 'after_sink_commit_before_receipt' and fact is not None and fact['action_id'] != 'action-1':
                    raise RuntimeError('lost original external write receipt')
            with monkeypatch.context() as patch:
                patch.setattr(commit, 'fault_point', fault)
                pipeline(target).take_all(max_rows=6, max_bytes=1048576)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
    assert run._lease is None, getattr(failure.value, '__notes__', ())
    assert len(published) == 2
    def forbidden(*args, **kwargs):
        raise AssertionError('Unknown target publication requested recompilation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with pytest.raises((DataflowError, UnresolvedCommit), match='UNKNOWN_EFFECT|first-dispatch'):
        with RunContext.resume(reference, execution=execution):
            pipeline(target).take_all(max_rows=6, max_bytes=1048576)
    assert len(published) == 2
    with sqlite3.connect(target.library.index_path) as db:
        assert db.execute('SELECT count(*) FROM documents').fetchone()[0] == 2


def test_fixed_write_waits_for_confirmed_inputs_on_existing_delivery_queue(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.outputs.write_batches import GraphWriteBatches
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    confirm, delayed = OperatorCheckpointJournal._confirm, []
    ready, waiting = OperatorCheckpointJournal.publication_input_ready, []
    publish, observed = GraphWriteBatches._publish_original, []
    def delay(ledger, db, candidate_id, **kwargs):
        # Both immediate save confirmation and delayed retries pass here.
        row = db.execute('SELECT unit FROM runtime_operator_checkpoints WHERE candidate_id=?',
            (candidate_id,)).fetchone()
        if row is not None and json.loads(row[0])['scope_kind'] == 'source' and len(delayed) < 4:
            delayed.append(candidate_id)
            return False
        return confirm(ledger, db, candidate_id, **kwargs)
    def inspect(ledger, stream, **kwargs):
        result = ready(ledger, stream, **kwargs)
        if not result:
            waiting.append(kwargs)
        return result
    def guarded(owner, declaration, operation):
        body, batch = declaration['request'], declaration['batch']
        ledger = owner.service.execution._operator_checkpoint
        from demiflow.execution.contracts.operator_routes import input_stream
        edge = ledger.edges[owner.edge.edge_id]
        stream = input_stream(ledger.physical, edge, owner.edge, run_id=ledger.run['run_id'],
            action_id=ledger.action_id, partition=body['partition'], bounds=ledger.bounds)
        if batch['finish']:
            assert ready(ledger, stream, finished=True)
        else:
            start = body['ordinal'] * 2
            assert ready(ledger, stream, start=start, end=start+batch['rows'])
        observed.append(body['ordinal'])
        return publish(owner, declaration, operation)
    monkeypatch.setattr(OperatorCheckpointJournal, '_confirm', delay)
    monkeypatch.setattr(OperatorCheckpointJournal, 'publication_input_ready', inspect)
    monkeypatch.setattr(GraphWriteBatches, '_publish_original', guarded)
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=4, partitions=1, worker_mode='thread')):
        assert [row['id'] for row in pipeline(declaration(tmp_path)).take_all(
            max_rows=6, max_bytes=1048576)] == list(range(5))
    assert len(delayed) == 4 and waiting
    assert observed == [0, 1, 2, 3]


@pytest.mark.parametrize(('rows', 'workers'), [(0, 3), (5, 3), (5, 1)])
def test_fixed_lance_write_keeps_empty_target_and_original_versions(
        tmp_path, monkeypatch, operator_store_capability, rows, workers):
    import lance
    import pyarrow as pa
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.execution.action_driver import dataflow
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    target = LanceWriteSpec(str(tmp_path / 'target.lance'), mode='create', commit_scope='batch',
        schema=pa.schema([('id', pa.int64())]))
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=workers, partitions=1, worker_mode='thread', batch_rows=2)):
        result = data.range(rows).write(target, mode='create', output_ref='snapshot').take_all(
            max_rows=6, max_bytes=1048576)
    assert [row['id'] for row in result] == list(range(rows))
    assert [row['snapshot']['version'] for row in result] == ([] if rows == 0 else [1, 1, 2, 2, 3])
    dataset = lance.dataset(target.uri)
    assert dataset.to_table().to_pylist() == [dict(id=index) for index in range(rows)]
    assert dataset.version == (1 if rows == 0 else 3)
