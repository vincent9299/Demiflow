"""Original terminal delivery batches retain exact results and close duties."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


def limits():
    return dict(memory_bytes=768 << 20, max_scratch_bytes=256 << 20,
        max_state_bytes=1 << 20, max_control_bytes=16 << 20,
        max_row_bytes=4096, max_batch_bytes=4096, timeout_s=60,
        checkpoint_unconfirmed_rows=64, checkpoint_unconfirmed_bytes=262144)


@pytest.mark.parametrize('native', [False, True])
def test_terminal_uses_original_bounded_blocks_and_contiguous_delivery_positions(
        tmp_path, monkeypatch, operator_store_capability, native):
    import numpy as np
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    # Pin this actual business callable without importing the test module's
    # transitive fixture/pytest namespace as business dependencies.
    def numpy_row(row):
        import numpy as np
        return dict(id=row['id'], body=np.arange(32, dtype='int64') + row['id'])
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    # Exercise full/EOI flushing independently of machine speed. The original
    # latency path is covered by the same DeliveryBlocks clock tests.
    monkeypatch.setattr('demiflow.execution.worker.delivery_blocks.monotonic', lambda: 0.)
    publish, blocks = WorkerGraphRunner._publish_records, []
    def observed(runner, records, **kwargs):
        result = publish(runner, records, **kwargs)
        if kwargs['spec'] is None:
            blocks.append((len(records), runner._terminal_delivery_sequence))
        return result
    monkeypatch.setattr(WorkerGraphRunner, '_publish_records', observed)
    original = [dict(id=index, body=np.arange(32, dtype='int64') + index if native else '雪' * 100)
                for index in range(24)]
    with RunContext.start(tmp_path / 'run', limits=limits(),
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        source = (data.range(24).map(numpy_row, concurrency=1, node_concurrency=1)
                  if native else data.from_items(original))
        rows = source.select_columns(['id', 'body']).take_all(max_rows=30, max_bytes=1 << 20)
        assert [row['id'] for row in rows] == list(range(24))
        for actual, expected in zip(rows, original):
            if native:
                assert np.array_equal(actual['body'], expected['body'])
            else:
                assert actual['body'] == expected['body']
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert sum(count for count, _ in blocks) == 24 and max(count for count, _ in blocks) > 1
    offset = 0
    for count, end in blocks:
        offset += count
        assert end == offset
    assert run._lease is None


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('batches', [False, True])
@pytest.mark.parametrize('remote', [False, True])
def test_early_terminal_iterator_close_retires_unread_original_batch(
        tmp_path, monkeypatch, operator_store_capability, mode, batches, remote):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    from demiflow.execution.action_driver import work_satisfaction
    authorize, facts = work_satisfaction.require_original_operator_demand, []
    def observed(ex, candidate, values, outputs=None):
        result = authorize(ex, candidate, values, outputs)
        facts.extend(values)
        return result
    monkeypatch.setattr(work_satisfaction, 'require_original_operator_demand', observed)
    options = limits()
    if remote:
        from test_operator_checkpoint_remote import independent_unfused
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
        options.update(memory_bytes=1536 << 20, max_control_bytes=32 << 20, max_scratch_bytes=512 << 20)
    with RunContext.start(tmp_path / 'run', limits=options,
            execution=ExecutionConfig(workers=3 if remote else 1, partitions=1, worker_mode=mode)) as run:
        source = data.range(4096).select_columns(['id'])
        rows = source.iter_batches(batch_size=4, batch_format='pyarrow') if batches else source.iter_rows()
        try:
            first = next(rows)
            assert (first.to_pylist() if batches else [first]) == [{'id': i} for i in range(4 if batches else 1)]
        finally:
            rows.close()
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert run._lease is None
    closed = [f for f in facts if f['kind'] == 'consumer_close']
    assert closed and all(f['accepted_rows'] == (4 if batches else 1) and 'limit' not in f for f in closed)
    source_head, = [head for head in heads(run) if head['source_cursor']]
    assert source_head['completion']['reason'] == 'demand_satisfied'
    assert not source_head['source_cursor']['end_of_input']


def heads(run):
    import json
    with run.journal._connection() as db:
        return [json.loads(row[0]) for row in db.execute(
            'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]


def test_consumer_close_recovers_confirmed_decision_without_new_source_demand(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    import json
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def no_cut(*args, **kwargs):
        raise AssertionError('Consumer close must not coordinate a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', no_cut)
    saved, confirm = OperatorCheckpointJournal.saved, OperatorCheckpointJournal.confirm
    lost = []
    def lose_reply(ledger, candidate_id, result):
        if result and not lost:
            with ledger.journal._connection() as db:
                row = db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?',
                                 (candidate_id,)).fetchone()
            head = None if row is None else json.loads(row[0])
            if head is not None and head['completion'] is not None and head['completion']['reason'] == 'demand_satisfied':
                lost.append(head)
                raise RuntimeError('lost independent consumer-close confirmation reply')
        return result
    def interrupted_saved(ledger, manifest, **kwargs):
        if lost:
            raise RuntimeError('lost independent consumer-close confirmation reply')
        result = saved(ledger, manifest, **kwargs)
        from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id
        return lose_reply(ledger, operator_candidate_id(manifest['candidate'], bounds=ledger.bounds), result)
    def interrupted_confirm(ledger, candidate_id, **kwargs):
        if lost:
            raise RuntimeError('lost independent consumer-close confirmation reply')
        return lose_reply(ledger, candidate_id, confirm(ledger, candidate_id, **kwargs))
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', interrupted_saved)
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', interrupted_confirm)
    config = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    def pipeline():
        return data.range(4096).select_columns(['id']).iter_rows()
    with pytest.raises(RuntimeError, match='lost independent consumer-close confirmation reply'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=config) as run:
            reference = run.ref
            rows = pipeline()
            assert next(rows) == {'id': 0}
            rows.close()
    assert lost and run._lease is None
    original = heads(run)
    source_position = max(h['source_cursor']['next_sequence'] for h in original if h['source_cursor'])
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', saved)
    monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', confirm)
    def no_compile(*args, **kwargs):
        raise AssertionError('Recovery must load the original sealed consumer-close contract')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', no_compile)
    with pytest.raises(RuntimeError, match='after original publication'):
        with RunContext.resume(reference, execution=config) as resumed:
            recovered = list(pipeline())
            assert [row['id'] for row in recovered] == list(range(len(recovered)))
            assert 0 < len(recovered) <= source_position < 4096
            final = heads(resumed)
            assert all(head['completion'] is not None for head in final)
            source, = [h for h in final if h['source_cursor']]
            assert source['source_cursor']['next_sequence'] == source_position
            assert not source['source_cursor']['end_of_input']
            assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            raise RuntimeError('after original publication')
    # Already published close results use the ordinary read-only path; no
    # worker or source is started just to reconstruct a completion label.
    with RunContext.resume(reference, execution=config):
        assert list(pipeline()) == recovered
