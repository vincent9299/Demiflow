"""Native readers keep their original predicate hooks at local boundaries."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from operator_checkpoint_state_fixture import CountingPredicate
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize(('kind', 'mode'), [('lookup', 'thread'), ('documents', 'process')])
def test_native_predicate_state_matches_confirmed_input_prefix(
        tmp_path, monkeypatch, operator_store_capability, kind, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_common_document_read import actor
    import lance
    import pyarrow as pa
    uri = str(tmp_path / 'lookup.lance')
    lance.write_dataset(pa.table({'id': list(range(12)), 'value': list(range(12))}), uri)
    original = [dict(id=n, request=None) for n in range(12)]
    audit = tmp_path / 'restores'
    def pipeline():
        source = data.from_items(original)
        predicate = CountingPredicate(audit, enabled=kind == 'lookup')
        source = (source.map_lookup({'uri': uri, 'version': 1}, on='id', columns=['value'],
            max_bytes=1024, when=predicate, concurrency=1) if kind == 'lookup' else
            source.map(actor(when=predicate), concurrency=1))
        return source.take_all(max_rows=12, max_bytes=1 << 20)
    def forbidden(*args, **kwargs):
        raise AssertionError('Native predicate requested a global cut or recompiled its original plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    pump, saved = dataflow.DataflowExecution._pump_once, []
    def interrupt(execution, **kwargs):
        result = pump(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if head:
            saved.append(json.loads(head[0]))
            raise RuntimeError('interrupt after confirmed predicate progress')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='confirmed predicate progress'):
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 65536, 'max_batch_bytes': 131072, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 1, 'checkpoint_unconfirmed_bytes': 65536},
                execution=execution) as run:
            reference = run.ref
            pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert run._lease is None and len(saved) == 1
    completed = saved[0]['inputs'][0]['completed']
    assert completed[0][0] == 0 and len(completed) == 1
    prefix = completed[0][1]
    assert 0 < prefix < 12 and not saved[0]['inputs'][0]['pending']
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', pump)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    expected = [dict(row, matches=[{'value': row['id']}]) if kind == 'lookup' and row['id'] % 2 else row
                for row in original]
    with RunContext.resume(reference, execution=execution) as resumed:
        assert pipeline() == expected
        assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert [json.loads(line) for line in audit.read_text().splitlines()] == [{'count': prefix}]
