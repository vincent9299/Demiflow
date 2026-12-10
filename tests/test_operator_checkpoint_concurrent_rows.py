"""Real overlapping state-free calls retain exact confirmed outputs on resume."""
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('batch_size', [1, 3])
def test_concurrent_row_calls_resume_confirmed_originals(tmp_path, monkeypatch, operator_store_capability, mode, batch_size):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    audit = str(tmp_path / 'original-calls.jsonl')
    async def paid(row):
        import asyncio
        import time
        import uuid
        members = [row['id']] if batch_size == 1 else [r['id'] for r in row]
        started = time.monotonic()
        await asyncio.sleep(.04 * (3 - members[0] % 3))
        result = dict(id=members[0], members=members, answer=uuid.uuid4().hex, started=started, finished=time.monotonic())
        with open(audit, 'a') as stream:
            stream.write(json.dumps(result) + '\n')
        return result if batch_size == 1 else [result]
    def pipeline():
        source = data.range(18)
        return (source.map(paid, concurrency=3, node_concurrency=3) if batch_size == 1 else
                source.map_batches(paid, batch_size=batch_size, batch_format='rows', concurrency=3, node_concurrency=3))
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent row recovery requested a global cut or recompile')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(execution, **kwargs):
        value = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "(json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL LIMIT 1").fetchone()
        if head:
            selected.append(json.loads(head[0]))
            raise RuntimeError('interrupt after concurrent row confirmation')
        return value
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    from test_operator_checkpoint_state import hold_source_after
    release_source = hold_source_after(monkeypatch, 9, max_grant_rows=3)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='interrupt after concurrent row confirmation'):
        with RunContext.start(tmp_path / 'run', execution=execution, limits={
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 384 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
                'checkpoint_unconfirmed_rows': 6, 'checkpoint_unconfirmed_bytes': 24576}) as run:
            reference = run.ref
            pipeline().take_all(max_rows=20, max_bytes=1 << 20)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert selected and run._lease is None
    release_source()
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution):
        rows = pipeline().take_all(max_rows=20, max_bytes=1 << 20)
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    assert sorted(row['members'] for row in rows) == [list(range(i, i+batch_size)) for i in range(0, 18, batch_size)]
    assert any(a['started'] < b['started'] < a['finished'] for a in after for b in after)
    if batch_size == 1:
        assert selected[0]['inputs'][0]['pending'] == []
    for start, end in selected[0]['inputs'][0]['completed']:
        for index in range(start, end):
            expected, = [row for row in before if index in row['members']]
            assert [row for row in after if index in row['members']] == [expected]
            assert [row for row in rows if index in row['members']] == [expected]
