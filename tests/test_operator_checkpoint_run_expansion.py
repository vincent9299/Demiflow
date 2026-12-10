"""A run replays indexed original expansion answers after a real interruption."""
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_finite_kernels import forbid_cuts
from test_operator_checkpoint_finite_sealed import independent_finite


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_run_replays_indexed_expansion_without_regenerating_answers(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    from demiflow.execution.contracts.operator_checkpoint import operator_output_index
    query = operator_plan.operator_checkpoint_limits
    def narrow(*args, **kwargs):
        return query(*args, **{**kwargs, 'output_rows': 1})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', narrow)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_finite)
    forbidden = forbid_cuts(monkeypatch)
    audit, target = str(tmp_path/'answers.jsonl'), tmp_path/'output.jsonl'
    def expand(row):
        import uuid
        for index in range(65):
            result = dict(id=index, answer=uuid.uuid4().hex)
            with open(audit, 'a') as stream:
                stream.write(json.dumps(result)+'\n')
            yield result
    def pipeline():
        return data.range(1).flat_map(expand, concurrency=1).write_json(str(target)).run()
    pump, captured = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'FlatMapOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if head['candidate']['unit']['occurrence_id'] == occurrence and head['completion']:
                assert any(operator_output_index(segment) is not None
                    for output in head['outputs'] for segment in output['segments'])
                captured.append(head)
                raise RuntimeError('after independently saved expansion')
        return result
    config = ExecutionConfig(workers=1, partitions=1, worker_mode=mode, memory_bytes=1 << 30)
    limits = dict(memory_bytes=config.memory_bytes, max_scratch_bytes=2 << 30,
        max_control_bytes=16 << 20, max_state_bytes=2 << 20, max_row_bytes=65536,
        max_batch_bytes=1 << 20, max_output_bytes=1 << 20, timeout_s=180)
    with pytest.raises(RuntimeError, match='independently saved expansion'):
        with RunContext.start(tmp_path/'run', execution=config, limits=limits) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    assert captured and run._lease is None
    before = Path(audit).read_bytes()
    expected = [json.loads(line) for line in before.splitlines()]
    assert len(expected) == 65
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config):
        result = pipeline()
    assert result.committed_output_rows == 65
    assert [json.loads(line) for line in target.read_text().splitlines()] == expected
    assert Path(audit).read_bytes() == before
