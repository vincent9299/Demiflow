"""Fused consumers drain a live expansion without waiting on its final head."""
import json
from pathlib import Path

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('nested', [False, True])
def test_fused_expansion_recovers_original_answers_after_upstream_save(tmp_path, monkeypatch, mode, nested):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator

    def no_cut(*args, **kwargs):
        raise AssertionError('Independent expansion requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', no_cut)
    audit = str(tmp_path / 'answers.jsonl')
    def expand(row):
        import uuid
        for index in range(8):
            result = dict(id=row['id'] * 8 + index, answer=uuid.uuid4().hex)
            with open(audit, 'a') as stream:
                stream.write(json.dumps(result) + '\n')
            yield result
    def scalar(row):
        return row
    def expand_again(row):
        for child in range(2):
            yield {**row, 'id': row['id'] * 2 + child}
    def pipeline():
        first = data.range(2).flat_map(expand, concurrency_group='chain')
        second = (first.flat_map(expand_again, concurrency_group='chain') if nested
                  else first.map(scalar, concurrency_group='chain'))
        return second.map(scalar, concurrency_group='chain').take_all(max_rows=32, max_bytes=1 << 20)

    pump, saved = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        occurrence = next(node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'FlatMapOp')
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        for head in heads:
            if (head['candidate']['unit']['occurrence_id'] == occurrence
                    and head['inputs'] and head['inputs'][0]['completed']):
                saved.append(head)
                raise RuntimeError('after original expanding input saved')
        return result

    # Keep real memory pressure: wider nominal windows may now fit at 256 MiB.
    # This case must exercise the bounded append index and its old-grant fence.
    config = ExecutionConfig(workers=4, partitions=1, worker_mode=mode,
        memory_bytes=160 << 20, batch_rows=4, block_size=2, node_groups={'chain': 3 if nested else 2})
    limits = dict(timeout_s=45, cancel_grace_s=3, max_row_bytes=8192, max_batch_bytes=65536)
    with pytest.raises(RuntimeError, match='original expanding input saved'):
        with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    with RunContext.resume(reference, execution=config):
        result = pipeline()
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    factor = 2 if nested else 1
    assert [row['id'] for row in result] == list(range(16 * factor))
    for start, end in saved[0]['inputs'][0]['completed']:
        for parent in range(start, end):
            original = [row for row in before if row['id'] // 8 == parent]
            assert len(original) == 8
            assert [row for row in after if row['id'] // 8 == parent] == original
            expected = ([{**row, 'id': row['id'] * 2 + child} for row in original for child in range(2)]
                        if nested else original)
            assert result[parent * 8 * factor:(parent + 1) * 8 * factor] == expected
    sealed = load_execution_plan(tmp_path / 'run', 'action-1')
    operators = [node.occurrence_id for node in sealed['graph'].nodes
                 if node.kernel.kind in ('FlatMapOp', 'MapOp')]
    assert len(operators) == 3
    assert any(set(operators) <= set(stage.occurrences) for stage in sealed['physical'].stages)
    assert all(sealed['physical'].operator_checkpoint['units'][occ]['limits']['spool_index_roots']
               for occ in operators)
    # The new consumer spool must not be smuggled into a historical grant.
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.operator_checkpoint_spec import freeze_operator_checkpoint_spec
    from demiflow.planning.operator_checkpoints import validate_operator_checkpoint_resources
    physical = sealed['physical']
    legacy = thaw_json(physical.operator_checkpoint)
    for unit in legacy['units'].values():
        unit['limits']['progress_revision'] = 4
    legacy = freeze_operator_checkpoint_spec(legacy, stages=physical.stages, bounds=physical.bounds)
    with pytest.raises(DataflowError, match='original owner proofs'):
        validate_operator_checkpoint_resources(sealed['graph'], replace(physical, operator_checkpoint=legacy))
