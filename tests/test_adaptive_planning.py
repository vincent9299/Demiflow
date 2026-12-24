"""A real cold resume must reuse the chosen stream, even when readers change speed."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_operator_checkpoint_execution import operator_store_capability


def test_adaptive_lookup_cold_resume(tmp_path, monkeypatch, operator_store_capability):
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.operators.lookup import LanceLookup
    from demiflow.planning.dataflow_place import validate_physical_dataflow

    uri = str(tmp_path / 'source.lance')
    rows = list(range(16))
    lance.write_dataset(pa.table({'id': rows, 'v': [3 * i for i in rows]}), uri)
    config = ExecutionConfig(workers=6, partitions=2, worker_mode='thread', block_size=4,
        batch_rows=1, native_resources={'max_row_bytes': 8192})

    def pipeline():
        return data.range(len(rows)).map_lookup({'uri': uri, 'version': 1}, on='id',
            columns=['v'], concurrency=1, max_bytes=4096, queue_depth=4)

    seen = set()
    lookup = LanceLookup.lookup

    def checked(self, row):
        result = lookup(self, row)
        assert result['matches'] == [{'v': row['id'] * 3}]
        seen.add(row['id'])
        return result

    monkeypatch.setattr(LanceLookup, 'lookup', checked)
    original = dataflow.DataflowExecution._pump_once
    interrupted = []

    def stop_after_save(owner, **kwargs):
        result = original(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            saved = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE "
                "head IS NOT NULL AND json_extract(head,'$.source_cursor.next_sequence') >= 2 "
                "AND json_extract(head,'$.state_refs.terminal') IS NULL LIMIT 1").fetchone()
        if saved and not interrupted:
            interrupted.append(owner)
            raise RuntimeError('stop with confirmed original routes')
        return result

    def forbidden(*args, **kwargs):
        raise AssertionError('unexpected global checkpoint or replanning')

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with monkeypatch.context() as fault:
        fault.setattr(dataflow.DataflowExecution, '_pump_once', stop_after_save)
        with pytest.raises(RuntimeError, match='confirmed original routes') as error:
            pipeline().run(execution=config, directory=tmp_path / 'run')
    owner, = interrupted
    plan = owner._physical
    edge, = [e for e in plan.exchanges if e.routing == 'adaptive']
    assert edge.credit_rows == 2 and len(edge.consumer_partitions) == 2
    assert edge.distribution.kind == 'unknown' and plan.operator_checkpoint is not None
    assert not plan.chunk_policies
    with pytest.raises(DataflowError, match='Adaptive'):
        validate_physical_dataflow(owner._graph, replace(plan, operator_checkpoint=None))
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    result = pipeline().run(resume=error.value.run_ref)
    assert result.run_ref == error.value.run_ref
    assert result.completion == 'source_exhausted' and result.committed_output_rows == len(rows)
    assert seen == set(rows)


@pytest.mark.parametrize('kind', ['predicate', 'multiple', 'python', 'lookup'])
def test_only_proven_lookup_can_move(kind):
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.planning.dataflow_place import _movable_work
    from types import SimpleNamespace
    ds = data.range(3)
    if kind == 'python':
        ds = ds.map(lambda row: row)
    else:
        ds = ds.map_lookup({'uri': '/absent', 'version': 1}, on='id',
            max_matches=2 if kind == 'multiple' else 1,
            when=(lambda row: row['id'] > 0) if kind == 'predicate' else None)
    kernel = compile_kernel_spec(ds._plan.operations[-1], program_ref=None,
        bounds=resolve_runtime_policy({}, {}, provider='local')[1])
    assert _movable_work(SimpleNamespace(kernel=kernel)) == (kind == 'lookup')
