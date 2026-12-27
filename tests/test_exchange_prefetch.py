"""Full, replayable demand may batch transport without widening the map queue."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.action_driver import dataflow
from demiflow.execution.pipeline.run_context import RunContext


def _noop(row):
    return row


class _Planned(Exception):
    pass


@pytest.mark.parametrize('mode, rows', [('all', 8), ('explicit', 1), ('take', 1)])
def test_first_live_map_uses_only_proved_full_demand(tmp_path, monkeypatch, mode, rows):
    compile_plan = dataflow.compile_physical_dataflow

    def capture(graph, *args, **kwargs):
        plan = compile_plan(graph, *args, **kwargs)
        assert plan.operator_checkpoint is not None
        first = next(e for e in graph.edges if e.producer in graph.sources)
        edge = next(e for e in plan.exchanges if e.edge_id == first.edge_id)
        config = next(n.kernel.configuration for n in graph.nodes if n.occurrence_id == first.consumer)
        assert config['concurrency'] == 1
        assert config['queue_depth'] == (1 if mode == 'explicit' else None)
        assert edge.credit_rows == rows and edge.credit_bytes == 2 << 20
        if mode == 'all':
            assert len(edge.producer_partitions) == 2 and len(edge.consumer_partitions) == 1
        raise _Planned

    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', capture)
    config = ExecutionConfig(workers=16, partitions=2, worker_mode='process',
        memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    with pytest.raises(_Planned), RunContext.start(tmp_path / 'run', execution=config,
            limits=dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192,
                        max_batch_bytes=524288)):
        ds = data.from_items([{'id': i} for i in range(80)])
        ds = ds.map(_noop, queue_depth=1 if mode == 'explicit' else None).map(_noop)
        ds = ds.select_columns(['id']).rename_columns({'id': 'x'})
        if mode == 'take':
            ds.take(1)
        else:
            ds.write_parquet(str(tmp_path / 'result.parquet'), mode='create').run()
