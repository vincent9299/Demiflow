"""Only newly planned, count-only tails can drop implicit field redistributions."""
from dataclasses import replace

import pytest

from dataset_run_fixture import identity_row
from demiflow import data
from demiflow.execution.action_driver import dataflow
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning import dataflow_control, dataflow_fusion as fusion
from test_local_segments import config, layout, segments, LIMITS
from test_operator_checkpoint_execution import operator_store_capability


def chain(kind='map'):
    ds = data.from_items([{'id': i, 'v': 10 * i} for i in range(18)])
    if kind == 'map':
        ds = ds.select_columns(['id', 'v']).map(identity_row)
    elif kind == 'batch':
        ds = ds.map_batches(identity_row, batch_size=4, batch_format='rows')
    elif kind == 'shuffle':
        ds = ds.repartition(2, shuffle=True, keys=['id'])
    else:
        raise AssertionError(kind)
    return ds.select_columns(['id']).rename_columns({'id': 'out'})


def test_no_tail_change_for_an_explicit_route_or_observable_consumer():
    graph, base = layout(chain(), 2)
    aligned = tuple(n.occurrence_id for n in graph.nodes[-4:-1])
    assert segments(graph, base) == (aligned,)
    entries = {e.consumer: e.edge_id for e in graph.edges}
    # Both a requested round robin and a width mismatch look like rebalance
    # on the physical edge. Only the latter is optional.
    select = graph.nodes[-3]
    c = thaw_json(select.kernel.configuration)
    facts = dict(c['execution_contract'])
    facts['input_distribution'] = {'main': dict(facts['input_distribution']['main'], kind='round_robin')}
    changed = replace(select, kernel=replace(select.kernel, configuration=dict(c, execution_contract=facts)))
    explicit = replace(graph, nodes=tuple(changed if n is select else n for n in graph.nodes))
    assert not fusion._aligned_tail(explicit, base)
    for consumer in (aligned[1], graph.terminals[0]):
        g, plan = layout(chain(), 2)
        plan.exchanges = tuple(replace(e, mode='durable_incremental', storage_bytes=1 << 20)
                               if e.edge_id == entries[consumer] else e for e in plan.exchanges)
        assert not fusion._aligned_tail(g, plan)
    assert not fusion._aligned_tail(*layout(chain().map(identity_row), 2))
    assert not fusion._aligned_tail(*layout(chain().limit(4), 2))


def test_compare_protects_edges_outside_the_aligned_tail(tmp_path, monkeypatch):
    class Planned(Exception):
        pass

    layouts = []
    original = dataflow_control.seal_execution_proofs

    def seal(graph, p, **kw):
        layouts.append(original(graph, p, **kw))
        return layouts[-1]

    def inspect(owner):
        base, selected = layouts
        assert owner._physical.plan_id == selected.plan_id
        graph = owner._graph
        groups = (selected.stages[-2].occurrences,)
        assert [len(s.partitions) for s in selected.stages] == [2, 2, 1, 1]
        assert [e.routing for e in selected.exchanges] == ['forward', 'rebalance', 'forward', 'forward', 'forward']
        assert fusion.preserves_boundaries(base, selected, groups, graph=graph)
        assert not fusion.preserves_boundaries(base, selected, groups)
        outer, *rest = selected.exchanges
        for change in ({'credit_rows': 1}, {'producer_partitions': outer.producer_partitions[::-1]}):
            altered = replace(selected, exchanges=(replace(outer, **change), *rest))
            assert not fusion.preserves_boundaries(base, altered, groups, graph=graph)
        raise Planned()

    monkeypatch.setattr(dataflow_control, 'seal_execution_proofs', seal)
    monkeypatch.setattr(dataflow.DataflowExecution, 'start', inspect)
    with pytest.raises(Planned), RunContext.start(tmp_path / 'run', execution=config(), limits=LIMITS):
        chain().run()


@pytest.mark.parametrize('kind', ['map', 'batch', 'shuffle'])
def test_aligned_tail_cold_resume(tmp_path, monkeypatch, operator_store_capability, kind):
    plans = []
    pump = dataflow.DataflowExecution._pump_once

    def stop(owner, **kw):
        result = pump(owner, **kw)
        p = owner._physical
        stage = p.stages[-2]
        assert len(stage.occurrences) == 3 and len(stage.partitions) == 1
        assert sum(e.routing == 'rebalance' for e in p.exchanges) == 1
        with owner._action.context.journal._connection() as db:
            saved = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE stage_id=? AND head IS NOT NULL "
                               "AND (json_extract(head, '$.completion') IS NULL OR ?) "
                               "AND json_array_length(json_extract(head, '$.outputs[0].coverage')) > 0 LIMIT 1",
                               (stage.stage_id, kind == 'shuffle')).fetchone()
        if saved and not plans:
            plans.append(p)
            raise RuntimeError('interrupt aligned segment')
        return result

    def forbidden(*args, **kwargs):
        pytest.fail('no recompilation or global cut')

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    cfg = config()
    with monkeypatch.context() as fault:
        fault.setattr(dataflow.DataflowExecution, '_pump_once', stop)
        with pytest.raises(RuntimeError, match='interrupt aligned segment'):
            with RunContext.start(tmp_path / 'run', execution=cfg,
                                  limits=dict(LIMITS, checkpoint_unconfirmed_rows=2)) as run:
                ref = run.ref
                chain(kind).run()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(ref, execution=cfg):
        assert chain(kind).run().committed_output_rows == 18


@pytest.mark.parametrize('fmt', ['rows', 'pyarrow'])
def test_projection_does_not_change_a_saved_partial_batch(tmp_path, monkeypatch, operator_store_capability, fmt):
    from test_operator_checkpoint_state import hold_source_after

    def members(rows):
        if fmt == 'pyarrow':
            import pyarrow as pa
            return pa.table({'ids': [rows['id'].to_pylist()], 'discard': [1]})
        return [{'ids': [r['id'] for r in rows], 'discard': 1}]

    def read():
        return (data.range(10).map_batches(members, batch_size=4, batch_format=fmt)
                .select_columns(['ids']).take_all(max_rows=10, max_bytes=1 << 20))

    pump = dataflow.DataflowExecution._pump_once

    def stop(owner, **kw):
        result = pump(owner, **kw)
        stage = owner._physical.stages[-2]
        assert len(stage.occurrences) == 2
        with owner._action.context.journal._connection() as db:
            pending = db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE stage_id=? "
                                 "AND json_extract(head, '$.inputs[0].pending[0][1]') = 2 LIMIT 1",
                                 (stage.stage_id,)).fetchone()
        if pending:
            raise RuntimeError('interrupt after two of four')
        return result

    cfg = config(1)
    with monkeypatch.context() as fault:
        hold_source_after(fault, 2, max_grant_rows=2)
        fault.setattr(dataflow.DataflowExecution, '_pump_once', stop)
        with pytest.raises(RuntimeError, match='interrupt after two of four'):
            with RunContext.start(tmp_path / 'run', execution=cfg,
                                  limits=dict(LIMITS, checkpoint_unconfirmed_rows=2, timeout_s=75)) as run:
                ref = run.ref
                read()
    with RunContext.resume(ref, execution=cfg):
        assert read() == [{'ids': [0, 1, 2, 3]}, {'ids': [4, 5, 6, 7]}, {'ids': [8, 9]}]
