"""A real cold resume must reuse the chosen stream, even when readers change speed."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('suffix,partitions,workers', [(False, 2, 6), (True, 2, 12), (False, 4, 4), (True, 4, 10)])
def test_adaptive_lookup_cold_resume(tmp_path, monkeypatch, operator_store_capability, suffix, partitions, workers):
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.operators.lookup import LanceLookup
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    from demiflow.execution.pipeline.run_context import RunContext

    uri = str(tmp_path / 'source.lance')
    rows = list(range(16))
    lance.write_dataset(pa.table({'id': rows, 'v': [3 * i for i in rows]}), uri)
    original_shape = not suffix and partitions == 2
    limits = {'memory_bytes': 4 << 30, 'max_control_bytes': 192 << 20, 'checkpoint_unconfirmed_rows': 2}
    config = ExecutionConfig(workers=workers, partitions=partitions, worker_mode='thread', block_size=4,
        **({} if original_shape else {'memory_bytes': limits['memory_bytes']}),
        batch_rows=1, native_resources={'max_row_bytes': 8192})

    def pipeline():
        ds = data.range(len(rows)).map_lookup({'uri': uri, 'version': 1}, on='id',
            columns=['v'], concurrency=1, max_bytes=4096, queue_depth=4)

        if suffix:
            return ds.select_columns(['id', 'matches']).rename_columns({'matches': 'hits'}).drop_columns(['id'])
        return ds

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
            if original_shape:
                pipeline().run(execution=config, directory=tmp_path / 'run')
            else:
                with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
                    ref = run.ref
                    pipeline().run()
    owner, = interrupted
    plan = owner._physical
    edge, = [e for e in plan.exchanges if e.routing == 'adaptive']
    assert edge.credit_rows == max(1, 4 // len(edge.producer_partitions)) and len(edge.consumer_partitions) == 2
    if suffix:
        assert all(len(s.partitions) == s.replica_target == 2 for s in plan.stages[1:-1])
        assert all(e.routing == 'forward' for e in plan.exchanges[1:-1])
    assert edge.distribution.kind == 'unknown' and plan.operator_checkpoint is not None
    assert not plan.chunk_policies
    with pytest.raises(DataflowError, match='Adaptive'):
        validate_physical_dataflow(owner._graph, replace(plan, operator_checkpoint=None))
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    if original_shape:
        result = pipeline().run(resume=error.value.run_ref)
        assert result.run_ref == error.value.run_ref
    else:
        with RunContext.resume(ref, execution=config):
            result = pipeline().run()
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


def test_grouped_fields_feed_independent_adaptive_receivers(tmp_path, monkeypatch, operator_store_capability):
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.operators.lookup import LanceLookup

    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'x': list(range(16)), 'v': [3 * i for i in range(16)]}), uri)
    config = ExecutionConfig(workers=12, partitions=2, worker_mode='thread', block_size=4,
        batch_rows=1, memory_bytes=2 << 30, native_resources={'max_row_bytes': 8192})

    def pipeline():
        return (data.range(16).select_columns(['id']).rename_columns({'id': 'x'}).select_columns(['x'])
            .map_lookup({'uri': uri, 'version': 1}, on='x', columns=['v'], concurrency=1,
                        max_bytes=4096, queue_depth=4))

    checked, plans = set(), []
    original = LanceLookup.lookup
    pump = dataflow.DataflowExecution._pump_once

    def lookup(self, row):
        value = original(self, row)
        assert value['matches'] == [{'v': 3 * row['x']}]
        checked.add(row['x'])
        return value

    def stop(owner, **kwargs):
        result = pump(owner, **kwargs)
        if checked and not plans:
            with owner._action.context.journal._connection() as db:
                saved = db.execute('SELECT 1 FROM runtime_operator_checkpoints WHERE head IS NOT NULL '
                    'AND stage_id = ? LIMIT 1', (owner._physical.stages[1].stage_id,)).fetchone()
            if saved:
                plans.append(owner._physical)
                raise RuntimeError('interrupt grouped producer')
        return result

    def forbidden(*args, **kwargs):
        raise AssertionError('cannot choose a new receiver on resume')

    monkeypatch.setattr(LanceLookup, 'lookup', lookup)
    with monkeypatch.context() as fault:
        fault.setattr(dataflow.DataflowExecution, '_pump_once', stop)
        with pytest.raises(RuntimeError, match='interrupt grouped producer'):
            with RunContext.start(tmp_path / 'run', execution=config, limits={'memory_bytes': 2 << 30}) as run:
                ref = run.ref
                pipeline().run()
    plan, = plans
    source, fields, receiver, terminal = plan.stages
    assert len(fields.occurrences) == 3 and len(receiver.occurrences) == 1
    adaptive, = [edge for edge in plan.exchanges if edge.routing == 'adaptive']
    assert adaptive.producer_partitions == fields.partitions
    assert adaptive.consumer_partitions == receiver.partitions and len(receiver.partitions) == 2
    assert adaptive.credit_rows == 2 and len(plan.operator_checkpoint['units']) == 6
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(ref, execution=config):
        result = pipeline().run()
        assert result.committed_output_rows == 16 and checked == set(range(16))


@pytest.mark.parametrize('extra', [0, 3])
def test_two_local_segments_preserve_adaptive_route_across_resume(tmp_path, monkeypatch, operator_store_capability, extra):
    from dataset_run_fixture import identity_row
    import lance
    import pyarrow as pa
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.operators.lookup import LanceLookup
    from demiflow.planning import dataflow_control, dataflow_fusion

    # A passing cold resume on the central path would not exercise the
    # fresh work bindings required before direct replay.
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    bindings = []
    install = DeliveryExchange.bind_direct

    def record(owner, producer, receiver, routes, *, control):
        install(owner, producer, receiver, routes, control=control)
        bindings.extend((route['edge_id'], control[1]) for route in routes)

    monkeypatch.setattr(DeliveryExchange, 'bind_direct', record)
    uri = str(tmp_path / 'lookup.lance')
    lance.write_dataset(pa.table({'key': range(32), 'v': [3 * i for i in range(32)]}), uri)
    config = ExecutionConfig(workers=20 if extra else 16, partitions=2, worker_mode='thread', memory_bytes=4 << 30,
        block_size=4, batch_rows=1, native_resources={'max_row_bytes': 8192})
    limits = {'memory_bytes': 4 << 30, 'max_control_bytes': 192 << 20, 'checkpoint_unconfirmed_rows': 2}

    def pipeline():
        rows = (data.range(32).select_columns(['id']).rename_columns({'id': 'x'}).map(identity_row, concurrency=2)
                .select_columns(['x']).rename_columns({'x': 'key'}))
        for _ in range(extra):
            rows = rows.map(identity_row)
        return (rows.map(identity_row, concurrency=2)
                .map_lookup({'uri': uri, 'version': 1}, on='key', columns=['v'],
                            concurrency=1, max_bytes=4096, queue_depth=4))

    checked, plans = set(), []
    lookup = LanceLookup.lookup
    seal = dataflow_control.seal_execution_proofs
    pump = dataflow.DataflowExecution._pump_once

    def observe(*args, **kwargs):
        # Before a width retry the reference itself may lack driver space.
        # Observe that layout but only accept an actually sealed result.
        plans.append(args[1])
        plans[-1] = seal(*args, **kwargs)
        return plans[-1]

    def check(self, row):
        result = lookup(self, row)
        assert result['matches'] == [{'v': row['key'] * 3}]
        checked.add(row['key'])
        return result

    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        if checked:
            with owner._action.context.journal._connection() as db:
                saved = db.execute('SELECT 1 FROM runtime_operator_checkpoints WHERE head IS NOT NULL '
                    'AND stage_id = ? LIMIT 1', (owner._physical.stages[1].stage_id,)).fetchone()
            if saved:
                assert owner._physical.plan_id == plans[-1].plan_id
                raise RuntimeError('interrupt live segment')
        return result

    def forbidden(*args, **kwargs):
        pytest.fail('no full cut or physical reselection')

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    monkeypatch.setattr(LanceLookup, 'lookup', check)
    with monkeypatch.context() as fault:
        fault.setattr(dataflow_control, 'seal_execution_proofs', observe)
        fault.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
        with pytest.raises(RuntimeError, match='interrupt live segment'):
            with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
                ref = run.ref
                pipeline().run()
    base, selected = plans
    assert len(base.stages) == 9 + extra
    assert [len(s.occurrences) for s in selected.stages] == [1, 2, 1, 2, *([extra] if extra else []), 1, 1, 1]
    assert [sum(len(s.partitions) for s in p.stages) for p in plans] == [15 + extra, 11 + int(bool(extra))]
    assert len(selected.exchanges) == 8 + extra and len(selected.operator_checkpoint['units']) == 9 + extra
    adaptive, = [e for e in selected.exchanges if e.routing == 'adaptive']
    assert len(adaptive.consumer_partitions) == 2
    assert adaptive == next(e for e in base.exchanges if e.routing == 'adaptive')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(dataflow_fusion, 'local_segments', forbidden)
    previous = {grant for e, grant in bindings if e == adaptive.edge_id}
    bindings.clear()
    with RunContext.resume(ref, execution=config):
        result = pipeline().run()
        assert result.committed_output_rows == 32 and checked == set(range(32))
    current = {grant for e, grant in bindings if e == adaptive.edge_id}
    assert previous and current and previous.isdisjoint(current)


@pytest.mark.parametrize('fits', [True, False])
def test_existing_unkeyed_fanout_preserves_the_original_producer(tmp_path, monkeypatch, operator_store_capability, fits):
    from dataset_run_fixture import identity_row
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.planning import dataflow_place as placement

    config = ExecutionConfig(workers=8, partitions=2, worker_mode='thread', block_size=4, batch_rows=1,
                             memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    limits = {'memory_bytes': 4 << 30, 'max_control_bytes': 192 << 20, 'checkpoint_unconfirmed_rows': 2}
    if not fits:
        limits.update(max_row_bytes=8192, max_batch_bytes=16384)
    plans = []
    original = dataflow.compile_physical_dataflow

    def observe(graph, *args, **kwargs):
        plan = original(graph, *args, **kwargs)
        plans.append((graph, plan))
        return plan

    def pipeline():
        return data.range(16).map(identity_row, concurrency=2).select_columns(['id'])

    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', observe)
    with RunContext.start(tmp_path / 'run', execution=config, limits=limits):
        assert pipeline().run().committed_output_rows == 16
    (graph, plan), = plans
    if fits:
        assert [e.routing for e in plan.exchanges] == ['rebalance'] * 3
        return
    assert [e.routing for e in plan.exchanges] == ['rebalance', 'adaptive', 'rebalance']
    first, selected, _ = plan.exchanges
    assert len(first.consumer_partitions) == len(selected.producer_partitions) == 1
    assert len(selected.consumer_partitions) == 2 and selected.distribution.kind == 'unknown'
    placement.validate_physical_dataflow(graph, plan)
    with pytest.raises(DataflowError, match='Adaptive'):
        placement.validate_physical_dataflow(graph, replace(plan, exchanges=(
            replace(first, routing='adaptive'), *plan.exchanges[1:])))
    with pytest.raises(DataflowError, match='Adaptive'):
        placement.validate_physical_dataflow(graph, replace(plan, stages=(
            *plan.stages[:2], replace(plan.stages[2], replica_target=1), plan.stages[3])))
