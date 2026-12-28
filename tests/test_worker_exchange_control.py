"""Assert real control traffic at the Driver boundary, including mixed phases."""
import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.pipeline.run_context import RunContext


def passthrough(row):
    return row


def observe(monkeypatch):
    direct, traffic = set(), []
    install, handle = DeliveryExchange.bind_direct, DataflowExecution._handle_event

    def bind(owner, source, target, routes, **kwargs):
        install(owner, source, target, routes, **kwargs)
        direct.update((r['edge_id'], r['producer_partition'], r['target_partition']) for r in routes)

    def record(owner, event):
        if event.kind in ('data', 'ack'):
            traffic.append((event.kind, event.payload.get('phase')))
        return handle(owner, event)

    monkeypatch.setattr(DeliveryExchange, 'bind_direct', bind)
    monkeypatch.setattr(DataflowExecution, '_handle_event', record)
    return direct, traffic


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_mixed_write_keeps_all_live_edges_off_driver(tmp_path, monkeypatch, mode):
    import pyarrow.parquet as parquet
    direct, traffic = observe(monkeypatch)
    cfg = ExecutionConfig(workers=16, partitions=2, worker_mode=mode,
        memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    target = tmp_path / 'out.parquet'
    with RunContext.start(tmp_path / 'run', execution=cfg, limits=dict(
            memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192, max_batch_bytes=524288)):
        rows = data.from_items([{'id': i, 'blob': bytes([i])} for i in range(40)])
        result = (rows.map(passthrough).map(passthrough).select_columns(['id'])
                  .rename_columns({'id': 'x'}).write_parquet(str(target), mode='create').run())
        assert result.committed_output_rows == 40
    assert sorted(parquet.read_table(target)['x'].to_pylist()) == list(range(40))
    assert len(direct) == 5 and len({s[0] for s in direct}) == 3
    assert not [event for event in traffic if event != ('ack', None)]


def test_early_demand_keeps_original_authorized_stop(tmp_path, monkeypatch):
    direct, traffic = observe(monkeypatch)
    cfg = ExecutionConfig(workers=6, partitions=2, worker_mode='thread',
                          native_resources={'max_row_bytes': 8192})
    with RunContext.start(tmp_path / 'run', execution=cfg):
        output = data.range(80).map(passthrough, queue_depth=1).take(1)
        assert len(output) == 1
    assert not direct and ('data', None) in traffic


def discard(row):
    return False


def test_process_receivers_confirm_empty_streams(tmp_path, monkeypatch):
    direct, traffic = observe(monkeypatch)
    cfg = ExecutionConfig(workers=16, partitions=2, worker_mode='process',
                          memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    with RunContext.start(tmp_path / 'run', execution=cfg, limits=dict(
            memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192, max_batch_bytes=524288)):
        result = data.range(12).filter(discard).map(passthrough).run()
    assert result.committed_output_rows == 0
    assert direct and not traffic


def test_route_selection_falls_back_for_the_entire_connected_component():
    from types import SimpleNamespace as NS
    exchange = DeliveryExchange.__new__(DeliveryExchange)
    exchange._bounds = NS(max_open_files=64, max_pending_events=64,
                          max_control_bytes=16 << 20, max_resident_bytes=64 << 20)
    exchange._physical = NS(policy=NS(provider='local'), operator_checkpoint={}, chunk_policies=(),
        exchanges=[NS(edge_id=e, mode='memory_incremental', producer_partitions=(p,),
                      consumer_partitions=(c,), chunk_domain_id=None)
                   for e, p, c in [('first', 'a', 'b'), ('second', 'b', 'c')]])
    exchange._admission_lanes = {('edge', 'first', 'a', 'b'), ('edge', 'second', 'b', 'c')}
    graph = NS(jobs=(), edges=[NS(edge_id='first', consumer='b'), NS(edge_id='second', consumer='c')],
               nodes=[NS(occurrence_id=p, kind='operator',
                         kernel=NS(kind='MapOp', configuration={}, inputs=[])) for p in 'abc'])
    exchange.prepare_routes(graph)
    works = [NS(partition_id=p, chunk=None) for p in 'abc']
    hosts = dict.fromkeys('abc', 'host')
    assert exchange.direct_candidates(graph, works, hosts) == {('a', 'b'), ('b', 'c')}
    assert not exchange.direct_candidates(graph, works, dict(hosts, c='other'))
    assert not exchange.direct_candidates(graph, works[:-1], hosts)
    # A complete-input consumer keeps ordinary records alive through
    # kernel close. The connected upstream must share the fallback.
    graph.nodes[-1].kernel.inputs = [NS(requirement='finite_complete', ordering='none')]
    assert not exchange.direct_candidates(graph, works, hosts)
    graph.nodes[-1].kernel.inputs = []
    exchange._bounds.max_open_files = 8
    assert not exchange.direct_candidates(graph, works, hosts)


@pytest.mark.parametrize('mode,maximum', [('thread', 48), ('process', 48), ('process', 3)])
def test_full_collection_keeps_terminal_authority(tmp_path, monkeypatch, mode, maximum):
    direct, traffic = observe(monkeypatch)
    cfg = ExecutionConfig(workers=16, partitions=2, worker_mode=mode,
        memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    from contextlib import nullcontext
    outcome = pytest.raises(ValueError, match='more than the take_all limit') if maximum < 48 else nullcontext()
    with outcome, RunContext.start(tmp_path / 'run', execution=cfg, limits=dict(
            memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192, max_batch_bytes=524288)):
        ds = data.from_items([{'id': i} for i in range(48)]).map(passthrough, concurrency=2)
        rows = ds.take_all(max_rows=maximum, max_bytes=1 << 20)
        assert sorted(r['id'] for r in rows) == list(range(48))
    # Thread mode can also co-locate the terminal with the map.
    assert len(direct) == (2 if mode == 'thread' else 3)
    assert not [event for event in traffic if event[0] == 'data' or event[1] in ('queue_accepted', 'consumer')]


def test_direct_collection_driver_byte_limit_aborts_with_live_senders(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    direct, _ = observe(monkeypatch)
    cfg = ExecutionConfig(workers=12, partitions=2, worker_mode='process',
        memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    with pytest.raises(DataflowError, match='effective max_bytes=128'), RunContext.start(
            tmp_path / 'run', execution=cfg, limits=dict(memory_bytes=4 << 30, max_control_bytes=192 << 20,
                max_row_bytes=8192, max_batch_bytes=524288, timeout_s=45)):
        data.range(128).map(passthrough, concurrency=2).take_all(max_rows=128, max_bytes=128)
    assert direct


def test_process_collection_resumes_with_fresh_grants_and_original_rows(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow
    config = ExecutionConfig(workers=12, partitions=2, worker_mode='process',
        memory_bytes=4 << 30, native_resources={'max_row_bytes': 8192})
    limits = dict(memory_bytes=4 << 30, max_control_bytes=192 << 20, max_row_bytes=8192,
                  max_batch_bytes=524288, checkpoint_unconfirmed_rows=4)
    grants = set()
    bind = DeliveryExchange.bind_direct
    def installed(owner, source, target, routes, *, control):
        bind(owner, source, target, routes, control=control)
        grants.add(control[1])
    monkeypatch.setattr(DeliveryExchange, 'bind_direct', installed)

    def read():
        return data.range(48).map(passthrough, concurrency=2).take_all(max_rows=48, max_bytes=1 << 20)

    pump = DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        with owner._action.context.journal._connection() as db:
            if db.execute("SELECT 1 FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                          "AND json_extract(head,'$.source_cursor.next_sequence') BETWEEN 1 AND 23 LIMIT 1").fetchone():
                raise RuntimeError('interrupt a live direct stream')
        return result

    with monkeypatch.context() as patch:
        patch.setattr(DataflowExecution, '_pump_once', interrupt)
        with pytest.raises(RuntimeError, match='interrupt a live direct stream'):
            with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
                ref = run.ref
                read()
    old = grants.copy()
    grants.clear()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', lambda *a, **kw: pytest.fail('recompiled'))
    with RunContext.resume(ref, execution=config):
        rows = read()
    assert old and grants and old.isdisjoint(grants)
    assert sorted(row['id'] for row in rows) == list(range(48))
