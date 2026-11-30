"""One joint delivery window reserves actual downstream progress, not per-edge budgets."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork, TransferBlock
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from test_runtime_v3_c import make, sha
from test_d11_transports import endpoint, record
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def plan(limit=2):
    bounds = replace(resolve_runtime_policy({}, {}, provider='local')[1], max_pending_events=limit,
                     timeout_ms=500, max_resident_bytes=2**22, max_open_files=32)
    nodes = tuple(make('GraphNode', occurrence_id=sha(name), kind='transform') for name in ('p', 'c'))
    graph = make('DataflowGraph', action_id='action', dag_id=sha('dag'), nodes=nodes,
        edges=(make('GraphEdge', edge_id=sha('edge'), producer=sha('p'), consumer=sha('c')),), terminals=(sha('c'),))
    stages = tuple(make('StageSpec', stage_id=name, occurrences=(sha(name),), partitions=(name,)) for name in ('p', 'c'))
    spec = make('ExchangeSpec', edge_id=sha('edge'), producer_partitions=('p',), consumer_partitions=('c',), routing='forward',
                mode='memory_incremental', route_epoch=1)
    physical = make('PhysicalDataflow', dag_id=graph.dag_id, stages=stages, exchanges=(spec,), bounds=bounds, plan_revision=1)
    works = {name: PartitionWork('demiflow.partition_work.v1', compute_whole_work_id('action', 1, name, name), name, name, (), ()) for name in ('p', 'c')}
    return graph, physical, works


def owner(name, work, peer):
    return SimpleNamespace(logical_worker_identity=((name, 'boot-' + name), (work.work_id, 1)),
                           _transport_endpoint=peer.endpoint, send_business=lambda command: None)


def message(key, locator, *, terminal=False, ordinal=0):
    block = TransferBlock('demiflow.transfer_block.v1', key, 1, 10, None, locator)
    return dict(delivery_id=key, producer_partition='c' if terminal else 'p', target_partition=None if terminal else 'c',
        edge_id=None if terminal else sha('edge'), route_epoch=0 if terminal else 1, block=transfer_document(block),
        first_route_sequence=ordinal, last_route_sequence=ordinal)


def test_two_slot_window_runs_one_thousand_real_local_body_handoffs_without_history_growth():
    graph, physical, works = plan()
    bounds = physical.bounds
    exchange = DeliveryExchange(bounds=bounds)
    exchange.bind_admission(physical, graph, works)
    p, c = (PeerBuffers(bounds=bounds, endpoint=endpoint(name)) for name in ('p', 'c'))
    control_endpoint = replace(endpoint('controller'), allocation_id=None, controller_id='controller')
    control = PeerBuffers(bounds=bounds, endpoint=control_endpoint, serve=False)
    p.bind_peer(c.endpoint, shared_allowed=True); c.bind_peer(p.endpoint, shared_allowed=True)
    c.bind_peer(control.endpoint, shared_allowed=True); control.bind_peer(c.endpoint, shared_allowed=True)
    producer, consumer = owner('p', works['p'], p), owner('c', works['c'], c)
    seen = []
    for index in range(1000):
        key, terminal_key = sha('input-' + str(index)), sha('output-' + str(index))
        locator = p.put((record({'n': index}),), format='records', row_count=1, encoded_bytes=10,
                        carriers=('local_channel',), deadline_ms=500)
        payload = message(key, locator, ordinal=index)
        exchange.route(payload, physical.exchanges[0], producer, {'c': consumer}, parking=False, bounds=bounds)
        # The upstream has spare local body credit. The common window must
        # nonetheless keep the downstream terminal's only progress slot free.
        with pytest.raises(DataflowError) as full:
            exchange.route(message(sha('later-' + str(index)), locator, ordinal=index + 1),
                physical.exchanges[0], producer, {'c': consumer}, parking=False, bounds=bounds)
        assert full.value.code == 'CAPACITY_PENDING' and full.value.retryable
        body = read_peer(locator, bounds=bounds, receiver=c.endpoint, transport=c, deadline_ms=500,
            on_released=lambda key=key: exchange.acknowledge(key, consumer, work_id=works['c'].work_id,
                assignment_epoch=1, producer_partition='p', consumed_rows=1, admitted=True, released=True))
        terminal_locator = c.put(body.body, format='records', row_count=1, encoded_bytes=10,
                                carriers=('local_channel',), deadline_ms=500)
        outgoing = message(terminal_key, terminal_locator, terminal=True, ordinal=index)
        if index == 0:
            first_terminal = outgoing
        exchange.terminal(terminal_key, consumer, payload=outgoing, work_id=works['c'].work_id,
                          assignment_epoch=1, receiver=control.endpoint.identity)
        result = read_peer(terminal_locator, bounds=bounds, receiver=control.endpoint, transport=control,
            deadline_ms=500, on_released=lambda key=terminal_key: exchange.acknowledge(key, control.endpoint.identity,
                producer_partition='c', consumed_rows=1, admitted=True, released=True))
        seen.append(result.body[0].inline['n'])
        result.close(); assert control.drain_releases() == 1
        c.release(terminal_locator['key'])
        exchange.confirm_release(terminal_key, consumer, work_id=works['c'].work_id, assignment_epoch=1, producer_partition='c')
        body.close(); assert c.drain_releases() == 1
        p.release(locator['key'])
        exchange.confirm_release(key, producer, work_id=works['p'].work_id, assignment_epoch=1, producer_partition='p')
        assert not exchange._inflight
        assert len(exchange._released_peers) <= 2
    assert seen == list(range(1000))
    with pytest.raises(DataflowError, match='already observed'):
        exchange.terminal(first_terminal['delivery_id'], consumer, payload=first_terminal,
            work_id=works['c'].work_id, assignment_epoch=1, receiver=control.endpoint.identity)
    p.close(); c.close(); control.close()


def test_impossible_minimum_fails_before_business_and_failed_binding_is_atomic():
    graph, physical, works = plan(limit=1)
    exchange = DeliveryExchange(bounds=physical.bounds)
    with pytest.raises(DataflowError) as error:
        exchange.bind_admission(physical, graph, works)
    assert error.value.code == 'RESOURCE_INFEASIBLE'
    assert exchange._admission_plan is None and not exchange._inflight


def test_real_process_sdk_join_sustains_one_thousand_rows_inside_unchanged_64_event_window(tmp_path, monkeypatch):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.scheduler import native_limits
    original = native_limits.resolve_runtime_policy
    def bounded(*args, **kwargs):
        policy, bounds = original(*args, **kwargs)
        return replace(policy, fusion=False), replace(bounds, max_pending_events=64)
    monkeypatch.setattr(native_limits, 'resolve_runtime_policy', bounded)
    with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 2048,
            'max_row_bytes': 64 * 1024, 'max_batch_bytes': 256 * 1024,
            'checkpoint_interval_ms': 60000, 'timeout_s': 60}), data.local_execution(workers=4):
        rows = data.from_items([{'k': 0, 'i': index} for index in range(100)]).join(
            data.from_items([{'k': 0, 'j': index} for index in range(10)]), on='k').take_all(
                max_rows=1_000_000, max_bytes=1024 ** 3)
    assert sorted((row['i'], row['j']) for row in rows) == [(i, j) for i in range(100) for j in range(10)]
    assert len(rows) == 1000
