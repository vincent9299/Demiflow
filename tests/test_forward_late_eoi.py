"""An unused forward member's empty tail cannot reopen sealed business input."""
from collections import deque
from types import SimpleNamespace
import threading

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def receiver():
    spec = SimpleNamespace(edge_id='edge', routing='forward', route_epoch=0,
        producer_partitions=('p0', 'p1'), consumer_partitions=('c0', 'c1'))
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.partition = 'c1'
    runner.e = SimpleNamespace(_input_specs=(spec,), _node_specs={'consumer': object()},
        _graph=SimpleNamespace(edges=(SimpleNamespace(edge_id='edge', consumer='consumer'),)))
    runner._exchange = {'edge': spec}
    runner._condition = threading.Condition()
    runner._inputs_sealed = True
    runner._finished_inputs = {('edge', 'p1')}
    runner._drained_inputs = set()
    runner._work_binding = (SimpleNamespace(work_id='a'*64), 1)
    runner._queue = deque()
    runner._activity_generation = 7
    command = dict(scope='edge', kind='edge_eoi', edge_id='edge', producer_partition='p0',
        target_partition='c1', route_epoch=0, last_route_sequence=None,
        work_id='a'*64, assignment_epoch=1, activity_generation=8)
    return runner, command


def test_unreachable_empty_tail_does_not_reopen_finished_forward_input():
    runner, command = receiver()
    runner.receive(command)
    assert not runner._queue
    assert runner._activity_generation == 7
    assert runner._finished_inputs == {('edge', 'p1')}


@pytest.mark.parametrize('change', ['work', 'epoch', 'producer', 'target', 'tail', 'route'])
def test_empty_forward_tail_still_requires_its_original_authority(change):
    runner, command = receiver()
    field, value = {'work': ('work_id', 'b'*64), 'epoch': ('assignment_epoch', 2),
        'producer': ('producer_partition', 'p2'), 'target': ('target_partition', 'c0'),
        'tail': ('last_route_sequence', 0), 'route': ('route_epoch', 1)}[change]
    command[field] = value
    with pytest.raises(DataflowError, match='FENCED'):
        runner.receive(command)


def test_actual_upstream_cannot_skip_the_original_input_tail():
    runner, command = receiver()
    command['producer_partition'] = 'p1'
    runner._finished_inputs.clear()
    with pytest.raises(DataflowError, match='authenticated input drain'):
        runner.receive(command)


def test_forward_empty_tails_keep_original_evidence_without_cross_partition_notifications(tmp_path):
    from dataclasses import replace
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_whole_channel_completion import _channel, _physical
    from test_module_11_delivery_identity import Endpoint
    with store_fixture(tmp_path) as (_, store, _):
        spec = replace(_channel('channel', 'p0', 'c0'),
            producer_partitions=('p0', 'p1'), consumer_partitions=('c0', 'c1'))
        exchange = DeliveryExchange(bounds=store._bounds, physical=_physical(store, (), spec), store=store)
        targets = {partition: Endpoint(partition) for partition in spec.consumer_partitions}
        delivered = []
        for producer in spec.producer_partitions:
            for target in spec.consumer_partitions:
                payload = dict(scope='edge', edge_id=spec.edge_id, producer_partition=producer,
                    target_partition=target, route_epoch=spec.route_epoch, last_route_sequence=None)
                delivered.extend(exchange.relay_edge_eoi(payload, spec, targets, parking=False))
        assert [(target.partition, command['producer_partition']) for target, command in delivered] == [
            ('c0', 'p0'), ('c1', 'p1')]
        assert exchange.edge_eoi == {(spec.edge_id, producer) for producer in spec.producer_partitions}
        assert len(exchange._target_eoi) == 4 and not exchange._pending_eoi
        replay = tuple(exchange.replay_edge_eoi(targets, (spec,)))
        assert sorted((target.partition, command['producer_partition']) for target, command in replay) == [
            ('c0', 'p0'), ('c1', 'p1')]
