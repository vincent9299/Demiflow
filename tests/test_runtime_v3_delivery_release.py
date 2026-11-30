from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.pipeline.run_context import RunContext


def test_peer_receipt_holds_release_responsibility_and_counts_admission_once():
    commands = []
    producer = SimpleNamespace(worker_identity=('p', 'boot-p'), send_business=commands.append)
    receiver = SimpleNamespace(worker_identity=('c', 'boot-c'), send_business=lambda _: None)
    old_producer = SimpleNamespace(worker_identity=('p', 'retired-boot'))
    exchange = DeliveryExchange()
    spec = SimpleNamespace(edge_id='edge', mode='memory_incremental', producer_partitions=('0',),
                           consumer_partitions=('1',))
    exchange.route({'delivery_id': 'delivery', 'producer_partition': '0', 'target_partition': '1', 'peer': {}},
                   spec, producer, {'1': receiver}, parking=False, bounds=SimpleNamespace(max_pending_events=8))

    with pytest.raises(DataflowError, match='precedes consumer admission'):
        exchange.confirm_release('delivery', producer)
    exchange.acknowledge('delivery', receiver)
    exchange.acknowledge('delivery', receiver)
    assert [command['phase'] for command in commands] == ['input_admitted', 'release_body']
    assert exchange.snapshot_acks() == (1, {'edge': 1})
    assert not exchange.can_cut()
    with pytest.raises(DataflowError, match='original producer'):
        exchange.confirm_release('delivery', old_producer)
    assert not exchange.can_cut()

    exchange.confirm_release('delivery', producer)
    exchange.confirm_release('delivery', producer)
    exchange.acknowledge('delivery', receiver)
    assert exchange.can_cut() and exchange.snapshot_acks() == (1, {'edge': 1})
    assert len(commands) == 2


def test_process_workers_confirm_peer_release_through_the_action_driver(tmp_path, monkeypatch):
    original = DataflowExecution._handle_event
    seen = []

    def observe(execution, event):
        if event.kind == 'ack' and event.payload.get('phase') == 'producer_released':
            exchange = execution._exchange
            delivery = event.payload['delivery_id']
            assert exchange._inflight[delivery].pending_release and not exchange.can_cut()
            count = exchange.snapshot_acks()
            original(execution, event)
            assert delivery not in exchange._inflight and exchange.snapshot_acks() == count
            seen.append(delivery)
        else:
            original(execution, event)

    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    with RunContext.start(tmp_path / 'run', limits={
        'memory_bytes': 256 << 20, 'max_row_bytes': 8192, 'max_batch_bytes': 65536,
    }) as run, data.local_execution(workers=2, partitions=1, worker_mode='process', memory_bytes=256 << 20):
        rows = data.range(32).repartition(2, shuffle=True).map(
            lambda row: {'id': row['id']},
        ).take_all(max_rows=32, max_bytes=256 << 10)
        assert sorted(row['id'] for row in rows) == list(range(32))
        assert all(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))
    assert seen and len(seen) == len(set(seen))
