"""Actual Dataset routes, native values and observed terminal carrier choices."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import numpy as np
import pytest

from demiflow import data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext


def _vectors(columns):
    return [{'id': int(n), 'vector': np.arange(1024, dtype='int64') + int(n)}
            for n in columns['id']]


@pytest.mark.parametrize('mode,threshold,expected', [
    ('thread', 1, 'local_channel'),
    ('process', 1, 'shm'),
    ('process', 1 << 30, 'tcp'),
])
@pytest.mark.parametrize('limit', [8, 3], ids=['all', 'early'])
def test_public_repartition_native_vectors_and_actual_terminal_carrier(
        tmp_path, monkeypatch, mode, threshold, expected, limit):
    from demiflow.execution.exchange import dataflow_transport
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    selected, routed = [], []
    select = dataflow_transport.select_transport
    route = DeliveryExchange.route
    close = WorkerGraphRunner.close
    check_stop = DataflowExecution._check_stop

    def observe_stop(execution):
        try:
            return check_stop(execution)
        except Exception as error:
            error.add_note('Original driver at stop: ' + repr({
                'cut': execution._cut is not None,
                'contributions': len(execution._contributions),
                'publishing': execution._publication_future is not None,
                'idle': len(execution._idle), 'done': len(execution._done),
                'workers': len(execution._endpoints),
                'inflight': [(item.admitted, item.released, item.edge)
                             for item in execution._exchange._inflight.values()]}))
            raise

    def observe_close(runner, **kwargs):
        try:
            return close(runner, **kwargs)
        except Exception as error:
            error.add_note('Original runner at close: ' + repr({
                'completion': runner._pending_completion_ref is not None,
                'thread': runner._thread is not None,
                'alive': runner._thread is not None and runner._thread.is_alive(),
                'inputs_sealed': runner._inputs_sealed,
                'credits': len(runner._credits), 'payloads': len(runner._credit_payloads),
                'queue': [{key: item.get(key) for key in ('kind', 'work_id', 'assignment_epoch', 'edge_id')}
                          for item in runner._queue]}))
            raise

    def observe_selection(**kwargs):
        result = select(**kwargs)
        if kwargs['consumer'] is not None and kwargs['consumer'].controller_id is not None:
            selected.append(result)
        return result

    def observe_route(owner, payload, *args, **kwargs):
        result = route(owner, payload, *args, **kwargs)
        routed.append((payload['edge_id'], payload['block']['row_count']))
        return result

    monkeypatch.setattr(dataflow_transport, 'select_transport', observe_selection)
    monkeypatch.setattr(DeliveryExchange, 'route', observe_route)
    monkeypatch.setattr(WorkerGraphRunner, 'close', observe_close)
    monkeypatch.setattr(DataflowExecution, '_check_stop', observe_stop)
    config = ExecutionConfig(workers=8, partitions=2, worker_mode=mode,
        memory_bytes=256 << 20, batch_rows=2, block_size=2,
        exchange_shared_min_bytes=threshold)
    with RunContext.start(tmp_path / 'run', execution=config,
            limits={'timeout_s': 30, 'cancel_grace_s': 10,
                    'max_row_bytes': 32768, 'max_batch_bytes': 131072}) as run:
        with _local_execution(workers=8, partitions=2, worker_mode=mode,
                memory_bytes=256 << 20, batch_rows=2, block_size=2):
            dataset = data.from_items([{'id': n} for n in range(8)]).map_batches(
                _vectors, batch_size=2).repartition(2)
            rows = (dataset.take_all(max_rows=8, max_bytes=1 << 20)
                    if limit == 8 else dataset.take(limit))
    assert len(rows) == len({row['id'] for row in rows}) == limit
    assert {row['id'] for row in rows} <= set(range(8))
    for row in rows:
        np.testing.assert_array_equal(row['vector'], np.arange(1024) + row['id'])
        assert row['vector'].flags.writeable
    assert routed and sum(count for _, count in routed) >= limit
    assert selected and set(selected) == {expected}
    with run.journal._connection() as db:
        assert db.execute("SELECT COUNT(*) FROM resource_allocations WHERE cleanup != 'CONFIRMED'").fetchone()[0] == 0
