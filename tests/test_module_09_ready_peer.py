"""Ready batching quotes the original transport and remaining frame grant."""
from collections import deque
from dataclasses import replace
from types import SimpleNamespace as NS
import threading

from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_d11_transports import pair


def runner_for(receiver, producer, limits, locators, *, shared=False, rows=1):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.bounds = limits
    runner._peer = receiver
    runner._work_binding = (NS(work_id='current-work'), 2)
    runner._checkpoint_window = runner._storage_pause_id = runner._sealed_cut = None
    runner._checkpoint_replay = None
    runner._cut_controls = deque()
    runner._condition = threading.Condition()
    spec = NS(mode='memory_incremental', edge_id='edge', transport_requirement='any',
        credit_rows=32, credit_bytes=limits.max_resident_bytes)
    runner._exchange = {'edge': spec}
    runner.e = NS(_frame_workspace=FrameWorkspace(limits.max_resident_bytes, lambda _: None),
        assignment=NS(exchange_shared_min_bytes=1),
        _transport_inputs={('current-work', 2, 'edge', producer.endpoint.identity): ({}, producer.endpoint, shared)})
    runner._queue = deque(dict(kind='data', edge_id='edge', work_id='current-work', assignment_epoch=2,
        producer_partition='p', route_epoch=0, block={'peer': locator, 'row_count': rows})
        for locator in locators)
    return runner


def test_real_read_cost_and_remaining_physical_window_limit_batch_without_fetching():
    limits = replace(resolve_runtime_policy({}, {}, provider='local')[1], max_pending_events=32)
    producer, receiver = pair(limits, same_process=False)
    try:
        locators = [producer.put(b'a'*100, format='record_frames', row_count=3, encoded_bytes=100,
            carriers=('tcp',), deadline_ms=1000) for _ in range(3)]
        runner = runner_for(receiver, producer, limits, locators, rows=3)
        command = runner._queue[0]
        cost = runner._peer_read_workspace(locators[0], runner._exchange['edge'])
        assert cost > locators[0]['bytes']
        runner.e._frame_workspace.observe_business(limits.max_resident_bytes - cost)
        assert runner._ready_peer_commands() == [command]
        assert len(runner._queue) == 3 and receiver.retained_bytes == 0 and not receiver._outgoing
        runner.e._frame_workspace.observe_business(0)
        runner._exchange['edge'].credit_rows = 5
        assert runner._ready_peer_commands() == [command]
        runner._exchange['edge'].credit_rows = 32
        runner.bounds = replace(limits, max_batch_bytes=150)
        assert runner._ready_peer_commands() == [command]
    finally:
        receiver.close(cancelled=True)
        producer.close(cancelled=True)


def test_original_selected_carrier_and_work_binding_split_consecutive_refs():
    limits = replace(resolve_runtime_policy({}, {}, provider='local')[1], max_pending_events=32)
    producer, receiver = pair(limits, same_process=False, shared=True)
    try:
        locators = [producer.put(b'original body', format='record_frames', row_count=1, encoded_bytes=13,
            carriers=offers, deadline_ms=1000) for offers in (('tcp',), ('shm', 'tcp'))]
        runner = runner_for(receiver, producer, limits, locators, shared=True)
        assert runner._ready_peer_commands() == [runner._queue[0]]
        # The same original producer may supply the same carrier in adjacent
        # descriptions; a changed work binding still cannot enter that batch.
        runner._queue[1]['block']['peer'] = locators[0]
        assert len(runner._ready_peer_commands()) == 2
        runner._queue[1]['assignment_epoch'] = 3
        assert runner._ready_peer_commands() == [runner._queue[0]]
        assert receiver.retained_bytes == 0 and not receiver._outgoing
    finally:
        receiver.close(cancelled=True)
        producer.close(cancelled=True)


def test_actual_worker_ready_batch_uses_original_routes_and_release_acknowledgements(tmp_path):
    from demiflow.execution.contracts.dataflow import thaw_record_value
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
    from test_runtime_v3_b import worker_env, _events, _start, _send
    from test_runtime_v3_ready_peer_reads import _assert_receipts
    with worker_env(tmp_path, rows=[{'x': n} for n in range(4)], queue_depth=4) as env:
        producer, consumer = env.make(), env.make('transform')
        _start(producer.worker)
        _start(consumer.worker)
        limits = env.execution._action.context.limits
        _send(producer.worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
            SourceWindowGrant('1', 4, limits['checkpoint_unconfirmed_bytes']),
            bounds=producer.worker.assignment.bounds)})
        commands = []
        for _ in range(16):
            producer.worker.step(max_records=1, deadline_ms=50)
            producer.worker._runner._flush_delivery_blocks(reason='full')
            commands.extend(dict(thaw_record_value(event.payload), kind='data')
                            for event in _events(producer) if event.kind == 'data')
            if len(commands) == 4:
                break
        assert len(commands) == 4
        for command in commands:
            _send(consumer.worker, command)
        runner = consumer.worker._runner
        assert runner._ready_peer_commands() == commands
        def handing_off():
            return any(getattr(runner, name, None) is not None for name in
                       ('_active_delivery', '_active_kernel', '_active_graph', '_active_input_handoff'))
        for _ in range(64):
            runner._step_ready()
            if not runner._queue and not handing_off():
                break
        assert not runner._queue and not handing_off()
        acks = [thaw_record_value(event.payload) for event in _events(consumer) if event.kind == 'ack']
        _assert_receipts(acks, commands)
        for ack in acks:
            if ack['phase'] == 'consumer':
                _send(producer.worker, dict(ack, kind='ack'))
        assert not producer.worker._runner._credits and producer.worker._peer.retained_bytes == 0
