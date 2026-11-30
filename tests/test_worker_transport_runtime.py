import gc
import weakref
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.runtime import WorkerRuntime
from demiflow.execution.worker.transport import WorkerTransport, validate_restored_transport_frontier


@pytest.mark.parametrize('fail', [False, True])
def test_socket_binding_receipt_follows_actual_install_and_uses_inner_operation(fail):
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    history = []

    def install(command):
        history.append(('install', command['operation_id']))
        if fail:
            raise DataflowError('FENCED', 'wrong physical boot')

    runtime.receive = install
    assert runtime.handle_socket_command({'type': 'dataflow_command',
        'operation_id': 'unrelated-envelope', 'command': {
            'kind': 'bind_transport', 'operation_id': 'binding-operation'}},
        bounds=None, send=lambda reply: history.append(('reply', reply))) is False
    assert history[0] == ('install', 'binding-operation')
    reply = history[1][1]
    assert reply['response_to'] == 'binding-operation'
    if fail:
        assert reply['error']['code'] == 'FENCED'
        assert 'transport_bound' not in reply
    else:
        assert reply == {'response_to': 'binding-operation', 'transport_bound': True}


def test_other_socket_dataflow_commands_keep_original_one_way_behavior():
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    received, replies = [], []
    runtime.receive = received.append
    command = {'kind': 'resume'}
    runtime.handle_socket_command({'type': 'dataflow_command', 'command': command},
                                  bounds=None, send=replies.append)
    assert received == [command]
    assert replies == []


@pytest.mark.parametrize('kind,value', [('prepare_transport_probe', {'descriptor': 'exact'}),
    ('check_transport_probe', True), ('finish_transport_probe', None), ('retire_transport_peer', False)])
def test_socket_probe_reply_preserves_actual_result(kind, value):
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    runtime.receive = lambda command: value
    replies = []
    runtime.handle_socket_command({'type': 'dataflow_command', 'operation_id': 'wrong',
        'command': {'kind': kind, 'operation_id': 'original'}}, bounds=None, send=replies.append)
    assert replies == [{'response_to': 'original', 'transport_probe': value}]


class _Executor:
    def __init__(self):
        self._instance_services = SimpleNamespace(bounds=SimpleNamespace(max_pending_events=4))
        self.events = []
        self._mailbox = SimpleNamespace(send=self.events.append)

    def _identity(self):
        return {'run_id': 'run', 'attempt': 1, 'fence': 'fence',
                'allocation_id': 'allocation', 'boot_id': 'boot',
                'plan_revision': 0, 'scope_id': 'scope', 'controller_epoch': 1}

    def _wake_transport(self):
        pass


class _Peer:
    def __init__(self):
        self.released = []
        self.fail = False

    def release(self, key):
        if self.fail:
            raise DataflowError('UNKNOWN_EFFECT', 'sender still holds the body')
        self.released.append(key)


class _Runner:
    def __init__(self):
        self.admitted = []

    def notify(self, delivery):
        self.admitted.append(delivery)


def _published():
    executor, peer, runner = _Executor(), _Peer(), _Runner()
    manager = WorkerTransport(executor, peer)
    credits = []
    owner, delivery = ('a' * 64, 1), 'd' * 64
    manager.publish(delivery, owner=owner, partition='partition', key='body',
                    lease='lease', channels=SimpleNamespace(release=credits.append),
                    notify=runner.notify)
    command = {'kind': 'ack', 'delivery_id': delivery,
               'work_id': owner[0], 'assignment_epoch': owner[1]}
    return executor, peer, runner, manager, credits, command


def test_admission_returns_only_credit_and_body_survives_old_runner_collection():
    executor, peer, runner, manager, credits, command = _published()
    manager.acknowledge(dict(command, phase='input_admitted'))
    assert credits == ['lease'] and not peer.released
    assert runner.admitted == [command['delivery_id']]
    old_runner = weakref.ref(runner)
    del runner
    gc.collect()
    assert old_runner() is None
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body']
    event = executor.events[-1]
    assert (event.work_id, event.assignment_epoch) == (command['work_id'], 1)
    assert event.payload['phase'] == 'producer_released'
    manager.acknowledge(dict(command, phase='release_body'))
    assert peer.released == ['body'] and credits == ['lease']
    assert executor.events[-1] == event


def test_wrong_old_work_or_failed_cleanup_never_releases_or_confirms():
    executor, peer, runner, manager, credits, command = _published()
    with pytest.raises(DataflowError, match='original producer work'):
        manager.acknowledge(dict(command, phase='input_admitted', assignment_epoch=2))
    with pytest.raises(DataflowError, match='precedes input admission'):
        manager.acknowledge(dict(command, phase='release_body'))
    assert credits == [] and executor.events == []
    manager.acknowledge(dict(command, phase='input_admitted'))
    peer.fail = True
    with pytest.raises(DataflowError, match='sender still holds'):
        manager.acknowledge(dict(command, phase='release_body'))
    assert executor.events == [] and command['delivery_id'] in manager._published
    peer.fail = False
    manager.acknowledge(dict(command, phase='release_body'))
    assert executor.events[-1].payload['phase'] == 'producer_released'


def test_consumer_release_keeps_original_work_and_monotonic_real_facts():
    executor, peer = _Executor(), _Peer()
    manager = WorkerTransport(executor, peer)
    owner = ('a' * 64, 1)
    release = manager.consumer({'delivery_id': 'd' * 64, 'producer_partition': 'p'},
                               owner=owner, rows=2)
    release.admit(2)
    assert executor.events[-1].payload['admitted'] is True
    assert executor.events[-1].payload['released'] is False
    release.release()
    assert executor.events[-1].payload['released'] is True
    assert (executor.events[-1].work_id, executor.events[-1].assignment_epoch) == owner


def test_decoder_can_release_independent_frames_before_input_admission():
    executor, peer = _Executor(), _Peer()
    manager = WorkerTransport(executor, peer)
    release = manager.consumer({'delivery_id': 'd' * 64, 'producer_partition': 'p'},
                               owner=('a' * 64, 1), rows=1)
    release.release()
    assert executor.events == []
    release.admit(1)
    assert executor.events[-1].payload['released'] is True


def test_legacy_recovery_requires_each_target_tail_before_reopening_business():
    spec = SimpleNamespace(edge_id='edge', channel_id='channel', mode='memory_incremental',
                           producer_partitions=('p',), consumer_partitions=('left', 'right'))
    frontier = {'schema': 'demiflow.worker-frontier.v3', 'emitted_eoi': [], 'durable_deliveries': {}}
    with pytest.raises(DataflowError, match='each target final routing ordinal'):
        validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 3})
    # No output, or a certified original EOI, needs no invented tail.
    validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 0})
    validate_restored_transport_frontier(dict(frontier, emitted_eoi=['edge']),
        outputs=(spec,), partition='p', routing={'channel': 3})
    with pytest.raises(DataflowError, match='pending deliveries'):
        validate_restored_transport_frontier(dict(frontier, durable_deliveries={'old': {}}),
            outputs=(), partition='p', routing={})


def test_v5_target_tails_use_real_ordinals_not_counts_or_another_partition():
    spec = SimpleNamespace(edge_id='edge', channel_id='channel', mode='memory_incremental',
                           producer_partitions=('p',), consumer_partitions=('left', 'right'))
    frontier = {'schema': 'demiflow.worker-frontier.v5',
                'transport_tails': {'edge': {'left': 2, 'right': 3}}}
    validate_restored_transport_frontier(frontier, outputs=(spec,), partition='p', routing={'channel': 4})
    for tails in ({'edge': {'left': 4}}, {'edge': {'other': 1}}, {'edge': {'left': True}}):
        with pytest.raises(DataflowError, match='differs from sealed routing facts'):
            validate_restored_transport_frontier(dict(frontier, transport_tails=tails),
                outputs=(spec,), partition='p', routing={'channel': 4})
    with pytest.raises(DataflowError, match='unversioned'):
        validate_restored_transport_frontier(dict(frontier, schema='demiflow.worker-frontier.v3'),
            outputs=(spec,), partition='p', routing={'channel': 4})

