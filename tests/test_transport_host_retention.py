"""Host control ordering against real process births and capacity records.

The command seam supplies deterministic ACK/lost-ACK outcomes; actual FD and
mapping behavior is exercised by the Exchange transport tests.
"""
from dataclasses import replace
import os
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import TransportEndpoint, endpoint_document
from demiflow.execution.hosts.endpoints import _EndpointBase
from demiflow.execution.hosts.transport_control import bind_reader, retire_readers
from demiflow.execution.hosts.transport_identity import observed_transport_facts, validate_observed_transport_facts
from demiflow.resources.contracts import ResourceError
from demiflow.resources.process_unit import process_identity
from test_transport_capacity import make_pool, release_evidence


def endpoint(pool, *, allocation='producer', pid=None):
    physical = process_identity(pid or os.getpid())
    observed = TransportEndpoint(allocation, None, allocation + '-boot', 'local',
                                 **observed_transport_facts(physical))
    item = object.__new__(_EndpointBase)
    item._transport_endpoint = observed
    item._transport_readers = {}
    item._allocation_id = allocation
    item._scope_id = 'scope'
    item._provider = SimpleNamespace(pool=pool)
    item._services = SimpleNamespace(bounds=SimpleNamespace(max_pending_events=8))
    item.transport_endpoint = lambda **kwargs: observed
    return item


class Controller:
    def __init__(self):
        self.closed = True
        self.checks = 0

    def check_shared_probe(self, producer, descriptor, *, deadline_ms):
        self.checks += 1
        return True

    def retire_peer(self, identity):
        return self.closed


def test_same_process_borrow_is_retained_without_fd_probe_and_only_dual_close_releases(tmp_path):
    pool, physical = make_pool(tmp_path)
    producer, reader = endpoint(pool), endpoint(pool, allocation='reader')
    calls = []
    def receive(command, **kwargs):
        calls.append(command['kind'])
        assert command['kind'] == 'retire_transport_peer'
        return True
    producer._transport_command = receive
    reader._transport_command = receive
    assert bind_reader(producer, reader._transport_endpoint, reader_endpoint=reader, deadline_ms=1000)
    assert calls == []
    with pytest.raises(ResourceError, match='possible live reader'):
        pool.release('producer', release_evidence(physical))
    reader._transport_command = lambda *args, **kwargs: False
    assert not retire_readers(producer, deadline_ms=1000)
    with pytest.raises(ResourceError, match='possible live reader'):
        pool.release('producer', release_evidence(physical))
    reader._transport_command = receive
    assert retire_readers(producer, deadline_ms=1000)
    pool.release('producer', release_evidence(physical))
    assert pool.record('producer')['state'] == 'RELEASED'
    with pytest.raises(DataflowError, match='retired'):
        bind_reader(producer, reader._transport_endpoint, reader_endpoint=reader, deadline_ms=1000)


def test_lost_probe_receipt_keeps_original_reader_dependency(tmp_path):
    pool, physical = make_pool(tmp_path)
    producer = endpoint(pool)
    child = subprocess.Popen([sys.executable, '-B', '-c', 'import sys; sys.stdin.buffer.read(1)'],
                             stdin=subprocess.PIPE)
    try:
        reader = TransportEndpoint(None, 'controller', 'controller-boot', 'local',
                                   **observed_transport_facts(process_identity(child.pid)))
        def lose(command, **kwargs):
            assert command['kind'] == 'prepare_transport_probe'
            assert pool.record('producer')['transport_readers']
            raise DataflowError('UNKNOWN_EFFECT', 'lost probe receipt')
        producer._transport_command = lose
        with pytest.raises(DataflowError, match='lost probe'):
            bind_reader(producer, reader, reader_peer=Controller(), deadline_ms=1000)
        with pytest.raises(ResourceError, match='possible live reader'):
            pool.release('producer', release_evidence(physical))
        with pytest.raises(DataflowError, match='no confirmed outcome'):
            bind_reader(producer, reader, reader_peer=Controller(), deadline_ms=1000)
    finally:
        child.stdin.close()
        child.wait(timeout=3)


def test_absent_retention_capability_uses_socket_without_probe(tmp_path):
    pool, _ = make_pool(tmp_path)
    producer, reader = endpoint(pool), endpoint(pool, allocation='reader')
    producer._provider = SimpleNamespace()
    producer._transport_command = lambda *args, **kwargs: pytest.fail('No capacity proof permits a probe')
    assert not bind_reader(producer, reader._transport_endpoint, reader_endpoint=reader, deadline_ms=1000)
    assert 'transport_readers' not in pool.record('producer')


def test_observation_binds_exact_process_birth_and_does_not_accept_pid_reuse():
    physical = process_identity(os.getpid())
    facts = observed_transport_facts(physical)
    assert validate_observed_transport_facts(facts, physical=physical) == facts
    with pytest.raises(DataflowError, match='original physical'):
        validate_observed_transport_facts(facts, physical={**physical, 'start': '0'})
    with pytest.raises(DataflowError, match='original birth'):
        observed_transport_facts({**physical, 'start': '0'})


def test_killed_producer_still_requires_real_reader_drain(tmp_path):
    from demiflow.execution.hosts.endpoints import LocalHostEndpoint
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.resources.process_observation import visibility
    unit = ManagedProcessUnit(tmp_path / 'units')
    spawned = unit.spawn('scope', 'producer', 'a' * 64,
        (sys.executable, '-B', '-c', 'import time; time.sleep(30)'))
    process, physical = spawned['process'], spawned['identity']
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={'cpu_millis': 10000, 'memory_bytes': 1 << 20})
    try:
        pool.reserve('producer', 'a' * 64, {'cpu_millis': 1, 'memory_bytes': 1024}, 1000,
                     origin={'owner': process_identity(os.getpid()), **visibility()})
        pool.bind_identity('producer', physical)
        producer = endpoint(pool, pid=process.pid)
        producer._boot_id = 'producer-boot'
        producer._provider = SimpleNamespace(pool=pool, unit=unit, _spawned={'producer': process})
        producer._transport_exit_observation = LocalHostEndpoint._transport_exit_observation.__get__(producer)
        reader = TransportEndpoint(None, 'controller', 'controller-boot', 'local',
                                   **observed_transport_facts(process_identity(os.getpid())))
        control = Controller()
        control.closed = False
        pool.bind_transport_reader('producer', reader, deadline=time.monotonic() + 2)
        producer._transport_readers[reader.identity] = dict(reader=reader, reader_endpoint=None,
            reader_peer=control, physical=physical, shared_allowed=True, closed=False)
        producer._transport_command = lambda *args, **kwargs: False
        assert not retire_readers(producer, deadline_ms=1000)
        producer._transport_command = lambda *args, **kwargs: pytest.fail('Exit observation cannot issue live control')
        assert not retire_readers(producer, deadline_ms=1000, exited_only=True)
        process.kill()
        process.wait(timeout=3)
        producer._transport_command = lambda *args, **kwargs: pytest.fail('Dead shell cannot supply an ACK')
        assert not retire_readers(producer, deadline_ms=1000)
        with pytest.raises(ResourceError, match='possible live reader'):
            pool.release('producer', release_evidence(physical))
        original = producer._transport_endpoint
        producer._transport_endpoint = replace(original, boot_id='other-boot')
        with pytest.raises(DataflowError, match='physical birth'):
            retire_readers(producer, deadline_ms=1000)
        producer._transport_endpoint = original
        control.closed = True
        assert retire_readers(producer, deadline_ms=1000)
        proof = unit.stop('scope', 'producer', terminate_deadline_ms=100, process=process)
        pool.release('producer', proof)
        assert pool.snapshot()['charged']['memory_bytes'] == 0
    finally:
        unit.stop('scope', 'producer', terminate_deadline_ms=1000, process=process)
