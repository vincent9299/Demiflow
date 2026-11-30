"""Shared bytes remain charged through real reader births and exact pair closure."""
from dataclasses import replace
import os
import subprocess
import sys
import time

import pytest

from demiflow.execution.contracts.transport import TransportEndpoint
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceError
from demiflow.resources.process_observation import (
    transport_process_key, transport_process_identity, transport_process_alive,
    transport_sharing_domain, visibility,
)
from demiflow.resources.process_unit import process_identity


def make_pool(tmp_path):
    pool = LocalCapacityPool(tmp_path, capacity={'cpu_millis': 10000, 'memory_bytes': 1 << 20})
    physical = {**process_identity(os.getpid()), 'unit': 'test-unit'}
    for allocation in ('producer', 'reader'):
        pool.reserve(allocation, 'a' * 64, {'cpu_millis': 1, 'memory_bytes': 1024}, 1000,
                     origin={'owner': process_identity(os.getpid()), **visibility()})
        pool.bind_identity(allocation, physical)
    return pool, physical


def reader(*, controller=False, pid=None):
    return TransportEndpoint(None if controller else 'reader', 'action-reader' if controller else None,
        'reader-boot', 'local', transport_process_key(process_identity(pid or os.getpid())),
        transport_sharing_domain(), ('local_channel', 'shm', 'tcp'), ('record_frames',))


def release_evidence(physical):
    return {'confirmed': True, 'evidence_ref': 'original-physical-exit', 'identity': physical}


def close_evidence(physical, endpoint):
    return {'confirmed': True, 'evidence_ref': 'authenticated-two-ended-drain',
        'identity': {'producer': physical, 'reader': list(endpoint.identity), 'pair_closed': True}}


@pytest.mark.parametrize('controller', [False, True])
def test_physical_exit_cannot_refund_while_a_reader_can_hold_bytes(tmp_path, controller):
    pool, physical = make_pool(tmp_path)
    endpoint = reader(controller=controller)
    pool.bind_transport_reader('producer', endpoint, deadline=time.monotonic() + 2)
    pool.bind_transport_reader('producer', endpoint, deadline=time.monotonic() + 2)
    with pytest.raises(ResourceError, match='possible live reader') as failed:
        pool.release('producer', release_evidence(physical))
    assert failed.value.code == 'CLEANUP_UNCONFIRMED'
    assert pool.reservation_view('producer')['state'] == 'BOUND'
    assert pool.snapshot()['charged']['memory_bytes'] == 2048

    wrong = close_evidence(physical, replace(endpoint, boot_id='wrong-boot'))
    with pytest.raises(ResourceError, match='another pair'):
        pool.release_transport_reader('producer', endpoint, cleanup_evidence=wrong,
                                      deadline=time.monotonic() + 2)
    proof = close_evidence(physical, endpoint)
    pool.release_transport_reader('producer', endpoint, cleanup_evidence=proof, deadline=time.monotonic() + 2)
    pool.release_transport_reader('producer', endpoint, cleanup_evidence=proof, deadline=time.monotonic() + 2)
    with pytest.raises(ResourceError, match='cannot reopen'):
        pool.bind_transport_reader('producer', endpoint, deadline=time.monotonic() + 2)
    pool.release('producer', release_evidence(physical))
    assert pool.snapshot()['charged']['memory_bytes'] == 1024
    assert 'transport_readers' not in pool.record('producer')
    assert 'transport_closed' not in pool.record('producer')


def test_reader_birth_exit_survives_controller_reconstruction(tmp_path):
    pool, physical = make_pool(tmp_path)
    child = subprocess.Popen([sys.executable, '-B', '-c', 'import sys; sys.stdin.buffer.read(1)'],
                             stdin=subprocess.PIPE)
    try:
        endpoint = reader(controller=True, pid=child.pid)
        pool.bind_transport_reader('producer', endpoint, deadline=time.monotonic() + 2)
        restored = LocalCapacityPool(tmp_path, capacity=pool.capacity)
        with pytest.raises(ResourceError, match='possible live reader'):
            restored.release('producer', release_evidence(physical))
        child.stdin.close()
        child.wait(timeout=3)
        assert not transport_process_alive(endpoint.process_key)
        restored.release('producer', release_evidence(physical))
        assert restored.record('producer')['state'] == 'RELEASED'
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=3)


def test_reader_record_limit_rejects_before_atomic_write(tmp_path):
    pool, physical = make_pool(tmp_path)
    endpoint = reader(controller=True)
    path = pool._records / 'producer.json'
    for index in range(100):
        before = path.read_bytes()
        try:
            pool.bind_transport_reader('producer', replace(endpoint, controller_id='reader-' + str(index)),
                                       deadline=time.monotonic() + 2)
        except ResourceError as error:
            assert error.code == 'CAPACITY_PENDING'
            assert path.read_bytes() == before
            assert len(before) <= 8192
            assert pool.record('producer')['state'] == 'BOUND'
            break
    else:
        pytest.fail('unbounded reader metadata was admitted')


def test_process_birth_and_deadline_are_not_guessed(tmp_path):
    pool, physical = make_pool(tmp_path)
    endpoint = reader()
    identity, domain = transport_process_identity(endpoint.process_key)
    assert identity == process_identity(os.getpid()) and domain == visibility()
    wrong = replace(endpoint, process_key=transport_process_key({**identity, 'start': '0'}))
    with pytest.raises(ResourceError, match='unconfirmed'):
        pool.bind_transport_reader('producer', wrong, deadline=time.monotonic() + 2)
    with pytest.raises(ResourceError, match='deadline'):
        pool.bind_transport_reader('producer', endpoint, deadline=time.monotonic() - .1)
    assert 'transport_readers' not in pool.record('producer')
