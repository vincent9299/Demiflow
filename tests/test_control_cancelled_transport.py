"""Cancelled local close cannot refund an independently live remote mapping."""
import gc
import multiprocessing
import os
import time
from types import SimpleNamespace

import numpy as np
import pytest

from demiflow.execution.contracts.dataflow import describe_buffer_block
from demiflow.execution.contracts.transport import TransportEndpoint
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from demiflow.execution.hosts.transport_control import retire_readers
from demiflow.execution.hosts.transport_identity import observed_transport_facts
from demiflow.resources.capacity import LocalCapacityPool
from demiflow.resources.contracts import ResourceError
from demiflow.resources.process_observation import visibility
from demiflow.resources.process_unit import process_identity
from test_d11_transports import bounds, record
from test_transport_capacity import release_evidence
from test_transport_host_retention import endpoint


def _reader(connection, bounds, producer):
    from demiflow.execution.contracts.dataflow import restore_buffer_block
    observed = TransportEndpoint('reader', None, 'reader-boot', 'local',
                                 **observed_transport_facts(process_identity(os.getpid())))
    peer = PeerBuffers(bounds=bounds, endpoint=observed, shared_min_bytes=1, serve=False)
    peer.bind_peer(producer, shared_allowed=True)
    connection.send(observed)
    try:
        assert connection.poll(5)
        locator = connection.recv()
        released = []
        borrowed = read_peer(locator, bounds=bounds, receiver=observed, transport=peer,
                            deadline_ms=2000, on_released=lambda: released.append(True))
        value = borrowed.body
        rows = restore_buffer_block(value.layout, value.buffers, owner=value.owner, bounds=bounds)
        child = rows[0].inline['array'][1:3]
        borrowed.close()
        del value, rows, borrowed
        gc.collect()
        connection.send((child.tolist(), peer.drain_releases(), released))
        assert connection.poll(5) and connection.recv() == 'retire'
        # Producer has really closed by now. Its exit does not invalidate this
        # independent mapping or prove its last derived child has gone.
        connection.send((child.tolist(), peer.retire_peer(producer.identity)))
        assert connection.poll(5) and connection.recv() == 'release'
        del child
        gc.collect()
        assert peer.drain_releases() == 1 and released == [True]
        connection.send(True)
        assert connection.poll(5) and connection.recv() == 'retire'
        connection.send((None, peer.retire_peer(producer.identity)))
        peer.close(deadline_ms=2000)
    finally:
        connection.close()


def test_cancelled_producer_closes_local_fd_but_original_pair_holds_remote_capacity(tmp_path, bounds):
    pool = LocalCapacityPool(tmp_path, capacity={'cpu_millis': 10000, 'memory_bytes': 1 << 20})
    physical = {**process_identity(os.getpid()), 'unit': 'producer-test-unit'}
    pool.reserve('producer', 'a' * 64, {'cpu_millis': 1, 'memory_bytes': 1024}, 1000,
                 origin={'owner': process_identity(os.getpid()), **visibility()})
    pool.bind_identity('producer', physical)
    host = endpoint(pool)
    host._assignment = SimpleNamespace(attempt=1)
    producer = PeerBuffers(bounds=bounds, endpoint=host._transport_endpoint, shared_min_bytes=1)
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe()
    process = context.Process(target=_reader, args=(child, bounds, producer.endpoint))
    process.start()
    child.close()
    try:
        assert parent.poll(5)
        receiver = parent.recv()
        pool.reserve('reader', 'b' * 64, {'cpu_millis': 1, 'memory_bytes': 1024}, 1000,
                     origin={'owner': process_identity(os.getpid()), **visibility()})
        pool.bind_identity('reader', {**process_identity(process.pid), 'unit': 'reader-test-unit'})
        producer.bind_peer(receiver, shared_allowed=True)
        pool.bind_transport_reader('producer', receiver, deadline=time.monotonic() + 2)
        remote = SimpleNamespace(_transport_endpoint=receiver)
        remote._transport_exit_observation = lambda **kw: None
        def actual_reader(command, **kw):
            assert command['kind'] == 'retire_transport_peer'
            parent.send('retire')
            assert parent.poll(5)
            values, closed = parent.recv()
            if not closed:
                assert values == [1, 2]
            return closed
        remote._transport_command = actual_reader
        host._transport_readers[receiver.identity] = dict(reader=receiver,
            reader_endpoint=remote, reader_peer=None, physical=physical,
            shared_allowed=True, closed=False)
        source = record({'array': np.arange(1000, dtype=np.int32)})
        native = describe_buffer_block((source,), bounds=bounds)
        locator = producer.put(native, format='buffer_views', row_count=1,
            encoded_bytes=source.encoded_bytes, carriers=('shm',), deadline_ms=2000)
        parent.send(locator)
        assert parent.poll(5) and parent.recv() == ([1, 2], 0, [])
        with pytest.raises(DataflowError, match='borrowed views or active transfers') as pending:
            producer.close(deadline_ms=2000)
        assert pending.value.code == 'CAPACITY_PENDING'
        producer.close(deadline_ms=2000, cancelled=True)
        assert producer.retained_bytes == producer._files == 0
        assert all(not thread.is_alive() for thread in (producer._thread, *producer._threads))
        # The original host receipt certifies local resources only.
        host._record_transport_close({'local_transport_closed': True})
        assert not retire_readers(host, deadline_ms=2000)
        assert host._transport_readers[receiver.identity]['closed'] is False
        with pytest.raises(ResourceError, match='possible live reader'):
            pool.release('producer', release_evidence(physical))
        assert pool.snapshot()['charged']['memory_bytes'] == 2048
        parent.send('release')
        assert parent.poll(5) and parent.recv() is True
        assert retire_readers(host, deadline_ms=2000)
        process.join(5)
        assert process.exitcode == 0
        pool.release('producer', release_evidence(physical))
        assert pool.snapshot()['charged']['memory_bytes'] == 1024
    finally:
        parent.close()
        if process.is_alive():
            process.terminate()
            process.join(5)
        producer.close(deadline_ms=2000, cancelled=True)
