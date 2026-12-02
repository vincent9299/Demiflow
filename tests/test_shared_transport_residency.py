"""The original sealed shared path has one physical body and live reader pins."""
from dataclasses import replace
import gc
import os

import pytest

from demiflow.execution.contracts.buffer_layout import (
    buffer_transport_residency, buffer_block_resident_charge, layout_bytes,
)
from demiflow.execution.contracts.dataflow import describe_buffer_block, restore_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import (
    _typed_shape, admit_row_copies, metadata_structure_bound, retained_record_bytes, retained_records_bytes,
    retained_record_suffix_sizes,
)
from demiflow.execution.exchange.dataflow_transport import (
    PeerBuffers, read_peer, peer_read_resident_bytes,
)
from test_d11_transports import bounds, endpoint, pair, record


def _publish(a, bounds, size=256 * 1024, *, carriers=('shm', 'tcp')):
    row = record({'body': b'a' * size})
    native = describe_buffer_block((row,), bounds=bounds)
    locator = a.put(native, format='buffer_views', row_count=1,
        encoded_bytes=row.encoded_bytes, carriers=carriers, deadline_ms=1000)
    return locator


def _close(a, b, locator, borrowed=None):
    if borrowed is not None:
        borrowed.close()
    gc.collect()
    b.drain_releases()
    a.release(locator['key'])
    b.close(); a.close()


def test_same_pure_cost_covers_direct_output_copy_peak_and_receiver_shell():
    values = dict(backing_bytes=262144, layout_encoded_bytes=900,
                  layout_resident_bytes=5000, buffer_count=3)
    direct = buffer_transport_residency(**values, shared_backing=True, direct_output=True)
    copied = buffer_transport_residency(**values, shared_backing=True, direct_output=False)
    tcp = buffer_transport_residency(**values, shared_backing=False, direct_output=False)
    assert direct.producer_bytes - direct.receiver_bytes == values['backing_bytes']
    assert copied.preparation_bytes == direct.preparation_bytes + values['backing_bytes']
    assert tcp.receiver_bytes == direct.receiver_bytes + values['backing_bytes']
    assert direct.metadata_bytes >= 2 * values['layout_resident_bytes']
    for key in values:
        with pytest.raises(DataflowError):
            buffer_transport_residency(**{**values, key: True}, shared_backing=True, direct_output=True)


def test_only_sealed_native_shared_read_omits_body_but_keeps_last_slice(bounds):
    a, b = pair(bounds, same_process=False, shared=True)
    b._bounds = replace(bounds, max_resident_bytes=64 * 1024)
    locator = _publish(a, bounds)
    borrowed = None
    try:
        # A mere shm offer and a successful pair probe do not change any's
        # original resource premise, even on the same real machine.
        with pytest.raises(DataflowError, match='original resident budget'):
            read_peer(locator, bounds=b._bounds, receiver=b.endpoint, transport=b,
                deadline_ms=1000, on_released=lambda: None)
        assert b.retained_bytes == 0 and not b._receiving
        cost = buffer_transport_residency(backing_bytes=locator['body_bytes'],
            layout_encoded_bytes=len(layout_bytes(locator['layout'])),
            layout_resident_bytes=metadata_structure_bound(locator['layout']),
            buffer_count=len(locator['layout']['buffers']), shared_backing=True, direct_output=False)
        assert a.retained_bytes == cost.producer_bytes
        assert peer_read_resident_bytes(locator, receiver=b.endpoint, transport=b,
            requirement='same_host_shared') == cost.receiver_bytes
        released = []
        borrowed = read_peer(locator, bounds=b._bounds, receiver=b.endpoint, transport=b,
            deadline_ms=1000, on_released=lambda: released.append(True), requirement='same_host_shared')
        assert borrowed.held_bytes == b.retained_bytes == cost.receiver_bytes < locator['body_bytes']
        assert borrowed.body.resident_bytes >= locator['body_bytes']
        assert buffer_block_resident_charge(borrowed.body) == 0
        rows = restore_buffer_block(borrowed.body.layout, borrowed.body.buffers,
            owner=borrowed.body.owner, bounds=b._bounds)
        with pytest.raises(DataflowError, match='receiver resident bound'):
            restore_buffer_block(borrowed.body.layout, borrowed.body.buffers,
                owner=object(), bounds=b._bounds)
        with pytest.raises(DataflowError, match='metadata byte budget'):
            restore_buffer_block(borrowed.body.layout, borrowed.body.buffers,
                owner=borrowed.body.owner, bounds=replace(b._bounds, max_control_bytes=64))
        assert retained_record_bytes(rows[0], bounds) < 64 * 1024
        # Borrow charge is not a claim that a copied/thawed row has no body.
        assert _typed_shape(rows[0].inline, bounds.max_row_bytes, need='native')[1] >= locator['body_bytes']
        with pytest.raises(DataflowError):
            admit_row_copies(rows[0].inline, bounds, resident_bytes=64 * 1024)
        assert retained_records_bytes(rows * 2, bounds) < 64 * 1024
        assert b.pending_record_bytes(rows * 2) < 64 * 1024
        # Reusing a trusted owner's label with unrelated bytes is not proof.
        from demiflow.execution.contracts.buffer_layout import BufferBlock
        unrelated = BufferBlock(borrowed.body.layout,
            (memoryview(b'z' * locator['body_bytes']),), borrowed.body.owner, locator['body_bytes'])
        assert buffer_block_resident_charge(unrelated) == locator['body_bytes']
        del unrelated
        assert sum(retained_record_suffix_sizes(rows * 2, bounds)) < 64 * 1024
        child = borrowed.body.buffers[0][10:20]
        del rows
        borrowed.close(); gc.collect()
        assert b.drain_releases() == 0 and not released
        assert b.retained_bytes == cost.receiver_bytes
        assert a.retained_bytes == cost.producer_bytes
        assert not b.retire_peer(a.endpoint.identity)
        assert not a.retire_peer(b.endpoint.identity)
        assert bytes(child) == b'a' * 10
        del child
        gc.collect()
        assert b.drain_releases() == 1 and released == [True]
        assert b.retained_bytes == 0 and a.retained_bytes == cost.producer_bytes
    finally:
        _close(a, b, locator, borrowed)


@pytest.mark.parametrize('change', ['no_probe', 'other_host', 'tcp_only'])
def test_restricted_read_never_borrows_unproved_or_tcp_body(bounds, change):
    a, b = pair(bounds, same_process=False, shared=change != 'no_probe')
    locator = _publish(a, bounds, carriers=('tcp',) if change == 'tcp_only' else ('shm', 'tcp'))
    try:
        if change == 'other_host':
            # Matching names in an untrusted locator cannot grant a new pair.
            locator = {**locator, 'producer': {**locator['producer'], 'host_id': 'other-host'}}
        with pytest.raises(DataflowError):
            read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                deadline_ms=1000, on_released=lambda: None, requirement='same_host_shared')
        assert b.retained_bytes == 0 and not b._borrows and not b._receiving
    finally:
        _close(a, b, locator)


def test_receiver_layout_refuses_before_mapping_and_leaves_original_producer(bounds, monkeypatch):
    a, b = pair(bounds, same_process=False, shared=True)
    locator = _publish(a, bounds)
    try:
        needed = peer_read_resident_bytes(locator, receiver=b.endpoint, transport=b,
                                           requirement='same_host_shared')
        b._bounds = replace(bounds, max_resident_bytes=needed - 1)
        monkeypatch.setattr(b, '_fetch', lambda *args, **kw: pytest.fail('mapped before admission'))
        with pytest.raises(DataflowError, match='original resident budget'):
            read_peer(locator, bounds=b._bounds, receiver=b.endpoint, transport=b,
                deadline_ms=1000, on_released=lambda: None, requirement='same_host_shared')
        assert b.retained_bytes == 0 and not b._receiving
        assert a.retained_bytes > locator['body_bytes']
    finally:
        _close(a, b, locator)


def test_corrupt_shared_descriptor_refunds_only_actual_failed_receive(bounds):
    a, b = pair(bounds, same_process=False, shared=True)
    locator = _publish(a, bounds)
    files_before = b._files
    try:
        corrupt = {**locator, 'sha256': 'f' * 64}
        with pytest.raises(DataflowError, match='checksum'):
            read_peer(corrupt, bounds=bounds, receiver=b.endpoint, transport=b,
                deadline_ms=1000, on_released=lambda: pytest.fail('failed read ACK'),
                requirement='same_host_shared')
        assert b.retained_bytes == 0 and not b._borrows and not b._receiving
        assert b._files == files_before
        assert a.retained_bytes > locator['body_bytes']
    finally:
        _close(a, b, locator)


def test_failed_native_install_keeps_original_borrow_until_actual_partial_views_exit(bounds, monkeypatch):
    from demiflow.execution.exchange import dataflow_transport as module
    a, b = pair(bounds, same_process=False, shared=True)
    locator = _publish(a, bounds)
    partial = []
    def fail_after_export(layout, views, owner, physical):
        partial.append(views[0][1:4])
        raise RuntimeError('failed after actual native export')
    try:
        with monkeypatch.context() as patch:
            patch.setattr(module, 'BufferBlock', fail_after_export)
            with pytest.raises(RuntimeError, match='actual native export'):
                read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                    deadline_ms=1000, on_released=lambda: pytest.fail('failed read ACK'),
                    requirement='same_host_shared')
        gc.collect()
        assert b._borrows and not b._receiving and b.retained_bytes > 0
        assert b.drain_releases() == 0 and bytes(partial[0]) == b'aaa'
        assert not b.retire_peer(a.endpoint.identity)
        partial.clear(); gc.collect()
        assert b.drain_releases() == 1 and b.retained_bytes == 0
    finally:
        partial.clear()
        _close(a, b, locator)


def _restricted_process_reader(connection, original_bounds, producer):
    reader_bounds = replace(original_bounds, max_resident_bytes=64 * 1024)
    reader = PeerBuffers(bounds=reader_bounds,
        endpoint=endpoint('restricted-child', process='child-' + str(os.getpid())),
        shared_min_bytes=1, serve=False)
    reader.bind_peer(producer, shared_allowed=False)
    connection.send(reader.endpoint)
    try:
        descriptor = connection.recv()
        connection.send(reader.check_shared_probe(producer, descriptor, deadline_ms=2000))
        reader.bind_peer(producer, shared_allowed=True)
        locator = connection.recv(); released = []
        borrowed = read_peer(locator, bounds=reader_bounds, receiver=reader.endpoint, transport=reader,
            deadline_ms=2000, on_released=lambda: released.append(True), requirement='same_host_shared')
        rows = restore_buffer_block(borrowed.body.layout, borrowed.body.buffers,
            owner=borrowed.body.owner, bounds=reader_bounds)
        child = rows[0].inline['array'][1:3]
        physical = borrowed.body.resident_bytes
        del rows; borrowed.close(); gc.collect()
        connection.send((child.tolist(), reader.drain_releases(), reader.retained_bytes,
                         physical, child.flags.writeable))
        assert connection.recv() == 'release'
        del child; gc.collect()
        connection.send((reader.drain_releases(), released, reader.retained_bytes))
        assert reader.retire_peer(producer.identity)
        reader.close(deadline_ms=2000)
    finally:
        connection.close()


def test_restricted_actual_process_fd_keeps_body_owner_with_small_receiver(bounds):
    import multiprocessing
    import numpy as np
    a = PeerBuffers(bounds=bounds, endpoint=endpoint('restricted-parent', process='parent-' + str(os.getpid())),
                    shared_min_bytes=1)
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe()
    process = context.Process(target=_restricted_process_reader, args=(child, bounds, a.endpoint))
    process.start(); child.close()
    locator = None
    try:
        assert parent.poll(5); receiver = parent.recv()
        a.bind_peer(receiver, shared_allowed=False)
        descriptor = a.prepare_shared_probe(receiver, operation_id='e' * 64, deadline_ms=2000)
        parent.send(descriptor); assert parent.poll(5) and parent.recv() is True
        a.finish_shared_probe('e' * 64, deadline_ms=2000)
        a.bind_peer(receiver, shared_allowed=True)
        source = record({'array': np.arange(65536, dtype=np.int32)})
        native = describe_buffer_block((source,), bounds=bounds)
        locator = a.put(native, format='buffer_views', row_count=1, encoded_bytes=source.encoded_bytes,
                        carriers=('shm', 'tcp'), deadline_ms=2000)
        parent.send(locator); assert parent.poll(5)
        values, drains, charged, physical, writable = parent.recv()
        assert values == [1, 2] and drains == 0 and not writable
        assert 0 < charged < 64 * 1024 < physical
        held = a.retained_bytes
        assert held >= physical and not a.retire_peer(receiver.identity)
        parent.send('release')
        assert parent.poll(5) and parent.recv() == (1, [True], 0)
        process.join(5); assert process.exitcode == 0
        assert a.retained_bytes == held
        a.release(locator['key']); assert a.retire_peer(receiver.identity)
        a.close(deadline_ms=2000)
    finally:
        parent.close()
        if process.is_alive():
            process.terminate(); process.join(5)
        if locator is not None:
            a.release(locator['key'])
        a.close(deadline_ms=2000)


@pytest.mark.parametrize('direct', [False, True])
def test_direct_output_fits_one_body_but_private_copy_requires_both(bounds, monkeypatch, direct):
    from demiflow.execution.contracts.dataflow import BufferRowRef
    from demiflow.execution.exchange import dataflow_transport as module
    a, b = pair(bounds, same_process=False, shared=True)
    size = 256 * 1024
    writable = block = source = native = None
    locator = None
    try:
        if direct:
            writable = a.allocate_output(size, alignment=1, shared=True, deadline_ms=1000)
            writable.buffer[:] = b'a' * size
            layout = dict(schema='demiflow.buffer_layout.v1', records=[{'value_index': 1}],
                values=[dict(kind='bytes', buffer_index=0, offset=0, length=size),
                        dict(kind='mapping', fields=[['body', 0]])],
                buffers=[dict(length=size, alignment=1)])
            block = writable.seal(layout)
            source = record(BufferRowRef(block, 0))
        else:
            source = record({'body': b'a' * size})
        native = describe_buffer_block((source,), bounds=bounds)
        cost = buffer_transport_residency(backing_bytes=size,
            layout_encoded_bytes=len(layout_bytes(native.layout)),
            layout_resident_bytes=metadata_structure_bound(native.layout),
            buffer_count=len(native.layout['buffers']), shared_backing=True, direct_output=direct,
            source_backing_bytes=native.resident_bytes)
        a._bounds = replace(bounds, max_resident_bytes=cost.producer_bytes)
        with monkeypatch.context() as patch:
            patch.setattr(module, '_memfd', lambda *args: pytest.fail('unadmitted second body allocation'))
            if direct:
                locator = a.put(native, format='buffer_views', row_count=1,
                    encoded_bytes=source.encoded_bytes, carriers=('shm',), deadline_ms=1000)
                assert a.retained_bytes == cost.producer_bytes == cost.preparation_bytes
                assert os.fstat(a._buffers[locator['key']].fd).st_ino == os.fstat(writable._state.fd).st_ino
            else:
                with pytest.raises(DataflowError, match='resident grant'):
                    a.put(native, format='buffer_views', row_count=1,
                        encoded_bytes=source.encoded_bytes, carriers=('shm',), deadline_ms=1000)
                assert cost.preparation_bytes == cost.producer_bytes + native.resident_bytes
                assert not a._buffers and a.retained_bytes == 0
    finally:
        writable = block = source = native = None
        if locator is not None:
            a.release(locator['key'])
        gc.collect(); a.drain_releases()
        b.close(); a.close()


@pytest.mark.parametrize('carrier', ['local_channel', 'shm', 'tcp'])
def test_actual_carrier_invokes_original_work_admission_before_install(bounds, monkeypatch, carrier):
    a, b = pair(bounds, same_process=carrier == 'local_channel', shared=True)
    locator = _publish(a, bounds, carriers=(carrier,))
    requirement = 'any' if carrier == 'tcp' else 'same_host_shared'
    seen = []
    try:
        def reject(function, charge, actual_bounds, **kwargs):
            assert actual_bounds is bounds and function.__name__ == 'admit_workspace'
            assert not b._borrows and not b._receiving
            seen.append(charge)
            raise RuntimeError('original work has other live owners')
        with monkeypatch.context() as patch:
            patch.setattr(b, '_fetch', lambda *args, **kw: pytest.fail('fetch preceded work admission'))
            with pytest.raises(RuntimeError, match='other live owners'):
                read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
                    deadline_ms=1000, on_released=lambda: pytest.fail('failed read ACK'),
                    requirement=requirement, frame_call=reject)
        assert len(seen) == 1
        assert (seen[0] >= locator['body_bytes']) == (carrier == 'tcp')
        assert not b._borrows and not b._receiving and b.retained_bytes == 0
        assert not a._buffers[locator['key']].sending
    finally:
        _close(a, b, locator)


def test_actual_any_read_cannot_reuse_smaller_restricted_quote(bounds):
    a, b = pair(bounds, same_process=False, shared=True)
    locator = _publish(a, bounds)
    borrowed = None
    seen = []
    try:
        quote = peer_read_resident_bytes(locator, receiver=b.endpoint, transport=b,
                                         requirement='same_host_shared')
        # Actual any selection may map shared memory but does not inherit the
        # sealed restricted ownership premise from this earlier pure quote.
        def admit(function, charge, actual_bounds, **kwargs):
            seen.append(charge)
            return function(charge, actual_bounds, **kwargs)
        borrowed = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b,
            deadline_ms=1000, on_released=lambda: None, frame_call=admit)
        assert seen[0] >= locator['body_bytes'] > quote
        assert borrowed.held_bytes >= locator['body_bytes']
    finally:
        _close(a, b, locator, borrowed)
