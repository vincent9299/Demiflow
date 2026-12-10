"""Worker admission consumes actual shared ownership without another grant."""
from collections import deque
from dataclasses import replace
from functools import partial
import gc
import threading
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.buffer_layout import buffer_transport_residency, layout_bytes
from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_structure_bound
from demiflow.execution.exchange.dataflow_transport import read_peer
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_d11_transports import bounds, pair, record


def runner(peer, limits, *, other=0):
    value = object.__new__(WorkerGraphRunner)
    value._peer, value.bounds = peer, limits
    value._condition, value._wake_generation = threading.Condition(threading.RLock()), 0
    value._queue, value._cut_controls = deque(), deque()
    value._source_readers = {}
    value._checkpoint_window, value._checkpoint_metadata_bytes = None, 0
    value._frame_metadata_bytes = None
    value.services = NS(check_stop=lambda: None, assignment=None)
    value.e = NS(_kernels={}, _readers={}, _channels=NS(resident_bytes=other),
        _frame_workspace=FrameWorkspace(limits.max_resident_bytes, lambda _: None),
        assignment=NS(exchange_shared_min_bytes=1), _terminal_transport=None)
    peer.bind_native_accounting(partial(value.e._frame_workspace.account_native,
                                       bounds=limits), bounds=limits)
    value._advance_local_delivery = lambda: False
    return value


def output_route(value, receiver, requirement):
    value._work_binding = NS(work_id='work'), 1
    value.e._transport_routes = {('work', 1, 'edge', 'consumer', 0): (None, receiver.endpoint, True)}
    return dict(edge=NS(edge_id='edge'), spec=NS(transport_requirement=requirement, route_epoch=0),
                target='consumer', validated_raw=None)


def cost(block, size, direct):
    return buffer_transport_residency(backing_bytes=size,
        layout_encoded_bytes=len(layout_bytes(block.layout)),
        layout_resident_bytes=metadata_structure_bound(block.layout), buffer_count=len(block.buffers),
        shared_backing=True, direct_output=direct, source_backing_bytes=block.resident_bytes)


@pytest.mark.parametrize('direct', [False, True])
def test_worker_original_output_window_distinguishes_sealed_fd_from_private_copy(bounds, direct):
    a, b = pair(bounds, same_process=False, shared=True)
    size = 256 * 1024
    allocation = original = source = native = prepared = None
    locator = None
    try:
        if direct:
            allocation = a.allocate_output(size, alignment=1, shared=True, deadline_ms=1000)
            allocation.buffer[:] = b'a' * size
            layout = dict(schema='demiflow.buffer_layout.v1', records=[dict(value_index=1)],
                values=[dict(kind='bytes', buffer_index=0, offset=0, length=size),
                        dict(kind='mapping', fields=[['body', 0]])],
                buffers=[dict(length=size, alignment=1)])
            original = allocation.seal(layout)
            source = record(BufferRowRef(original, 0))
        else:
            source = record({'body': b'a' * size})
        native = describe_buffer_block((source,), bounds=bounds)
        demand = cost(native, size, direct)
        # The complete physical owner also retains the original snapshot/index
        # and the new publication descriptor beside the sealed buffer. Keep
        # these two bounded metadata envelopes; the private-copy rejection
        # below still uses its original smaller window.
        # Native queries admit shells for the allocation and published entry,
        # plus the new entry's frozen-layout construction before pins escape.
        query_room = 1024 + 2048 * 2 + 8 * metadata_structure_bound(native.layout)
        metadata_room = 2 * demand.metadata_bytes + query_room if direct else 0
        limits = replace(bounds, max_resident_bytes=demand.producer_bytes + metadata_room)
        a._bounds = limits
        work = runner(a, limits)
        route = output_route(work, b, 'same_host_shared')
        if not direct:
            with pytest.raises(DataflowError, match='original resident budget'):
                work._prepare_transfer_records((source,), **route)
            assert not a._buffers and not a._allocations
            assert demand.preparation_bytes > limits.max_resident_bytes
        else:
            prepared, format, carriers = work._prepare_transfer_records((source,), **route)
            assert format == 'buffer_views' and carriers == ('shm',)
            locator = a.put(prepared, format=format, row_count=1, encoded_bytes=source.encoded_bytes,
                            carriers=carriers, deadline_ms=1000)
            assert a.retained_bytes <= limits.max_resident_bytes
            assert work.e._frame_workspace.query() >= 0
            assert a._buffers[locator['key']].adopted_output is allocation._state
    finally:
        allocation = original = source = native = prepared = None
        if locator is not None:
            a.release(locator['key'])
        gc.collect(); a.drain_releases()
        b.close(); a.close()


def test_worker_optional_copy_falls_back_only_to_independently_admitted_tcp(bounds):
    a, b = pair(bounds, same_process=False, shared=True)
    try:
        source = record({'body': b'a' * (256 * 1024)})
        native = describe_buffer_block((source,), bounds=bounds)
        demand = cost(native, native.resident_bytes, False)
        # The original empty native-owner index costs 512 bytes even before
        # its first publication. No backing or extra transport window exists.
        limits = replace(bounds, max_resident_bytes=demand.producer_bytes + 512)
        a._bounds = limits
        work = runner(a, limits)
        prepared, format, carriers = work._prepare_transfer_records((source,), **output_route(work, b, 'any'))
        assert format == 'buffer_views' and carriers == ('tcp',)
        # One more original owner cannot be ignored by a constant tcp_fits.
        work.e._channels.resident_bytes = 1
        with pytest.raises(DataflowError, match='original resident budget|Physical codec'):
            work._prepare_transfer_records((source,), **output_route(work, b, 'any'))
        assert not a._buffers
    finally:
        b.close(); a.close()


def test_worker_restricted_local_native_never_downgrades_to_records(bounds):
    a, b = pair(bounds, same_process=True, shared=True)
    try:
        source = record({'body': b'a' * 4096})
        work = runner(a, bounds)
        _, format, carriers = work._prepare_transfer_records((source,), **output_route(work, b, 'same_host_shared'))
        assert format == 'buffer_views' and carriers == ('local_channel',)
    finally:
        b.close(); a.close()


def test_worker_restores_real_restricted_body_under_its_smaller_original_window(bounds):
    a, b = pair(bounds, same_process=False, shared=True)
    import numpy as np
    source = record({'array': np.arange(256 * 1024, dtype=np.uint8)})
    native = describe_buffer_block((source,), bounds=bounds)
    locator = a.put(native, format='buffer_views', row_count=1, encoded_bytes=source.encoded_bytes,
                    carriers=('shm',), deadline_ms=1000)
    limits = b._bounds = replace(bounds, max_resident_bytes=64 * 1024)
    work = runner(b, limits, other=2048)
    borrowed = child = rows = None
    released = []
    try:
        borrowed = read_peer(locator, bounds=limits, receiver=b.endpoint, transport=b,
            deadline_ms=1000, on_released=lambda: released.append(True),
            requirement='same_host_shared', frame_call=work._frame_call)
        try:
            rows = tuple(work._transfer_records(borrowed.body, borrowed.format, body_is_retained=True))
        except BaseException as error:
            # The diagnostic traceback must not itself keep a rejected native
            # generator/body alive while the fixture closes its real peers.
            error.__traceback__ = None
            raise
        assert len(rows) == 1 and rows[0].record_id == source.record_id
        child = rows[0].inline['array'][1:3]
        rows = None
        borrowed.close(); gc.collect()
        assert b.drain_releases() == 0 and not released
        assert child.tolist() == [1, 2] and b.retained_bytes < limits.max_resident_bytes
        child = None
        gc.collect(); assert b.drain_releases() == 1 and released == [True]
    finally:
        rows = child = None
        if borrowed is not None:
            borrowed.close()
        gc.collect(); b.drain_releases(); a.release(locator['key'])
        b.close(); a.close()
