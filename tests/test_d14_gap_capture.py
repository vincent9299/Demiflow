"""Real shared borrow lifetime and sparse original-block checkpoint material."""
from dataclasses import asdict, replace
import gc

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import TransferBlock, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, encode_frame, iter_record_frames
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.exchange.dataflow_transport import read_peer
from demiflow.execution.exchange.gap_capture import GapCapture
from test_d11_transports import bounds, pair, record
from test_runtime_v3_x import FakeStore as _BaseStore

def frame_call(function, *args, retained=0, **kwargs):
    return function(*args, retained=retained, **kwargs)


class FakeStore(_BaseStore):
    def read(self, ref, *, max_bytes, chunk_bytes=None):
        for raw in super().read(ref, max_bytes=max_bytes):
            size = chunk_bytes or len(raw) or 1
            for offset in range(0, len(raw), size):
                yield raw[offset:offset + size]


WORK, CUT, CAPTURE, BOUNDARY = (letter * 64 for letter in 'abcd')
EDGE = 'e' * 64


def stream():
    return dict(kind='edge', edge_id=EDGE, producer_partition='p', target_partition='c', route_epoch=1)


def empty():
    return dict(kind='edge', through_route=0, blocks=[])


def payload(block, *, bounds):
    return dict(delivery_id='f' * 64, producer_partition='p', target_partition='c', edge_id=EDGE,
                route_epoch=1, block=transfer_document(block, bounds=bounds), first_route_sequence=0, last_route_sequence=2)


def descriptor(value, rows=None):
    return dict(delivery_id=value['delivery_id'], block_id=value['block']['block_id'],
                first_route_sequence=0, last_route_sequence=2, row_count=2,
                rows=[[0, 2]] if rows is None else rows)


def frontier(value):
    output = dict(output_id='0' * 64, occurrence_id='producer', partition_id='p', output_port='main',
                  start_output=0, end_output=2, rows=2, input_slices=[],
                  blocks=[dict(stream=stream(), block=descriptor(value))])
    output['output_id'] = contract.checkpoint_output_id(output, work_id='9' * 64, bounds=bounds.__wrapped__())
    return dict(work_id='9' * 64, outputs=[output])


def capture(bounds, processed=None):
    return GapCapture(cut_id=CUT, capture_id=CAPTURE, work_id=WORK, assignment_epoch=1,
        stream=stream(), downstream_boundary=BOUNDARY, processed=processed or empty(), pending=empty(), bounds=bounds)


def test_gap_retains_same_body_after_business_close_and_saves_only_missing_sparse_row(bounds):
    a, b = pair(bounds, shared=True)
    records = (record({'value': 'first-at-route-0'}), record({'value': 'second-at-route-2'}))
    locator = a.put(records, format='records', row_count=2,
        encoded_bytes=sum(row.encoded_bytes for row in records), carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2,
        sum(row.encoded_bytes for row in records), None, locator), bounds=bounds)
    released = []
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500,
                     on_released=lambda: released.append(True))
    processed = dict(kind='edge', through_route=0, blocks=[descriptor(value, [[0, 1]])])
    gap = capture(bounds, processed)
    gap.adopt(value, body.retain())
    body.close(); gc.collect()
    gap.release_saved_bodies()  # Unsaved rows still own the actual borrow.
    assert b.drain_releases() == 0 and not released
    with pytest.raises(DataflowError, match='frontier'):
        gap.snapshot()
    store = FakeStore()
    assert gap.persist(store=store, owner='original-P', frame_call=frame_call) == 1  # frontier may arrive later
    gap.set_frontier(frontier(value))
    saved = gap.snapshot()
    assert saved['coverage']['blocks'][0]['rows'] == ((1, 2),)
    material = saved['recovery']['materials'][0]
    assert material['block_row_start'] == 1  # NOT the nonexistent route ordinal 1
    ref = next(iter(store.refs.values()))
    rows = tuple(iter_record_frames(store.read(ref, max_bytes=ref.size_bytes), bounds,
                                   max_bytes=ref.size_bytes, max_rows=1))
    assert rows[0].inline['value'] == 'second-at-route-2'
    assert gap.persist(store=store, owner='original-P', frame_call=frame_call) == 0
    gap.release_saved_bodies(); gc.collect()
    assert b.drain_releases() == 1 and released == [True]
    assert gap.snapshot() == saved  # Material/identity survives physical release.
    gap.release_saved_bodies()  # Idempotent; no synthetic ACK or new material.
    gap.close(); gc.collect()
    assert b.drain_releases() == 0 and released == [True]
    a.release(locator['key']); a.close(); b.close()


def test_close_during_real_saver_does_not_release_hold_and_retransmission_is_idempotent(bounds):
    a, b = pair(bounds, shared=True)
    records = (record({'n': 1}), record({'n': 2}))
    locator = a.put(records, format='records', row_count=2, encoded_bytes=20,
                    carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, None, locator), bounds=bounds)
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500, on_released=lambda: None)
    gap = capture(bounds)
    gap.adopt(value, body.retain()); gap.adopt(value, body.retain())
    class Store(FakeStore):
        def put(self, chunks, **kwargs):
            with pytest.raises(DataflowError, match='saver is active'):
                gap.close()
            with pytest.raises(DataflowError, match='saver is active'):
                gap.release_saved_bodies()
            return super().put(chunks, **kwargs)
    gap.persist(store=Store(), owner='P', frame_call=frame_call)
    gap.set_frontier(frontier(value)); assert gap.snapshot() is not None
    gap.close(); assert b.drain_releases() == 0  # business root still owns body
    with pytest.raises(DataflowError, match='closed'):
        gap.adopt(value, body.retain())
    body.close(); gc.collect(); assert b.drain_releases() == 1
    with pytest.raises(DataflowError, match='closed borrow'):
        body.retain()
    a.release(locator['key']); a.close(); b.close()


def test_existing_durable_gap_reuses_original_frames_without_copy(bounds):
    store = FakeStore()
    raw = b''.join(encode_frame(record({'n': index}), bounds) for index in range(2))
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, ref, None), bounds=bounds)
    gap = capture(bounds)
    gap.adopt(value, None, rows=[[1, 2]])
    front = frontier(value)
    front['outputs'][0]['blocks'][0]['block']['rows'] = [[1, 2]]
    front['outputs'][0]['output_id'] = contract.checkpoint_output_id(front['outputs'][0], work_id=front['work_id'], bounds=bounds)
    gap.set_frontier(front)
    assert gap.persist(store=store, owner='P', frame_call=frame_call) == 1
    saved = gap.snapshot()['recovery']['materials'][0]
    assert dict(saved['data_ref']) == asdict(ref) and saved['frame_start'] == 1
    assert store.physical_writes == 1
    gap.close()


def test_unknown_frontier_hole_cannot_be_promoted_from_larger_tail(bounds):
    store = FakeStore()
    raw = b''.join(encode_frame(record({'n': index}), bounds) for index in range(2))
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, ref, None), bounds=bounds)
    gap = capture(bounds)
    gap.set_frontier(frontier(value))
    gap.adopt(value, None, rows=[[1, 2]])
    gap.persist(store=store, owner='P', frame_call=frame_call)
    with pytest.raises(DataflowError, match='every selected'):
        gap.snapshot()
    changed = thaw_json(frontier(value)); changed['work_id'] = '8' * 64
    with pytest.raises(DataflowError, match='identity'):
        gap.set_frontier(changed)
    gap.close()


@pytest.mark.parametrize('frontier_first', [False, True])
def test_original_queued_body_survives_producer_prefix_compaction(bounds, frontier_first):
    store = FakeStore()
    raw = b''.join(encode_frame(record({'n': index}), bounds) for index in range(2))
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, ref, None), bounds=bounds)
    front = frontier(value)
    front['schema'] = contract.LOGICAL_FRONTIER_SCHEMA_V2
    front['prefix'] = dict(inputs=[], outputs=[dict(stream=stream(), through_route=3, rows=2)],
        output_positions=[dict(occurrence_id='producer', partition_id='p', output_port='main', end_output=2)])
    output = front['outputs'][0]
    output.update(start_output=2, rows=0, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=front['work_id'], bounds=bounds)
    gap = capture(bounds)
    if frontier_first:
        gap.set_frontier(front)
    gap.adopt(value, None)
    if not frontier_first:
        gap.set_frontier(front)
    assert gap.persist(store=store, owner='P', frame_call=frame_call) == 1
    saved = gap.snapshot()
    assert thaw_json(saved['coverage']['blocks']) == [descriptor(value)]
    assert store.physical_writes == 1  # Keep the actual durable body, no new copy.
    gap.close()


def test_gap_saver_commits_real_artifact_and_keeps_hold_on_failed_put(bounds, tmp_path):
    from test_runtime_v3_artifact_accounting import store_fixture
    a, b = pair(bounds, shared=True)
    records = (record({'n': 1}), record({'n': 2}))
    locator = a.put(records, format='records', row_count=2, encoded_bytes=20,
                    carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, None, locator), bounds=bounds)
    released = []
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500,
                     on_released=lambda: released.append(True))
    gap = capture(bounds); gap.adopt(value, body.retain()); body.close()
    class FailedStore(FakeStore):
        def put(self, chunks, **kwargs):
            next(iter(chunks))
            raise OSError('injected write failure')
    with pytest.raises(OSError, match='write failure'):
        gap.persist(store=FailedStore(), owner='checkpoint-P', frame_call=frame_call)
    gc.collect(); assert b.drain_releases() == 0 and not released
    gap.set_frontier(frontier(value))
    with store_fixture(tmp_path) as (_, store, _):
        assert gap.persist(store=store, owner='checkpoint-P', frame_call=frame_call) == 1
        saved = gap.snapshot()
        from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
        ref = artifact_reference_from_fields(dict(saved['recovery']['materials'][0]['data_ref']))
        assert store.inspect(ref)
        rows = tuple(iter_record_frames(store.read(ref, max_bytes=ref.size_bytes), bounds,
                                       max_bytes=ref.size_bytes, max_rows=2))
        assert [row.inline['n'] for row in rows] == [1, 2]
        gap.close(); gc.collect(); assert b.drain_releases() == 1 and released == [True]
    a.release(locator['key']); a.close(); b.close()


def test_gap_writes_through_actual_registered_p_view_without_general_pin(tmp_path):
    from test_checkpoint_capture_registration import _bound_worker, _register, _scoped, _amounts
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, store):
        root, cut_key, capture_id, _ = _register(service, lease, work, size=1024 * 1024)
        bounds = service._bounds
        a, b = pair(bounds, shared=True)
        rows = (record({'n': 1}), record({'n': 2}))
        locator = a.put(rows, format='records', row_count=2, encoded_bytes=20, carriers=('local_channel',), deadline_ms=500)
        value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, None, locator), bounds=bounds)
        body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500, on_released=lambda: None)
        gap = GapCapture(cut_id=root['cut_id'], capture_id=capture_id, work_id=work.work_id, assignment_epoch=3,
            stream=stream(), downstream_boundary=BOUNDARY, processed=empty(), pending=empty(), bounds=bounds)
        gap.adopt(value, body.retain()); body.close()
        view = _scoped(store, root, capture_id)
        calls = []
        def physical_workspace(function, *args, retained=0, **kwargs):
            calls.append(function.__name__)
            return function(*args, resident_bytes=1024 * 1024, retained=retained + 4096, **kwargs)
        assert gap.persist(store=view, owner=capture_id, frame_call=physical_workspace) == 1
        gap.set_frontier(frontier(value))
        saved = gap.snapshot()
        from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
        ref = artifact_reference_from_fields(dict(saved['recovery']['materials'][0]['data_ref']))
        assert parent.inspect(ref) and 'encode_frame' in calls
        consumed, reservations = _amounts(service._journal)
        assert consumed == 1024 * 1024 and reservations[cut_key] == 1024 * 1024 - ref.size_bytes
        # Ordinary pin remains forbidden; successful saving used only the
        # originally registered staging settlement, without widening authority.
        with pytest.raises(DataflowError, match='only admits original staging'):
            view.retain(ref, owner=capture_id)
        assert b.drain_releases() == 0
        gap.close(); assert b.drain_releases() == 1
        view.close(); a.release(locator['key']); a.close(); b.close()


def test_frame_saving_respects_the_callers_other_live_owners(bounds):
    a, b = pair(bounds, shared=True)
    rows = (record({'n': 1}), record({'n': 2}))
    locator = a.put(rows, format='records', row_count=2, encoded_bytes=20, carriers=('local_channel',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, None, locator), bounds=bounds)
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500, on_released=lambda: None)
    gap = capture(bounds); gap.adopt(value, body.retain()); body.close()
    def full_physical_window(function, *args, retained=0, **kwargs):
        return function(*args, resident_bytes=8192, retained=retained + 8000, **kwargs)
    with pytest.raises(DataflowError) as error:
        gap.persist(store=FakeStore(), owner='P', frame_call=full_physical_window)
    assert error.value.code == 'BUDGET_EXCEEDED' and b.drain_releases() == 0
    del error  # The real codec traceback also retains its borrowed input.
    gc.collect()
    gap.close(); assert b.drain_releases() == 1
    a.release(locator['key']); a.close(); b.close()


def test_native_gap_save_uses_same_physical_workspace_for_restore_and_encoding(bounds):
    import numpy as np
    from demiflow.execution.contracts.dataflow import describe_buffer_block
    a, b = pair(bounds, same_process=False)
    rows = (record({'n': np.arange(20)}), record({'n': np.arange(20, 40)}))
    native = describe_buffer_block(rows, bounds=bounds)
    locator = a.put(native, format='buffer_views', row_count=2,
                    encoded_bytes=sum(row.encoded_bytes for row in rows), carriers=('tcp',), deadline_ms=500)
    value = payload(TransferBlock('demiflow.transfer_block.v1', '1' * 64, 2, 20, None, locator), bounds=bounds)
    body = read_peer(locator, bounds=bounds, receiver=b.endpoint, transport=b, deadline_ms=500, on_released=lambda: None)
    gap = capture(bounds); gap.adopt(value, body.retain()); body.close()
    before_frontier = gap.retained_bytes
    assert before_frontier > 0
    operations = []
    def physical_workspace(function, *args, retained=0, **kwargs):
        operations.append(function.__name__)
        return function(*args, resident_bytes=1024 * 1024, retained=retained + 2048, **kwargs)
    store = FakeStore()
    assert gap.persist(store=store, owner=CAPTURE, frame_call=physical_workspace) == 1
    assert '_restore_rows' in operations and operations.count('encode_frame') == 2
    gap.set_frontier(frontier(value)); assert gap.snapshot() is not None
    assert gap.retained_bytes > before_frontier
    ref = next(iter(store.refs.values()))
    result = tuple(iter_record_frames(store.read(ref, max_bytes=ref.size_bytes), bounds,
                                     max_bytes=ref.size_bytes, max_rows=2))
    np.testing.assert_array_equal(result[1].inline['n'], np.arange(20, 40))
    gap.close(); assert gap.retained_bytes == 0
    assert b.drain_releases() == 1
    a.release(locator['key']); a.close(); b.close()


@pytest.mark.parametrize('frontier_first',[False,True])
def test_rolling_ack_material_keeps_remaining_old_gap_with_new_blocks(bounds,frontier_first):
    from copy import deepcopy
    store=FakeStore()
    def original(value):
        raw=b''.join(encode_frame(record({'n':value+i}),bounds) for i in range(2))
        return store.put(iter((raw,)),max_bytes=len(raw),media_type=RECORD_FRAMES_MEDIA_TYPE)
    oldref,newref=original(0),original(2)
    old=payload(TransferBlock('demiflow.transfer_block.v1','1'*64,2,20,oldref,None), bounds=bounds)
    first=capture(bounds); first.adopt(old,None); first.set_frontier(frontier(old))
    first.persist(store=store,owner='old-P',frame_call=frame_call)
    acknowledged=first.snapshot(); first.close()
    # One old row was processed after restoration; the other still needs its
    # original body, even though the producer has compressed the whole block.
    current=capture(bounds,dict(kind='edge',through_route=0,blocks=[descriptor(old,[[0,1]])]))
    current.downstream_boundary='8'*64
    new=payload(TransferBlock('demiflow.transfer_block.v1','2'*64,2,20,newref,None), bounds=bounds)
    new.update(delivery_id='3'*64,first_route_sequence=4,last_route_sequence=6)
    newblock=dict(delivery_id=new['delivery_id'],block_id='2'*64,first_route_sequence=4,last_route_sequence=6,row_count=2,rows=[[0,2]])
    output=dict(output_id='0'*64,occurrence_id='producer',partition_id='p',output_port='main',
        start_output=2,end_output=4,rows=2,input_slices=[],blocks=[dict(stream=stream(),block=newblock)])
    output['output_id']=contract.checkpoint_output_id(output,work_id='9'*64,bounds=bounds)
    nextfront=dict(schema=contract.LOGICAL_FRONTIER_SCHEMA_V2,work_id='9'*64,outputs=[output],prefix=dict(inputs=[],
        outputs=[dict(stream=stream(),through_route=3,rows=2)],output_positions=[dict(occurrence_id='producer',partition_id='p',output_port='main',end_output=2)]))
    if frontier_first: current.set_frontier(nextfront)
    current.adopt_saved_gap(acknowledged)
    current.adopt_saved_gap(acknowledged)  # Retransmission is idempotent.
    if not frontier_first: current.set_frontier(nextfront)
    current.adopt(new,None)
    assert current.persist(store=store,owner='new-P',frame_call=frame_call)==1
    saved=thaw_json(current.snapshot())
    assert saved['downstream_boundary']=='8'*64
    assert [block['rows'] for block in saved['coverage']['blocks']]==[[[1,2]],[[0,2]]]
    oldmaterial=next(m for m in saved['recovery']['materials'] if m['data_ref']==asdict(oldref))
    assert (oldmaterial['frame_start'],oldmaterial['frame_end'],oldmaterial['block_row_start'])==(1,2,1)
    assert store.physical_writes==2  # No body copy across either capture.
    changed=thaw_json(acknowledged)
    changed['coverage']['blocks'][0]['block_id']='7'*64
    changed['recovery']['materials'][0]['block_id']='7'*64
    with pytest.raises(DataflowError,match='changed.*original (identity|block coordinates)'):
        current.adopt_saved_gap(changed)
    changed=thaw_json(acknowledged); changed['recovery']['materials'][0]['data_ref']=asdict(newref)
    with pytest.raises(DataflowError,match='changed.*original (identity|block coordinates)'):
        current.adopt_saved_gap(changed)
    assert current.retained_bytes>0
    current.close(); assert current.retained_bytes==0
