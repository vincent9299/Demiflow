"""Actual source/capture lifetimes share the original09 account and16 facts."""
from functools import partial
import gc
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources.source_readers import capture_source_state
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_module_09_source_fixture import memory_source
from test_runtime_v3_artifact_accounting import store_fixture
from test_module_05_native_batch_handoff import _lance
from demiflow.execution.sources.snapshots import open_source_reader


def test_outer_chunk_owner_is_registered_and_metadata_growth_can_retry(tmp_path):
    with store_fixture(tmp_path) as (_, store, _), memory_source(4, store=store) as (reader, peer):
        workspace = FrameWorkspace(reader.services.bounds.max_resident_bytes, lambda _: None)
        refused = [False]
        owners = set()
        def account(owner, snapshot):
            owners.add(id(owner))
            if refused[0]:
                raise DataflowError('CAPACITY_PENDING', 'original owner refused growth')
            return workspace.account_native(owner, snapshot, bounds=reader.services.bounds)
        reader.bind_native_accounting(account, bounds=reader.services.bounds)
        assert workspace.provider_extra_bytes(reader) == 0
        assert owners == {id(reader)}
        refused[0] = True
        with pytest.raises(DataflowError, match='refused growth'):
            reader.next_chunk(max_records=1, deadline_ms=10)
        assert not reader._records and not peer._buffers
        refused[0] = False
        status, chunk, _ = reader.next_chunk(max_records=2, deadline_ms=10)
        assert status == 'chunk' and chunk.row_count == 2
        capture = capture_source_state(reader, bounds=reader.services.bounds)
        assert workspace.provider_extra_bytes(capture) == 0 and capture.unaccounted_bytes == 0
        assert capture.chunk_state.ready[0][0] == chunk
        reader.accept_chunk(chunk)
        reader.close()
        assert capture.chunk_state.ready[0][1][0].inline == {'id': 0}
        capture.close()
        assert not capture.native_holdings.holdings


def test_native_capture_has_its_own_copied_rows_without_reader_buffer_charge(tmp_path):
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=6)
    openings=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,register_opening=openings.append)
    workspace=FrameWorkspace(services.bounds.max_resident_bytes, lambda _: None)
    reader.bind_native_accounting(partial(workspace.account_native,bounds=services.bounds),bounds=services.bounds)
    try:
        assert reader.supports_native_batches()
        reader.next_record();reader.acknowledge_output()
        reader.next_arrow_batch(1,services.bounds.max_batch_bytes)
        capture=capture_source_state(reader,bounds=services.bounds)
        assert len(capture.pending_records)==1 and capture.unaccounted_bytes==0
        projection=capture.native_holdings
        assert not projection.holdings  # These are actual independent Python rows.
        assert capture.retained_bytes < reader.buffered_bytes
        assert workspace.provider_extra_bytes(capture)==0
        identity=capture.pending_records[0].record_id
        reader.close()
        assert capture.pending_records[0].record_id==identity
        capture.close();del projection;gc.collect()
        assert not capture.pending_records and not capture.native_holdings.holdings
    finally:
        for opening in openings:opening.close()


def test_native_capture_refuses_before_hydrating_any_row(tmp_path, monkeypatch):
    snapshot, split, services = _lance(tmp_path, rows=6, batch_size=6)
    openings=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,register_opening=openings.append)
    try:
        assert reader.supports_native_batches()
        reader.next_record();reader.acknowledge_output()
        reader.next_arrow_batch(1,services.bounds.max_batch_bytes)
        sequence=reader.read_sequence
        def refuse(*args, **kwargs):
            raise DataflowError('CAPACITY_PENDING','original capture workspace unavailable')
        reader.bind_frame_call(refuse)
        from demiflow.execution.sources import arrow_payload
        monkeypatch.setattr(arrow_payload,'fallback_row',lambda *args:pytest.fail('hydration preceded admission'))
        with pytest.raises(DataflowError,match='workspace unavailable'):
            capture_source_state(reader,bounds=services.bounds)
        assert reader.read_sequence==sequence and reader.pending_native is not None
    finally:
        reader.bind_frame_call(None)
        for opening in openings:opening.close()


def test_native_chunk_capture_keeps_old_query_parent_until_last_pin(tmp_path):
    import pyarrow.csv as pacsv
    from demiflow.data.sources import FileSource
    from demiflow.execution.contracts.dataflow import ChunkPolicy, TransportEndpoint
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
    from test_module_05_native_followthrough import fixture
    from test_runtime_v3_x import make_bounds
    path=tmp_path/'rows.csv';path.write_text('x,s\n'+''.join(f'{i},v{i}\n' for i in range(6)))
    bounds=make_bounds(max_row_bytes=1024,max_batch_bytes=65536,max_nodes=65536)
    snapshot,split,services=fixture(FileSource('csv',(str(path),),{'read_options':pacsv.ReadOptions(block_size=1024)}),bounds=bounds)
    cb,rb=source_chunk_metadata_bounds(snapshot,split,bounds=bounds)
    policy=ChunkPolicy('demiflow.chunk-policy.v1','b'*64,(snapshot.source_id,),(split.split_id,),
        2,bounds.max_resident_bytes,4,'memory_incremental',bounds.max_resident_bytes,0,bounds.max_control_bytes,cb,rb)
    peer=PeerBuffers(bounds=bounds,serve=False,endpoint=TransportEndpoint('source',None,'boot','local','process',None,('local_ref',),('records',)))
    workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    account=partial(workspace.account_native,bounds=bounds)
    peer.bind_native_accounting(account,bounds=bounds)
    def put(records,**kwargs):return peer.put(records,carriers=('local_ref',),deadline_ms=1000,**kwargs)
    openings=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,chunk_policy=policy,put_peer=put,register_opening=openings.append)
    reader.bind_native_accounting(account,bounds=bounds)
    capture=None
    try:
        status,chunk,_=reader.next_chunk(max_records=2,deadline_ms=10)
        assert status=='chunk'
        capture=capture_source_state(reader,bounds=bounds)
        old=capture.native_holdings
        assert old.holdings and workspace._native.body_bytes>0
        reader.accept_chunk(chunk);reader.close();peer.close(cancelled=True)
        capture.close()
        assert workspace._native.body_bytes>0  # The actual query still pins its parent.
        del old;gc.collect()
        assert not capture.native_holdings.holdings
        assert workspace._native.body_bytes==0
    finally:
        if capture is not None:capture.close()
        for opening in openings:opening.close()
        peer.close(cancelled=True)


def test_descriptor_refusal_retires_unpublished_peer_and_retries_same_chunk(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _), memory_source(3, store=store) as (reader, peer):
        original=reader._admit_peer_descriptor
        def refuse(locator):
            raise DataflowError('CAPACITY_PENDING','original descriptor window unavailable')
        monkeypatch.setattr(reader,'_admit_peer_descriptor',refuse)
        with pytest.raises(DataflowError,match='descriptor window unavailable'):
            reader.next_chunk(max_records=2,deadline_ms=10)
        assert not peer._buffers and reader.read_sequence==2 and reader.next_chunk_ordinal==0
        assert reader._rows==2 and len(reader._records)==2
        monkeypatch.setattr(reader,'_admit_peer_descriptor',original)
        status,chunk,_=reader.next_chunk(max_records=2,deadline_ms=10)
        assert status=='chunk' and chunk.row_count==2 and chunk.chunk_ordinal==0
        assert reader.read_sequence==2 and len(peer._buffers)==1


@pytest.mark.parametrize('chunked', [False, True])
@pytest.mark.parametrize('release_failure', [False, True])
def test_synchronous_snapshot_releases_capture_and_keeps_failed_release_for_retry(
        tmp_path, monkeypatch, chunked, release_failure):
    from demiflow.execution.sources import source_readers
    with store_fixture(tmp_path) as (_, store, _), memory_source(3, store=store) as (wrapper, peer):
        reader = wrapper if chunked else wrapper.reader
        if chunked:
            reader.next_chunk(max_records=1, deadline_ms=10)
        else:
            reader.next_record()
        captures = []
        original_close = source_readers.SourceCapture.close
        fail = [release_failure]
        def close(capture):
            original_close(capture)
            if fail[0]:
                fail[0] = False
                raise DataflowError('CAPACITY_PENDING', 'original release notification failed')
        def persist(capture, **kwargs):
            captures.append(capture)
            raise OSError('original candidate store refused')
        monkeypatch.setattr(source_readers, 'persist_source_state', persist)
        monkeypatch.setattr(source_readers.SourceCapture, 'close', close)
        expected = DataflowError if release_failure else OSError
        with pytest.raises(expected):
            reader.snapshot()
        assert len(captures) == 1 and captures[0]._closed
        assert not captures[0].pending_records and captures[0].chunk_state is None
        assert reader._sync_capture is (captures[0] if release_failure else None)
        reader.close()
        assert reader._sync_capture is None and reader.cleanup_complete
