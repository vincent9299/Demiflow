"""M14's public seams: real codec/file behavior and no peer-private fallback."""
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage import gc
from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
from demiflow.execution.storage.reading import read_json_artifact
from demiflow.execution.storage.segments import RecordBlocks, SegmentForest, RECORDS_MEDIA, tree_refs
from test_runtime_v3_c import bounds


@pytest.fixture(autouse=True)
def original_candidate_modules():
    import sys
    root = Path(__file__).resolve().parents[1]
    for name, module in tuple(sys.modules.items()):
        if name.startswith('demiflow.') and getattr(module, '__file__', None):
            assert Path(module.__file__).resolve().is_relative_to(root), (name, module.__file__)


class MemoryStore:
    """Public store double with full-size chunks, SHA/EOF and observable I/O."""
    store_id = 'original'
    def __init__(self):
        self.values = {}
        self.reads = self.puts = self.closed = 0
    def put(self, chunks, *, max_bytes, media_type):
        self.puts += 1
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        digest = hashlib.sha256(raw).hexdigest()
        ref = ArtifactRef(digest, len(raw), self.store_id, digest, media_type)
        self.values[digest] = raw
        return ref
    def read(self, ref, *, max_bytes):
        self.reads += 1
        try:
            raw = self.values[ref.key]
            yield raw
            if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
                raise DataflowError('CORRUPT_ARTIFACT', 'original outer digest failed')
        finally:
            self.closed += 1


def test_json_reader_public_only_and_explicit_remaining_budget():
    store = MemoryStore()
    ref = store.put(iter((b'{"v":[1,2]}',)), max_bytes=100, media_type='application/json')
    limited = bounds(max_resident_bytes=4096)
    with pytest.raises(DataflowError, match='workspace|resident|memory'):
        read_json_artifact(store, ref, max_bytes=100, bounds=limited, retained=4090)
    assert store.reads == 0
    assert read_json_artifact(store, ref, max_bytes=100, bounds=bounds()) == {'v':[1,2]}
    assert store.closed == 1 and not hasattr(store, '_bounds')


@pytest.mark.parametrize('bad', [b'{"v":0}', b'{"v":1}trailing'])
def test_json_rejects_bad_digest_or_tail_and_closes(bad):
    store = MemoryStore();ref = store.put(iter((b'{"v":1}',)), max_bytes=32, media_type='application/json')
    store.values[ref.key] = bad
    with pytest.raises(DataflowError):
        read_json_artifact(store, ref, max_bytes=32, bounds=bounds())
    assert store.closed == 1


def test_json_cleanup_failure_preserves_primary():
    class Chunks:
        def __iter__(self):return self
        def __next__(self):raise RuntimeError('original read failed')
        def close(self):raise OSError('original close failed')
    store = SimpleNamespace(read=lambda *a, **k: Chunks())
    ref = ArtifactRef('a'*64, 3, 'original', 'a'*64, 'application/json')
    with pytest.raises(RuntimeError, match='original read failed') as error:
        read_json_artifact(store, ref, max_bytes=3, bounds=bounds())
    assert 'original close failed' in error.value.__notes__[0]


def test_json_structure_expansion_is_admitted_before_decode(monkeypatch):
    from demiflow.execution.contracts import record_codec
    store = MemoryStore();raw = b'{"v":[' + b'0,'*1000 + b'0]}'
    ref=store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    with pytest.raises(DataflowError):
        read_json_artifact(store, ref, max_bytes=len(raw), bounds=bounds(max_resident_bytes=20000))
    assert store.closed == 1


@pytest.mark.parametrize('sealed', [False, True])
def test_forest_projection_is_frozen_io_free_and_preserves_seal(sealed):
    store=MemoryStore();forest=SegmentForest(store,bounds())
    for raw in (b'a\n', b'b\n', b'c\n'):
        forest.append(store.put(iter((raw,)), max_bytes=2, media_type=RECORDS_MEDIA), rows=1)
    if sealed:forest.seal()
    before=(store.reads,store.puts);state=forest.snapshot_state()
    with pytest.raises(TypeError):state['roots'][0]['rows']=5
    restored=SegmentForest(store,bounds());restored.restore_state(state)
    assert (store.reads,store.puts)==before
    assert (restored.rows,restored.bytes,restored._sealed)==(forest.rows,forest.bytes,forest._sealed)
    with pytest.raises(DataflowError):restored.restore_state(state)
    for field,value in [('rows',True),('bytes',0),('sealed',ArtifactRef('0'*64,3,'original','0'*64,RECORDS_MEDIA))]:
        candidate=SegmentForest(store,bounds())
        with pytest.raises(DataflowError):candidate.restore_state(dict(state,**{field:value}))
        assert candidate.rows==0 and candidate.roots==[]


def test_forest_copy_rejects_count_before_copy_or_io():
    store=MemoryStore();forest=SegmentForest(store,bounds(max_depth=1))
    with pytest.raises(DataflowError):
        forest.restore_state(dict(roots=[None]*3,rows=0,bytes=0,sealed=None))
    assert store.puts==store.reads==0


def test_frame_binding_validates_original_lifetime():
    blocks=RecordBlocks(MemoryStore(),bounds(),'p',check_stop=None)
    meter=lambda function,*a,**k:function(*a,**k)
    blocks.bind_frame_accounting(meter,metadata_accounted=True)
    with pytest.raises(DataflowError):blocks.bind_frame_accounting(None,metadata_accounted=True)
    blocks._tail=object()
    assert blocks.has_open_tail
    with pytest.raises(DataflowError):blocks.bind_frame_accounting(None,metadata_accounted=False)
    assert blocks._frame_call is meter
    blocks._tail=None
    blocks.bind_frame_accounting(None,metadata_accounted=False)
    assert blocks.retained_bytes>=0


def test_schema_public_cache_ports_keep_original_artifacts():
    import pyarrow as pa
    from demiflow.execution.storage.record_schema import RecordSchemas
    store=MemoryStore();schemas=RecordSchemas(store=store,bounds=bounds());schema=pa.schema([('n',pa.int64())])
    ref=schemas.put(schema);assert schemas.output_schema.equals(schema)
    schemas.read(ref);before=(store.reads,store.puts,dict(store.values))
    schemas.clear_cache();assert schemas.output_schema is None
    assert before==(store.reads,store.puts,store.values)


def test_run_gc_uses_only_public_owner_and_preserves_deadline(monkeypatch):
    calls=[];run=SimpleNamespace(request_material_gc=lambda b:calls.append(b))
    b=bounds();gc.defer_run_gc(run,b);assert calls==[b]
    journal=object();fence=object();deadline=time.monotonic()+1
    def collect(j,f,**kw):
        assert j is journal and f is fence and kw==dict(bounds=b,deadline=deadline,wait_for_readers=True)
        return {'removed':0,'bytes':0,'blocked':'actual owner pending'}
    monkeypatch.setattr(gc,'_collect',collect)
    assert gc.finish_run_gc(journal,fence,bounds=b,deadline=deadline)['blocked']=='actual owner pending'
    assert set(vars(run))=={'request_material_gc'}
    with pytest.raises(ValueError):gc.finish_run_gc(journal,fence,bounds=b,deadline=None)


def test_gc_cursor_is_immutable_bounded_and_not_action_state(monkeypatch):
    with pytest.raises(ValueError):gc.ChunkGCCursor(('x'*129,''))
    cursor=gc.ChunkGCCursor(('store','a'*64),'scope')
    action=SimpleNamespace(context=SimpleNamespace(journal=object(),fence='f'),action_id='a')
    monkeypatch.setattr(gc,'_maintenance_deadline',lambda *a:None)
    result=gc.collect_retired_chunks(action,bounds=bounds(),cursor=cursor)
    assert result['next_cursor'] is cursor and result['settled_scopes']==()
    assert set(vars(action))=={'context','action_id'}


def test_proof_uses_run_verifier_without_private_owner_fields(tmp_path):
    from demiflow.execution.storage.artifact_proof import ArtifactProofs,verify_artifact
    verifier=ArtifactProofs();run=SimpleNamespace(artifact_proof_verifier=lambda:verifier)
    path=tmp_path/'body';path.write_bytes(b'old');digest=hashlib.sha256(b'old').hexdigest()
    verify_artifact(run,path,3,digest);path.write_bytes(b'new')
    with pytest.raises(Exception,match='checksum'):verify_artifact(run,path,3,digest)
    assert set(vars(run))=={'artifact_proof_verifier'}


def test_checkpoint_view_uses_public_purpose_validation_only():
    from demiflow.execution.storage.staging import DriverArtifactPort
    calls=[];journal=SimpleNamespace(validate_checkpoint_publication=lambda f,**kw:calls.append((f,kw)))
    action=SimpleNamespace(context=SimpleNamespace(journal=journal,fence='f'),action_id='a')
    port=object.__new__(DriverArtifactPort);port._action=action;port._bounds=bounds()
    view=port.for_checkpoint('cut')
    assert view is not port and view._action is action and view._checkpoint_cut_key=='cut'
    assert calls==[('f',dict(action_id='a',cut_key='cut',bounds=port._bounds))]
    assert not hasattr(port,'_checkpoint_cut_key')


def test_optional_index_public_only_absence_capacity_and_refence(tmp_path):
    from demiflow.execution.storage.optional_index import optional_index,INDEX_NAME
    calls=[]
    journal=SimpleNamespace(directory=tmp_path,check_execution_owner=lambda f:calls.append(f),
        optional_material_index_capacity=lambda f:None)
    with optional_index(journal,'f',object(),capacity=200000,write=False) as db:assert db is None
    assert calls==['f','f']
    path=tmp_path/INDEX_NAME;path.parent.mkdir();path.touch()
    with pytest.raises(DataflowError,match='original file owner'):
        with optional_index(journal,'f',object(),capacity=200000,write=False):pass


def test_location_queries_have_explicit_per_call_build_permission(tmp_path,monkeypatch):
    from demiflow.execution.storage.location_index import IndexedLocations,identity
    path=tmp_path/'manifest';path.write_text('{"version":1,"files":{"a":"old","a":"last"}}')
    cache=tmp_path/'cache';monkeypatch.setenv('DEMIFLOW_LOCATION_CACHE',str(cache))
    index=IndexedLocations(str(path),identity(path.stat()))
    assert index.get('a')=='last' and not cache.exists()
    assert index.get('a',allow_index_build=True)=='last' and index.path.exists()
    old=[(p.name,p.stat().st_size,p.stat().st_mtime_ns) for p in cache.iterdir()]
    assert index.get('a')=='last'
    assert old==[(p.name,p.stat().st_size,p.stat().st_mtime_ns) for p in cache.iterdir()]
    index.path.unlink();assert index.get('a')=='last' and not index.path.exists()
    with pytest.raises(ValueError):index.get('a',allow_index_build=1)


def test_native_capture_no_io_full_parent_and_last_real_borrow():
    import pyarrow as pa
    store=MemoryStore();b=bounds();live=RecordBlocks(store,b,'p',check_stop=None)
    parent=pa.record_batch({'n':list(range(1000))});batch=parent.slice(50,3)
    assert batch.nbytes<batch.get_total_buffer_size()
    assert live.append_arrow_batch(batch,durable=False) is None
    assert live.retained_bytes>=parent.get_total_buffer_size() and store.puts==0
    capture=capture_record_blocks(live,bounds=b)
    live.append_arrow_batch(parent.slice(80,2),durable=False)
    saved=restore_record_blocks(capture,services=SimpleNamespace(store=store,bounds=b),frame_call=None,blocks_type=RecordBlocks)
    assert store.puts==store.reads==0 and (live.rows,saved.rows)==(5,3)
    hold=capture.native[0];state=hold.state
    live.close();capture.close();assert state.batch is not None
    key=saved.prepare_blocks()[0];_,ref,rows,_=saved.seal_block(key)
    assert rows==3 and state.batch is None
    leaves=list(tree_refs(store,ref,b,leaves_only=True))
    assert len(leaves)==1
    actual=pa.ipc.open_stream(store.values[leaves[0].key]).read_next_batch()
    assert actual.equals(batch)
    saved.close()


def test_native_live_reader_outlasts_last_holder():
    import pyarrow as pa
    live=RecordBlocks(MemoryStore(),bounds(),'p',check_stop=None)
    live.append_arrow_batch(pa.record_batch({'n':[1]}),durable=False)
    hold=live._native_pending[0];state=hold.state
    with hold.borrow() as batch:
        live.close();assert state.batch is batch
    assert state.batch is None


def test_native_failed_save_keeps_original_prefix_for_retry():
    import pyarrow as pa
    store=MemoryStore();live=RecordBlocks(store,bounds(),'p',check_stop=None)
    live.append_arrow_batch(pa.record_batch({'n':[1,2]}),durable=False)
    original=store.put
    def failed(*a,**k):raise OSError('original write failure')
    store.put=failed
    with pytest.raises(OSError):live.prepare_blocks()
    assert live.rows==2 and len(live._native_pending)==1
    store.put=original;key=live.prepare_blocks()[0]
    assert live.seal_block(key)[2]==2 and not live._native_pending
    live.close()


def test_native_limit_rejection_does_not_create_forest_or_write():
    import pyarrow as pa
    store=MemoryStore();live=RecordBlocks(store,bounds(max_output_rows=1),'p',check_stop=None)
    with pytest.raises(DataflowError):live.append_arrow_batch(pa.record_batch({'n':[1,2]}),durable=False)
    assert live.blocks=={} and store.puts==0 and live.rows==0


def test_store_modes_and_all_scope_views_are_pure_original_properties(tmp_path):
    from demiflow.execution.storage.objects import RunArtifactStore
    b=bounds();root=tmp_path/'store'
    parent=RunArtifactStore(root=root,store_id='original',journal=None,bounds=b)
    try:
        initial=parent.open_file_slots
        ordinary=parent.with_journal(object())
        chunk=parent.scoped('a'*64,bounds=b)
        cut=parent.scoped('a'*64,bounds=b,checkpoint_id='b'*64,checkpoint_capture_id='c'*64)
        assert parent.allocation_scope_id is ordinary.allocation_scope_id is None
        assert chunk.allocation_scope_id==cut.allocation_scope_id=='a'*64
        assert not any(v.readonly for v in [parent,ordinary,chunk,cut])
        assert parent.open_file_slots==initial
        for view in [ordinary,chunk,cut]:
            with pytest.raises(AttributeError):view.readonly=True
            with pytest.raises(AttributeError):view.allocation_scope_id='different'
            view.close()
        historical=RunArtifactStore(root=root,store_id='original',journal=None,bounds=b,readonly=True)
        borrowed=historical.with_journal(object())
        assert historical.readonly and borrowed.readonly
        borrowed.close();historical.close()
    finally:parent.close()


def pack_body(values):
    return b'demiflow.kernel-pack.v1\n'+str(len(values)).encode()+b'\n'+b''.join(
        json.dumps([occurrence,'p',len(raw),hashlib.sha256(raw).hexdigest()],separators=(',',':')).encode()
        +b'\n'+raw+b'\n' for occurrence,raw in values)


@pytest.mark.parametrize('fault',['none','outer','tail','second_digest'])
def test_pack_consumer_exhausts_real_codec_and_outer_proof(fault):
    from demiflow.execution.storage.streams import iter_kernel_images
    from demiflow.execution.contracts.state_codec import PACK_MEDIA
    store=MemoryStore();raw=pack_body([('first',b'one'),('second',b'two')])
    if fault=='tail':raw+=b'bad tail'
    if fault=='second_digest':raw=raw.replace(b'two',b'bad')
    ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=PACK_MEDIA)
    if fault=='outer':ref=replace(ref,digest='0'*64)
    reader=iter_kernel_images(store,ref,bounds())
    assert next(reader)==(('first','p'),b'one')
    if fault=='none':assert list(reader)==[(('second','p'),b'two')]
    else:
        with pytest.raises(DataflowError):list(reader)
    assert store.closed==1


def test_pack_early_close_releases_original_outer_reader():
    from demiflow.execution.storage.streams import iter_kernel_images
    from demiflow.execution.contracts.state_codec import PACK_MEDIA
    store=MemoryStore();raw=pack_body([('first',b'one'),('second',b'two')])
    ref=store.put(iter((raw,)),max_bytes=len(raw),media_type=PACK_MEDIA)
    reader=iter_kernel_images(store,ref,bounds());next(reader);reader.close()
    assert store.closed==1


def arrow_fixture():
    import pyarrow as pa
    from demiflow.execution.contracts.record_codec import mapped_row_bytes
    batch=pa.record_batch({'v':[1,2]})
    header=dict(v=1,schema=hashlib.sha256(batch.schema.serialize().to_pybytes()).hexdigest(),
        count=2,sizes=[mapped_row_bytes(batch,i,1000000) for i in range(2)],members=['a'*64,'b'*64])
    return batch,json.dumps(header,sort_keys=True,separators=(',',':')).encode()


def test_arrow_consumer_real_codec_outer_proof_and_cache_lifetime():
    from demiflow.execution.storage.streams import put_arrow_batch
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    from demiflow.execution.contracts.record_codec import MAPPED_ARROW_MEDIA
    store=MemoryStore();batch,header=arrow_fixture()
    ref=put_arrow_batch(batch,header,4096,MAPPED_ARROW_MEDIA,store)
    cache=ArrowBatchCache(store,bounds());decoded,metadata=cache.load(ref)
    assert decoded.equals(batch) and store.closed==1
    with pytest.raises(TypeError):metadata['v']=2
    assert cache.load(ref)[0] is decoded and store.reads==1
    bad=replace(ref,digest='0'*64)
    with pytest.raises(DataflowError):cache.load(bad)
    assert cache.batch is cache.ref is cache.header is None and store.closed==2
    cache.close()


def test_arrow_encoder_closes_on_failed_store_before_complete_write(monkeypatch):
    from demiflow.execution.storage.streams import put_arrow_batch
    from demiflow.execution.contracts import record_codec
    batch,header=arrow_fixture();seen=[];original=record_codec.arrow_payload_chunks
    def tracked(*a,**kw):
        try:yield from original(*a,**kw)
        finally:seen.append('closed')
    monkeypatch.setattr(record_codec,'arrow_payload_chunks',tracked)
    def fail(chunks,**kw):
        next(chunks);raise OSError('original disk full')
    with pytest.raises(OSError,match='original disk full'):
        put_arrow_batch(batch,header,4096,record_codec.MAPPED_ARROW_MEDIA,SimpleNamespace(put=fail))
    assert seen==['closed']


def test_scoped_native_capture_failure_releases_every_new_borrow(monkeypatch):
    import pyarrow as pa
    live=RecordBlocks(MemoryStore(),bounds(),'p',check_stop=None)
    live.append_arrow_batch(pa.record_batch({'n':[1]}),durable=False)
    live.append_arrow_batch(pa.record_batch({'n':[2]}),durable=False)
    first,last=live._native_pending
    def fail():raise RuntimeError('original holder gone')
    monkeypatch.setattr(last,'fork',fail)
    with pytest.raises(RuntimeError):capture_record_blocks(live,bounds=bounds())
    assert first.state.owners==last.state.owners==1
    live.close();assert first.state.batch is last.state.batch is None


@pytest.mark.parametrize('deny',['none','prepare','confirm','finish'])
def test_owned_release_authority_is_opaque_and_same_at_all_three_phases(tmp_path,monkeypatch,deny):
    from demiflow.execution.storage import owned_content as owned
    from demiflow.execution.storage import objects
    from demiflow.execution.seal import sealed_plans
    authority=object();ref=object();seen=[];actions=[];b=bounds();deadline=time.monotonic()+5
    binding=dict(action_id='a',artifact_store_id='original')
    @contextmanager
    def context(*a,**kw):yield None
    class Journal:
        directory=tmp_path
        _check_maintenance_deadline=lambda self:None
        recovery_identity=lambda self:dict(limits={'memory_bytes':b.max_resident_bytes})
        _publication_lease=staticmethod(context)
        def engine_owned_reclamation_status(self,*a,**k):return dict(binding=binding,intent=None,done=False)
    journal=Journal()
    def phase(name):
        def call(fence,reference,*,materialized_release,**kw):
            assert fence is None and reference is ref and materialized_release is authority
            seen.append(name)
            if name==deny:raise DataflowError('FENCED','original authority refused')
            return dict(operation_id='op',status='prepared') if name=='prepare' else 7
        return call
    for name,method in [('prepare','prepare_engine_owned_reclamation'),('confirm','confirm_engine_owned_quarantine'),('finish','finish_engine_owned_reclamation')]:
        setattr(journal,method,phase(name))
    store=SimpleNamespace(file_slots=context,close=lambda:None)
    monkeypatch.setattr(objects,'readonly_run_store',lambda *a,**k:store)
    monkeypatch.setattr(sealed_plans,'load_sealed_plan',lambda *a,**k:dict(version='v4',sealed=SimpleNamespace(physical_ref=SimpleNamespace(store_id='original')),physical={'bounds':b}))
    monkeypatch.setattr(owned,'_external_version_key',lambda r:'key')
    monkeypatch.setattr(owned,'_owned_reclamation_intent',lambda *a,**k:dict(operation_id='op',status='prepared'))
    class Observation:
        phase='original'
        body=SimpleNamespace(version={'size':7})
        def quarantine(self):actions.append('quarantine');self.phase='quarantined'
        def delete(self):actions.append('delete');self.phase='deleted'
        def current(self):actions.append('current')
    @contextmanager
    def hold(*a,**kw):
        assert kw['deadline']==deadline
        yield Observation()
    monkeypatch.setattr(owned,'_hold_owned_reclamation',hold)
    call=lambda:owned.reclaim_engine_owned_content(journal,None,ref,retiring_closure='closure',deadline=deadline,materialized_release=authority)
    if deny=='none':assert call()==7 and seen==['prepare','confirm','finish']
    else:
        with pytest.raises(DataflowError,match='authority refused'):call()
        assert seen[-1]==deny
        if deny=='prepare':assert actions==[]
        if deny=='confirm':assert actions==['quarantine']


def test_gc_page_failure_preserves_last_observed_cursor(tmp_path,monkeypatch):
    from demiflow.execution.storage import staging,lease
    from demiflow.execution.journal import run_reader,chunk_settlement
    cursor=gc.ChunkGCCursor(('old','1'*64),'scope0')
    journal=SimpleNamespace(directory=tmp_path,dataflow_gc_intents=lambda **k:(),
        settled_artifact_scopes=lambda *a,**k:(('settled',),'scope1'))
    action=SimpleNamespace(context=SimpleNamespace(journal=journal,fence='f'),action_id='a')
    monkeypatch.setattr(gc,'_maintenance_deadline',lambda *a:time.monotonic()+5)
    monkeypatch.setattr(staging,'recover_staging',lambda *a,**k:None)
    monkeypatch.setattr(chunk_settlement,'reconcile',lambda *a,**k:None)
    rows=[dict(store_id='s',digest='a'*64,allocation_scope_id='scope')]
    def page(*a,**k):assert k['after']==cursor.after;return rows
    monkeypatch.setattr(run_reader,'gc_object_page',page)
    @contextmanager
    def blocked(*a,**k):raise DataflowError('FENCED','actual collector absent');yield
    monkeypatch.setattr(lease,'collector_domain',blocked)
    result=gc.collect_retired_chunks(action,bounds=bounds(),cursor=cursor,max_objects=1)
    assert result['next_cursor']==gc.ChunkGCCursor(('s','a'*64),'scope1')
    assert result['removed']==0 and 'collector absent' in result['blocked']
    assert result['settled_scopes']==('settled',) and set(vars(action))=={'context','action_id'}


def test_empty_forest_cannot_restore_forged_empty_seal():
    forest=SegmentForest(MemoryStore(),bounds())
    with pytest.raises(DataflowError):
        forest.restore_state(dict(roots=(),rows=0,bytes=0,
            sealed=ArtifactRef('0'*64,0,'original','0'*64,RECORDS_MEDIA)))
    assert forest._sealed is None


def test_optional_index_actual_owner_read_capacity_and_no_query_mutation(tmp_path):
    from test_module_15_typed_closures import stored
    from demiflow.execution.storage.optional_index import optional_index
    from demiflow.errors import ExecutionConflict
    with stored(tmp_path) as (journal,store,b):
        slots=store.open_file_slots
        with optional_index(journal,'fence',store,capacity=1024**2,write=True) as db:
            db.execute('CREATE TABLE original(value TEXT)')
            db.execute("INSERT INTO original VALUES ('same')")
        before=journal.path.read_bytes()
        with optional_index(journal,'fence',store,capacity=1,write=False) as db:
            assert db.execute('SELECT value FROM original').fetchall()==[('same',)]
        assert journal.path.read_bytes()==before and store.open_file_slots==slots
        with pytest.raises(ExecutionConflict):
            with optional_index(journal,'old',store,capacity=1024**2,write=False):
                pytest.fail('stale owner entered original index')
        assert store.open_file_slots==slots


@pytest.mark.parametrize('deny',[False,True])
def test_checkpoint_exclusion_preserves_physical_lock_order_and_unwinds(monkeypatch,tmp_path,deny):
    events=[];b=bounds()
    @contextmanager
    def lease(timeout):
        assert timeout==0;events.append('publication+')
        try:yield
        finally:events.append('publication-')
    @contextmanager
    def exclusive(*a):
        events.append('root+')
        try:yield
        finally:events.append('root-')
    def ready(fence,**kw):
        assert fence=='f' and kw==dict(action_id='a',pause_id='p',bounds=b,staging=False)
        events.append('ready')
        if deny:raise DataflowError('FENCED','original pause denied')
    journal=SimpleNamespace(directory=tmp_path,_publication_lease=lease,
        dataflow_gc_protocol=lambda:('x','y',True),check_execution_owner=lambda f:events.append('owner'),
        require_checkpoint_gc_ready=ready)
    monkeypatch.setattr(gc,'exclusive_access',exclusive)
    monkeypatch.setattr(gc,'journal_identity',lambda p:'identity')
    if deny:
        with pytest.raises(DataflowError):
            with gc._exclusive(journal,'f',checkpoint=('a','p',b)):pytest.fail('denied original pause entered')
    else:
        with gc._exclusive(journal,'f',checkpoint=('a','p',b)):events.append('body')
    assert events==['publication+','root+','owner','ready']+([] if deny else ['body'])+['root-','publication-']


def test_legacy_frontier_dispatch_uses_only_provider_roots(monkeypatch):
    # A dispatch seam check; provider v3 support still needs real schema tests.
    from demiflow.execution.contracts import worker_frontier
    root=ArtifactRef('a'*64,3,'original','a'*64,'application/json')
    value={'schema':'demiflow.worker-frontier.v3','metrics':{'looks_like_ref':{'key':'b'*64}}}
    seen=[]
    def roots(payload,*,bounds):assert payload is value;return (root,)
    monkeypatch.setattr(worker_frontier,'worker_frontier_roots',roots)
    trace=gc._Trace(SimpleNamespace(recovery_identity=lambda:dict(limits=dict(max_artifacts=100))),bounds())
    trace.add=seen.append
    trace.value(value)
    assert seen==[root]


def test_native_pending_rejects_legacy_unmetered_owner_before_body_encoding():
    import pyarrow as pa
    b=bounds();legacy=dict(payload_bytes=b.max_batch_bytes+b.max_row_bytes,metadata_bytes=4096)
    live=RecordBlocks(MemoryStore(),b,'p',check_stop=None,budget=legacy,metadata_accounted=True)
    with pytest.raises(DataflowError,match='bounded aggregate'):
        live.append_arrow_batch(pa.record_batch({'n':[1]}),durable=False)
    assert not live._native_pending and not live.blocks and live.rows==0


def test_arrow_decode_cleanup_failure_keeps_original_read_error():
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    from demiflow.execution.contracts.record_codec import MAPPED_ARROW_MEDIA
    class Broken:
        def __iter__(self):return self
        def __next__(self):raise RuntimeError('original Arrow read failed')
        def close(self):raise OSError('close also failed')
    cache=ArrowBatchCache(SimpleNamespace(read=lambda *a,**k:Broken()),bounds())
    with pytest.raises(RuntimeError,match='original Arrow') as error:
        cache.load(ArtifactRef('a'*64,1,'original','a'*64,MAPPED_ARROW_MEDIA))
    assert 'close also failed' in error.value.__notes__[0] and cache.batch is None


def test_all_six_v3_frontiers_trace_actual_durable_and_finite_material(tmp_path):
    from dataclasses import asdict
    from test_module_14_material_closure import store_fixture,put
    from test_runtime_v3_x import make_record
    from demiflow.execution.contracts.record_codec import encode_document
    from demiflow.execution.exchange.segments import seal_finite_blocks
    with store_fixture(tmp_path) as (run,store,_):
        b=store._bounds
        material=put(store,b'original target')
        record=replace(make_record({'value':1}),material_refs=(material,))
        leaf=put(store,encode_document(record,b), 'application/x-demiflow-record-v3')
        blocks=RecordBlocks(store,b,'p',check_stop=None,partitioned=False)
        finite,_=seal_finite_blocks(blocks)
        value=dict(schema='demiflow.worker-frontier.v3',nodes=[],splits=[],inputs=[],closed_inputs=[],closed_outputs=[])
        payload=dict(delivery_id='a'*64,producer_partition='p0',target_partition='p1',edge_id='b'*64,
            record_id='c'*64,sequence=1,route_epoch=0,route_sequence=1,ref=asdict(leaf))
        families=[{},dict(durable_deliveries={'a'*64:payload},emitted_eoi=[],
            metrics={'node':dict(rows_input=1,rows_output=1)},event_sequence=1,consumed_deliveries=[]),
            dict(finished_ports=[]),dict(memory_frontiers={}),
            dict(finite_reads={'edge':dict(seal_ref=asdict(finite),positions={})}),dict(fixed_key_batches=True)]
        for index,extra in enumerate(families):
            value.update(extra)
            root=put(store,json.dumps(value).encode(),'application/json')
            found=gc._Trace(run.journal,b,typed_roots=True).walk(roots=(root,))
            if index:
                assert {(leaf.store_id,leaf.digest),(material.store_id,material.digest)} <= found
            else:assert found=={(root.store_id,root.digest)}
            if index>=4:assert (finite.store_id,finite.digest) in found
        for bad in [dict(value,metrics={'node':dict(rows_input=1,rows_output=asdict(material))}),
                    dict(value,unknown=asdict(material)),
                    dict(value,durable_deliveries={'a'*64:dict(payload,ref=dict(asdict(leaf),digest='bad'))})]:
            root=put(store,json.dumps(bad).encode(),'application/json')
            with pytest.raises(DataflowError):gc._Trace(run.journal,b,typed_roots=True).walk(roots=(root,))
        blocks.close()


@pytest.mark.parametrize('tables',[False,True])
def test_both_location_resolvers_scan_complete_manifest_without_writes(tmp_path,monkeypatch,tables):
    from demiflow.execution.storage import artifacts
    from demiflow.lance import storage
    cache=tmp_path/'cache';monkeypatch.setenv('DEMIFLOW_LOCATION_CACHE',str(cache))
    monkeypatch.setattr(artifacts,'_LOCATION_INDEX_THRESHOLD',0)
    directory=tmp_path/'_demiflow';directory.mkdir()
    field='tables' if tables else 'files';suffix='.lance' if tables else ''
    path=directory/('lance_locations.json' if tables else 'artifact_locations.json')
    path.write_text('{"version":1,"'+field+'":{"a'+suffix+'":"old'+suffix+'"},"'+field+'":{"a'+suffix+'":"last'+suffix+'"}}')
    resolve=storage.resolve_local_uri if tables else artifacts.resolve_local_artifact
    assert resolve(tmp_path/('a'+suffix))==tmp_path/('last'+suffix)
    assert not cache.exists()
    path.write_text(path.read_text()+' garbage')
    with pytest.raises(ValueError):resolve(tmp_path/('a'+suffix))
    assert not cache.exists()


def test_explicit_location_build_reuses_rebuilds_and_preserves_unowned_files(tmp_path,monkeypatch):
    from demiflow.execution.storage import location_index as locations
    cache=tmp_path/'cache';monkeypatch.setenv('DEMIFLOW_LOCATION_CACHE',str(cache))
    monkeypatch.setattr(locations,'MAX_INDEX',2*1024**2)
    monkeypatch.setattr(locations,'MAX_CACHE',4*1024**2)
    path=tmp_path/'manifest';path.write_text('{"version":1,"files":{"a":"b"}}')
    first=locations.IndexedLocations(str(path),locations.identity(path.stat()))
    assert first.get('a',allow_index_build=True)=='b'
    def forbid(*a):pytest.fail('valid existing derivative was reparsed')
    with monkeypatch.context() as patch:
        patch.setattr(locations,'_records',forbid)
        second=locations.IndexedLocations(str(path),locations.identity(path.stat()))
        assert second.get('a')=='b' and second.get('missing') is None
    first.path.write_bytes(b'bad derivative');unowned=cache/'user.partial';unowned.write_bytes(b'keep')
    assert first.get('a')=='b' and first.path.read_bytes()==b'bad derivative'
    rebuilt=locations.IndexedLocations(str(path),locations.identity(path.stat()))
    assert rebuilt.get('a',allow_index_build=True)=='b' and unowned.read_bytes()==b'keep'
    assert rebuilt.path.read_bytes().startswith(b'SQLite format 3')


def test_forest_snapshot_keeps_historical_ascii_escape_and_charges_its_peak():
    from demiflow.execution.contracts.record_codec import admit_workspace,json_encoding_shape
    store=MemoryStore();seen=[];b=bounds()
    def frame(function,*a,**kw):
        if function is admit_workspace:seen.append(a[0])
        return function(*a,**kw)
    forest=SegmentForest(store,b,frame_call=frame)
    leaf=ArtifactRef('a'*64,1,store.store_id,'é'*512,RECORDS_MEDIA)
    forest.append(leaf,rows=1)
    ref=forest.seal();raw=store.values[ref.key]
    assert b'\\u00e9' in raw
    value=json.loads(raw);resident,size,_=json_encoding_shape(value,max_bytes=b.max_control_bytes)
    assert resident+6*size+512 in seen
    state=forest.snapshot_state();copy=SegmentForest(store,b,frame_call=frame);copy.restore_state(state)
    assert copy.snapshot_state()==state


def test_standalone_forest_admits_index_encoding_before_put():
    store=MemoryStore();b=bounds(max_resident_bytes=4096)
    forest=SegmentForest(store,b)
    forest.append(ArtifactRef('a'*64,1,store.store_id,'é'*512,RECORDS_MEDIA),rows=1)
    with pytest.raises(DataflowError,match='workspace|resident|memory'):
        forest.seal()
    assert store.puts==0 and forest.rows==1 and forest._sealed is None
