"""Timed compute batches, fixed WriteOp batches and original effect membership.

WriteOp uses the common batch_rows declaration. The old save_lance private
flush_interval is retired; its write cases prove early fixed-batch visibility,
not an elapsed-time flush promise. Ordinary/model timer cases remain separate.
"""
from contextlib import nullcontext
import json
import time
import os
from pathlib import Path
import subprocess
import sys
import pytest
import pyarrow as pa
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.lance.model import LanceWriteSpec
from runtime_v3_recovery_scenarios import _http_fixture, _provider


@pytest.mark.parametrize('kind',['batch','write','embedding'])
def test_first_batch_reaches_downstream_before_slow_source_eoi(tmp_path,kind,monkeypatch):
    seen=tmp_path/'seen';source_eoi=tmp_path/'eoi';ready=tmp_path/'downstream-ready'
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    original_start=DataflowExecution.start
    def started(execution):
        original_start(execution)
        ready.write_text('physical endpoints activated')
    monkeypatch.setattr(DataflowExecution,'start',started)
    def source():
        until=time.monotonic()+15
        while not ready.exists() and time.monotonic()<until:time.sleep(.01)
        assert ready.exists(), 'physical endpoints never activated'
        yield {'id':'a','value':1,'text':'one'}
        until=time.monotonic()+4
        while not seen.exists() and time.monotonic()<until:time.sleep(.01)
        source_eoi.write_text('ended')
        yield {'id':'b','value':2,'text':'two'}
    class Observe:
        def __call__(self,row):
            if not seen.exists():seen.write_text(json.dumps({'source_eoi':source_eoi.exists()}))
            return row
    with (_http_fixture(tmp_path) if kind=='embedding' else nullcontext(([],None))) as (requests,url):
        with RunContext.start(tmp_path/'run',limits={'timeout_s':60,
                **({'max_row_bytes':262144,'max_batch_bytes':524288} if kind=='write' else {})},
                execution=ExecutionConfig(batch_rows=1) if kind=='write' else None),_provider(os.environ.get('DF_BATCH_PROVIDER','local')):
            ds=data.from_iter(source)
            if kind=='batch':ds=ds.map_batches(lambda rows:rows,batch_format='rows',batch_size=8,flush_interval=.04)
            elif kind=='write':ds=ds.write(LanceWriteSpec(str(tmp_path/'out.lance'),
                schema=pa.schema([('id',pa.string()),('value',pa.int64())]),mode='create'),
                mode='create',commit_scope='batch',output_ref='ref')
            else:
                from demiflow.embeddings import EmbeddingModel
                ds=ds.map_embeddings(model=EmbeddingModel('fixture','v1',3,url+'/v1'),inputs={'text':'text'},
                    batch_size=8,concurrency=1,flush_interval=.04,max_requests=3)
            rows=ds.map(Observe,concurrency=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert [row['id'] for row in rows]==['a','b']
        assert json.loads(seen.read_text())=={'source_eoi':False}
        if kind=='embedding':assert [len(request['body']['input']) for request in requests]==[1,1]
        if kind=='write':assert [row['ref']['version'] for row in rows]==[1,2]


TIMED_CHILD=r'''
import json,os,sys,time
from pathlib import Path
import pyarrow as pa
from demiflow import data
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.contracts.recovery_contract import RunRef
from runtime_v3_recovery_scenarios import _native_calls
root=Path(sys.argv[1]);mode=sys.argv[2];kind=sys.argv[3]
os.environ['DF_BATCH_TIMING_MODE']=mode
ready=root/'ready'
if ready.exists():ready.unlink()
def slow(row):
    if row['id']=='a':
        deadline=time.monotonic()+20
        while not ready.exists() and time.monotonic()<deadline:time.sleep(.01)
        assert ready.exists()
    elif os.environ['DF_BATCH_TIMING_MODE']=='crash':time.sleep(1.2)
    if kind != 'embedding' and os.environ['DF_BATCH_TIMING_MODE']=='resume_drift':
        return {**row,'value':99,'text':'changed'}
    return row
class Slow:
    def __call__(self,row):return slow(row)
from demiflow.execution.action_driver.dataflow import DataflowExecution
original_start=DataflowExecution.start
def started(execution):
    original_start(execution)
    ready.write_text('physical endpoints activated')
DataflowExecution.start=started
class Observe:
    def __call__(self,row):return row
run_holder=[]
if kind=='timer' and mode=='resume':
    from demiflow.execution.kernels.operator import OperatorKernel
    original_apply=OperatorKernel._apply_image
    def restored(kernel,image):
        original_apply(kernel,image)
        if kernel._spec.kind=='MapBatchesOp' and image.get('batch'):
            (root/'restored-timer.json').write_text(json.dumps({
                'saved_ms':image['batch_remaining_ms'],
                'remaining_ms':kernel._batch_deadline-kernel._services.clock_ms(),
                'ordinal':kernel._batch_ordinal,'rows':len(kernel._batch)}))
    OperatorKernel._apply_image=restored
if mode=='crash':
    if kind in {'write','timer'}:
        from demiflow.execution.checkpoint import commit
        def fault(name,cid):
            if name!=('after_checkpoint_committed' if kind=='timer' else 'after_acked'):return
            run=run_holder[0];fact=run.journal.execution_commit(cid)
            if kind=='timer':
                if fact['action_id']!='action-1':return
                from demiflow.execution.contracts import state_codec
                images=[]
                for path in (run.directory/'.dataflow-store').rglob('*'):
                    if not path.is_file() or path.stat().st_size>run.limits['max_state_bytes']:continue
                    raw=path.read_bytes()
                    if b'"batch_remaining_ms"' not in raw:continue
                    try:image=state_codec.loads(raw,max_bytes=run.limits['max_state_bytes'])
                    except Exception:continue
                    if image.get('kind')=='MapBatchesOp' and image.get('batch'):
                        images.append({'remaining':image['batch_remaining_ms'],'rows':len(image['batch']),'ordinal':image['batch_ordinal']})
                (root/'boundary.json').write_text(json.dumps({'images':images,'commit_id':cid,'fence':run.fence}))
                os._exit(77)
            with run.journal._connection() as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_commit_scopes'").fetchone():return
                row=db.execute('SELECT declaration FROM runtime_commit_scopes WHERE scope_id=?',(fact['action_id'],)).fetchone()
            if not row or json.loads(row[0]).get('schema')!='demiflow.write.v1':return
            declaration=json.loads(row[0])
            (root/'boundary.json').write_text(json.dumps({'record_count':declaration['batch']['rows'],
                'commit_id':cid,'fence':run.fence}))
            os._exit(77)
        commit.fault_point=fault
    else:
        from demiflow.embeddings.runtime import EmbeddingActor
        import asyncio, threading
        received = threading.Event()
        original=EmbeddingActor._exchange
        async def response(actor,*args,**kwargs):
            result=await original(actor,*args,**kwargs)
            received.set()
            # A paid response is held at its actual consumer. Only a real ACK
            # of the original pending input authorizes this fault boundary.
            while True: await asyncio.sleep(.01)
        EmbeddingActor._exchange=response
        from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
        from demiflow.execution.contracts import state_codec
        from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE
        original_commit = DataflowCheckpointCoordinator.commit
        def committed(coordinator,*args,**kwargs):
            image = original_commit(coordinator,*args,**kwargs)
            pending=[]
            for contribution in image.contributions:
                for ref in contribution.operator_states.values():
                    if ref.media_type == IMAGE_MEDIA_TYPE:
                        maximum=coordinator._physical.bounds.max_state_bytes
                        state=state_codec.loads(b''.join(coordinator._store.read(ref,max_bytes=maximum)),max_bytes=maximum)
                        if state.get('kind') == 'embedding':
                            pending.extend(state['inflight_calls'])
            if received.is_set() and pending:
                run=run_holder[0]
                assert run.journal.execution_commit(image.commit_id)['status']=='acked'
                assert len(pending)==1 and len(pending[0]['input'])==1
                assert pending[0]['input'][0].inline['id']=='a'
                (root/'boundary.json').write_text(json.dumps({'native':_native_calls(run.journal),
                    'fence':run.fence,'commit_id':image.commit_id,'scope':pending[0]['scope'],
                    'members':[item.record_id for item in pending[0]['input']]}))
                os._exit(77)
            return image
        DataflowCheckpointCoordinator.commit=committed
if kind=='embedding' and mode=='resume_drift':
    # The ACK already fixed A, so upstream user code is correctly not rerun.
    # Fault the live restored request at the original membership guard, without
    # editing history or its input identity, then prove no second HTTP escapes.
    from demiflow.execution.kernels.operator import OperatorKernel
    from demiflow.execution.contracts.record_codec import row_bytes
    from dataclasses import replace
    original_apply=OperatorKernel._apply_image
    def changed(kernel,image):
        if kernel._spec.kind=='embedding' and image.get('inflight_calls'):
            image=dict(image)
            changed_calls=[]
            for item in image['inflight_calls']:
                records=[]
                for record in item['input']:
                    value={**record.inline,'value':99,'text':'changed'}
                    records.append(replace(record,inline=value,
                        encoded_bytes=row_bytes(value,max_bytes=kernel._services.bounds.max_row_bytes)))
                changed_calls.append({**item,'input':tuple(records)})
            image['inflight_calls']=changed_calls
            (root/'changed-live-input.json').write_text(json.dumps({
                'scope':changed_calls[0]['scope'],
                'members':[record.record_id for record in changed_calls[0]['input']]}))
        return original_apply(kernel,image)
    OperatorKernel._apply_image=changed
directory=root/'run'
prior=RunJournal(directory).recovery_identity() if directory.exists() else None
context=RunContext.resume(RunRef(str(directory),prior['run_id'])) if prior else RunContext.start(directory,
    limits={'timeout_s':60,'max_row_bytes':262144,'max_batch_bytes':524288,'max_requests':3,'checkpoint_rows':1 if kind in {'timer','embedding'} else 64,
            **({'checkpoint_interval_ms':100} if kind=='embedding' else {})},
    execution=ExecutionConfig(batch_rows=1) if kind=='write' else None)
with context as run,_local_execution(workers=8,**({'worker_mode':os.environ['DF_BATCH_TIMER_WORKER']}
        if 'DF_BATCH_TIMER_WORKER' in os.environ else {'worker_mode':'thread'} if kind=='embedding' else {})):
    run_holder.append(run)
    ds=data.from_items([{'id':'a','value':1,'text':'one'},{'id':'b','value':2,'text':'two'}]).map(slow if kind=='embedding' else Slow,concurrency=1)
    if kind=='write':
        ds=ds.write(LanceWriteSpec(str(root/'table.lance'),
            schema=pa.schema([('id',pa.string()),('value',pa.int64())]),mode='create'),
            mode='create',commit_scope='batch',output_ref='ref')
    elif kind=='timer':ds=ds.map_batches(lambda rows:rows,batch_format='rows',batch_size=2,flush_interval=30)
    else:
        from demiflow.embeddings import EmbeddingModel
        ds=ds.map_embeddings(model=EmbeddingModel('fixture','v1',3,sys.argv[4]),inputs={'text':'text'},
            batch_size=8,concurrency=1,flush_interval=.04,max_requests=3)
    rows=ds.map(Observe,concurrency=1).take_all(max_rows=128, max_bytes=65536)
    result={'rows':rows,'attempt':run.attempt,'fence':run.fence,'native':_native_calls(run.journal)}
    with run.journal._connection() as db:
        result['memberships']=[json.loads(raw) for raw, in db.execute('SELECT document FROM runtime_sources')
            if json.loads(raw).get('schema')=='demiflow.native_batch_membership.v1']
        result['budgets']=dict(db.execute('SELECT name,consumed FROM runtime_budgets'))
(root/'result.json').write_text(json.dumps(result))
'''


@pytest.mark.parametrize('kind',['write','embedding'])
def test_native_confirm_before_parent_cut_recovers_original_batch_membership(tmp_path,kind):
    worktree=Path(__file__).resolve().parents[1]
    def child(mode,url):
        env=dict(os.environ,PYTHONPATH=str(worktree)+':'+str(worktree/'tests'),PYTHONDONTWRITEBYTECODE='1',
            DEMIFLOW_RESOURCE_ROOT=str(tmp_path/'resources'), DEMIFLOW_RESOURCE_HOME=str(tmp_path/'resource-home'))
        return subprocess.run([sys.executable,'-B','-c',TIMED_CHILD,str(tmp_path),mode,kind,url],
            cwd=worktree,env=env,capture_output=True,text=True,timeout=90)
    with (_http_fixture(tmp_path) if kind=='embedding' else nullcontext(([],''))) as (requests,url):
        first=child('crash',url+'/v1')
        assert first.returncode==77,first.stderr
        before=json.loads((tmp_path/'boundary.json').read_text())
        if kind=='write':assert before['record_count']==1
        else:
            assert len(requests)==1 and len(requests[0]['body']['input'])==1
            assert before['native']['confirmed']==0 and before['native']['requests_consumed']==1
        second=child('resume',url+'/v1')
        assert second.returncode==0,second.stderr
        result=json.loads((tmp_path/'result.json').read_text())
        assert result['attempt']==2 and result['fence']!=before['fence']
        assert [row['id'] for row in result['rows']]==['a','b']
        assert sorted(len(fact['members']) for fact in result['memberships'])==[1,1]
        assert result['budgets']['native_batch_count']==2
        if kind=='write':assert [row['ref']['version'] for row in result['rows']]==[1,2]
        else:
            assert len(requests)==3 and [len(item['body']['input']) for item in requests]==[1,1,1]
            assert result['native']['confirmed']==0 and result['native']['requests_consumed']==3
            assert all(row['embedding']==[1.,0.,0.] for row in result['rows'])


@pytest.mark.parametrize('kind',['write','embedding'])
def test_recovery_rejects_changed_native_batch_payload_before_another_effect(tmp_path,kind):
    worktree=Path(__file__).resolve().parents[1]
    def child(mode,url):
        env=dict(os.environ,PYTHONPATH=str(worktree)+':'+str(worktree/'tests'),PYTHONDONTWRITEBYTECODE='1',
            DEMIFLOW_RESOURCE_ROOT=str(tmp_path/'resources'), DEMIFLOW_RESOURCE_HOME=str(tmp_path/'resource-home'))
        return subprocess.run([sys.executable,'-B','-c',TIMED_CHILD,str(tmp_path),mode,kind,url],
            cwd=worktree,env=env,capture_output=True,text=True,timeout=90)
    with (_http_fixture(tmp_path) if kind=='embedding' else nullcontext(([],''))) as (requests,url):
        first=child('crash',url+'/v1');assert first.returncode==77,first.stderr
        second=child('resume_drift',url+'/v1')
        expected = ('Fixed source binding differs' if kind=='embedding' else
                    'changed original record membership or payload')
        assert second.returncode!=0 and expected in second.stderr,second.stderr
        if kind=='embedding':
            before=json.loads((tmp_path/'boundary.json').read_text())
            changed=json.loads((tmp_path/'changed-live-input.json').read_text())
            assert changed=={key:before[key] for key in ('scope','members')}
            assert len(requests)==1
        else:
            import lance
            table=lance.dataset(str(tmp_path/'table.lance'))
            assert table.version==1 and table.to_table().to_pylist()==[{'id':'a','value':1}]


@pytest.mark.parametrize('worker_mode',['thread','process'])
def test_real_cut_stores_relative_batch_timer_and_restores_pending_rows(tmp_path,worker_mode):
    worktree=Path(__file__).resolve().parents[1]
    def child(mode):
        env=dict(os.environ,PYTHONPATH=str(worktree)+':'+str(worktree/'tests'),PYTHONDONTWRITEBYTECODE='1',
                 DF_BATCH_TIMER_WORKER=worker_mode)
        return subprocess.run([sys.executable,'-B','-c',TIMED_CHILD,str(tmp_path),mode,'timer',''],
            cwd=worktree,env=env,capture_output=True,text=True,timeout=90)
    first=child('crash');assert first.returncode==77,first.stderr
    before=json.loads((tmp_path/'boundary.json').read_text())
    assert before['images'] and all(0<=image['remaining']<=30000 and image['rows']==1 for image in before['images'])
    # Downtime is not charged against the saved active-work waiting interval.
    time.sleep(.15)
    second=child('resume');assert second.returncode==0,second.stderr
    if worker_mode=='thread':
        # The read-only seam observes the same original restore in the new
        # driver process. Spawned worker isolation is independently exercised
        # by the process case, where a driver monkeypatch intentionally cannot
        # instrument the worker's module globals.
        restored=json.loads((tmp_path/'restored-timer.json').read_text())
        assert restored['rows']==1 and restored['ordinal']==0
        assert 0 <= restored['saved_ms']-restored['remaining_ms'] < 100
    result=json.loads((tmp_path/'result.json').read_text())
    assert result['memberships']==[] and result['budgets'].get('native_batch_count',0)==0
    assert result['attempt']==2 and result['fence']!=before['fence']
    assert [row['id'] for row in result['rows']]==['a','b']
