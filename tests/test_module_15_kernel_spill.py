"""Shared kernel disk admission on original SQL, files, and immutable scope.

The 06 loader double supplies a closed physical plan; the tests exercise real
14 staging files and 15 transactions. Real seal/worker transport is separate.
"""
from contextlib import contextmanager
from dataclasses import asdict, replace
import hashlib
import json
import time
from types import SimpleNamespace as NS

import pytest
from demiflow.execution.contracts.dataflow import ArtifactRef, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
from test_module_15_typed_closures import stored

@pytest.fixture
def original(tmp_path,monkeypatch):
    with stored(tmp_path) as (journal,store,bounds):
        from test_runtime_v3_d import make_graph, make_physical
        graph=make_graph('action',kinds=('terminal',))
        occurrence=graph.nodes[0].occurrence_id;work=identity('work');plan=identity('plan')
        binding=('allocation','boot',work,1,1)
        physical=make_physical('action',graph,store,partitions=('p',),bounds=bounds)
        stage=replace(physical.stages[0],stage_id='stage',kernel_spill_bytes={occurrence:100})
        physical=replace(physical,plan_id=plan,stages=(stage,),policy=replace(physical.policy,store_id=store.store_id))
        facts=dict(schema='demiflow.dataflow_seal.v4',run_id='run',action_id='action',plan_id=plan)
        journal.bind_source('fence','action-dataflow-sealed',facts)
        from demiflow.execution.seal import sealed_plans
        def load(directory,action_id,**kwargs):
            assert directory==journal.directory and action_id=='action'
            if 'bounds' in kwargs:
                assert kwargs['bounds'].max_resident_bytes <= bounds.max_resident_bytes
                assert kwargs['deadline'] > time.monotonic()
            return dict(physical=physical,facts=facts)
        monkeypatch.setattr(sealed_plans,'load_execution_plan',load)
        with journal.execution_guard('fence') as db:
            db.execute('CREATE TABLE IF NOT EXISTS runtime_worker_bindings '
                       '(allocation_id TEXT PRIMARY KEY,revision INTEGER NOT NULL,document TEXT NOT NULL)')
            db.execute('INSERT INTO runtime_worker_bindings(allocation_id,revision,document) VALUES (?,?,?)',('allocation',1,json.dumps(dict(
                action_id='action',boot_id='boot',fence='fence',work_id=work,assignment_epoch=1,
                partition_id='p',business_enabled=True,program_loading=False,
                kernel_scope_authority=dict(version=1,stage_id='stage')))))
        scope=make_kernel_spill_scope(dict(schema='demiflow.kernel_spill_scope.v1',run_id='run',action_id='action',
            plan_id=plan,plan_revision=1,allocation_id='allocation',boot_id='boot',work_id=work,
            assignment_epoch=1,stage_id='stage',occurrence_id=occurrence,kernel_spill_bytes=100),bounds=bounds)
        yield NS(journal=journal,fence='fence',store=store,bounds=bounds,binding=binding,scope=scope,physical=physical,base_charge=journal.budget_consumed('artifact_staging_bytes'))


def begin(f,operation,size,**kw):
    return f.journal.begin_dataflow_staging(f.fence,operation,f.store.store_id,(1,2),size,
        ceiling=f.bounds.max_spill_bytes,binding=f.binding,kernel_scope=kw.pop('kernel_scope',f.scope),**kw)


def usage(f):
    return f.journal.kernel_spill_usage(f.fence,kernel_scope=f.scope,bounds=f.bounds,deadline=time.monotonic()+5)


def settle(f,operation,raw):
    ref=ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),f.store.store_id,hashlib.sha256(raw).hexdigest(),'application/octet-stream')
    f.journal.prepare_dataflow_staging(f.fence,operation,ref,binding=f.binding,kernel_scope=f.scope)
    return ref,f.journal.settle_dataflow_staging(f.fence,operation,ref,binding=f.binding,kernel_scope=f.scope)


def test_inputs_and_algorithm_share_one_cap_and_unknown_operation(original):
    f=original
    begin(f,'input-1',60);begin(f,'input-2',30)
    before=usage(f)
    assert before['charged_bytes']==90 and before['unknown_bytes']==90
    with pytest.raises(ExecutionBudgetExceeded,match='kernel spill'):begin(f,'algorithm',11)
    assert usage(f)==before
    assert begin(f,'input-1',60)==60 and usage(f)==before
    with pytest.raises(RecoveryContractError,match='changed'):begin(f,'input-1',59)
    with pytest.raises(ExecutionBudgetExceeded):
        f.journal.grow_dataflow_staging(f.fence,'input-2',41,ceiling=f.bounds.max_spill_bytes,
            binding=f.binding,kernel_scope=f.scope)
    assert usage(f)==before
    assert f.journal.grow_dataflow_staging(f.fence,'input-2',40,ceiling=f.bounds.max_spill_bytes,
        binding=f.binding,kernel_scope=f.scope)==40
    assert usage(f)['charged_bytes']==100
    f.journal.settle_dataflow_staging(f.fence,'input-1',None,binding=f.binding,kernel_scope=f.scope)
    with pytest.raises(RecoveryContractError,match='reopened'):begin(f,'input-1',60)
    begin(f,'algorithm',60)
    assert usage(f)['charged_bytes']==100


def test_dedup_stable_charge_survives_until_actual_physical_refund(original):
    f=original
    begin(f,'one',60);ref,charged=settle(f,'one',b'x'*40)
    assert charged==40
    begin(f,'two',60);same,charged=settle(f,'two',b'x'*40)
    assert same==ref and charged==0
    assert usage(f)['stable_bytes']==usage(f)['charged_bytes']==40
    assert f.journal.budget_consumed('artifact_staging_bytes')==f.base_charge+40
    # The original collector's physical deletion transaction removes this row;
    # dropping a logical owner cannot alter it or restore kernel headroom.
    before=usage(f)
    with f.journal.execution_guard(f.fence) as db:
        db.execute('DELETE FROM artifact_owner WHERE store_id=? AND digest=?',(ref.store_id,ref.digest))
    assert usage(f)['charged_bytes']==before['charged_bytes']
    with f.journal.execution_guard(f.fence) as db:
        db.execute('DELETE FROM runtime_dataflow_objects WHERE store_id=? AND digest=?',(ref.store_id,ref.digest))
    assert usage(f)['charged_bytes']==0 and usage(f)['revision']>before['revision']


@pytest.mark.parametrize('change',[dict(kernel_spill_bytes=101),dict(stage_id='foreign'),
    dict(work_id='e'*64),dict(boot_id='foreign'),dict(plan_revision=2)])
def test_forged_scope_cannot_borrow_capacity(original,change):
    f=original;value=thaw_json(f.scope);value.pop('scope_id');value.update(change)
    scope=make_kernel_spill_scope(value,bounds=f.bounds)
    with pytest.raises(DataflowError):begin(f,'forged',1,kernel_scope=scope)
    assert usage(f)['charged_bytes']==0


def test_retry_cannot_drop_scope_and_global_cap_is_still_enforced(original):
    f=original;begin(f,'original',20)
    with pytest.raises(DataflowError):begin(f,'original',20,kernel_scope=None)
    with pytest.raises(DataflowError):
        f.journal.grow_dataflow_staging(f.fence,'original',21,ceiling=f.bounds.max_spill_bytes,binding=f.binding)
    before=usage(f)
    f.journal.reserve_budget(f.fence,'artifact_staging_bytes','other-kernel',
        f.bounds.max_spill_bytes-f.base_charge-20,f.bounds.max_spill_bytes)
    with pytest.raises(ExecutionBudgetExceeded):begin(f,'same-kernel',1)
    assert usage(f)['charged_bytes']==20
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        f.journal.kernel_spill_usage(f.fence,kernel_scope=f.scope,bounds=f.bounds,deadline=time.monotonic()-1)
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
        f.journal.kernel_spill_usage(f.fence,kernel_scope=f.scope,bounds=replace(f.bounds,max_resident_bytes=1),deadline=time.monotonic()+5)


def test_retired_work_scope_does_not_grant_capture_or_business_io(original):
    f=original;begin(f,'old',20)
    with f.journal.execution_guard(f.fence) as db:
        db.execute("UPDATE runtime_worker_bindings SET document=json_set(document,'$.business_enabled',json('false'))")
    with pytest.raises(DataflowError,match='active work'):begin(f,'retired',1)
    assert usage(f)['charged_bytes']==20
    # Actual cleanup may retire its already admitted bytes without reopening it.
    f.journal.settle_dataflow_staging(f.fence,'old',None,binding=f.binding,kernel_scope=f.scope)
    assert usage(f)['charged_bytes']==0


def test_capture_acquires_original_material_before_old_owner_retires(original):
    f=original
    raw=b'shared-original-spill'
    ref=f.store.put(iter((raw,)),max_bytes=len(raw),media_type='application/octet-stream')
    begin(f,'scope-attribution',len(raw));same,charged=settle(f,'scope-attribution',raw)
    assert same==ref and charged==0  # Already charged original object, never a second debit.
    f.journal.retain_artifact_closure(f.fence,ref,owner='original-kernel',operation_id=identity('kernel-hold'),
        bounds=f.bounds,binding=f.binding)
    before=usage(f)
    assert before['charged_bytes']==len(raw) and before['capture_bytes']==0
    f.journal.retain_artifact_closure(f.fence,ref,owner='checkpoint-capture',operation_id=identity('capture-hold'),bounds=f.bounds)
    with f.journal.execution_guard(f.fence) as db:
        db.execute('INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent) VALUES (?,?,?,?,?)',
                   ('original-cut','action',1,'pending','{}'))
    f.journal.retain_artifact_closure(f.fence,ref,owner='checkpoint-capture',
        operation_id=identity(['pending-cut-hold-v1','action','checkpoint-capture','original-cut',None,asdict(ref)]),
        bounds=f.bounds,pending_commit_id='original-cut')
    taken=usage(f)
    assert taken['capture_bytes']==taken['stable_bytes']==taken['charged_bytes']==len(raw)
    assert taken['revision']>before['revision']
    f.journal.release_artifact_closure(f.fence,ref,owner='original-kernel',
        operation_id=identity('original-retire'),binding=f.binding)
    assert usage(f)['capture_bytes']==usage(f)['charged_bytes']==len(raw)
    assert b''.join(f.store.read(ref,max_bytes=len(raw)))==raw
    with pytest.raises(DataflowError,match='original recovery generation CAS'):
        f.journal.release_artifact_closure(f.fence,ref,owner='checkpoint-capture',operation_id=identity('capture-retire'))
    assert usage(f)['capture_bytes']==usage(f)['charged_bytes']==len(raw)


@contextmanager
def actual_view(f, *, fail_prepare=False):
    from demiflow.execution.storage.staging import apply_artifact_command
    # Only the transport is in-process; 14's dispatcher, physical files and
    # original 15 authority all execute. A production worker RPC is separate.
    action=f.store._journal._action
    class OriginalPort:
        failed=False
        def artifact(self,command):
            reply=apply_artifact_command(action,command,bounds=f.bounds,binding=f.binding)
            if fail_prepare and command.kind=='prepare_staging' and not self.failed:
                self.failed=True
                raise TimeoutError('original prepared reply lost')
            return reply
        def staging_status(self,operation_id,*,bounds,kernel_scope=None):
            return f.journal.dataflow_staging_owner(f.fence,operation_id,
                kernel_scope=kernel_scope,binding=f.binding,bounds=bounds)
        def kernel_spill_usage(self,*,kernel_scope,bounds,deadline):
            return f.journal.kernel_spill_usage(f.fence,kernel_scope=kernel_scope,bounds=bounds,deadline=deadline)
    parent=f.store.with_journal(OriginalPort());view=parent.for_kernel_spill(f.scope,bounds=f.bounds)
    try:yield view
    finally:view.close();parent.close()


def test_actual_m14_put_scratch_compete_and_release(original):
    f=original
    with actual_view(f) as store:
        with store.scratch(max_bytes=30,max_io_bytes=30,operation_id=identity('algorithm')) as scratch:
            scratch.append(b'a'*30)
            ref=store.put(iter((b'b'*60,)),max_bytes=60,media_type='application/octet-stream',operation_id=identity('input-1'))
            assert store.spill_usage(bounds=f.bounds,deadline=time.monotonic()+5)['charged_bytes']==90
            with pytest.raises(ExecutionBudgetExceeded):
                store.put(iter((b'c'*11,)),max_bytes=11,media_type='application/octet-stream',operation_id=identity('input-2'))
            assert scratch.read_at(0,30)==b'a'*30
        assert usage(f)['charged_bytes']==60 and usage(f)['staging_bytes']==0
        assert b''.join(store.read(ref,max_bytes=60))==b'b'*60


def test_actual_m14_unknown_prepare_retries_original_operation_and_content(original):
    f=original;operation=identity('unknown-input')
    with actual_view(f,fail_prepare=True) as store:
        with pytest.raises(TimeoutError,match='prepared reply lost'):
            store.put(iter((b'x'*60,)),max_bytes=60,media_type='application/octet-stream',operation_id=operation)
        before=usage(f)
        assert before['charged_bytes']==before['unknown_bytes']==60
        with pytest.raises(DataflowError,match='immutable content'):
            store.put(iter((b'y'*60,)),max_bytes=60,media_type='application/octet-stream',operation_id=operation)
        assert usage(f)==before
        ref=store.put(iter((b'x'*60,)),max_bytes=60,media_type='application/octet-stream',operation_id=operation)
        assert usage(f)['charged_bytes']==60 and usage(f)['unknown_bytes']==0
        assert store.put(iter((b'x'*60,)),max_bytes=60,media_type='application/octet-stream',operation_id=operation)==ref
        with f.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_dataflow_staging WHERE kernel_scope_id=?',
                              (f.scope['scope_id'],)).fetchone()==(1,)
        assert b''.join(store.read(ref,max_bytes=60))==b'x'*60


def test_concurrent_inputs_cannot_each_spend_the_same_headroom(original):
    from concurrent.futures import ThreadPoolExecutor
    f=original
    def accept(operation):
        try:return begin(f,operation,60)
        except ExecutionBudgetExceeded:return 'full'
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(accept,('input-a','input-b')))
    assert sorted(results,key=str)==[60,'full']
    assert usage(f)['charged_bytes']==60


@pytest.mark.parametrize('authority',[None,dict(version=1,stage_id='different-stage')])
def test_scope_needs_original_registered_stage_even_with_same_partition(original,authority):
    f=original
    with f.journal.execution_guard(f.fence) as db:
        row=json.loads(db.execute('SELECT document FROM runtime_worker_bindings').fetchone()[0])
        if authority is None:row.pop('kernel_scope_authority')
        else:row['kernel_scope_authority']=authority
        db.execute('UPDATE runtime_worker_bindings SET document=?',(json.dumps(row),))
    with pytest.raises(DataflowError,match='original stage or action'):begin(f,'foreign-stage',1)
    assert usage(f)['charged_bytes']==0


def test_registered_capture_can_save_old_work_without_reopening_business(original):
    f=original
    from demiflow.execution.contracts.local_boundary import checkpoint_logical_unit_id,checkpoint_capture_key
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    unit=checkpoint_logical_unit_id(plan_revision=1,stage_id='stage',partition_id='p')
    root=dict(schema='demiflow.checkpoint_storage.v2',run_id='run',action_id='action',attempt=1,fence=f.fence,
        cut_id=identity('capture-cut'),plan_id=f.physical.plan_id,plan_revision=1,physical_digest=f.physical.plan_id,
        reserved_bytes=None,logical_units=[dict(unit_id=unit,stage_id='stage',partition_id='p')])
    cut=f.journal.register_checkpoint_storage(f.fence,binding=root,bounds=f.bounds)
    capture_id=checkpoint_capture_key(cut,plan_revision=1,stage_id='stage',partition_id='p')
    work=PartitionWork('demiflow.partition_work.v1',f.scope['work_id'],'stage','p',(),())
    capture=dict(schema='demiflow.checkpoint_capture.v1',cut_key=cut,cut_id=root['cut_id'],unit_id=unit,
        plan_revision=1,role='business',request_digest=identity('capture-request'),works=[dict(
            work_id=work.work_id,work_digest=wire_digest(work,'PartitionWork',f.bounds),
            allocation_id=f.binding[0],boot_id=f.binding[1],assignment_epoch=1,allocation_scope_id=None)],
        completed=[],gap=None)
    f.journal.register_checkpoint_capture(f.fence,cut_key=cut,capture_key=capture_id,binding=capture,bounds=f.bounds)
    purpose=dict(action_id='action',checkpoint_id=root['cut_id'],checkpoint_capture_id=capture_id,
        allocation_scope_id=None,bounds=f.bounds)
    with f.journal.execution_guard(f.fence) as db:
        db.execute("UPDATE runtime_worker_bindings SET document=json_set(document,'$.business_enabled',json('false'))")
    assert begin(f,'original-capture',60,checkpoint=purpose)==60
    before=usage(f)
    assert before['capture_bytes']==before['unknown_bytes']==before['charged_bytes']==60
    with pytest.raises(ExecutionBudgetExceeded):begin(f,'another-capture',41,checkpoint=purpose)
    with pytest.raises(DataflowError):begin(f,'business',1)
    assert usage(f)==before
    f.journal.close_checkpoint_storage(f.fence,cut_key=cut,bounds=f.bounds)
    with pytest.raises(DataflowError):begin(f,'after-close',1,checkpoint=purpose)
    f.journal.settle_dataflow_staging(f.fence,'original-capture',None,binding=f.binding,
        checkpoint=purpose,kernel_scope=f.scope)
    assert usage(f)['charged_bytes']==0


def test_reopened_journal_preserves_unknown_charge_and_new_fence_cannot_revive_worker(original):
    from demiflow.execution.journal.run_journal import RunJournal
    f=original;begin(f,'unknown-before-reopen',60)
    before=usage(f)
    f.journal=RunJournal(f.journal.directory)
    assert usage(f)==before
    assert begin(f,'unknown-before-reopen',60)==60 and usage(f)==before
    f.journal.claim_execution(f.journal.recovery_identity(),'next-fence')
    from demiflow.errors import ExecutionConflict
    with pytest.raises(ExecutionConflict,match='fence|owner|lease'):
        usage(f)
    f.fence='next-fence'
    with pytest.raises(DataflowError,match='earlier original run owner'):
        begin(f,'stale-worker',1)


def worker_artifact_case(original, *, actual_client):
    """v12 transport contract into real 15/14; 06 and read transport doubled."""
    from demiflow.execution.journal.dataflow_authority import DriverJournalService
    from demiflow.execution.contracts.dataflow import WorkerLease,PartitionWork
    from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
    from demiflow.execution.worker.runtime import WorkerJournalClient
    f=original;action=f.store._journal._action;action.context.attempt=1
    service=DriverJournalService(action,store=f.store,bounds=f.bounds)
    lease=WorkerLease('allocation','boot','stage',('p',),'host','endpoint',
        ArtifactRef('a'*64,1,f.store.store_id,'a'*64,'application/octet-stream'),int(time.time()*1000)+60000)
    work=PartitionWork('demiflow.partition_work.v1',f.scope['work_id'],'stage','p',(),())
    service.register_worker(lease,(f.scope['occurrence_id'],),work=work,assignment_epoch=1)
    seen=[]
    class Channel:
        def request(self,event,*,deadline_ms):
            seen.append(event)
            return service.dispatch_reply(event)
    client=WorkerJournalClient(transport=Channel(),lease=lease,bounds=f.bounds,action_id='action')
    client._grant_doc=dict(run_id='run',attempt=1,fence=f.fence,scope_id=runtime_scope_id(f.physical.plan_id,1),
        controller_epoch=1,plan_revision=1)
    client._grant_assignment=NS(plan_id=f.physical.plan_id,plan_revision=1,stages=f.physical.stages,
        lease=lease,physical_binding=None)
    bound=client.bind_work(work,assignment_epoch=1)
    class QueryTransport:
        def artifact(self,command):
            if actual_client:
                return bound.artifact(command)
            # Only the missing 09 producer is doubled. Exact public v12 DTO,
            # identity codec, 15 dispatch and 14 staging stay production.
            from demiflow.execution.contracts.dataflow import WorkerEvent,ArtifactReply
            from demiflow.execution.contracts.dataflow_codec import worker_rpc_id
            payload={name:thaw_json(getattr(command,name)) for name in (
                'operation_id','kind','owner','size_bytes','allocation_scope_id','scope_proposal',
                'transfer_operation_id','checkpoint_id','checkpoint_capture_id','kernel_scope')}
            payload['ref']=asdict(command.ref) if command.ref is not None else None
            operation=worker_rpc_id(run_id='run',action_id='action',attempt=1,fence=f.fence,
                allocation_id=lease.allocation_id,boot_id=lease.boot_id,work_id=work.work_id,
                assignment_epoch=1,kind='artifact',payload=payload)
            event=WorkerEvent('demiflow.dataflow_event.v4','artifact',operation,'run',1,f.fence,
                lease.allocation_id,lease.boot_id,1,runtime_scope_id(f.physical.plan_id,1),1,None,
                payload,work.work_id,1)
            seen.append(event)
            reply=service.dispatch_reply(event)
            if reply.status!='ok':
                raise DataflowError(reply.error_code,'Original artifact dispatch rejected the contract')
            value=thaw_json(reply.payload)
            return ArtifactReply(value['operation_id'],value['present'],value['charged_bytes'])
        def staging_status(self,operation_id,*,bounds,kernel_scope=None):
            return f.journal.dataflow_staging_owner(f.fence,operation_id,
                kernel_scope=kernel_scope,binding=f.binding,bounds=bounds)
        def kernel_spill_usage(self,*,kernel_scope,bounds,deadline):
            return f.journal.kernel_spill_usage(f.fence,kernel_scope=kernel_scope,bounds=bounds,deadline=deadline)
    parent=f.store.with_journal(QueryTransport());view=parent.for_kernel_spill(f.scope,bounds=f.bounds)
    try:
        ref=view.put(iter((b'worker-spill',)),max_bytes=12,media_type='application/octet-stream',
            operation_id=identity('worker-operation'))
        assert b''.join(f.store.read(ref,max_bytes=12))==b'worker-spill'
        assert usage(f)['charged_bytes']==12
        writes=[e for e in seen if e.kind=='artifact']
        assert {e.payload['kind'] for e in writes} >= {'begin_staging','prepare_staging','settle_staging'}
        assert all(thaw_json(e.payload['kernel_scope'])==thaw_json(f.scope) for e in writes)
    finally:
        view.close();parent.close();service.close(deadline_ms=1000)


def test_kernel_spill_artifact_contract_to_actual_dispatch(original):
    worker_artifact_case(original,actual_client=False)
