"""Public owner ports preserve original transactions, holds and missing facts."""
from types import SimpleNamespace
from dataclasses import asdict,replace
import json
import time
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.journal import recovery_generations as generations
from test_module_15_typed_closures import stored,put,hold
from test_module_15_request_lifecycle import _service


class Ingress:
    def __init__(self,budget,action='action-1'):
        self.action_id=action;self.budget=budget;self.events={}
    def claim_event(self,event,*,size,lane,coexisting=()):
        hold=self.events.get(id(event))
        if hold is None:return None
        if not self.budget.transfer(hold,lane=lane,size=size,coexisting=coexisting):return False
        del self.events[id(event)]
        return hold
    def discard_event(self,event):
        held=self.events.pop(id(event),None)
        if held is not None:held.release()


def test_control_ingress_same_action_budget_and_actual_exit_with_unread_reply(tmp_path):
    from demiflow.execution.contracts.dataflow import WorkerEvent
    service,journal=_service(tmp_path)
    budget=ControlBudget(capacity_bytes=128<<20,completion_bytes=32<<20)
    service.bind_control_budget(budget);ingress=Ingress(budget)
    event=WorkerEvent('demiflow.dataflow_event.v3','check_grant','a'*64,'run',1,'fence','a','boot-a',0,'scope',1,None,{})
    try:
        with pytest.raises(DataflowError):service.bind_control_ingress(Ingress(budget,'foreign'))
        with pytest.raises(DataflowError):service.bind_control_ingress(Ingress(ControlBudget(capacity_bytes=128<<20,completion_bytes=32<<20)))
        service.bind_control_ingress(ingress);service.bind_control_ingress(ingress)
        with pytest.raises(DataflowError):service.bind_control_ingress(Ingress(budget))
        with pytest.raises(DataflowError,match='ingress'):service.submit(event) # No ingress hold: no fallback acquire.
        original=budget.acquire(('ingress','original'),65536)
        ingress.events[id(event)]=original
        assert service.submit(event)
        with service._queue.all_tasks_done:
            assert service._queue.all_tasks_done.wait_for(lambda:service._queue.unfinished_tasks==0,timeout=2)
        assert service._control_holds[event.operation_id] is original and not ingress.events
        service.close(deadline_ms=1000)
        with pytest.raises(DataflowError):service.unbind_control_ingress(ingress)
        assert service._control_ingress is ingress and not original.released
        for reply in service.poll_replies(max_replies=8):service.acknowledge_reply(reply)
        service.unbind_control_ingress(ingress);service.unbind_control_ingress(ingress)
        assert original.released and not any(budget.usage().values())
    finally:service.close(deadline_ms=1000)


def generation(journal,store,bounds):
    ref=put(store,b'original generation');op=hold(journal,ref,bounds,'generation')
    with journal.execution_guard('fence') as db:
        generations.migrate(db)
        db.execute('UPDATE runtime_actions SET recovery_commit_id=?,recovery_revision=1 WHERE action_id=?',('c'*64,'action'))
        db.execute("INSERT INTO runtime_commits(commit_id,action_id,sequence,status,intent,prepared,recovery_generation_revision,recovery_roots_digest) VALUES (?, 'action',1,'acked','{}','{}',1,?)",('c'*64,identity([dict(role='material',reference=asdict(ref))])))
        db.execute("UPDATE runtime_artifact_closures SET recovery_role='material',recovery_action_id='action',recovery_commit_id=? WHERE operation_id=?",('c'*64,op))
    return op


def test_generation_digest_reads_remaining_bounds_and_same_deadline(tmp_path):
    with stored(tmp_path) as (journal,store,bounds):
        generation(journal,store,bounds)
        assert journal.recovery_generation('action',bounds=bounds,deadline=time.monotonic()+3)['revision']==1
        with pytest.raises(DataflowError,match='bounds'):
            journal.recovery_generation('action',bounds=replace(bounds,max_control_bytes=32),deadline=time.monotonic()+3)
        with pytest.raises(DataflowError,match='deadline'):
            journal.recovery_generation('action',bounds=bounds,deadline=time.monotonic()-1)
        with pytest.raises(DataflowError):journal.recovery_generation('missing',bounds=object())


def test_publication_gate_is_readonly_and_checks_open_original_action(tmp_path):
    from demiflow.execution.contracts.local_boundary import checkpoint_storage_key,checkpoint_logical_unit_id
    with stored(tmp_path) as (journal,store,bounds):
        root=dict(schema='demiflow.checkpoint_storage.v2',run_id='run',action_id='action',attempt=1,
            fence='fence',cut_id='a'*64,plan_id='b'*64,plan_revision=0,physical_digest='c'*64,reserved_bytes=None,
            logical_units=[dict(stage_id='stage',partition_id='partition',
                unit_id=checkpoint_logical_unit_id(plan_revision=0,stage_id='stage',partition_id='partition'))])
        key=checkpoint_storage_key('action',root['cut_id'])
        # Seed the original persisted registration; exercise the read gate with
        # current public store/context fixtures instead of a removed runner API.
        with journal.execution_guard('fence') as db:
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_cut_key) VALUES (?,?,?)',
                       (key,json.dumps(root),key))
        before=journal.path.read_bytes()
        journal.validate_checkpoint_publication('fence',action_id='action',cut_key=key,bounds=bounds)
        assert journal.path.read_bytes()==before
        with pytest.raises(DataflowError):journal.validate_checkpoint_publication('fence',action_id='foreign',cut_key=key,bounds=bounds)
        journal.close_checkpoint_storage('fence',cut_key=key,bounds=bounds)
        with pytest.raises(DataflowError,match='closed'):journal.validate_checkpoint_publication('fence',action_id='action',cut_key=key,bounds=bounds)


def test_gc_gate_rechecks_generation_and_real_pause_not_a_saved_approval(tmp_path):
    from demiflow.execution.journal import checkpoint_gc as gc
    with stored(tmp_path) as (journal,store,bounds):
        generation(journal,store,bounds)
        pause=identity('pause')
        purpose=dict(schema=gc._SCHEMA,action_id='action',pause_id=pause,fence='fence',closed=False,
            expected_revision=1,confirmed_commit_id='c'*64,driver=None,bindings=[])
        with journal.execution_guard('fence') as db:
            gc.migrate(db)
            db.execute('INSERT INTO runtime_sources(action_id,document) VALUES (?,?)',(gc.pause_key('action',pause),json.dumps(purpose)))
        with pytest.raises(DataflowError,match='actual storage lease'):
            journal.require_checkpoint_gc_ready('fence',action_id='action',pause_id=pause,bounds=bounds)
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',(json.dumps(dict(purpose,closed=True)),gc.pause_key('action',pause)))
        with pytest.raises(DataflowError,match='no longer open'):
            journal.require_checkpoint_gc_ready('fence',action_id='action',pause_id=pause,bounds=bounds,staging=True)


def test_retired_object_public_check_same_snapshot_and_no_refund(tmp_path,monkeypatch):
    from demiflow.execution.journal import checkpoint_gc as gc
    with stored(tmp_path) as (journal,store,bounds):
        generation(journal,store,bounds)
        with journal.execution_guard('fence') as db:
            db.execute('UPDATE runtime_commits SET prepared=?',(json.dumps(dict(state={},sinks={})),))
        ref=put(store,b'original retired P body')
        pause='a'*64
        # Original committed generation and original charged allocation. The
        # production pause registration's sealed-plan check is tested elsewhere.
        purpose=dict(schema='demiflow.checkpoint_storage_pause.v1',action_id='action',pause_id=pause,
            fence='fence',attempt=1,expected_revision=1,confirmed_commit_id='c'*64,
            bindings=[],store_id=store.store_id,driver=None,resumed={},closed=False)
        with journal.execution_guard('fence') as db:
            gc.migrate(db)
            charge=db.execute('SELECT charge_id FROM runtime_dataflow_objects WHERE digest=?',(ref.digest,)).fetchone()[0]
            db.execute("UPDATE runtime_dataflow_staging SET checkpoint_cut_key='original-cut' WHERE reservation_id=?",(charge,))
            db.execute("UPDATE runtime_dataflow_objects SET checkpoint_retired_action='action',checkpoint_retired_revision=1,"
                'checkpoint_retired_commit=? WHERE digest=?',('c'*64,ref.digest))
            db.execute('INSERT INTO runtime_sources(action_id,document,checkpoint_pause_action) VALUES (?,?,?)',
                (gc.pause_key('action',pause),json.dumps(purpose),'action'))
        physical=store.pause_checkpoint_storage(pause)
        journal.record_checkpoint_storage_pause('fence','action',pause_id=pause,binding=None,facts=physical,bounds=bounds)
        kwargs=dict(action_id='action',pause_id=pause,bounds=bounds,store_id=store.store_id,digest=ref.digest,charge_id=charge)
        def snapshot():
            with journal._connection() as db:return list(db.iterdump())
        before=snapshot()
        assert journal.validate_checkpoint_retired_object('fence',**kwargs) is None
        assert journal.validate_checkpoint_retired_object('fence',**kwargs) is None
        assert snapshot()==before # No new intent, deletion, refund, or schema write.
        with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
            journal.validate_checkpoint_retired_object('fence',**{**kwargs,'bounds':replace(bounds,max_resident_bytes=1)})
        for change in ({'charge_id':'foreign'}, {'digest':'f'*64},{'store_id':'foreign'},{'pause_id':'b'*64}):
            with pytest.raises(DataflowError):journal.validate_checkpoint_retired_object('fence',**{**kwargs,**change})
        # Regained independent ownership invalidates this moment's eligibility.
        journal.bind_artifact_owner('fence',ref,owner='independent',operation_id='pin')
        with pytest.raises(DataflowError):journal.validate_checkpoint_retired_object('fence',**kwargs)
        journal.release_artifact_owner('fence',ref,owner='independent',operation_id='unpin')
        assert journal.validate_checkpoint_retired_object('fence',**kwargs) is None
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_actions SET recovery_revision=2 WHERE action_id='action'")
            db.execute("UPDATE runtime_commits SET recovery_generation_revision=2 WHERE commit_id=?",('c'*64,))
        with pytest.raises(DataflowError):journal.validate_checkpoint_retired_object('fence',**kwargs)
        with journal.execution_guard('fence') as db:
            db.execute("UPDATE runtime_actions SET recovery_revision=1 WHERE action_id='action'")
            db.execute("UPDATE runtime_commits SET recovery_generation_revision=1 WHERE commit_id=?",('c'*64,))
        from demiflow.execution.storage import gc as collector
        def fail(point):
            if point=='after_prepare':raise OSError('interrupted physical collection')
        usage=journal.storage_usage()
        action=store._journal._action
        with monkeypatch.context() as patch:
            patch.setattr(collector,'_fault',fail)
            result=collector.collect_retired_checkpoint_material(action,pause_id=pause,bounds=bounds)
        assert result['blocked'] and 'interrupted physical collection' in result['blocked']
        assert journal.storage_usage()==usage and journal.pending_dataflow_gc()
        # The actual 14 retry must call the public per-object gate with the
        # original charge, under its original publication/root leases.
        calls=[];validate=journal.validate_checkpoint_retired_object
        def checked(fence,**kw):
            calls.append(kw);return validate(fence,**kw)
        monkeypatch.setattr(journal,'validate_checkpoint_retired_object',checked)
        result=collector.collect_retired_checkpoint_material(action,pause_id=pause,bounds=bounds)
        assert result['blocked'] is None and result['removed']==1 and result['bytes']==ref.size_bytes
        assert len(calls)==1 and calls[0]['charge_id']==charge
        assert journal.storage_usage()==usage-ref.size_bytes and not journal.pending_dataflow_gc()
