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
    from test_checkpoint_capture_registration import _root,_register
    from test_release_work_authority import _bound_worker
    with _bound_worker(tmp_path) as (_,service,lease,work,_,store):
        root,key,_,_=_register(service,lease,work)
        journal,fence,bounds=service._journal,service._fence,service._bounds
        before=journal.path.read_bytes()
        journal.validate_checkpoint_publication(fence,action_id=service._action.action_id,cut_key=key,bounds=bounds)
        assert journal.path.read_bytes()==before
        with pytest.raises(DataflowError):journal.validate_checkpoint_publication(fence,action_id='foreign',cut_key=key,bounds=bounds)
        journal.close_checkpoint_storage(fence,cut_key=key,bounds=bounds)
        with pytest.raises(DataflowError,match='closed'):journal.validate_checkpoint_publication(fence,action_id=service._action.action_id,cut_key=key,bounds=bounds)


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
