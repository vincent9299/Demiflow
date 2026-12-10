"""Original sender/child census and the closed 08/16 whole-unit projection."""
import json
from types import MappingProxyType
import pytest
from test_module_15_child_inventory import original, intent, born, quotas, facts, SCOPE
from demiflow.execution.journal import request_sender_history as history
from demiflow.resources.contracts import validate_unit_exit_verification, unit_exit_member_digest


def recovery(original, *, child_count, legacy, record_birth=True):
    service,journal,work,_=original
    quotas(service,journal,work)
    for n in range(child_count):
        intent(service,work,'child-'+str(n))
        if record_birth:born(service,work,'child-'+str(n))
    with journal.execution_guard('fence') as db:
        if legacy:
            origin=journal.source_binding(facts.ORIGIN)
            origin.pop('children');origin['schema']='demiflow.request-share-sender-origin.v2'
            db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',(json.dumps(origin),facts.ORIGIN))
        db.execute("UPDATE resource_allocations SET phase='TERMINATED',cleanup='CONFIRMED',document="
            "json_set(document,'$.phase','TERMINATED','$.cleanup','CONFIRMED','$.evidence_ref','original-exit')")
        sender=json.loads(db.execute("SELECT request_sender FROM resource_allocations WHERE allocation_id='a'").fetchone()[0])
        census=facts.inventory_in_transaction(db,sender,bounds=service._bounds,check_deadline=lambda:None)
    journal.release_execution('fence')
    with journal._transaction() as db:db.execute("UPDATE execution_state SET document=json_set(document,'$.attempt',2)")
    journal.claim_execution(journal.recovery_identity(),'next')
    proof=dict(schema='demiflow.unit_exit_verification.v1',run_id='run',prior_attempt=1,scope_id=SCOPE,
        allocation_id='a',boot_id='boot-a',spec_hash='b'*64,fence='next',exit_evidence_ref='original-exit',
        evidence_kind='physical_unit_exit' if child_count or legacy else 'complete_zero_intents',
        **{k:census[k] for k in ('inventory_revision','member_count','member_digest')})
    return service,journal,proof


def projection(monkeypatch, proof):
    """Contract-only test double; full producer/recovery test is separate."""
    original=history.resource_fact
    def read(method,db,**kwargs):
        fact=original(method,db,**kwargs)
        if method=='read_worker_resource_fact' and fact is not None:
            return MappingProxyType({**fact,'unit_exit_verification':validate_unit_exit_verification(proof,bounds=kwargs['bounds'])})
        return fact
    monkeypatch.setattr(history,'resource_fact',read)


def test_child_owner_reads_large_original_seal_in_small_identity_window(original):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    service, journal, _ = recovery(original, child_count=0, legacy=False)
    small = replace(service._bounds, max_control_bytes=8192, max_state_bytes=8192,
                    max_resident_bytes=1024 * 1024)
    key = 'action-1-dataflow-sealed'
    sealed = journal.source_binding(key)
    raw = json.dumps({**sealed, 'programs': ['p' * 32768]})
    with journal.execution_guard('next') as db:
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (raw, key))
        sender = json.loads(db.execute("SELECT request_sender FROM resource_allocations WHERE allocation_id='a'").fetchone()[0])
        assert history._coordinates(db, sender, exited=True, bounds=small)
    owner = journal.request_child_process_owner('next', allocation_id='a', bounds=small)
    assert owner['scope_id'] == SCOPE and owner['attempt'] == 1 and owner['fence'] == 'fence'
    with journal.execution_guard('next') as db:
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.run_id','foreign') WHERE action_id=?", (key,))
        assert not history._coordinates(db, sender, exited=True, bounds=small)
    with pytest.raises(DataflowError, match='original sealed action'):
        journal.request_child_process_owner('next', allocation_id='a', bounds=small)
    with journal.execution_guard('next') as db:
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (json.dumps(sealed), key))


@pytest.mark.parametrize('child_count,legacy',[(0,False),(3,False),(3,True),(0,True)])
def test_verified_original_inventory_reopens_only_after_whole_unit_proof(original,monkeypatch,child_count,legacy):
    service,journal,proof=recovery(original,child_count=child_count,legacy=legacy)
    check=lambda:journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
    assert not check()
    projection(monkeypatch,proof)
    assert check() and check()
    page=journal.request_child_process_page('next',allocation_id='a',bounds=service._bounds)
    assert unit_exit_member_digest(page['members'],bounds=service._bounds)==proof['member_digest']
    with journal.execution_guard('next') as db:
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.revision',99) WHERE action_id=?",(facts.coverage_key('a'),))
    assert not check() # Same count with a changed revision is not the old proof.


@pytest.mark.parametrize('field,value',[
    ('fence','old-verification'),('boot_id','foreign'),('scope_id','foreign'),('prior_attempt',0),
    ('allocation_id','foreign'),('run_id','foreign'),('exit_evidence_ref','different-proof'),
    ('member_count',2),('member_digest','e'*64),('inventory_revision','f'*64)])
def test_wrong_original_unit_verification_keeps_sender_responsibility(original,monkeypatch,field,value):
    service,journal,proof=recovery(original,child_count=1,legacy=False)
    proof[field]=value;projection(monkeypatch,proof)
    assert not journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)


def test_legacy_no_child_marker_requires_actual_unit_evidence(original,monkeypatch):
    service,journal,_=recovery(original,child_count=0,legacy=True)
    with journal.execution_guard('next') as db:
        db.execute('DELETE FROM runtime_sources WHERE action_id=?',(facts.coverage_key('a'),))
        sender=json.loads(db.execute("SELECT request_sender FROM resource_allocations WHERE allocation_id='a'").fetchone()[0])
        census=facts.inventory_in_transaction(db,sender,bounds=service._bounds,check_deadline=lambda:None)
    proof=dict(schema='demiflow.unit_exit_verification.v1',run_id='run',prior_attempt=1,scope_id=SCOPE,
        allocation_id='a',boot_id='boot-a',spec_hash='b'*64,fence='next',exit_evidence_ref='original-exit',
        evidence_kind='complete_zero_intents',**{k:census[k] for k in ('inventory_revision','member_count','member_digest')})
    projection(monkeypatch,proof)
    assert not journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
    proof['evidence_kind']='physical_unit_exit'
    assert journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)


@pytest.mark.parametrize('child_count,legacy',[(0,False),(3,False),(3,True),(0,True)])
def test_actual_m08_recovery_appends_unit_proof_before_original_share_gate(original,tmp_path,child_count,legacy):
    """Real process/unit lock +08 recovery/SQL projection +15 census gate."""
    import os,subprocess,sys,time
    from contextlib import contextmanager
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.hosts.execution_recovery import recover_execution_resources
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.resources.process_unit import ManagedProcessUnit,_save,process_identity
    from demiflow.resources.local import _provider_uid
    from demiflow.resources.contracts import ResourceError
    service,journal,_,_=original
    root=journal.directory.with_name(journal.directory.name+'-driver-resources')
    unit=ManagedProcessUnit(root/'units')
    fd,inode=unit.acquire_unit(SCOPE,'a','b'*64,deadline=time.monotonic()+3)
    complete_zero=child_count==0 and not legacy
    parent=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)' if complete_zero else 'import time;time.sleep(.1)'],pass_fds=(fd,))
    physical={**process_identity(parent.pid),'unit':inode}
    child=(None if complete_zero else subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)'],pass_fds=(fd,)))
    _save(unit.directory(SCOPE,'a')/'process.json',dict(spec_hash='b'*64,identity=physical))
    if not complete_zero:parent.wait(timeout=3)
    try:
        with journal.execution_guard('fence') as db:
            # Upgrade the test's minimal original resource rows to 08's native
            # persistent columns without replacing any birth/sender evidence.
            for name,default in [('spec_hash',"'"+'b'*64+"'"),('spec',"'{}'"),('effective',"'{}'"),
                    ('deadline_ms','1'),('terminal','1'),('desired','0'),('observation_revision','1'),('observed_at_ms','1')]:
                db.execute('ALTER TABLE resource_allocations ADD COLUMN '+name+' DEFAULT '+default)
            for name,default in [('desired_revision','1'),('observed_revision','1'),('close_document','NULL')]:
                db.execute('ALTER TABLE resource_scopes ADD COLUMN '+name+' DEFAULT '+default)
            # Build 08's remaining empty native tables before recovery. Its
            # new bounded preflight reads intents/operations as well as births.
            # Do not fabricate observations or alter the original unit proof.
            RunResourceState._ensure_tables(db)
            db.execute("UPDATE resource_scopes SET document=json_set(document,'$.provider_binding.provider','local')")
            db.execute("UPDATE resource_allocations SET document=json_set(document,'$.provider_uid',?)",(_provider_uid(physical),))
        service,journal,proof=recovery(original,child_count=child_count,legacy=legacy,record_birth=False)
        with journal.execution_guard('next') as db:
            db.execute("UPDATE resource_scopes SET state='CLOSED'")
            if legacy and not child_count:
                db.execute('DELETE FROM runtime_sources WHERE action_id=?',(facts.coverage_key('a'),))
        owner=journal.request_child_process_owner('next',allocation_id='a',bounds=service._bounds)
        assert owner['attempt']==1 and owner['fence']=='fence' and owner['scope_id']==SCOPE
        with pytest.raises(TypeError):owner['attempt']=2
        state=RunResourceState(journal,cleanup_scope=SCOPE)
        census=state.child_process_inventory(SCOPE,'a',bounds=service._bounds)
        if not legacy or child_count:
            assert census['member_digest']==proof['member_digest'] and census['inventory_revision']==proof['inventory_revision']
        check=lambda:journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
        budget=ControlBudget(capacity_bytes=service._bounds.max_resident_bytes,completion_bytes=1<<20)
        from itertools import count
        holds=count()
        files=0
        @contextmanager
        def file_slots(count):
            nonlocal files
            assert files+count<=8
            files+=count
            try:yield
            finally:files-=count
        def recover():
            return recover_execution_resources(journal,journal.recovery_identity(),'next',deadline=time.monotonic()+3,
                file_slots=file_slots,control_memory=lambda size:budget.acquire(('original-recovery',next(holds)),size),
                max_bytes=budget.available())
        before=state.read_cleanup_allocation(SCOPE,'a')['document']
        assert not check()
        # A complete zero census still has its live original parent. Nonzero
        # or legacy unknown has a dead parent and a real descendant unit hold.
        with pytest.raises(ResourceError):recover()
        assert not check() and state.read_cleanup_allocation(SCOPE,'a')['document']==before
        assert files==0 and not any(budget.usage().values())
        process=parent if complete_zero else child
        process.terminate();process.wait(timeout=3);os.close(fd);fd=None
        recover()
        after=state.read_cleanup_allocation(SCOPE,'a')['document']
        verified=after.pop('unit_exit_verification')
        assert after==before # Original birth/cleanup/history remain byte facts.
        assert verified['member_count']==child_count and verified['fence']=='next'
        assert verified['evidence_kind']==('physical_unit_exit' if child_count or legacy else 'complete_zero_intents')
        assert check()
        recover() # Exact recovery retry remains idempotent in original resource row.
        assert check() and files==0 and not any(budget.usage().values())
    finally:
        for process in (parent,child):
            if process is not None and process.poll() is None:process.terminate();process.wait(timeout=3)
        if fd is not None:os.close(fd)
