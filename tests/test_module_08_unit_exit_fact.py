"""08 persists a real resource fact; actual15 compares its original census."""
import json
from dataclasses import replace

import pytest
from test_module_15_child_inventory import original, SCOPE, facts
from demiflow.resources.contracts import ResourceError
from test_module_15_unit_exit_recovery import recovery
from demiflow.execution.hosts.run_state import RunResourceState


def full_resource_columns(journal):
    # Expand 15's small transaction fixture to the actual 08-owned schema.
    with journal.execution_guard('next') as db:
        names={r[1] for r in db.execute('PRAGMA table_info(resource_allocations)')}
        defaults=dict(spec_hash="'"+'b'*64+"'",spec="'{}'",effective="'{}'",deadline_ms='1',
            terminal='1',desired='0',observation_revision='1',observed_at_ms='1')
        for name,value in defaults.items():
            if name not in names:db.execute('ALTER TABLE resource_allocations ADD COLUMN '+name+' DEFAULT '+value)


@pytest.mark.parametrize('count,legacy',[(0,False),(3,False),(0,True),(3,True)])
def test_original_resource_fact_and_actual_sender_recovery_agree(original,count,legacy):
    service,journal,expected=recovery(original,child_count=count,legacy=legacy)
    full_resource_columns(journal)
    state=RunResourceState(journal,cleanup_scope=SCOPE)
    census=state.child_process_inventory(SCOPE,'a',bounds=service._bounds)
    owner=census['owner'] or journal.request_child_process_owner('next',allocation_id='a',bounds=service._bounds)
    assert owner['attempt']==1 and owner['boot_id']=='boot-a'
    assert (census['inventory_revision'],census['total_count'],census['member_digest'])==(
        expected['inventory_revision'],expected['member_count'],expected['member_digest'])
    with journal._connection() as db:before=json.loads(db.execute('SELECT document FROM resource_allocations').fetchone()[0])
    assert not journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
    state.record_unit_exit_verification(SCOPE,'a',expected,bounds=service._bounds)
    state.record_unit_exit_verification(SCOPE,'a',expected,bounds=service._bounds)
    with journal._connection() as db:
        after=json.loads(db.execute('SELECT document FROM resource_allocations').fetchone()[0])
        fact=RunResourceState.read_worker_resource_fact(db,allocation_id='a',bounds=service._bounds)
    assert {k:v for k,v in after.items() if k!='unit_exit_verification'}==before
    assert fact['unit_exit_verification']==expected
    assert journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
    with journal.execution_guard('next') as db:
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.revision',99) WHERE action_id=?",
            (facts.coverage_key('a'),))
    assert not journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
    # Independent original-fact tampering cannot turn cleanup into a new proof.
    with pytest.raises(ResourceError):state.record_unit_exit_verification(SCOPE,'a',dict(expected,member_digest='e'*64),bounds=service._bounds)


@pytest.mark.parametrize('budget_bytes',[1<<20,16<<20,64<<20,None])
def test_recovery_entry_rechecks_closed_scope_unit_before_releasing_sender(original,budget_bytes):
    import os,subprocess,sys,time,uuid
    from demiflow.resources.process_unit import ManagedProcessUnit,_save,process_identity
    from demiflow.resources.local import _provider_uid
    from demiflow.execution.hosts.execution_recovery import recover_execution_resources
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.scheduler.control_budget import ControlBudget
    service,journal,_,_=original
    root=journal.directory.with_name(journal.directory.name+'-driver-resources')
    unit=ManagedProcessUnit(root/'units')
    fd,inode=unit.acquire_unit(SCOPE,'a','b'*64,deadline=time.monotonic()+2)
    process=subprocess.Popen([sys.executable,'-c','import time;time.sleep(.1)'])
    physical={**process_identity(process.pid),'unit':inode}
    process.wait(timeout=2)
    _save(unit.directory(SCOPE,'a')/'process.json',dict(spec_hash='b'*64,identity=physical))
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE resource_allocations SET document=json_set(document,'$.provider_uid',?)",(_provider_uid(physical),))
    service,journal,_=recovery(original,child_count=0,legacy=True)
    full_resource_columns(journal)
    with journal.execution_guard('next') as db:
        for column,default in [('desired_revision','1'),('observed_revision','1'),('close_document','NULL')]:
            db.execute('ALTER TABLE resource_scopes ADD COLUMN '+column+' DEFAULT '+default)
        db.execute("UPDATE resource_scopes SET state='CLOSED'")
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.coverage','legacy_unknown') WHERE action_id=?",(facts.coverage_key('a'),))
    bounds=replace(service._bounds,max_resident_bytes=budget_bytes or 32<<20,max_open_files=32)
    store=RunArtifactStore(root=journal.directory/'recovery-files',store_id='recovery',journal=None,bounds=bounds)
    if budget_bytes is None:
        from demiflow.execution.scheduler.driver_control import control_base_capacity,prepare_control_budget
        budget=prepare_control_budget(None,capacity_bytes=control_base_capacity(bounds),
            raw_window_bytes=0,operation_bytes=0)
        assert budget.available()<4<<20  # The former arbitrary4MiB floor failed here.
    else:
        budget=ControlBudget(capacity_bytes=budget_bytes,completion_bytes=(128<<10 if budget_bytes==1<<20 else 1<<20))
    account=lambda n:budget.acquire(('recovery',uuid.uuid4().hex),n)
    kwargs=dict(file_slots=store.file_slots,control_memory=account,max_bytes=budget.available())
    try:
        with pytest.raises(ResourceError) as error:
            recover_execution_resources(journal,journal.recovery_identity(),'next',deadline=time.monotonic()+5,**kwargs)
        assert error.value.code=='CLEANUP_UNCONFIRMED'
        assert not journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
        os.close(fd);fd=None
        recover_execution_resources(journal,journal.recovery_identity(),'next',deadline=time.monotonic()+5,**kwargs)
        assert journal.request_senders_exited(run_id='run',prior_attempt=1,bounds=service._bounds)
        assert store.open_file_slots==0 and all(value==0 for value in budget._used.values())
    finally:
        if fd is not None:os.close(fd)
        store.close()


@pytest.mark.parametrize('count', [0, 3])
def test_actual15_census_pages_borrow_one_original_window_and_keep_unknown_hold(original, count):
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.resources.recovery_workspace import phase
    service, journal, expected = recovery(original, child_count=count, legacy=False)
    full_resource_columns(journal)
    state = RunResourceState(journal, cleanup_scope=SCOPE)
    bounds = replace(service._bounds, max_resident_bytes=1 << 20, max_control_bytes=8192)
    budget = ControlBudget(capacity_bytes=1 << 20, completion_bytes=128 << 10)
    available = budget.available()
    pending = budget.acquire(('unresolved-original-probe',), 128 << 10)
    read = journal.request_child_process_page
    pages = []
    def observed(fence, **kwargs):
        # The real15 reader sees only a window actually held in the same07
        # account. Its wire/JSON preflight is not treated as a quota grant.
        assert sum(budget.usage().values()) >= kwargs['bounds'].max_resident_bytes + pending.size
        pages.append(kwargs['bounds'].max_resident_bytes)
        return read(fence, **kwargs)
    journal.request_child_process_page = observed
    sequence = iter(range(100))
    with phase(lambda n: budget.acquire(('recovery', next(sequence)), n),
               raw_bytes=4096, maximum=available):
        census = state.child_process_inventory(SCOPE, 'a', bounds=bounds)
        assert census['total_count'] == count
        assert census['member_digest'] == expected['member_digest']
        assert len(pages) == max(1, count)
        assert not pending.released
    assert sum(budget.usage().values()) == pending.size
    pending.release()
    assert not any(budget.usage().values())
