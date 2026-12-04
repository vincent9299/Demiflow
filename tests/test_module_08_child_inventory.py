"""Full child coverage is distinct from an empty first page or old cleanup flag."""
from types import SimpleNamespace, MappingProxyType
from dataclasses import replace
import pytest
from demiflow.resources.contracts import ResourceError
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.resource_children import inventory, validate_page
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_module_08_host_resources import _stop_endpoint

def page(members=(),cursor=None,total=0,coverage='complete_v3',revision='a'*64):
    return dict(schema='demiflow.child_process_page.v1',allocation_id='allocation',
        inventory_revision=revision,members=list(members),next_cursor=cursor,total_count=total,coverage=coverage)

def cursor(last='a',offset=1,total=2):
    return dict(schema='demiflow.child_process_cursor.v1',allocation_id='allocation',
        inventory_revision='a'*64,offset=offset,total_count=total,coverage='complete_v3',last_intent_id=last)

def member(intent):
    return dict(intent_id=intent,owner=dict(run_id='run',attempt=1,fence='old',scope_id='scope',
        allocation_id='allocation',boot_id='boot'),occurrence_id='c'*64,birth=None,exit_proof=None)

def state(pages):
    bounds=_stop_endpoint(_EndpointBase,'allocation',None)._services.bounds
    journal=SimpleNamespace(resource_owner=lambda:('run',1,'fence'))
    value=RunResourceState(journal)
    row=dict(scope_id='scope',allocation_id='allocation',document={'boot_id':'boot'})
    value.read_cleanup_allocation=lambda scope,allocation: row
    sequence=iter(pages); calls=[]
    def read(fence,**kwargs):
        assert fence=='fence';calls.append(kwargs);return next(sequence)
    journal.request_child_process_page=read
    return value,bounds,calls

def test_original_scope_count_revision_and_final_nonempty_page():
    from demiflow.resources.contracts import unit_exit_member_digest
    members=[member('a'),member('b')]
    value,bounds,calls=state([page(members[:1],cursor(),2),page(members[1:],total=2)])
    result=inventory(value,'scope','allocation',bounds=bounds)
    assert result==dict(coverage='complete_v3',total_count=2,inventory_revision='a'*64,
        member_digest=unit_exit_member_digest(members,bounds=bounds),owner=members[0]['owner'])
    assert calls[0]['after'] is None and calls[1]['after']==cursor()

@pytest.mark.parametrize('pages',[
    [page([member('a')],cursor(),2),page(total=2)],
    [page([member('a')],cursor(),2),page([member('a')],total=2)],
    [page([member('a')],cursor(),2),page([member('b')],total=3)],
    [page([member('a')],None,2)],
    [page([{**member('a'),'owner':{**member('a')['owner'],'scope_id':'foreign'}}],total=1)],
    [page([member('a')],cursor(),2),page([member('b')],total=2,revision='b'*64)],
])
def test_incomplete_duplicate_changed_or_foreign_pages_cannot_prove_coverage(pages):
    value,bounds,_=state(pages)
    with pytest.raises(ResourceError):inventory(value,'scope','allocation',bounds=bounds)

def test_original_zero_and_legacy_unknown_never_collapse():
    import hashlib
    value,bounds,_=state([page()])
    result=inventory(value,'scope','allocation',bounds=bounds)
    assert result['coverage']=='complete_v3' and result['total_count']==0
    assert result['member_digest']==hashlib.sha256(b'[]').hexdigest() and result['owner'] is None
    value,bounds,_=state([page(coverage='legacy_unknown')])
    assert inventory(value,'scope','allocation',bounds=bounds)['coverage']=='legacy_unknown'
    del value.journal.request_child_process_page
    assert inventory(value,'scope','allocation',bounds=bounds)['total_count'] is None


def test_changed_page_restarts_original_census_within_same_deadline():
    import time
    value,bounds,calls=state([page([member('a')],cursor(),2),
        page([member('b')],total=2,revision='b'*64),page([member('c')],total=1,revision='c'*64)])
    result=inventory(value,'scope','allocation',bounds=bounds,deadline=time.monotonic()+1)
    assert result['total_count']==1 and result['inventory_revision']=='c'*64
    assert calls[2]['after'] is None


def test_closed_scope_and_confirmed_allocation_are_in_recovery_inventory():
    import sqlite3,json
    from contextlib import contextmanager
    from demiflow.execution.hosts.run_state import _SCHEMA
    db=sqlite3.connect(':memory:');db.executescript(_SCHEMA)
    @contextmanager
    def connection(): yield db
    value=RunResourceState(SimpleNamespace(_connection=connection))
    document=dict(scope_id='scope',run_id='run',provider_binding={'provider':'local'})
    db.execute('INSERT INTO resource_scopes VALUES (?,?,?,\'CLOSED\',1,1,NULL)',('scope','run',json.dumps(document)))
    db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        ('allocation','scope','a'*64,'{}','{}',1,'TERMINATED','CONFIRMED',1,0,1,1,'{}',None))
    try:
        assert value.unfinished_scopes('run')==[]
        assert value.unfinished_scopes('run',include_closed=True)[0]['state']=='CLOSED'
        assert value.allocation_ids_page('scope')==('allocation',)
        assert value.allocation_ids_page('scope',after='allocation')==()
    finally: db.close()


def test_old_confirmed_parent_death_still_requires_original_unit(tmp_path):
    import os,subprocess,sys,time
    from demiflow.resources.process_unit import ManagedProcessUnit,_save,process_identity
    from demiflow.resources.local import _provider_uid
    from demiflow.execution.hosts.execution_recovery import _OriginalLocalExit
    journal=SimpleNamespace(directory=tmp_path/'run')
    provider=_OriginalLocalExit(journal,None,{'provider':'local'},time.monotonic()+5)
    unit=ManagedProcessUnit(provider.root/'units')
    fd,inode=unit.acquire_unit('scope','allocation','a'*64,deadline=time.monotonic()+2)
    process=subprocess.Popen([sys.executable,'-c','import time;time.sleep(.1)'])
    physical={**process_identity(process.pid),'unit':inode}
    process.wait(timeout=2)
    directory=unit.directory('scope','allocation')
    _save(directory/'process.json',dict(spec_hash='a'*64,identity=physical))
    row=dict(scope_id='scope',allocation_id='allocation',spec_hash='a'*64,cleanup='CONFIRMED',
        document=dict(provider_uid=_provider_uid(physical),boot_id='boot'))
    coverage=dict(coverage='legacy_unknown',total_count=0)
    try:
        with pytest.raises(ResourceError) as caught:
            provider.verify_confirmed_allocation(row,coverage,deadline=time.monotonic()+1)
        assert caught.value.code=='CLEANUP_UNCONFIRMED'
        old={**physical,'unit':'legacy-parent-only'}
        _save(directory/'process.json',dict(spec_hash='a'*64,identity=old))
        with pytest.raises(ResourceError) as caught:
            provider.verify_confirmed_allocation({**row,'document':dict(provider_uid=_provider_uid(old))},coverage,
                deadline=time.monotonic()+1)
        assert caught.value.code=='CLEANUP_UNCONFIRMED'
        _save(directory/'process.json',dict(spec_hash='a'*64,identity=physical))
    finally: os.close(fd)
    provider.verify_confirmed_allocation(row,coverage,deadline=time.monotonic()+1)
