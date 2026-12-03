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

def page(members=(),cursor=None,total=0,coverage='complete_v3'):
    return MappingProxyType(dict(members=tuple(MappingProxyType(m) for m in members),next_cursor=cursor,
        total_count=total,coverage=coverage))

def member(intent):
    return dict(run_id='run',scope_id='scope',allocation_id='allocation',boot_id='boot',intent_id=intent,state='intent')

def state(pages):
    bounds=_stop_endpoint(_EndpointBase,'allocation',None)._services.bounds
    journal=SimpleNamespace(resource_owner=lambda:('run',1,'fence'))
    value=RunResourceState(journal)
    row=dict(scope_id='scope',allocation_id='allocation',document={'boot_id':'boot'})
    value.read_cleanup_allocation=lambda scope,allocation: row
    sequence=iter(pages)
    calls=[]
    def read(fence,**kwargs):
        assert fence=='fence'
        calls.append(kwargs)
        return next(sequence)
    journal.request_child_process_page=read
    return value,bounds,calls

def test_original_scope_count_revision_and_explicit_terminal_page():
    value,bounds,calls=state([page([member('a')],('allocation',3,'a'),1),page(total=1)])
    assert inventory(value,'scope','allocation',bounds=bounds)==dict(coverage='complete_v3',total_count=1)
    assert calls[0]['after'] is None and calls[1]['after']==('allocation',3,'a')
    assert calls[1]['bounds'].max_resident_bytes<bounds.max_resident_bytes

@pytest.mark.parametrize('pages',[
    [page([member('a')],('allocation',3,'a'),2),page(total=2)],
    [page([member('a')],('allocation',3,'a'),2),page([member('a')],('allocation',3,'b'),2)],
    [page([member('a')],('allocation',3,'a'),1),page(total=2)],
    [page([member('a')],None,1)],
    [page([{**member('a'),'scope_id':'foreign'}],('allocation',3,'a'),1)],
])
def test_incomplete_duplicate_changed_or_foreign_pages_cannot_prove_coverage(pages):
    value,bounds,_=state(pages)
    with pytest.raises(ResourceError):
        inventory(value,'scope','allocation',bounds=bounds)

def test_original_zero_and_legacy_unknown_never_collapse():
    value,bounds,_=state([page()])
    assert inventory(value,'scope','allocation',bounds=bounds)==dict(coverage='complete_v3',total_count=0)
    value,bounds,_=state([page(coverage='legacy_unknown')])
    assert inventory(value,'scope','allocation',bounds=bounds)['coverage']=='legacy_unknown'
    del value.journal.request_child_process_page
    assert inventory(value,'scope','allocation',bounds=bounds)==dict(coverage='legacy_unknown',total_count=None)

def test_child_inventory_accounts_retained_duplicate_index_before_growth():
    value,bounds,calls=state([page([member('a')],('allocation',3,'a'),10**9)])
    with pytest.raises(DataflowError):
        inventory(value,'scope','allocation',bounds=bounds)
    assert len(calls)==1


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
