"""Actual command trees borrow one instance owner through sequential works."""
import asyncio
from dataclasses import replace
import os
import sys
import time
from types import SimpleNamespace as NS

import pytest
from test_module_08_guarded_process import original, physical_contract
from demiflow.execution.hosts.managed_http_child import bind_instance_processes, bind_work_processes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.worker.frame_workspace import FrameWorkspace


@pytest.fixture
def owner(original):
    old = original.control._assignment
    bounds = replace(old.bounds, max_resident_bytes=16<<20, max_open_files=64, max_pending_events=2)
    assignment = NS(**{**vars(old), 'bounds':bounds,
        'lease':NS(**vars(old.lease), stage_id='stage', partition_ids=('partition',)),
        'stages':(NS(stage_id='stage', partitions=('partition',), occurrences=('c'*64,'d'*64)),)})
    workspace = FrameWorkspace(bounds.max_resident_bytes, lambda why:None)
    store = RunArtifactStore(root=original.marker.parent/'store', store_id='store', journal=None, bounds=bounds)
    original.journal.bind_work = lambda *a,**k:original.journal
    physical = bind_instance_processes(assignment=assignment, constants={}, journal=original.journal,
        check_stop=lambda:None, file_slots=store.file_slots, control_memory=workspace.hold_child_control)
    yield NS(physical=physical, workspace=workspace, store=store, journal=original.journal, root=original.marker.parent)
    asyncio.run(physical.close(shutdown_timeout_s=2))
    assert workspace.query() == workspace.limit and store.open_file_slots == 0
    store.close()


def work(epoch):
    return NS(work_id='work-'+str(epoch), stage_id='stage', partition_id='partition')


def test_sequential_work_reuses_same_controller_sender_and_bounded_inventory(owner):
    async def execute():
        first = bind_work_processes(instance_owner=owner.physical, work=work(1), assignment_epoch=1)
        port = first.operator('c'*64)
        process = await port.spawn_ipc([sys.executable,'-B','-c','import time; time.sleep(30)'],
            cwd=str(owner.root), env=dict(os.environ), shutdown_timeout_s=2, limit=64, deadline=time.monotonic()+3)
        control, intent, birth = process._control_owner, process.intent_id, process.birth
        charged = owner.workspace.query()
        owner.journal.drained = True
        for epoch in range(2, 102):
            bound = owner.physical.bind_work(work(epoch), assignment_epoch=epoch)
            current = bound.operator('c'*64)
            assert current.device_binding() is None  # Pure query must not register another controller.
            await process.bind_work(current, deadline=time.monotonic()+1)
            assert process._control_owner is control and process.intent_id == intent and process.birth == birth
            assert len(owner.physical._members) == 1 and owner.workspace.query() == charged
            assert owner.physical.poll_retired() == 0
        with pytest.raises(DataflowError, match='FENCED'):
            first.operator('c'*64)
        await current.close(process, shutdown_timeout_s=2)
        assert not owner.physical._members and owner.store.open_file_slots == 0
        assert owner.workspace.query() == owner.workspace.limit-4096  # Instance itself still lives.
        assert len(owner.journal.intents) == len(owner.journal.births) == len(owner.journal.retired) == 1
    asyncio.run(execute())


def test_new_work_without_spawn_has_no_permanent_member_inventory(owner):
    for epoch in range(1, 202):
        bound = owner.physical.bind_work(work(epoch), assignment_epoch=epoch)
        bound.operator('c'*64).device_binding()
    assert not owner.physical._members
    assert owner.workspace.query() == owner.workspace.limit-4096


def test_concurrent_port_borrows_use_one_original_controller(owner):
    from concurrent.futures import ThreadPoolExecutor
    view=owner.physical.bind_work(work(1),assignment_epoch=1)
    port=view.operator('c'*64)
    with ThreadPoolExecutor(max_workers=8) as pool:
        controls=list(pool.map(lambda _:port._controller(),range(64)))
    assert all(control is controls[0] for control in controls)
    assert len(owner.physical._members)==1


def test_same_operator_has_two_independent_original_children(owner):
    async def execute():
        view=owner.physical.bind_work(work(1),assignment_epoch=1)
        sender, browser=view.operator('c'*64),view.operator('c'*64)
        handles=[]
        for port in (sender,browser):
            handles.append(await port.spawn_ipc([sys.executable,'-B','-c','import time;time.sleep(30)'],
                cwd=str(owner.root),env=dict(os.environ),shutdown_timeout_s=2,
                limit=64,deadline=time.monotonic()+3))
        assert handles[0].intent_id!=handles[1].intent_id
        assert handles[0].birth.command!=handles[1].birth.command
        await browser.close(handles[1],shutdown_timeout_s=2)
        assert not handles[0]._closed and len(owner.physical._members)==1
        await sender.close(handles[0],shutdown_timeout_s=2)
        assert not owner.physical._members
    asyncio.run(execute())


def test_inventory_capacity_precedes_new_controller_or_physical_creation(owner):
    view=owner.physical.bind_work(work(1),assignment_epoch=1)
    first=view.operator('c'*64)._controller()
    second=view.operator('d'*64)._controller()
    from demiflow.execution.hosts.process_owner import _ProcessPort
    refused=_ProcessPort(owner.physical,view.binding,'c'*64)
    before=owner.workspace.query()
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):refused._controller()
    assert owner.workspace.query()==before and refused._control is None
    assert first._process is second._process is None


def test_retired_member_waits_for_current_borrow_to_return(owner):
    view=owner.physical.bind_work(work(1),assignment_epoch=1)
    port=view.operator('c'*64);control=port._controller()
    control._process=NS(_closed=True,_retired=True)
    assert owner.physical.poll_retired()==0
    assert control._intent in owner.physical._members
    # Closing the narrow work borrow is the return; this fixture has already
    # observed the physical/durable exit, so no second process IO is needed.
    async def closed(*args,**kwargs):pass
    control.close=closed
    asyncio.run(port.close(control._process,shutdown_timeout_s=1))
    assert not owner.physical._members
    with pytest.raises(DataflowError,match='FENCED'):port._controller()


def test_instance_close_attempts_all_children_and_retains_failed_member(owner):
    calls = []
    class Member:
        _started = False
        _intent_recorded = True
        def __init__(self, key, fail):
            self._intent, self.fail = key, fail
            self._process = NS(_closed=False, _retired=False)
        async def close(self, process, *, shutdown_timeout_s):
            calls.append(self._intent)
            if self.fail:
                raise DataflowError('UNKNOWN_EFFECT', 'actual tree still owns its IO')
            self._process._closed = self._process._retired = True
    for key, fail in [('one',True),('two',False)]:
        owner.physical._members[key] = Member(key,fail)
        held = owner.workspace.hold_child_control(8192,owner=key);held.__enter__()
        owner.physical._member_holds[key] = held
    with pytest.raises(BaseExceptionGroup):
        asyncio.run(owner.physical.close(shutdown_timeout_s=2))
    assert calls == ['one','two'] and set(owner.physical._members) == {'one'}
    assert owner.workspace.query() == owner.workspace.limit-4096-8192
    with pytest.raises(DataflowError,match='FENCED'):
        owner.physical.bind_work(work(1),assignment_epoch=1)
    owner.physical._members['one'].fail = False
    asyncio.run(owner.physical.close(shutdown_timeout_s=2))
    assert not owner.physical._members
