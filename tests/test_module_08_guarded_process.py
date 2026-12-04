"""Real guardian/command IO. Journal double injects ACK loss, not joint acceptance."""
import asyncio
from contextlib import contextmanager
import importlib.util
import os
import sys
import time
from types import SimpleNamespace
import pytest
from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.managed_http_child import _OwnedProcessControl
from demiflow.resources.process_observation import allocation_unit, held_unit
from demiflow.resources.process_unit import ManagedProcessUnit, _save, process_identity
from test_module_08_host_resources import _stop_endpoint
from demiflow.execution.hosts.endpoints import _EndpointBase

@pytest.fixture(autouse=True)
def physical_contract(monkeypatch):
    import demiflow.execution.contracts.worker_process as current
    if hasattr(current,'ChildProcessBirth'): return
    source=os.environ.get('DEMIFLOW_M08_M16_PROCESS_SOURCE')
    if not source:
        pytest.skip('Original16 child contract not merged; pass its actual source for provider-bound verification')
    spec=importlib.util.spec_from_file_location(current.__name__,source)
    module=importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules,current.__name__,module)
    spec.loader.exec_module(module)

class Journal:
    def __init__(self,marker):
        self.marker=marker
        self.intents=[]
        self.births=[]
        self.retired=[]
        self.lose_ack=False
        self.drained=False
    def check_grant(self): pass
    def child_process_intent(self,*,intent_id,occurrence_id):
        self.intents.append(intent_id)
        return dict(schema='demiflow.child_process_control.v1',
                    operation_id='original-'+intent_id,intent_id=intent_id,occurrence_id=occurrence_id)
    def child_process_birth(self,*,intent_id,birth):
        from demiflow.execution.contracts.worker_process import child_process_birth_digest
        assert not self.marker.exists(),'business ran before durable birth ACK'
        self.births.append(birth)
        if self.lose_ack:
            self.lose_ack=False
            raise DataflowError('UNKNOWN_EFFECT','injected durable ACK loss')
        return dict(intent_id=intent_id,birth_digest=child_process_birth_digest(birth),
                    sender_id='e'*64,request_binding=None)
    def bind_child_request_scope(self,*,intent_id,occurrence_id):
        from demiflow.execution.contracts.worker_process import child_process_birth_digest
        if not self.drained:
            raise DataflowError('FENCED','original requests not drained')
        return dict(intent_id=intent_id,birth_digest=child_process_birth_digest(self.births[-1]),
                    sender_id='e'*64,request_binding=None)
    def child_process_retired(self,*,intent_id,exit_proof):
        self.retired.append(exit_proof)

@pytest.fixture
def original(tmp_path):
    scope=runtime_scope_id('a'*64,1)
    unit=ManagedProcessUnit(tmp_path/'units')
    fd,physical=unit.acquire_unit(scope,'allocation','b'*64,deadline=time.monotonic()+3)
    directory=unit.directory(scope,'allocation')
    _save(directory/'process.json',dict(identity={**process_identity(os.getpid()),'unit':physical}))
    bounds=_stop_endpoint(_EndpointBase,'allocation',None)._services.bounds
    assignment=SimpleNamespace(plan_id='a'*64,attempt=1,run_id='run',fence='fence',bounds=bounds,
        lease=SimpleNamespace(allocation_id='allocation',boot_id='boot',host_id='local',expires_at_ms=int(time.time()*1000)+30000))
    counts=dict(files=0,memory=0)
    @contextmanager
    def files(n):
        assert counts['files']==0
        counts['files']+=n
        try: yield
        finally: counts['files']-=n
    @contextmanager
    def memory(n,*,owner):
        assert counts['memory']==0 and owner.startswith('child-')
        counts['memory']+=n
        try: yield
        finally: counts['memory']-=n
    marker=tmp_path/'executed'
    journal=Journal(marker)
    def new_control():
        return _OwnedProcessControl(constants={},occurrence_id='c'*64,check=journal.check_grant,
            assignment=assignment,journal=journal,file_slots=files,control_memory=memory)
    with allocation_unit(fd):
        try:
            yield SimpleNamespace(control=new_control(),new_control=new_control,journal=journal,
                marker=marker,counts=counts,unit=unit,directory=directory)
        finally: os.close(fd)

def test_legacy_spawn_preserves_actual_command_logs_and_same_birth_exec_gate(original):
    control = original.control
    handle = control.spawn([sys.executable, '-B', '-c',
        'import pathlib,sys; pathlib.Path(sys.argv[1]).touch(); print("original-log",flush=True)', str(original.marker)],
        cwd=str(original.marker.parent), env=dict(os.environ), shutdown_timeout_s=2)
    try:
        assert handle.stdout.readline() == b'original-log\n'
        assert original.marker.exists() and len(original.journal.births) == 1
        assert original.counts['files'] > 0 and original.counts['memory'] > 0
    finally:
        asyncio.run(control.close(handle, shutdown_timeout_s=2))
    assert len(original.journal.retired) == 1 and original.counts == dict(files=0, memory=0)


def test_work_processes_use_actual_instance_file_and_frame_accounts(original):
    from dataclasses import replace
    from demiflow.execution.hosts.managed_http_child import bind_work_processes, bind_instance_processes
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    bounds = replace(original.control._assignment.bounds, max_resident_bytes=16<<20, max_open_files=64)
    workspace = FrameWorkspace(bounds.max_resident_bytes, lambda why: None)
    store = RunArtifactStore(root=original.marker.parent/'store', store_id='store', journal=None, bounds=bounds)
    old = original.control._assignment
    assignment = SimpleNamespace(**{**vars(old), 'bounds':bounds,
        'lease':SimpleNamespace(**vars(old.lease), stage_id='stage', partition_ids=('partition',)),
        'stages':(SimpleNamespace(stage_id='stage', partitions=('partition',), occurrences=('c'*64,)),)})
    work = SimpleNamespace(stage_id='stage', partition_id='partition')
    original.journal.bind_work=lambda *a,**k:original.journal
    owner = bind_instance_processes(assignment=assignment,
        constants={}, journal=original.journal, check_stop=lambda:None,
        file_slots=store.file_slots, control_memory=workspace.hold_child_control)
    processes = bind_work_processes(instance_owner=owner, work=work, assignment_epoch=1)
    control = processes.operator('c'*64)
    async def run():
        required = control.ipc_requirements(limit=64)
        handle = await control.spawn_ipc([sys.executable, '-B', '-c', 'print("original-accounts",flush=True)'],
            cwd=str(original.marker.parent), env=dict(os.environ), shutdown_timeout_s=2,
            limit=64, deadline=time.monotonic()+3)
        try:
            assert store.open_file_slots == required.file_slots
            assert workspace.query() == workspace.limit-required.resident_bytes-4096-8192
            assert await handle.stdout.readline(deadline=time.monotonic()+2) == b'original-accounts\n'
            await handle.wait(deadline=time.monotonic()+2)
            # Command exit alone cannot return the original physical IPC holds.
            assert store.open_file_slots == required.file_slots
        finally:
            await owner.close(shutdown_timeout_s=2)
        assert store.open_file_slots == 0 and workspace.query() == workspace.limit
    try:
        asyncio.run(run())
    finally:
        store.close()


def test_real_birth_ack_gate_bounded_io_and_complete_exit(original):
    async def run():
        control=original.control
        costs=control.ipc_requirements(limit=64)
        assert original.counts==dict(files=0,memory=0)
        assert costs.resident_bytes==sum((costs.read_bytes,costs.write_bytes,costs.bootstrap_bytes,costs.fixed_bytes))
        command=[sys.executable,'-B','-c',
            'import sys,pathlib; pathlib.Path(sys.argv[1]).touch(); print(sys.stdin.readline().strip(),flush=True)',str(original.marker)]
        handle=await control.spawn_ipc(command,cwd=str(original.marker.parent),env=dict(os.environ),
            shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5)
        try:
            assert handle.pid==handle.birth.command['pid']!=handle.birth.guardian['pid']!=os.getpid()
            assert original.counts==dict(files=costs.file_slots,memory=costs.resident_bytes)
            handle.stdin.write(b'hello\n')
            with pytest.raises(DataflowError): handle.stdin.write(b'again\n')
            await handle.stdin.drain(deadline=time.monotonic()+2)
            assert await handle.stdout.readline(deadline=time.monotonic()+3)==b'hello\n'
            assert await handle.wait(deadline=time.monotonic()+3)==0
            assert original.counts['memory']>0
        finally: await control.close(handle,shutdown_timeout_s=2)
        assert original.counts==dict(files=0,memory=0)
        assert held_unit()
        assert original.journal.retired[0].kind=='tree_exited'
        await control.close(handle,shutdown_timeout_s=2)
        assert len(original.journal.retired)==1
    asyncio.run(run())

def test_original_provider_verifies_birth_and_rejects_replaced_unit(original):
    from dataclasses import replace
    from demiflow.execution.hosts.child_facts import verify_local_child
    async def run():
        control=original.control
        handle=await control.spawn_ipc([sys.executable,'-B','-c','import time; time.sleep(30)'],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5)
        allocation=dict(scope_id=handle.birth.scope_id,allocation_id=handle.birth.allocation_id,
                        document=dict(provider_uid=handle.birth.provider_uid,boot_id=handle.birth.boot_id))
        kwargs=dict(intent_id=handle.intent_id,bounds=control._assignment.bounds,deadline=time.monotonic()+3)
        try:
            verify_local_child(original.unit,allocation,birth=handle.birth,**kwargs)
            with pytest.raises(DataflowError,match='birth'):
                verify_local_child(original.unit,allocation,birth=replace(handle.birth,provider_uid='foreign'),**kwargs)
        finally: await control.close(handle,shutdown_timeout_s=2)
        verify_local_child(original.unit,allocation,birth=handle.birth,exit_proof=original.journal.retired[0],**kwargs)
        lock=original.directory/'unit.lock'
        lock.rename(original.directory/'original-unit.lock')
        lock.touch()
        with pytest.raises(DataflowError,match='replaced'):
            verify_local_child(original.unit,allocation,birth=handle.birth,exit_proof=original.journal.retired[0],**kwargs)
    asyncio.run(run())

@pytest.mark.parametrize('network_policy',[None,'deny_external_v1'])
def test_unknown_close_keeps_first_deadline_and_actual_holds(original,network_policy):
    import signal
    async def run():
        control=original.control
        handle=await control.spawn_ipc([sys.executable,'-B','-c','import time; time.sleep(30)'],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5,network_policy=network_policy)
        os.kill(handle.birth.guardian['pid'],signal.SIGSTOP)
        try:
            with pytest.raises(DataflowError,match='complete tree exit'):
                await control.close(handle,shutdown_timeout_s=.03)
            first=handle._close_deadline
            with pytest.raises(DataflowError):
                await control.close(handle,shutdown_timeout_s=30)
            assert handle._close_deadline==first and original.counts['files']>0 and not original.journal.retired
        finally:
            os.kill(handle.birth.guardian['pid'],signal.SIGCONT)
            until=time.monotonic()+3
            while handle._guardian.poll() is None and time.monotonic()<until:
                await asyncio.sleep(.01)
            await control.close(handle,shutdown_timeout_s=30)
        assert handle._close_deadline==first and original.counts==dict(files=0,memory=0)
    asyncio.run(run())

def test_escaped_descendant_is_drained_before_original_unit_hold_released(original):
    from demiflow.resources.process_unit import birth_start
    async def run():
        control=original.control
        command=[sys.executable,'-B','-c',
            'import subprocess,sys,time; p=subprocess.Popen([sys.executable,"-c","import os,time; os.setsid(); time.sleep(30)"]); print(p.pid,flush=True); time.sleep(30)']
        handle=await control.spawn_ipc(command,cwd=str(original.marker.parent),env=dict(os.environ),
            shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5)
        try:
            descendant=int(await handle.stdout.readline(deadline=time.monotonic()+2))
            birth=birth_start(descendant)
            assert birth
        finally: await control.close(handle,shutdown_timeout_s=2)
        assert birth_start(descendant)!=birth
        assert original.journal.retired[-1].descendants_empty
        assert original.counts==dict(files=0,memory=0)
    asyncio.run(run())


@pytest.mark.parametrize('network_policy',[None,'deny_external_v1'])
def test_birth_ack_loss_keeps_same_tree_gate_and_holds(original,network_policy):
    async def run():
        control=original.control
        command=[sys.executable,'-B','-c','import pathlib,time,sys; pathlib.Path(sys.argv[1]).touch(); time.sleep(30)',str(original.marker)]
        args=dict(cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,limit=64,deadline=time.monotonic()+5,network_policy=network_policy)
        original.journal.lose_ack=True
        with pytest.raises(DataflowError,match='injected'):
            await control.spawn_ipc(command,**args)
        pending=control._process
        try:
            assert not original.marker.exists() and original.counts['memory']>0
            handle=await control.spawn_ipc(command,**args)
            assert handle is pending and original.journal.births[0]==original.journal.births[1]
            assert len(original.journal.intents)==1
        finally: await control.close(pending,shutdown_timeout_s=2)
        assert original.counts==dict(files=0,memory=0)
    asyncio.run(run())

def test_oversized_stdout_and_rebind_require_actual_old_drain(original):
    async def run():
        control=original.control
        handle=await control.spawn_ipc([sys.executable,'-B','-c','import time; print("x"*128,flush=True); time.sleep(30)'],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,limit=32,deadline=time.monotonic()+5)
        try:
            with pytest.raises(DataflowError,match='byte limit'):
                await handle.stdout.readline(deadline=time.monotonic()+3)
            assert len(handle.stdout.buffer)==33 and original.counts['files']>0
            next_control=original.new_control()
            with pytest.raises(DataflowError,match='not drained'):
                await handle.bind_work(next_control,deadline=time.monotonic()+2)
            original.journal.drained=True
            await handle.bind_work(next_control,deadline=time.monotonic()+2)
            assert next_control._process is handle and len(original.journal.intents)==1
        finally: await control.close(handle,shutdown_timeout_s=2)
    asyncio.run(run())
