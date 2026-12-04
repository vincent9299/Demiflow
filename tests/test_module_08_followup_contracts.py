"""Second-round contracts: real08, explicit test-only missing10/09 boundaries.

PHYSICAL-COMPOSITION freezes10 lifecycle tuples; K3-4 uses the original typed
intent. These unit boundary tests are not evidence of real10/09 integration.
"""
import asyncio
from dataclasses import replace
import os
import sys
import time
from types import MappingProxyType, SimpleNamespace as NS

import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_08_guarded_process import original, physical_contract
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def sealed():
    graph=make('DataflowGraph')
    occurrence='c'*64
    node=make('GraphNode',occurrence_id=occurrence)
    graph=replace(graph,nodes=(node,),edges=(),sources=(occurrence,),terminals=(occurrence,))
    stage=make('StageSpec',stage_id='stage',occurrences=(occurrence,),partitions=('partition',))
    return graph,(stage,)


def declarations(monkeypatch, value):
    from demiflow.execution.operator_bindings import operator_residency
    calls=[]
    def original_query(spec,*,bounds):
        calls.append((spec,bounds))
        return value
    monkeypatch.setattr(operator_residency,'process_lifecycle_requirements',original_query,raising=False)
    return calls


def test_pure_inventory_distinguishes_unknown_empty_overflow_and_immutable(monkeypatch):
    from demiflow.execution.hosts.configuration import instance_control_requirements
    from demiflow.execution.hosts.instance_control import OWNER_BYTES,worker_carrier_bytes
    graph,stages=sealed();bounds=make_bounds()
    calls=declarations(monkeypatch,None)
    assert instance_control_requirements(graph,stages,bounds=bounds) is None
    assert calls==[(graph.nodes[0].kernel,bounds)]
    declarations(monkeypatch,())
    value=instance_control_requirements(graph,stages,bounds=bounds)
    assert value['control_bytes']==OWNER_BYTES+worker_carrier_bytes()
    with pytest.raises(TypeError):value['control_bytes']=0
    declarations(monkeypatch,(MappingProxyType(dict(count=bounds.max_pending_events+1,ipc_limit=64,inherited_files=0)),))
    assert instance_control_requirements(graph,stages,bounds=bounds) is None
    declarations(monkeypatch,(MappingProxyType(dict(count=1,ipc_limit=2**63-1,inherited_files=0)),))
    assert instance_control_requirements(graph,stages,bounds=bounds) is None
    declarations(monkeypatch,(None,))
    with pytest.raises(DataflowError,match='declaration'):
        instance_control_requirements(graph,stages,bounds=bounds)
    declarations(monkeypatch,(dict(count=True,ipc_limit=64,inherited_files=0),))
    with pytest.raises(DataflowError,match='declaration'):
        instance_control_requirements(graph,stages,bounds=bounds)


@pytest.mark.parametrize('provider',['test_contract','real10'])
def test_declared_inventory_admits_two_real_children_and_fences_unsealed_launch(original,monkeypatch,provider):
    from demiflow.execution.hosts.configuration import instance_control_requirements
    from demiflow.execution.hosts.managed_http_child import bind_instance_processes
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    graph,stages=sealed()
    declared=(MappingProxyType(dict(count=2,ipc_limit=64,inherited_files=0)),)
    if provider=='test_contract':
        declarations(monkeypatch,declared)
    else:
        node=graph.nodes[0]
        graph=replace(graph,nodes=(replace(node,kernel=replace(node.kernel,
            configuration={**node.kernel.configuration,'process_lifecycle':[dict(item) for item in declared]})),))
    bounds=replace(original.control._assignment.bounds,max_resident_bytes=16<<20,max_open_files=64)
    proof=instance_control_requirements(graph,stages,bounds=bounds)
    workspace=FrameWorkspace(proof['control_bytes'],lambda why:None)
    store=RunArtifactStore(root=original.marker.parent/'store',store_id='store',journal=None,bounds=bounds)
    assignment=NS(**{**vars(original.control._assignment),'bounds':bounds,'stages':stages,
        'physical_binding':{'original':'binding'},
        'lease':NS(**vars(original.control._assignment.lease),partition_ids=('partition',))})
    original.journal.bind_work=lambda *a,**kw:original.journal
    args=dict(assignment=assignment,constants={},journal=original.journal,check_stop=lambda:None,
        file_slots=store.file_slots,control_memory=workspace.hold_child_control)
    with pytest.raises(DataflowError,match='sealed graph'):bind_instance_processes(**args)
    owner=bind_instance_processes(**args,graph=graph)
    async def run():
        view=owner.bind_work(NS(stage_id='stage',partition_id='partition',work_id='work'),assignment_epoch=1)
        unused=[view.operator('c'*64) for _ in range(2)]
        with pytest.raises(DataflowError,match='borrow inventory'):
            view.operator('c'*64)
        assert not owner._members and not original.journal.intents
        for port in unused:
            await port.close(None,shutdown_timeout_s=2)
        refused=view.operator('c'*64)
        command=[sys.executable,'-B','-c','import time;time.sleep(30)']
        launch=dict(cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,
            deadline=time.monotonic()+3)
        with pytest.raises(DataflowError,match='sealed IPC'):
            await refused.spawn_ipc(command,limit=65,**launch)
        assert not original.journal.intents
        await refused.close(None,shutdown_timeout_s=2)
        assert not owner._members
        one,two=view.operator('c'*64),view.operator('c'*64)
        handles=[await port.spawn_ipc(command,limit=64,**launch) for port in (one,two)]
        assert await one.spawn_ipc(command,limit=64,**launch) is handles[0]
        assert handles[0].intent_id!=handles[1].intent_id
        assert workspace.query()>=0
        with pytest.raises(DataflowError,match='inventory'):
            await view.operator('c'*64).spawn_ipc(command,limit=64,**launch)
        before=workspace.query()
        with pytest.raises(DataflowError,match='retry changed'):
            await one.spawn_ipc(command,limit=63,**launch)
        assert workspace.query()==before and len(original.journal.births)==2
        await owner.close(shutdown_timeout_s=2)
        assert workspace.query()==workspace.limit and store.open_file_slots==0
    try:asyncio.run(run())
    finally:
        asyncio.run(owner.close(shutdown_timeout_s=2))
        store.close()
