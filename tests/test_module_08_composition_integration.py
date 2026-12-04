"""Actual07 grant/selection ->08 original fact ->07 admission, with provider double."""
from dataclasses import asdict,replace
import json
from types import SimpleNamespace as NS

import pytest
from test_module_07_physical_compositions import fixture,launch,MIB
from test_runtime_v3_c import make
from demiflow.execution.hosts.endpoints import _EndpointBase
from demiflow.execution.hosts.physical_binding import original_grant
from demiflow.execution.scheduler.control_budget import ControlBudget


@pytest.mark.parametrize('shared',[True,False])
def test_selected_composition_retains_grant_through_actual_binding(shared):
    scheduler,resources,ready=fixture(shared=shared,extra_memory=MIB)
    lease=launch(scheduler,resources,ready)
    raw=scheduler.grants[lease.allocation_id];grant=json.loads(raw)
    a=make('WorkerAssignment',run_id=grant['run_id'],action_id=grant['action_id'],attempt=grant['attempt'],
        fence=grant['fence'],plan_id=grant['plan_id'],plan_revision=grant['plan_revision'],lease=lease,
        sealed=scheduler._sealed,stages=scheduler._physical.stages,bounds=scheduler._bounds,restore_refs=())
    endpoint=object.__new__(_EndpointBase)
    endpoint._lease=lease;endpoint._scope_id=scheduler.scope_id
    endpoint._allocation_id=lease.allocation_id;endpoint._boot_id=lease.boot_id
    endpoint._physical_binding=endpoint._original_grant=None
    budget=ControlBudget(capacity_bytes=8*MIB,completion_bytes=MIB)
    endpoint._control_residency=NS(acquire=lambda size,**kw:budget.acquire(('binding',),size,**kw))
    request,=resources.applied[0].desired_workers
    observation=resources.allocations[lease.allocation_id]
    proof=resources.state.read_allocation_identity(scheduler.scope_id,lease.allocation_id)
    physical=a.sealed.physical_ref
    accepted=dict(spec_hash=proof['spec_hash'],effective=observation['effective_resources'],request=dict(
        allocation_id=lease.allocation_id,profile=request.profile.to_dict(),launch=dict(artifact_refs=dict(
            physical=dict(digest=physical.digest,location='store://'+physical.store_id+'/'+physical.key)))))
    resources.state.read_allocation_request=lambda *args:accepted
    endpoint._state=resources.state
    original_grant(endpoint,a,grant,raw)
    endpoint._running_allocation(a)
    scheduler.confirm_physical_binding(lease,endpoint.physical_binding,deadline_ms=1000)
    assert scheduler.physical_binding(lease)==endpoint.physical_binding
    from demiflow.execution.contracts.physical_composition import validate_physical_assignment
    selected=validate_physical_assignment(replace(a,physical_binding=endpoint.physical_binding),
        physical=scheduler._physical,grant=grant,control_bytes=MIB,loading_bytes=MIB,bounds=a.bounds)
    assert selected==scheduler.composition_for(lease)
    assert scheduler.grants[lease.allocation_id]==raw
    assert endpoint.physical_binding['effective_resources']['memory_bytes']==request.profile.requests['memory_bytes']+MIB
    epoch=scheduler.assign_work(lease,ready.work)
    assert epoch>0
