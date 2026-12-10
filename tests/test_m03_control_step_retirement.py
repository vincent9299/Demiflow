"""Ended capture retries return only their own transient metadata workspace."""
from threading import RLock
from demiflow.execution.action_driver.control_residency import DriverControlResidency
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.contracts.control_memory import owned_control_memory


def test_no_event_control_steps_keep_retained_state_and_independent_owners():
    budget=ControlBudget(capacity_bytes=1<<20,completion_bytes=256<<10)
    endpoint=budget.acquire(('endpoint',),65536)
    completion=budget.acquire(('work',),32768,lane='completion')
    owner=DriverControlResidency.__new__(DriverControlResidency)
    owner.execution=object();owner.budget=budget;owner._base=4096
    owner._completion_lock=RLock();owner._completion_reservations={}
    actual={'work':{'capture':'original'}}
    owner.retained_bytes=lambda:owned_control_memory(actual,maximum=budget.capacity_bytes)
    owner._retained=budget.acquire(('driver',),owner._base+owner.retained_bytes())
    for number in range(20):
        owner.reserve_retained({'temporary':[str(number)]*32},copies=4)
        actual['work']['capture']=str(number)
        owner.finish_control_step()  # All temporary callers already exited.
        assert owner._retained.size==owner._base+owner.retained_bytes()
        assert not endpoint.released and not completion.released
        assert budget.usage()['control']==endpoint.size+owner._retained.size
        assert budget.usage()['completion']==completion.size
