"""A fixed frontier query cannot race with the natural completion seal."""
from types import SimpleNamespace as NS
from demiflow.execution.contracts.work_satisfaction import work_frontier_request_identity
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.worker.work_frontier import frontier_authorizations_pending
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def test_each_admitted_frontier_waits_for_its_exact_authority(monkeypatch):
    common=dict(action_id='action',plan_id='a'*64,plan_revision=0,work_id='b'*64,assignment_epoch=2)
    ports=[dict(occurrence_id='c'*64,input_port='in')]
    first=work_frontier_request_identity(**common,affected_inputs=ports)
    assert first==identity(['downstream-frontier','action','a'*64,0,'b'*64,2,[('c'*64,'in')]])
    second=work_frontier_request_identity(**common,limit=3)
    assert second==identity(['action-take-frontier','action','a'*64,'b'*64,2,3])
    boundary=dict(inputs=(),pending_inputs=())
    event=NS(payload={'boundary_frontier':boundary})
    runner=NS(_frontier_requests={first:(None,event,1),second:(None,None,1)},_terminal_stops={})
    monkeypatch.setattr('demiflow.execution.worker.whole_inputs.whole_inputs_pending',lambda r:False)
    assert frontier_authorizations_pending(runner)
    # No completion owner may seal inputs while the control handoff remains.
    assert WorkerGraphRunner._whole_drained(runner) is False
    downstream=dict(common,kind='downstream_satisfied',affected_inputs=ports,boundary_frontier=boundary)
    runner._terminal_stops['first']=({'satisfaction':downstream},1)
    assert frontier_authorizations_pending(runner)
    action=dict(common,kind='action_take',limit=3,boundary_frontier=boundary)
    runner._terminal_stops['second']=({'satisfaction':action},1)
    assert frontier_authorizations_pending(runner)  # Request has no actual event yet.
    runner._frontier_requests[second]=(None,event,1)
    assert not frontier_authorizations_pending(runner)
    # Receipt of authority is not application of its ordered input closure.
    # In particular, a local Limit can finish before a late control callback.
    runner._authorized_closes = {tuple((p['occurrence_id'], p['input_port']) for p in ports)}
    assert WorkerGraphRunner._whole_drained(runner) is False
    runner._terminal_stops['second']=({'satisfaction':dict(action,limit=4)},1)
    assert frontier_authorizations_pending(runner)  # Another demand cannot settle it.
