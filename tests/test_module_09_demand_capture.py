"""09's active capture installs actual11 v8 evidence from the original stop."""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.exchange.demand_evidence import read_evidence, demand_evidence_format_bound, evidence_document
from demiflow.execution.worker.snapshot import _capture_demand_channels
from test_module_13_downstream_satisfaction import scenario, r4_provider


def original():
    owner,cut,done,graph,fact,entry=scenario(r4_provider.__wrapped__(),branches=2,hops=2)
    state=ChannelSetState(owner._physical.exchanges,bounds=owner._physical.bounds)
    def nodes(value):
        if isinstance(value,dict):return 1+sum(nodes(v) for v in value.values())
        if isinstance(value,(list,tuple)):return 1+sum(nodes(v) for v in value)
        return 1
    raw=[thaw_json(fact)]
    limits={name:Limit(0,0,0) for name in ('sources','operator_states','channels','buffers','effects','work_satisfactions')}
    limits['sources']=Limit(1,1024,16)
    limits['work_satisfactions']=Limit(1,len(document(raw)),nodes(raw))
    work=cut.work_specs[done.work_id]
    runner=NS(bounds=owner._physical.bounds,_work_binding=(work,done.assignment_epoch),
        _source_readers={entry['stream']['split_id']:object()},
        _terminal_stops={fact['satisfaction_id']:({'satisfaction':fact},0)},
        e=NS(_completion_limits=limits,_kernels={},_input_specs=(),_output_specs=(),_effect_refs=()))
    def frame(function,*args,**kwargs):
        kwargs.pop('_frame_retained',None)
        return function(*args,**kwargs)
    runner._frame_call=frame
    return runner,state,fact


def test_active_capture_keeps_complete_flat_demand_for_cold_channel_reader():
    runner,state,fact=original()
    _capture_demand_channels(runner,state)
    proof=demand_evidence_format_bound(satisfaction_limit=runner.e._completion_limits['work_satisfactions'],copies=len(state.specs))
    total=0
    for spec in state.specs:
        doc=state.snapshot_document(spec.channel_id)
        assert doc['schema']=='demiflow.channel_state.v8'
        evidence=read_evidence(doc['demand_evidence'],bounds=runner.bounds)
        assert len(evidence['origins'])==2 and len(evidence['demand_edges'])==3
        total+=len(document(evidence_document(evidence,bounds=runner.bounds)))
    assert total<=proof['channel_bytes']
    before=state.resident_bytes
    _capture_demand_channels(runner,state)
    assert state.resident_bytes==before  # Same proof retries do not grow history.


def test_active_capture_refusal_precedes_channel_mutation():
    runner,state,_=original()
    before=[state.snapshot_document(spec.channel_id) for spec in state.specs]
    def refuse(*args,**kwargs):
        raise DataflowError('CAPACITY_PENDING','original channel capture window unavailable')
    runner._frame_call=refuse
    with pytest.raises(DataflowError,match='window unavailable'):_capture_demand_channels(runner,state)
    assert [state.snapshot_document(spec.channel_id) for spec in state.specs]==before
