"""M03-X04: authenticated typed refs, sealed order and no all-finite wait.

The last ACK and 11's saved material reader are explicit authority seams.
13's member selection, bounded codecs and whole input projection are real.
"""
from dataclasses import asdict, replace
import time
import pytest

from demiflow.execution.contracts.dataflow import CutContribution, RecoveryImage, recovery_material_lower_bound
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import compute_participant_id
from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_input_gap_contracts import bare, FakeStore
from test_d14_boundary_proof import fixture


def saved_image(cut, work, *, channels=None, boundary=None):
    participant = compute_participant_id(work.stage_id,work.partition_id)
    allocation,boot,epoch = cut.work_assignments[work.work_id]
    cut = replace(cut,participants=(participant,),work_specs={work.work_id:work},
                  work_assignments={work.work_id:(allocation,boot,epoch)})
    value = CutContribution(cut.cut_id,participant,boot,(),{},channels or {},(),(),{},False,
        schema='demiflow.dataflow_cut_contribution.v5' if boundary else 'demiflow.dataflow_cut_contribution.v4',
        work_id=work.work_id,allocation_id=allocation,assignment_epoch=epoch,local_boundary_ref=boundary)
    return RecoveryImage(identity('ack'),cut,(value,),{},(),schema='demiflow.dataflow_recovery_image.v5',
        resume_work_ids=(work.work_id,),material_roots=tuple(recovery_material_lower_bound(cut,(value,),(),{})))


def test_unvisited_consumer_gets_original_parked_refs_before_future_finite_input():
    bounds,_,_,physical,cut,works,_ = fixture()
    store = FakeStore()
    durable = replace(physical.exchanges[0],mode='durable_incremental')
    finite = replace(durable,channel_id=identity('finite-channel'),edge_id=identity('finite-edge'),
                     mode='finite_sealed',storage_bytes=bounds.max_spill_bytes)
    physical = replace(physical,exchanges=(finite,durable))
    ref = store.put(iter((b'original-typed-channel',)),max_bytes=64,media_type='application/octet-stream')
    image = saved_image(cut,works['p'],channels={durable.channel_id:asdict(ref)})
    owner,_ = bare(physical,store); owner._last_image = image
    assert owner.whole_parked_inputs(image,works['c'],bounds=bounds,deadline=time.monotonic()+10) == {durable.channel_id:(ref,)}
    with pytest.raises(DataflowError,match='exact whole-work'):
        owner.whole_parked_inputs(replace(image),works['c'],bounds=bounds,deadline=time.monotonic()+10)


def test_saved_work_keeps_original_finite_then_parked_order_and_boundary(monkeypatch):
    from demiflow.execution.exchange import dataflow_channels, local_capture
    bounds,_,graph,physical,cut,works,_ = fixture()
    store = FakeStore()
    durable = replace(physical.exchanges[0],mode='durable_incremental')
    finite = replace(durable,channel_id=identity('finite-channel'),edge_id=identity('finite-edge'),
        mode='finite_sealed',storage_bytes=bounds.max_spill_bytes)
    physical = replace(physical,exchanges=(finite,durable))
    refs = tuple(store.put(iter((str(i).encode(),)),max_bytes=4,
        media_type=LOCAL_BOUNDARY_MEDIA if i == 3 else 'application/octet-stream') for i in range(4))
    work = replace(works['c'],input_refs=refs[:3])
    image = saved_image(cut,work,boundary=refs[3])
    owner,_ = bare(physical,store); owner._last_image = image
    calls = []
    def inputs(value,*,physical,store,bounds):
        assert value == work and value.input_refs == refs[:3]
        calls.append('inputs')
        return ((finite,refs[0],True,()),(durable,refs[1],False,()),(durable,refs[2],False,()))
    def boundary(value,**kw):
        assert value is image.contributions[0] and kw['work'] == work
        calls.append('boundary')
        return dict(work_id=work.work_id,inputs=(),pending_inputs=(),gaps=()),identity('saved-boundary')
    monkeypatch.setattr(dataflow_channels,'validate_whole_input_refs',inputs)
    monkeypatch.setattr(local_capture,'read_saved_boundary',boundary)
    monkeypatch.setattr(type(owner),'_boundary_graph',lambda self,**kw:graph)
    result = owner.whole_parked_inputs(image,work,bounds=bounds,deadline=time.monotonic()+10)
    assert result == {durable.channel_id:(refs[1],refs[2])} and calls == ['inputs','boundary','inputs']
    with pytest.raises(DataflowError,match='original saved member'):
        owner.whole_parked_inputs(image,replace(work,input_refs=()),bounds=bounds,deadline=time.monotonic()+10)
    with pytest.raises(DataflowError,match='DEADLINE_EXCEEDED'):
        owner.whole_parked_inputs(image,work,bounds=bounds,deadline=time.monotonic()-1)
