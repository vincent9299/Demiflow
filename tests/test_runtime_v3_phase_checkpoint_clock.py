"""Idle host preparation must not consume a fresh durable business interval."""
from types import SimpleNamespace as NS
from dataclasses import replace
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.recovery_contract import identity

import pytest

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_checkpoint_progress import execution


def driver(monkeypatch,*,damage=None):
    clock=[100.0]
    monkeypatch.setattr('demiflow.execution.action_driver.dataflow.time.monotonic',lambda:clock[0])
    monkeypatch.setattr('demiflow.execution.action_driver.dataflow.time.sleep',lambda _:None)
    ex=execution({('source','p0'):23},source_rows=23)
    ex._checkpoint_at=100.0
    ex._policy=replace(ex._policy, checkpoint_rows=64, checkpoint_interval_ms=1000, control_timeout_ms=30000)
    ex._action.action_id='phase-clock'
    ex._bounds.max_partitions=16
    image=NS(cut=NS(final=False), completed_work=())
    ex._restore_image=image;checkpoint=ex._checkpoint
    checkpoint._last_image=image if damage != 'unacknowledged' else None
    checkpoint._physical=NS(policy=ex._policy)
    ex._active_worker_allocations=set();ex._by_partition={};ex._lease_by_operation={}
    ex._endpoints={};ex._durable_residency=NS(active_index=0,launched=lambda endpoints, by_partition: (),partition_groups=[('p0',)])
    ex._phases=[('stage',)];ex._phase_index=0
    stage=NS(stage_id='stage',partitions=('p0',))
    ex._stage_order=lambda:[stage]
    def demand(stage, partition, operation='operation'):
        work=PartitionWork('demiflow.partition_work.v1', identity(['clock', partition]), stage.stage_id,
                           partition, (partition,), ())
        return NS(operation_id=operation, partition_id=partition, work=work)
    ex._make_demand=demand
    ex._initial_work=lambda stage,partition:demand(stage, partition)
    ex._physical=NS(exchanges=(), stages=(stage,), bounds=ex._bounds,
        checkpoint_storage_bytes=None, chunk_policies=(), plan_revision=0, policy=ex._policy)
    ex._exchange.finite_seals={}
    ex._phase_work_assignments={}; ex._works={}
    ex._ensure_checkpoint_capacity=lambda:True
    ex._restored_output_occupancy=lambda work_id,image:{}  # This policy probe has no output image.
    def dispatched(lease, stage, work, *, startup_deadline):
        endpoint=ex._endpoints[lease.allocation_id]
        endpoint._work_binding=(work.work_id, 1)
        ex._works[work.work_id]=work
        ex._phase_work_assignments[work.work_id]=(lease.allocation_id, endpoint._boot_id, 1)
    ex._dispatch_work=dispatched
    def await_started(work_ids, *, deadline):
        assert set(work_ids)<=ex._works.keys() and clock[0]<deadline
    ex._await_work_starts=await_started
    ex._bind_live_transport=lambda *,deadline:None  # No physical carrier in this scheduling component.
    ex._prepare_launch=lambda *args, **kwargs:None
    ex.activations=[]
    endpoint=NS(poll=lambda **kwargs:[],send_business=ex.sent.append,
        _assignment=NS(source_splits=('p0',)), _work_binding=None, _boot_id='boot', _allocation_id='new')
    def place(work,*,prepare,host_id,deadline_ms,excluded_allocations):
        assert 0 < deadline_ms <= 30000
        assert isinstance(excluded_allocations, tuple)
        clock[0]+=2.4 # real red host preparation is longer than the 1s interval
        if damage=='admission_failure':raise DataflowError('RESOURCE_INFEASIBLE','owned failure')
        ex._endpoints['new']=endpoint
        if damage=='dirty_during_prepare':ex._node_metrics[('source','p0')]['rows_output']+=1
        if damage=='activated_during_prepare':endpoint._work_binding=('unexpected-work', 2)
        return NS(allocation_id='new')
    pending=[]
    def enqueue(work):
        if work not in pending: pending.append(work)
    def choose(**kwargs):
        return NS(work=pending.pop(0) if pending else None, reason='ready')
    ex._scheduler=NS(place=place,place_hosts=lambda pending:{'operation':'host'},
        enqueue=enqueue, choose=choose)
    def activate(lease,stage,*,deadline_ms):
        ex.activations.append((clock[0],ex._checkpoint_at))
        ex._active_worker_allocations.add(lease.allocation_id)
        ex._by_partition['p0']=endpoint
    ex._activate=activate
    if damage=='dirty':ex._node_metrics[('source','p0')]['rows_output']+=1
    if damage=='old_endpoint':ex._endpoints['old']=NS(_work_binding=('old-work', 1))
    if damage=='old_active':
        ex._active_worker_allocations.add('old')
        ex._endpoints['old']=NS(_work_binding=('old-work', 1))
    if damage=='old_partition':ex._by_partition['old']=endpoint
    if damage=='old_lease':ex._lease_by_operation['old']=object()
    if damage=='initial_start':ex._started=False
    if 'old' in ex._endpoints:
        ex._endpoints['old']._boot_id='old-boot'
        ex._endpoints['old'].send_business=lambda command:None
        ex._works['old-work']=NS(source_split_ids=())
    return ex,clock


def test_acked_retired_handoff_starts_original_interval_before_first_activation(monkeypatch):
    ex,clock=driver(monkeypatch)
    ex._launch_phase()
    assert ex.activations==[(102.4,102.4)]
    assert ex.sent == [{'kind': 'park_policy', 'retain_consumed': []}, {'kind': 'resume', 'publishing': False, 'observation_rows': 0,
        'source_credit': {'rows': 4096, 'bytes': 64*1024**2}}]
    ex.sent.clear()
    assert ex._last_checkpoint_rows==23 and ex._exchange.snapshot_acks()[0]==0
    ex._node_metrics[('source','p0')]['rows_output']=24
    clock[0]=102.5;ex.pump(deadline_ms=1)
    assert not ex._checkpoint_requested
    clock[0]=103.401;ex.pump(deadline_ms=1)
    assert ex._checkpoint_requested and ex.sent==[{'kind':'pause'}]
    assert ex._policy.checkpoint_interval_ms==1000
    assert ex._last_checkpoint_rows==23 # time never acknowledges a row


@pytest.mark.parametrize('damage',['dirty','old_endpoint','old_active','old_partition',
    'old_lease','unacknowledged','initial_start','dirty_during_prepare','activated_during_prepare'])
def test_uncommitted_or_mixed_ownership_never_resets_checkpoint_clock(monkeypatch,damage):
    ex,clock=driver(monkeypatch,damage=damage)
    ex._launch_phase()
    assert ex._checkpoint_at==100.0
    assert ex.activations==[(102.4,100.0)]


def test_failed_admission_cannot_extend_checkpoint_or_global_deadline(monkeypatch):
    ex,clock=driver(monkeypatch,damage='admission_failure')
    with pytest.raises(DataflowError,match='owned failure'):ex._launch_phase()
    assert ex._checkpoint_at==100.0 and not ex.activations


def test_actor_activation_time_is_never_excluded_by_later_ready_workers(monkeypatch):
    ex,clock=driver(monkeypatch)
    stage=ex._stage_order()[0];stage.partitions=('p0','p1')
    ex._durable_residency.partition_groups=[('p0','p1')]
    ex._initial_work=lambda stage,partition:ex._make_demand(stage,partition,partition)
    ex._scheduler.place_hosts=lambda pending:{work.operation_id:'host' for _,work in pending}
    place=ex._scheduler.place
    def preparing(work,**kwargs):
        place(work,**kwargs)
        ex._endpoints[work.operation_id]=NS(**vars(ex._endpoints.pop('new')))
        ex._endpoints[work.operation_id]._allocation_id=work.operation_id
        return NS(allocation_id=work.operation_id)
    ex._scheduler.place=preparing
    def activate(lease,stage,*,deadline_ms):
        ex.activations.append((clock[0],ex._checkpoint_at))
        ex._active_worker_allocations.add(lease.allocation_id)
        clock[0]+=.6
    ex._activate=activate
    ex._launch_phase()
    assert ex.activations[0][0]==pytest.approx(104.8)
    assert ex.activations[1][0]==pytest.approx(105.4)
    assert all(epoch==pytest.approx(104.8) for _,epoch in ex.activations)
