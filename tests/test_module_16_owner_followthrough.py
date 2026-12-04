"""Contract seams run against the registered owners' current assembled files.

These tests require the current 11/13/15 provider files and their owned fixtures;
the M16 checkout's older unowned baseline is not an owner implementation.
"""
from dataclasses import replace

import pytest

from demiflow.execution.contracts import dataflow as d
from demiflow.execution.contracts.whole_finite_input import WholeFiniteSeal, validate_whole_finite_inputs


def test_real_finite_store_projection_and_neutral_validator_agree(tmp_path):
    from demiflow.execution.exchange import dataflow_channels as channels
    from test_finite_boundary_proof import finite_fixture, manifest
    from test_runtime_v3_artifact_accounting import store_fixture
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds, _, _, physical, _, works, _ = items
        first = replace(physical.exchanges[0], edge_id='f'*64, producer_partitions=('p','q'), routing='broadcast')
        second = replace(first, edge_id='a'*64, channel_id='second', scope_id='second-scope')
        physical = replace(physical, exchanges=(first,second), scopes=tuple(
            d.FiniteScope(s.scope_id,s.route_epoch,s.producer_partitions,'input_eoi') for s in (first,second)),
            policy=replace(physical.policy,store_id=store.store_id),
            stages=(replace(physical.stages[0],partitions=('p','q')),physical.stages[1]))
        data = manifest(store,bounds,['c','c'])
        members = tuple(d.ProducerCompletion(p,first.route_epoch,'succeeded',1,data) for p in ('p','q'))
        refs = tuple(channels.seal_scope(s.scope_id,members,store=store) for s in (first,second))
        ordered = channels.project_whole_input_refs(works['c'],physical=physical,
            channel_refs={'second':refs[1],first.channel_id:refs[0]},store=store,bounds=bounds)
        work = replace(works['c'],input_refs=ordered)
        facts = channels.validate_whole_input_refs(work,physical=physical,store=store,bounds=bounds)
        seals = {spec.edge_id:WholeFiniteSeal(ref,spec.scope_id,ms) for spec,ref,complete,ms in facts if complete}
        assert ordered == refs
        assert validate_whole_finite_inputs(work,inputs=physical.exchanges,seals=seals,bounds=bounds)==ordered
        with pytest.raises(d.DataflowError):
            validate_whole_finite_inputs(replace(work,input_refs=ordered[::-1]),inputs=physical.exchanges,seals=seals,bounds=bounds)


def test_original_restore_index_authority_accepts_plain_event_then_retires(tmp_path):
    # Actual SQLite/15 binding and request authentication, with the 15 fixture's
    # explicitly passive 13 projection. The full 13 projection is tested by its
    # owner suite; this test does not assert whole-chain image authentication.
    from test_module_15_restore_index_authority import original
    from demiflow.execution.contracts.dataflow_codec import worker_rpc_id, runtime_scope_id
    fixture = original.__wrapped__(tmp_path)
    service, _, lease, arguments, _ = next(fixture)
    try:
        binding = service.bind_worker_restore_index(lease,**arguments)
        def event(value):
            payload=dict(purpose='restore_index',restore_index=d.thaw_json(value))
            operation=worker_rpc_id(run_id='run',action_id='action-1',attempt=1,fence='fence',
                allocation_id='a',boot_id='boot-a',work_id=None,assignment_epoch=None,kind='check_grant',payload=payload)
            return d.WorkerEvent('demiflow.dataflow_event.v3','check_grant',operation,'run',1,'fence','a','boot-a',0,
                runtime_scope_id(binding['plan_id'],1),1,None,payload)
        assert service.dispatch(event(binding)).status=='ok'
        assert service.dispatch(event(binding)).status=='ok'
        other=d.thaw_json(binding);other['index_ref']['key']='other'
        assert service.dispatch(event(other)).error_code=='FENCED'
        service.register_worker(lease,(),work=d.PartitionWork('demiflow.partition_work.v1','e'*64,'stage','p0',(),()),assignment_epoch=1)
        assert service.dispatch(event(binding)).error_code=='FENCED'
    finally:
        with pytest.raises(StopIteration):next(fixture)
