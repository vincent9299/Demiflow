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

def test_actual_terminal_public_port_hands_original_wire_custody_to_retirement():
    """Real 12 install/read/accept/query; empty immutable body is the IO fixture."""
    from contextlib import nullcontext
    import hashlib
    from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
    from test_module_16_unified_decisions import B, retirement
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.outputs.manifests import build_work_manifest
    from test_module_16_fixtures import work
    original=work()
    empty=d.ArtifactRef(hashlib.sha256(b'').hexdigest(),0,'run','empty','application/octet-stream')
    class EmptyBody:
        exited=False
        def read(self,ref,*,max_bytes,chunk_bytes):
            assert ref==empty and max_bytes>=1 and chunk_bytes>0
            try:
                yield from ()
            finally:
                self.exited=True
    body=EmptyBody()
    manifest=build_work_manifest(action_id='action-1',sink_id='sink',work=original,
        partitions=[dict(partition_id=original.partition_id,rows=0,bytes=0,
                         data_ref=wire.artifact_reference_fields(empty),block_partition=None)],
        columns=[],schema_ref=None,non_mapping_values=False,bounds=B)
    sub=TerminalSubscription(B,None,batch_commands=nullcontext,store=body)
    try:
        sub.append_publication(dict(work_id=original.work_id,
            chunk=wire._project_payload(original.chunk,'WorkChunk',bounds=B),manifest=manifest),
            work=original,action_id='action-1',sink_id='sink')
        sub.read_admitted(max_records=1,deadline_ms=1000)
        assert sub.poll_drained_work()==original.work_id and body.exited
        actual=sub.output_custody(original.work_id)
        assert type(actual['source']) is dict
        fact=retirement(action_id='action-1',terminal_work_id=original.work_id,output_custody=actual)
        assert fact.output_custody['source']==original.chunk
        assert fact.output_custody['consumed_range']==(0,0)
        assert sub.output_custody(original.work_id) is not None  # No synthetic ACK.
    finally:
        sub.close()


def test_actual_host_observation_binding_agrees_with_neutral_assignment_gate():
    from dataclasses import replace
    from types import SimpleNamespace
    from demiflow.execution.contracts import physical_composition as contract
    from demiflow.execution.hosts.physical_binding import bind_observation
    from demiflow.execution.contracts.dataflow import thaw_json
    from test_module_16_unified_decisions import physical_pair, B
    physical,assignment,grant=physical_pair()
    binding=assignment.physical_binding
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget=ControlBudget(capacity_bytes=B.max_resident_bytes,completion_bytes=1)
    endpoint=SimpleNamespace(_original_grant=None,_scope_id=binding['scope_id'],
        _allocation_id=binding['allocation_id'],_boot_id=binding['boot_id'],_physical_binding=None,
        _control_residency=SimpleNamespace(acquire=lambda size,**kw:budget.acquire(('original-binding',),size,**kw)))
    from demiflow.execution.hosts.physical_binding import original_grant
    from demiflow.resources.contracts import document
    original_grant(endpoint,assignment,grant,document(grant))
    held=endpoint._binding_hold
    observed=dict(spec_hash=binding['spec_hash'],observation=dict(
        effective_resources=thaw_json(binding['effective_resources']),observation_revision=1))
    bind_observation(endpoint,assignment,observed,grant['resource_profile'])
    assert endpoint._physical_binding==binding
    observed['observation']['observation_revision']=2
    bind_observation(endpoint,assignment,observed,grant['resource_profile'])
    assert endpoint._physical_binding['observation_revision']==1
    delivered=replace(assignment,physical_binding=endpoint._physical_binding)
    assert contract.validate_physical_assignment(delivered,physical=physical,grant=grant,
        control_bytes=100,loading_bytes=100,bounds=B)['composition_id']==binding['composition_id']
    from demiflow.execution.hosts.physical_binding import retire_binding
    retire_binding(endpoint)
    assert held.released and endpoint._binding_hold is None
