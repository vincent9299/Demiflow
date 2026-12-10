"""Original reliable seals are authorized before startup, adoption or restore."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest

from demiflow.execution.contracts.dataflow import ProducerCompletion, PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.whole_inputs import (prepare_whole_inputs, release_whole_inputs,
    require_finite_input, install_whole_inputs, advance_whole_inputs, fixed_row_progress)
from test_finite_boundary_proof import finite_fixture, manifest
from test_runtime_v3_artifact_accounting import store_fixture


def executor_for(store, bounds, physical, work):
    from dataclasses import asdict
    from demiflow.execution.contracts.whole_registration import make_whole_input_registration
    from demiflow.execution.contracts.recovery_contract import identity
    assignment=NS(run_id='run',action_id='action',plan_id=physical.plan_id,
        plan_revision=physical.plan_revision,lease=NS(allocation_id='allocation',boot_id='boot'),
        inputs=physical.exchanges,bounds=bounds)
    entries=[dict(edge_id=physical.exchanges[min(i,len(physical.exchanges)-1)].edge_id,
        channel_id=physical.exchanges[min(i,len(physical.exchanges)-1)].channel_id,
        delivery_id=identity([ref.digest,work.partition_id,'scope-delivery',i]),input_ref=asdict(ref))
        for i,ref in enumerate(work.input_refs)]
    registration=make_whole_input_registration(dict(schema='demiflow.whole_input_registration.v1',
        run_id='run',action_id='action',plan_id=physical.plan_id,plan_revision=physical.plan_revision,
        allocation_id='allocation',boot_id='boot',work_id=work.work_id,assignment_epoch=7,entries=entries),bounds=bounds)
    return NS(_work_binding=(work, 7), _physical=physical, _input_specs=physical.exchanges,
        assignment=assignment,_whole_input_registration=registration,
        _services=NS(work=work, assignment_epoch=7, store=store, bounds=bounds,
            assignment=assignment, check_stop=lambda: None),
        _frame_workspace=FrameWorkspace(bounds.max_resident_bytes, lambda owner: None))


@pytest.mark.parametrize('rows', [0, 4])
def test_real_seal_preflight_adoption_and_equal_retry_do_not_invent_ack(tmp_path, rows):
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store, total=rows, position=0)
        bounds, _, _, physical, _, works, _ = items
        spec = physical.exchanges[0]
        ref = manifest(store, bounds, ['c'] * rows)
        seal = channels.seal_scope(spec.scope_id,
            (ProducerCompletion('p', spec.route_epoch, 'succeeded', rows-1, ref),), store=store)
        work = replace(works['c'], input_refs=(seal,))
        e = executor_for(store, bounds, physical, work)
        available = e._frame_workspace.query()
        prepare_whole_inputs(e)
        assert e._whole_input_facts[0][1:3] == (seal, True)
        assert e._frame_workspace.query() < available
        adopted, acked = [], []
        runner = NS(e=e, _work_binding=e._work_binding,
            _adopt_finite_input=lambda spec, ref: adopted.append((spec, ref)),
            _replaying_checkpoint=False,_ack_finite_delivery=acked.append)
        install_whole_inputs(runner)
        assert adopted == [(spec, seal)]
        assert acked == [e._whole_input_registration['entries'][0]['delivery_id']]
        assert advance_whole_inputs(runner) is False
        require_finite_input(e._services, spec, seal)
        from demiflow.execution.worker.finite_input import validate_finite_members
        from demiflow.execution.kernels.operator import _SpoolPort
        entries = validate_finite_members(e._services, seal, spec, target=work.partition_id)
        port = _SpoolPort('main', e._services, 8192,
            memory_bytes=bounds.max_resident_bytes // 2, allow_spill=False)
        for entry in entries:
            port.adopt(entry)
        port.finish()
        assert len(list(port.records())) == rows
        image = port.snapshot()
        restored = _SpoolPort('main', e._services, 8192,
            memory_bytes=bounds.max_resident_bytes // 2, allow_spill=False)
        restored.restore(image)
        assert [r.record_id for r in restored.records()] == [r.record_id for r in port.records()]
        with pytest.raises(DataflowError, match='already have an original owner'):
            prepare_whole_inputs(e)
        release_whole_inputs(e)
        assert e._frame_workspace.query() == available
        # Material validity cannot authorize the same seal under another work.
        e._services.work = replace(work, input_refs=())
        with pytest.raises(DataflowError, match='fixed work references'):
            require_finite_input(e._services, spec, seal)


def test_missing_reordered_or_incomplete_seal_fails_before_any_input_owner(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, _ = finite_fixture(store)
        bounds, _, _, physical, _, works, _ = items
        spec = physical.exchanges[0]
        data = manifest(store, bounds, ['c'])
        seal = channels.seal_scope(spec.scope_id,
            (ProducerCompletion('p', spec.route_epoch, 'succeeded', 0, data),), store=store)
        invalid = channels.seal_scope(spec.scope_id,
            (ProducerCompletion('foreign', spec.route_epoch, 'succeeded', 0, data),), store=store)
        for refs in ((), (seal, seal), (invalid,)):
            e = executor_for(store, bounds, physical, replace(works['c'], input_refs=refs))
            before = e._frame_workspace.query()
            with pytest.raises(DataflowError):
                prepare_whole_inputs(e)
            assert getattr(e, '_whole_input_facts', None) is None
            # Failed validation may retain a traceback and its descriptors.
            # The original business owner holds that peak until real cleanup.
            if len(refs)==2:
                assert e._frame_workspace.query()==before  # Registration order rejected before IO/admission.
            else:
                assert e._frame_workspace.query()<before


def test_parked_payload_keeps_original_coordinates_defers_and_skips_only_proved_rows():
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    edge, key, block_id = identity('edge'), identity('delivery'), identity('block')
    payload = dict(delivery_id=key, edge_id=edge, producer_partition='p', target_partition='c',
        route_epoch=2, first_route_sequence=9, last_route_sequence=11,
        block=dict(block_id=block_id, row_count=3, encoded_bytes=20))
    stream = dict(kind='edge', **{k: payload[k] for k in
        ('edge_id','producer_partition','target_partition','route_epoch')})
    block = dict(delivery_id=key, block_id=block_id, row_count=3,
        first_route_sequence=9, last_route_sequence=11, rows=[[0, 1]])
    spec = NS(channel_id='channel', mode='durable_incremental')
    work = PartitionWork('demiflow.partition_work.v1', identity('work'), 'stage', 'c', (), ())
    facts = ((spec, None, False, (payload,)),)
    workspace = FrameWorkspace(4096, lambda _:None)
    from test_runtime_v3_x import make_bounds
    runner = NS(e=NS(_whole_input_facts=facts, _whole_input_deliveries={key: payload}, _frame_workspace=workspace),
        bounds=make_bounds(),
        _work_binding=(work,7), _whole_input_position=(0,0), _replaying_checkpoint=True,
        _checkpoint_prefix=dict(inputs=[], outputs=[], output_positions=[]),
        _checkpoint_input_blocks={(edge,'p'): {key:block}}, _exchange={edge:spec},
        _checkpoint_metadata_bytes=0, _consumed_deliveries={})
    calls = []
    def receive(value):
        calls.append(value)
        return dict(phase='queue_deferred' if len(calls)==1 else 'queue_accepted')
    runner.receive=receive
    runner._prepare_recovered_input=lambda *a: WorkerGraphRunner._prepare_recovered_input(runner,*a)
    assert not advance_whole_inputs(runner) and not calls
    runner._replaying_checkpoint=False
    assert not advance_whole_inputs(runner) and runner._whole_input_position==(0,0)
    assert not advance_whole_inputs(runner) and len(calls) == 1
    assert workspace.hold_queue(1)
    workspace.release_queue(1)  # A real owner release, not a speculative retry.
    assert advance_whole_inputs(runner) and not advance_whole_inputs(runner)
    from demiflow.execution.worker.whole_inputs import validate_fixed_payload
    validate_fixed_payload(runner, payload)
    with pytest.raises(DataflowError, match='original payload'):
        validate_fixed_payload(runner, dict(payload, block=dict(payload['block'], encoded_bytes=21)))
    assert calls[0]==calls[1]==dict(payload, kind='data', work_id=work.work_id, assignment_epoch=7)
    assert fixed_row_progress(runner,payload,0)==(True,None)
    skipped, progress=fixed_row_progress(runner,payload,1)
    assert not skipped
    WorkerGraphRunner._record_recovered_input(runner,*progress)
    assert fixed_row_progress(runner,payload,1)==(True,None)
    assert key not in runner._consumed_deliveries
    _, progress=fixed_row_progress(runner,payload,2)
    WorkerGraphRunner._record_recovered_input(runner,*progress)
    assert runner._consumed_deliveries[key]=='channel'
    runner._checkpoint_prefix['inputs']=[dict(stream=stream, through_route=12, rows=3)]
    runner._checkpoint_input_blocks.clear()
    assert fixed_row_progress(runner,payload,2)==(True,None)
    with pytest.raises(DataflowError, match='original stream or block'):
        fixed_row_progress(runner, dict(payload, last_route_sequence=12), 0)


from test_module_11_whole_inputs import mixed_whole


def test_real11_typed_pending_registration_enters09_before_actual08_activation(mixed_whole):
    from test_module_11_whole_registration import setup,started
    from demiflow.execution.worker.finite_input import validate_finite_members
    from demiflow.execution.kernels.operator import _SpoolPort
    store,physical,work,carriers,payload,exchange,host=setup(mixed_whole)
    bounds=store._bounds
    registration=exchange.bind_whole_inputs(work,receiver=host,assignment_epoch=1,parked_channels=carriers)
    assignment=host.execution_view().assignment
    assignment.bounds=bounds
    services=NS(work=work,assignment_epoch=1,store=store,bounds=bounds,
        assignment=assignment,check_stop=lambda:None)
    e=NS(_work_binding=(work,1),_physical=physical,_input_specs=physical.exchanges,
        assignment=assignment,_whole_input_registration=registration,_services=services,
        _frame_workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None))
    prepare_whole_inputs(e)
    adopted=[]
    def adopt(spec,ref):
        port=_SpoolPort(spec.edge_id,services,8192,memory_bytes=bounds.max_resident_bytes//2,allow_spill=False)
        for entry in validate_finite_members(services,ref,spec,target=work.partition_id):port.adopt(entry)
        port.finish();adopted.append(port)
    def ack(delivery):
        exchange.acknowledge(delivery,host,work_id=work.work_id,assignment_epoch=1,
            consumed_rows=1,admitted=True,released=True)
    runner=NS(e=e,_work_binding=e._work_binding,_adopt_finite_input=adopt,
        _ack_finite_delivery=ack,_replaying_checkpoint=False)
    install_whole_inputs(runner)
    assert len(adopted)==2 and exchange.snapshot_acks()[0]==0
    assert sum(len(tuple(port.records())) for port in adopted)==2
    event=started(host,work)
    exchange.activate_whole_inputs(registration,started_event=event)
    assert exchange.snapshot_acks()[0]==2 and not host.sent
    exchange.activate_whole_inputs(registration,started_event=event)
    assert exchange.snapshot_acks()[0]==2
    for port in adopted:port.release()
    release_whole_inputs(e)
