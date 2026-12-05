"""Pending original bindings and early ACKs with actual 08 and 16 validators."""
from dataclasses import asdict, replace
from types import SimpleNamespace
import pytest

from demiflow.execution.contracts.dataflow import WorkerEvent
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.hosts.endpoints import _EndpointBase
from test_module_11_whole_inputs import mixed_whole
from test_module_11_delivery_identity import Endpoint


class PendingHost(_EndpointBase):
    def __init__(self, store, physical):
        base = Endpoint('c')
        lease = SimpleNamespace(allocation_id='allocation-c', boot_id='boot-c', partition_ids=('c',))
        services = SimpleNamespace(bounds=store._bounds, journal_service=None,
            resources=SimpleNamespace(state=None, provider=SimpleNamespace(_control=None)))
        super().__init__(lease, services=services)
        self._transport_endpoint = base.binding_snapshot().installed_transport
        self._activated = True
        self._scope_id = 'scope'
        self._assignment = SimpleNamespace(run_id='run', action_id='action', attempt=1, fence='fence',
            plan_id=physical.plan_id, plan_revision=physical.plan_revision, lease=lease, inputs=physical.exchanges)
        self.sent = []
    def send_business(self, command): self.sent.append(command)


def setup(mixed_whole):
    store, physical, work, carriers, payload = mixed_whole
    exchange = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
    exchange.restore_finite({s.channel_id: asdict(carriers[s.channel_id])
        for s in physical.exchanges if s.mode == 'finite_sealed'})
    spec = next(s for s in physical.exchanges if s.mode != 'finite_sealed')
    exchange.route(payload, spec, Endpoint('p'), {}, parking=True, bounds=store._bounds)
    work = replace(work, input_refs=exchange.whole_input_refs(work, parked_channels=carriers))
    host = PendingHost(store, physical)
    return store, physical, work, carriers, payload, exchange, host


def started(host, work):
    host._work_binding = (work.work_id, 1)
    host._work_dispatch = (work, 1, None)
    return WorkerEvent('demiflow.dataflow_event.v4', 'work_started', identity('start'), 'run', 1, 'fence',
        'allocation-c', 'boot-c', 1, 'scope', 1, None, {'worker_process_id': 123, 'runner_thread_id': 456}, work.work_id, 1)


def test_pending_registration_retains_early_ack_then_activates_exactly_once(mixed_whole):
    store, physical, work, carriers, payload, exchange, host = setup(mixed_whole)
    registration = exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers)
    assert host.binding_snapshot().work is None and not host.sent
    assert [e['edge_id'] for e in registration.entries] == [s.edge_id for s in physical.exchanges]
    assert exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers) == registration
    for entry in registration.entries:
        exchange.acknowledge(entry['delivery_id'], host, work_id=work.work_id, assignment_epoch=1,
            producer_partition='p' if entry['delivery_id'] == payload['delivery_id'] else None,
            consumed_rows=1, admitted=True, released=True)
    assert exchange.snapshot_acks()[0] == 0 and len(exchange._inflight) == 3
    event = started(host, work)
    with pytest.raises(DataflowError):
        exchange.activate_whole_inputs(registration, started_event=replace(event, boot_id='foreign'))
    exchange.activate_whole_inputs(registration, started_event=event)
    assert host.binding_snapshot().work_started and not exchange._inflight
    assert exchange.snapshot_acks()[0] == 3 and not host.sent
    exchange.activate_whole_inputs(registration, started_event=event)
    assert exchange.snapshot_acks()[0] == 3 and not host.sent
    assert exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers) == registration


def test_pending_binding_failure_never_fabricates_start_or_resends_finite(mixed_whole):
    store, physical, work, carriers, payload, exchange, host = setup(mixed_whole)
    registration = exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers)
    assert exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers) == registration
    with pytest.raises(DataflowError):
        exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=2, parked_channels=carriers)
    assert not host.binding_snapshot().work_started and not host.sent
    assert len(exchange._inflight) == 3


def test_one_original_parked_carrier_preserves_every_delivery(mixed_whole):
    from demiflow.execution.exchange import dataflow_channels as channels
    from test_module_11_delivery_identity import payload_for
    from test_runtime_v3_x import make_record
    from test_whole_channel_completion import _completion, _frontier, _cut
    store,physical,work,carriers,first=mixed_whole
    spec=next(s for s in physical.exchanges if s.mode!='finite_sealed')
    second=payload_for(store,spec,'second-segment',1)
    state=channels.open_channels((spec,),services=SimpleNamespace(store=store,bounds=store._bounds,check_stop=lambda:None))
    for payload in (first,second):
        channels._route_record_document(make_record({'value':payload['delivery_id']}),spec=spec,state=state.routing,bounds=store._bounds)
        channels.reserve_credit(spec.channel_id,'c',rows=1,size_bytes=payload['block']['encoded_bytes'],
            operation_id=payload['delivery_id'],state=state)
    prior=_completion(physical,{},partition='p')
    refs=channels.snapshot_channels(state,cut=None,store=store,work_id=prior.work_id,
        frontier=_frontier(emitted=(spec.edge_id,),durable={p['delivery_id']:p for p in (first,second)}))
    done=_completion(physical,refs,partition='p')
    typed=channels.bind_completion_channels(done,cut=_cut(done),physical=physical,store=store,bounds=store._bounds)
    carriers=dict(carriers,**typed)
    exchange=DeliveryExchange(bounds=store._bounds,physical=physical,store=store)
    exchange.restore_finite({s.channel_id:asdict(carriers[s.channel_id]) for s in physical.exchanges if s.mode=='finite_sealed'})
    producer=Endpoint('p')
    for payload in (first,second):exchange.route(payload,spec,producer,{},parking=True,bounds=store._bounds)
    work=replace(work,input_refs=exchange.whole_input_refs(work,parked_channels=carriers))
    host=PendingHost(store,physical)
    registration=exchange.bind_whole_inputs(work,receiver=host,assignment_epoch=1,parked_channels=carriers)
    entries=[e for e in registration.entries if e['edge_id']==spec.edge_id]
    assert {e['delivery_id'] for e in entries}=={first['delivery_id'],second['delivery_id']}
    assert len(registration.entries)==4 and len(work.input_refs)==3
    assert all(dict(e['input_ref'])==asdict(carriers[spec.channel_id]) for e in entries)


def test_activation_retries_failed_original_ack_without_recount_or_duplicate_input(mixed_whole):
    store,physical,work,carriers,payload,exchange,host=setup(mixed_whole)
    registration=exchange.bind_whole_inputs(work,receiver=host,assignment_epoch=1,parked_channels=carriers)
    producer=exchange._inflight[payload['delivery_id']].producer
    for item in registration.entries:
        exchange.acknowledge(item['delivery_id'],host,work_id=work.work_id,assignment_epoch=1,
            producer_partition='p' if item['delivery_id']==payload['delivery_id'] else None,
            consumed_rows=1,admitted=True,released=True)
    producer.fail='ack'
    event=started(host,work)
    with pytest.raises(ConnectionError):exchange.activate_whole_inputs(registration,started_event=event)
    assert exchange._inflight[payload['delivery_id']].pending_ack==(1,True,True)
    exchange.activate_whole_inputs(registration,started_event=event)
    exchange.activate_whole_inputs(registration,started_event=event)
    assert exchange.snapshot_acks()[0]==3 and not exchange._inflight and not host.sent
    assert sum(cmd['kind']=='ack' for cmd in producer.sent)==1


def test_confirmed_processed_input_does_not_recreate_delivery_or_ack(mixed_whole):
    from demiflow.execution.exchange.whole_registration import whole_delivery_processed
    store, physical, work, carriers, payload, exchange, host = setup(mixed_whole)
    stream = dict(kind='edge', **{name: payload[name] for name in (
        'edge_id', 'producer_partition', 'target_partition', 'route_epoch')})
    prefix = dict(inputs=[dict(stream=stream, through_route=payload['last_route_sequence'] + 1,
        rows=payload['block']['row_count'])], outputs=[], output_positions=[])
    key = payload['delivery_id']
    # Model 13's original ACK after the real earlier consumer's custody ended.
    exchange._inflight.pop(key, None)
    exchange._parked.pop(key)
    exchange._park_proofs.pop(key)
    with pytest.raises(DataflowError, match='original restored delivery custody'):
        exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers)
    partial = dict(prefix, inputs=[])
    assert not whole_delivery_processed(payload, partial, bounds=store._bounds)
    with pytest.raises(DataflowError, match='original restored delivery custody'):
        exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1, parked_channels=carriers,
                                  processed_prefix=partial)
    registration = exchange.bind_whole_inputs(work, receiver=host, assignment_epoch=1,
        parked_channels=carriers, processed_prefix=prefix)
    assert key in {entry['delivery_id'] for entry in registration.entries}
    assert key not in exchange._inflight and key not in exchange._parked
    assert exchange.snapshot_acks()[0] == 0 and not host.sent
