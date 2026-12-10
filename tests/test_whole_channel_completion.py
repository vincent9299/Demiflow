"""Whole-work exchange material through the real channel ledger and run store."""

from dataclasses import asdict, replace
import json
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import (
    CutRequest, ExchangeSpec, FiniteScope, PartitionWork, PhysicalDataflow,
    ProducerCompletion, ResidencyPlan, StageSpec, WorkCompletion, TransferBlock,
)
from demiflow.execution.contracts.dataflow_codec import (
    compute_participant_id, compute_physical_digest, compute_whole_work_id,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import STATE_MEDIA_TYPE, RECORD_FRAMES_MEDIA_TYPE, encode_frame
from demiflow.execution.contracts.transport import transfer_document
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.exchange import dataflow_channels as exchange
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_x import make_record


def _channel(name, producer, consumer, *, mode='durable_incremental'):
    return ExchangeSpec(name, identity(['edge', name]), (producer,), (consumer,), mode,
        'forward', (), f'scope-{name}' if mode == 'finite_sealed' else None,
        2, 8, 16384, 65536, 'local', 'original exchange')


def _services(store):
    return SimpleNamespace(store=store, bounds=store._bounds, check_stop=lambda: None,
                           assignment=SimpleNamespace(plan_revision=1))


def _put(store, value, media):
    raw = document(value)
    return store.put(iter((raw,)), max_bytes=len(raw), media_type=media)


def _read(store, ref):
    return b''.join(store.read(ref, max_bytes=ref.size_bytes))


def _stage(partition):
    return StageSpec(f'stage-{partition}', (identity(['occurrence', partition]),), (partition,),
        ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 65536}), 1, 1, 1, 65536, 0, 0, ())


def _physical(store, scopes, *specs):
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    partitions = sorted({part for spec in specs for part in spec.producer_partitions + spec.consumer_partitions})
    physical = PhysicalDataflow(
        schema='demiflow.physical_dataflow.v3', dag_id=identity('dag'), plan_id=identity('plan'), plan_revision=1,
        stages=tuple(_stage(partition) for partition in partitions), exchanges=specs,
        residency=ResidencyPlan((), 0, 0, 0), scopes=scopes, sources=(), splits=(), policy=policy,
        bounds=store._bounds, recovery='checkpoint', limitations=(), constants_ref=_put(store, {}, 'application/json'),
    )
    return replace(physical, plan_id=compute_physical_digest(physical))


def _completion(physical, refs, *, partition='p1', reason='source_exhausted'):
    stage = f'stage-{partition}'
    action = 'action-1'
    revision = physical.plan_revision
    return WorkCompletion('demiflow.work_completion.v1', 'run-1', action, 1, 'fence',
        physical.plan_id, revision, stage, partition, compute_whole_work_id(action, revision, stage, partition),
        compute_participant_id(stage, partition), 'allocation', 'boot', 3, (), {},
        {name: {'kind': 'whole_frontier', 'state_ref': asdict(ref)} for name, ref in refs.items()},
        (), (), {}, reason)


def _frontier(*, closed=(), emitted=(), durable=None, consumed=None):
    deliveries = dict(durable or {})
    tails = {}
    for value in deliveries.values():
        last = value['last_route_sequence']
        if last is not None:
            targets = tails.setdefault(value['edge_id'], {})
            targets[value['target_partition']] = max(last, targets.get(value['target_partition'], -1))
    return {'closed_inputs': list(closed), 'emitted_eoi': list(emitted),
            'durable_deliveries': deliveries, 'consumed_deliveries': dict(consumed or {}),
            'transport_tails': tails}


def _cut(value, ident='one', *, allocation=None, epoch=None, route_epoch=2):
    work = PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id, value.partition_id, (), ())
    return CutRequest(identity(['cut', ident]), 1, value.plan_revision, route_epoch, (value.participant_id,), False,
        schema='demiflow.dataflow_cut_request.v4',
        work_assignments={work.work_id: (allocation or value.allocation_id, value.boot_id, epoch or value.assignment_epoch)},
        work_specs={work.work_id: work}, chunk_frontiers={}, handoff_completions={})


def _snapshot(state, physical, store, frontier, *, reason='source_exhausted'):
    work = _completion(physical, {}, reason=reason)
    refs = exchange.snapshot_channels(state, cut=None, store=store, work_id=work.work_id, frontier=frontier)
    return _completion(physical, refs, reason=reason), refs


def test_whole_channel_refs_bind_two_cuts_and_restore_the_same_ledgers(tmp_path):
    with store_fixture(tmp_path) as (_, store, _port):
        inbound = _channel('incoming', 'p0', 'p1')
        outbound = _channel('outgoing', 'p1', 'p2')
        physical = _physical(store, (), inbound, outbound)
        services = _services(store)
        state = exchange.open_channels(physical.exchanges, services=services)
        state.mark_eoi(inbound.channel_id, 'p0')
        state.restore_channel(outbound.channel_id, {**state.snapshot_document(outbound.channel_id),
            'sequence_next': 1})  # Original historical frontier for this retained row.
        seq = 0  # Original producer route ordinal; the channel never issues it.
        record = make_record({'result': 1}, sequence=seq)
        state.enqueue(outbound.channel_id, seq, exchange.encode_record(record, bounds=physical.bounds))
        (routed,), wire = exchange._route_record_document(
            record, spec=outbound, state=state.routing, bounds=physical.bounds)
        delivery_id = identity(['producer-delivery-v3', 'p1', routed.delivery_id])
        exchange.reserve_credit(outbound.channel_id, 'p2', rows=1, size_bytes=record.encoded_bytes,
                                operation_id=delivery_id, state=state)
        frame = encode_frame(record, physical.bounds)
        row_ref = store.put(iter((frame,)), max_bytes=len(frame), media_type=RECORD_FRAMES_MEDIA_TYPE)
        block = TransferBlock('demiflow.transfer_block.v1', delivery_id, 1, record.encoded_bytes, row_ref, None)
        delivery = {'delivery_id': delivery_id, 'producer_partition': 'p1', 'target_partition': 'p2',
            'edge_id': outbound.edge_id, 'block': transfer_document(block, bounds=store._bounds),
            'route_epoch': outbound.route_epoch, 'first_route_sequence': 0, 'last_route_sequence': 0}
        consumed = identity(['known consumed'])
        completion, refs = _snapshot(state, physical, store, _frontier(emitted=(outbound.edge_id,),
            durable={delivery_id: delivery}, consumed={consumed: inbound.channel_id}))
        original = {name: _read(store, ref) for name, ref in refs.items()}
        facts = exchange.read_completion_frontiers(completion, physical=physical, store=store, bounds=physical.bounds)
        assert facts['incoming']['channel_state']['eoi'] == ['p0']
        assert facts['incoming']['consumed_deliveries'] == {consumed: inbound.channel_id}
        assert facts['outgoing']['durable_deliveries'] == {delivery_id: delivery}
        assert all('cut_id' not in doc and 'cut_id' not in doc['channel_state'] for doc in facts.values())
        cuts = [_cut(completion, ident) for ident in ('one', 'two')]
        from demiflow.execution.checkpoint.residency import frontier
        from demiflow.execution.contracts.dataflow import CutContribution, WORK_COMPLETION_MEDIA
        from demiflow.execution.contracts.dataflow_codec import encode_wire
        raw = encode_wire(completion, type_name='WorkCompletion', bounds=physical.bounds)
        completion_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        contribution = CutContribution(cuts[0].cut_id, completion.participant_id, completion.boot_id,
            (), {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v4',
            work_id=completion.work_id, allocation_id=completion.allocation_id, assignment_epoch=3,
            completion_ref=completion_ref)
        terminal = frontier(contribution, 'p1', store, physical.bounds, physical=physical)
        assert terminal['emitted_eoi'] == [outbound.edge_id]
        assert terminal['consumed_deliveries'] == {consumed: inbound.channel_id}
        assert terminal['durable_deliveries'] == {delivery_id: delivery}
        assert contribution.operator_states == {}
        projections = [exchange.bind_completion_channels(completion, cut=cut, physical=physical,
                       store=store, bounds=physical.bounds) for cut in cuts]
        assert all(refs[name] != projections[0][name] != projections[1][name] for name in refs)
        assert exchange.bind_completion_channels(completion, cut=cuts[0], physical=physical,
                store=store, bounds=physical.bounds) == projections[0]
        assert {name: _read(store, ref) for name, ref in refs.items()} == original
        for cut, projection in zip(cuts, projections):
            bound = json.loads(_read(store, projection['outgoing']))
            assert bound['cut_id'] == cut.cut_id and bound['work_id'] == completion.work_id
            assert bound['durable_deliveries'] == {delivery_id: delivery}
            children = exchange.channel_material_refs(bound, media_type=exchange.CHANNEL_STATE_MEDIA_V6)
            assert children == exchange.channel_material_refs(
                facts['outgoing'], media_type=exchange.CHANNEL_COMPLETION_MEDIA_V4)
            assert row_ref in children
            restored = exchange.restore_channels(physical.exchanges, projection, services=services)
            assert restored.eoi_partitions('incoming') == ('p0',)
            assert restored.buffer_items('outgoing') == state.buffer_items('outgoing')
            assert restored.outstanding_leases() == state.outstanding_leases()


@pytest.mark.parametrize('fault, code', [
    ('other-work', 'FENCED'), ('other-owner', 'FENCED'), ('old-cut', 'INVALID_CONTRACT'),
    ('old-state', 'CORRUPT_ARTIFACT'), ('route-epoch', 'FENCED'), ('missing-channel', 'CORRUPT_ARTIFACT'),
    ('unproven-input', 'CAPACITY_PENDING'), ('foreign-consumption', 'CORRUPT_ARTIFACT'),
    ('reader-credit', 'CORRUPT_ARTIFACT'), ('budget', 'BUDGET_EXCEEDED'),
])
def test_whole_channel_fails_closed_on_wrong_evidence(tmp_path, fault, code):
    with store_fixture(tmp_path) as (_, store, _port):
        inbound = _channel('incoming', 'p0', 'p1')
        physical = _physical(store, (), inbound)
        state = exchange.open_channels((inbound,), services=_services(store))
        state.mark_eoi(inbound.channel_id, 'p0')
        completion, refs = _snapshot(state, physical, store, _frontier())
        cut = _cut(completion)
        doc = json.loads(_read(store, refs['incoming']))
        if fault == 'other-work':
            doc['work_id'] = identity('wrong work')
        elif fault == 'other-owner':
            cut = _cut(completion, allocation='wrong-allocation', epoch=4)
        elif fault == 'old-cut':
            cut = CutRequest(cut.cut_id, cut.sequence, cut.plan_revision, cut.route_epoch, cut.participants, cut.final)
        elif fault == 'old-state':
            refs = exchange.snapshot_channels(state, cut=cut, store=store)
            completion = _completion(physical, refs)
        elif fault == 'route-epoch':
            cut = _cut(completion, route_epoch=3)
        elif fault == 'missing-channel':
            completion = _completion(physical, {})
        elif fault == 'unproven-input':
            doc['channel_state']['eoi'] = []
        elif fault == 'foreign-consumption':
            doc['consumed_deliveries'] = {identity('delivery'): 'wrong-channel'}
        elif fault == 'reader-credit':
            doc['channel_state']['readers']['p1']['rows_left'] += 1
        elif fault == 'budget':
            physical = replace(physical, bounds=replace(physical.bounds, max_state_bytes=32))
        if fault in {'other-work', 'unproven-input', 'foreign-consumption', 'reader-credit'}:
            completion = _completion(physical, {'incoming': _put(store, doc, exchange.CHANNEL_COMPLETION_MEDIA_V4)})
        with pytest.raises(DataflowError) as denied:
            exchange.bind_completion_channels(completion, cut=cut, physical=physical,
                                              store=store, bounds=physical.bounds)
        assert denied.value.code == code


def test_early_closure_survives_wrapping_without_inventing_eoi(tmp_path):
    with store_fixture(tmp_path) as (_, store, _port):
        inbound = _channel('incoming', 'p0', 'p1', mode='memory_incremental')
        outbound = _channel('outgoing', 'p1', 'p2', mode='memory_incremental')
        physical = _physical(store, (), inbound, outbound)
        state = exchange.open_channels(physical.exchanges, services=_services(store))
        state.mark_output_stopped(outbound.channel_id, 'p1')
        completion, _ = _snapshot(state, physical, store, _frontier(closed=(inbound.edge_id,)),
                                  reason='terminal_satisfied')
        refs = exchange.bind_completion_channels(completion, cut=_cut(completion), physical=physical,
                                                  store=store, bounds=physical.bounds)
        input_doc = json.loads(_read(store, refs['incoming']))
        assert input_doc['closed_inputs'] == [inbound.edge_id]
        assert input_doc['eoi'] == []
        assert json.loads(_read(store, refs['outgoing']))['emitted_eoi'] == []
        exchange.reserve_credit(outbound.channel_id, 'p2', rows=1, size_bytes=16,
                                operation_id=identity('live memory delivery'), state=state)
        with pytest.raises(DataflowError, match='non-durable outstanding delivery'):
            exchange.snapshot_channels(state, cut=None, store=store, work_id=completion.work_id,
                                       frontier=_frontier(closed=(inbound.edge_id,)))


def test_completion_preserves_a_real_finite_seal_but_rejects_foreign_members(tmp_path):
    with store_fixture(tmp_path) as (_, store, _port):
        finite = _channel('finite', 'p0', 'p1', mode='finite_sealed')
        scope = FiniteScope(finite.scope_id, 1, ('p0',), 'input_eoi')
        physical = _physical(store, (scope,), finite)
        state = exchange.open_channels((finite,), services=_services(store))
        state.mark_eoi(finite.channel_id, 'p0')
        manifest = _put(store, {'rows': 0}, 'application/json')
        producer = ProducerCompletion(partition_id='p0', generation=1, status='succeeded',
                                      last_sequence=-1, manifest_ref=manifest)
        seal = exchange.seal_scope(finite.scope_id, (producer,), store=store)
        state.set_seal(finite.channel_id, seal)
        completion, refs = _snapshot(state, physical, store, _frontier())
        bound = exchange.bind_completion_channels(completion, cut=_cut(completion), physical=physical,
                                                   store=store, bounds=physical.bounds)
        assert exchange.channel_material_refs(json.loads(_read(store, bound['finite'])),
                                              media_type=exchange.CHANNEL_STATE_MEDIA_V6) == (seal,)
        assert exchange.channel_material_refs(json.loads(_read(store, refs['finite'])),
                                              media_type=exchange.CHANNEL_COMPLETION_MEDIA_V4) == (seal,)
        bad = exchange.seal_scope(finite.scope_id, (replace(producer, partition_id='wrong-member'),), store=store)
        with pytest.raises(DataflowError, match='cannot replace'):
            state.set_seal(finite.channel_id, bad)
        assert state.seal_ref(finite.channel_id) == seal
        # A fresh channel still must authenticate complete finite membership
        # when a previously saved artifact is presented for cut adoption.
        unverified = exchange.open_channels((finite,), services=_services(store))
        unverified.mark_eoi(finite.channel_id, 'p0')
        unverified.set_seal(finite.channel_id, bad)
        completion, _ = _snapshot(unverified, physical, store, _frontier())
        with pytest.raises(DataflowError, match='original finite scope'):
            exchange.bind_completion_channels(completion, cut=_cut(completion), physical=physical,
                                               store=store, bounds=physical.bounds)


def test_original_finite_producer_fact_survives_whole_completion_and_cut(tmp_path):
    from demiflow.execution.storage.segments import SegmentForest
    with store_fixture(tmp_path) as (_, store, _port):
        finite = _channel('finite', 'p1', 'p2', mode='finite_sealed')
        scope = FiniteScope(finite.scope_id, 1, ('p1',), 'input_eoi')
        physical = _physical(store, (scope,), finite)
        state = exchange.open_channels((finite,), services=_services(store))
        manifest = SegmentForest(store, physical.bounds).seal()
        member = ProducerCompletion('p1', finite.route_epoch, 'succeeded', -1, manifest)
        state.register_completion(finite.channel_id, member)
        value, refs = _snapshot(state, physical, store, _frontier(emitted=(finite.edge_id,)))
        value = replace(value, buffers=(manifest,))
        docs = exchange.read_completion_frontiers(value, physical=physical, store=store, bounds=physical.bounds)
        assert exchange.channel_producer_completions(docs['finite']['channel_state']) == (member,)
        wrapped = exchange.bind_completion_channels(value, cut=_cut(value), physical=physical,
                                                     store=store, bounds=physical.bounds)
        assert exchange.channel_material_refs(json.loads(_read(store, wrapped['finite'])),
                                               media_type=exchange.CHANNEL_STATE_MEDIA_V6) == (manifest,)
        corrupted = json.loads(_read(store, refs['finite']))
        corrupted['channel_state']['completions'][0]['last_sequence'] = 100
        bad = _put(store, corrupted, exchange.CHANNEL_COMPLETION_MEDIA_V4)
        value = replace(value, channels={'finite': {'kind': 'whole_frontier', 'state_ref': asdict(bad)}})
        with pytest.raises(DataflowError, match='original range'):
            exchange.read_completion_frontiers(value, physical=physical, store=store, bounds=physical.bounds)


def test_stopped_output_needs_explicit_original_proof_in_both_recovery_carriers(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        outbound = _channel('stopped', 'p1', 'p2')
        physical = _physical(store, (), outbound)
        state = exchange.open_channels((outbound,), services=_services(store))
        incomplete, _ = _snapshot(state, physical, store, _frontier(), reason='terminal_satisfied')
        with pytest.raises(DataflowError, match='original output tail'):
            exchange.read_completion_frontiers(incomplete, physical=physical, store=store, bounds=physical.bounds)

        state.mark_output_stopped(outbound.channel_id, 'p1')
        value, _ = _snapshot(state, physical, store, _frontier(), reason='terminal_satisfied')
        docs = exchange.read_completion_frontiers(value, physical=physical, store=store, bounds=physical.bounds)
        assert docs['stopped']['channel_state']['stopped'] == ['p1']
        assert not docs['stopped']['emitted_eoi']
        cut = _cut(value)
        ordinary = exchange.snapshot_channels(state, cut=cut, store=store)
        contribution = SimpleNamespace(cut_id=cut.cut_id, channels={name: asdict(ref) for name, ref in ordinary.items()})
        assert exchange.read_cut_output_stops(contribution, partition='p1', physical=physical,
            store=store, bounds=physical.bounds, material_roots=set(ordinary.values())) == ('stopped',)
        with pytest.raises(DataflowError, match='original cut'):
            exchange.read_cut_output_stops(SimpleNamespace(cut_id=identity('other cut'), channels=contribution.channels),
                partition='p1', physical=physical, store=store, bounds=physical.bounds,
                material_roots=set(ordinary.values()))


@pytest.mark.parametrize('routing', ['forward', 'rebalance'])
def test_stopped_partition_waits_only_for_its_reachable_consumers(tmp_path, routing):
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from test_module_11_delivery_identity import Endpoint
    with store_fixture(tmp_path) as (_, store, _):
        spec = replace(_channel('pairs', 'p1', 'p2'), routing=routing,
            producer_partitions=('p1', 'p3'), consumer_partitions=('p2', 'p4'))
        ledger = DeliveryExchange(bounds=store._bounds, physical=_physical(store, (), spec), store=store)
        endpoints = {part: Endpoint(part) for part in (*spec.producer_partitions, *spec.consumer_partitions)}
        for part, endpoint in endpoints.items():
            endpoint.logical_worker_identity = ((part + '-allocation', part + '-boot'), (identity(part), 1))
        ledger.record_input_satisfied(spec.edge_id, 'p2')
        closed = list(ledger.close_satisfied_outputs(spec, endpoints))
        if routing == 'forward':
            assert [target for target, _ in closed] == [endpoints['p1']]
            assert ledger.parked_work_ready({'p1'}, (spec,))
            assert not ledger.parked_work_ready({'p3'}, (spec,))
            assert ledger.record_output_stopped(spec, 'p1')
        else:
            assert not closed
            with pytest.raises(DataflowError, match='every original consumer'):
                ledger.record_output_stopped(spec, 'p1')
        with pytest.raises(DataflowError, match='every original consumer'):
            ledger.record_output_stopped(spec, 'p3')
        ledger.record_input_satisfied(spec.edge_id, 'p4')
        ledger.record_output_stopped(spec, 'p1')
        relayed = list(ledger._relay_stopped_members(spec, 'p1', endpoints))
        assert {command['producer_partition'] for _, command in relayed} == {'p1'}
        assert {target for target, _ in relayed} == {endpoints[p] for p in
            (('p2',) if routing == 'forward' else ('p2', 'p4'))}
        runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
        runner.partition, runner._exchange = 'p2', {spec.edge_id: spec}
        runner.e = SimpleNamespace(_input_specs=(spec,))
        runner._closed_inputs, runner._finished_inputs = {spec.edge_id}, set()
        runner._drained_inputs = {(spec.edge_id, 'p1')}
        assert runner._closed_inputs_drained() is (routing == 'forward')


def test_restored_durable_wave_uses_acknowledged_completion_and_stop_before_choosing(tmp_path):
    from demiflow.execution.contracts.dataflow import (
        WORK_COMPLETION_MEDIA, CutContribution, RecoveryImage, RECOVERY_IMAGE_SCHEMA)
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.action_driver.durable_residency import DurableResidency
    from demiflow.execution.checkpoint.residency import DURABLE_SCHEMA
    from demiflow.execution.exchange.deliveries import DeliveryExchange

    with store_fixture(tmp_path) as (_, store, _):
        spec = _channel('tail', 'p1', 'p2')
        physical = _physical(store, (), spec)
        state = exchange.open_channels((spec,), services=_services(store))
        state.mark_output_stopped(spec.channel_id, 'p1')
        value, _ = _snapshot(state, physical, store, _frontier(), reason='terminal_satisfied')
        wire = encode_wire(value, type_name='WorkCompletion', bounds=store._bounds)
        root = store.put(iter((wire,)), max_bytes=len(wire), media_type=WORK_COMPLETION_MEDIA)
        cut = _cut(value)
        refs = exchange.bind_completion_channels(value, cut=cut, physical=physical, store=store, bounds=store._bounds)
        typed = CutContribution(cut.cut_id, value.participant_id, value.boot_id, (), {},
            {key: asdict(ref) for key, ref in refs.items()}, (), (), {}, False,
            schema='demiflow.dataflow_cut_contribution.v4', work_id=value.work_id,
            allocation_id=value.allocation_id, assignment_epoch=value.assignment_epoch, completion_ref=root)
        image = RecoveryImage(identity('confirmed-stop'), cut, (typed,), {}, (), schema=RECOVERY_IMAGE_SCHEMA,
            completed_work={value.work_id: root}, resume_work_ids=(), material_roots=(root, *refs.values()))
        prior = {'schema': DURABLE_SCHEMA, 'active_stages': [value.stage_id], 'visited_stages': [],
                 'completed_stages': [], 'phase_complete': False, 'deliveries': {}, 'edge_eoi': [],
                 'satisfied_inputs': [[spec.edge_id, 'p2']]}
        ledger = DeliveryExchange(bounds=store._bounds, physical=physical, store=store)
        graph = SimpleNamespace(action_id=value.action_id, sources=physical.stages[0].occurrences)

        def restore_original_output():
            assert ledger.consumers_satisfied(spec.edge_id, ('p2',))
            docs = exchange.read_completion_frontiers(value, physical=physical, store=store, bounds=physical.bounds)
            for producer in docs[spec.channel_id]['channel_state']['stopped']:
                ledger.record_output_stopped(spec, producer)

        def assert_original_custody(actual_image, actual_prior):
            # This component receives an already authenticated original image.
            # The real 13/run-entry proof is tested in module_11_cold_park_provider.
            assert actual_image is image and actual_prior is prior

        restored = DurableResidency(physical, graph, ledger, bounds=store._bounds, prior=prior, image=image,
            assert_recovered_custody=assert_original_custody, restore_outputs=restore_original_output)
        assert restored.completed == {'p1'}
        assert restored.partition_groups[restored.active_index] == ('p2',)
        assert restored.final(True, completed_work_ids=frozenset(image.completed_work), chunk_frontiers={})
        assert not restored.final(True, completed_work_ids=frozenset(), chunk_frontiers={})


def test_original_completion_accepts_only_tighter_resume_validation_bounds(tmp_path):
    with store_fixture(tmp_path) as (_, store, _port):
        inbound = _channel('incoming', 'p0', 'p1')
        physical = _physical(store, (), inbound)
        state = exchange.open_channels(physical.exchanges, services=_services(store))
        state.mark_eoi(inbound.channel_id, 'p0')
        completion, refs = _snapshot(state, physical, store,
            {**_frontier(), 'transport_tails': {}})
        original = {key: _read(store, ref) for key, ref in refs.items()}
        tighter = replace(physical.bounds, timeout_ms=max(1, physical.bounds.timeout_ms // 2))
        facts = exchange.read_completion_frontiers(completion, physical=physical, store=store, bounds=tighter)
        assert facts['incoming']['channel_state']['eoi'] == ['p0']
        assert original == {key: _read(store, ref) for key, ref in refs.items()}
        for field in ('timeout_ms', 'max_control_bytes', 'max_state_bytes'):
            larger = replace(tighter, **{field: getattr(physical.bounds, field) + 1})
            with pytest.raises(DataflowError, match='bounded physical ceilings'):
                exchange.read_completion_frontiers(completion, physical=physical, store=store, bounds=larger)
        with pytest.raises(DataflowError):
            exchange.read_completion_frontiers(completion, physical=physical, store=store,
                bounds=replace(tighter, max_control_bytes=1))
