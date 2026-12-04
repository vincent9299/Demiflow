"""Finite producer waves retain real material without inventing consumer seals."""
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import FiniteScope
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.boundary_proof import prove_local_boundaries
from demiflow.execution.exchange.local_capture import persist_completion_boundary
from test_d14_boundary_proof import evidence, fixture
from test_finite_boundary_proof import finite_fixture
from test_runtime_v3_artifact_accounting import store_fixture


def wave(store, *, two_producers, total=4):
    items, completed = finite_fixture(store, total=total, position=total, exact=True)
    bounds, store, graph, physical, cut, works, boundaries = items
    work, spec = works['p'], physical.exchanges[0]
    if two_producers:
        old_doc, = channels.read_completion_frontiers(completed, physical=physical,
            store=store, bounds=bounds).values()
        member, = channels.channel_producer_completions(old_doc['channel_state'])
        spec = replace(spec, producer_partitions=('p', 'future-p'), routing='broadcast')
        physical = replace(physical, exchanges=(spec,),
            stages=(replace(physical.stages[0], partitions=spec.producer_partitions), physical.stages[1]),
            scopes=(FiniteScope(spec.scope_id, spec.route_epoch, spec.producer_partitions, 'input_eoi'),))
        state = channels.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
        state.register_completion(spec.channel_id, member)
        refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
            frontier=dict(closed_inputs=[], emitted_eoi=[spec.edge_id], durable_deliveries={},
                consumed_deliveries={}, transport_tails={}), exact_coverage=old_doc['exact_coverage'])
        completed = replace(completed, channels={key: dict(kind='whole_frontier', state_ref=asdict(ref))
            for key, ref in refs.items()})
    output = dict(fixture()[-1][work.work_id]['outputs'][0], rows=total, end_output=total, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    ref = persist_completion_boundary(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
    completed = replace(completed, schema='demiflow.work_completion.v2', boundary_ref=ref)
    partial = replace(cut, participants=(completed.participant_id,), work_specs={work.work_id: work},
        work_assignments={work.work_id: cut.work_assignments[work.work_id]})
    return (bounds, store, graph, physical, cut, works, boundaries), partial, completed


def prove(items, cut, completed, boundaries=None):
    bounds, store, graph, physical, _, works, _ = items
    boundaries = {} if boundaries is None else boundaries
    return prove_local_boundaries(boundaries, cut=cut, physical=physical, graph=graph, store=store,
        bounds=bounds, delivery_evidence=evidence(boundaries, cut, graph, bounds), terminal_evidence={},
        completed_evidence={completed.work_id: completed})


@pytest.mark.parametrize('two_producers,total', [(True, 4), (False, 4), (False, 0)])
def test_nonfinal_wave_verifies_only_real_producer_and_preserves_original_material(tmp_path, two_producers, total):
    with store_fixture(tmp_path) as (_, store, _):
        items, partial, completed = wave(store, two_producers=two_producers, total=total)
        original = completed.buffers[0]
        before = b''.join(store.read(original, max_bytes=max(1, original.size_bytes)))
        proof = prove(items, partial, completed)
        assert set(proof.completed_digests) == {completed.work_id}
        assert set(proof.next_prefixes) == {completed.work_id}
        assert not proof.next_prefixes[completed.work_id]['inputs']
        assert b''.join(store.read(original, max_bytes=max(1, original.size_bytes))) == before
        # The same partial wave cannot claim a final cut or consumer completion.
        with pytest.raises(DataflowError, match='successful producer|consumer coverage'):
            prove(items, replace(partial, final=True), completed)


def test_actual_consumer_still_requires_every_original_producer(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, partial, completed = wave(store, two_producers=True)
        with pytest.raises(DataflowError, match='successful producer'):
            prove(items, items[4], completed, items[-1])


def test_actual_consumer_does_not_turn_missing_ranges_into_producer_custody(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        items, partial, completed = wave(store, two_producers=False)
        boundaries = items[-1]
        boundary = boundaries[items[5]['c'].work_id]
        boundary['inputs'][0]['coverage']['ranges'] = [[0, 3]]
        output = boundary['outputs'][0]
        output['input_slices'][0]['coverage'] = boundary['inputs'][0]['coverage']
        output['output_id'] = contract.checkpoint_output_id(output, work_id=boundary['work_id'], bounds=items[0])
        with pytest.raises(DataflowError, match='consumer coverage'):
            prove(items, items[4], completed, boundaries)


def active_sealed(store, *, total=4, include_consumer=True, sealed=True):
    """Build real original channel/frontier artifacts without natural EOF proof."""
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.recovery_contract import identity, document
    items, partial, completed = wave(store, two_producers=False, total=total)
    bounds, store, graph, physical, full, works, consumer_boundaries = items
    work, spec = works['p'], physical.exchanges[0]
    request = full if include_consumer else partial
    doc, = channels.read_completion_frontiers(completed, physical=physical, store=store, bounds=bounds).values()
    member, = channels.channel_producer_completions(doc['channel_state'])
    state = channels.open_channels((spec,), services=SimpleNamespace(store=store, bounds=bounds, check_stop=lambda: None))
    if sealed:
        state.register_completion(spec.channel_id, member)
    # Sent producer EOI is in the worker frontier. Input channel EOI stays empty.
    refs = channels.snapshot_channels(state, cut=request, store=store)
    assert state.eoi_partitions(spec.channel_id) == ()
    frontier = dict(schema='demiflow.worker-frontier.v6', nodes=[], splits=[], inputs=[],
        finished_ports=[], closed_inputs=[], closed_outputs=[], durable_deliveries={},
        emitted_eoi=[spec.edge_id] if sealed else [], metrics={}, event_sequence=1, consumed_deliveries={},
        memory_frontiers={}, transport_tails={}, finite_reads={})
    raw = document(frontier)
    frontier_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    states = {identity(['worker-frontier', work.partition_id]): frontier_ref}
    if not sealed:
        from demiflow.execution.storage.segments import block_totals
        _, size = block_totals(store, member.manifest_ref, bounds)
        raw = document(dict(ref=asdict(member.manifest_ref), count=total, bytes=size))
        states[identity(['finite-spool', spec.channel_id])] = store.put(iter((raw,)),
            max_bytes=len(raw), media_type='application/json')
    boundary = fixture()[-1][work.work_id]
    boundary.update(schema=contract.LOCAL_BOUNDARY_SCHEMA_V2,
                    prefix=dict(inputs=[], outputs=[], output_positions=[]))
    output = dict(boundary['outputs'][0], rows=total, end_output=total, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    boundary['outputs'] = [output]
    raw = contract.encode_local_boundary(boundary, bounds=bounds)
    boundary_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=contract.LOCAL_BOUNDARY_MEDIA_V2)
    contribution = CutContribution(request.cut_id, completed.participant_id, completed.boot_id,
        (), states,
        {key: asdict(ref) for key, ref in refs.items()}, (), (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v5', work_id=work.work_id,
        allocation_id=completed.allocation_id, assignment_epoch=completed.assignment_epoch,
        local_boundary_ref=boundary_ref)
    boundaries = {**(consumer_boundaries if include_consumer else {}), work.work_id: boundary}
    args = dict(cut=request, physical=physical, graph=graph, store=store, bounds=bounds,
        delivery_evidence=evidence(boundaries, request, graph, bounds), terminal_evidence={},
        active_contributions={work.work_id: contribution})
    return boundaries, contribution, frontier, args


@pytest.mark.parametrize('total', [0, 4])
def test_nonfinal_open_finite_output_uses_original_spool_without_seal_or_eoi(tmp_path, total):
    with store_fixture(tmp_path) as (_, store, _):
        boundaries, contribution, frontier, args = active_sealed(store, total=total,
            include_consumer=False, sealed=False)
        proof = prove_local_boundaries(boundaries, **args)
        assert not proof.completed_digests and not frontier['emitted_eoi']
        assert set(proof.boundary_digests) == {contribution.work_id}
        with pytest.raises(DataflowError, match='successful producer'):
            prove_local_boundaries(boundaries, **dict(args, cut=replace(args['cut'], final=True),
                active_contributions={contribution.work_id: replace(contribution, final=True)}))


@pytest.mark.parametrize('fault', ['consumer', 'missing', 'count', 'bytes', 'logical', 'body'])
def test_open_finite_output_cannot_claim_consumer_or_unproved_spool(tmp_path, fault):
    import json
    from demiflow.execution.contracts.recovery_contract import identity, document
    with store_fixture(tmp_path) as (_, store, _):
        boundaries, contribution, frontier, args = active_sealed(store,
            include_consumer=fault == 'consumer', sealed=False)
        key = identity(['finite-spool', args['physical'].exchanges[0].channel_id])
        states = dict(contribution.operator_states)
        if fault == 'missing':
            states.pop(key)
        elif fault in ('count', 'bytes', 'body'):
            ref = states[key]
            value = json.loads(b''.join(store.read(ref, max_bytes=ref.size_bytes)))
            if fault == 'body':
                value['ref']['digest'] = 'f' * 64
            else:
                value[fault] += 1
            raw = document(value)
            states[key] = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
        elif fault == 'logical':
            output = boundaries[contribution.work_id]['outputs'][0]
            output.update(rows=5, end_output=5)
            output['output_id'] = contract.checkpoint_output_id(output, work_id=contribution.work_id, bounds=args['bounds'])
        contribution = replace(contribution, operator_states=states)
        args['active_contributions'] = {contribution.work_id: contribution}
        with pytest.raises(DataflowError):
            prove_local_boundaries(boundaries, **args)


@pytest.mark.parametrize('total,include_consumer', [(4, True), (0, True), (4, False)])
def test_active_finite_seal_and_saved_sent_eoi_prove_without_natural_work_completion(tmp_path, total, include_consumer):
    with store_fixture(tmp_path) as (_, store, _):
        boundaries, contribution, frontier, args = active_sealed(store, total=total, include_consumer=include_consumer)
        proof = prove_local_boundaries(boundaries, **args)
        assert not proof.completed_digests
        assert set(proof.boundary_digests) == set(boundaries)
        assert contribution.completion_ref is None
        if not include_consumer:
            with pytest.raises(DataflowError, match='consumer coverage'):
                prove_local_boundaries(boundaries, **dict(args, cut=replace(args['cut'], final=True),
                    active_contributions={contribution.work_id: replace(contribution, final=True)}))


@pytest.mark.parametrize('fault', ['missing', 'owner', 'sent_eoi', 'channel_cut', 'generation',
                                  'manifest_count', 'logical_count', 'coverage'])
def test_active_finite_capture_keeps_all_original_owner_material_and_coverage_guards(tmp_path, fault):
    import json
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import identity, document
    with store_fixture(tmp_path) as (_, store, _):
        boundaries, contribution, frontier, args = active_sealed(store)
        physical, bounds = args['physical'], args['bounds']
        spec, = physical.exchanges
        if fault == 'missing':
            args['active_contributions'] = {}
        elif fault == 'owner':
            contribution = replace(contribution, boot_id='foreign-boot')
        elif fault == 'sent_eoi':
            frontier['emitted_eoi'] = []
            raw = document(frontier)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
            contribution = replace(contribution, operator_states={identity(['worker-frontier', 'p']): ref})
        elif fault in ('channel_cut', 'generation', 'manifest_count'):
            ref = ArtifactRef(**dict(contribution.channels[spec.channel_id]))
            value = json.loads(b''.join(store.read(ref, max_bytes=ref.size_bytes)))
            if fault == 'channel_cut': value['cut_id'] = 'f' * 64
            elif fault == 'generation': value['completions'][0]['generation'] += 1
            else: value['completions'][0]['last_sequence'] += 1
            raw = document(value)
            changed = store.put(iter((raw,)), max_bytes=len(raw), media_type=ref.media_type)
            contribution = replace(contribution, channels={spec.channel_id: asdict(changed)})
        elif fault == 'logical_count':
            output = boundaries[contribution.work_id]['outputs'][0]
            output.update(rows=5, end_output=5)
            output['output_id'] = contract.checkpoint_output_id(output, work_id=contribution.work_id, bounds=bounds)
        else:
            consumer = next(value for key, value in boundaries.items() if key != contribution.work_id)
            consumer['inputs'][0]['coverage']['ranges'] = [[0, 3]]
            output = consumer['outputs'][0]
            output['input_slices'][0]['coverage'] = consumer['inputs'][0]['coverage']
            output['output_id'] = contract.checkpoint_output_id(output, work_id=consumer['work_id'], bounds=bounds)
        if fault != 'missing':
            args['active_contributions'] = {contribution.work_id: contribution}
        args['delivery_evidence'] = evidence(boundaries, args['cut'], args['graph'], bounds)
        with pytest.raises(DataflowError):
            prove_local_boundaries(boundaries, **args)
