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
