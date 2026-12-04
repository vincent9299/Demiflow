"""13 checks real 11 completion/boundary bytes and the original stop authority.

The sealed graph and journal are explicit component seams. Finite manifests,
completion carriers, boundary binding and codecs use the current providers.
"""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.checkpoint import satisfaction
from demiflow.execution.contracts.dataflow import CutContribution, thaw_json, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction
from demiflow.execution.exchange import dataflow_channels as channels
from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage, FiniteBoundaryVerifier
from demiflow.execution.exchange.local_capture import persist_completion_boundary, bind_completed_boundary
from test_module_11_finite_unused import authorized, setup
from test_module_13_input_gap_contracts import bare
from test_runtime_v3_artifact_accounting import store_fixture
from test_finite_boundary_proof import consumer_completion, finite_fixture


def test_original_take_authorizes_unused_tail_at_later_actual_boundary(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        items, producer = finite_fixture(store)
        bounds, store, physical, spec, member, state = setup(items, producer)
        _, _, graph, _, cut, works, boundaries = items
        graph = replace(graph, nodes=tuple(replace(n, kind='terminal')
            if n.occurrence_id == graph.terminals[0] else n for n in graph.nodes))
        work = works['c']
        raw = thaw_json(authorized(items))
        raw.pop('proof_digest'); raw.pop('satisfaction_id')
        raw['kind'] = 'action_take'
        proof = make_work_satisfaction(raw, bounds=bounds)
        exact = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
            consumed_positions={'p':2}, work_satisfactions=(proof,), store=store, bounds=bounds)
        refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
            frontier=dict(closed_inputs=[spec.edge_id], emitted_eoi=[], durable_deliveries={},
                consumed_deliveries={}, transport_tails={}), exact_coverage=exact)
        boundary = boundaries[work.work_id]
        natural = persist_completion_boundary(work=work, inputs=boundary['inputs'], outputs=boundary['outputs'],
            pending_inputs=[], gaps=[], prefix=boundary['prefix'], state_ids=[], store=store, bounds=bounds)
        done = replace(consumer_completion(items, member), schema='demiflow.work_completion.v4',
            completion_reason='terminal_satisfied', source_window_usage=(), work_satisfactions=(proof,),
            boundary_ref=natural, channels={key:dict(kind='whole_frontier',state_ref=asdict(ref)) for key,ref in refs.items()})
        cold = decode_wire(encode_wire(done,type_name='WorkCompletion',bounds=bounds),
                           type_name='WorkCompletion',bounds=bounds)
        local, _, _ = bind_completed_boundary(cold, cut=cut, work=work, graph=graph,
            physical=physical, store=store, bounds=bounds)
        contribution = CutContribution(cut.cut_id, cold.participant_id, cold.boot_id, cold.sources,
            cold.operator_states, {}, cold.buffers, cold.effects, cold.sinks, False,
            schema='demiflow.dataflow_cut_contribution.v7', work_id=work.work_id,
            allocation_id=cold.allocation_id, assignment_epoch=cold.assignment_epoch,
            completion_ref=store.put(iter((encode_wire(cold,type_name='WorkCompletion',bounds=bounds),)),
                max_bytes=bounds.max_control_bytes,media_type=WORK_COMPLETION_MEDIA),
            local_boundary_ref=local)
        owner, _ = bare(physical, store)
        owner._action.declaration = {'kind':'take','arguments':{'limit':1}}
        monkeypatch.setattr(type(owner), '_boundary_graph', lambda self, **kw:graph)
        _, restored, _ = owner._completed_local_boundary(contribution, cold, graph)
        assert restored['inputs'][0]['coverage']['ranges'] == ((0,2),)
        assert proof['boundary_frontier']['inputs'][0]['coverage']['ranges'] == ((0,1),)
        doc, = channels.read_completion_frontiers(cold, physical=physical, store=store,bounds=bounds).values()
        verifier = FiniteBoundaryVerifier(specs=(spec,),store=store,bounds=bounds)
        verifier.producer(spec,member); verifier.completion(cold,doc)
        verified = verifier.prove()[(spec.edge_id,'p')]
        assert verified.verified_frames == 2 and verified.total_frames == 4
        owner._action.declaration = {'kind':'take','arguments':{'limit':3}}
        with pytest.raises(DataflowError, match='original take'):
            satisfaction.validate_boundary(owner,cold,restored)
