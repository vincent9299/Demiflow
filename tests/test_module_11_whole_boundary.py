"""Original natural whole facts survive reliable binding without a fake capture."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import WorkCompletion, CutContribution, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.local_capture import (
    persist_completion_boundary, bind_completed_boundary, read_saved_boundary)
from demiflow.execution.exchange.dataflow_channels import completed_boundary_material_refs
from test_d14_boundary_proof import fixture
from test_runtime_v3_c import sha


def original():
    bounds, store, graph, physical, cut, works, boundaries = fixture()
    work = works['p']
    graph = replace(graph, nodes=(graph.nodes[0],), edges=(), terminals=(graph.nodes[0].occurrence_id,))
    physical = replace(physical, stages=(physical.stages[0],), exchanges=())
    cut = replace(cut, participants=(compute_participant_id(work.stage_id, work.partition_id),),
        work_specs={work.work_id: work}, work_assignments={work.work_id: cut.work_assignments[work.work_id]})
    output = dict(boundaries[work.work_id]['outputs'][0], rows=0, end_output=0, blocks=[])
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    facts = dict(work=work, inputs=[], outputs=[output], pending_inputs=[], gaps=[],
        prefix=dict(inputs=[], outputs=[], output_positions=[]), state_ids=[], store=store, bounds=bounds)
    return bounds, store, graph, physical, cut, work, facts


def completion(items, boundary_ref):
    bounds, store, graph, physical, cut, work, facts = items
    return WorkCompletion('demiflow.work_completion.v2', 'run', graph.action_id, 1, 'fence',
        physical.plan_id, physical.plan_revision, work.stage_id, work.partition_id, work.work_id,
        compute_participant_id(work.stage_id, work.partition_id), *cut.work_assignments[work.work_id],
        (), {}, {}, (), (), {}, 'source_exhausted', boundary_ref=boundary_ref)


def bind(items, done):
    bounds, store, graph, physical, cut, work, facts = items
    return bind_completed_boundary(done, cut=cut, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)


def test_actual_zero_output_and_original_digest_survive_two_cut_wrappers():
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    original_ref = persist_completion_boundary(**facts)
    done = completion(items, original_ref)
    original_digest = wire_digest(done, 'WorkCompletion', bounds)
    ref, boundary, digest = bind(items, done)
    assert boundary['schema'] == contract.LOCAL_BOUNDARY_SCHEMA_V4
    assert boundary['completed_digest'] == original_digest
    assert boundary['outputs'][0]['rows'] == 0 and boundary['state_ids'] == ()
    assert completed_boundary_material_refs(b''.join(store.read(original_ref, max_bytes=original_ref.size_bytes)), bounds=bounds) == ()
    raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
    completed_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-work-completion-v1')
    contributed = CutContribution(cut.cut_id, done.participant_id, done.boot_id, (), {}, {}, (), (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v7', work_id=work.work_id, allocation_id=done.allocation_id,
        assignment_epoch=done.assignment_epoch, completion_ref=completed_ref, local_boundary_ref=ref)
    checked, actual = read_saved_boundary(contributed, work=work, graph=graph, physical=physical,
        store=store, bounds=bounds, completion=done)
    assert checked == boundary and actual == digest
    other = list(items); other[4] = replace(cut, cut_id=sha('other-cut'))
    next_ref, next_boundary, next_digest = bind(other, done)
    assert next_ref != ref and next_digest != digest
    assert next_boundary['outputs'] == boundary['outputs']
    assert wire_digest(done, 'WorkCompletion', bounds) == original_digest
    assert done.boundary_ref == original_ref


@pytest.mark.parametrize('change', ['owner', 'port', 'partition', 'missing-port', 'state', 'budget', 'media'])
def test_natural_boundary_rejects_changed_original_facts_before_writing(change):
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    if change == 'port':
        facts['outputs'][0]['output_port'] = 'foreign'
    elif change == 'partition':
        facts['outputs'][0]['partition_id'] = 'foreign'
    elif change == 'missing-port':
        facts['outputs'] = []
    elif change == 'state':
        facts['state_ids'] = [graph.nodes[0].occurrence_id]
    if facts['outputs']:
        facts['outputs'][0]['output_id'] = contract.checkpoint_output_id(facts['outputs'][0], work_id=work.work_id, bounds=bounds)
    ref = persist_completion_boundary(**facts)
    done = completion(items, ref)
    if change == 'owner':
        done = replace(done, assignment_epoch=done.assignment_epoch + 1)
    elif change == 'budget':
        items = list(items); items[0] = replace(bounds, max_control_bytes=128, max_state_bytes=128)
    elif change == 'media':
        store.objects[ref.digest] = b'corrupt'
    writes = store.physical_writes
    with pytest.raises(DataflowError):
        bind(items, done)
    assert store.physical_writes == writes


def test_completed_facts_keep_logical_prefix_positions_and_never_invent_empty_state():
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    output = facts['outputs'][0]
    output.update(start_output=7, end_output=7)
    output['output_id'] = contract.checkpoint_output_id(output, work_id=work.work_id, bounds=bounds)
    facts['prefix']['output_positions'] = [dict(occurrence_id=output['occurrence_id'],
        partition_id=work.partition_id, output_port='main', end_output=7)]
    ref = persist_completion_boundary(**facts)
    done = completion(items, ref)
    _, value, _ = bind(items, done)
    assert value['outputs'][0]['start_output'] == 7
    assert value['prefix']['output_positions'][0]['end_output'] == 7
    assert not value['state_ids']


def test_actual_state_member_bytes_are_bound_without_fabricating_active_states():
    items = original()
    bounds, store, graph, physical, cut, work, facts = items
    occurrence = graph.nodes[0].occurrence_id
    facts['state_ids'] = [occurrence]
    ref = persist_completion_boundary(**facts)
    raw = b'original frozen kernel bytes'
    state = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-state')
    done = replace(completion(items, ref), operator_states={occurrence: state})
    _, boundary, digest = bind(items, done)
    assert boundary['state_ids'] == (occurrence,)
    changed = b'changed frozen kernel bytes'
    different = store.put(iter((changed,)), max_bytes=len(changed), media_type=state.media_type)
    other = replace(done, operator_states={occurrence: different})
    assert bind(items, other)[2] != digest
    assert done.operator_states[occurrence] == state
