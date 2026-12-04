"""The same original stop proof is checked for live completion and cold reads."""
from dataclasses import replace
import pytest

from demiflow.execution.checkpoint import satisfaction, drained
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_participant_id
from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_module_13_terminal_prefix import setup


def authorized(*, local=False):
    owner, cut, completions, prefix = setup()
    # This is a wire/authentication fixture, not execution admission. Reserve
    # its own 4 MiB codec window for the new versioned completion copy peak;
    # the insufficient-window assertion below preserves rejection before IO.
    owner._physical = replace(owner._physical,
        bounds=replace(owner._physical.bounds, max_resident_bytes=4 * 1024 * 1024))
    value = next(iter(completions.values()))
    graph = owner._boundary_graph()
    node = graph.nodes[-1]
    if local:
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
        node = replace(node, kernel=replace(node.kernel, kind='LimitOp', configuration={'limit':1}))
        graph = replace(graph, nodes=(*graph.nodes[:-1], node))
        key = compute_whole_work_id(value.action_id, value.plan_revision, value.stage_id, value.partition_id)
        value = replace(value, chunk=None, work_id=key,
            participant_id=compute_participant_id(value.stage_id, value.partition_id),
            boundary_ref=ArtifactRef(identity('completed-boundary'), 1, 'run', identity('completed-boundary'), COMPLETED_BOUNDARY_MEDIA))
    owner._boundary_graph = lambda **kw: graph
    facts = make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v1',
        action_id=value.action_id, plan_id=value.plan_id, plan_revision=value.plan_revision,
        work_id=value.work_id, assignment_epoch=value.assignment_epoch,
        kind='local_limit' if local else 'action_take', occurrence_id=node.occurrence_id,
        limit=1, accepted_rows=1, affected_inputs=[], consumption_frontier=[]), bounds=owner._physical.bounds)
    value = replace(value, terminal_stop_digest=facts['proof_digest'], work_satisfaction=facts)
    return owner, cut, value, prefix


@pytest.mark.parametrize('local', [False, True])
def test_original_work_satisfaction_survives_wire_and_keeps_its_distinct_scope(local):
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    owner, cut, value, prefix = authorized(local=local)
    assert satisfaction.validate(owner, value, require=True) == value.work_satisfaction
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        encode_wire(value, type_name='WorkCompletion',
            bounds=replace(owner._physical.bounds, max_resident_bytes=1024))
    cold = decode_wire(encode_wire(value, type_name='WorkCompletion', bounds=owner._physical.bounds),
        type_name='WorkCompletion', bounds=owner._physical.bounds)
    assert satisfaction.validate(owner, cold, require=True) == value.work_satisfaction
    if local:
        with pytest.raises(DataflowError, match='Local Limit'):
            satisfaction.validate(owner, cold, prefix=prefix)
        assert drained.validate_outputs(owner, cut, {cold.work_id:cold}, (), store=owner._store) == {}
    else:
        qualified, _, _, _ = drained.qualify_terminal(owner, cut, {value.work_id:value}, prefix)
        assert satisfaction.validate(owner, cold, prefix=qualified) == value.work_satisfaction
        with pytest.raises(DataflowError, match='accepted terminal prefix'):
            satisfaction.validate(owner, cold, prefix={**qualified, 'accepted_rows':2})


@pytest.mark.parametrize('fault', ['action', 'plan', 'occurrence', 'limit', 'epoch'])
def test_wrong_original_authorization_is_fenced(fault):
    from demiflow.execution.contracts.dataflow import thaw_json
    owner, cut, value, prefix = authorized()
    facts = thaw_json(value.work_satisfaction)
    facts.pop('proof_digest')
    if fault == 'action':
        owner._action.declaration = {'kind':'count','arguments':{}}
    elif fault == 'plan':
        owner._physical = replace(owner._physical, plan_id=identity('foreign-plan'))
    elif fault == 'occurrence':
        facts['occurrence_id'] = identity('unrelated-node')
    elif fault == 'limit':
        facts.update(limit=2, accepted_rows=2)
    else:
        facts['assignment_epoch'] += 1
    with pytest.raises(DataflowError):
        proof = make_work_satisfaction(facts, bounds=owner._physical.bounds)
        changed = replace(value, work_satisfaction=proof, terminal_stop_digest=proof['proof_digest'])
        satisfaction.validate(owner, changed, prefix=prefix, require=True)


def test_whole_close_without_authorization_never_becomes_new_success():
    owner, _, value, _ = authorized(local=True)
    old = replace(value, work_satisfaction=None)
    # Old confirmed results stay readable; creating a fresh completion does
    # not inherit execution authority from that historical readability.
    assert satisfaction.validate(owner, old) is None
    with pytest.raises(DataflowError, match='lacks its original work satisfaction'):
        satisfaction.validate(owner, old, require=True)


def test_multiple_local_limits_preserve_each_original_occurrence_and_cold_fact():
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from demiflow.execution.contracts.work_satisfaction import SCHEMA_V2
    owner, _, value, _ = authorized(local=True)
    graph = owner._boundary_graph()
    first = graph.nodes[-1]
    second = replace(first, occurrence_id=identity('second-local-limit'))
    edge = replace(graph.edges[0], edge_id=identity('internal-limit-edge'),
        producer=first.occurrence_id, consumer=second.occurrence_id)
    graph = replace(graph, nodes=(*graph.nodes, second), edges=(*graph.edges, edge))
    owner._boundary_graph = lambda **kw: graph
    owner._physical = replace(owner._physical, stages=tuple(
        replace(s, occurrences=(*s.occurrences, second.occurrence_id)) if s.stage_id == value.stage_id else s
        for s in owner._physical.stages), chunk_policies={key:replace(policy,
            occurrences=(*policy.occurrences, second.occurrence_id))
            for key, policy in owner._physical.chunk_policies.items()})
    facts = []
    for node in (first, second):
        facts.append(make_work_satisfaction(dict(schema=SCHEMA_V2,
            action_id=value.action_id, plan_id=value.plan_id, plan_revision=value.plan_revision,
            work_id=value.work_id, assignment_epoch=value.assignment_epoch, kind='local_limit',
            occurrence_id=node.occurrence_id, limit=1, accepted_rows=1,
            satisfied_ports=[dict(occurrence_id=node.occurrence_id, input_port='main')],
            affected_inputs=[], boundary_frontier=dict(inputs=[], pending_inputs=[])), bounds=owner._physical.bounds))
    facts = tuple(sorted(facts, key=lambda f: f['satisfaction_id']))
    value = replace(value, schema='demiflow.work_completion.v4', work_satisfaction=None,
                    work_satisfactions=facts, terminal_stop_digest=None)
    assert satisfaction.validate(owner, value, require=True) == facts
    cold = decode_wire(encode_wire(value, type_name='WorkCompletion', bounds=owner._physical.bounds),
                       type_name='WorkCompletion', bounds=owner._physical.bounds)
    assert satisfaction.validate(owner, cold, require=True) == facts
    with pytest.raises(DataflowError, match='unique'):
        replace(value, work_satisfactions=(facts[0], facts[0]))
