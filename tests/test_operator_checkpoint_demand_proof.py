"""Withdrawn demand cannot absorb pending input or close a shared sibling."""
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_original_driver_authority_rejects_changed_facts_or_birth():
    from demiflow.execution.action_driver.work_satisfaction import require_original_operator_demand
    candidate = dict(origin=dict(work_id='work', allocation_id='allocation', boot_id='boot', assignment_epoch=3))
    fact = dict(satisfaction_id='stop', limit=3, accepted_rows=3)
    owner = NS(_phase_work_assignments={'work': ('allocation', 'boot', 3)},
        _work_satisfactions={'work': {'stop': fact}})
    require_original_operator_demand(owner, candidate, [dict(fact)])
    for changed in (dict(fact, accepted_rows=4), dict(fact, satisfaction_id='another')):
        with pytest.raises(DataflowError, match='not authorized'):
            require_original_operator_demand(owner, candidate, [changed])
    with pytest.raises(DataflowError, match='dispatched work'):
        require_original_operator_demand(owner, dict(origin={**candidate['origin'], 'boot_id': 'another'}), [fact])


def proof(monkeypatch, *, sibling=False, pending=False):
    from test_operator_checkpoint_contract import manifest
    from test_runtime_v3_x import make_bounds
    from demiflow.execution.contracts.operator_demand import MEDIA
    from demiflow.execution.checkpoint import operator_validation
    value = manifest(represented=((0, 3),), completed=((0, 2),) if pending else None,
                     pending=((2, 3),) if pending else ())
    value['completion'] = dict(reason='demand_satisfied', evidence_refs=[dict(
        store_id='store', key='a'*64, digest='a'*64, size_bytes=10, media_type=MEDIA)])
    runtime = dict(closed_inputs=['in'], closed_outputs=['out'], input_eoi=[])
    edge = lambda key, producer, consumer: NS(edge_id=key, producer=producer, consumer=consumer, input_port='main')
    edges = [edge('in', 'upstream', 'operator'), edge('out', 'operator', 'limit')]
    if sibling:
        edges.append(edge('sibling', 'operator', 'still_needed'))
    graph = NS(edges=edges)
    physical = NS(plan_id='plan', stages=[NS(occurrences=('upstream', 'operator', 'limit', 'still_needed'))], exchanges=())
    evidence = dict(candidate=value['candidate'], satisfactions=[dict(plan_id='plan', affected_inputs=[],
        satisfied_ports=[dict(occurrence_id='limit', input_port='main')])])
    # The byte/typed decoder is exercised by the real save+GC+recovery tests.
    # Here isolate the domain check after that original decoding boundary.
    monkeypatch.setattr(operator_validation, '_read_value', lambda *args, **kwargs: evidence)
    return value, runtime, dict(graph=graph, physical=physical, store=None, bounds=make_bounds(), workspace=None)


def test_shared_branch_keeps_its_input_demand(monkeypatch):
    from demiflow.execution.checkpoint.operator_demand import validate_demand
    value, runtime, options = proof(monkeypatch)
    validate_demand(value, runtime, **options)
    value, runtime, options = proof(monkeypatch, sibling=True)
    with pytest.raises(DataflowError, match='outside its original demand authority'):
        validate_demand(value, runtime, **options)


def test_pending_input_requires_its_own_closed_demand_and_stays_unfinished(monkeypatch):
    from demiflow.execution.checkpoint.operator_demand import validate_demand
    value, runtime, options = proof(monkeypatch, pending=True)
    validate_demand(value, runtime, **options)
    assert value['inputs'][0]['pending'] == [[2, 3]]
    assert value['inputs'][0]['completed'] == [[0, 2]]
    runtime['closed_inputs'] = []
    runtime['input_eoi'] = [('in', 'p0')]
    with pytest.raises(DataflowError, match='Unfinished original input'):
        validate_demand(value, runtime, **options)


def test_an_unclosed_second_input_still_requires_real_eoi(monkeypatch):
    from demiflow.execution.checkpoint.operator_demand import validate_demand
    value, runtime, options = proof(monkeypatch)
    options['graph'].edges.append(NS(edge_id='other', producer='other_source', consumer='operator', input_port='other'))
    with pytest.raises(DataflowError, match='open original input'):
        validate_demand(value, runtime, **options)
    runtime['input_eoi'] = [('other', 'p0')]
    validate_demand(value, runtime, **options)


def test_stop_invalidates_the_original_quiet_activity_without_changing_authority():
    from test_module_09_downstream_stop import original, command
    from demiflow.execution.worker.terminal_stop import receive_terminal_stop, completion_satisfactions
    executor, runner, raw, _ = original()
    value = command(executor, runner, raw)
    runner._activity_generation = 7
    receive_terminal_stop(runner, dict(value, activity_generation=8))
    facts = completion_satisfactions(runner)
    assert runner._activity_generation == 8 and not runner._idle_sent
    with pytest.raises(DataflowError, match='activity generation'):
        receive_terminal_stop(runner, dict(value, activity_generation=7))
    receive_terminal_stop(runner, dict(value, activity_generation=9))
    assert runner._activity_generation == 9
    assert completion_satisfactions(runner) == facts


def test_partial_remote_output_proof_preserves_the_other_live_branch(monkeypatch):
    from test_module_09_downstream_stop import original
    from test_operator_checkpoint_contract import manifest
    from demiflow.execution.contracts.operator_demand import MEDIA
    from demiflow.execution.checkpoint import operator_validation
    from demiflow.execution.checkpoint.operator_demand import validate_demand
    executor, runner, raw, _ = original(branches=2)
    first = raw['origins'][0]
    outputs = dict(origins=[first], demand_edges=[row for row in raw['demand_edges']
        if first['satisfaction']['satisfaction_id'] in row['origin_ids']])
    closed = outputs['demand_edges'][0]['stream']['edge_id']
    source = executor._graph.nodes[0].occurrence_id
    value = manifest()
    value['candidate']['unit'].update(occurrence_id=source, run_id=executor.assignment.run_id,
        partition_id=runner._work_binding[0].partition_id, scope_kind='source')
    value['completion'] = None
    value['source_cursor'] = dict(end_of_input=False)
    value['state_refs']['demand'] = dict(store_id='store', key='a'*64, digest='a'*64,
        size_bytes=10, media_type=MEDIA)
    saved = dict(candidate=value['candidate'], satisfactions=[], outputs=outputs)
    monkeypatch.setattr(operator_validation, '_read_value', lambda *args, **kwargs: saved)
    runtime = dict(closed_inputs=[], closed_outputs=[closed], input_eoi=[])
    options = dict(graph=executor._graph, physical=executor._physical, store=None,
                   bounds=runner.bounds, workspace=None)
    validate_demand(value, runtime, **options)
    runtime['closed_outputs'] = [edge.edge_id for edge in executor._graph.edges]
    with pytest.raises(DataflowError, match='outside its original demand authority'):
        validate_demand(value, runtime, **options)
