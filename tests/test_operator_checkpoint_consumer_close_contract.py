"""Consumer close grants demand withdrawal, never a fabricated take or EOF."""
from types import SimpleNamespace as NS
import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.work_satisfaction import (
    make_work_satisfaction, work_satisfied_command, freeze_work_satisfaction)
from test_module_09_terminal_authorization import scoped_original


def close_fact():
    executor, runner, prior, boundary = scoped_original(local=False)
    executor._physical = NS(operator_checkpoint={'schema':'demiflow.operator_checkpoint_spec.v7'})
    node = executor._graph.nodes[0]
    executor._node_specs = {node.occurrence_id: node}
    node.kernel.kind = 'iter_rows'
    node.kernel.configuration = {'arguments':{}}
    value = thaw_json(prior['satisfaction'])
    value.pop('limit'); value.pop('proof_digest'); value.pop('consumption_frontier')
    value.update(schema='demiflow.work_satisfaction.v4', kind='consumer_close',
        satisfied_ports=[dict(occurrence_id=node.occurrence_id,input_port='in')],
        boundary_frontier=dict(inputs=[dict(boundary,state_ids=[])], pending_inputs=[]))
    return executor, runner, value


def command(executor, runner, value):
    return work_satisfied_command(make_work_satisfaction(value,bounds=runner.bounds),
        run_id=executor.assignment.run_id, allocation_id=executor.assignment.lease.allocation_id,
        boot_id=executor.assignment.lease.boot_id, work=runner._work_binding[0],
        assignment_epoch=runner._work_binding[1], bounds=runner.bounds)


@pytest.mark.parametrize('version', [7, 8])
def test_consumer_close_keeps_original_count_but_cannot_overwrite_it_or_claim_take(version):
    executor, runner, value = close_fact()
    executor._physical.operator_checkpoint['schema'] = f'demiflow.operator_checkpoint_spec.v{version}'
    accepted = command(executor, runner, value)
    executor.receive(accepted)
    held = executor._frame_workspace.query()
    executor.receive(accepted)
    assert executor._frame_workspace.query() == held
    changed = dict(value,accepted_rows=2)
    with pytest.raises(DataflowError,match='changed its original authorization'):
        executor.receive(command(executor,runner,changed))
    assert runner._terminal_stop['satisfaction']['accepted_rows'] == 1
    for changed in (dict(value,limit=1),dict(value,kind='action_take'),
                    dict(value,schema='demiflow.work_satisfaction.v2')):
        with pytest.raises(DataflowError):
            make_work_satisfaction(changed,bounds=runner.bounds)
    corrupted = thaw_json(accepted['satisfaction']);corrupted['accepted_rows']=2
    with pytest.raises(DataflowError):
        freeze_work_satisfaction(corrupted,bounds=runner.bounds)


@pytest.mark.parametrize('fault',['old_plan','different_terminal','different_work'])
def test_close_authority_cannot_cross_its_original_plan_or_terminal(fault):
    executor, runner, value = close_fact()
    accepted = command(executor,runner,value)
    if fault == 'old_plan':
        executor._physical.operator_checkpoint['schema']='demiflow.operator_checkpoint_spec.v6'
    elif fault == 'different_terminal':
        executor._graph.nodes[0].kernel.kind='take_all'
    else:
        accepted=thaw_json(accepted);accepted['work_id']='f'*64
    before=executor._frame_workspace.query()
    with pytest.raises(DataflowError):
        executor.receive(accepted)
    assert executor._frame_workspace.query()==before and not hasattr(runner,'_terminal_stop')
