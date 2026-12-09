"""Actual worker control admission cannot turn local pruning into terminal authority."""
from dataclasses import replace
from threading import Condition, RLock
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.terminal_prefix import (
    SATISFACTION_SCHEMA, terminal_satisfied_command,
)
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.terminal_stop import (
    terminal_stop_for_completion, release_terminal_stop, validate_terminal_completion,
)
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def original():
    bounds = make_bounds(max_resident_bytes=4 << 20)
    work, assignment = make('PartitionWork'), make('WorkerAssignment', bounds=bounds)
    facts = dict(schema=SATISFACTION_SCHEMA, action_id=assignment.action_id,
        plan_id=assignment.plan_id, plan_revision=assignment.plan_revision,
        domain_id='b'*64, sink_id='take', terminal_id='terminal', action_kind='take',
        limit=0, accepted_rows=0, satisfied=True, ranges=[])
    command = terminal_satisfied_command(facts, run_id=assignment.run_id,
        allocation_id=assignment.lease.allocation_id, boot_id=assignment.lease.boot_id,
        work=work, assignment_epoch=2, bounds=bounds)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._physical = NS(operator_checkpoint=None)  # Historical terminal-stop reports.
    executor.assignment = assignment
    executor._instance_services = NS(bounds=bounds)
    executor._control_lock = RLock()
    executor._work_binding = runner._work_binding = (work, 2)
    executor._frame_workspace = FrameWorkspace(bounds.max_resident_bytes, lambda _: None)
    executor._graph = NS(nodes=(NS(occurrence_id='terminal', kind='terminal',
        kernel=NS(kind='take', configuration={'arguments': {'limit': 0}})),))
    executor._runner = runner
    executor._last_released = None
    runner.e, runner.bounds = executor, bounds
    runner._condition = Condition()
    runner._wake_generation = 0
    runner._inputs_sealed = False
    runner._closed_inputs, runner._closed_outputs = {'local-input'}, set()
    runner._source_readers = {'source': NS(end_of_input=False)}
    return executor, runner, command


def test_waiting_for_final_save_does_not_redecode_stop_but_capture_rechecks_owner(monkeypatch):
    from demiflow.execution.worker import terminal_stop
    executor, runner, command = original()
    terminal_stop.receive_terminal_stop(runner, command)
    original_check, calls = terminal_stop.validate_terminal_stop_owner, []
    def check(*args, **kwargs):
        calls.append(1)
        return original_check(*args, **kwargs)
    monkeypatch.setattr(terminal_stop, 'validate_terminal_stop_owner', check)
    for _ in range(100):
        assert runner._completion_reason() == 'terminal_satisfied'
    assert calls == []
    assert terminal_stop_for_completion(runner, 'terminal_satisfied') == runner._terminal_stop
    assert calls == [1]
    runner._work_binding = (runner._work_binding[0], runner._work_binding[1] + 1)
    with pytest.raises(DataflowError, match='another physical or logical work'):
        terminal_stop_for_completion(runner, 'terminal_satisfied')


def test_original_receive_is_bounded_idempotent_and_keeps_exact_completion_proof():
    executor, runner, command = original()
    available = executor._frame_workspace.query()
    assert runner._completion_reason() is None
    executor.receive(command)
    held = available - executor._frame_workspace.query()
    assert held > 0 and runner._completion_reason() == 'terminal_satisfied'
    assert runner._wake_generation == 1
    executor.receive(command)
    assert runner._wake_generation == 1 and executor._frame_workspace.query() == available-held
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    done = make('WorkCompletion', schema='demiflow.work_completion.v3',
        completion_reason='terminal_satisfied', source_window_usage=(),
        boundary_ref=make('ArtifactRef', media_type=COMPLETED_BOUNDARY_MEDIA),
        action_id=executor.assignment.action_id, plan_id=executor.assignment.plan_id,
        plan_revision=executor.assignment.plan_revision,
        terminal_stop_digest=command['satisfaction_digest'])
    validate_terminal_completion(runner, done)
    with pytest.raises(DataflowError, match='authorization'):
        validate_terminal_completion(runner, replace(done, terminal_stop_digest=None))
    release_terminal_stop(runner)
    release_terminal_stop(runner)
    assert executor._frame_workspace.query() == available
    assert runner._completion_reason() is None


@pytest.mark.parametrize('field,value', [('assignment_epoch',3), ('boot_id','other-boot'),
    ('work_id','f'*64), ('work_digest','f'*64), ('run_id','other-run')])
def test_foreign_authority_never_adopts_or_changes_activity(field, value):
    executor, runner, command = original()
    before = executor._frame_workspace.query()
    command = thaw_json(command); command[field] = value
    with pytest.raises(DataflowError):
        executor.receive(command)
    assert executor._frame_workspace.query() == before
    assert runner._wake_generation == 0 and not hasattr(runner, '_terminal_stop')


def test_conflicting_retry_and_reused_work_cannot_overwrite_original_authority():
    executor, runner, command = original()
    executor.receive(command)
    before = executor._frame_workspace.query()
    facts = thaw_json(command['satisfaction']); facts['sink_id'] = 'another'
    other = terminal_satisfied_command(facts, run_id=executor.assignment.run_id,
        allocation_id=executor.assignment.lease.allocation_id, boot_id=executor.assignment.lease.boot_id,
        work=runner._work_binding[0], assignment_epoch=2, bounds=runner.bounds)
    with pytest.raises(DataflowError, match='changed its original'):
        executor.receive(other)
    executor._work_binding = (runner._work_binding[0], 3)
    with pytest.raises(DataflowError):
        runner.receive(command)
    assert thaw_json(runner._terminal_stop) == command and executor._frame_workspace.query() == before


def test_capacity_refusal_and_late_authority_leave_original_control_untouched():
    executor, runner, command = original()
    workspace = executor._frame_workspace
    assert workspace.hold_queue(workspace.limit)
    with pytest.raises(DataflowError, match='control workspace'):
        executor.receive(command)
    assert runner._wake_generation == 0 and not hasattr(runner, '_terminal_stop')
    workspace.release_queue(workspace.limit)
    runner._inputs_sealed = True
    with pytest.raises(DataflowError, match='completion boundary'):
        executor.receive(command)
    assert workspace.query() == workspace.limit


def test_sealed_terminal_is_checked_and_natural_eof_requires_no_authority():
    executor, runner, command = original()
    executor._graph.nodes[0].kernel.configuration['arguments']['limit'] = 1
    with pytest.raises(DataflowError, match='sealed terminal'):
        executor.receive(command)
    runner._closed_inputs.clear();runner._source_readers['source'].end_of_input = True
    assert runner._completion_reason() == 'source_exhausted'
    assert terminal_stop_for_completion(runner, 'source_exhausted') is None
    with pytest.raises(DataflowError, match='explicit authorization'):
        terminal_stop_for_completion(runner, 'terminal_satisfied')


def test_capture_and_retry_refuse_unauthorized_completion_before_any_state_or_io():
    executor, runner, _ = original()
    from demiflow.execution.worker.snapshot import capture_completion_state, persist_work_completion
    with pytest.raises(DataflowError, match='explicit authorization'):
        capture_completion_state(runner, reason='terminal_satisfied', channels=None, frontier={})
    with pytest.raises(DataflowError, match='explicit authorization'):
        persist_work_completion(runner, NS(reason='terminal_satisfied'))


def test_failed_actual_runner_cleanup_keeps_authorization_capacity_until_retry():
    from collections import deque
    from threading import Event, Lock
    executor, runner, command = original()
    executor.receive(command)
    workspace = executor._frame_workspace
    held = workspace.limit - workspace.query()
    attempts = []
    class TerminalRoot:
        def close(self):
            attempts.append(True)
            if len(attempts) == 1:
                raise RuntimeError('terminal root still physically held')
    executor._cancel_event, executor._cancel_reason = Event(), None
    executor._mailbox = NS(cancel_pending=lambda: None)
    runner._step_lock, runner._thread, runner._business_owner = Lock(), None, None
    runner._active_finishes, runner._finite, runner._source_readers = {}, {}, {}
    runner._fixed_key_exclusion = runner._join_probe = runner._finite_input = None
    runner._terminal_blocks = TerminalRoot()
    runner._queue, runner._cut_controls = deque(), deque()
    runner._dirty_metrics = set()
    with pytest.raises(RuntimeError, match='physically held'):
        runner.close()
    assert runner._terminal_stop is not None and workspace.query() == workspace.limit-held
    assert not getattr(runner, '_closed_locally', False)
    runner.close()
    runner.close()
    assert len(attempts) == 2 and runner._closed_locally
    assert runner._terminal_stop is None and workspace.query() == workspace.limit


def scoped_original(*, local):
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction, work_satisfied_command
    from demiflow.execution.contracts.local_boundary import checkpoint_input_id
    executor, runner, _ = original()
    work, epoch = runner._work_binding
    occurrence, source, split = 'c'*64, 'd'*64, 'e'*64
    stage = make('StageSpec', stage_id=work.stage_id, occurrences=(source, occurrence),
                 partitions=(work.partition_id,))
    spec = make('ExchangeSpec', edge_id='b'*64, producer_partitions=('upstream',),
                consumer_partitions=(work.partition_id,))
    assignment = replace(executor.assignment, stages=(stage,), inputs=(spec,))
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    work = replace(work, source_split_ids=() if local else (split,),
        work_id=compute_whole_work_id(assignment.action_id,assignment.plan_revision,work.stage_id,work.partition_id))
    executor.assignment = assignment
    executor._work_binding = runner._work_binding = (work, epoch)
    executor._graph = NS(nodes=(NS(occurrence_id=occurrence, kind='transform' if local else 'terminal',
        kernel=NS(kind='LimitOp' if local else 'take',
                  configuration={'limit':1} if local else {'arguments':{'limit':1}})),),
        edges=(NS(edge_id=spec.edge_id,consumer=occurrence,input_port='in'),))
    executor._input_specs = (spec,)
    runner._source_splits = () if local else (NS(source_id=source, split_id=split),)
    runner._source_readers = {} if local else {split:NS(end_of_input=False)}
    runner._closed_inputs = {spec.edge_id} if local else set()
    runner._metrics = {occurrence:{'rows_output':1}}
    port = dict(occurrence_id=occurrence if local else source, input_port='in' if local else None)
    entry = dict(port=port,
        stream=(dict(kind='edge',edge_id=spec.edge_id,producer_partition='upstream',
                     target_partition=work.partition_id,route_epoch=spec.route_epoch) if local else
                dict(kind='source',source_id=source,split_id=split,source_version='f'*64)),
        coverage=dict(kind='edge',through_route=1,blocks=[]) if local else dict(kind='source',through=1,complete=[]),
        cursor=None if local else dict(split_id=split,offset={'row':1},next_sequence=1,
                                     end_of_input=False,lease_ref=None,pending_refs=[]))
    facts = make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v1',
        action_id=assignment.action_id,plan_id=assignment.plan_id,plan_revision=assignment.plan_revision,
        work_id=work.work_id,assignment_epoch=epoch,kind='local_limit' if local else 'action_take',
        occurrence_id=occurrence,limit=1,accepted_rows=1,affected_inputs=[port],
        consumption_frontier=[entry]),bounds=runner.bounds)
    command = work_satisfied_command(facts,run_id=assignment.run_id,
        allocation_id=assignment.lease.allocation_id,boot_id=assignment.lease.boot_id,
        work=work,assignment_epoch=epoch,bounds=runner.bounds)
    boundary = dict(entry,input_id=checkpoint_input_id(work.work_id,port,entry['stream']))
    return executor,runner,command,boundary


@pytest.mark.parametrize('local',[False,True])
def test_v2_control_keeps_original_scope_and_actual_consumption_boundary(local):
    from demiflow.execution.worker.terminal_stop import validate_satisfaction_boundary
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    executor,runner,command,boundary = scoped_original(local=local)
    executor.receive(command)
    held = executor._frame_workspace.query()
    executor.receive(command)
    assert executor._frame_workspace.query() == held
    validate_satisfaction_boundary(runner,[boundary])
    work,epoch=runner._work_binding
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    done = make('WorkCompletion',schema='demiflow.work_completion.v3',
        action_id=executor.assignment.action_id,plan_id=executor.assignment.plan_id,
        plan_revision=executor.assignment.plan_revision,work_id=work.work_id,
        stage_id=work.stage_id,partition_id=work.partition_id,assignment_epoch=epoch,
        completion_reason='terminal_satisfied',source_window_usage=(),
        boundary_ref=make('ArtifactRef',media_type=COMPLETED_BOUNDARY_MEDIA),
        terminal_stop_digest=command['satisfaction_digest'],work_satisfaction=command['satisfaction'])
    cold=decode_wire(encode_wire(done,type_name='WorkCompletion',bounds=runner.bounds),
                     type_name='WorkCompletion',bounds=runner.bounds)
    validate_terminal_completion(runner,cold)
    assert cold.work_satisfaction['kind'] == ('local_limit' if local else 'action_take')
    if not local:
        assert cold.work_satisfaction['consumption_frontier'][0]['cursor']['end_of_input'] is False
    changed=thaw_json(boundary);changed['coverage']['through_route' if local else 'through']=0
    with pytest.raises(DataflowError,match='consumption frontier'):
        validate_satisfaction_boundary(runner,[changed])
    assert executor._frame_workspace.query() == held
    release_terminal_stop(runner)


def test_v2_never_authorizes_an_unlisted_source_or_closed_edge():
    from demiflow.execution.worker.terminal_stop import validate_satisfaction_boundary
    executor,runner,command,boundary=scoped_original(local=False)
    executor.receive(command)
    runner._closed_inputs.add('b'*64)
    with pytest.raises(DataflowError,match='outside its authorization'):
        validate_satisfaction_boundary(runner,[boundary])
    runner._closed_inputs.clear()
    runner._source_splits += (NS(source_id='9'*64,split_id='8'*64),)
    runner._source_readers['8'*64]=NS(end_of_input=False)
    with pytest.raises(DataflowError,match='unauthorized source'):
        validate_satisfaction_boundary(runner,[boundary])
    assert not runner._source_readers['8'*64].end_of_input
    release_terminal_stop(runner)


def test_v2_limit_receipt_requires_original_actual_output_count():
    executor,runner,command,_=scoped_original(local=True)
    runner._metrics['c'*64]['rows_output']=0
    before=executor._frame_workspace.query()
    with pytest.raises(DataflowError,match='actual original accepted rows'):
        executor.receive(command)
    assert executor._frame_workspace.query()==before and not hasattr(runner,'_terminal_stop')



def test_authorized_input_drain_waits_for_original_business_close():
    from collections import deque
    executor, runner, authorization, _ = scoped_original(local=True)
    spec, = executor._input_specs
    executor._node_specs = {n.occurrence_id: n for n in executor._graph.nodes}
    runner._exchange = {spec.edge_id: spec}
    runner.partition = runner._work_binding[0].partition_id
    runner._closed_inputs.clear()
    runner._drained_inputs = set()
    runner._queue = deque()
    runner._queue_metadata_bytes = 0
    work, epoch = runner._work_binding
    drain = dict(kind='input_drained', edge_id=spec.edge_id, producer_partition='upstream',
                 work_id=work.work_id, assignment_epoch=epoch)
    with pytest.raises(DataflowError, match='original input stop'):
        runner.receive(drain)
    assert not runner._queue and runner._queue_metadata_bytes == 0
    executor.receive(authorization)  # Original identity, work, epoch and Limit count checked.
    assert not runner._closed_inputs
    runner.receive(drain)
    assert list(runner._queue) == [drain] and runner._queue_metadata_bytes > 0
    assert runner._next_input_command() is None
    with pytest.raises(DataflowError, match='original closed input'):
        runner._input_drained(spec.edge_id, 'upstream')
    assert not runner._drained_inputs
    # This is the business owner's existing close marker; reception cannot set it.
    runner._closed_inputs.add(spec.edge_id)
    assert runner._next_input_command() is drain
    with runner._condition:
        runner._remove_queued(drain)
    runner._input_drained(spec.edge_id, 'upstream')
    assert runner._drained_inputs == {(spec.edge_id, 'upstream')}
    assert not runner._queue and runner._queue_metadata_bytes == 0
    release_terminal_stop(runner)
