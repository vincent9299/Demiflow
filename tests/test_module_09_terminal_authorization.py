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
