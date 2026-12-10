"""Temporary codec retirement cannot keep an idle business pump spinning."""
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace


@pytest.mark.parametrize('external_notification', [False, True])
def test_no_progress_wait_survives_original_codec_retirement(external_notification):
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._work_condition = threading.Condition()
    executor._cancel_event = threading.Event()
    executor._checkpoint_dirty = threading.Event()
    executor._checkpoint_memory_generation = 0
    executor._operator_checkpoint_work = None
    executor._event = lambda *args, **kwargs: None
    executor._publish_work_started = lambda event: None
    executor._wake_storage = lambda: None
    runner = executor._runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e = executor
    runner._condition = threading.Condition()
    runner._thread = threading.current_thread()
    runner._wake_generation = 0
    runner._work_binding = (SimpleNamespace(), 1)
    runner._drained_reason = runner._storage_pause_id = None
    runner._storage_pause_ready = False
    runner._business_failed = False
    workspace = FrameWorkspace(32768, executor._wake_frame_workspace)
    steps, waited = [], []
    def step():
        steps.append(True)
        with workspace.business_scope():
            workspace.claim('business', 4096)
            workspace.observe_business(0)
        if external_notification and len(steps) == 1:
            runner.wake()  # A real notification between no-progress and wait.
        if len(steps) == 5:
            executor._cancel_event.set()  # Bound the failing regression itself.
        return 0
    def wait(timeout):
        waited.append(timeout)
        executor._cancel_event.set()
    runner._step_ready = step
    runner._condition.wait = wait
    runner._run()
    assert len(steps) == (2 if external_notification else 1)
    assert waited == [.005]
    assert executor._checkpoint_dirty.is_set()
    assert executor._checkpoint_memory_generation == len(steps)


def test_original_saver_release_still_wakes_business_waiter():
    executor = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    executor._work_condition = threading.Condition()
    executor._checkpoint_dirty = threading.Event()
    executor._checkpoint_memory_generation = 0
    executor._operator_checkpoint_work = None
    runner = executor._runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._condition = threading.Condition()
    runner._thread = threading.current_thread()
    runner._wake_generation = 0
    workspace = FrameWorkspace(32768, executor._wake_frame_workspace)
    with workspace.save_scope():
        workspace.claim('save', 4096)
    assert runner._wake_generation == 1 and workspace.query() == 32768
    assert executor._checkpoint_dirty.is_set()


def test_impossible_save_fails_without_waiting_but_temporary_business_overlap_retries():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    workspace = FrameWorkspace(32768, lambda owner: None)
    workspace.hold_capture('original', 4096)
    with workspace.save_scope():
        with pytest.raises(DataflowError) as impossible:
            workspace.claim('save', 32769, retained=4096)
        assert impossible.value.code == 'BUDGET_EXCEEDED'
        assert not impossible.value.retryable
        assert workspace._save_peak == 0
        workspace.observe_business(16384)
        with pytest.raises(DataflowError) as occupied:
            workspace.claim('save', 24576, retained=4096)
        assert occupied.value.code == 'CAPACITY_PENDING'
        assert workspace._save_peak == 0
        workspace.observe_business(0)
        workspace.claim('save', 24576, retained=4096)
        assert workspace.query() == 8192
    assert workspace.query() == 32768 - 4096
    workspace.release_capture('original')
    assert workspace.query() == 32768
