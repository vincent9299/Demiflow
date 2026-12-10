"""The original runner only emits one held completion and exits its business loop."""

import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


@pytest.mark.parametrize(('late_cut', 'cancel_after_hold'), [(False, False), (True, False), (False, True)])
def test_work_finished_respects_the_original_cut_and_cancellation(late_cut, cancel_after_hold):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e = SimpleNamespace(_work_binding=object(), _cancel_event=threading.Event())
    runner._condition = threading.Condition()
    runner._wake_generation = 0
    runner._drained_reason = None
    events = []
    attempts = []
    runner._work_binding = runner.e._work_binding
    runner._storage_pause_id = None
    runner.e._event = lambda kind, **kw: (kind, None)
    runner.e._publish_work_started = events.append
    runner.e._mark_work_finished = lambda work: None
    runner.e._publish_checkpoint_work_completion = lambda work, ref: None
    runner.e._wake_storage = lambda: None
    ready = True
    reference = ArtifactRef('a' * 64, 1, 'store', 'a' * 64, WORK_COMPLETION_MEDIA)

    def step():
        nonlocal ready
        if not ready:
            events.append(('preceding-cut', None))
            ready = True
        runner._drained_reason = 'source_exhausted'
        return 1

    def capture(*, reason):
        nonlocal ready
        assert reason == 'source_exhausted'
        attempts.append(reason)
        if late_cut and len(attempts) == 1:
            ready = False
            raise DataflowError('CAPACITY_PENDING', 'The original cut arrived')
        if cancel_after_hold:
            runner.e._cancel_event.set()
        return reference

    runner._step_ready = step
    runner._whole_drained = lambda: ready
    runner.capture_work_completion = capture
    runner._send = lambda kind, payload=None, ref=None: events.append((kind, ref))
    runner._run()

    expected = [('work_started', None)]
    if late_cut:
        expected.append(('preceding-cut', None))
    if not cancel_after_hold:
        expected.append(('work_finished', reference))
    assert events == expected
    assert len(attempts) == (2 if late_cut else 1)
    assert runner.e._cancel_event.is_set() is cancel_after_hold
