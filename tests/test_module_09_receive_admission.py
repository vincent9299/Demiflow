"""Rejected original commands cannot alter runner activity or queue ownership."""
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_b import worker_env, _start


def state(runner):
    return (runner._activity_generation, runner._wake_generation, runner._paused,
        runner._idle_sent, tuple(runner._queue), tuple(runner._cut_controls),
        runner._queue_metadata_bytes)


def test_actual_runner_rejects_rebound_and_invalid_controls_without_activity(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        work, epoch = runner._work_binding
        common = dict(work_id=work.work_id, assignment_epoch=epoch,
                      activity_generation=runner._activity_generation + 1)
        commands = [dict(common, kind='pause', work_id='0' * 64),
            dict(common, kind='resume', assignment_epoch=True),
            dict(common, kind='data', assignment_epoch=epoch + 1),
            dict(common, kind='deliver_local', producer_work_id=work.work_id,
                 producer_assignment_epoch=epoch + 1),
            dict(common, kind='pause', activity_generation=None),
            dict(common, kind='unknown'),
            dict(common, kind='ack', delivery_id='unowned')]
        before = state(runner)
        for command in commands:
            with pytest.raises(DataflowError):
                runner.receive(command)
            assert state(runner) == before
        # Exact valid current control still marks activity and wakes the same
        # original service; this is not a blanket rejection of controls.
        runner.receive(dict(common, kind='pause'))
        assert runner._activity_generation == common['activity_generation']
        assert runner._paused and runner._wake_generation > before[1]


def test_actual_cut_control_capacity_refusal_preserves_activity(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        work, epoch = runner._work_binding
        for _ in range(2):
            runner.receive(dict(kind='resume', work_id=work.work_id, assignment_epoch=epoch))
        before = state(runner)
        with pytest.raises(DataflowError, match='control queue'):
            runner.receive(dict(kind='resume', work_id=work.work_id, assignment_epoch=epoch,
                activity_generation=runner._activity_generation + 1))
        assert state(runner) == before
