"""Per-operation deadlines never turn into a hidden work lifetime limit."""
from dataclasses import replace
from types import SimpleNamespace
import threading
import time

import pytest

from demiflow.execution.contracts.dataflow import ControlReply
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint_control import operator_checkpoint_reply
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.mailbox import ControlMailbox
from demiflow.execution.worker.operator_checkpoint_channel import OperatorCheckpointChannel
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpoints
from demiflow.execution.worker.snapshot import CheckpointSaver
from test_operator_checkpoint_control import make_event, sample_candidate
from test_operator_checkpoint_worker import slot, receive
from test_runtime_v3_c import make, aref
from test_runtime_v3_x import make_bounds


def test_long_business_and_later_versions_each_receive_the_original_save_timeout(monkeypatch):
    import demiflow.execution.worker.operator_checkpoints as module
    now = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: now[0]))
    bounds = replace(make_bounds(), timeout_ms=20)
    wake, ready, requested, saved, deadlines = threading.Event(), [False], [], [], []
    workspace = FrameWorkspace(65536, lambda *args: wake.set())
    controls = OperatorCheckpoints(saver=CheckpointSaver(wake.set), workspace=workspace, bounds=bounds,
        deadline=None, saved=lambda *args: saved.append(args), wake=wake.set, register=requested.append)
    def persist(handle, *, candidate, deadline):
        deadlines.append(deadline)
        return handle.value
    unit = slot('a', bounds=bounds, safe=lambda: ready[0], persist=persist)
    controls.add(unit)
    try:
        with unit.mutation():
            pass
        now[0] = 1000.0
        assert not controls.schedule() and not requested and unit.current is None
        ready[0] = True
        for value in (1000.0, 10000.0):
            now[0] = value
            with unit.mutation():
                pass
            assert not controls.schedule()
            controls.registered(requested[-1])
            assert controls.schedule()
            receive(controls, wake)
            controls.confirm(saved[-1][0])
        assert deadlines == [1000.02, 10000.02]
    finally:
        controls.stop(deadline=time.monotonic() + 2)
        assert workspace.query() == workspace.limit


def test_dependency_wait_has_no_work_timeout_but_an_unanswered_rpc_still_expires(monkeypatch):
    import demiflow.execution.worker.operator_checkpoint_channel as module
    now = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: now[0]))
    bounds, candidate = replace(make_bounds(), timeout_ms=20), sample_candidate()
    work = make('PartitionWork', work_id=candidate['origin']['work_id'],
                partition_id=candidate['unit']['partition_id'], source_split_ids=(), input_refs=())
    mailbox = ControlMailbox(bounds=bounds, check_stop=lambda: None)
    channel = OperatorCheckpointChannel(mailbox=mailbox, bounds=bounds, work=work, deadline=None,
        make_event=lambda **kwargs: make_event(candidate, **kwargs))
    channel.bind(SimpleNamespace(bounds=bounds, deadline=None, wake=lambda: None,
        registered=lambda _: True, confirm=lambda _: True))
    def reply(status):
        event, = mailbox.drain(max_events=1)
        payload = operator_checkpoint_reply(event.payload, status, bounds=bounds)
        mailbox.deliver(ControlReply(event.operation_id, 'ok', payload, None, None))
        channel.poll()
    try:
        channel.register(candidate)
        reply('registered')
        now[0] = 1000.0
        assert not channel.poll()  # The original business work may be long.
        reference = replace(aref(), media_type='application/vnd.demiflow.operator_checkpoint_manifest.v1')
        channel.saved(candidate, reference)
        reply('saved')
        now[0] = 10000.0
        channel.poll()
        reply('waiting')
        now[0] = 20000.0
        channel.poll()
        assert channel.next_wakeup() == 20000.02
        now[0] = 20000.03
        with pytest.raises(DataflowError, match='deadline'):
            channel.poll()
    finally:
        mailbox.close()


def test_expired_save_keeps_real_capture_until_actual_writer_exit():
    bounds = replace(make_bounds(), timeout_ms=30)
    wake, entered, release = threading.Event(), threading.Event(), threading.Event()
    workspace = FrameWorkspace(65536, lambda *args: wake.set())
    def persist(handle, **kwargs):
        entered.set()
        assert release.wait(3)
        return handle.value
    controls = OperatorCheckpoints(saver=CheckpointSaver(wake.set), workspace=workspace, bounds=bounds,
        deadline=None, saved=lambda *args: None, wake=wake.set)
    unit = slot('a', bounds=bounds, persist=persist)
    controls.add(unit)
    try:
        with unit.mutation():
            pass
        assert controls.schedule() and entered.wait(1)
        release.wait(.04)
        with pytest.raises(DataflowError, match='operation deadline'):
            controls.poll()
        assert workspace.query() < workspace.limit and controls.saver.busy
    finally:
        release.set()
        controls.stop(deadline=time.monotonic() + 2)
        assert workspace.query() == workspace.limit


@pytest.mark.parametrize('write_expired', [False, True])
def test_write_deadline_uses_actual_completion_not_delayed_control_observation(monkeypatch, write_expired):
    import demiflow.execution.worker.operator_checkpoints as module
    now = [100.0]
    monkeypatch.setattr(module, 'time', SimpleNamespace(monotonic=lambda: now[0]))
    bounds = replace(make_bounds(), timeout_ms=20)
    wake, saved = threading.Event(), []
    workspace = FrameWorkspace(65536, lambda *args: wake.set())
    def persist(handle, **kwargs):
        if write_expired:
            now[0] = 100.03
        return handle.value
    controls = OperatorCheckpoints(saver=CheckpointSaver(wake.set), workspace=workspace, bounds=bounds,
        deadline=None, saved=lambda *args: saved.append(args), wake=wake.set)
    unit = slot('a', bounds=bounds, persist=persist)
    controls.add(unit)
    try:
        with unit.mutation():
            pass
        assert controls.schedule()
        controls.saver.stop(deadline=time.monotonic() + 2)  # Actual writer exit; receipt remains queued.
        now[0] = 1000.0
        if write_expired:
            with pytest.raises(DataflowError, match='completed after'):
                controls.poll()
            assert not saved
        else:
            assert controls.poll() and saved
            controls.confirm(saved[0][0])
    finally:
        controls.stop(deadline=time.monotonic() + 2)
        assert workspace.query() == workspace.limit
