"""A real socket retains the original frame while its byte lane is full."""
import json
import socket

import pytest

from demiflow.execution.contracts.control_memory import control_frame_memory
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, send_message
from demiflow.execution.scheduler.control_budget import ControlBudget


class Admission:
    def __init__(self, budget):
        self.budget = budget
        self.owned = []
        self.sequence = 0

    def acquire(self, raw):
        hold = self.budget.acquire(('receive', self.sequence), control_frame_memory(raw))
        if hold is not None:
            self.sequence += 1
        return hold

    def accept(self, value, hold):
        self.owned.append((value, hold))


def test_full_lane_does_not_decode_or_destructively_consume_original_frame(monkeypatch):
    message = {'kind': 'progress', 'metrics': {'rows_output': 7}, 'text': '\u4e2d' * 100}
    size = control_frame_memory(document(message))
    budget = ControlBudget(capacity_bytes=size + 1024, completion_bytes=1024)
    blocker = budget.acquire(('original', 'pending-reply'), size)
    admission = Admission(budget)
    receiver, sender = socket.socketpair()
    reader = ControlFrameReader(receiver, timeout_s=2)
    calls = []
    original = json.loads

    def decoded(raw, *args, **kwargs):
        calls.append(len(raw))
        return original(raw, *args, **kwargs)

    monkeypatch.setattr(json, 'loads', decoded)
    try:
        send_message(sender, message)
        assert reader.read_ready(max_messages=8, admission=admission) == ()
        assert not calls and reader._buffer
        blocker.release()
        assert reader.read_ready(max_messages=8, admission=admission) == (message,)
        assert len(calls) == 1 and not reader._buffer
        assert budget.usage()['control'] == size
        admission.owned[0][1].release()
        assert budget.usage()['control'] == 0
    finally:
        receiver.close()
        sender.close()


def test_receive_uses_one_shared_byte_window_for_the_whole_polled_batch():
    messages = ({'sequence': 1}, {'sequence': 2})
    size = control_frame_memory(document(messages[0]))
    budget = ControlBudget(capacity_bytes=size + 1024, completion_bytes=1024)
    admission = Admission(budget)
    receiver, sender = socket.socketpair()
    reader = ControlFrameReader(receiver, timeout_s=2)
    try:
        for value in messages:
            send_message(sender, value)
        assert reader.read_ready(max_messages=2, admission=admission) == messages[:1]
        admission.owned[0][1].release()
        assert reader.read_ready(max_messages=2, admission=admission) == messages[1:]
        admission.owned[1][1].release()
        assert budget.usage()['control'] == 0
    finally:
        receiver.close()
        sender.close()


def test_single_control_object_over_resident_lane_is_rejected_before_json(monkeypatch):
    value = {'data': ['x'] * 100}
    size = control_frame_memory(document(value))
    budget = ControlBudget(capacity_bytes=size + 1023, completion_bytes=1024)
    receiver, sender = socket.socketpair()
    reader = ControlFrameReader(receiver, timeout_s=2)
    def forbidden(*args, **kwargs):
        pytest.fail('An unadmitted JSON tree was constructed')
    monkeypatch.setattr(json, 'loads', forbidden)
    try:
        send_message(sender, value)
        with pytest.raises(DataflowError, match='resident lane'):
            reader.read_ready(max_messages=1, admission=Admission(budget))
        assert reader._buffer and budget.usage()['control'] == 0
    finally:
        receiver.close()
        sender.close()


def test_invalid_frame_releases_only_its_actual_failed_decode_hold():
    budget = ControlBudget(capacity_bytes=65536, completion_bytes=4096)
    receiver, sender = socket.socketpair()
    reader = ControlFrameReader(receiver, timeout_s=2)
    try:
        sender.sendall((1).to_bytes(4, 'big') + b'{')
        with pytest.raises(json.JSONDecodeError):
            reader.read_ready(max_messages=1, admission=Admission(budget))
        assert budget.usage()['control'] == 0
    finally:
        receiver.close()
        sender.close()
