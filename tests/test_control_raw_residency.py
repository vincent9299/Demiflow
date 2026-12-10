"""Actual raw-buffer capacity and real closed-service consumer ownership."""
from collections import deque
from types import SimpleNamespace
from threading import Lock
import socket, subprocess, sys, json
import pytest
from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
from demiflow.execution.scheduler.driver_control import bind_run_control
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, send_message


def test_original_1mib_socket_decode_after_actual_short_recv():
    run = SimpleNamespace(_object_resource_lock=Lock(),_driver_control_budget=None)
    budget = bind_run_control(run,capacity_bytes=1<<20,raw_window_bytes=65536)
    execution = SimpleNamespace(_action=SimpleNamespace(action_id='a'),_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
    owner = DriverControlResidency(execution,budget)
    receiver,sender=socket.socketpair()
    reader=ControlFrameReader(receiver,timeout_s=2)
    message={'result':{'text':'x'*5000}}
    try:
        send_message(sender,message)
        values=reader.read_ready(max_messages=1,admission=owner.frame_admission(receiver))
        assert values == (message,)
        owner.finish_frame(values[0])
        assert not owner._raw
    finally:
        reader._buffer.clear()
        receiver.close();sender.close();owner.close()
    assert not any(budget.usage().values())


def test_coalesced_socket_input_cannot_occupy_next_frames_decode_room():
    from demiflow.execution.contracts.control_memory import control_frame_memory, SMALL_REPLY_BYTES
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.hosts.worker_bootstrap import send_messages
    run = SimpleNamespace(_object_resource_lock=Lock(), _driver_control_budget=None)
    budget = bind_run_control(run, capacity_bytes=(14 << 20) // 8, raw_window_bytes=65536)
    execution = SimpleNamespace(_action=SimpleNamespace(action_id='a'), _polled_events=deque(),
                                **{field: {} for field in _RETAINED_FIELDS})
    owner = DriverControlResidency(execution, budget)
    receiver, sender = socket.socketpair()
    reader = ControlFrameReader(receiver, timeout_s=2)
    messages = [{'sequence': n, 'members': [{'key': 'value', 'value': i} for i in range(80)]}
                for n in range(32)]
    raw = document(messages[0])
    decode = 3 * control_frame_memory(raw) + SMALL_REPLY_BYTES
    assert 4096 + 3 * (len(raw) + 64) + decode < budget.capacities['ingress']
    assert 4096 + 3 * 65536 + decode > budget.capacities['ingress']
    try:
        send_messages(sender, messages)
        port = owner.frame_admission(receiver)
        for expected in messages:
            received = reader.read_ready(max_messages=64, admission=port)
            assert received == (expected,)
            assert not reader._buffer and not owner._raw
            held = owner._frames[id(received[0])]
            assert not held.released
            owner.finish_frame(received[0])
            assert held.released and budget.usage()['ingress'] == 0
    finally:
        reader._buffer.clear()
        receiver.close(); sender.close(); owner.close()
    assert not any(budget.usage().values())


def test_closed_service_exit_cleanup_refuses_missing_proof_without_locking_itself(tmp_path):
    code = r"""
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[2])
from test_runtime_v3_journal_wakeup import service_env,event,wait_dispatched
from test_driver_control_budget import budget_for
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.resources.contracts import ResourceScope
with service_env(Path(sys.argv[1])) as env:
    RunResourceState(env.run.journal).open_scope(env.run.fence, ResourceScope('scope', env.run.ref.run_id, {'provider':'local'}, 'grant', {'cpu_millis':1000,'memory_bytes':1<<20,'max_workers':1}))
    request=event(env,1)
    budget,demand=budget_for(request)
    env.service.bind_control_budget(budget)
    assert env.service.submit(request)
    wait_dispatched(env.service)
    held=env.service._control_holds[request.operation_id]
    env.service.close(deadline_ms=1000)
    assert env.service.physically_stopped()
    try:
        env.service.discard_exited_worker_replies(env.service._leases['allocation'])
    except DataflowError as exc:
        assert exc.code == 'INVALID_CONTRACT' and 'cleanup is not confirmed' in str(exc),exc
    else:
        raise AssertionError('No original physical exit evidence was provided')
    assert not held.released
    reply,=env.service.poll_replies(max_replies=8)
    env.service.acknowledge_reply(reply)
    assert held.released and not any(budget.usage().values())
"""
    from pathlib import Path
    result=subprocess.run([sys.executable,'-B','-c',code,str(tmp_path),str(Path(__file__).resolve().parent)],
                          text=True,capture_output=True,timeout=12)
    assert result.returncode==0,result.stdout+result.stderr


def test_partial_coalesced_frames_retain_capacity_and_resume_after_temporary_pressure(monkeypatch):
    from demiflow.execution.contracts.recovery_contract import document
    run=SimpleNamespace(_object_resource_lock=Lock(),_driver_control_budget=None)
    budget=bind_run_control(run,capacity_bytes=1<<20,raw_window_bytes=65536)
    execution=SimpleNamespace(_action=SimpleNamespace(action_id='a'),_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
    owner=DriverControlResidency(execution,budget)
    receiver,sender=socket.socketpair()
    reader=ControlFrameReader(receiver,timeout_s=2)
    port=owner.frame_admission(receiver)
    messages=[{'result':{'text':'x'*5000}},{'result':{'text':'second'}}]
    packet=b''.join(len(raw).to_bytes(4,'big')+raw for raw in map(document,messages))
    decoded=[]
    original=json.loads
    def loads(raw,*args,**kwargs):
        decoded.append(len(raw))
        return original(raw,*args,**kwargs)
    monkeypatch.setattr(json,'loads',loads)
    blocker=None
    try:
        sender.sendall(packet[:2])
        assert reader.read_ready(max_messages=1,admission=port)==()
        sender.sendall(packet[2:500])
        assert reader.read_ready(max_messages=1,admission=port)==()
        held=owner._raw[id(receiver)]
        assert held.size==4096+3*sys.getsizeof(reader._buffer)
        blocker=budget.acquire(('other','received'),200000,lane='ingress')
        assert blocker is not None
        sender.sendall(packet[500:])
        assert reader.read_ready(max_messages=1,admission=port)==()
        assert decoded==[] and reader._buffer
        assert held.size==4096+3*sys.getsizeof(reader._buffer)
        assert held.size>4096+3*len(reader._buffer)
        blocker.release()
        values=reader.read_ready(max_messages=1,admission=port)
        assert values==(messages[0],)
        owner.finish_frame(values[0])
        values=reader.read_ready(max_messages=1,admission=port)
        assert values==(messages[1],)
        owner.finish_frame(values[0])
        assert len(decoded)==2 and not owner._raw and held.released
    finally:
        if blocker is not None:blocker.release()
        reader._buffer.clear()
        receiver.close();sender.close();owner.close()
    assert not any(budget.usage().values())


def test_original_hold_shrink_cannot_grow_revive_or_change_owner():
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    budget=ControlBudget(capacity_bytes=1000,completion_bytes=200)
    hold=budget.acquire(('raw','socket'),700)
    hold.shrink_to(300)
    assert hold.size==300 and budget.usage()['control']==300
    assert hold.grow(100)
    assert budget.usage()['control']==400
    with pytest.raises(DataflowError,match='allocate new bytes'):hold.shrink_to(401)
    other=ControlBudget(capacity_bytes=1000,completion_bytes=200)
    with pytest.raises(DataflowError,match='original owner'):other.shrink_to(hold,200)
    assert budget.usage()['control']==400 and other.usage()['control']==0
    hold.release()
    with pytest.raises(DataflowError,match='Retired'):hold.shrink_to(1)
    assert not any(budget.usage().values())


def test_raw_and_decode_together_over_lane_refuse_before_json(monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.control_memory import control_frame_memory, SMALL_REPLY_BYTES
    from demiflow.execution.contracts.recovery_contract import document
    run=SimpleNamespace(_object_resource_lock=Lock(),_driver_control_budget=None)
    budget=bind_run_control(run,capacity_bytes=1<<20,raw_window_bytes=65536)
    execution=SimpleNamespace(_action=SimpleNamespace(action_id='a'),_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
    owner=DriverControlResidency(execution,budget)
    receiver,sender=socket.socketpair()
    reader=ControlFrameReader(receiver,timeout_s=2)
    value={'result':{'text':'x'*15000}}
    assert control_frame_memory(document(value))*3+SMALL_REPLY_BYTES < budget.capacities['ingress']
    def forbidden(*args,**kwargs):
        pytest.fail('Combined raw/decode demand was not admitted')
    monkeypatch.setattr(json,'loads',forbidden)
    try:
        send_message(sender,value)
        with pytest.raises(DataflowError,match='frame and original raw input'):
            reader.read_ready(max_messages=1,admission=owner.frame_admission(receiver))
        assert reader._buffer and owner._raw[id(receiver)].size>len(reader._buffer)
    finally:
        reader._buffer.clear()
        receiver.close();sender.close();owner.close()
    assert not any(budget.usage().values())


def test_small_socket_reply_progresses_while_original_failed_consumer_still_owns_its_frame():
    run=SimpleNamespace(_object_resource_lock=Lock(),_driver_control_budget=None)
    budget=bind_run_control(run,capacity_bytes=1<<20,raw_window_bytes=65536)
    execution=SimpleNamespace(_action=SimpleNamespace(action_id='a'),_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
    owner=DriverControlResidency(execution,budget)
    original=owner.acquire(208642)
    receiver,sender=socket.socketpair()
    reader=ControlFrameReader(receiver,timeout_s=2)
    value={'receipt':{'state':'Drained'}}
    try:
        send_message(sender,value)
        frames=reader.read_ready(max_messages=1,admission=owner.frame_admission(receiver))
        assert frames==(value,) and not original.released
        owner.finish_frame(frames[0])
        assert budget.usage()['ingress']==original.size
    finally:
        reader._buffer.clear()
        receiver.close();sender.close();original.release();owner.close()
    assert not any(budget.usage().values())


def test_one_mib_failure_uses_original_reply_room_and_keeps_live_formatter_through_close(tmp_path, monkeypatch):
    from threading import Event
    import time
    from test_runtime_v3_journal_wakeup import service_env,event
    from demiflow.execution.contracts import dataflow_failures
    entered,release=Event(),Event()
    original=dataflow_failures.failure_payload
    def blocked(error):
        result=original(error)
        entered.set()
        assert release.wait(3)
        return result
    monkeypatch.setattr(dataflow_failures,'failure_payload',blocked)
    with service_env(tmp_path) as env:
        budget=bind_run_control(env.run,capacity_bytes=1<<20,raw_window_bytes=65536)
        env.service.bind_control_budget(budget)
        def failure(*args,**kwargs):
            raise ValueError('Journal lookup exceeds max_bytes before JSON decoding')
        monkeypatch.setattr(env.service,'reserve',failure)
        request=event(env,1)
        try:
            assert env.service.submit(request) and entered.wait(2)
            held=env.service._control_holds[request.operation_id]
            workspace=env.service._control_failures[request.operation_id]
            assert workspace.size+65536>=dataflow_failures.failure_memory_bound(ValueError())
            env.service.close(deadline_ms=0)
            reply,=env.service.poll_replies(max_replies=4)
            assert reply.reply.error_code=='UNKNOWN_EFFECT'
            env.service.acknowledge_reply(reply)
            assert not held.released and not workspace.released
            assert not env.service.physically_stopped()
        finally:
            release.set()
        until=time.monotonic()+2
        while not env.service.physically_stopped() and time.monotonic()<until:time.sleep(.01)
        assert env.service.physically_stopped() and held.released and workspace.released
        assert not any(budget.usage().values())


def test_one_way_failure_keeps_all_decode_copies_without_reserving_an_rpc_reply(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_failures import failure_payload
    from demiflow.execution.contracts.dataflow_codec import encode_wire,event_from_dict
    from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES,control_frame_memory
    from demiflow.execution.contracts.recovery_contract import document
    from test_runtime_v3_journal_wakeup import service_env,event
    with service_env(tmp_path) as env:
        budget=bind_run_control(env.run,capacity_bytes=1<<20,raw_window_bytes=65536)
        execution=SimpleNamespace(_action=env.action,_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
        owner=DriverControlResidency(execution,budget)
        receiver,sender=socket.socketpair()
        reader=ControlFrameReader(receiver,timeout_s=2)
        original=replace(event(env,1),kind='failure',payload=failure_payload(ValueError('original history too wide')))
        wire={'type':'worker_event','event':json.loads(encode_wire(original,type_name='WorkerEvent',bounds=env.bounds))['payload']}
        try:
            send_message(sender,wire)
            frame,=reader.read_ready(max_messages=1,admission=owner.frame_admission(receiver))
            hold=owner._frames[id(frame)]
            peak=hold.size
            received=owner.event_from_frame(frame,event_from_dict(frame['event'],bounds=env.bounds))
            assert received==original and hold.size==peak-SMALL_REPLY_BYTES
            assert hold.size==3*control_frame_memory(document(wire))
            assert not hold.released
            owner.finish_event(received)
            assert hold.released
        finally:
            reader._buffer.clear()
            receiver.close();sender.close();owner.close()
        assert not any(budget.usage().values())


@pytest.mark.parametrize('kind', ['failure', 'reserve'])
def test_direct_carrier_event_uses_same_actual_reply_contract_as_socket(tmp_path, kind):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_failures import failure_payload
    from demiflow.execution.contracts.dataflow_codec import encode_wire,decode_wire
    from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES,control_frame_memory
    from test_runtime_v3_journal_wakeup import service_env,event
    with service_env(tmp_path) as env:
        budget=bind_run_control(env.run,capacity_bytes=1<<20,raw_window_bytes=65536)
        execution=SimpleNamespace(_action=env.action,_polled_events=deque(),**{field:{} for field in _RETAINED_FIELDS})
        owner=DriverControlResidency(execution,budget)
        original=event(env,1)
        if kind=='failure':original=replace(original,kind=kind,payload=failure_payload(ValueError('original failure')))
        raw=encode_wire(original,type_name='WorkerEvent',bounds=env.bounds)
        try:
            received=owner.frame_admission(object()).decode_event(raw,
                lambda value:decode_wire(value,type_name='WorkerEvent',bounds=env.bounds))
            hold=owner._events[id(received)]
            assert received==original
            assert hold.size==3*control_frame_memory(raw)+(SMALL_REPLY_BYTES if kind=='reserve' else 0)
            assert not owner._auxiliary and not hold.released
            owner.discard_event(received)
            assert hold.released
        finally:owner.close()
        assert not any(budget.usage().values())
