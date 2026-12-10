"""POST-REVIEW K3: real08 receivers/accounts with explicit09 error boundaries."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from types import SimpleNamespace as NS
import uuid

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, recv_message, send_message
from test_module_08_host_resources import _stop_endpoint


def original_account(endpoint):
    from demiflow.execution.action_driver.control_residency import DriverControlResidency, _RETAINED_FIELDS
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget = ControlBudget(capacity_bytes=32 << 20, completion_bytes=2 << 20, ingress_bytes=16 << 20)
    execution = NS(_action=NS(action_id='action'), _polled_events=deque(),
                   **{name: {} for name in _RETAINED_FIELDS})
    execution._chunk_gc_cursor = None
    residency = DriverControlResidency(execution, budget)
    endpoint._control_residency = residency
    endpoint._frame_admission = residency.frame_admission(endpoint)
    return budget, residency


# A real child/socket/unit and actual09 wire failure encoding. Only business
# Verify/receive is substituted: this is not a successful physical SDK startup.
ERROR_WORKER = """
import socket,sys,time
from demiflow.execution.worker.runtime import WorkerRuntime
from demiflow.execution.hosts.worker_bootstrap import recv_message,send_message
class Boundary(WorkerRuntime):
    def __init__(self): self._v3_executor=None
    def handle(self,message,*,now_ms):
        if message['kind'] not in ('Cancel','Drain'):
            if len(sys.argv)>2: time.sleep(.3)
            raise ValueError('original startup failure')
        return {'kind':'DrainProof'}
    def receive(self,command): raise ValueError('original transport failure')
    def close(self): pass
sock=socket.socket(fileno=int(sys.argv[1]))
runtime=Boundary()
while True:
    message=recv_message(sock,deadline=time.monotonic()+20)
    if runtime.handle_socket_command(message,bounds=None,send=lambda v:send_message(sock,v)):
        # A stop receipt alone is not physical exit.
        assert sock.recv(1)==b'x'
        break
sock.close()
"""


@pytest.mark.parametrize('operation', ['k3', 'transport', 'late-k3'])
def test_actual_process_error_then_stop_exit_and_original_receive_release(tmp_path, operation):
    from demiflow.resources.process_unit import ManagedProcessUnit, _save, process_identity
    unit = ManagedProcessUnit(tmp_path / 'units')
    fd, lock = unit.acquire_unit('scope', 'allocation', 'b' * 64, deadline=time.monotonic() + 3)
    driver, worker = socket.socketpair()
    endpoint = _stop_endpoint(LocalHostEndpoint, 'allocation', NS(driver_socks={'allocation': driver}))
    endpoint._sock = driver
    endpoint._activated = False
    endpoint._control_reader = ControlFrameReader(driver, timeout_s=3)
    budget, residency = original_account(endpoint)
    process = subprocess.Popen([sys.executable, '-B', '-c', ERROR_WORKER, str(worker.fileno()),
        *(['late'] if operation == 'late-k3' else [])],
        pass_fds=(worker.fileno(), fd), cwd=Path(__file__).resolve().parents[1])
    os.close(fd)
    worker.close()
    _save(unit.directory('scope', 'allocation') / 'process.json',
          dict(spec_hash='b' * 64, identity={**process_identity(process.pid), 'unit': lock}))
    def observe(*args):
        actual = unit.inspect('scope', 'allocation', process=process)
        return dict(boot_id='boot', cleanup='CONFIRMED' if actual['phase'] == 'TERMINATED' else 'UNCONFIRMED')
    endpoint._state = NS(read_allocation=observe)
    baseline = budget.usage()
    try:
        if operation == 'late-k3':
            with pytest.raises(DataflowError, match='timed out'):
                endpoint._send_k3_until('Verify', {}, deadline=time.monotonic() + .1)
            assert len(endpoint._late_k3) == 1 and not endpoint._cleanup_completed
        for _ in range(0 if operation == 'late-k3' else 3):
            with pytest.raises(ValueError, match='original .* failure'):
                if operation == 'k3':
                    endpoint._send_k3_until('Verify', {}, deadline=time.monotonic() + 5)
                else:
                    endpoint._transport_rpc(dict(kind='bind_transport', operation_id=uuid.uuid4().hex),
                                            deadline=time.monotonic() + 5)
            assert not residency._frames and not endpoint._late_k3
            assert budget.usage() == baseline
        endpoint.begin_stop(reason='startup_failed', cancel=True, deadline=time.monotonic() + 3)
        endpoint.finish_stop(deadline=time.monotonic() + 3)
        assert endpoint._cleanup_completed and process.poll() is None and not endpoint._late_k3
        with pytest.raises(DataflowError, match='physical exit'):
            endpoint.retire_receive_buffers(deadline_ms=100)
        driver.sendall(b'x')
        assert process.wait(timeout=3) == 0
        endpoint.retire_receive_buffers(deadline_ms=1000)
        assert not residency._frames and budget.usage() == baseline
    finally:
        driver.close()
        if process.poll() is None:
            process.kill()
        process.wait(timeout=3)
        residency.close()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('operation', ['k3', 'transport'])
@pytest.mark.parametrize('response', ['foreign', 'malformed', 'partial'])
def test_unconfirmed_reply_keeps_original_receive_hold(operation, response):
    driver, worker = socket.socketpair()
    endpoint = _stop_endpoint(LocalHostEndpoint, 'allocation', NS(driver_socks={'allocation': driver}))
    endpoint._sock = driver
    endpoint._control_reader = ControlFrameReader(driver, timeout_s=2)
    budget, residency = original_account(endpoint)
    release = threading.Event()
    def serve():
        incoming = recv_message(worker, deadline=time.monotonic() + 3)
        command = incoming.get('command', incoming)
        if response == 'partial':
            worker.sendall(b'\0\0')
        else:
            send_message(worker, dict(response_to='another-command' if response == 'foreign'
                else command['operation_id'], error=[] if response == 'malformed'
                else dict(code='INTERNAL_PROTOCOL', message='unrelated failure')))
        release.wait(3)
    thread = threading.Thread(target=serve)
    thread.start()
    try:
        with pytest.raises(DataflowError):
            if operation == 'k3':
                endpoint._send_k3_until('Verify', {}, deadline=time.monotonic() + .2)
            else:
                endpoint._transport_rpc(dict(kind='bind_transport', operation_id='original'),
                                        deadline=time.monotonic() + .2)
        assert budget.usage()['ingress'] > 0
        assert residency._raw if response == 'partial' else residency._frames
        if operation == 'k3':
            assert len(endpoint._late_k3) == 1
        assert not endpoint._cleanup_completed
    finally:
        release.set()
        thread.join(3)
        driver.close()
        worker.close()
        residency.close()


def test_thread_k3_repeated_terminal_errors_retire_only_original_response():
    from demiflow.execution.hosts.thread import ThreadHostEndpoint
    from demiflow.execution.worker.runtime import WorkerRuntime
    class Boundary(WorkerRuntime):
        def __init__(self): self._v3_executor = None
        def handle(self, message, *, now_ms):
            if message['kind'] == 'Verify':
                raise ValueError('original threaded failure')
            return dict(kind='DrainProof')
        def close(self): pass
    runtime = Boundary()
    with ThreadPoolExecutor(max_workers=1) as pool:
        unit = NS(submit=lambda name, message: pool.submit(runtime.handle_host_command, message))
        endpoint = _stop_endpoint(ThreadHostEndpoint, 'allocation',
            NS(units={'allocation': unit}, pull=lambda *a, **k: ()))
        budget, residency = original_account(endpoint)
        baseline = budget.usage()
        try:
            for _ in range(3):
                with pytest.raises(ValueError, match='original threaded failure'):
                    endpoint._send_k3_until('Verify', {}, deadline=time.monotonic() + 2)
                assert not residency._frames and budget.usage() == baseline
            endpoint.begin_stop(reason='failed', cancel=True, deadline=time.monotonic() + 2)
            endpoint.finish_stop(deadline=time.monotonic() + 2)
            assert endpoint._cleanup_completed and budget.usage() == baseline
        finally:
            residency.close()
    assert not any(budget.usage().values())
