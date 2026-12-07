"""08 waits for actual installation on its original framed socket connection."""
from contextlib import contextmanager
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, recv_message, send_message
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_dataflow_compile_inputs import BOUNDS


@contextmanager
def connection():
    original, remote = socket.socketpair()
    original.settimeout(2)
    remote.settimeout(2)
    endpoint = object.__new__(LocalHostEndpoint)
    endpoint._sock = original
    endpoint._control_reader = ControlFrameReader(original, timeout_s=2)
    endpoint._frame_admission = endpoint._control_residency = None
    endpoint._stop_pending = None
    endpoint._late_k3 = set()
    endpoint._services = SimpleNamespace(bounds=BOUNDS)
    endpoint.deliver_pending_journal_replies = lambda: None
    try:
        yield endpoint, remote
    finally:
        original.close()
        remote.close()


def test_socket_send_is_not_an_installation_acknowledgement():
    with connection() as (endpoint, remote):
        command = {'kind': 'bind_transport', 'operation_id': 'a' * 64}
        results, failures = [], []
        def call():
            try:
                results.append(endpoint._transport_rpc(command, deadline=time.monotonic() + 2))
            except BaseException as error:
                failures.append(error)
        pending = threading.Thread(target=call)
        pending.start()
        try:
            assert recv_message(remote) == {'type': 'dataflow_command', 'command': command}
            assert pending.is_alive() and not results
            send_message(remote, {'response_to': command['operation_id'], 'transport_bound': True})
            pending.join(2)
            assert not pending.is_alive() and results == [True] and not failures
        finally:
            remote.shutdown(socket.SHUT_RDWR)
            pending.join(2)


@pytest.mark.parametrize('response', [
    {'response_to': 'b' * 64, 'transport_bound': True},
    {'response_to': 'a' * 64, 'transport_bound': False},
    {'response_to': 'a' * 64, 'transport_bound': True, 'extra': 1},
])
def test_wrong_or_unconfirmed_receipt_never_installs_a_pair(response):
    with connection() as (endpoint, remote):
        send_message(remote, response)
        with pytest.raises(DataflowError):
            endpoint._transport_rpc({'kind': 'bind_transport', 'operation_id': 'a' * 64},
                                    deadline=time.monotonic() + 1)


def test_unobserved_installation_stays_unknown_at_the_original_deadline():
    with connection() as (endpoint, remote):
        started = time.monotonic()
        with pytest.raises(DataflowError) as unknown:
            endpoint._transport_rpc({'kind': 'bind_transport', 'operation_id': 'a' * 64},
                                    deadline=started + .02)
        assert unknown.value.code == 'UNKNOWN_EFFECT'
        assert time.monotonic() - started < .5
        assert recv_message(remote)['command']['operation_id'] == 'a' * 64
