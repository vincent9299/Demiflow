"""Module08 sender against the original module16 executable K3 contract."""
import socket
import time
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.worker import validate_message
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.hosts.worker_bootstrap import ControlFrameReader, recv_message
from test_module_08_host_resources import _stop_endpoint


def test_cancel_transports_only_original_remaining_deadline_and_keeps_command():
    driver, worker = socket.socketpair()
    driver.settimeout(2)
    worker.settimeout(2)
    endpoint = _stop_endpoint(LocalHostEndpoint, 'allocation', SimpleNamespace(driver_socks={'allocation': driver}))
    endpoint._sock = driver
    endpoint._control_reader = ControlFrameReader(driver, timeout_s=2)
    deadline = time.monotonic() + .5
    try:
        endpoint.begin_stop(reason='user_cancel', cancel=True, deadline=deadline)
        original = endpoint._stop_pending
        envelope = recv_message(worker, deadline=deadline)
        assert envelope['protocol_version'] == {'major': 2, 'minor': 0}
        validate_message(envelope)
        assert set(envelope['payload']) == {'operation_id', 'reason', 'deadline_ms'}
        assert 0 < envelope['payload']['deadline_ms'] <= 500
        endpoint.begin_stop(reason='user_cancel', cancel=True, deadline=deadline)
        assert endpoint._stop_pending is original and original['envelope'] == envelope
        worker.settimeout(.01)
        with pytest.raises(TimeoutError):
            worker.recv(1)
        missing = dict(envelope, payload={k: v for k, v in envelope['payload'].items() if k != 'deadline_ms'})
        with pytest.raises(ProtocolError):
            validate_message(missing)
        legacy = dict(envelope, protocol_version={'major': 1, 'minor': 0})
        with pytest.raises(ProtocolError, match='PROTOCOL_VERSION_UNSUPPORTED'):
            validate_message(legacy)
    finally:
        driver.close()
        worker.close()
