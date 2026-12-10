"""The authenticated native session retains readers in the original host ledger."""
import subprocess
import sys
import time

import pytest

from demiflow.execution.contracts.transport import TransportEndpoint
from demiflow.execution.hosts.transport_identity import observed_transport_facts
from demiflow.execution.hosts.remote_session import open_host_session
from demiflow.resources.contracts import ResourceError
from demiflow.resources.process_unit import process_identity
from test_runtime_v3_remote_resources import environment, invocation, ensure, retire, ledger, SCOPE, BOOT
from test_runtime_v3_remote_host_session import deadline


def test_native_session_reader_retention_survives_owner_reopen_and_real_reader_exit(environment):
    host, run, *_ = environment
    request, grant = invocation(environment)
    allocation = request['allocation_id']
    child = subprocess.Popen([sys.executable, '-B', '-c', 'import sys; sys.stdin.buffer.read(1)'],
                             stdin=subprocess.PIPE)
    try:
        reader = TransportEndpoint(None, 'controller-reader', 'reader-boot', host.host_id,
                                   **observed_transport_facts(process_identity(child.pid)))
        with open_host_session(host, run, deadline=deadline()) as session:
            normal = session.describe_and_normalize(SCOPE, request, deadline=deadline())
            started = ensure(session, request, grant, normal['spec_hash'])
            result = session.transport_reader(SCOPE, allocation, BOOT, reader,
                                               reader_scope_id=None, deadline=deadline())
            original = ledger(environment)
            assert original.record(allocation)['identity'] == result['physical_identity']
            assert original.record(allocation)['transport_readers']
            with pytest.raises(ResourceError, match='possible live reader'):
                original.release(allocation, {'confirmed': True, 'evidence_ref': 'not-sufficient-alone',
                    'identity': result['physical_identity']}, deadline=time.monotonic() + 1)
            child.stdin.close()
            child.wait(timeout=3)
            closed = retire(session, allocation, provider_uid=started['provider_uid'])
            assert closed['cleanup'] == 'CONFIRMED'
            assert ledger(environment).record(allocation)['state'] == 'RELEASED'
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=3)
