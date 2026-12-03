"""Renewal acknowledges the actual physical target, including a lost ACK retry."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.lease_control import encode_lease_renewal, decode_lease_renewed
from demiflow.execution.worker.runtime import WorkerJournalClient
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def client():
    bounds = make_bounds()
    lease = replace(make('WorkerLease'), expires_at_ms=int(time.time()*1000)+10000)
    root = WorkerJournalClient(transport=object(), lease=lease, bounds=bounds)
    # This component fixture starts after the separately tested grant authentication.
    root._grant_doc = dict(run_id='run', attempt=1, fence='fence')
    return root


def command(root, operation='renew', delta=1000):
    lease = root._lease
    return encode_lease_renewal(operation_id=operation, **root._grant_doc,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id,
        previous_expires_at_ms=lease.expires_at_ms,
        expires_at_ms=lease.expires_at_ms+delta, bounds=root._bounds)


def test_actual_application_reply_retries_without_extra_extension():
    root = client()
    request = command(root)
    worker = DataflowWorkerExecutor.__new__(DataflowWorkerExecutor)
    worker.assignment = NS(**root._grant_doc)
    worker._instance_services = NS(journal=root, bounds=root._bounds)
    # Exercise the executor control return as well as the physical lease atom.
    worker._closed = False
    first = worker.receive(request)
    applied = root._lease
    repeated = worker.receive(request)
    assert decode_lease_renewed(first, command=request, bounds=root._bounds) == repeated
    assert root._lease is applied and applied.expires_at_ms == request['expires_at_ms']
    assert not root._pending


@pytest.mark.parametrize('field,value', [('boot_id','other'), ('allocation_id','other'),
    ('run_id','other'), ('previous_expires_at_ms',1), ('expires_at_ms',True)])
def test_invalid_renewal_does_not_mutate_actual_lease(field,value):
    root = client()
    request = command(root)
    before = root._lease
    with pytest.raises(DataflowError):
        root.renew_lease({**request, field:value})
    assert root._lease is before and root._last_lease_renewal is None


def test_same_operation_conflict_and_expired_applied_lease_cannot_revive():
    root = client(); request = command(root)
    root.renew_lease(request)
    with pytest.raises(DataflowError, match='original target'):
        root.renew_lease({**request, 'expires_at_ms':request['expires_at_ms']+1})
    root._physical_lease = replace(root._lease, expires_at_ms=1)
    with pytest.raises(DataflowError, match='expired'):
        root.renew_lease(request)
    assert root._lease.expires_at_ms == 1


def test_parallel_original_targets_have_only_one_actual_application():
    root = client(); requests = [command(root, 'first'), command(root, 'second', 2000)]
    def apply(request):
        try:
            return root.renew_lease(request)
        except DataflowError as error:
            return error
    with ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(apply, requests))
    applied = [reply for reply in replies if isinstance(reply, dict)]
    assert len(applied) == 1 and root._lease.expires_at_ms == applied[0]['applied_expires_at_ms']
    assert sum(isinstance(reply, DataflowError) for reply in replies) == 1
