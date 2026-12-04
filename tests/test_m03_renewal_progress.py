"""Renewal yields original events while retaining target/deadline authority."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.placement import lease_ttl_ms
from test_runtime_v3_c import make

@pytest.mark.parametrize('expire', [False, True])
def test_pending_renewal_keeps_same_target_and_original_deadline(monkeypatch, expire):
    import demiflow.execution.action_driver.dataflow as driver
    mono = [100.0]
    monkeypatch.setattr(driver.time, 'monotonic', lambda: mono[0])
    policy = make('RuntimePolicy', control_timeout_ms=1000)
    ttl = lease_ttl_ms(policy)
    lease = make('WorkerLease', expires_at_ms=100000 + ttl // 2)
    calls, applied, stopped = [], [], []
    def renew(value, *, deadline_ms):
        calls.append((value, deadline_ms))
        if len(calls) < 3:
            raise DataflowError('CAPACITY_PENDING', 'original events await driver', retryable=True)
    endpoint = NS(renew_lease=renew, update_lease=applied.append)
    e = DataflowExecution.__new__(DataflowExecution)
    e._cancelled = False
    e._worker_renewals = {}
    e._policy, e._bounds, e._began_at = policy, NS(timeout_ms=10000), 100.0
    e._services = NS(clock_ms=lambda: int(mono[0]*1000),
        journal_service=NS(renew_worker=applied.append))
    e._scheduler = NS(leases={lease.allocation_id: lease}, cancel_ready=lambda: stopped.append(True))
    e._endpoints = {lease.allocation_id: endpoint}
    e.cancel = lambda reason: stopped.append(reason)
    e._renew_workers()
    target, deadline = e._worker_renewals[lease.allocation_id]
    assert not applied and e._scheduler.leases[lease.allocation_id] == lease
    mono[0] += .1
    e._renew_workers()
    assert calls[0][0] is calls[1][0] is target
    assert 0 < calls[1][1] < calls[0][1] <= 1000
    assert e._worker_renewals[lease.allocation_id] == (target, deadline)
    mono[0] = deadline + .001 if expire else mono[0] + .1
    if expire:
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'): e._renew_workers()
        assert len(calls) == 2 and not applied and stopped
        assert e._scheduler.leases[lease.allocation_id] == lease
    else:
        e._renew_workers()
        assert calls[2][0] is target and applied == [target, target]
        assert e._scheduler.leases[lease.allocation_id] == target
        assert not e._worker_renewals and not stopped
