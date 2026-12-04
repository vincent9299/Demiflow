"""Logical work must be authorized after physical startup, before user execution."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import replace
import json

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_codec import encode_wire, compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import _EndpointBase
from demiflow.execution.hosts.thread import ThreadHostEndpoint
from demiflow.execution.pipeline.run_context import RunContext


def test_physical_assignment_opens_no_business_and_work_is_exactly_bound(tmp_path, monkeypatch):
    trace = tmp_path / 'calls'
    observed = []
    original_activate = ThreadHostEndpoint.activate
    original_assign = _EndpointBase.assign_work
    original_handle = DataflowExecution._handle_event

    def activate(endpoint, assignment, *, deadline_ms):
        original_activate(endpoint, assignment, deadline_ms=deadline_ms)
        assert not trace.exists()
        host = endpoint._connector._host(endpoint._allocation_id)
        executor = host._runtime._v3_executor
        assert not executor._kernels and not executor._readers
        assert not hasattr(executor, '_runner')

    def assign(endpoint, work, *, assignment_epoch, restore_ref=None):
        assignment = endpoint._assignment
        assert work.work_id == compute_whole_work_id(
            assignment.action_id, assignment.plan_revision, work.stage_id, work.partition_id)
        host = endpoint._connector._host(endpoint._allocation_id)
        original_assign(endpoint, work, assignment_epoch=assignment_epoch, restore_ref=restore_ref)
        command = {'kind': 'assign_work', 'work': encode_wire(work, type_name='PartitionWork',
                   bounds=assignment.bounds).decode(), 'assignment_epoch': assignment_epoch, 'restore_ref': None,
                   **host._runtime._v3_executor._identity()}
        # A retransmitted original dispatch cannot create another runner.
        assert restore_ref is None  # This run has no historical contribution.
        thread = host._runtime._v3_executor._work_start_thread
        host.receive(command)
        assert host._runtime._v3_executor._work_start_thread is thread
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            host.receive(dict(command, assignment_epoch=assignment_epoch + 1))
        assert host._runtime._v3_executor._work_start_thread is thread
        with pytest.raises(DataflowError, match='FENCED'):
            host.receive(dict(command, boot_id='other-boot'))

    def handle(execution, event):
        if event.kind == 'work_started':
            observed.append(event)
            with execution._action.context.journal._connection() as db:
                raw = db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                                 (event.allocation_id,)).fetchone()[0]
            binding = json.loads(raw)
            assert (binding['work_id'], binding['assignment_epoch']) == (event.work_id, event.assignment_epoch)
            assert binding['business_enabled'] and not binding['program_loading']
            with pytest.raises(DataflowError, match='FENCED'):
                execution._validate_event(replace(event, assignment_epoch=event.assignment_epoch + 1))
            stale = replace(event, kind='reserve', payload={'amounts': {}},
                            assignment_epoch=event.assignment_epoch + 1)
            assert execution.services.journal_service.dispatch(stale).error_code == 'FENCED'
            unbound = replace(stale, schema='demiflow.dataflow_event.v3',
                              work_id=None, assignment_epoch=None, payload={'amounts': {}})
            assert execution.services.journal_service.dispatch(unbound).error_code == 'FENCED'
        return original_handle(execution, event)

    def mark(row):
        with trace.open('a') as stream:
            stream.write(str(row['id']) + '\n')
        return row

    monkeypatch.setattr(ThreadHostEndpoint, 'activate', activate)
    monkeypatch.setattr(_EndpointBase, 'assign_work', assign)
    monkeypatch.setattr(DataflowExecution, '_handle_event', handle)
    with RunContext.start(tmp_path / 'run'), _local_execution(worker_mode='thread', workers=1):
        assert data.range(4).map(mark).take_all(max_rows=4, max_bytes=65536) == [
            {'id': i} for i in range(4)]
    assert trace.read_text().splitlines() == ['0', '1', '2', '3']
    assert observed


def test_work_start_failure_keeps_original_cleanup_path(tmp_path, monkeypatch):
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor

    def fail(executor):
        raise DataflowError('SOURCE_CHANGED', 'injected work startup failure')

    monkeypatch.setattr(DataflowWorkerExecutor, 'start', fail)
    with pytest.raises(DataflowError, match='SOURCE_CHANGED'), RunContext.start(tmp_path / 'run') as run:
        with _local_execution(worker_mode='thread', workers=1):
            data.range(1).take_all(max_rows=1, max_bytes=65536)
    with run.journal._connection() as db:
        assert db.execute("SELECT count(*) FROM resource_allocations WHERE cleanup != 'CONFIRMED'").fetchone()[0] == 0


def test_cancel_during_work_construction_keeps_control_live_and_resources_owned(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    import time
    from demiflow.execution.action_driver import dataflow as driver
    from demiflow.execution.kernels import dataflow as kernels

    entered, release = threading.Event(), threading.Event()
    owned = []
    activate, make_kernel = ThreadHostEndpoint.activate, kernels.make_kernel
    make_services = driver.make_driver_services

    def services(action, *, policy, bounds, exchange_shared_min_bytes):
        assert type(exchange_shared_min_bytes) is int and exchange_shared_min_bytes > 0
        return make_services(action, policy=replace(policy, control_timeout_ms=500), bounds=bounds,
                             exchange_shared_min_bytes=exchange_shared_min_bytes)

    def capture(endpoint, assignment, *, deadline_ms):
        activate(endpoint, assignment, deadline_ms=deadline_ms)
        owned.append(endpoint._connector._host(endpoint._allocation_id)._runtime._v3_executor)

    def blocked(*args, **kwargs):
        entered.set()
        assert release.wait(3)
        return make_kernel(*args, **kwargs)

    def cancel():
        assert entered.wait(3)
        executor = owned[0]
        before = time.monotonic()
        try:
            executor.cancel('cooperative:run_cancelled', deadline_ms=50)
            assert time.monotonic() - before < .5
            executor._timeout_ms = 50
            with pytest.raises(DataflowError, match='startup still owns'):
                executor.close()
            assert not executor._closed and executor._work_start_thread.is_alive()
            assert not executor._readers
        finally:
            release.set()

    monkeypatch.setattr(driver, 'make_driver_services', services)
    monkeypatch.setattr(ThreadHostEndpoint, 'activate', capture)
    monkeypatch.setattr(kernels, 'make_kernel', blocked)
    with ThreadPoolExecutor(1) as pool:
        stopped = pool.submit(cancel)
        with pytest.raises(DataflowError), RunContext.start(tmp_path / 'run') as run:
            with _local_execution(worker_mode='thread', workers=1):
                data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=65536)
        stopped.result(5)
    with run.journal._connection() as db:
        assert db.execute("SELECT count(*) FROM resource_allocations WHERE cleanup != 'CONFIRMED'").fetchone()[0] == 0
