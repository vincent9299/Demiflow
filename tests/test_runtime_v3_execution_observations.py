"""Public diagnostics bind to real worker events, not planned or legacy tasks."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import os
import threading
from types import SimpleNamespace

import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


def identity(row):
    return {**row, 'pid': os.getpid(), 'tid': threading.get_native_id()}


def worker_receipts(monkeypatch):
    """Observe accepted live control facts before their bounded owner retires."""
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.journal import run_telemetry
    values, final = [], []
    accept = DataflowExecution._handle_event
    metadata = run_telemetry.record_execution_metadata
    def received(execution, event):
        result = accept(execution, event)
        if event.kind in {'ready', 'work_started'}:
            assert len(values) < 64
            values.append(dict(event.payload, allocation_id=event.allocation_id,
                               boot_id=event.boot_id, work_id=event.work_id))
        return result
    def completed(request, execution):
        final.append(dict(peak=execution._peak_active_workers,
                          maximum=execution._physical.bounds.max_active_workers,
                          plan_id=execution._physical.plan_id,
                          dag_id=execution._graph.dag_id))
        return metadata(request, execution)
    monkeypatch.setattr(DataflowExecution, '_handle_event', received)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', completed)
    return values, final


def test_real_worker_identity_stage_counts_and_admitted_bounds(tmp_path, monkeypatch):
    received, completed = worker_receipts(monkeypatch)
    with _local_execution(workers=2) as session:
        plan = data.from_items([{'i': i} for i in range(3)]).map(identity, label='identity')
        result = plan.take_all(max_rows=1_000_000, max_bytes=1024**3)
        facts = session.stats
        observed = {(item['worker_process_id'], item['runner_thread_id']) for item in received}
        assert {(row['pid'], row['tid']) for row in result} <= observed
        assert all(pid != os.getpid() for pid, _ in observed)
        assert facts['engine'] == 'dataflow_v3' and facts['status'] == 'complete'
        assert facts['rows_output'] == 3
        assert facts['plan_id'] == completed[-1]['plan_id'] and facts['dag_id'] == completed[-1]['dag_id']
        assert 0 < completed[-1]['peak'] <= completed[-1]['maximum'] == 2
        assert not {'workers_used', 'workers', 'stages', 'peak_pending_tasks'} & facts.keys()
        # Exact input counts are produced only for explicit stream control.
        drained = []
        result = plan.run(on_drain=drained.append)
        assert result.committed_output_rows == 3 and len(drained) == 1
        stage = drained[0].stage('identity')
        assert stage['in'] == stage['emitted'] == 3
        assert 'query' not in stage


def test_failed_business_status_is_not_overwritten_by_cleanup_cancel(tmp_path):
    def fail(row):
        raise ValueError('observed business failure')
    with pytest.raises(ValueError, match='observed business failure'):
        with RunContext.start(tmp_path / 'run') as run, _local_execution() as session:
            plan = data.from_items([{'i': 1}]).map(fail)
            try:
                plan.take_all(max_rows=1_000_000, max_bytes=1024**3)
            finally:
                assert session.stats['status'] == 'failed'
                assert session.stats['failure_type'] == 'builtins.ValueError'
                assert not run.journal.execution_commits('action-1')


def test_early_terminal_completion_reports_actual_prefix_stop(tmp_path, monkeypatch):
    received, completed = worker_receipts(monkeypatch)
    with _local_execution() as session:
        assert data.range(10000).map(identity).take(1)[0]['id'] == 0
        assert session.stats['status'] == 'closed_early'
        assert session.stats['state'] == 'succeeded'
        assert session.stats['rows_output'] == 1
        assert received and completed and all(row['worker_process_id'] != os.getpid() for row in received)
        assert 'workers_used' not in session.stats


def test_ready_identity_must_be_stable_and_nonnegative():
    # Explicit event-consumer component boundary; actual process execution above.
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    execution = DataflowExecution.__new__(DataflowExecution)
    lease = SimpleNamespace(stage_id='s', partition_ids=('p',))
    execution._endpoints = {'a': object()}
    execution._scheduler = SimpleNamespace(leases={'a': lease})
    execution._observed_workers = {}
    execution._current_worker_observations = {}
    execution._observed_worker_count = 0
    execution._worker_detail_bytes = 0
    execution._bounds = SimpleNamespace(max_partitions=1, max_control_bytes=512)
    execution._peak_active_workers = 0
    def ready(pid, tid):
        return SimpleNamespace(kind='ready', allocation_id='a', boot_id='b',
            payload={'worker_process_id': pid, 'runner_thread_id': tid})
    execution._handle_event(ready(7, 9))
    execution._handle_event(ready(7, 9))
    assert execution._peak_active_workers == 0  # ready receipt order is not concurrency
    assert execution._observed_worker_count == len(execution._observed_workers) == 1
    with pytest.raises(DataflowError, match='changed'):
        execution._handle_event(ready(8, 9))
    with pytest.raises(DataflowError, match='positive PID'):
        execution._handle_event(ready(True, 9))


def test_worker_identity_details_are_bounded_without_losing_exact_boot_count():
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    execution = DataflowExecution.__new__(DataflowExecution)
    lease = SimpleNamespace(stage_id='s', partition_ids=('p',))
    execution._endpoints = {'a': object(), 'b': object()}
    execution._scheduler = SimpleNamespace(leases={'a': lease, 'b': lease})
    execution._observed_workers = {}
    execution._current_worker_observations = {}
    execution._observed_worker_count = 0
    execution._worker_detail_bytes = 0
    execution._bounds = SimpleNamespace(max_partitions=1, max_control_bytes=512)
    def ready(allocation, pid):
        return SimpleNamespace(kind='ready', allocation_id=allocation, boot_id=allocation,
            payload={'worker_process_id': pid, 'runner_thread_id': 10})
    execution._handle_event(ready('a', 7))
    execution._handle_event(ready('b', 8))
    execution._handle_event(ready('b', 8))
    assert execution._observed_worker_count == 2
    assert len(execution._observed_workers) == 1
    assert execution._worker_detail_bytes <= 512
    with pytest.raises(DataflowError, match='changed'):
        execution._handle_event(ready('b', 9))
    # A smaller byte budget also bounds details even when count capacity remains.
    execution._observed_workers.clear()
    execution._current_worker_observations.clear()
    execution._worker_detail_bytes = 0
    execution._bounds = SimpleNamespace(max_partitions=10, max_control_bytes=1)
    execution._handle_event(ready('a', 7))
    assert not execution._observed_workers and execution._worker_detail_bytes == 0


def test_new_work_thread_preserves_the_same_physical_worker_count():
    from types import SimpleNamespace
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError

    execution = DataflowExecution.__new__(DataflowExecution)
    lease = SimpleNamespace(stage_id='stage', partition_ids=('p1', 'p2'))
    execution._endpoints = {'allocation': object()}
    execution._scheduler = SimpleNamespace(leases={'allocation': lease})
    execution._observed_workers, execution._current_worker_observations = {}, {}
    execution._observed_worker_count = execution._worker_detail_bytes = 0
    execution._bounds = SimpleNamespace(max_partitions=8, max_control_bytes=1024)
    execution._started_works = set()

    def started(work_id, epoch, tid):
        return SimpleNamespace(kind='work_started', allocation_id='allocation', boot_id='boot',
            work_id=work_id, assignment_epoch=epoch, payload={'worker_process_id': 7, 'runner_thread_id': tid})

    execution._phase_work_assignments = {'work-1': ('allocation', 'boot', 1)}
    execution._handle_event(started('work-1', 1, 10))
    execution._phase_work_assignments = {'work-2': ('allocation', 'boot', 2)}
    execution._handle_event(started('work-2', 2, 11))
    assert execution._observed_worker_count == 1
    assert execution._started_works == {'work-1', 'work-2'}
    with pytest.raises(DataflowError, match='identity changed'):
        execution._handle_event(started('work-2', 2, 12))
    with pytest.raises(DataflowError, match='exact work reservation'):
        execution._handle_event(started('work-1', 1, 10))
