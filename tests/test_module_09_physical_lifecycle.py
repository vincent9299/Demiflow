"""K3 activates only the physical shell and Assign opens one work service."""
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_runtime_v3_b import worker_env, _runtime_for, _launch


def test_original_k3_assign_requires_activation_before_any_state_or_service_change(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        before = runtime.plan_revision, runtime.assignment
        try:
            with pytest.raises(ProtocolError, match='requires activation'):
                runtime._execute('Assign', {'assignment': control}, int(time.time()*1000))
            assert (runtime.plan_revision, runtime.assignment) == before
            assert runtime._v3_executor is None
        finally:
            runtime.close()


def test_actual_k3_activate_has_no_business_and_assign_starts_one_service(tmp_path, monkeypatch):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        original, phases = runtime._execute, []
        def command(kind, payload, now_ms):
            result = original(kind, payload, now_ms)
            if kind in ('Activate', 'Assign'):
                worker = runtime._v3_executor
                assert worker._instance_activated
                assert worker._work_binding is None and not worker._kernels and not worker._readers
                assert worker._node_specs == worker._kernel_specs == {}
                if kind == 'Activate':
                    assert worker._work_start_thread is None
                else:
                    assert worker._work_start_thread.is_alive() and worker._admit_open
                phases.append(kind)
            return result
        monkeypatch.setattr(runtime, '_execute', command)
        monkeypatch.setattr(DataflowWorkerExecutor, '_start_current_work',
            lambda *a: pytest.fail('physical startup entered a business constructor'))
        try:
            runtime.activate_assignment(item.assignment)
            assert phases == ['Activate', 'Assign']
            worker = runtime._v3_executor
            original_thread = worker._work_start_thread
            worker.run()
            assert worker._work_start_thread is original_thread
        finally:
            runtime.close()


def test_loaded_instance_run_requires_activation_and_start_does_not_open_work(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        worker = item.worker
        with pytest.raises(DataflowError, match='physical activation'):
            worker.run()
        assert worker._work_start_thread is None
        worker.start()
        assert worker._instance_activated
        assert worker._work_start_thread is None and worker._work_binding is None
        assert not worker._kernels and not worker._readers
        with pytest.raises(DataflowError, match='assigned work'):
            worker._start_current_work()


def test_assign_rechecks_the_original_grant_before_opening_work_service(tmp_path):
    from test_runtime_v3_b import _activate
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            _activate(runtime, item)
            worker = runtime._v3_executor
            before = runtime.plan_revision, runtime.assignment
            assert worker._instance_activated and worker._work_start_thread is None
            with pytest.raises(ProtocolError):
                runtime._execute('Assign', {'assignment': {}}, runtime.grant['expires_at_ms']+1)
            assert (runtime.plan_revision, runtime.assignment) == before
            assert worker._work_start_thread is None and worker._work_binding is None
            assert not worker._kernels and not worker._readers
        finally:
            runtime.close()


def test_failed_service_thread_creation_keeps_admission_closed_and_allows_cleanup(tmp_path, monkeypatch):
    import threading
    from test_runtime_v3_b import _activate
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        runtime = _runtime_for(item, _launch(item, tmp_path))
        try:
            _activate(runtime, item)
            worker = runtime._v3_executor
            before = runtime.plan_revision, runtime.assignment
            from demiflow.execution.contracts.worker import make_worker_control_assignment
            pin = item.assignment.sealed.code_pin_ref.digest
            control = make_worker_control_assignment(item.assignment, grant=runtime.grant,
                manifest_ref={'manifest_id': pin, 'sha256': pin}, ready_deadline_ms=1000)
            start = threading.Thread.start
            def fail_service(thread):
                if thread.name == 'dataflow-work-service':
                    raise RuntimeError('cannot start new thread')
                return start(thread)
            with monkeypatch.context() as patch:
                patch.setattr(threading.Thread, 'start', fail_service)
                with pytest.raises(RuntimeError, match='cannot start new thread'):
                    runtime._execute('Assign', {'assignment': control}, int(time.time()*1000))
            assert (runtime.plan_revision, runtime.assignment) == before
            assert worker._work_start_thread is None and not worker._admit_open
            assert worker._work_binding is None and not worker._kernels and not worker._readers
        finally:
            runtime.close()
        assert worker._closed
