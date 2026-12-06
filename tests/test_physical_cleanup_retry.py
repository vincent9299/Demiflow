"""Only a consumed, known busy close permits another original stop request."""
from concurrent.futures import ThreadPoolExecutor
import time
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.control_errors import is_physical_cleanup_pending
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.thread import ThreadHostEndpoint
from demiflow.execution.worker.runtime import WorkerRuntime
from test_module_08_control_failure_cleanup import original_account
from test_module_08_host_resources import _stop_endpoint


@pytest.mark.parametrize('kind', ['busy', 'unknown', 'mixed', 'truncated'])
def test_original_close_response_only_retries_a_complete_known_wait(kind):
    busy = DataflowError('CAPACITY_PENDING', 'reader still owns view', retryable=True)
    unknown = DataflowError('UNKNOWN_EFFECT', 'reader outcome unavailable')
    error = {'busy': ExceptionGroup('cleanup', [busy]), 'unknown': unknown,
             'mixed': ExceptionGroup('cleanup', [busy, unknown]),
             'truncated': ExceptionGroup('cleanup', [busy] * 16 + [unknown])}[kind]
    calls = []
    class Boundary(WorkerRuntime):
        def __init__(self):
            self._v3_executor = None
        def handle(self, message, *, now_ms):
            calls.append(message['operation_id'])
            if len(calls) == 1:
                raise error
            return dict(kind='DrainProof')
        def close(self):
            pass
    runtime = Boundary()
    with ThreadPoolExecutor(max_workers=1) as pool:
        unit = NS(submit=lambda name, message: pool.submit(runtime.handle_host_command, message))
        endpoint = _stop_endpoint(ThreadHostEndpoint, 'allocation',
            NS(units={'allocation': unit}, pull=lambda *a, **k: ()))
        budget, residency = original_account(endpoint)
        baseline = budget.usage()
        try:
            deadline = time.monotonic() + 3
            endpoint.begin_stop(reason='action_failed', cancel=True, deadline=deadline)
            first = endpoint._stop_pending
            endpoint.begin_stop(reason='action_failed', cancel=True, deadline=deadline)
            assert endpoint._stop_pending is first  # No concurrent second close.
            with pytest.raises(BaseException):
                endpoint.finish_stop(deadline=deadline)
            assert not endpoint._cleanup_completed and budget.usage() == baseline
            assert is_physical_cleanup_pending(first['failure']) == (kind == 'busy')
            endpoint.begin_stop(reason='action_failed', cancel=True, deadline=deadline)
            if kind == 'busy':
                endpoint.finish_stop(deadline=deadline)
                assert endpoint._cleanup_completed and len(calls) == 2
                assert calls[0] != calls[1]
            else:
                assert endpoint._stop_pending is first and len(calls) == 1
                with pytest.raises(BaseException):
                    endpoint.finish_stop(deadline=deadline)
                assert not endpoint._cleanup_completed
            assert budget.usage() == baseline
        finally:
            residency.close()
    assert not any(budget.usage().values())


def test_thread_provider_keeps_known_busy_shell_until_its_actual_close(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.hosts import dataflow_worker_host
    from demiflow.execution.hosts.thread import _ThreadUnit
    from test_module_08_host_resources import _envelope
    released, calls = Event(), []
    class Shell:
        def __init__(self, *args):
            pass
        def close(self):
            calls.append(True)
            if not released.is_set():
                raise DataflowError('CAPACITY_PENDING', 'original reader remains', retryable=True)
    monkeypatch.setattr(dataflow_worker_host, 'HostedDataflowWorker', Shell)
    unit = _ThreadUnit({'boot_id': 'boot', 'dataflow_v3': {'bounds': {'max_pending_events': 2}}},
        spec_hash='0' * 64, envelope=_envelope(tmp_path))
    try:
        unit.ready.result(timeout=2)
        assert not unit.shutdown(timeout_ms=1000)
        assert unit.thread.is_alive() and not unit._stop_sent and calls == [True]
        released.set()
        assert unit.shutdown(timeout_ms=2000)
        assert not unit.thread.is_alive() and unit.cleanup_error is None and len(calls) == 2
    finally:
        released.set()
        unit.shutdown(timeout_ms=2000)
