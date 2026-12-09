"""The coordinator owns periodic policy; Driver supplies actual pending work."""
from dataclasses import replace
from types import SimpleNamespace as NS
import threading

import pytest

from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.contracts.dataflow import RuntimePolicy
from demiflow.execution.contracts.dataflow_errors import DataflowError


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # These cases exercise the historical coordinator/chunk custody contract.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def coordinator():
    value = object.__new__(DataflowCheckpointCoordinator)
    value._physical = NS(policy=RuntimePolicy('local', 'durable', 1, 1, True,
        8, 1000, 1024, 1000, 'trigger-store', 'checkpoint'))
    value._lock = threading.RLock()
    value._pending = {}
    return value


@pytest.mark.parametrize('progress,pending,elapsed,pressure,expected', [
    (0, 4, 0, True, True),       # Completed empty filters still need protection.
    (0, 1, 1000, False, True),  # A slow pending input need not produce a row first.
    (8, 1, 0, False, True),
    (7, 1, 999, False, False),
    (8, 0, 1000, True, False),  # No work; pressure never authorizes a final cut.
])
def test_original_policy_counts_pending_work_independently_of_rows(progress, pending, elapsed, pressure, expected):
    value = coordinator()
    arguments = dict(progress_rows=progress, pending_work_count=pending,
                     elapsed_ms=elapsed, policy=value._physical.policy, pressure=pressure)
    assert value.should_checkpoint(**arguments) is expected
    value._pending['original-candidate'] = object()
    assert value.should_checkpoint(**arguments) is False


@pytest.mark.parametrize('change', [
    {'progress_rows': True}, {'pending_work_count': -1}, {'elapsed_ms': 1.5}, {'pressure': 1},
    {'policy': None},
])
def test_trigger_refuses_invalid_observations_even_with_existing_cut(change):
    value = coordinator()
    value._pending['original-candidate'] = object()
    arguments = dict(progress_rows=0, pending_work_count=1, elapsed_ms=0,
                     policy=value._physical.policy, pressure=False)
    arguments.update(change)
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        value.should_checkpoint(**arguments)


def test_trigger_cannot_replace_the_sealed_policy():
    value = coordinator()
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        value.should_checkpoint(progress_rows=1, pending_work_count=1, elapsed_ms=0,
            policy=replace(value._physical.policy, checkpoint_rows=1))


def test_driver_keeps_sealed_trigger_policy_when_live_worker_capacity_narrows():
    from test_runtime_v3_checkpoint_progress import execution
    driver = execution({('output', 'p0'): 8}, threshold=8)
    driver._policy = replace(driver._policy, max_active_workers=1)
    assert driver._physical.policy.max_active_workers is None
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested


def test_driver_policy_query_cannot_wait_for_publisher_needing_driver_progress():
    value = coordinator()
    publishing, pumped, finished = threading.Event(), threading.Event(), threading.Event()

    def publish():
        with value._lock:
            publishing.set()
            if pumped.wait(2):
                finished.set()

    thread = threading.Thread(target=publish)
    thread.start()
    try:
        assert publishing.wait(2)
        assert value.should_checkpoint(progress_rows=8, pending_work_count=1,
            elapsed_ms=1000, policy=value._physical.policy) is False
        pumped.set()
        thread.join(2)
        assert finished.is_set() and not thread.is_alive()
    finally:
        pumped.set()
        thread.join(2)


def test_driver_counts_released_unconfirmed_work_once_and_excludes_acked_history():
    value = object.__new__(DataflowExecution)
    value._phase_work_assignments = {'live': (), 'released': (), 'acked': ()}
    value._pending_completions = {
        'released': {'committed': False, 'released': True},
        'acked': {'committed': True, 'released': False},
        'older-unconfirmed': {'committed': False, 'released': True},
        'older-acked': {'committed': True, 'released': True},
    }
    value._chunk_domains = {'domain': {'ready': {0: object(), 1: object()}}}
    assert value._checkpoint_pending_work_count() == 5


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_actual_sdk_empty_output_calls_original_coordinator_policy(tmp_path, monkeypatch, mode):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig

    observed = []
    original = DataflowCheckpointCoordinator.should_checkpoint

    def decide(self, **arguments):
        assert arguments['policy'] == self._physical.policy
        observed.append((arguments['pending_work_count'], arguments['progress_rows']))
        return original(self, **arguments)

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'should_checkpoint', decide)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode=mode),
            limits={'timeout_s': 30, 'max_row_bytes': 4096, 'checkpoint_rows': 2}):
        result = data.range(12).filter(lambda row: False).take_all(max_rows=16, max_bytes=65536)
    assert result == []
    assert observed and any(count > 0 for count, _ in observed)
