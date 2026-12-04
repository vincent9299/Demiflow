"""Admitted step phases cannot each take the original whole row/time quantum."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def start_with_original_credit(worker):
    from test_runtime_v3_b import _start, _send
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, encode_source_window_grant
    _start(worker)
    bounds = worker.assignment.bounds
    _send(worker, {'kind': 'resume', 'source_credit': encode_source_window_grant(
        SourceWindowGrant('1', 64, bounds.max_batch_bytes), bounds=bounds)})


@pytest.mark.parametrize('name', ['max_records', 'deadline_ms'])
@pytest.mark.parametrize('value', [True, 0, -1, 2**63, 1.5, '1'])
def test_runner_checks_bounded_integer_quantum_before_reading_its_owners(name, value):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        runner._step_owned(**{'max_records': 1, 'deadline_ms': 5, name: value})


def test_actual_resume_step_leaves_source_for_next_original_quantum(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make()
        start_with_original_credit(item.worker)
        runner = item.worker._runner
        before = tuple(reader.snapshot() for reader in item.worker._readers.values())
        with monkeypatch.context() as patch:
            patch.setattr(runner, '_advance_local_delivery',
                lambda **kw: pytest.fail('transport spent the priority control quantum'))
            assert item.worker.step(max_records=1, deadline_ms=50).processed == 1
        assert tuple(reader.snapshot() for reader in item.worker._readers.values()) == before
        assert runner._source_window.can_read()
        # Original permission remains usable; the source is deferred, not
        # dropped or forced into an invented pause/cut by the smaller step.
        for _ in range(10):
            result = item.worker.step(max_records=1, deadline_ms=50)
            assert result.processed <= 1
            if tuple(reader.snapshot() for reader in item.worker._readers.values()) != before:
                break
        else:
            pytest.fail('original source never progressed after its resume step')


def test_elapsed_command_phase_cannot_start_finite_or_source_work(tmp_path, monkeypatch):
    from demiflow.execution.worker import dataflow_graph_runner as module
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make()
        start_with_original_credit(item.worker)
        runner = item.worker._runner
        # Only the runner's clock is controlled, never lease/transport time.
        now = [runner._metrics_at]
        monkeypatch.setattr(module, 'time', NS(monotonic=lambda: now[0]))
        original = runner._resume_business
        def resume(command):
            original(command)
            now[0] += .02
        monkeypatch.setattr(runner, '_resume_business', resume)
        monkeypatch.setattr(runner, '_advance_input_completions',
            lambda **kw: pytest.fail('finite phase restarted the expired step deadline'))
        before = tuple(reader.snapshot() for reader in item.worker._readers.values())
        assert item.worker.step(max_records=8, deadline_ms=5).processed == 1
        assert tuple(reader.snapshot() for reader in item.worker._readers.values()) == before
