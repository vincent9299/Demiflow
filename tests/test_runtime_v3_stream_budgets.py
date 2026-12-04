"""run_stream must not escape the public worker/memory limits of Dataset actions."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.hosts.run_state import RunResourceState


def _increment(row):
    return {'n': row['n'] + 1}


@pytest.mark.parametrize('workers', [1, 2])
def test_stream_terminal_uses_original_allocator_and_public_envelope(tmp_path, monkeypatch, workers):
    observed, charges = [], []
    prepare, charged = DataflowExecution.prepare, RunResourceState._charged
    def capture(execution):
        sealed = prepare(execution)
        observed.append(execution._physical)
        return sealed
    def charge(state, db, scope):
        value = charged(state, db, scope)
        charges.append(dict(value))
        assert value['workers'] <= workers
        assert value['memory_bytes'] <= 128 * 1024
        return value
    monkeypatch.setattr(DataflowExecution, 'prepare', capture)
    monkeypatch.setattr(RunResourceState, '_charged', charge)
    with RunContext.start(tmp_path/'run') as run, _local_execution(workers=workers, memory_bytes=128*1024):
        stats = data.from_items([{'n': n} for n in range(6)]).map(_increment, concurrency=1).run_stream()
        assert stats.emitted == 6 and stats.metrics['committed_output'] == {'rows': 6}
        assert all(commit['status'] == 'acked' for commit in run.journal.execution_commits('action-1'))
    assert observed[0].policy.max_active_workers == workers
    assert observed[0].bounds.max_resident_bytes == 128 * 1024
    assert charges and max(c['workers'] for c in charges) > 0


def test_stream_refuses_an_indivisible_stage_before_upstream_start(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    started = []
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', lambda *args, **kwargs: started.append(args))
    with pytest.raises(DataflowError, match='resident budget'):
        # Explicit row/batch ceilings: whatever the concurrency, one call needs
        # its input, its output and one waiting row (3 x 32 KiB), more than
        # this run holds after its control reserve.
        with RunContext.start(tmp_path/'run', limits={
                'max_row_bytes': 32 * 1024, 'max_batch_bytes': 32 * 1024}), \
                _local_execution(workers=1, memory_bytes=96 * 1024):
            data.from_items([{'n': 1}]).map(_increment, concurrency=4).run_stream()
    assert not started
