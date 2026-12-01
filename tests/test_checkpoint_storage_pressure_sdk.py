"""Actual retained output and next-cut storage compete in the original budget."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest
from contextlib import nullcontext
from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from test_checkpoint_automatic_capture import LIMITS, pipeline


@pytest.mark.parametrize(('worker_mode', 'rows', 'exhausts'), [
    ('thread', 144, False), ('process', 144, False), ('thread', 256, True),
], ids=['thread-continues', 'process-continues', 'retained-output-exhausts'])
def test_actual_checkpoint_capacity_pressure_collects_retired_material_and_continues(
        tmp_path, monkeypatch, worker_mode, rows, exhausts):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.storage import gc
    ensure, collect = RunJournal.ensure_checkpoint_plan_capacity, gc.collect_retired_checkpoint_material
    exhausted, collections, observed = [], [], []
    handle = DataflowExecution._handle_event

    def measure_capacity(journal, *args, **kwargs):
        available = ensure(journal, *args, **kwargs)
        if not available:
            exhausted.append(journal.storage_usage())
        return available

    def collect_actual(action, **kwargs):
        result = collect(action, **kwargs)
        collections.append(result)
        return result

    def observe(execution, event):
        result = handle(execution, event)
        if event.kind.startswith('checkpoint_storage_'):
            observed.append(event.kind)
        return result

    monkeypatch.setattr(RunJournal, 'ensure_checkpoint_plan_capacity', measure_capacity)
    monkeypatch.setattr(gc, 'collect_retired_checkpoint_material', collect_actual)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observe)
    # The unchanged passive P for this graph is about 47.3 MB. Only actual
    # retained objects/carriers can exhaust the remaining original disk
    # envelope. Natural final output also needs its own ordinary writer space;
    # it cannot borrow P. No capacity result or GC receipt is synthesized.
    limits = {**LIMITS, 'max_scratch_bytes': 48_000_000, 'timeout_s': 90}
    expected = (pytest.raises(DataflowError, match='BUDGET_EXCEEDED: Retained runtime material')
                if exhausts else nullcontext())
    with expected:
        with RunContext.start(tmp_path / 'run', limits=limits) as run, _local_execution(
                worker_mode=worker_mode, workers=1, partitions=1):
            try:
                assert pipeline(rows).take_all(max_rows=rows, max_bytes=1024**2) == [{'id': i} for i in range(rows)]
            except BaseException as error:
                error.add_note('Actual exhausted storage charges: ' + repr(exhausted))
                error.add_note('Original collector results: ' + repr(collections))
                error.add_note('Actual storage control events: ' + repr(observed))
                if exhausts and isinstance(error, DataflowError) and error.code == 'BUDGET_EXCEEDED':
                    # Keep the genuine failure through RunContext.__exit__.
                    # Confirmed outputs remain readable, never fake GC credit.
                    from demiflow.execution.storage.state_artifacts import StateArtifacts
                    facts = run.journal.execution_commits('action-1')
                    last = facts[-1]
                    image = StateArtifacts(run).read(last['prepared']['state']['dataflow-cut-v3'])['image']['payload']
                    assert not image['cut']['final']
                    assert 0 < last['prepared']['sinks']['take_all']['rows'] < rows
                    assert all(fact['status'] == 'acked' for fact in facts)
                raise
            assert all(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))
    assert exhausted, 'The test did not reach actual next-checkpoint capacity pressure'
    assert any(result['bytes'] > 0 for result in collections), collections
    assert observed.count('checkpoint_storage_quiesced') >= 1
    assert observed.count('checkpoint_storage_resumed') == observed.count('checkpoint_storage_quiesced')
