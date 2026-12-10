"""Real SDK model RPCs and failure cleanup use their original control contracts."""
import threading

import pytest

from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_embeddings import server
from test_runtime_v3_private_embedding_journal import dataset, charged, no_native_calls


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_default_private_embedding_history_finishes_and_retires_control_holds(tmp_path, server, worker_mode):
    path = tmp_path / 'private.sqlite'
    capacities = []
    for index in range(2):
        with RunContext.start(tmp_path / str(index), limits={},
                execution=ExecutionConfig(workers=4, worker_mode=worker_mode, resource_root=tmp_path)) as run:
            rows = dataset(server, path, rows=[{'text': 'a'}]).take_all(max_rows=1, max_bytes=65536)
            assert len(rows) == 1 and len(rows[0]['embedding']) == 3
            assert rows[0]['call']['reused'] is bool(index)
            assert charged(run) == (0 if index else 1)
            no_native_calls(run)
            assert run.journal.source_binding('action-1-state-recovery-restriction')['recovery'] == 'attempt_only'
            budget = run._driver_control_budget
            assert budget.capacity_bytes == 32 << 20
            assert budget.capacity_bytes <= run.limits['max_control_bytes']
            capacities.append(dict(budget.capacities))
        assert not any(budget.usage().values())
        assert not any(thread.name == 'dataflow-private-journal-close' and thread.is_alive()
                       for thread in threading.enumerate())
    assert capacities[0] == capacities[1] and len(server['bodies']) == 1


@pytest.mark.parametrize('column', ['response_json', 'error_json'])
def test_original_large_history_rejection_retires_actual_driver_consumers(tmp_path, server, monkeypatch, column):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from test_runtime_v3_private_embedding_journal import test_large_historical_cache_is_rejected_before_http_and_not_rewritten
    executions = []
    original = DataflowExecution.prepare
    def capture(execution):
        executions.append(execution)  # Keep real owners alive; GC is not cleanup.
        return original(execution)
    monkeypatch.setattr(DataflowExecution, 'prepare', capture)
    test_large_historical_cache_is_rejected_before_http_and_not_rewritten(tmp_path, server, column)
    assert len(executions) == 2
    for execution in executions:
        assert execution._control_physically_closed
        assert execution._control_residency is None
        service = execution._services.journal_service
        assert service.physically_stopped()
        assert not any(service._control_budget.usage().values())
