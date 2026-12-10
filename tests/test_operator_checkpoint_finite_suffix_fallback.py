"""Optional co-location cannot discard a valid independent physical layout."""
import pytest

from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_finite_join import join_rows, expected


@pytest.mark.parametrize('code', ['RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED', 'UNSUPPORTED_CAPABILITY', 'FENCED'])
def test_checkpoint_refusal_retries_original_owners_but_integrity_failure_does_not(
        tmp_path, monkeypatch, operator_store_capability, code):
    from demiflow.planning import operator_checkpoints
    admit = operator_checkpoints.admit_operator_checkpoint_windows
    refused, admitted = [], []
    def restricted(graph, floor_graph, stages, exchanges, **kwargs):
        join, = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'join']
        stage, = [stage for stage in stages if join in stage.occurrences]
        if len(stage.occurrences) > 1:
            refused.append(stage.occurrences)
            raise DataflowError(code, 'combined original checkpoint proof refused')
        result = admit(graph, floor_graph, stages, exchanges, **kwargs)
        admitted.append(stage.occurrences)
        return result
    monkeypatch.setattr(operator_checkpoints, 'admit_operator_checkpoint_windows', restricted)
    declared = {**limits(), 'max_batch_bytes': 32 << 20, 'max_state_bytes': 2 << 20,
                'max_control_bytes': 32 << 20}
    def execute():
        with RunContext.start(tmp_path / 'run', limits=declared,
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
            assert join_rows() == expected()
    if code == 'FENCED':
        with pytest.raises(DataflowError, match='combined original checkpoint proof refused') as failure:
            execute()
        assert failure.value.code == code
        assert refused and not admitted
        return
    execute()
    assert refused and admitted
    sealed = load_execution_plan(tmp_path / 'run', 'action-1', purpose='confirmed_results')
    graph, physical = sealed['graph'], sealed['physical']
    join, = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'join']
    assert next(stage.occurrences for stage in physical.stages if join in stage.occurrences) == (join,)
    assert physical.operator_checkpoint is not None
    assert physical.bounds.max_resident_bytes == declared['memory_bytes']
    assert physical.bounds.max_spill_bytes == declared['max_scratch_bytes']
