"""Finite co-location retains original cold finish cursors and kernel owners."""
import pytest

from demiflow.execution.seal.sealed_plans import load_execution_plan
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


@pytest.mark.parametrize('kind', ['sort', 'shuffle'])
def test_other_finite_suffixes_resume_original_partial_output(tmp_path, monkeypatch, operator_store_capability, kind):
    if kind == 'sort':
        import test_operator_checkpoint_finite_sealed as original
        monkeypatch.setattr(original, 'independent_finite', compile_operator_checkpoint_dataflow)
        original.test_finite_cold_restore_keeps_original_spool_and_borrowed_finish_cursor(
            tmp_path, monkeypatch, operator_store_capability, 'process', 1, 'consumer', False)
        kernel = 'SortOp'
    else:
        import test_operator_checkpoint_finite_kernels as original
        monkeypatch.setattr(original, 'independent_finite', compile_operator_checkpoint_dataflow)
        original.test_finite_layout_resumes_original_partial_output(
            tmp_path, monkeypatch, operator_store_capability, 'shuffle')
        kernel = 'RandomShuffleOp'
    sealed = load_execution_plan(tmp_path / 'run', 'action-1', purpose='confirmed_results')
    graph, physical = sealed['graph'], sealed['physical']
    occurrence, = [node.occurrence_id for node in graph.nodes if node.kernel.kind == kernel]
    stage, = [stage for stage in physical.stages if occurrence in stage.occurrences]
    assert set(stage.occurrences) == {occurrence, *graph.terminals}
    assert not set(stage.occurrences).intersection(graph.sources)
    assert physical.operator_checkpoint is not None
