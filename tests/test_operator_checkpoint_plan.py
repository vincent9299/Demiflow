"""Original owner queries compose exact local unit windows before admission."""
from dataclasses import replace

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.compiler_support.capabilities import (
    operator_checkpoint_unit_limits, operator_checkpoint_stage_memory,
    operator_checkpoint_verification_memory,
)
from test_checkpoint_plan_storage import prepared


def test_owner_limits_include_terminal_forest_fused_handoff_and_original_input_tokens(tmp_path):
    with prepared(tmp_path, data.range(3).select_columns(['id'])) as (execution, _):
        graph, physical = execution._graph, execution._physical
        def query(graph=graph, policy=physical.policy):
            return operator_checkpoint_unit_limits(graph, stages=physical.stages,
                exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
                policy=policy, bounds=physical.bounds, output_rows=4)
        limits = query()
        assert set(limits) == {node.occurrence_id for node in graph.nodes}
        assert limits == query(policy=replace(physical.policy, checkpoint_rows=99999, checkpoint_interval_ms=1))
        terminal = next(node for node in graph.nodes if node.kind == 'terminal')
        source = next(node for node in graph.nodes if node.kind == 'source')
        kernel = next(node for node in graph.nodes if node.kind == 'transform')
        assert limits[terminal.occurrence_id]['image_bytes'] == 0
        assert limits[terminal.occurrence_id]['capture_bytes'] > physical.bounds.max_state_bytes
        assert limits[terminal.occurrence_id]['output_bytes'] == 4096
        assert limits[source.occurrence_id]['handoff_bytes'] > 4 * physical.bounds.max_row_bytes
        assert limits[source.occurrence_id]['source_window_bytes'] > 0
        assert 0 < limits[kernel.occurrence_id]['image_bytes'] < 8192
        stage = operator_checkpoint_stage_memory(list(limits.values()))
        driver = operator_checkpoint_verification_memory(limits, bounds=physical.bounds)
        assert sum(stage.values()) + driver < physical.bounds.max_resident_bytes
        # This is a passive declaration, not a newly granted SDK plan.
        assert physical.operator_checkpoint is None
        opaque = replace(kernel, kernel=replace(kernel.kernel,
            configuration={**thaw_json(kernel.kernel.configuration), 'callable_scope': 'worker'}))
        assert query(graph=replace(graph, nodes=tuple(opaque if node == kernel else node for node in graph.nodes))) is None
