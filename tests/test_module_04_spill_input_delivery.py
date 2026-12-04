"""The full original finite input can exceed RAM while fitting original disk.

This is the required cross-owner positive case. Until 09's segmented-spool
proof and 10's algorithm composition arrive, it remains a visible failure.
"""
from dataclasses import replace
from types import SimpleNamespace

from demiflow.data.plan import LogicalPlan, SortOp
from demiflow.data.sources import RangeSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
from demiflow.planning.dataflow_budget import complete_input_bounds, complete_input_residency
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_place import partition_stages
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_original_sort_input_over_ram_has_complete_spool_and_algorithm_proof():
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    # Same declared byte limits as the existing three-row positive Sort case.
    # Only the original source membership changes; no filtering or window growth.
    bounds = replace(bounds, max_batch_bytes=256 << 20, max_resident_bytes=2 << 30)
    source = RangeSource(16384)
    action = CompileAction(kind='run', source=source, plan=LogicalPlan((SortOp(('id',)),)),
                           arguments={}, action_id='sort-input-over-ram')
    graph = lower_action(action, bounds=bounds, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=SimpleNamespace(action_id=action.action_id),
        store=None, bounds=bounds, source_id=graph.sources[0], policy=policy)
    splits = plan_source_splits(snapshot, source, target_partitions=1,
                               bounds=bounds, required_domain='local')
    occurrence, = (node.occurrence_id for node in graph.nodes if node.kernel.kind == 'SortOp')
    stage, = (stage for stage in partition_stages(graph, policy=policy, bounds=bounds)
              if occurrence in stage.occurrences)
    inputs = complete_input_bounds(graph, occurrence, (snapshot,), splits, bounds=bounds, policy=policy)
    fact = inputs['main']
    assert fact['rows'] == 16384
    assert fact['rows'] * fact['material_bytes'] > stage.profile.requests['memory_bytes']
    assert fact['rows'] * fact['record_bytes'] < bounds.max_spill_bytes
    proof = complete_input_residency(graph, occurrence, stage, (snapshot,), splits,
                                    bounds=bounds, policy=policy)
    assert proof is not None, 'Original over-RAM Sort input lacks the 09/10 complete spill proof'
    assert proof['resident_bytes'] <= stage.profile.requests['memory_bytes']
    assert 0 < proof['storage_bytes'] <= bounds.max_spill_bytes
