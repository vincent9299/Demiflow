"""Logical buckets survive concurrency reductions; fusion consumes static facts."""
from dataclasses import replace
from types import SimpleNamespace
import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import SourceSnapshot, thaw_json
from demiflow.execution.sources.snapshots import _split
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_place import _fusible, _refine_source_partitions, _routing, partition_stages
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def compiled(dataset, **options):
    policy, bounds = resolve_runtime_policy(options, {}, provider='local')
    request = CompileAction(kind='run', source=dataset._source, plan=dataset._plan,
                            arguments={}, action_id='m04-layout')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    return graph, policy, bounds, partition_stages(graph, policy=policy, bounds=bounds)


def dataset():
    return Dataset(ItemsSource(({'k': 1, 'v': 2},)), LogicalPlan(), object())


def test_source_width_changes_only_live_readers():
    graph, policy, bounds, stages = compiled(dataset(), default_partitions=8, max_replicas=2)
    source = graph.sources[0]
    snapshots = (SourceSnapshot(source, 'items', {}, True, 'seek', None),)
    splits = tuple(_split(source, {'partition': n, 'start': n, 'end': n + 1}, {'index': 0},
                         estimated_bytes=None, required_domain='local') for n in range(8))
    full = _refine_source_partitions(graph, stages, splits, snapshots, policy, bounds)
    narrow = _refine_source_partitions(graph, stages, splits, snapshots, policy, bounds, width=1)
    assert full[0].partitions == narrow[0].partitions
    assert len(narrow[0].partitions) == 8
    assert full[0].replica_target == 2 and narrow[0].replica_target == 1


def test_key_owners_keep_buckets_above_active_replica_ceiling():
    ds = dataset()
    joined = ds.join(ds, on='k').reduce_by_key('k', lambda value, row: row)
    graph, _, _, stages = compiled(joined, default_partitions=8, max_replicas=2)
    owners = {o: s for s in stages for o in s.occurrences}
    keyed = [n for n in graph.nodes if n.kernel.kind in ('join', 'reduce')]
    assert len(keyed) == 2
    for node in keyed:
        stage = owners[node.occurrence_id]
        assert len(stage.partitions) == 8 and stage.replica_max == 2
        for port in node.kernel.inputs:
            assert _routing(node, port.name) == ('hash', ('k',))
    assert len(owners[graph.terminals[0]].partitions) == 1


def test_independent_row_instance_ceiling_does_not_create_extra_whole_partitions():
    from demiflow.planning.dataflow_place import _seal_whole_replica_targets

    graph, _, _, stages = compiled(dataset().select_columns(['k']), default_partitions=1,
                                   max_replicas=4, max_active_workers=4)
    transform = next(node for node in graph.nodes if node.kind == 'transform')
    candidate = next(stage for stage in stages if transform.occurrence_id in stage.occurrences)
    assert len(candidate.partitions) == candidate.replica_target == 1
    assert candidate.replica_max == 4
    whole = _seal_whole_replica_targets(stages, SimpleNamespace(
        simultaneous_groups=tuple((stage.stage_id,) for stage in stages)))
    frozen = next(stage for stage in whole if stage.stage_id == candidate.stage_id)
    assert frozen.partitions == candidate.partitions
    assert frozen.replica_target == frozen.replica_max == 1
    graph, _, _, stages = compiled(dataset().map(lambda row: row), default_partitions=1,
                                   max_replicas=4, max_active_workers=4)
    opaque = next(node for node in graph.nodes if node.kind == 'transform')
    assert next(stage for stage in stages if opaque.occurrence_id in stage.occurrences).replica_max == 1


def test_fusion_requires_row_local_work_lifetime_and_order_proof():
    graph, _, _, stages = compiled(dataset().select_columns(['k', 'v']).drop_columns(['v']))
    nodes = [n for n in graph.nodes if n.kind == 'transform']
    owner = {o: s for s in stages for o in s.occurrences}
    first, second = nodes
    a, b = owner[first.occurrence_id], owner[second.occurrence_id]
    b = replace(b, profile=a.profile)
    assert _fusible(a, b, first, second)
    config = thaw_json(second.kernel.configuration)
    config['execution_contract']['row_local'] = False
    opaque = replace(second, kernel=replace(second.kernel, configuration=config))
    assert not _fusible(a, b, first, opaque)
    config = thaw_json(second.kernel.configuration)
    config['ordered_output'] = True
    ordered = replace(second, kernel=replace(second.kernel, configuration=config))
    assert not _fusible(a, b, first, ordered)


def test_aggregate_accepts_original_batches_but_not_opaque_transforms():
    from demiflow.data.aggregate import Sum
    from demiflow.planning.dataflow_place import batch_carrier
    graph, _, _, _ = compiled(dataset().aggregate(Sum('v')))
    physical = SimpleNamespace(splits=(object(),), exchanges=())
    assert batch_carrier(graph, physical) == 'original_scan_batches'
    graph, _, _, _ = compiled(dataset().map(lambda row: row).aggregate(Sum('v')))
    assert batch_carrier(graph, physical) is None


def test_real_native_aggregate_preserves_result_and_original_source_carrier(tmp_path, monkeypatch):
    import pyarrow as pa
    from demiflow import data
    from demiflow.data.aggregate import Count, Sum
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    import demiflow.planning.dataflow_place as place
    observed = []
    original = place.batch_carrier
    def record(graph, physical):
        result = original(graph, physical)
        observed.append(result)
        return result
    monkeypatch.setattr(place, 'batch_carrier', record)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(
            workers=2, worker_mode='thread')):
        result = data.from_arrow(pa.table({'v': range(19)})).aggregate(Count(), Sum('v')).take_all(
            max_rows=1, max_bytes=65536)
    assert result == [{'count()': 19, 'sum(v)': 171}]
    assert 'original_scan_batches' in observed


@pytest.mark.parametrize('roomy', [False, True])
def test_real_keyed_join_and_reduce_cover_all_buckets_with_two_workers(tmp_path, roomy):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from contextlib import nullcontext
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    expected = nullcontext() if roomy else pytest.raises(DataflowError, match='control reservation')
    with expected:
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(
                workers=2, partitions=8, worker_mode='thread'),
            limits=({'memory_bytes': 2 << 30, 'max_control_bytes': 256 << 20} if roomy else None)) as run:
            left = data.from_items([{'k': i % 5, 'v': i} for i in range(23)])
            right = data.from_items([{'k': k, 'w': 2} for k in range(5)])
            result = left.join(right, on='k').reduce_by_key(
                'k', lambda state, row: {'k': row['k'], 'total': (state or {}).get('total', 0) + row['v'] * row['w']}
            ).take_all(max_rows=5, max_bytes=1 << 20)
            physical = load_execution_plan(run.directory, 'action-1')['physical']
            graph = load_execution_plan(run.directory, 'action-1')['graph']
    if not roomy:
        return
    assert sorted(result, key=lambda row: row['k']) == [
        {'k': k, 'total': sum(i * 2 for i in range(23) if i % 5 == k)} for k in range(5)]
    owners = {occ: stage for stage in physical.stages for occ in stage.occurrences}
    for node in graph.nodes:
        if node.kernel.kind in ('join', 'reduce'):
            assert len(owners[node.occurrence_id].partitions) == 8
            assert owners[node.occurrence_id].replica_target <= 2
