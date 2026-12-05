"""Original logical partitions survive smaller, fully proved instance targets."""
from collections import Counter
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.residency import partition_phases
from demiflow.planning import dataflow_place as place
from demiflow.planning.dataflow_budget import minimum_workspace_graph
from demiflow.resources.contracts import ResourceProfile
from test_source_domain_candidates import _host
from test_whole_replica_targets import original_source


def candidate(*, two_wide=False, mode='durable', minimum=1):
    graph, snapshots, splits, policy, bounds = original_source(4)
    policy = replace(policy, durability=mode, default_partitions=4 if two_wide else 1)
    graph = minimum_workspace_graph(graph, bounds, allow_measured_terminal=True)
    stages = place.partition_stages(graph, policy=policy, bounds=bounds)
    stages = place._refine_source_partitions(graph, stages, splits, snapshots, policy, bounds)
    stages = tuple(replace(stage, replica_min=minimum, resident_bytes=300000,
        profile=ResourceProfile({'cpu_millis': 1000, 'memory_bytes': 300000}))
        if len(stage.partitions) == 4 else stage for stage in stages)
    stages, exchanges = place.plan_exchanges(graph, stages, policy=policy, bounds=bounds)
    return graph, snapshots, stages, exchanges, policy, bounds


def select(values, **kwargs):
    graph, snapshots, stages, exchanges, policy, bounds = values
    return place._select_budgeted_residency(graph, snapshots, stages, exchanges,
        policy=policy, bounds=bounds, hosts=kwargs.pop('hosts', (_host(),)), **kwargs)


def test_smaller_original_target_preserves_partitions_routes_and_waves():
    values = candidate()
    graph, _, original, edges, _, _ = values
    stages, selected, residency = select(values)
    assert selected == edges
    source = next(stage for stage in stages if graph.sources[0] in stage.occurrences)
    assert len(source.partitions) == source.replica_max == 4 and source.replica_target == 2
    assert all(replace(after, replica_target=before.replica_target) == before
               for before, after in zip(original, stages))
    assert residency.simultaneous_groups == tuple((stage.stage_id,) for stage in stages)
    phases = partition_phases(SimpleNamespace(stages=stages, exchanges=selected, jobs=(), value_edges=()))
    assert Counter(partition for _, members in phases for partition in members) == Counter(
        partition for stage in original for partition in stage.partitions)
    assert [len(members) for group, members in phases if group == (source.stage_id,)] == [2, 2]


def test_stable_candidate_order_reuses_every_original_solver_constraint(monkeypatch):
    values = candidate(two_wide=True)
    graph, _, stages, edges, policy, bounds = values
    domains = {graph.sources[0]: 'range'}
    hosts = (replace(_host(), source_domains=('range',)),)
    calls = []
    solve = place.solve_residency
    def checked(candidate_stages, candidate_edges, **kwargs):
        calls.append(tuple(stage.replica_target for stage in candidate_stages))
        assert candidate_edges == edges and kwargs['hosts'] is hosts
        assert kwargs['bounds'] is bounds and kwargs['source_domains'] is domains
        assert kwargs['max_active_workers'] == policy.max_active_workers
        assert 'max_cpu_millis' in kwargs and 'publication_workspace_bytes' in kwargs
        assert kwargs['publication_reservation'].maximum > 0
        assert [stage.partitions for stage in candidate_stages] == [stage.partitions for stage in stages]
        return solve(candidate_stages, candidate_edges, **kwargs)
    monkeypatch.setattr(place, 'solve_residency', checked)
    selected, _, _ = select(values, hosts=hosts, source_domains=domains)
    assert calls == [(4, 4, 1), (2, 4, 1), (2, 2, 1)]
    assert [stage.replica_target for stage in selected] == [2, 2, 1]


@pytest.mark.parametrize('boundary', ['minimum', 'whole', 'host_cpu', 'source_access'])
def test_target_reduction_cannot_fabricate_capacity_or_permission(boundary):
    values = candidate(mode='ephemeral' if boundary == 'whole' else 'durable',
                       minimum=4 if boundary == 'minimum' else 1)
    graph, snapshots, stages, edges, policy, bounds = values
    kwargs = {}
    if boundary == 'whole':
        # All logical peer partitions really coexist. Lowering target changes
        # neither that fact nor its memory charge. The original source has no
        # independent-completion or restoration proof to authorize parking.
        snapshots = tuple(replace(source, replay='attempt_only', immutable_identity={})
                          for source in snapshots)
        values = graph, snapshots, stages, edges, policy, bounds
    elif boundary == 'host_cpu':
        kwargs['hosts'] = (replace(_host(), logical_resources={'cpu_millis': 500, 'memory_bytes': 2**30}),)
    elif boundary == 'source_access':
        kwargs['source_domains'] = {graph.sources[0]: 'unavailable'}
    with pytest.raises(DataflowError) as failure:
        select(values, **kwargs)
    assert failure.value.code == 'RESOURCE_INFEASIBLE'
    assert [stage.replica_target for stage in stages] == [4, 1, 1]


def test_full_physical_sealing_keeps_selected_target_and_every_source_split(monkeypatch):
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from test_module_04_contract_fixtures import constants
    graph, snapshots, splits, policy, bounds = original_source(4, complete_control=True)
    policy = replace(policy, durability='durable')
    refine = place._refine_source_partitions
    def original_profile(*args, **kwargs):
        return tuple(replace(stage, resident_bytes=300 * 1024**2,
            profile=ResourceProfile({'cpu_millis': 1000, 'memory_bytes': 300 * 1024**2}))
            if graph.sources[0] in stage.occurrences else stage
            for stage in refine(*args, **kwargs))
    monkeypatch.setattr(place, '_refine_source_partitions', original_profile)
    selected = place.compile_physical_dataflow(graph, snapshots, splits, policy=policy, bounds=bounds,
        hosts=(replace(_host(), source_domains=('range',)),), constants_ref=constants(graph),
        source_domains={graph.sources[0]: 'range'}, execution=ExecutionConfig(worker_mode='thread'))
    source = next(stage for stage in selected.stages if graph.sources[0] in stage.occurrences)
    assert source.replica_target == 2 and len(source.partitions) == source.replica_max == 4
    assert selected.splits == splits and selected.bounds == bounds
    assert selected.plan_id == compute_physical_digest(selected)
    place.validate_physical_dataflow(graph, selected)


def test_real_source_partitions_execute_once_in_smaller_original_waves(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.pipeline.run_context import RunContext
    from test_checkpoint_window_sdk import separated
    separated(monkeypatch, 'durable')
    paths = []
    for index in range(8):
        path = tmp_path / f'input-{index}.txt'
        path.write_text(f'original-{index}\n')
        paths.append(str(path))
    plans, starts, source_reads = [], [], []
    from demiflow.execution.sources.source_readers import FileReader
    read = FileReader.next_record
    def read_original(reader):
        value = read(reader)
        if value.record is not None:
            source_reads.append((reader._split.split_id, value.record.sequence))
        return value
    monkeypatch.setattr(FileReader, 'next_record', read_original)
    launch = DataflowExecution._prepare_launch
    def launched(execution, *args, **kwargs):
        plans.append(execution._physical)
        return launch(execution, *args, **kwargs)
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', launched)
    dispatch = DataflowExecution._dispatch_work
    def dispatched(execution, lease, stage, work, **kwargs):
        value = dispatch(execution, lease, stage, work, **kwargs)
        if value is not False:
            restored = (execution._restore_image is not None and
                any(item.work_id == work.work_id for item in execution._restore_image.contributions))
            starts.append((stage.stage_id, work.partition_id, restored))
        return value
    monkeypatch.setattr(DataflowExecution, '_dispatch_work', dispatched)
    with RunContext.start(tmp_path / 'run', limits={'checkpoint_interval_ms': 60000}, execution=ExecutionConfig(workers=8, partitions=8, worker_mode='thread')):
        rows = data.read_text(paths).take_all(max_rows=100, max_bytes=65536)
    assert Counter(row['text'] for row in rows) == Counter(f'original-{index}' for index in range(8))
    physical, = {plan.plan_id: plan for plan in plans}.values()
    sources = {source.source_id for source in physical.sources}
    source, = [stage for stage in physical.stages if sources.intersection(stage.occurrences)]
    assert len(source.partitions) == len(physical.splits) == 8
    assert source.replica_min <= source.replica_target < 8
    assert all(edge.mode == 'durable_incremental' for edge in physical.exchanges)
    # Each logical partition starts fresh once. A parked producer may resume
    # its ACKed boundary to finish original downstream release; it must never
    # read an already processed source row again.
    assert Counter(partition for stage_id, partition, restored in starts
                   if stage_id == source.stage_id and not restored) == Counter(source.partitions)
    assert Counter(source_reads) == Counter((split.split_id, 0) for split in physical.splits)
    assert physical.bounds.max_resident_bytes == 256 * 2**20
