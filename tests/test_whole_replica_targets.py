"""Sealed whole targets match real simultaneous instances and original ceilings."""
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.scheduler.residency import partition_phases
from demiflow.planning import dataflow_place as place
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_chunk_physical_candidate import stage, edge
from test_runtime_v3_codec_profile_groups import request
from test_runtime_v3_p import _constants
from test_runtime_v3_x import make_bounds
from test_source_domain_candidates import _host


def original_source(max_replicas, *, complete_control=False):
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': max_replicas,
        'fusion': False}, {'memory_bytes': 1024**3 if complete_control else 2**20, 'max_row_bytes': 128, 'max_batch_bytes': 512}, provider='local')
    compiled = lower_action(request(data.range(8).select_columns(['id'])), bounds=bounds, inputs=CompileInputs())
    if complete_control:
        from test_module_04_contract_fixtures import staged_compilation
        compiled = staged_compilation(compiled, bounds=bounds)
    graph = compiled.graph
    snapshot = SourceSnapshot(graph.sources[0], 'range', {'count': 8, 'independent_completion': True},
                              True, 'seek', None)
    locators = tuple({'start': 2*index, 'end': 2*(index+1)} for index in range(4))
    splits = tuple(SourceSplit(identity([graph.sources[0], locator]), graph.sources[0],
        locator, {'next': locator['start']}, None, 'range') for locator in locators)
    return graph, (snapshot,), splits, policy, bounds


def compiled(values):
    from test_module_04_contract_fixtures import constants
    graph, snapshots, splits, policy, bounds = values
    return place.compile_physical_dataflow(graph, snapshots, splits, policy=policy, bounds=bounds,
        hosts=(replace(_host(), source_domains=('range',)),), constants_ref=constants(graph),
        source_domains={graph.sources[0]: 'range'}, execution=ExecutionConfig(worker_mode='thread'))


def test_final_target_counts_original_source_wave_before_codec_growth(monkeypatch):
    values = original_source(4, complete_control=True)
    refine = place._refine_source_partitions
    def prefer_one(*args, **kwargs):
        stages = refine(*args, **kwargs)
        # The sealed finite/seek source permits one original instance to serve
        # four logical splits. Downstream residency still coexists with it.
        return tuple(replace(stage, replica_target=1) if len(stage.partitions) == 4 else stage
                     for stage in stages)
    monkeypatch.setattr(place, '_refine_source_partitions', prefer_one)
    selected = compiled(values)
    assert all(exchange.mode == 'memory_incremental' for exchange in selected.exchanges)
    source = next(stage for stage in selected.stages if values[0].sources[0] in stage.occurrences)
    assert len(source.partitions) == source.replica_max == 4
    assert source.replica_target == 1
    phases = partition_phases(selected)
    assert len(phases) == 1
    assert len(phases[0][1]) == sum(len(stage.partitions) for stage in selected.stages)
    assert len(phases[0][1]) > sum(stage.replica_target for stage in selected.stages)
    assert sum(stage.resident_bytes * stage.replica_target for stage in selected.stages) + \
        selected.residency.control_reserved_bytes <= selected.bounds.max_resident_bytes
    assert all(stage.resident_bytes == stage.instance_resident_bytes + stage.work_buffer_bytes
               for stage in selected.stages)


def test_replica_ceiling_tries_widest_legal_source_without_losing_original_splits():
    values = original_source(2, complete_control=True)
    selected = compiled(values)
    source = next(stage for stage in selected.stages if values[0].sources[0] in stage.occurrences)
    # The physical ceiling is two instances. All four original logical
    # partitions survive and run in waves under the sealed source proof.
    assert len(source.partitions) == 4
    assert source.replica_target == source.replica_max == 2
    assert selected.splits == values[2] and selected.bounds == values[4]
    assert all(exchange.mode == 'memory_incremental' for exchange in selected.exchanges)
    assert len(partition_phases(selected)[0][1]) == 6
    assert sum(stage.replica_target for stage in selected.stages) == 4


def test_whole_cohort_cannot_use_partition_count_above_original_replica_max():
    first = replace(stage('source', 's'*64, replicas=3), replica_min=1, replica_target=1, replica_max=1)
    second = stage('consumer', 't'*64)
    with pytest.raises(DataflowError, match='replica ceiling') as failure:
        place.solve_residency((first, second), (edge(first, second),), hosts=(_host(),), bounds=make_bounds())
    assert failure.value.code == 'RESOURCE_INFEASIBLE'
    assert failure.value.context['required'] == 3 and failure.value.context['available'] == 1
    # Existing isolated work waves retain all original membership at one instance.
    handoff = replace(edge(first, second), mode='finite_sealed', scope_id='original', storage_bytes=1024)
    residency = place.solve_residency((first, second), (handoff,), hosts=(_host(),), bounds=make_bounds())
    physical = SimpleNamespace(stages=(first, second), exchanges=(handoff,), jobs=(), value_edges=())
    assert residency.simultaneous_groups == (('source',), ('consumer',))
    assert [members for _, members in partition_phases(physical)] == [
        ('source-0',), ('source-1',), ('source-2',), ('consumer-0',)]
    assert first.replica_target == first.replica_max == 1


def test_actual_whole_instances_cannot_hide_behind_a_lower_preference():
    first = replace(stage('source', 's'*64, memory=100000, replicas=3), replica_min=1, replica_target=1)
    second = stage('consumer', 't'*64, memory=100000)
    with pytest.raises(DataflowError) as failure:
        place.solve_residency((first, second), (edge(first, second),), hosts=(_host(),),
                             bounds=replace(make_bounds(), max_resident_bytes=350000))
    assert failure.value.code == 'RESOURCE_INFEASIBLE'
    assert failure.value.context['required'] == 400000


def test_original_one_mib_run_cannot_seal_mandatory_control_and_replicas():
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        compiled(original_source(4))
