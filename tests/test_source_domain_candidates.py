"""Source access constrains every fresh candidate before final placement."""
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import SourceSnapshot
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_place import compile_physical_dataflow
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_codec_profile_groups import request
from test_runtime_v3_p import _constants, _host as original_host
from test_runtime_v3_e import ResourceObservations


def _driver_splits(snapshots):
    """One split per source, as the driver always plans (empty sources included)."""
    from demiflow.execution.sources.snapshots import _split
    return tuple(_split(snapshot.source_id, {'partition': 0, 'start': 0, 'end': 0}, {'index': 0},
                        estimated_bytes=None, required_domain='local') for snapshot in snapshots)


def _host(name='host', *, memory=4096 * 2**20):
    return replace(original_host(name, memory=memory),
                   logical_resources={'cpu_millis': 64000, 'memory_bytes': memory, 'gpu': 0})


def capture(dataset, *, fusion=True):
    policy, bounds = resolve_runtime_policy({'max_active_workers': 1, 'fusion': fusion},
        {'memory_bytes': 2**20, 'max_row_bytes': 8192, 'max_batch_bytes': 24576}, provider='local')
    graph = lower_action(request(dataset), bounds=bounds, inputs=CompileInputs()).graph
    snapshots = tuple(SourceSnapshot(occ, 'range', {'independent_completion': True}, True, 'seek', None)
                      for occ in graph.sources)
    return graph, snapshots, policy, bounds


def compile_and_place(graph, snapshots, policy, bounds, hosts, domains):
    splits = tuple(replace(split, required_domain=domains.get(split.source_id, split.required_domain))
                   for split in _driver_splits(snapshots))
    selected = compile_physical_dataflow(graph, snapshots, splits, policy=policy, bounds=bounds,
        hosts=hosts, constants_ref=_constants(), source_domains=domains)
    resources = ResourceObservations()
    resources.state.runtime_revision = lambda: 'rev-1'  # Same explicit original runtime as _host's fixture.
    scheduler = DataflowScheduler(selected, action_id=graph.action_id, resources=resources, hosts=hosts,
                                  source_domains=domains)
    stages = {stage.stage_id: stage for stage in selected.stages}
    placements = {}
    for group in selected.residency.simultaneous_groups:
        demands = [(key, stages[key].profile, key, stages[key].resident_bytes) for key in group]
        placements.update(scheduler._place_demands(demands))
    return selected, placements


def test_optional_whole_dag_fusion_does_not_require_disjoint_sources_on_one_host():
    graph, snapshots, policy, bounds = capture(data.range(2).union(data.range(3)))
    domains = {occ: 'domain-' + str(index) for index, occ in enumerate(graph.sources)}
    hosts = tuple(replace(_host('host-' + str(index)), source_domains=(domain,))
                  for index, domain in enumerate(domains.values()))
    selected, placements = compile_and_place(graph, snapshots, policy, bounds, hosts, domains)
    assert selected.bounds == bounds and selected.policy.max_active_workers == 1
    assert len(selected.stages) > 1 and all(len(group) == 1 for group in selected.residency.simultaneous_groups)
    for index, occurrence in enumerate(graph.sources):
        stage = next(stage for stage in selected.stages if occurrence in stage.occurrences)
        assert placements[stage.stage_id] == 'host-' + str(index)


def test_optional_source_fusion_declines_large_host_without_original_source_access():
    graph, snapshots, policy, bounds = capture(data.range(8).select_columns(['id']))
    domains = {graph.sources[0]: 'only-source'}
    hosts = (replace(_host('source', memory=65536), source_domains=('only-source',)),
             _host('compute', memory=2**20))
    selected, placements = compile_and_place(graph, snapshots, policy, bounds, hosts, domains)
    source = next(stage for stage in selected.stages if graph.sources[0] in stage.occurrences)
    terminal = next(stage for stage in selected.stages if graph.terminals[0] in stage.occurrences)
    assert source.occurrences == graph.sources
    assert source.resident_bytes <= 65536 and placements[source.stage_id] == 'source'
    assert placements[terminal.stage_id] == 'compute'
    assert selected.bounds == bounds and selected.policy.max_active_workers == 1


def test_unreachable_tiny_host_does_not_reduce_isolated_source_codec_window():
    graph, snapshots, policy, bounds = capture(data.range(8).select_columns(['id']), fusion=False)
    domains = {graph.sources[0]: 'only-source'}
    hosts = (replace(_host('source', memory=2**20), source_domains=('only-source',)),
             _host('tiny', memory=65536))
    selected, placements = compile_and_place(graph, snapshots, policy, bounds, hosts, domains)
    source = next(stage for stage in selected.stages if graph.sources[0] in stage.occurrences)
    declaration = next(node.kernel for node in graph.nodes if node.occurrence_id == graph.sources[0])
    assert source.profile.requests['memory_bytes'] == declaration.profile.requests['memory_bytes']
    assert source.resident_bytes > 65536 and placements[source.stage_id] == 'source'


@pytest.mark.parametrize('bad', ['missing-host', 'invalid-fact'])
def test_fallback_never_discards_missing_or_malformed_source_access(bad):
    graph, snapshots, policy, bounds = capture(data.range(8).select_columns(['id']))
    domains = {graph.sources[0]: 'missing' if bad == 'missing-host' else True}
    with pytest.raises(DataflowError) as failure:
        compile_physical_dataflow(graph, snapshots, _driver_splits(snapshots), policy=policy, bounds=bounds,
            hosts=(_host(),), constants_ref=_constants(), source_domains=domains)
    assert failure.value.code == ('RESOURCE_INFEASIBLE' if bad == 'missing-host' else 'INVALID_CONTRACT')
