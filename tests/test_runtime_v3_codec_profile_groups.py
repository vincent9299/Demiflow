"""Default codec slack must coexist without changing fixed payload contracts."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.data.native_options import NativeOptions
from demiflow.data.plan import CallableSpec, LogicalPlan, MapOp
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.execution.pipeline.execution_config import ExecutionConfig


EXECUTION = ExecutionConfig()


def _driver_splits(snapshots, bounds):
    """Use each actual source's public finite split grammar without opening it."""
    from demiflow.execution.sources.snapshots import plan_source_splits
    return tuple(split for snapshot in snapshots for split in plan_source_splits(
        snapshot, None, target_partitions=1, bounds=bounds, required_domain='local'))


def source_facts(compiled, declaration, policy, bounds):
    from demiflow.execution.sources.snapshots import snapshot_source
    return tuple(snapshot_source(member.source_spec, action=declaration, store=None,
        bounds=bounds, source_id=member.occurrence_id, policy=policy)
        for member in compiled.declarations if member.source_spec is not None)


def request(dataset):
    return CompileAction(kind='take_all', source=dataset._source, plan=dataset._plan,
        arguments={'max_rows': 128, 'max_bytes': 1 << 20}, action_id='codec-components')


def physical(compiled, declaration, policy, bounds):
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from test_runtime_v3_p import _constants, _host
    snapshots = source_facts(compiled, declaration, policy, bounds)
    return compile_physical_dataflow(compiled.graph, snapshots, _driver_splits(snapshots, bounds), policy=policy, bounds=bounds,
                                     hosts=(_host(),), constants_ref=_constants(), execution=EXECUTION)


@pytest.mark.parametrize('memory,row,batch,groups', [(192,8,32,1),(256,16,32,1),(80,8,20,1)])
def test_original_payload_bounds_and_measured_terminal_stay_within_each_admitted_phase(memory,row,batch,groups):
    policy,bounds=resolve_runtime_policy({}, {'memory_bytes':memory*1024,
        'max_row_bytes':row*1024,'max_batch_bytes':batch*1024}, provider='local')
    action=request(data.from_items([{'value':1}]))
    compiled = lower_action(action, bounds=bounds, inputs=CompileInputs())
    graph = compiled.graph
    selected = physical(compiled, action, policy, bounds)
    assert selected.bounds == bounds
    control=min(bounds.max_control_bytes,bounds.max_resident_bytes//8)
    assert len(selected.residency.simultaneous_groups) == groups
    assert all(edge.mode == 'memory_incremental' for edge in selected.exchanges)
    by_id = {stage.stage_id: stage for stage in selected.stages}
    for group in selected.residency.simultaneous_groups:
        assert sum(by_id[key].profile.requests['memory_bytes'] for key in group) <= memory*1024-control
    assert selected.bounds.max_row_bytes == row*1024
    assert selected.bounds.max_batch_bytes == batch*1024
    terminal=next(n.kernel for n in graph.nodes if n.kind=='terminal')
    contract=terminal.configuration['terminal_memory']
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE, MIN_TERMINAL_WORKSPACE
    # Current 12 owns one measured window for input, codec and forest metadata.
    # Smaller original run ceilings may require phases; no window is inflated.
    assert set(contract) == {'schema', 'resident_bytes'}
    assert contract['schema'] == TERMINAL_WORKSPACE
    assert MIN_TERMINAL_WORKSPACE <= contract['resident_bytes'] <= memory*1024-control
    assert contract['resident_bytes'] == terminal.profile.requests['memory_bytes']


def test_finite_boundary_does_not_charge_all_phases_or_activate_generator():
    def forbidden_source():
        raise AssertionError('compile activated iterable')
        yield {}
    dataset=data.from_iter(forbidden_source).limit(2).sort('n').sort('n')
    policy,bounds=resolve_runtime_policy({}, {'memory_bytes':80*1024,'max_row_bytes':8*1024,
        'max_batch_bytes':16*1024,'max_state_bytes':128*1024}, provider='local')
    declaration = request(dataset)
    compiled = lower_action(declaration, bounds=bounds, inputs=CompileInputs())
    graph = compiled.graph
    selected = physical(compiled, declaration, policy, bounds)
    stages = {s.stage_id: s for s in selected.stages}
    assert len(selected.residency.simultaneous_groups) >= 2
    for group in selected.residency.simultaneous_groups:
        assert sum(stages[name].profile.requests['memory_bytes'] for name in group) <= 70*1024
    assert sum(s.profile.requests['memory_bytes'] for s in stages.values()) > bounds.max_resident_bytes
    assert sum(p.requirement=='finite_complete' for n in graph.nodes for p in n.kernel.inputs)==2


def test_explicit_worker_memory_and_too_small_state_are_never_increased_or_redistributed():
    dataset=data.from_items([{'n':1}])
    operation=MapOp(CallableSpec.create(lambda row:row),
        native_options=NativeOptions('ray',worker_resources={'memory_bytes':128*1024}))
    action=replace(request(dataset),plan=LogicalPlan((operation,)))
    _,bounds=resolve_runtime_policy({}, {'memory_bytes':192*1024,'max_row_bytes':8*1024,
        'max_batch_bytes':32*1024}, provider='local')
    graph=lower_action(action,bounds=bounds, inputs=CompileInputs()).graph
    kernel=next(n.kernel for n in graph.nodes if n.kind=='transform')
    assert kernel.profile.requests['memory_bytes']==128*1024
    with pytest.raises(DataflowError,match='terminal state budget'):
        lower_action(action,bounds=replace(bounds,max_state_bytes=3071), inputs=CompileInputs())


def test_optional_codec_slack_preserves_placeable_multi_host_group():
    from demiflow.execution.scheduler.placement import DataflowScheduler
    from demiflow.planning.dataflow_place import compile_physical_dataflow
    from test_runtime_v3_p import _host, _constants
    from test_runtime_v3_e import ResourceObservations

    policy, bounds = resolve_runtime_policy({'fusion': False}, {'memory_bytes': 2**20,
        'max_row_bytes': 8192, 'max_batch_bytes': 24576}, provider='local')
    declaration = request(data.from_items([{'n': 1}]).map(lambda row: row))
    compiled = lower_action(declaration, bounds=bounds, inputs=CompileInputs())
    graph = compiled.graph
    snapshots = source_facts(compiled, declaration, policy, bounds)
    # Codec targets are elastic. Give a host room for two ordinary working
    # windows, not the terminal's preferred target, so this still requires
    # placement across both real hosts after terminal slack is shared.
    from demiflow.execution.contracts.dataflow import MIN_TERMINAL_WORKSPACE
    per_host = 2 * (bounds.max_row_bytes + bounds.max_batch_bytes) + MIN_TERMINAL_WORKSPACE
    hosts = tuple(replace(_host(name), source_domains=('local',), logical_resources={'cpu_millis': 16000,
        'memory_bytes': per_host, 'gpu': 0}) for name in ('first', 'second'))
    selected = compile_physical_dataflow(graph, snapshots, _driver_splits(snapshots, bounds), policy=policy, bounds=bounds,
                                         hosts=hosts, constants_ref=_constants(), execution=EXECUTION)
    resources = ResourceObservations()
    resources.state.runtime_revision = lambda: 'rev-1'  # Original host fixture's verified runtime.
    scheduler = DataflowScheduler(selected, action_id=graph.action_id, resources=resources, hosts=hosts)
    assert len(selected.residency.simultaneous_groups) == 1
    placed = scheduler._place_demands([(stage.stage_id, stage.profile, stage.stage_id, stage.resident_bytes)
                                      for stage in selected.stages])
    assert set(placed.values()) == {'first', 'second'}
    assert max(stage.profile.requests['memory_bytes'] for stage in selected.stages) <= per_host
    assert sum(stage.profile.requests['memory_bytes'] for stage in selected.stages) > per_host
