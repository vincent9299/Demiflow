"""Shared declarations preserve each distinct upstream occurrence."""
from demiflow.data.plan import CallableSpec, LogicalPlan, MapOp
from demiflow.data.sources import ItemsSource, PlanInput, UnionSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def increment(row):
    return {'x': row['x'] + 1}


def double(row):
    return {'x': row['x'] * 2}


def capture(source, operations=()):
    request = CompileAction(kind='run', source=source, plan=LogicalPlan(operations),
                            arguments={}, action_id='declaration-occurrences')
    return lower_action(request, bounds=resolve_runtime_policy({}, {}, provider='local')[1],
                        inputs=CompileInputs()).graph


def test_repeated_operation_keeps_both_sequential_applications():
    operation = MapOp(CallableSpec(increment))
    graph = capture(ItemsSource(({'x': 1},)), (operation, operation))
    maps = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'MapOp']
    assert len(maps) == 2
    assert any(edge.producer == maps[0] and edge.consumer == maps[1] for edge in graph.edges)


def test_shared_prefix_is_reused_but_different_predecessor_is_not():
    source = ItemsSource(({'x': 1},))
    shared = MapOp(CallableSpec(increment))
    middle = MapOp(CallableSpec(double))
    graph = capture(UnionSource((
        PlanInput(source, LogicalPlan((shared,))),
        PlanInput(source, LogicalPlan((shared, middle, shared))),
    )))
    maps = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'MapOp']
    assert len(maps) == 3
    union = next(node.occurrence_id for node in graph.nodes if node.kernel.kind == 'union')
    assert {edge.producer for edge in graph.edges if edge.consumer == union} == {maps[0], maps[2]}
    assert {(maps[0], maps[1]), (maps[1], maps[2])} <= {
        (edge.producer, edge.consumer) for edge in graph.edges}


def test_identical_complete_prefix_has_one_original_owner():
    source = ItemsSource(({'x': 1},))
    shared = MapOp(CallableSpec(increment))
    graph = capture(UnionSource(tuple(PlanInput(source, LogicalPlan((shared,))) for _ in range(2))))
    maps = [node.occurrence_id for node in graph.nodes if node.kernel.kind == 'MapOp']
    assert len(maps) == 1
    union = next(node.occurrence_id for node in graph.nodes if node.kernel.kind == 'union')
    inputs = [edge for edge in graph.edges if edge.consumer == union]
    assert len(inputs) == 2 and {edge.producer for edge in inputs} == set(maps)
