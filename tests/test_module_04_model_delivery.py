"""Model readiness and row delivery have separate static progress proofs."""
from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource
from demiflow.execution.scheduler.residency import finite_phases, value_predecessors
from test_training_dataflow_plan import capture, place, recipe


def test_independent_prediction_rows_can_stream_after_exact_model_dependency():
    owner = object()
    train = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({'x': 'holdout'},)), LogicalPlan(), owner)
    graph = capture(holdout.map_batches(train.fit(recipe=recipe()).select(steps=[2]))).graph
    physical = place(graph)
    prediction = next(n.occurrence_id for n in graph.nodes if 'predict_step' in n.kernel.configuration)
    incident = {e.edge_id for e in graph.edges if prediction in (e.producer, e.consumer)}
    assert all(e.mode == 'memory_incremental' for e in physical.exchanges if e.edge_id in incident)
    phases = finite_phases(physical)
    phase_of = {stage: index for index, phase in enumerate(phases) for stage in phase}
    for consumer, producers in value_predecessors(physical).items():
        assert all(phase_of[producer] < phase_of[consumer] for producer in producers)


def test_shared_training_source_cannot_wait_for_its_own_model_in_memory_cohort():
    owner = object()
    train = Dataset(ItemsSource(({'x': 'train'},)), LogicalPlan(), owner)
    graph = capture(train.map_batches(train.fit(recipe=recipe()).select(steps=[2]))).graph
    physical = place(graph)
    prediction = next(n.occurrence_id for n in graph.nodes if 'predict_step' in n.kernel.configuration)
    incoming = {e.edge_id for e in graph.edges if e.consumer == prediction}
    outgoing = {e.edge_id for e in graph.edges if e.producer == prediction}
    assert all(e.mode == 'finite_sealed' for e in physical.exchanges if e.edge_id in incoming)
    assert all(e.mode == 'memory_incremental' for e in physical.exchanges if e.edge_id in outgoing)
    assert finite_phases(physical)
