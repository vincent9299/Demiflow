"""Original checkpoint custody can use a proved work window without P."""
from dataclasses import replace
from types import SimpleNamespace
import pytest
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.deliveries import DeliveryExchange
from test_runtime_v3_c import make, sha
from test_runtime_v3_x import make_bounds

@pytest.mark.parametrize('p', [None, 1024])
def test_original_work_declaration_is_independent_of_optional_storage(p):
    nodes = tuple(make('GraphNode', occurrence_id=sha(n), kind='transform') for n in ('p', 'c'))
    graph = make('DataflowGraph', action_id='action', nodes=nodes,
        edges=(make('GraphEdge', edge_id=sha('edge'), producer=sha('p'), consumer=sha('c')),),
        terminals=(sha('c'),))
    stages = tuple(make('StageSpec', stage_id=n, occurrences=(sha(n),), partitions=(n,)) for n in ('p','c'))
    spec = make('ExchangeSpec', edge_id=sha('edge'), producer_partitions=('p',), consumer_partitions=('c',),
        mode='memory_incremental', routing='forward')
    physical = make('PhysicalDataflow', dag_id=graph.dag_id, bounds=make_bounds(), stages=stages,
        exchanges=(spec,), checkpoint_storage_bytes=p,
        schema='demiflow.physical_dataflow.v6' if p is not None else 'demiflow.physical_dataflow.v5')
    works = tuple(PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id(graph.action_id, physical.plan_revision, n, n), n, n, (), ()) for n in ('p','c'))
    exchange = DeliveryExchange(bounds=physical.bounds, physical=physical,
        store=SimpleNamespace(store_id=physical.policy.store_id))
    with pytest.raises(DataflowError, match='original admitted work proof'):
        exchange.bind_admission(physical, graph, works, checkpoint_work_ids=(sha('foreign'),))
    assert exchange._admission_plan is None
    exchange.bind_admission(physical, graph, works, checkpoint_work_ids=(works[0].work_id,))
    assert exchange._checkpoint_output_works == frozenset((works[0].work_id,))
    assert physical.checkpoint_storage_bytes == p
