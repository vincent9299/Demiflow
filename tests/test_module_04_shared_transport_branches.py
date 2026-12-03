"""Shared transport is selected only for windows that use its original proof.

Two real binary source snapshots exercise the real source, codec, LimitOp and
host proofs. The artifact store is in memory; no model or Worker is started.
"""
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.data.sources import FileSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import ArtifactRef, EXECUTION_LIMITS, HostDescriptor
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources.snapshots import plan_source_splits, snapshot_source
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.planning.dataflow_compile import lower_action
from demiflow.planning.dataflow_place import compile_physical_dataflow, validate_physical_dataflow
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_native_execution import PACK
from test_runtime_v3_s import FakeStore


def compile_branches(root, *, memory, shared=True):
    for name, size in [('large', 1 << 20), ('small', 1)]:
        (root / name).write_bytes(b'x' * size)
    dataset = data.read_binary_files(str(root / 'large')).limit(1).union(
        data.read_binary_files(str(root / 'small')).limit(1)).map_prompt(
            'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'path'}, output='answer',
            options={'sqlite_journal': {'path': str(root / 'private.sqlite')}}, concurrency=1)
    request = CompileAction(kind='run', source=dataset._source, plan=dataset._plan,
        arguments={EXECUTION_LIMITS: {'inflight_rows': 2}}, action_id='shared-branches')
    policy, bounds = resolve_runtime_policy(
        {'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': 1 << 20, 'max_batch_bytes': 2 << 20}, provider='local')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    snapshots, splits = [], []
    for node in graph.nodes:
        if node.kind != 'source':
            continue
        plan = FileSource('binary_files', tuple(node.kernel.configuration['paths']), {})
        snapshot = snapshot_source(plan, action=SimpleNamespace(action_id=request.action_id),
            store=FakeStore(), bounds=bounds, source_id=node.occurrence_id, policy=policy)
        snapshots.append(snapshot)
        splits.extend(plan_source_splits(snapshot, plan, target_partitions=1,
                                         bounds=bounds, required_domain='local'))
    host = HostDescriptor('host', 'local', 'test', (policy.store_id,),
        {'cpu_millis': 64000, 'memory_bytes': 1 << 40}, ('process',),
        source_domains=('local',), shared_memory=shared)
    physical = compile_physical_dataflow(graph, tuple(snapshots), tuple(splits), policy=policy,
        bounds=bounds, hosts=(host,), constants_ref=ArtifactRef('a' * 64, 1, policy.store_id, 'a', 'application/json'),
        source_domains={occ: 'local' for occ in graph.sources})
    assert physical.sources == tuple(snapshots) and physical.splits == tuple(splits)
    assert physical.bounds == bounds
    validate_physical_dataflow(graph, physical)
    return graph, physical


@pytest.mark.parametrize('memory', [39_000_000, 40_000_000])
def test_only_branch_using_native_window_requires_shared_transport(tmp_path, memory):
    graph, physical = compile_branches(tmp_path, memory=memory)
    by_id = {edge.edge_id: edge for edge in physical.exchanges}
    nodes = {node.occurrence_id: node for node in graph.nodes}
    source_routes = {
        Path(nodes[edge.producer].kernel.configuration['paths'][0]).name:
            by_id[edge.edge_id].transport_requirement
        for edge in graph.edges if edge.producer in graph.sources
    }
    assert source_routes == {'large': 'same_host_shared', 'small': 'any'}
    assert all(edge.mode == 'memory_incremental' for edge in physical.exchanges)
    assert sum(edge.transport_requirement == 'same_host_shared' for edge in physical.exchanges) == 1


def test_roomy_original_universal_plan_keeps_precedence(tmp_path):
    _, physical = compile_branches(tmp_path, memory=41_000_000)
    assert {edge.transport_requirement for edge in physical.exchanges} == {'any'}


@pytest.mark.parametrize('memory,shared', [(39_000_000, False), (38_000_000, True)])
def test_shared_choice_cannot_bypass_host_or_original_capacity(tmp_path, memory, shared):
    with pytest.raises(DataflowError) as refused:
        compile_branches(tmp_path, memory=memory, shared=shared)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
