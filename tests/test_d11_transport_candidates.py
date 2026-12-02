"""D11 compiler side: any first, restricted shared candidate only from neutral facts."""
import sys
import types
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning import dataflow_transport_candidates as candidates

SRC, MID, EDGE = 's' * 64, 'm' * 64, 'e' * 64
MiB = 1024 ** 2


def _frozen_cost(*, backing_bytes, layout_encoded_bytes, layout_resident_bytes, buffer_count,
                 shared_backing, direct_output, source_backing_bytes=None):
    """The frozen 11 formula (D11-SHARED-TRANSPORT-INTERFACE.json)."""
    metadata = 2 * layout_resident_bytes + 2 * layout_encoded_bytes + 1024 + 256 * buffer_count
    producer = backing_bytes + metadata
    source = backing_bytes if source_backing_bytes is None else source_backing_bytes
    return SimpleNamespace(producer_bytes=producer, metadata_bytes=metadata,
                           receiver_bytes=metadata + (0 if shared_backing else backing_bytes),
                           preparation_bytes=producer + (source if shared_backing and not direct_output else 0))


@pytest.fixture
def facts(monkeypatch):
    """Install the two neutral owner interfaces; tests choose the native bound."""
    from demiflow.execution.contracts import buffer_layout
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    if not hasattr(buffer_layout, 'buffer_transport_residency'):  # real 11 function once merged
        monkeypatch.setattr(buffer_layout, 'buffer_transport_residency', _frozen_cost, raising=False)
    state = {'bound': FrozenRowLayoutBound(512, 2048, 4 * MiB)}
    module = types.ModuleType('demiflow.execution.sources.native_output')
    module.source_native_output_bound = lambda snapshot, splits, *, bounds: state['bound']
    monkeypatch.setitem(sys.modules, 'demiflow.execution.sources.native_output', module)
    return state


def _graph():
    node = lambda occ: SimpleNamespace(occurrence_id=occ, kernel=SimpleNamespace(configuration={}))
    return SimpleNamespace(sources=(SRC,), nodes=(node(SRC), node(MID)),
                           edges=(SimpleNamespace(edge_id=EDGE, producer=SRC, consumer=MID),))


def _exchange(requirement='any', mode='memory_incremental', distribution=object()):
    return SimpleNamespace(edge_id=EDGE, mode=mode, distribution=distribution, chunk_domain_id=None,
                           transport_requirement=requirement, credit_rows=4, credit_bytes=8 * MiB,
                           producer_partitions=('p-src',), consumer_partitions=('p-mid',))


SNAP = (SimpleNamespace(source_id=SRC),)
SPLITS = (SimpleNamespace(source_id=SRC),)
SHARED_HOST = SimpleNamespace(host_id='h', shared_memory=True)
PLAIN_HOST = SimpleNamespace(host_id='h')


def _restricted(hosts=(SHARED_HOST,), **exchange):
    return candidates.restricted_candidates(_graph(), (_exchange(**exchange),), snapshots=SNAP, splits=SPLITS,
                                            bounds=None, hosts=hosts)


def test_conservative_consumer_copy_keeps_any(facts):
    """Without a sealed in-place consumer fact the shared receiver still holds a full copy: no relief, stay any."""
    candidate = candidates.edge_candidate(_graph(), _exchange(), snapshots=SNAP, splits=SPLITS, bounds=None)
    assert candidate.universal.receiver_bytes == candidate.shared.receiver_bytes + 4 * MiB
    assert candidate.consumer_relief_bytes == 0
    assert _restricted() == {}
    assert candidates.relieved_source_edges(_graph(), snapshots=SNAP, splits=SPLITS, bounds=None, hosts=(SHARED_HOST,)) == ()


def test_missing_owner_facts_keep_any(facts, monkeypatch):
    monkeypatch.setattr(candidates, 'consumer_materialization_bytes', lambda node, bound, *, bounds: 0)
    facts['bound'] = None  # 05: other formats / empty binary file / old metadata.
    assert _restricted() == {}
    monkeypatch.delitem(sys.modules, 'demiflow.execution.sources.native_output')
    monkeypatch.setattr(candidates, '_bound_function', lambda: None)
    assert _restricted() == {}


def test_in_place_consumer_relief_yields_candidate_only_on_proved_hosts(facts, monkeypatch):
    monkeypatch.setattr(candidates, 'consumer_materialization_bytes', lambda node, bound, *, bounds: 0)
    found = _restricted()
    assert set(found) == {EDGE}
    # Live rows are the sealed delivery count (credit_rows=4), never derived from bytes.
    assert found[EDGE].window_rows == 4 and found[EDGE].consumer_relief_bytes == 16 * MiB
    assert _restricted(hosts=(PLAIN_HOST,)) == {}
    assert _restricted(mode='durable_incremental') == {}
    assert _restricted(distribution=None) == {}
    assert _restricted(requirement='same_host_shared') == {}  # already sealed, not re-proposed


def _physical(exchange, *, producer_buffer=64 * MiB, consumer_buffer=64 * MiB):
    stage = lambda sid, part, buffer: SimpleNamespace(stage_id=sid, partitions=(part,), work_buffer_bytes=buffer)
    return SimpleNamespace(exchanges=(exchange,), sources=SNAP, splits=SPLITS, bounds=None,
                           stages=(stage('s0', 'p-src', producer_buffer), stage('s1', 'p-mid', consumer_buffer)))


def test_validation_recomputes_sealed_restricted_edges(facts, monkeypatch):
    graph = _graph()
    candidates.validate_transport_requirements(graph, _physical(_exchange()))  # any needs nothing
    with pytest.raises(DataflowError, match='only a proved shared native edge'):
        candidates.validate_transport_requirements(graph, _physical(_exchange('same_process')))
    with pytest.raises(DataflowError, match='no proved relief'):
        candidates.validate_transport_requirements(graph, _physical(_exchange('same_host_shared')))
    monkeypatch.setattr(candidates, 'consumer_materialization_bytes', lambda node, bound, *, bounds: 0)
    candidates.validate_transport_requirements(graph, _physical(_exchange('same_host_shared')))
    # Direct native output: the producer already holds the same body under any, no extra peak.
    candidates.validate_transport_requirements(graph, _physical(_exchange('same_host_shared'), producer_buffer=1))
    facts['bound'] = None
    with pytest.raises(DataflowError, match='lacks its native source'):
        candidates.validate_transport_requirements(graph, _physical(_exchange('same_host_shared')))


def test_host_groups_place_shared_stages_only_on_probed_hosts():
    from test_compiler_completion import _shared_stage
    from demiflow.planning.dataflow_place import _prove_host_groups
    stage = _shared_stage('s0', 'a', memory=MiB)
    host = lambda **extra: SimpleNamespace(host_id='h', source_domains=(), isolation_capabilities=(),
                                           logical_resources={'cpu_millis': 8000, 'memory_bytes': 64 * MiB}, **extra)
    _prove_host_groups(((stage,),), hosts=(host(),), source_domains=None)
    with pytest.raises(DataflowError) as refused:
        _prove_host_groups(((stage,),), hosts=(host(),), source_domains=None, shared_stages=frozenset({'s0'}))
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
    _prove_host_groups(((stage,),), hosts=(host(shared_memory=True),), source_domains=None,
                       shared_stages=frozenset({'s0'}))


def test_shared_stage_ids_cover_both_endpoints():
    stages = (SimpleNamespace(stage_id='s0', partitions=('p-src',)), SimpleNamespace(stage_id='s1', partitions=('p-mid',)))
    assert candidates.shared_stage_ids(stages, (_exchange(),)) == frozenset()
    assert candidates.shared_stage_ids(stages, (_exchange('same_host_shared'),)) == {'s0', 's1'}


def _contract_graph(contract):
    graph = _graph()
    graph.nodes[1].kernel.configuration['execution_contract'] = contract
    return graph


def test_consumer_copy_requires_sealed_preserve_backing_and_its_bound(facts, monkeypatch):
    bound = facts['bound']
    node = lambda contract: _contract_graph(contract).nodes[1]
    monkeypatch.setattr(candidates, '_input_workspace_function', lambda: lambda spec, layout, *, bounds: 4096)
    assert candidates.consumer_materialization_bytes(node({'native_input': 'preserve_backing'}), bound, bounds=None) == 4096
    assert candidates.consumer_materialization_bytes(node({}), bound, bounds=None) == bound.backing_bytes
    assert candidates.consumer_materialization_bytes(_graph().nodes[1], bound, bounds=None) == bound.backing_bytes
    monkeypatch.setattr(candidates, '_input_workspace_function', lambda: lambda spec, layout, *, bounds: None)
    assert candidates.consumer_materialization_bytes(node({'native_input': 'preserve_backing'}), bound, bounds=None) == bound.backing_bytes
    monkeypatch.setattr(candidates, '_input_workspace_function', lambda: None)
    assert candidates.consumer_materialization_bytes(node({'native_input': 'preserve_backing'}), bound, bounds=None) == bound.backing_bytes


def test_sealed_preserving_consumer_makes_a_candidate(facts, monkeypatch):
    monkeypatch.setattr(candidates, '_input_workspace_function', lambda: lambda spec, layout, *, bounds: 4096)
    graph = _contract_graph({'native_input': 'preserve_backing'})
    found = candidates.restricted_candidates(graph, (_exchange(),), snapshots=SNAP, splits=SPLITS,
                                             bounds=None, hosts=(SHARED_HOST,))
    assert set(found) == {EDGE} and found[EDGE].consumer_materialization_bytes == 4096
    assert candidates.relieved_source_edges(graph, snapshots=SNAP, splits=SPLITS, bounds=None,
                                            hosts=(SHARED_HOST,)) == (EDGE,)


def test_real_compiled_limit_seals_zero_workspace_and_projection_keeps_copy(facts):
    """The real 10 fact (root 0e84485c): LimitOp preserves the backing, a projection copies it."""
    from demiflow.data.plan import LimitOp, SelectColumnsOp
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    node = lambda op: SimpleNamespace(kernel=compile_kernel_spec(op, program_ref=None, bounds=bounds))
    bound = facts['bound']
    assert candidates.consumer_materialization_bytes(node(LimitOp(1)), bound, bounds=bounds) == 0
    assert candidates.consumer_materialization_bytes(node(SelectColumnsOp(('id',))), bound, bounds=bounds) == bound.backing_bytes


# Real graphs across an original stage boundary (fusion=False), see tests/d11_scenario.py.
# Real facts: 05 file native_output_bound (36e2f539), 16 HostDescriptor.shared_memory, 10 LimitOp
# preserve_backing (0e84485c), 11 buffer_transport_residency (117fda04).


@pytest.fixture
def scenario(monkeypatch):
    import d11_scenario
    d11_scenario.install(monkeypatch)
    return d11_scenario


def _modes(physical):
    return [(edge.mode, edge.transport_requirement) for edge in physical.exchanges]


def test_real_file_native_source_keeps_any_memory_plan_when_it_fits(scenario, tmp_path):
    _, physical = scenario.compile_limit(tmp_path, 38000, shared=True)
    assert _modes(physical) == [('memory_incremental', 'any')] * 2


def test_real_file_native_source_prefers_original_durable_any_plan_over_shared(scenario, tmp_path):
    """Seek replay keeps the original durable parking candidate; shared is never forced."""
    _, physical = scenario.compile_limit(tmp_path, 37000, shared=True)
    assert {edge.transport_requirement for edge in physical.exchanges} == {'any'}
    assert {edge.mode for edge in physical.exchanges} == {'durable_incremental'}


def test_real_file_source_fact_and_host_feed_the_candidate(scenario, tmp_path):
    graph, physical = scenario.compile_limit(tmp_path, 38000, shared=True)
    source_edge = next(edge for edge in physical.exchanges
                       if next(e for e in graph.edges if e.edge_id == edge.edge_id).producer in graph.sources)
    candidate = candidates.edge_candidate(graph, source_edge, snapshots=physical.sources,
                                          splits=physical.splits, bounds=physical.bounds)
    # Real 05 bound: complete 4096-byte file backing; real 10 fact: LimitOp copies nothing.
    assert candidate.backing_bytes == 4096 and candidate.consumer_materialization_bytes == 0
    assert candidate.window_rows == source_edge.credit_rows == 2


def _bound():
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    return FrozenRowLayoutBound(64, 256, 4096)


def test_shared_only_feasible_seals_native_edge_and_net_window(scenario, monkeypatch):
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    graph, physical = scenario.compile_range_unparkable(37000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    assert _modes(physical) == [('memory_incremental', 'same_host_shared'), ('memory_incremental', 'any')]
    limit = next(node for node in graph.nodes if node.kernel.kind == 'LimitOp')
    stage = next(stage for stage in physical.stages if limit.occurrence_id in stage.occurrences)
    window = stage.kernel_memory_bytes[limit.occurrence_id]
    config = limit.kernel.configuration
    edge = physical.exchanges[0]
    candidate = candidates.edge_candidate(graph, edge, snapshots=physical.sources, splits=physical.splits,
                                          bounds=physical.bounds)
    # Net floor: universal - min(batch, live rows x backing) + every live row's shell/pins.
    removable = min(physical.bounds.max_batch_bytes, edge.credit_rows * 4096)
    shells = edge.credit_rows * candidate.shared.receiver_bytes
    assert candidates.native_floor(limit, [candidate], physical.bounds) == config['codec_min_bytes'] - removable + shells
    assert candidates.native_floor(limit, [candidate], physical.bounds) <= window < config['codec_min_bytes']
    validate_physical_dataflow(graph, physical)


@pytest.mark.parametrize('case', ['plain_host', 'projection', 'no_native_bound', 'too_small', 'wide_window'])
def test_any_refusal_is_kept_without_every_restricted_fact(scenario, monkeypatch, case):
    kwargs = dict(memory=37000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    if case == 'plain_host':
        kwargs['shared'] = False
    elif case == 'projection':
        kwargs['consumer'] = 'project'  # real projection materializes: full copy, no candidate
    elif case == 'no_native_bound':
        kwargs['bound'] = None
    elif case == 'too_small':
        kwargs['memory'] = 30000
    else:
        kwargs['pending'] = 64  # 64 live shells exceed the removable batch: no net saving
    with pytest.raises(DataflowError) as refused:
        scenario.compile_range_unparkable(kwargs.pop('memory'), **kwargs)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
    note = refused.value.__notes__[-1]
    assert ('also infeasible' in note) if case == 'too_small' else ('no proved restricted candidate' in note)


def test_validation_rejects_a_native_window_on_an_any_edge_and_a_shared_edge_without_window(scenario, monkeypatch):
    from dataclasses import replace
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    graph, physical = scenario.compile_range_unparkable(37000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    stripped = replace(physical, exchanges=tuple(replace(edge, transport_requirement='any') for edge in physical.exchanges))
    with pytest.raises(DataflowError, match='every input sealed same_host_shared'):
        validate_physical_dataflow(graph, stripped, progress_bound=False)
    graph, roomy = scenario.compile_range_unparkable(38000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    source_edges = {edge.edge_id for edge in graph.edges if edge.producer in graph.sources}
    forged = replace(roomy, exchanges=tuple(replace(edge, transport_requirement='same_host_shared')
                                            if edge.edge_id in source_edges else edge for edge in roomy.exchanges))
    with pytest.raises(DataflowError, match='enables no native kernel window'):
        validate_physical_dataflow(graph, forged, progress_bound=False)
    downstream = replace(roomy, exchanges=tuple(replace(edge, transport_requirement='same_host_shared')
                                                if edge.edge_id not in source_edges else edge for edge in roomy.exchanges))
    with pytest.raises(DataflowError, match='native source or neutral cost proof'):
        validate_physical_dataflow(graph, downstream, progress_bound=False)


def test_real_cost_function_matches_the_frozen_formula():
    from demiflow.execution.contracts.buffer_layout import buffer_transport_residency
    for shared in (False, True):
        for direct in (False, True):
            args = dict(backing_bytes=4096, layout_encoded_bytes=64, layout_resident_bytes=256,
                        buffer_count=1, shared_backing=shared, direct_output=direct)
            real, frozen = buffer_transport_residency(**args), _frozen_cost(**args)
            assert (real.producer_bytes, real.receiver_bytes, real.preparation_bytes, real.metadata_bytes) == (
                frozen.producer_bytes, frozen.receiver_bytes, frozen.preparation_bytes, frozen.metadata_bytes)
