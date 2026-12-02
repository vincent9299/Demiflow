"""D11 compiler side: any first, restricted shared candidate only from neutral facts.

Component tests inject one owner fact at a time by patching the real owner
function. Real-graph tests are named by what is real:

* ``test_real_*``: every fact is the real owner implementation (05 file native
  bound, 16 HostDescriptor.shared_memory, 10 LimitOp preserve_backing, 11 cost).
* ``test_stub_source_*``: component cases on a non-replayable source, which 05
  never certifies, so only that source bound is injected.
"""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning import dataflow_transport_candidates as candidates

SRC, MID, EDGE = 's' * 64, 'm' * 64, 'e' * 64
MiB = 1024 ** 2
PRESERVE = {'native_input': 'preserve_backing'}


@pytest.fixture
def facts(monkeypatch):
    """Inject the 05 bound and the 10 workspace fact for synthetic graphs (real 11 cost)."""
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.execution.sources import native_output
    from demiflow.execution.compiler_support import dataflow_native
    state = {'bound': FrozenRowLayoutBound(512, 2048, 4 * MiB), 'workspace': 0}
    monkeypatch.setattr(native_output, 'source_native_output_bound',
                        lambda snapshot, splits, *, bounds: state['bound'])
    def workspace(spec, layout, *, bounds):
        contract = spec.configuration.get('execution_contract') or {}
        return state['workspace'] if contract.get('native_input') == 'preserve_backing' else None
    monkeypatch.setattr(dataflow_native, 'native_input_workspace_bound', workspace)
    return state


def _graph(contract=None):
    def node(occ, config):
        return SimpleNamespace(occurrence_id=occ, kernel=SimpleNamespace(configuration=config))
    consumer = {} if contract is None else {'execution_contract': contract}
    return SimpleNamespace(sources=(SRC,), nodes=(node(SRC, {}), node(MID, consumer)),
                           edges=(SimpleNamespace(edge_id=EDGE, producer=SRC, consumer=MID),))


def _exchange(requirement='any', mode='memory_incremental', distribution=object()):
    return SimpleNamespace(edge_id=EDGE, mode=mode, distribution=distribution, chunk_domain_id=None,
                           transport_requirement=requirement, credit_rows=4, credit_bytes=8 * MiB,
                           producer_partitions=('p-src',), consumer_partitions=('p-mid',))


SNAP = (SimpleNamespace(source_id=SRC),)
SPLITS = (SimpleNamespace(source_id=SRC),)
SHARED_HOST = SimpleNamespace(host_id='h', shared_memory=True)
PLAIN_HOST = SimpleNamespace(host_id='h', shared_memory=False)


def _restricted(graph=None, hosts=(SHARED_HOST,), **exchange):
    return candidates.restricted_candidates(graph or _graph(PRESERVE), (_exchange(**exchange),), snapshots=SNAP,
                                            splits=SPLITS, bounds=None, hosts=hosts)


def test_materializing_consumer_keeps_full_copy_and_any(facts):
    """Without preserve_backing the shared receiver still holds a full copy: no relief, stay any."""
    candidate = candidates.edge_candidate(_graph(), _exchange(), snapshots=SNAP, splits=SPLITS, bounds=None)
    assert candidate.universal.receiver_bytes == candidate.shared.receiver_bytes + 4 * MiB
    assert candidate.consumer_relief_bytes == 0
    assert _restricted(_graph()) == {}
    assert candidates.relieved_source_edges(_graph(), snapshots=SNAP, splits=SPLITS, bounds=None,
                                            hosts=(SHARED_HOST,)) == ()


def test_absent_native_source_fact_keeps_any(facts):
    facts['bound'] = None  # 05: other formats / empty binary file / old metadata.
    assert _restricted() == {}
    assert candidates.relieved_source_edges(_graph(PRESERVE), snapshots=SNAP, splits=SPLITS, bounds=None,
                                            hosts=(SHARED_HOST,)) == ()


def test_preserving_consumer_yields_candidate_only_on_proved_hosts(facts):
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


def test_validation_recomputes_sealed_restricted_edges(facts):
    candidates.validate_transport_requirements(_graph(), _physical(_exchange()))  # any needs nothing
    with pytest.raises(DataflowError, match='only a proved shared native edge'):
        candidates.validate_transport_requirements(_graph(PRESERVE), _physical(_exchange('same_process')))
    with pytest.raises(DataflowError, match='no proved relief'):
        candidates.validate_transport_requirements(_graph(), _physical(_exchange('same_host_shared')))
    # Direct native output: the producer already holds the same body under any, no extra peak.
    candidates.validate_transport_requirements(_graph(PRESERVE), _physical(_exchange('same_host_shared'),
                                                                           producer_buffer=1))
    facts['bound'] = None
    with pytest.raises(DataflowError, match='lacks its native source proof'):
        candidates.validate_transport_requirements(_graph(PRESERVE), _physical(_exchange('same_host_shared')))


def test_host_groups_place_shared_stages_only_on_probed_hosts():
    from test_compiler_completion import _shared_stage
    from demiflow.planning.dataflow_place import _prove_host_groups
    stage = _shared_stage('s0', 'a', memory=MiB)
    host = lambda **extra: SimpleNamespace(host_id='h', source_domains=(), isolation_capabilities=(),
                                           logical_resources={'cpu_millis': 8000, 'memory_bytes': 64 * MiB}, **extra)
    _prove_host_groups(((stage,),), hosts=(host(),), source_domains=None)
    with pytest.raises(DataflowError) as refused:
        _prove_host_groups(((stage,),), hosts=(host(shared_memory=False),), source_domains=None,
                           shared_stages=frozenset({'s0'}))
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
    _prove_host_groups(((stage,),), hosts=(host(shared_memory=True),), source_domains=None,
                       shared_stages=frozenset({'s0'}))


def test_shared_stage_ids_cover_both_endpoints():
    stages = (SimpleNamespace(stage_id='s0', partitions=('p-src',)), SimpleNamespace(stage_id='s1', partitions=('p-mid',)))
    assert candidates.shared_stage_ids(stages, (_exchange(),)) == frozenset()
    assert candidates.shared_stage_ids(stages, (_exchange('same_host_shared'),)) == {'s0', 's1'}


def test_real_compiled_limit_waives_copy_and_projection_keeps_it():
    """The real 10 fact (root 0e84485c): LimitOp preserves the backing, a projection copies it."""
    from demiflow.data.plan import LimitOp, SelectColumnsOp
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    node = lambda op: SimpleNamespace(kernel=compile_kernel_spec(op, program_ref=None, bounds=bounds))
    bound = FrozenRowLayoutBound(512, 2048, 4 * MiB)
    assert candidates.consumer_materialization_bytes(node(LimitOp(1)), bound, bounds=bounds) == 0
    assert candidates.consumer_materialization_bytes(node(SelectColumnsOp(('id',))), bound, bounds=bounds) == bound.backing_bytes


# ---- real graphs across an original stage boundary (fusion=False), tests/d11_scenario.py ----

def _modes(physical):
    return [(edge.mode, edge.transport_requirement) for edge in physical.exchanges]


def test_real_file_native_source_keeps_any_memory_plan_when_it_fits(tmp_path):
    from d11_scenario import compile_limit
    _, physical = compile_limit(tmp_path, 38000, shared=True)
    assert _modes(physical) == [('memory_incremental', 'any')] * 2


def test_real_file_native_source_prefers_original_durable_any_plan_over_shared(tmp_path):
    """Seek replay keeps the original durable parking candidate; shared is never forced."""
    from d11_scenario import compile_limit
    _, physical = compile_limit(tmp_path, 37000, shared=True)
    assert {edge.transport_requirement for edge in physical.exchanges} == {'any'}
    assert {edge.mode for edge in physical.exchanges} == {'durable_incremental'}


def test_real_file_source_facts_feed_the_candidate(tmp_path):
    from d11_scenario import compile_limit
    graph, physical = compile_limit(tmp_path, 38000, shared=True)
    source_edge = next(edge for edge in physical.exchanges
                       if next(e for e in graph.edges if e.edge_id == edge.edge_id).producer in graph.sources)
    candidate = candidates.edge_candidate(graph, source_edge, snapshots=physical.sources,
                                          splits=physical.splits, bounds=physical.bounds)
    # Real 05 bound: complete 4096-byte file backing; real 10 fact: LimitOp copies nothing.
    assert candidate.backing_bytes == 4096 and candidate.consumer_materialization_bytes == 0
    assert candidate.window_rows == source_edge.credit_rows == 2


REAL_SHARED_ONLY = 29_000_000  # any fails (parking ineligible), shared fits


def test_real_private_prompt_downstream_makes_source_to_limit_shared_only(tmp_path):
    """Fully real: the nonrecoverable private-journal prompt blocks parking; only shared fits."""
    from d11_scenario import compile_limit_private_prompt
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    graph, physical = compile_limit_private_prompt(tmp_path, REAL_SHARED_ONLY, shared=True)
    assert _modes(physical) == [('memory_incremental', 'same_host_shared'),
                                ('memory_incremental', 'any'), ('memory_incremental', 'any')]
    limit = next(node for node in graph.nodes if node.kernel.kind == 'LimitOp')
    stage = next(stage for stage in physical.stages if limit.occurrence_id in stage.occurrences)
    window = stage.kernel_memory_bytes[limit.occurrence_id]
    edge = physical.exchanges[0]
    candidate = candidates.edge_candidate(graph, edge, snapshots=physical.sources, splits=physical.splits,
                                          bounds=physical.bounds)
    assert candidate.backing_bytes == 1 << 20 and candidate.consumer_materialization_bytes == 0
    assert candidates.native_floor(limit, [candidate], physical.bounds) <= window < limit.kernel.configuration['codec_min_bytes']
    validate_physical_dataflow(graph, physical)


@pytest.mark.parametrize('case', ['plain_host', 'too_small'])
def test_real_private_prompt_refusal_kept_without_host_or_room(tmp_path, case):
    from d11_scenario import compile_limit_private_prompt
    memory, shared = (REAL_SHARED_ONLY, False) if case == 'plain_host' else (27_000_000, True)
    with pytest.raises(DataflowError) as refused:
        compile_limit_private_prompt(tmp_path, memory, shared=shared)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
    note = refused.value.__notes__[-1]
    assert ('no proved restricted candidate' in note) if case == 'plain_host' else ('also infeasible' in note)


def test_real_private_prompt_keeps_any_when_it_fits(tmp_path):
    from d11_scenario import compile_limit_private_prompt
    _, physical = compile_limit_private_prompt(tmp_path, 30_000_000, shared=True)
    assert {edge.transport_requirement for edge in physical.exchanges} == {'any'}


def _bound():
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    return FrozenRowLayoutBound(64, 256, 4096)


def test_stub_source_shared_only_feasible_seals_native_edge_and_net_window(monkeypatch):
    from d11_scenario import compile_range_unparkable
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    graph, physical = compile_range_unparkable(37000, shared=True, monkeypatch=monkeypatch, bound=_bound())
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
    floor = candidates.native_floor(limit, [candidate], physical.bounds)
    assert floor == config['codec_min_bytes'] - removable + shells
    assert floor <= window < config['codec_min_bytes']
    validate_physical_dataflow(graph, physical)


@pytest.mark.parametrize('case', ['plain_host', 'projection', 'no_native_bound', 'too_small', 'wide_window'])
def test_stub_source_any_refusal_is_kept_without_every_restricted_fact(monkeypatch, case):
    from d11_scenario import compile_range_unparkable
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
        compile_range_unparkable(kwargs.pop('memory'), **kwargs)
    assert refused.value.code == 'RESOURCE_INFEASIBLE'
    note = refused.value.__notes__[-1]
    assert ('also infeasible' in note) if case == 'too_small' else ('no proved restricted candidate' in note)


def test_stub_source_validation_rejects_native_window_on_any_and_shared_edge_without_window(monkeypatch):
    from dataclasses import replace
    from d11_scenario import compile_range_unparkable
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    graph, physical = compile_range_unparkable(37000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    stripped = replace(physical, exchanges=tuple(replace(edge, transport_requirement='any') for edge in physical.exchanges))
    with pytest.raises(DataflowError, match='every input sealed same_host_shared'):
        validate_physical_dataflow(graph, stripped, progress_bound=False)
    graph, roomy = compile_range_unparkable(38000, shared=True, monkeypatch=monkeypatch, bound=_bound())
    source_edges = {edge.edge_id for edge in graph.edges if edge.producer in graph.sources}
    forged = replace(roomy, exchanges=tuple(replace(edge, transport_requirement='same_host_shared')
                                            if edge.edge_id in source_edges else edge for edge in roomy.exchanges))
    with pytest.raises(DataflowError, match='enables no native kernel window'):
        validate_physical_dataflow(graph, forged, progress_bound=False)
    downstream = replace(roomy, exchanges=tuple(replace(edge, transport_requirement='same_host_shared')
                                                if edge.edge_id not in source_edges else edge for edge in roomy.exchanges))
    with pytest.raises(DataflowError, match='lacks its native source proof'):
        validate_physical_dataflow(graph, downstream, progress_bound=False)
