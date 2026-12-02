"""04 compiler completion (CLAUDE-COMPILER-COMPLETE): recovery report facts and restored-memory publication proof."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError


def _report(graph_sources, snapshots, splits, *, required='checkpoint'):
    from types import SimpleNamespace
    from demiflow.planning.dataflow_place import infer_recovery
    graph = SimpleNamespace(sources=tuple(graph_sources), nodes=())
    policy = SimpleNamespace(store_id='store-a', required_recovery=required)
    return infer_recovery(graph, tuple(snapshots), policy=policy, splits=splits)


def _snapshot(source_id, replay='seek', finite=True):
    from types import SimpleNamespace
    return SimpleNamespace(source_id=source_id, replay=replay, finite=finite)


def _split(source_id, domain):
    from types import SimpleNamespace
    return SimpleNamespace(source_id=source_id, required_domain=domain)


A, B = 'a' * 64, 'b' * 64


def test_physical_facts_report_real_source_domains():
    report = _report((A, B), (_snapshot(A), _snapshot(B)), (_split(A, 'nfs-1'), _split(A, 'nfs-1'), _split(B, 's3-x')))
    assert report.supported and report.reasons == ()
    assert report.required_domains == ('nfs-1', 's3-x', 'store-a')


def test_explain_without_facts_is_unresolved_not_local():
    report = _report((A,), (), None)
    assert not report.supported
    assert report.reasons == ('unresolved: source facts missing', 'unresolved: source access domains unavailable')
    assert report.required_domains == ('store-a',) and report.recovery == 'checkpoint'


def test_split_facts_not_covering_every_source_are_unresolved():
    report = _report((A, B), (_snapshot(A), _snapshot(B)), (_split(A, 'nfs-1'),))
    assert not report.supported and report.reasons == ('unresolved: source access domains missing',)


def test_conflicting_domains_or_orphan_splits_are_invalid():
    with pytest.raises(DataflowError) as conflict:
        _report((A,), (_snapshot(A),), (_split(A, 'nfs-1'), _split(A, 'nfs-2')))
    assert conflict.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as orphan:
        _report((A,), (_snapshot(A),), (_split(B, 'nfs-1'),))
    assert orphan.value.code == 'INVALID_CONTRACT'


def test_proven_lower_recovery_is_unsupported_not_unresolved():
    report = _report((A,), (_snapshot(A, replay='attempt_only'),), (_split(A, 'd'),), required='checkpoint')
    assert not report.supported and report.recovery == 'attempt_only'
    assert report.reasons[-1] == 'unsupported: required recovery exceeds provable (required=checkpoint, provable=attempt_only)'


def test_pack_graph_residency_proves_each_proposal_with_publication(monkeypatch):
    """Every restored-memory proposal is proved with the same publication reservation as the final compile."""
    from types import SimpleNamespace
    from demiflow.planning import dataflow_graph_adapter, dataflow_place
    from demiflow.execution.scheduler import dataflow_publication_budget as budget
    calls = []

    def solve(stages, exchanges, **kwargs):
        calls.append(kwargs)
        if not kwargs.get('publication_workspace_bytes') or kwargs.get('publication_reservation') is None:
            raise AssertionError('proposal proved without the publication reservation')
        raise DataflowError('RESOURCE_INFEASIBLE', 'publication does not fit beside the restored memory edge')
    monkeypatch.setattr(dataflow_place, 'solve_residency', solve)
    monkeypatch.setattr(budget, 'graph_workspace_bytes', lambda graph: 4096)
    monkeypatch.setattr(budget, 'PublicationReservation', lambda graph, stages, bounds: ('reservation', stages))
    node = SimpleNamespace(kernel=SimpleNamespace(configuration={'graph_route': {}}))
    graph = SimpleNamespace(nodes=(node,))
    original = SimpleNamespace(edge_id='e', mode='memory_incremental')
    parked = SimpleNamespace(edge_id='e', mode='durable_incremental', reason='requires_checkpointed_parking')
    monkeypatch.setattr('demiflow.execution.contracts.dataflow.sealed_execution_ceilings', lambda graph: {})
    exchanges, residency = dataflow_graph_adapter.pack_graph_residency(
        graph, ('stage',), (parked,), 'durable-proof', requested=(original,), hosts=(), bounds=None,
        policy=SimpleNamespace(max_active_workers=None))
    # The proposal fails only because the publication is counted, so the prior legal durable plan is kept.
    assert exchanges == (parked,) and residency == 'durable-proof'
    assert len(calls) == 1 and calls[0]['publication_workspace_bytes'] == 4096
    assert calls[0]['publication_reservation'] == ('reservation', ('stage',))


def test_seal_validation_rejects_progress_that_differs_from_declarations(monkeypatch):
    """validate_physical_dataflow re-derives execution progress with the binding's own rule."""
    from types import SimpleNamespace
    from demiflow.planning import dataflow_place
    calls = []

    def derive(graph, physical, *, node_groups):
        calls.append(node_groups)
        return {'cohort': {'decl': 2}}, {}
    monkeypatch.setattr(dataflow_place, '_derive_execution_progress', derive)
    sealed = lambda progress: SimpleNamespace(schema='demiflow.physical_dataflow.v8',
        residency=SimpleNamespace(execution_progress=progress, execution_group_progress={}))
    dataflow_place._validate_execution_progress(None, sealed({'cohort': {'decl': 2}}))
    with pytest.raises(DataflowError) as changed:
        dataflow_place._validate_execution_progress(None, sealed({'cohort': {'decl': 1}}))
    assert changed.value.code == 'INVALID_CONTRACT'
    # Run group caps are not sealed facts: seal verification derives without them.
    assert calls == [None, None]


def test_seal_validation_rejects_progress_without_declarations(monkeypatch):
    from types import SimpleNamespace
    from demiflow.planning import dataflow_place
    monkeypatch.setattr(dataflow_place, '_derive_execution_progress', lambda graph, physical, *, node_groups: None)
    physical = SimpleNamespace(schema='demiflow.physical_dataflow.v8',
        residency=SimpleNamespace(execution_progress={'cohort': {'decl': 1}}, execution_group_progress={}))
    with pytest.raises(DataflowError):
        dataflow_place._validate_execution_progress(None, physical)


def _shared_stage(stage_id, occurrence, *, memory, state=0):
    from dataclasses import make_dataclass
    from demiflow.resources.contracts import ResourceProfile
    Stage = make_dataclass('Stage', ['stage_id', 'occurrences', 'partitions', 'replica_min', 'profile', 'resident_bytes',
                                     'state_bytes', 'output_bytes', 'kernel_refs', ('replica_target', int, 1), ('replica_max', int, 1)])
    return Stage(stage_id=stage_id, occurrences=(occurrence,), partitions=(stage_id + '-p0',), replica_min=1,
        profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': memory}), resident_bytes=memory,
        state_bytes=state, output_bytes=0, kernel_refs=())


def _shared_graph(instance_bytes, shared=None, other_shared=None):
    from types import SimpleNamespace
    binding = {'owner': 'a', 'members': ['a', 'b'], 'state_owner': 'b'}
    def node(occ, part):
        config = {'shared_actor': binding, 'instance_resident_bytes': instance_bytes}
        if part is not None:
            config['shared_instance_resident_bytes'] = part
        return SimpleNamespace(occurrence_id=occ, kernel=SimpleNamespace(configuration=config, inputs=()))
    return SimpleNamespace(nodes=(node('a', shared), node('b', shared if other_shared is None else other_shared)),
                           edges=(SimpleNamespace(producer='a', consumer='b'),))


MiB = 1024 ** 2


def _colocate(graph, memory):
    from types import SimpleNamespace
    from demiflow.planning.dataflow_shared import colocate_shared_actors
    host = SimpleNamespace(host_id='h', logical_resources={'cpu_millis': 8000, 'memory_bytes': 4096 * MiB},
                           source_domains=(), isolation_capabilities=())
    bounds = SimpleNamespace(max_resident_bytes=256 * MiB, max_control_bytes=64 * MiB)
    stages = (_shared_stage('s-a', 'a', memory=memory), _shared_stage('s-b', 'b', memory=memory))
    return colocate_shared_actors(graph, stages, bounds=bounds, hosts=(host,))


def test_shared_actor_counts_only_its_shared_part_once():
    """Two members with 40 MiB instance bytes each, of which 10 MiB is the one shared instance."""
    merged, = _colocate(_shared_graph(40 * MiB, shared=10 * MiB), 115 * MiB)
    # 115 + 115 - 10 (shared part once) = 220 MiB <= 256 - 32 control. Per-occurrence 30 MiB stays twice.
    assert merged.resident_bytes == 220 * MiB


def test_shared_actor_default_shared_zero_keeps_every_occurrence_resource():
    # Without the frozen shared fact nothing is deduplicated: 230 MiB > 224 MiB is still refused.
    with pytest.raises(DataflowError) as refused:
        _colocate(_shared_graph(40 * MiB), 115 * MiB)
    assert refused.value.code == 'BUDGET_EXCEEDED'


def test_shared_part_must_agree_and_stay_within_the_instance_bytes():
    with pytest.raises(DataflowError) as disagree:
        _colocate(_shared_graph(40 * MiB, shared=10 * MiB, other_shared=12 * MiB), 100 * MiB)
    assert disagree.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as over:
        _colocate(_shared_graph(40 * MiB, shared=50 * MiB), 100 * MiB)
    assert over.value.code == 'INVALID_CONTRACT'


def test_instance_residency_sums_private_parts_and_one_shared_part():
    from types import SimpleNamespace
    from demiflow.planning.dataflow_distribution import instance_residency
    stage = SimpleNamespace(occurrences=('a', 'b'))
    assert instance_residency(_shared_graph(40 * MiB, shared=10 * MiB), stage) == (30 + 30 + 10) * MiB
    assert instance_residency(_shared_graph(40 * MiB), stage) == 80 * MiB      # two request pools, nothing shared
    plain = SimpleNamespace(nodes=(SimpleNamespace(occurrence_id='a', kernel=SimpleNamespace(
        configuration={'instance_resident_bytes': 7, 'shared_instance_resident_bytes': 7})),))
    assert instance_residency(plain, SimpleNamespace(occurrences=('a',))) == 7  # no binding: all private

def test_parallel_chunk_stage_counts_its_sealed_instances():
    from types import SimpleNamespace
    from demiflow.planning.dataflow_place import _resident_replicas
    whole = SimpleNamespace(stage_id='s', partitions=('p0',), replica_target=1, replica_max=1)
    wide = SimpleNamespace(stage_id='s', partitions=('p0',), replica_target=1, replica_max=2)
    group = (whole, SimpleNamespace(stage_id='t', partitions=('q0',), replica_target=1, replica_max=1))
    assert _resident_replicas(whole, group, chunk_stages={'s'}) == 1
    assert _resident_replicas(wide, group, chunk_stages={'s'}) == 2   # the scheduler may start replica_max
    assert _resident_replicas(wide, (wide,), chunk_stages={'s'}) == 2


def test_expand_replicas_keeps_the_largest_proved_count_and_skips_ineligible(monkeypatch):
    from dataclasses import make_dataclass
    from types import SimpleNamespace
    from demiflow.planning import dataflow_chunks
    Stage = make_dataclass('Stage', ['stage_id', 'occurrences', 'partitions', 'replica_max'])
    stages = (Stage('src', ('a',), ('p',), 1), Stage('map', ('b',), ('p',), 1), Stage('end', ('c',), ('p',), 1))
    monkeypatch.setattr(dataflow_chunks, 'parallel_chunk_stage', lambda graph, stage: stage.stage_id == 'map')
    proved = []
    def prove(trial):
        width = trial[1].replica_max
        proved.append(width)
        if width > 3:
            raise DataflowError('RESOURCE_INFEASIBLE', 'does not fit')
        return 'proof-%d' % width
    policy = SimpleNamespace(max_replicas=8, max_active_workers=6)
    out, proof = dataflow_chunks._expand_replicas(None, stages, SimpleNamespace(max_pending_chunks=5), policy, prove)
    assert [s.replica_max for s in out] == [1, 3, 1] and proof == 'proof-3'
    assert proved == [5, 4, 3]       # ceiling min(8, 6, W=5), then descending until proved


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_memory_chunk_plan_seals_parallel_middle_stage_and_runs(tmp_path, monkeypatch, mode):
    """A real chunk candidate: the independent middle stage gets more instances than partitions, and still runs."""
    import time
    from demiflow import data
    from test_chunk_driver_handoff import candidate_compile
    from test_checkpoint_work_window import prepared
    from test_chunk_physical_candidate import LIMITS
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(3).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 4, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        chunk, = ex._physical.chunk_policies.values()
        wide = [s for s in ex._physical.stages if s.replica_max > len(s.partitions)]
        # 3 memory-connected stages + one extra middle instance = 4 workers, exactly the admitted budget.
        assert len(wide) == 1 and wide[0].replica_max == chunk.max_pending_chunks == 2
        ex.start()
        values, deadline = [], time.monotonic() + 15
        while len(values) < 3 and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            rows = ex._terminal.read(max_records=1, deadline_ms=1)
            if rows:
                values.extend(dict(row.inline)['id'] for row in rows)
                ex._terminal.mark_consumed(len(rows))
        assert values == [0, 1, 2]


def test_real_memory_chunk_without_spare_worker_keeps_one_instance_per_partition(tmp_path, monkeypatch):
    from demiflow import data
    from test_chunk_driver_handoff import candidate_compile
    from test_checkpoint_work_window import prepared
    from test_chunk_physical_candidate import LIMITS
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(3).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        assert ex._physical.chunk_policies
        assert all(s.replica_max <= len(s.partitions) for s in ex._physical.stages)


@pytest.mark.parametrize('terminal,expected', [('materialize', 'original_scan_batches'), ('iter_rows', 'original_scan_batches'),
                                               ('write_lance', None), ('count', None)])
def test_batch_carrier_only_qualifies_current_consumers(terminal, expected):
    from types import SimpleNamespace
    from demiflow.planning.dataflow_place import batch_carrier
    node = lambda occ, kind, kernel: SimpleNamespace(occurrence_id=occ, kind=kind,
        kernel=SimpleNamespace(kind=kernel, configuration={}))
    graph = SimpleNamespace(nodes=(node('s', 'source', 'lance'), node('t', 'terminal', terminal)),
                            edges=(SimpleNamespace(producer='s', consumer='t'),))
    assert batch_carrier(graph, SimpleNamespace(splits=(object(),), exchanges=())) == expected
