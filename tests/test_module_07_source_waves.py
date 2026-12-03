"""Original source membership and instance-width proof are distinct facts."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import SourceSnapshot
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.residency import whole_source_wave_widths
from test_runtime_v3_e import make_physical


def source_stage():
    return replace(make_physical().stages[0], occurrences=('a' * 64,),
                   partitions=tuple('p' + str(i) for i in range(8)),
                   replica_min=1, replica_target=2, replica_max=2)


@pytest.mark.parametrize('replay', ['seek', 'durable_spool'])
def test_only_replayable_finite_source_can_reduce_resident_width(replay):
    source = source_stage()
    consumer = replace(source, stage_id='consumer', occurrences=('b' * 64,))
    fused = replace(source, stage_id='fused', occurrences=('a' * 64, 'b' * 64))
    snapshot = SourceSnapshot('a' * 64, 'items', {'version': 'original'}, True, replay, None)
    widths = whole_source_wave_widths((source, consumer, fused), (snapshot,))
    assert widths == {'stage-0': 2}
    assert source.partitions == consumer.partitions == fused.partitions == tuple('p' + str(i) for i in range(8))
    with pytest.raises(TypeError):
        widths['stage-0'] = 1


@pytest.mark.parametrize('finite,replay', [(False, 'seek'), (False, 'durable_spool'), (True, 'attempt_only')])
def test_live_and_nonreplayable_source_cannot_authorize_waves(finite, replay):
    snapshot = SourceSnapshot('a' * 64, 'items', {}, finite, replay, None)
    assert whole_source_wave_widths((source_stage(),), (snapshot,)) == {}


def test_original_source_identity_is_required_and_width_never_exceeds_logical_membership():
    stage = replace(source_stage(), partitions=('p0',))
    snapshot = SourceSnapshot('a' * 64, 'items', {}, True, 'seek', None)
    assert whole_source_wave_widths((stage,), ()) == {}
    assert whole_source_wave_widths((stage,), (snapshot,)) == {'stage-0': 1}


@pytest.mark.parametrize('invalid', ['source_identity', 'stage_identity', 'duplicate_partition', 'empty_partition'])
def test_ambiguous_original_facts_never_issue_a_width(invalid):
    stage = source_stage()
    snapshot = SourceSnapshot('a' * 64, 'items', {}, True, 'seek', None)
    stages, sources = (stage,), (snapshot,)
    if invalid == 'source_identity':
        sources = (snapshot, snapshot)
    elif invalid == 'stage_identity':
        stages = (stage, stage)
    else:
        stages = (replace(stage, partitions=('p0', 'p0') if invalid == 'duplicate_partition' else ()),)
    with pytest.raises(DataflowError) as failed:
        whole_source_wave_widths(stages, sources)
    assert failed.value.code == 'INVALID_CONTRACT'


def test_actual_compiler_consumer_uses_source_proof_and_keeps_all_memory_readers():
    from demiflow.planning.dataflow_place import solve_residency, _seal_whole_replica_targets
    from test_chunk_physical_candidate import stage, edge, host
    from test_runtime_v3_x import make_bounds

    source = replace(stage('source', 'a' * 64, memory=1000, replicas=8),
                     replica_min=1, replica_target=2, replica_max=2)
    consumer = replace(stage('consumer', 'b' * 64, memory=1000, replicas=4),
                       replica_min=1, replica_target=1)
    snapshot = SourceSnapshot('a' * 64, 'items', {}, True, 'seek', None)
    stages = (source, consumer)
    exchange = edge(source, consumer, routing='rebalance')
    args = dict(hosts=(host(memory=6000, sources=('original-source',)),), bounds=make_bounds(),
                source_domains={'a' * 64: 'original-source'}, source_snapshots=(snapshot,))
    # This goes through 04's public solver and original capability bridge to
    # the real 07 provider, without injecting a width or replacing the query.
    residency = solve_residency(stages, (exchange,), max_active_workers=6, **args)
    sealed = _seal_whole_replica_targets(stages, residency, source_snapshots=(snapshot,))
    assert residency.simultaneous_groups == (('source', 'consumer'),)
    assert tuple(stage.replica_target for stage in sealed) == (2, 4)
    assert tuple(stage.partitions for stage in sealed) == (source.partitions, consumer.partitions)
    with pytest.raises(DataflowError) as over_budget:
        solve_residency(stages, (exchange,), max_active_workers=5, **args)
    assert over_budget.value.code == 'RESOURCE_INFEASIBLE'
    # No source proof permits the same source/consumer cohort to lose readers.
    args['source_snapshots'] = (replace(snapshot, replay='attempt_only'),)
    with pytest.raises(DataflowError, match='replica ceiling'):
        solve_residency(stages, (exchange,), max_active_workers=6, **args)
