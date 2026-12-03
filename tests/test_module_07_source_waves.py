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
