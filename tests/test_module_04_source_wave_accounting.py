"""Consumer accounting of an original source-wave proof; no runtime substitute."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_place import _resident_replicas, _prove_host_groups
from test_chunk_physical_candidate import host, stage


def test_source_wave_counts_live_slots_without_reducing_source_or_consumer_membership():
    source = replace(stage('source', 's' * 64, replicas=8), replica_min=1,
                     replica_target=2, replica_max=2)
    consumer = replace(stage('consumer', 'c' * 64, replicas=4), replica_min=1,
                       replica_target=1)
    group = (source, consumer)
    widths = {'source': 2}
    assert _resident_replicas(source, group, source_widths=widths) == 2
    assert _resident_replicas(consumer, group, source_widths=widths) == 4
    assert len(source.partitions) == 8 and len(consumer.partitions) == 4
    with pytest.raises(DataflowError, match='replica ceiling'):
        _resident_replicas(source, group)


def test_source_wave_host_proof_keeps_all_consumers_and_actual_host_balance():
    source = replace(stage('source', 's' * 64, memory=1000, replicas=8),
                     replica_min=1, replica_target=2, replica_max=2)
    consumer = stage('consumer', 'c' * 64, memory=1000, replicas=4)
    args = dict(source_domains={'s' * 64: 'source-domain'}, source_widths={'source': 2})
    _prove_host_groups(((source, consumer),),
        hosts=(host(memory=6000, sources=('source-domain',)),), **args)
    with pytest.raises(DataflowError, match='No host fits'):
        _prove_host_groups(((source, consumer),),
            hosts=(host(memory=5999, sources=('source-domain',)),), **args)
    with pytest.raises(DataflowError, match='No host fits'):
        _prove_host_groups(((source, consumer),), hosts=(host(memory=6000),), **args)


def test_whole_source_proof_cannot_override_chunk_instance_count():
    source = stage('source', 's' * 64, replicas=1)
    parallel = replace(stage('parallel', 'c' * 64), replica_max=2)
    assert _resident_replicas(parallel, (source, parallel), chunk_stages={'parallel'},
                              source_widths={'parallel': 1}) == 2


def test_chunk_instance_count_is_independent_of_logical_partitions_and_target():
    chunk_stage = replace(stage('chunk', 'c' * 64, replicas=8),
                          replica_min=1, replica_target=1, replica_max=2)
    # The same original scheduler may admit two chunk works, including when
    # the stage is parked alone; it never admits eight simultaneous instances.
    assert _resident_replicas(chunk_stage, (chunk_stage,), chunk_stages={'chunk'}) == 2
    other = stage('other', 'o' * 64)
    assert _resident_replicas(chunk_stage, (chunk_stage, other), chunk_stages={'chunk'},
                              source_widths={'chunk': 1}) == 2
