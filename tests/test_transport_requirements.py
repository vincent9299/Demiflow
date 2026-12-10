"""Sealed transport premises constrain original placement and actual carriers."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport_requirements import validate_transport_pair, transport_stage_groups
from demiflow.execution.exchange.dataflow_transport import select_transport
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.planning.dataflow_place import _prove_host_groups
from test_d11_transports import endpoint
from test_runtime_v3_c import make
from test_runtime_v3_e import ResourceObservations, make_physical, make_host
from test_runtime_v3_p import _host


def selection(requirement, producer, consumer, **changes):
    arguments = dict(mode='memory_incremental', producer=producer, consumer=consumer,
        format='buffer_views', size_bytes=1, offers=('shm', 'tcp'), direct_ready=False,
        independent_progress=True, shared_allowed=True, shared_budget_fits=True,
        tcp_budget_fits=True, shm_min_bytes=65536, requirement=requirement)
    arguments.update(changes)
    return select_transport(**arguments)


def test_original_pair_must_prove_requirement_not_just_matching_host_names():
    a, b = endpoint('a'), endpoint('b', process='other')
    assert selection('same_host_shared', a, b) == 'shm'
    assert selection('any', a, b) == 'tcp'
    assert selection('same_host_shared', a, b, shared_budget_fits=False) == 'pending'
    for changed in (replace(b, host_id='foreign'), replace(b, sharing_domain='other-domain'),
                    replace(b, carriers=('tcp',))):
        with pytest.raises(DataflowError, match='sealed placement'):
            selection('same_host_shared', a, changed)
    with pytest.raises(DataflowError, match='sealed placement'):
        selection('same_process', a, b)
    with pytest.raises(DataflowError, match='sealed placement'):
        selection('same_host_shared', a, b, shared_allowed=False)
    validate_transport_pair('same_process', a, endpoint('c'), shared_allowed=True)


def topology(requirement='any', *, replicas=1):
    physical = make_physical()
    a = replace(physical.stages[0], partitions=tuple('p'+str(i) for i in range(replicas)),
                replica_target=replicas, replica_max=replicas)
    b = replace(a, stage_id='stage-1', occurrences=('occurrence-1',),
                partitions=tuple('q'+str(i) for i in range(replicas)))
    from demiflow.execution.contracts.dataflow import Distribution
    distribution = Distribution('demiflow.distribution.v1', 'unknown', b.partitions, (), None, None, 'none')
    edge = make('ExchangeSpec', producer_partitions=a.partitions, consumer_partitions=b.partitions,
                mode='memory_incremental', distribution=distribution, transport_requirement=requirement)
    physical = replace(physical, stages=(a,b), exchanges=(edge,))
    hosts = tuple(make_host(physical, name=name, cpu_millis=1000, memory_bytes=16)
                  for name in ('first', 'second'))
    return physical, hosts


def test_cluster_capacity_is_not_proof_of_restricted_pair_capacity():
    physical, hosts = topology()
    groups = transport_stage_groups(physical.stages, physical.exchanges)
    _prove_host_groups((physical.stages,), hosts=hosts, source_domains=None, transport_groups=groups)
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=hosts)
    demands = [(stage.stage_id, stage.profile, stage.stage_id, stage.resident_bytes) for stage in physical.stages]
    assert set(scheduler._place_demands(demands).values()) == {'first','second'}
    for requirement in ('same_process', 'same_host_shared'):
        physical = replace(physical, exchanges=(replace(physical.exchanges[0], transport_requirement=requirement),))
        groups = transport_stage_groups(physical.stages, physical.exchanges)
        with pytest.raises(DataflowError, match='transport and resource'):
            _prove_host_groups((physical.stages,), hosts=hosts, source_domains=None, transport_groups=groups)
        scheduler = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=hosts)
        with pytest.raises(DataflowError, match='sealed transport placement'):
            scheduler._place_demands(demands)
        wide = (replace(hosts[0], logical_resources={'cpu_millis': 1000, 'memory_bytes': 32, 'gpu': 0}), hosts[1])
        scheduler = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=wide)
        assert set(scheduler._place_demands(demands).values()) == {'first'}


def test_unrestricted_same_stage_replicas_can_still_use_different_hosts():
    physical, hosts = topology(replicas=2)
    stage = physical.stages[0]
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=hosts)
    demands = [(stage.stage_id, stage.profile, partition, stage.resident_bytes) for partition in stage.partitions]
    assert set(scheduler._place_demands(demands).values()) == {'first','second'}


def test_reuse_and_direct_assignment_preserve_original_group_host():
    physical, hosts = topology('same_host_shared')
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=hosts)
    scheduler.leases['original'] = SimpleNamespace(allocation_id='original', stage_id='stage-0', host_id='first')
    assert scheduler._transport_host_allowed('stage-1', 'first')
    assert not scheduler._transport_host_allowed('stage-1', 'second')
    scheduler.leases.clear()
    scheduler._pending_apply = (SimpleNamespace(stage_id='stage-0'), SimpleNamespace(allocation_id='pending', stage_id='stage-0', host_id='first'))
    assert not scheduler._transport_host_allowed('stage-1', 'second')
