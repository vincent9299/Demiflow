"""Actual dispatch and sealed residency validation share the original scheduler."""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.execution.scheduler.residency import finite_phases, pack_finite_phases
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_scheduler_override_cannot_enlarge_the_original_permission():
    from test_runtime_v3_e import make_physical, ResourceObservations
    physical = make_physical()
    physical = replace(physical, policy=replace(physical.policy, max_active_workers=2,
        native_limits={'max_rss_bytes': 1024, 'cgroup_headroom_bytes': 64}))
    for bounds in (object(), replace(physical.bounds, max_resident_bytes=2048)):
        with pytest.raises(DataflowError, match='narrow'):
            DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), bounds=bounds)
    for policy in (replace(physical.policy, max_active_workers=3),
                   replace(physical.policy, max_active_workers=None),
                   replace(physical.policy, store_id='another-store'),
                   replace(physical.policy, native_limits={'max_rss_bytes': 2048, 'cgroup_headroom_bytes': 64}),
                   replace(physical.policy, native_limits={'max_rss_bytes': 1024, 'cgroup_headroom_bytes': 32}),
                   replace(physical.policy, native_limits=None)):
        resources = ResourceObservations()
        with pytest.raises(DataflowError, match='narrow'):
            DataflowScheduler(physical, action_id='fixture', resources=resources, policy=policy)
        assert not resources.applied
    DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(),
        bounds=replace(physical.bounds, max_resident_bytes=512),
        policy=replace(physical.policy, max_active_workers=1,
            native_limits={'max_rss_bytes': 512, 'cgroup_headroom_bytes': 128}))


def test_placement_needs_the_original_launch_root_before_any_resource_mutation():
    from test_runtime_v3_e import make_physical, make_sealed, make_work, ResourceObservations, _ref
    physical, resources = make_physical(), ResourceObservations()
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources)
    # Static placement remains available without creating a sealed runtime.
    assert scheduler.choose(now_ms=0).work is None
    prepared = []
    with pytest.raises(DataflowError, match='sealed launch roots'):
        scheduler.place(make_work(), prepare=lambda *args: prepared.append(args), deadline_ms=1000)
    assert not resources.applied and not prepared and not scheduler.grants
    with pytest.raises(DataflowError, match='constants differ'):
        DataflowScheduler(physical, action_id='fixture', resources=resources,
            sealed=replace(make_sealed(physical), constants_ref=_ref('foreign')))


def test_public_action_calls_original_fair_choice_before_physical_placement(tmp_path, monkeypatch):
    chosen, placed = [], []
    choose, place = DataflowScheduler.choose, DataflowScheduler.place
    def observe_choice(self, **kwargs):
        choice = choose(self, **kwargs)
        if choice.work is not None:
            chosen.append(choice.work.operation_id)
        return choice
    def observe_place(self, work, **kwargs):
        assert work.operation_id in chosen
        placed.append(work.operation_id)
        return place(self, work, **kwargs)
    monkeypatch.setattr(DataflowScheduler, 'choose', observe_choice)
    monkeypatch.setattr(DataflowScheduler, 'place', observe_place)
    with RunContext.start(tmp_path/'run'), local_execution(workers=2):
        result = data.from_items([{'n': x} for x in range(4)]).map(lambda row: {'n': row['n'] + 1}).take_all(
            max_rows=100, max_bytes=1 << 20)
    assert result == [{'n': x} for x in range(1, 5)]
    assert chosen and placed and set(placed) <= set(chosen)


@pytest.mark.parametrize('members', [('b0', 'a1'), ('b0', 'unknown'), ('b0', 'b0')])
@pytest.mark.parametrize('packed', [False, True])
def test_residency_checks_every_endpoint(members, packed):
    stages = (NS(stage_id='a', partitions=('a0', 'a1')), NS(stage_id='b', partitions=('b0',)))
    edge = NS(producer_partitions=('a0',), consumer_partitions=members,
              mode='finite_sealed', chunk_domain_id=None)
    physical = NS(stages=stages, exchanges=(edge,), jobs=(), value_edges=())
    with pytest.raises(DataflowError) as error:
        (pack_finite_phases(physical, fits=lambda group: True) if packed else finite_phases(physical))
    assert error.value.code == 'INVALID_CONTRACT'


def allocation_scheduler():
    from test_runtime_v3_e import make_physical, make_sealed, make_host, ResourceObservations
    physical = make_physical()
    stage = replace(physical.stages[0], replica_target=2, replica_max=2)
    resources = ResourceObservations()
    scheduler = DataflowScheduler(replace(physical, stages=(stage,)), action_id='fixture', resources=resources, sealed=make_sealed(physical),
        hosts=(make_host(physical, name='machine', cpu_millis=250, memory_bytes=512),))
    return scheduler, stage, resources


@pytest.mark.parametrize('capacity', [dict(cpu_millis=200, memory_bytes=16),
                                     dict(cpu_millis=100, memory_bytes=500)])
def test_original_effective_capacity_stays_charged_before_physical_retirement(capacity):
    from test_runtime_v3_e import make_work
    scheduler, stage, resources = allocation_scheduler()
    original = make_work()
    lease = scheduler.place(original, prepare=resources.prepare, host_id='machine', deadline_ms=1000)
    resources.allocations[lease.allocation_id]['effective_resources'] = capacity
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    # A fact on the read interface does not run the sole physical-release path.
    with pytest.raises(DataflowError, match='No verified host'):
        scheduler.place_hosts([(stage, make_work())])
    assert scheduler._resident_used == original.resident_bytes
    scheduler.retire_worker(lease, deadline_ms=100)
    assert scheduler.place_hosts([(stage, make_work())])


def test_provider_normalization_is_rechecked_before_lease_delivery():
    from test_runtime_v3_e import make_work
    scheduler, _, resources = allocation_scheduler()
    apply = resources.apply
    def normalized(context, plan):
        receipt = apply(context, plan)
        for value in resources.allocations.values():
            value['effective_resources'] = dict(cpu_millis=300, memory_bytes=16)
        return receipt
    resources.apply = normalized
    with pytest.raises(DataflowError, match='exceeds verified host'):
        scheduler.place(make_work(), prepare=resources.prepare, host_id='machine', deadline_ms=1000)
    # It was physically accepted, so rejection must retain original cleanup duty.
    assert len(scheduler.leases) == len(resources.applied) == 1
    assert scheduler._resident_used == 16


def test_missing_effective_capacity_is_waiting_not_zero_occupation():
    from test_runtime_v3_e import make_work
    scheduler, stage, resources = allocation_scheduler()
    lease = scheduler.place(make_work(), prepare=resources.prepare, host_id='machine', deadline_ms=1000)
    resources.allocations[lease.allocation_id]['effective_resources'] = None
    with pytest.raises(DataflowError, match='capacity is not observed') as error:
        scheduler.place_hosts([(stage, make_work())])
    assert error.value.code == 'CAPACITY_PENDING' and error.value.retryable


@pytest.mark.parametrize('change', [False, True, 'resync'])
def test_exact_allocation_observation_uses_original_snapshot_pages(change):
    from test_runtime_v3_e import new_scheduler
    from demiflow.resources.contracts import ResourceError
    scheduler = new_scheduler()
    visited = []
    target = {'allocation_id': 'original'}
    def get(scope, token=None):
        visited.append(token)
        if token is None:
            return dict(snapshot_id='first', allocations=[], next_page_token='next')
        if change == 'resync':
            raise ResourceError('RESYNC_REQUIRED', 'observed revision changed')
        return dict(snapshot_id='changed' if change else 'first', allocations=[target], next_page_token=None)
    scheduler._resources.get = get
    if change:
        with pytest.raises(DataflowError) as error:
            scheduler._observation('original')
        assert error.value.code == 'CAPACITY_PENDING' and error.value.retryable
    else:
        assert scheduler._observation('original') == target
    assert visited == [None, 'next']


def test_retirement_resync_preserves_physical_duty_through_original_deadline():
    from test_runtime_v3_e import new_scheduler, make_work, place
    from demiflow.resources.contracts import ResourceError
    scheduler = new_scheduler()
    lease = place(scheduler, make_work())
    get = scheduler._resources.get
    def changed(*args):
        raise ResourceError('RESYNC_REQUIRED', 'snapshot changed')
    scheduler._resources.get = changed
    with pytest.raises(DataflowError) as error:
        scheduler.retire_worker(lease, deadline_ms=10)
    assert error.value.code == 'DEADLINE_EXCEEDED'
    assert scheduler._resident_used == 16 and lease.allocation_id in scheduler.leases
    scheduler._resources.get = get
    scheduler.retire_worker(lease, deadline_ms=100)
    assert scheduler._resident_used == 0 and not scheduler.leases
