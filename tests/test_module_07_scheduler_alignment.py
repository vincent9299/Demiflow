"""Scheduler rejection, progress and physical-exit boundaries on sealed plans."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork, ReadyWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.placement import DataflowScheduler
from test_runtime_v3_e import ResourceObservations, make_physical, make_sealed, make_host, make_work, _ref


def scheduler():
    physical = make_physical()
    resources = ResourceObservations()
    result = DataflowScheduler(physical, action_id='action', resources=resources,
                               sealed=make_sealed(physical), hosts=(make_host(physical),))
    work = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', physical.plan_revision, 'stage-0', 'p0'),
        'stage-0', 'p0', (), ())
    return result, resources, work


def prepare(sched, resources):
    return sched.place(make_work(), prepare=resources.prepare, deadline_ms=1000)


@pytest.mark.parametrize('capacity', [{'cpu_millis': 99}, {'memory_bytes': 15}])
def test_explicit_host_capacity_rejects_before_any_launch_mutation(capacity):
    sched, resources, _ = scheduler()
    sched._hosts = (make_host(sched._physical, **capacity),)
    with pytest.raises(DataflowError) as failed:
        sched.place(make_work(), host_id='local', prepare=resources.prepare, deadline_ms=1000)
    assert failed.value.code == 'RESOURCE_INFEASIBLE'
    assert not resources.boots and not resources.applied
    assert not sched.grants and not sched.leases and sched._resident_used == 0


def test_explicit_host_current_capacity_keeps_original_reservations():
    physical = make_physical()
    stage = replace(physical.stages[0], replica_target=2, replica_max=2)
    physical = replace(physical, stages=(stage,))
    resources = ResourceObservations()
    sched = DataflowScheduler(physical, action_id='action', resources=resources,
        sealed=make_sealed(physical), hosts=tuple(make_host(physical, name=name, cpu_millis=100)
                                                for name in ('first', 'second')))
    first = sched.place(make_work(), host_id='first', prepare=resources.prepare, deadline_ms=1000)
    work = make_work()
    with pytest.raises(DataflowError) as failed:
        sched.place(work, host_id='first', prepare=resources.prepare, deadline_ms=1000)
    assert failed.value.code == 'CAPACITY_PENDING'
    assert len(resources.applied) == 1 and len(resources.boots) == 1
    assert set(sched.leases) == {first.allocation_id} and sched._resident_used == 16
    second = sched.place(work, host_id='second', prepare=resources.prepare, deadline_ms=1000)
    assert second.host_id == 'second' and sched._resident_used == 32


@pytest.mark.parametrize('proof', [None, False, True])
def test_gpu_placement_requires_provider_topology_proof(proof):
    from demiflow.resources.contracts import ResourceProfile
    physical = make_physical()
    profile = ResourceProfile(requests={'cpu_millis': 100, 'memory_bytes': 16,
                                        'accelerators': [{'type': 'gpu', 'count': 1}]})
    stage = replace(physical.stages[0], profile=profile)
    physical = replace(physical, stages=(stage,))
    host = make_host(physical)
    host = replace(host, logical_resources={**host.logical_resources, 'gpu': 1})
    resources = ResourceObservations()
    checked = []
    if proof is not None:
        def verify(host_id, requested):
            checked.append((host_id, requested))
            return proof
        resources.provider.device_host_feasible = verify
    sched = DataflowScheduler(physical, action_id='action', resources=resources,
                             sealed=make_sealed(physical), hosts=(host,))
    work = make_work()
    if proof is True:
        assert sched.place_hosts(((stage, work),)) == {work.operation_id: host.host_id}
    else:
        with pytest.raises(DataflowError) as failed:
            sched.place_hosts(((stage, work),))
        assert failed.value.code == 'RESOURCE_INFEASIBLE'
    if proof is not None:
        assert checked == [(host.host_id, profile)]
    assert not resources.applied and not sched.leases


@pytest.mark.parametrize('alien', [{'allocation_id': 'other-allocation'}, {'scope_id': 'other-scope'}])
def test_foreign_direct_observation_cannot_refund_physical_capacity(alien):
    sched, resources, _ = scheduler()
    lease = prepare(sched, resources)
    resources.state.read_allocation = lambda *args: dict(
        {'allocation_id': lease.allocation_id, 'scope_id': sched.scope_id,
         'cleanup': 'CONFIRMED'}, **alien)
    with pytest.raises(DataflowError) as failed:
        sched.retire_worker(lease, deadline_ms=1000)
    assert failed.value.code == 'FENCED'
    assert sched.leases[lease.allocation_id] == lease and sched._resident_used == 16
    resources.state.read_allocation = lambda scope, allocation: resources.allocations[allocation]
    sched.retire_worker(lease, deadline_ms=1000)
    assert not sched.leases and sched._resident_used == 0


def test_direct_retirement_requires_original_logical_release():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    with pytest.raises(DataflowError) as failed:
        sched.retire_worker(lease, deadline_ms=1000)
    assert failed.value.code == 'CAPACITY_PENDING'
    assert len(resources.applied) == 1 and not sched._retirements
    assert sched._work_assignments[lease.allocation_id] == (work, epoch, None)
    assert sched._resident_used == 16
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    sched.retire_worker(lease, deadline_ms=1000)
    assert not sched.leases and sched._resident_used == 0


@pytest.mark.parametrize('elapsed', [0.25, 2.0])
def test_job_retirement_keeps_one_deadline_across_close_and_observation(monkeypatch, elapsed):
    from types import SimpleNamespace
    from demiflow.execution.scheduler import job
    clock, calls = [10.0], []
    monkeypatch.setattr(job.time, 'monotonic', lambda: clock[0])
    def close(*args):
        calls.append(('close', args))
        clock[0] += elapsed
    manager = SimpleNamespace(state=SimpleNamespace(scope=lambda _: None,
        cleanup_complete=lambda _: False), close=close,
        reconcile_once=lambda *args: calls.append(('reconcile', args)))
    run = SimpleNamespace(attempt=1, fence='fence')
    allocation = job.JobAllocation(run, 'job-key', manager)
    manager.state.scope = lambda _: {'state': 'OPEN', 'desired_revision': 0}
    assert not allocation.retire(cancelled=False, timeout_ms=1000)
    assert calls[0][0] == 'close'
    assert calls[0][1][1]['terminate_deadline_ms'] <= 1000
    assert calls[1:] == ([('reconcile', ('fence', 11.0, 1))] if elapsed < 1 else [])


@pytest.mark.parametrize('timeout', [0, -1, True])
@pytest.mark.parametrize('operation', ['admit', 'retire'])
def test_invalid_job_deadline_rejects_before_any_provider_call(timeout, operation):
    from types import SimpleNamespace
    from demiflow.execution.scheduler.job import JobAllocation
    calls = []
    manager = SimpleNamespace(state=SimpleNamespace(scope=lambda _: None))
    allocation = JobAllocation(SimpleNamespace(), 'job-key', manager)
    def forbidden(*args):
        calls.append(args)
        raise AssertionError('No provider lookup or mutation may precede deadline validation')
    manager.state.scope = forbidden
    scheduler = SimpleNamespace(place_job=forbidden)
    with pytest.raises(DataflowError) as failed:
        if operation == 'admit':
            allocation.admit(scheduler, 'occurrence', SimpleNamespace(requests={}), None,
                             authority=None, timeout_ms=timeout)
        else:
            allocation.retire(cancelled=False, timeout_ms=timeout)
    assert failed.value.code == 'INVALID_CONTRACT'
    assert not calls


def test_original_grant_roots_profile_and_identity_survive_uncertain_acceptance():
    import hashlib
    import json
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields

    sched, resources, _ = scheduler()
    work = make_work()
    apply = resources.apply
    def lost_reply(context, plan):
        apply(context, plan)
        raise OSError('reply lost after acceptance')
    resources.apply = lost_reply
    with pytest.raises(DataflowError) as pending:
        sched.place(work, prepare=resources.prepare, deadline_ms=1000)
    assert pending.value.code == 'CAPACITY_PENDING'
    lease = sched._pending_apply[1]
    raw = sched.grants[lease.allocation_id]
    grant = json.loads(raw)
    stage = sched._physical.stages[0]
    assert grant['physical_ref'] == artifact_reference_fields(sched._sealed.physical_ref)
    assert grant['resource_profile'] == stage.profile.to_dict()
    assert grant['partition_ids'] == list(stage.partitions)
    assert (lease.grant_ref.digest, lease.grant_ref.size_bytes) == (hashlib.sha256(raw).hexdigest(), len(raw))
    assert 'effective_resources' not in grant
    resources.apply = apply
    resumed = sched.place(work, prepare=resources.prepare, deadline_ms=1000)
    assert resumed == lease and sched.grants[lease.allocation_id] == raw
    assert {w.allocation_id for plan in resources.applied for w in plan.desired_workers} == {lease.allocation_id}


def test_grant_control_limit_rejects_before_staging_or_resource_application():
    sched, resources, _ = scheduler()
    sched._bounds = replace(sched._bounds, max_control_bytes=128)
    with pytest.raises(DataflowError) as rejected:
        prepare(sched, resources)
    assert rejected.value.code == 'BUDGET_EXCEEDED'
    assert not resources.boots and not resources.applied
    assert not sched.grants and not sched.grant_refs and not sched.leases


@pytest.mark.parametrize('change', ['identity', 'split', 'bytes'])
def test_invalid_work_never_enters_ready_queue(change):
    sched, _, work = scheduler()
    if change == 'identity':
        work = replace(work, work_id='f' * 64)
    elif change == 'split':
        work = replace(work, source_split_ids=('f' * 64,))
    else:
        sched._bounds = replace(sched._bounds, max_control_bytes=128)
    with pytest.raises(DataflowError) as failed:
        sched.enqueue(ReadyWork(work=work, resident_bytes=16))
    assert failed.value.code == ('BUDGET_EXCEEDED' if change == 'bytes' else 'FENCED')
    assert not sched._ready and not sched._ready_index


@pytest.mark.parametrize('failure', ['bytes', 'epoch', 'table', 'restore_bytes'])
def test_rejected_assignment_does_not_consume_epoch_or_slot(failure):
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    restore = None
    if failure == 'bytes':
        sched._bounds = replace(sched._bounds, max_control_bytes=128)
    elif failure == 'epoch':
        sched._assignment_epoch = 2**63 - 1
    elif failure == 'table':
        sched._lease_limit = 0
    else:
        sched._bounds = replace(sched._bounds, max_control_bytes=512)
        restore = replace(_ref(), key='x' * 900)
    before = (sched._assignment_epoch, dict(sched._work_assignments), dict(sched._allocation_by_work),
              sched._resident_used, len(resources.applied))
    with pytest.raises(DataflowError) as failed:
        sched.assign_work(lease, work, restore_ref=restore, chunk_frontiers={})
    assert failed.value.code == 'BUDGET_EXCEEDED'
    assert before == (sched._assignment_epoch, sched._work_assignments, sched._allocation_by_work,
                      sched._resident_used, len(resources.applied))


def test_work_retransmission_keeps_original_epoch_and_restore():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, restore_ref=_ref(), chunk_frontiers={})
    assert sched.assign_work(lease, work, restore_ref=_ref(), chunk_frontiers={}) == epoch == 1
    with pytest.raises(DataflowError) as failed:
        sched.assign_work(lease, work, restore_ref=_ref('changed'), chunk_frontiers={})
    assert failed.value.code == 'INVALID_CONTRACT'
    assert sched._assignment_epoch == epoch and sched._resident_used == 16


def test_holder_table_failure_does_not_reserve_another_cohort():
    from test_execution_shares import state, register
    from demiflow.execution.contracts.execution_shares import execution_cohort_id
    authority = state(groups={'group': 2})
    register(authority, declarations=(('node', 2, None, 'group'),), progress={'node': 1}, groups={'group': 1})
    authority._bounds = replace(authority._bounds, max_partitions=1)
    authority.admit_holder('action', 'already', 'boot-already')
    with pytest.raises(DataflowError) as failed:
        authority._admit_work('action', 'new', 'boot-new', (execution_cohort_id(('stage',)),))
    assert failed.value.code == 'BUDGET_EXCEEDED'
    assert not authority._reserved
    assert authority._admitted == {('already', 'boot-already'): 'action'}


def test_pending_only_stage_is_reconciled_then_retires_the_original_allocation():
    sched, resources, _ = scheduler()
    apply = resources.apply
    def lost_reply(context, plan):
        apply(context, plan)
        raise OSError('reply lost after acceptance')
    resources.apply = lost_reply
    with pytest.raises(DataflowError) as failed:
        prepare(sched, resources)
    assert failed.value.code == 'CAPACITY_PENDING'
    pending = sched._pending_apply
    assert pending is not None and not sched.leases
    allocation = pending[1].allocation_id
    resources.apply = apply
    sched.drain('stage-0', deadline_ms=1000)
    assert sched._pending_apply is None and not sched.leases
    assert resources.allocations[allocation]['cleanup'] == 'CONFIRMED'
    assert {worker.allocation_id for plan in resources.applied for worker in plan.desired_workers} == {allocation}
    assert sched._resident_used == 0


def test_failed_drain_stops_new_work_and_preserves_live_slot():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    with pytest.raises(DataflowError, match='unfinished'):
        sched.drain('stage-0', deadline_ms=100)
    with pytest.raises(DataflowError, match='draining'):
        sched.enqueue(ReadyWork(work=work, resident_bytes=16))
    assert sched._work_assignments[lease.allocation_id] == (work, epoch, None)
    assert len(resources.applied) == 1 and sched._resident_used == 16
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    sched.drain('stage-0', deadline_ms=1000)
    assert not sched.leases and not sched._draining_stages


def test_drain_does_not_start_a_sibling_after_common_deadline(monkeypatch):
    from demiflow.execution.scheduler import placement
    sched, resources, _ = scheduler()
    stage = replace(sched._physical.stages[0], replica_target=2, replica_max=2)
    sched._stages[stage.stage_id] = stage
    sched._worker_limit = sched._lease_limit = 2
    first, second = prepare(sched, resources), prepare(sched, resources)
    clock = [10.0]
    monkeypatch.setattr(placement.time, 'monotonic', lambda: clock[0])
    retired = []
    original = sched.retire_worker
    def retire(lease, **kwargs):
        retired.append(lease.allocation_id)
        original(lease, **kwargs)
        clock[0] += 2
    monkeypatch.setattr(sched, 'retire_worker', retire)
    with pytest.raises(DataflowError) as failed:
        sched.drain('stage-0', deadline_ms=1000)
    assert failed.value.code == 'DEADLINE_EXCEEDED'
    assert retired == [first.allocation_id]
    assert second.allocation_id in sched.leases and sched._resident_used == 16


@pytest.mark.parametrize('remaining', [0, -1, True])
def test_release_rejects_invalid_deadline_before_mutation(remaining):
    sched, resources, _ = scheduler()
    lease = prepare(sched, resources)
    with pytest.raises(DataflowError) as failed:
        sched._release_lease(lease.allocation_id, deadline_ms=remaining, reason='test')
    assert failed.value.code == 'INVALID_CONTRACT'
    assert not sched._retirements and len(resources.applied) == 1


def test_memory_consumer_precedes_unrelated_waiter_only_when_it_can_progress():
    from test_execution_shares import state, register, binding, request, returned
    from test_runtime_v3_c import make, sha
    from demiflow.execution.contracts.execution_shares import ExecutionDemand, ExecutionGrant
    from demiflow.execution.contracts.request_shares import ShareWait
    initial = state(groups={'group': 1})
    graph, physical = register(initial,
        declarations=(('producer', 1, None, 'group'), ('unrelated', 1, None, 'group'),
                      ('consumer', 1, None, 'group')), edge_pairs=(('producer', 'consumer'),))
    stages = tuple(replace(physical.stages[0], stage_id=name, occurrences=(node.occurrence_id,),
                           partitions=(name + '-p0',))
                   for name, node in zip(('producer', 'unrelated', 'consumer'), graph.nodes))
    exchange = make('ExchangeSpec', edge_id=graph.edges[0].edge_id, mode='memory_incremental',
                    producer_partitions=('producer-p0',), consumer_partitions=('consumer-p0',))
    physical = replace(physical, stages=stages, exchanges=(exchange,),
                       residency=replace(physical.residency, simultaneous_groups=(('producer', 'consumer'), ('unrelated',))))
    authority = state(groups={'group': 1})
    authority.register_action('action', graph, physical)
    p = binding(authority, holder='p', declarations=('producer',))
    other = binding(authority, holder='o', declarations=('unrelated',))
    consumer = binding(authority, holder='c', declarations=('consumer',))
    grant = request(authority, p, 1, declaration='producer')
    assert request(authority, other, 1, declaration='unrelated') == ShareWait('capacity')
    assert request(authority, consumer, 1, declaration='consumer') == ShareWait('capacity')
    authority.dispatch_authenticated(p, p.occurrences[0], ExecutionDemand(1, 'producer', 1, 'output_blocked', 0))
    returned(authority, p, 2, grant)
    assert request(authority, other, 2, declaration='unrelated') == ShareWait('capacity')
    chosen = request(authority, consumer, 2, declaration='consumer')
    assert isinstance(chosen, ExecutionGrant)
    authority.dispatch_authenticated(consumer, sha('action-consumer'), ExecutionDemand(1, 'consumer', 1, 'input_wait', 0))
    returned(authority, consumer, 3, chosen)
    assert isinstance(request(authority, other, 3, declaration='unrelated'), ExecutionGrant)


@pytest.mark.parametrize('invalid', ['provider', 'revision', 'store', 'isolation', 'source', 'input_store'])
def test_host_hard_constraints_precede_capacity_and_locality(invalid):
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import SourceSplit
    from demiflow.resources.contracts import ResourceProfile
    physical = make_physical()
    stage = replace(physical.stages[0], occurrences=('a' * 64,),
                    profile=ResourceProfile({'cpu_millis': 100, 'memory_bytes': 16},
                                            requirements={'isolation': 'stream'}))
    split = SourceSplit('b' * 64, 'a' * 64, {}, {}, 1, 'original-source')
    physical = replace(physical, stages=(stage,), splits=(split,))
    good = replace(make_host(physical, name='good'),
                   store_domains=(*make_host(physical).store_domains, 'input-store'))
    changes = dict(provider={'provider': 'ray_core'}, revision={'runtime_revision': 'wrong'},
                   store={'store_domains': ()}, isolation={'isolation_capabilities': ()},
                   source={'source_domains': ()}, input_store={'store_domains': make_host(physical).store_domains})
    bad = replace(good, host_id='bad', logical_resources={'cpu_millis': 999999, 'memory_bytes': 1 << 30},
                  **changes[invalid])
    resources = ResourceObservations()
    resources.state.journal = SimpleNamespace(recovery_identity=lambda: {'platform_revision': 'test-runtime'})
    sched = DataflowScheduler(physical, action_id='fixture', resources=resources, sealed=make_sealed(physical), hosts=(bad, good))
    work = make_work()
    if invalid == 'input_store':
        work = ReadyWork(work.stage_id, work.partition_id,
            (replace(_ref(), store_id='input-store'),), work.resident_bytes, work.operation_id)
    assert sched.place_hosts(((stage, work),)) == {work.operation_id: 'good'}
    assert not resources.applied and not sched.leases


def test_source_access_is_not_inherited_by_a_materialized_consumer():
    from demiflow.execution.contracts.dataflow import SourceSplit
    physical = make_physical()
    source = replace(physical.stages[0], occurrences=('a' * 64,))
    consumer = replace(source, stage_id='downstream', occurrences=('c' * 64,), partitions=('q0',))
    physical = replace(physical, stages=(source, consumer),
                       splits=(SourceSplit('b' * 64, 'a' * 64, {}, {}, 1, 'original-source'),))
    host = replace(make_host(physical), source_domains=())
    sched = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=(host,))
    with pytest.raises(DataflowError) as failed:
        sched.place_hosts(((source, make_work()),))
    assert failed.value.code == 'RESOURCE_INFEASIBLE'
    work = make_work(stage_id='downstream', partition_id='q0')
    assert sched.place_hosts(((consumer, work),)) == {work.operation_id: 'local'}


def test_placement_distinguishes_occupied_capacity_from_impossible_demand():
    sched, resources, _ = scheduler()
    first = prepare(sched, resources)
    stage = sched._physical.stages[0]
    with pytest.raises(DataflowError) as failed:
        sched.place_hosts(((stage, make_work()),))
    assert failed.value.code == 'CAPACITY_PENDING' and failed.value.retryable
    with pytest.raises(DataflowError) as impossible:
        sched.place_hosts(((stage, make_work(resident=2048)),))
    assert impossible.value.code == 'RESOURCE_INFEASIBLE' and not impossible.value.retryable
    assert sched._resident_used == 16 and list(sched.leases) == [first.allocation_id]
    assert len(resources.applied) == 1


@pytest.mark.parametrize('broken', ['cpu', 'memory', 'boot', 'running', 'host', 'restore_store'])
def test_reuse_and_assignment_require_current_original_capacity(broken):
    physical = make_physical()
    stage = replace(physical.stages[0], partitions=('p0', 'p1'))
    physical = replace(physical, stages=(stage,))
    resources = ResourceObservations()
    sched = DataflowScheduler(physical, action_id='action', resources=resources,
                              sealed=make_sealed(physical), hosts=(make_host(physical),))
    works = tuple(PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 0, stage.stage_id, p), stage.stage_id, p, (), ()) for p in stage.partitions)
    lease = sched.place(ReadyWork(work=works[0], resident_bytes=16), prepare=resources.prepare, deadline_ms=1000)
    epoch = sched.assign_work(lease, works[0], chunk_frontiers={})
    sched.complete(works[0].work_id, assignment_epoch=epoch, completion_ref=_ref())
    row = resources.allocations[lease.allocation_id]
    restore = None
    if broken in ('cpu', 'memory'):
        row['effective_resources'][{'cpu': 'cpu_millis', 'memory': 'memory_bytes'}[broken]] -= 1
    elif broken == 'boot':
        row['boot_id'] = 'different'
    elif broken == 'running':
        row['phase'] = 'STARTING'
    elif broken == 'host':
        sched._hosts = (replace(sched._hosts[0], store_domains=()),)
    else:
        restore = replace(_ref(), store_id='not-observed')
    with pytest.raises(DataflowError):
        sched.assign_work(lease, works[1], restore_ref=restore, chunk_frontiers={})
    if broken == 'boot':
        with pytest.raises(DataflowError) as conflict:
            sched._reusable_lease(ReadyWork(work=works[1], resident_bytes=16))
        assert conflict.value.code == 'FENCED'
    elif broken != 'restore_store':
        assert sched._reusable_lease(ReadyWork(work=works[1], resident_bytes=16)) is None
    assert sched._assignment_epoch == epoch and not sched._work_assignments
    assert sched._resident_used == 16 and len(resources.applied) == 1


def test_phase_ack_only_compresses_its_current_released_subset():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    for members in ((work.work_id,), ('f' * 64,)):
        with pytest.raises(DataflowError):
            sched.complete_phase(commit_id='a' * 64, completed_work_ids=members)
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    assert sched.released_work_ids == (work.work_id,)
    for members in (('f' * 64,), (work.work_id, work.work_id), ([],)):
        with pytest.raises(DataflowError):
            sched.complete_phase(commit_id='a' * 64, completed_work_ids=members)
        assert sched.released_work_ids == (work.work_id,)
    sched.complete_phase(commit_id='a' * 64, completed_work_ids=(work.work_id,))
    assert sched.released_work_ids == () and sched._resident_used == 16
    with pytest.raises(DataflowError):
        sched.complete_phase(commit_id='a' * 64, completed_work_ids=(work.work_id,))


def test_job_refresh_forwards_the_original_absolute_deadline(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.scheduler import job
    calls = []
    manager = SimpleNamespace(provider=object(),
        state=SimpleNamespace(scope=lambda _: None, read_allocation=lambda *args: {'original': True}),
        reconcile_once=lambda *args: calls.append(('reconcile', args)))
    run = SimpleNamespace(fence='fence')
    allocation = job.JobAllocation(run, 'job-key', manager)
    def observed(provider, scope, key, status, *, deadline):
        calls.append(('observe', deadline, status))
        return 'original-phase'
    monkeypatch.setattr(job, 'observe_job_phase', observed)
    assert allocation.refresh(deadline=1234.5) == 'original-phase'
    assert calls == [('reconcile', ('fence', 1234.5, 1)), ('observe', 1234.5, {'original': True})]
    calls.clear()
    assert allocation.refresh(deadline=1234.5, observe_only=True) == 'original-phase'
    assert calls == [('observe', 1234.5, {'original': True})]


@pytest.mark.parametrize('near_cpu, expected', [(200, 'near'), (150, 'far')])
def test_producer_locality_is_only_a_preference_after_capacity(near_cpu, expected):
    from test_runtime_v3_c import make
    physical = make_physical()
    producer = physical.stages[0]
    consumer = replace(producer, stage_id='consumer', occurrences=('consumer-occurrence',), partitions=('q0',))
    edge = make('ExchangeSpec', mode='finite_sealed', producer_partitions=('p0',), consumer_partitions=('q0',))
    physical = replace(physical, stages=(producer, consumer), exchanges=(edge,))
    hosts = (make_host(physical, name='far', cpu_millis=1000),
             make_host(physical, name='near', cpu_millis=near_cpu))
    resources = ResourceObservations()
    sched = DataflowScheduler(physical, action_id='fixture', resources=resources, sealed=make_sealed(physical), hosts=hosts)
    sched.place(make_work(), prepare=resources.prepare, host_id='near', deadline_ms=1000)
    work = make_work(stage_id='consumer', partition_id='q0')
    assert sched.place_hosts(((consumer, work),)) == {work.operation_id: expected}
    assert len(resources.applied) == 1


def test_host_ties_do_not_depend_on_descriptor_order():
    physical = make_physical()
    work = make_work()
    hosts = tuple(make_host(physical, name=name) for name in ('z', 'a'))
    for candidates in (hosts, hosts[::-1]):
        sched = DataflowScheduler(physical, action_id='fixture', resources=ResourceObservations(), hosts=candidates)
        assert sched.place_hosts(((physical.stages[0], work),)) == {work.operation_id: 'a'}


def test_release_rejects_changed_owner_before_retirement_mutation():
    sched, resources, _ = scheduler()
    lease = prepare(sched, resources)
    resources.state.resource_owner = lambda: ('run-1', 2, 'different-fence')
    with pytest.raises(DataflowError) as failed:
        sched.retire_worker(lease, deadline_ms=1000)
    assert failed.value.code == 'FENCED'
    assert not sched._retirements and len(resources.applied) == 1 and sched._resident_used == 16


def test_combined_work_and_restore_payload_rejection_keeps_original_epoch():
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    restore = _ref()
    work_bytes = len(encode_wire(work, type_name='PartitionWork', bounds=sched._bounds))
    restore_bytes = len(encode_wire(restore, type_name='ArtifactRef', bounds=sched._bounds))
    sched._bounds = replace(sched._bounds, max_control_bytes=max(work_bytes, restore_bytes) + 1)
    with pytest.raises(DataflowError) as failed:
        sched.assign_work(lease, work, restore_ref=restore, chunk_frontiers={})
    assert failed.value.code == 'BUDGET_EXCEEDED'
    assert sched._assignment_epoch == 0 and not sched._work_assignments


def test_idle_reuse_prefers_verified_producer_host_without_new_resources():
    from test_runtime_v3_c import make
    physical = make_physical()
    producer = physical.stages[0]
    consumer = replace(producer, stage_id='consumer', occurrences=('consumer-occurrence',),
                       partitions=('q0', 'q1'), replica_target=2, replica_max=2)
    edge = make('ExchangeSpec', mode='finite_sealed', producer_partitions=('p0',), consumer_partitions=('q0', 'q1'))
    physical = replace(physical, stages=(producer, consumer), exchanges=(edge,))
    resources = ResourceObservations()
    sched = DataflowScheduler(physical, action_id='action', resources=resources, sealed=make_sealed(physical),
                              hosts=(make_host(physical, name='a-far'), make_host(physical, name='z-near')))
    sched.place(make_work(), prepare=resources.prepare, host_id='z-near', deadline_ms=1000)
    far = sched.place(make_work(stage_id='consumer', partition_id='q0'), prepare=resources.prepare,
                       host_id='a-far', deadline_ms=1000)
    near = sched.place(make_work(stage_id='consumer', partition_id='q1'), prepare=resources.prepare,
                        host_id='z-near', deadline_ms=1000)
    work = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 0, 'consumer', 'q0'), 'consumer', 'q0', (), ())
    ready = ReadyWork(work=work, resident_bytes=16)
    assert sched._reusable_lease(ready) == near
    assert sched._reusable_lease(ready, excluded=(near.allocation_id,)) == far
    assert len(resources.applied) == 3 and sched._resident_used == 48


def test_run_share_retirement_preserves_live_grants_until_original_exit():
    from test_execution_shares import state, register, binding, request, returned
    authority = state()
    graph, physical = register(authority)
    owner = binding(authority)
    grant = request(authority, owner, 1, desired=2)
    assert authority.live_holder_count == 1
    with pytest.raises(DataflowError) as pending:
        authority.retire()
    assert pending.value.code == 'CAPACITY_PENDING'
    assert authority.live_holder_count == 1 and authority._grants[grant.grant_id].remaining == 2
    with pytest.raises(DataflowError):
        request(authority, owner, 2)
    with pytest.raises(DataflowError):
        authority.register_action('action', graph, physical)
    returned(authority, owner, 2, grant)
    assert not authority._grants and authority.live_holder_count == 1
    with pytest.raises(DataflowError):
        authority.retire()
    authority.confirm_holder_exit((owner.allocation_id, owner.boot_id))
    assert authority.live_holder_count == 0
    authority.retire()
    authority.retire()
    assert not authority._actions and not authority._reserved
    with pytest.raises(DataflowError):
        authority.register_action('action', graph, physical)


def test_run_share_retirement_does_not_drop_a_boot_before_first_control_message():
    from test_execution_shares import state, register, binding
    authority = state()
    register(authority)
    owner = binding(authority)
    assert not authority._holders and authority.live_holder_count == 1
    with pytest.raises(DataflowError):
        authority.retire()
    assert authority.live_holder_count == 1
    authority.confirm_holder_exit((owner.allocation_id, owner.boot_id))
    authority.retire()
    assert authority.live_holder_count == 0


@pytest.mark.parametrize('action_id', [None, '', True, 'bad action'])
def test_scheduler_requires_original_bounded_action_identity(action_id):
    with pytest.raises(DataflowError) as failed:
        DataflowScheduler(make_physical(), action_id=action_id, resources=ResourceObservations())
    assert failed.value.code == 'INVALID_CONTRACT'


def test_scheduler_action_identity_cannot_be_omitted():
    with pytest.raises(TypeError, match='action_id'):
        DataflowScheduler(make_physical(), resources=ResourceObservations())


def test_memory_release_summaries_compact_without_inventing_a_cut(tmp_path, monkeypatch):
    from test_chunk_work_authority import actual_memory_plan
    from demiflow.execution.contracts.dataflow import ChunkFrontier
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
    from test_module_07_physical_compositions import ObservedResources, actual_binding
    with actual_memory_plan(tmp_path, monkeypatch) as (ex, policy, stage, original):
        resources = ObservedResources()
        resources.state.runtime_revision = ex.services.resources.state.runtime_revision
        sched = DataflowScheduler(ex._physical, action_id=ex._action.action_id, resources=resources,
                                  sealed=ex._sealed, hosts=ex.services.hosts,
                                  source_domains=ex._source_access_domains)
        sched._bounds = replace(sched._bounds, max_pending_events=1)
        allocation = None
        for ordinal in range(3):
            start = replace(original.chunk.start_cursor, offset={'next': ordinal}, next_sequence=ordinal)
            chunk = replace(original.chunk, chunk_ordinal=ordinal, start_cursor=start,
                            end_cursor=replace(start, offset={'next': ordinal + 1}, next_sequence=ordinal + 1))
            work = replace(original, chunk=chunk, work_id=compute_chunk_work_id(ex._action.action_id,
                ex._physical.plan_revision, stage.stage_id, original.partition_id, policy.domain_id, 0, ordinal))
            frontier = ChunkFrontier('demiflow.chunk_frontier.v1', policy.domain_id, 0, ordinal,
                                     (start,), (work,), {}, False, (), 0, (0, ordinal), {})
            lease = sched.place(ReadyWork(work=work, resident_bytes=stage.resident_bytes),
                                prepare=resources.prepare, deadline_ms=1000)
            if allocation is not None:
                assert lease.allocation_id == allocation
            allocation = lease.allocation_id
            binding = actual_binding(sched, resources, lease)
            binding['action_id'] = ex._action.action_id
            sched.confirm_physical_binding(lease, binding, deadline_ms=1000)
            epoch = sched.assign_work(lease, work, chunk_frontiers={policy.domain_id: frontier})
            with pytest.raises(DataflowError):
                sched.retire_memory_releases(work_ids=(work.work_id,))
            digest = f'{ordinal + 1:064x}'
            sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=digest)
            before = (sched._resident_used, sched._cumulative_cost, dict(sched.grants))
            for members in ((work.work_id, 'f' * 64), (work.work_id, work.work_id)):
                with pytest.raises(DataflowError):
                    sched.retire_memory_releases(work_ids=members)
                assert sched.released_work_ids == (work.work_id,)
            sched.retire_memory_releases(work_ids=(work.work_id,))
            assert sched.released_work_ids == ()
            assert before == (sched._resident_used, sched._cumulative_cost, sched.grants)
            assert sched._released_works[allocation] == (work.work_id, epoch, digest)
            sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=digest)
        assert len(resources.applied) == 1 and sched._assignment_epoch == 3


def test_memory_compaction_cannot_replace_a_whole_work_phase_ack():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    with pytest.raises(DataflowError):
        sched.retire_memory_releases(work_ids=(work.work_id,))
    assert sched.released_work_ids == (work.work_id,)
    sched.complete_phase(commit_id='a' * 64, completed_work_ids=(work.work_id,))
    assert sched.released_work_ids == ()


def test_running_without_effective_capacity_retains_original_pending_allocation():
    sched, resources, _ = scheduler()
    apply = resources.apply
    def missing_effective(context, plan):
        reply = apply(context, plan)
        for row in resources.allocations.values():
            row['effective_resources'] = None
        return reply
    resources.apply = missing_effective
    ready = make_work()
    for _ in range(2):
        with pytest.raises(DataflowError) as pending:
            sched.place(ready, prepare=resources.prepare, deadline_ms=1000)
        assert pending.value.code == 'CAPACITY_PENDING' and pending.value.retryable
    assert len(resources.applied) == len(sched.leases) == 1 and sched._resident_used == 16


def test_job_uses_approved_profile_budget_and_rejects_unknown_data_creation():
    from demiflow.execution.contracts.dataflow import FitJobStage, ValueEdge
    from demiflow.resources.contracts import ResourceProfile
    physical = make_physical()
    physical = replace(physical, schema='demiflow.physical_dataflow.v4',
        jobs=(FitJobStage('job', 'f' * 64),),
        value_edges=(ValueEdge('stage-0', 'dataset', 'job', 'training', 'fixed_dataset'),))
    resources = ResourceObservations()
    sched = DataflowScheduler(physical, action_id='action', resources=resources,
                              sealed=make_sealed(physical), hosts=(make_host(physical),))
    budget = {'cpu_millis': 1000, 'memory_bytes': 128, 'max_workers': 1}
    sched.bind_job_capacity(budget, 0)
    profile = ResourceProfile({'cpu_millis': 100, 'memory_bytes': 16})
    host, returned_budget = sched.place_job('f' * 64, profile, 'job-operation', provider=resources.provider)
    assert host == 'local' and returned_budget == budget
    returned_budget['cpu_millis'] = 99999
    assert sched.place_job('f' * 64, profile, 'job-operation', provider=resources.provider)[1] == budget
    with pytest.raises(DataflowError) as over_budget:
        sched.place_job('f' * 64, ResourceProfile({'cpu_millis': 1001, 'memory_bytes': 16}), 'job-operation', provider=resources.provider)
    assert over_budget.value.code == 'RESOURCE_INFEASIBLE'
    apply = resources.apply
    def uncertain_creation(context, plan):
        apply(context, plan)
        raise OSError('original acceptance receipt is lost')
    resources.apply = uncertain_creation
    with pytest.raises(DataflowError):
        prepare(sched, resources)
    assert sched._pending_apply is not None and not sched._resident_by_allocation
    with pytest.raises(DataflowError) as pending_data:
        sched.place_job('f' * 64, profile, 'job-operation', provider=resources.provider)
    assert pending_data.value.code == 'INVALID_CONTRACT' and len(resources.applied) == 1
