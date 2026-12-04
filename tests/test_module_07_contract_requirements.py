"""M07's 2026-12-04 contracts; host doubles assert only the consumer boundary."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import ReadyWork, KernelSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.dataflow_publication_budget import (
    PublicationReservation, workspace_bytes, with_publication_workspace, SCHEMA, PHASE_SCHEMA,
)
from demiflow.execution.scheduler.driver_control import bind_run_control, prepare_control_budget
from demiflow.resources.contracts import ResourceProfile
from test_module_07_scheduler_alignment import scheduler, prepare
from test_runtime_v3_e import make_work, make_physical, _ref


def test_cancel_ready_keeps_active_assignment_and_real_exit_responsibility():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    epoch = sched.assign_work(lease, work, chunk_frontiers={})
    sched.enqueue(make_work())
    before = (dict(sched._work_assignments), dict(sched.leases), sched._resident_used,
              sched._cumulative_cost, len(resources.applied))
    sched.cancel_ready()
    sched.cancel_ready()
    assert not sched._ready and not sched._ready_index
    assert before == (sched._work_assignments, sched.leases, sched._resident_used,
                      sched._cumulative_cost, len(resources.applied))
    for call in (lambda: sched.enqueue(make_work()), lambda: sched.choose(now_ms=0)):
        with pytest.raises(DataflowError) as stopped:
            call()
        assert stopped.value.code == 'CANCELLED'
    sched.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    assert sched._resident_used == 16
    sched.retire_worker(lease, deadline_ms=1000)
    assert sched._resident_used == 0


def test_cancel_ready_keeps_uncertain_launch_until_original_drain():
    sched, resources, _ = scheduler()
    apply = resources.apply
    def lost(context, plan):
        apply(context, plan)
        raise OSError('acceptance unknown')
    resources.apply = lost
    with pytest.raises(DataflowError):
        prepare(sched, resources)
    original = sched._pending_apply
    sched.enqueue(make_work())
    sched.cancel_ready()
    assert sched._pending_apply is original and not sched._ready
    assert sched.grants and not sched.physical_exit_confirmed
    resources.apply = apply
    sched.drain('stage-0', deadline_ms=1000)
    assert not sched.leases and sched._pending_apply is None


@pytest.mark.parametrize('observation', ['STALE_UNKNOWN', None])
def test_stale_observation_waits_without_new_allocation_or_assignment(observation):
    sched, resources, work = scheduler()
    request = make_work()
    original_apply = resources.apply
    def apply(context, plan):
        receipt = original_apply(context, plan)
        for row in resources.allocations.values():
            row['observation'] = observation
        return receipt
    resources.apply = apply
    with pytest.raises(DataflowError) as pending:
        sched.place(request, prepare=resources.prepare, deadline_ms=1000)
    assert pending.value.code == 'CAPACITY_PENDING'
    lease, = sched.leases.values()
    assert sched._resident_used == 16 and len(resources.applied) == 1
    with pytest.raises(DataflowError) as refused:
        sched.assign_work(lease, work, chunk_frontiers={})
    assert refused.value.code == 'CAPACITY_PENDING'
    assert sched._assignment_epoch == 0 and not sched._work_assignments
    resources.allocations[lease.allocation_id]['observation'] = 'FRESH'
    assert sched.place(request, prepare=resources.prepare, deadline_ms=1000) == lease
    assert len(resources.applied) == 1
    assert sched.assign_work(lease, work, chunk_frontiers={}) == 1


def test_matching_boot_still_requires_public_provider_proof_and_k3():
    sched, resources, work = scheduler()
    lease = prepare(sched, resources)
    calls = []
    def verify(scope, allocation, boot, observation, *, work_authority):
        calls.append((scope, allocation, boot, work_authority))
        return not work_authority
    resources.provider.verifies_running_observation = verify
    assert sched._matches_running_worker(lease, resources.allocations[lease.allocation_id], work_authority=False)
    with pytest.raises(DataflowError) as denied:
        sched.assign_work(lease, work, chunk_frontiers={})
    assert denied.value.code == 'CAPACITY_PENDING' and sched._assignment_epoch == 0
    assert calls == [(sched.scope_id, lease.allocation_id, lease.boot_id, False),
                     (sched.scope_id, lease.allocation_id, lease.boot_id, True)]
    del resources.provider.verifies_running_observation
    assert not sched._matches_running_worker(lease, resources.allocations[lease.allocation_id], work_authority=False)


def test_absent_boot_needs_provider_birth_proof_but_conflicting_boot_is_fenced():
    sched, resources, _ = scheduler()
    lease = prepare(sched, resources)
    observation = dict(resources.allocations[lease.allocation_id], boot_id=None)
    assert not sched._matches_running_worker(lease, observation, work_authority=True)
    resources.provider.verifies_running_observation = lambda *args, **kwargs: True
    assert sched._matches_running_worker(lease, observation, work_authority=True)
    observation['boot_id'] = 'another-boot'
    with pytest.raises(DataflowError) as conflict:
        sched._matches_running_worker(lease, observation, work_authority=True)
    assert conflict.value.code == 'FENCED'


def test_no_host_revision_or_argv_guess_is_allowed():
    sched, resources, _ = scheduler()
    del resources.state.runtime_revision
    with pytest.raises(DataflowError) as missing:
        prepare(sched, resources)
    assert missing.value.code == 'FENCED' and not resources.applied
    resources.state.runtime_revision = lambda: 'test-runtime'
    del resources.provider.worker_argv
    with pytest.raises(DataflowError) as missing:
        prepare(sched, resources)
    assert missing.value.code == 'UNSUPPORTED_CAPABILITY'
    assert not resources.applied and not resources.boots and not sched.grants


def test_job_gpu_queries_its_original_provider_and_scratch_port(monkeypatch):
    from demiflow.execution.scheduler import job
    from demiflow.execution.hosts import training_provider_io
    from demiflow.execution.contracts.dataflow import FitJobStage, ValueEdge
    sched, data_resources, _ = scheduler()
    sched._physical = replace(sched._physical, schema='demiflow.physical_dataflow.v4',
        jobs=(FitJobStage('job', 'f' * 64),),
        value_edges=(ValueEdge('stage-0', 'dataset', 'job', 'training', 'fixed_dataset'),))
    sched.bind_job_capacity({'cpu_millis': 1000, 'memory_bytes': 128, 'max_workers': 1}, 1)
    def forbidden(*args):
        raise AssertionError('Data provider cannot prove job devices')
    data_resources.provider.device_host_feasible = forbidden
    calls = []
    provider = NS(device_host_feasible=lambda host, profile: calls.append(('device', host)) or True)
    manager = NS(provider=provider, state=NS(scope=lambda _: None,
        open_scope=lambda *args: calls.append(('scope', args))),
        apply=lambda *args: calls.append(('apply', args)))
    def capacity(actual):
        assert actual is manager
        calls.append(('scratch', actual))
        return 64
    monkeypatch.setattr(training_provider_io, 'job_scratch_capacity', capacity, raising=False)
    monkeypatch.setattr(job, 'job_provider_binding', lambda *args: {'provider': 'local'})
    run = NS(attempt=1, fence='fence', ref=NS(run_id='run'), limits={'max_scratch_bytes': 64})
    allocation = job.JobAllocation(run, 'job-key', manager)
    profile = ResourceProfile({'cpu_millis': 100, 'memory_bytes': 16, 'scratch_bytes': 32,
                               'accelerators': [{'type': 'gpu', 'count': 1}]})
    allocation.admit(sched, 'f' * 64, profile, sched._launch_spec(sched._physical.stages[0], 'local'),
                     authority={}, timeout_ms=1000)
    assert [call[0] for call in calls] == ['scratch', 'device', 'scope', 'apply']
    request = calls[-1][1][1].desired_workers[0]
    assert request.profile == profile and not data_resources.applied


def test_control_binding_only_delegates_public_run_port():
    calls = []
    account = object()
    class Run:
        def bind_driver_control_budget(self, **kwargs):
            calls.append(kwargs)
            return account
    assert bind_run_control(Run(), capacity_bytes=100, raw_window_bytes=20, operation_bytes=5) is account
    assert calls == [dict(capacity_bytes=100, raw_window_bytes=20, operation_bytes=5,
                          completion_peak_bytes=0, control_retained_bytes=0)]


def test_actual_thread_data_and_local_gpu_job_keep_separate_static_facts(tmp_path):
    from demiflow.resources.capacity import LocalCapacityPool
    from demiflow.resources.device_pool import DevicePool
    from demiflow.resources.local import LocalResourceProvider
    from demiflow.resources.thread import ThreadResourceProvider
    from demiflow.resources.process_unit import ManagedProcessUnit
    from demiflow.execution.hosts.training_provider_io import job_scratch_capacity
    from demiflow.execution.contracts.dataflow import FitJobStage, ValueEdge
    pool = LocalCapacityPool(tmp_path / 'capacity', capacity={
        'cpu_millis': 1000, 'memory_bytes': 128, 'scratch_bytes': 64})
    devices = DevicePool(tmp_path / 'devices', inventory={'devices': [
        {'device_id': 'gpu-0', 'type': 'gpu', 'memory_bytes': 128}]})
    data_provider = ThreadResourceProvider(pool, tmp_path / 'threads', control=None)
    job_provider = LocalResourceProvider(pool, ManagedProcessUnit(tmp_path / 'jobs'), device_pool=devices)
    sched, resources, _ = scheduler()
    resources.provider = data_provider
    sched._physical = replace(sched._physical, schema='demiflow.physical_dataflow.v4',
        jobs=(FitJobStage('job', 'f' * 64),),
        value_edges=(ValueEdge('stage-0', 'dataset', 'job', 'training', 'fixed_dataset'),))
    sched.bind_job_capacity({'cpu_millis': 1000, 'memory_bytes': 128, 'max_workers': 1}, 1)
    profile = ResourceProfile({'cpu_millis': 100, 'memory_bytes': 16,
                               'accelerators': [{'type': 'gpu', 'count': 1}]})
    assert not data_provider.device_host_feasible('local', profile)
    assert job_scratch_capacity(NS(provider=job_provider)) == 64
    host, _ = sched.place_job('f' * 64, profile, 'gpu-job', provider=job_provider)
    assert host == 'local'
    with pytest.raises(DataflowError) as rejected:
        sched.place_job('f' * 64, profile, 'wrong-provider', provider=data_provider)
    assert rejected.value.code == 'RESOURCE_INFEASIBLE'
    assert pool.snapshot()['charged'] == {'cpu_millis': 0, 'memory_bytes': 0, 'scratch_bytes': 0}


@pytest.mark.parametrize('lane', ['control', 'completion', 'failure', 'ingress', 'operation'])
def test_control_rebind_preserves_all_live_nonoptional_holds(lane):
    args = dict(capacity_bytes=4 << 20, raw_window_bytes=4096, operation_bytes=65536)
    budget = prepare_control_budget(None, **args)
    hold = budget.acquire(('owner', lane), 16, lane=lane)
    before = (budget.capacity_bytes, budget.capacities, budget.usage())
    with pytest.raises(DataflowError) as pending:
        prepare_control_budget(budget, **{**args, 'capacity_bytes': 8 << 20})
    assert pending.value.code == 'CAPACITY_PENDING'
    assert before == (budget.capacity_bytes, budget.capacities, budget.usage())
    assert not hold.released
    hold.release()
    assert prepare_control_budget(budget, **args) is budget


def test_optional_hold_survives_rebind_until_actual_release():
    args = dict(capacity_bytes=4 << 20, raw_window_bytes=4096)
    budget = prepare_control_budget(None, **args)
    hold = budget.acquire(('diagnostic',), 16, lane='optional')
    rebound = prepare_control_budget(budget, **{**args, 'capacity_bytes': 8 << 20})
    assert rebound is budget and rebound.usage()['optional'] == 16 and not hold.released
    hold.release()
    assert rebound.usage()['optional'] == 0


def publication_graph(*, schema=PHASE_SCHEMA, publishing=True, minimum=4 << 20):
    configuration = {'driver_workspace_bytes': 2 << 20}
    if publishing:
        configuration.update(publication_workspace={'schema': schema, 'resident_bytes': 8 << 20},
                             publication_min_bytes=minimum)
    kernel = KernelSpec('TerminalOp', None, configuration, (), 'none', 'pure', 'cpu',
                         ResourceProfile({'cpu_millis': 1, 'memory_bytes': 1}), 1, False)
    graph = NS(nodes=(NS(kind='terminal', occurrence_id='terminal', kernel=kernel),))
    stage = NS(stage_id='publish', occurrences=('terminal',))
    bounds = replace(make_physical().bounds, max_control_bytes=1 << 20, max_resident_bytes=64 << 20)
    return graph, (stage,), bounds


@pytest.mark.parametrize('publishing', [False, True])
@pytest.mark.parametrize('schema', [SCHEMA, PHASE_SCHEMA])
def test_publication_checkpoint_ram_stays_separate_in_every_phase(publishing, schema):
    graph, stages, bounds = publication_graph(publishing=publishing, schema=schema)
    base, checkpoint, selected = 3 << 20, 2 << 20, (6 << 20 if publishing else 0)
    reservation = PublicationReservation(graph, stages, bounds,
        declared=base + checkpoint + selected, checkpoint_workspace_bytes=checkpoint)
    assert (reservation.base, reservation.bytes, reservation.maximum) == (base, selected, base + selected + checkpoint)
    assert reservation.reserved(('publish',)) == base + selected + checkpoint
    assert reservation.reserved((), publishing=True) == base + selected + checkpoint
    inactive = base + checkpoint + (selected if schema == SCHEMA else 0)
    assert reservation.reserved(()) == inactive
    reservation.admit((), 1, inactive + 1)
    with pytest.raises(DataflowError):
        reservation.admit((), 1, inactive)


def test_publication_compile_and_legacy_whole_do_not_invent_checkpoint_proof():
    graph, stages, bounds = publication_graph()
    compiled = PublicationReservation(graph, stages, bounds)
    assert compiled.maximum == 11 << 20 and compiled.checkpoint_workspace_bytes is None
    legacy = PublicationReservation(graph, stages, bounds, declared=compiled.maximum)
    assert legacy.base == 3 << 20 and legacy.bytes == 8 << 20
    assert legacy.checkpoint_workspace_bytes is None
    explicit = PublicationReservation(graph, stages, bounds, declared=compiled.maximum, checkpoint_workspace_bytes=0)
    assert explicit.checkpoint_workspace_bytes == 0
    with pytest.raises(DataflowError):
        PublicationReservation(graph, stages, bounds, declared=compiled.maximum + (2 << 20))


@pytest.mark.parametrize('change', [
    {'publication_workspace': {'schema': PHASE_SCHEMA, 'resident_bytes': True}},
    {'publication_workspace': {'schema': PHASE_SCHEMA, 'resident_bytes': 2**63}},
    {'publication_workspace': {'schema': PHASE_SCHEMA, 'resident_bytes': 16, 'extra': 1}},
    {'publication_workspace': {'schema': 'future', 'resident_bytes': 16}},
    {'publication_min_bytes': True}, {'publication_min_bytes': 0},
    {'publication_min_bytes': 9 << 20},
])
def test_publication_declarations_reject_invalid_shape_range_and_boolean(change):
    graph, _, _ = publication_graph()
    config = dict(graph.nodes[0].kernel.configuration)
    config.update(change)
    with pytest.raises(DataflowError):
        workspace_bytes(config)


@pytest.mark.parametrize('checkpoint', [-1, True, 2**63])
def test_checkpoint_workspace_rejects_invalid_values(checkpoint):
    graph, stages, bounds = publication_graph()
    with pytest.raises(DataflowError):
        PublicationReservation(graph, stages, bounds, declared=11 << 20,
                               checkpoint_workspace_bytes=checkpoint)


def test_shared_publication_selection_keeps_every_occurrence_minimum_and_target():
    graph, stages, bounds = publication_graph()
    first = graph.nodes[0].kernel
    second = replace(first, configuration={'publication_workspace': {'schema': PHASE_SCHEMA,
        'resident_bytes': 4 << 20}, 'publication_min_bytes': 3 << 20})
    graph = NS(nodes=(*graph.nodes, NS(kind='terminal', occurrence_id='second', kernel=second)))
    reservation = PublicationReservation(graph, stages, bounds, declared=11 << 20,
                                         checkpoint_workspace_bytes=2 << 20)
    assert reservation.bytes == 6 << 20
    assert workspace_bytes(with_publication_workspace(first, reservation.bytes).configuration) == 6 << 20
    assert workspace_bytes(with_publication_workspace(second, reservation.bytes).configuration) == 4 << 20
    with pytest.raises(DataflowError):
        PublicationReservation(graph, stages, bounds, declared=7 << 20, checkpoint_workspace_bytes=2 << 20)


def test_unrelated_terminal_does_not_extend_v2_publication_residency():
    graph, stages, bounds = publication_graph()
    ordinary = replace(graph.nodes[0].kernel, configuration={})
    graph = NS(nodes=(*graph.nodes, NS(kind='terminal', occurrence_id='collect', kernel=ordinary)))
    stages = (*stages, NS(stage_id='ordinary', occurrences=('collect',)))
    reservation = PublicationReservation(graph, stages, bounds, declared=11 << 20,
                                         checkpoint_workspace_bytes=2 << 20)
    assert reservation.bytes == 6 << 20 and reservation.base == 3 << 20
    assert reservation.reserved(('ordinary',)) == 5 << 20
    assert reservation.reserved(('publish',)) == 11 << 20
    assert reservation.reserved((), publishing=True) == 11 << 20


def test_real_run_public_binding_is_unique_under_concurrency_and_closed_gate(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    kwargs = dict(capacity_bytes=4 << 20, raw_window_bytes=4096)
    with RunContext.start(tmp_path / 'run') as run:
        with ThreadPoolExecutor(max_workers=4) as pool:
            accounts = list(pool.map(lambda _: bind_run_control(run, **kwargs), range(8)))
        assert all(account is accounts[0] for account in accounts)
        retained = accounts[0].acquire(('diagnostics',), 32, lane='optional')
    with pytest.raises((RecoveryContractError, RuntimeError)):
        bind_run_control(run, **kwargs)
    assert not retained.released
    retained.release()
    assert accounts[0].usage()['optional'] == 0


def test_real_resource_state_runtime_revision_cannot_follow_candidate_hosts(tmp_path):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.hosts.run_state import RunResourceState
    from demiflow.execution.seal.program_identity import platform_identity
    from demiflow.resources.contracts import ResourceError
    with RunContext.start(tmp_path / 'revision') as run:
        state = RunResourceState(run.journal)
        assert state.runtime_revision() == platform_identity()
    with pytest.raises(ResourceError) as fenced:
        state.runtime_revision()
    assert fenced.value.code == 'FENCED'


def test_source_fixture_keeps_original_opening_after_open_and_close_failures(monkeypatch):
    from test_runtime_v3_real_seams import SourceOpenings, _open_reader
    import test_runtime_v3_real_seams as seams
    calls = []
    class Opening:
        reader = chunk_reader = None
        def close(self):
            calls.append('close')
            if len(calls) == 1:
                raise RuntimeError('cleanup still pending')
    original = Opening()
    def fails(*args, register_opening, **kwargs):
        register_opening(original)
        raise RuntimeError('open failed after acquiring handles')
    monkeypatch.setattr(seams, 'open_source_reader', fails)
    owners = SourceOpenings()
    with pytest.raises(RuntimeError, match='open failed'):
        _open_reader(None, None, cursor=None, services=None, owners=owners)
    with pytest.raises(RuntimeError, match='cleanup still pending'):
        owners.close()
    assert owners.pending == [original]
    owners.close()
    assert not owners.pending and calls == ['close', 'close']
