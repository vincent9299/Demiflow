"""Real 16 values + 07 lifecycle; only the 08 resource observation is simulated.

These are allocation-boundary tests, not evidence of 03/08/09 K3 integration.
"""
from dataclasses import replace
import json

import pytest

from demiflow.execution.contracts import dataflow as dto
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, runtime_scope_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.physical_composition import (
    BINDING_SCHEMA, COMPOSITION_SCHEMA, physical_composition_id,
)
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_e import (ResourceObservations, make_physical, make_host, make_sealed,
                               make_logical_work, _ref)

MIB = 1 << 20


class ObservedResources(ResourceObservations):
    def __init__(self, *, extra_memory=0):
        super().__init__()
        self.extra_memory = extra_memory
        self.fail_once = False
        self.contexts = []
        self.state.read_allocation_identity = lambda scope, allocation: ({
            'spec_hash': identity('original-spec-' + allocation),
            'observation': self.allocations[allocation]} if allocation in self.allocations else None)

    def apply(self, context, plan):
        self.contexts.append(context)
        result = super().apply(context, plan)
        for worker in plan.desired_workers:
            observation = self.allocations[worker.allocation_id]
            observation.update(observation_revision=1)
            observation['effective_resources']['memory_bytes'] += self.extra_memory
        if self.fail_once:
            self.fail_once = False
            raise OSError('apply reply lost after acceptance')
        return result


def fixture(*, shared=True, extra_memory=0, two_hosts=False, source_domains=None):
    original = make_physical()
    bounds = replace(original.bounds, max_resident_bytes=64*MIB, max_control_bytes=8*MIB)
    stages = []
    for i in range(2):
        stage, occurrence, partition = f'stage-{i}', f'occurrence-{i}', f'p{i}'
        layout = dto.Distribution('demiflow.distribution.v1', 'unknown', (partition,), (),
                                  None, None, 'none')
        stages.append(dto.StageSpec(stage, (occurrence,), (partition,),
            ResourceProfile({'cpu_millis': 100, 'memory_bytes': 3*MIB}), 1, 1, 1,
            3*MIB, 1, 1, (_ref('kernel'),), instance_resident_bytes=MIB,
            work_buffer_bytes=2*MIB, output_distributions={occurrence: layout}))
    groups = ([dict(instance_id='same-instance', stage_ids=['stage-0', 'stage-1'], resident_bytes=MIB)]
              if shared else [dict(instance_id=f'instance-{i}', stage_ids=[f'stage-{i}'], resident_bytes=MIB)
                              for i in range(2)])
    memory = (5 if shared else 6)*MIB  # fixed + proven residents + ONE current window.
    value = dict(schema=COMPOSITION_SCHEMA,
        required_profile=ResourceProfile({'cpu_millis': 200, 'memory_bytes': memory}).to_dict(),
        stage_ids=['stage-0', 'stage-1'], resident_groups=groups, fixed_bytes=2*MIB,
        work_window_bytes={'stage-0': 2*MIB, 'stage-1': 2*MIB})
    value['composition_id'] = physical_composition_id(value, bounds=bounds)
    physical = replace(original, schema='demiflow.physical_dataflow.v8', stages=tuple(stages), bounds=bounds,
        residency=dto.ResidencyPlan((('stage-0', 'stage-1'),), 0, 1, 0),
        physical_compositions={value['composition_id']: value})
    resources = ObservedResources(extra_memory=extra_memory)
    hosts = [make_host(physical)]
    if two_hosts:
        hosts.insert(0, replace(hosts[0], host_id='first', logical_resources={'cpu_millis': 16000, 'memory_bytes': 1<<30}))
    if source_domains:
        hosts[-1] = replace(hosts[-1], source_domains=tuple(source_domains.values()))
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources,
        sealed=make_sealed(physical), hosts=hosts, scope_id=runtime_scope_id(physical.plan_id, 1),
        source_domains=source_domains)
    return scheduler, resources, make_logical_work(resident=3*MIB)


def launch(scheduler, resources, work):
    def prepare(lease, stage, *, deadline_ms):
        # 03 stores the very same grant bytes under its actual store key.
        lease = replace(lease, grant_ref=replace(lease.grant_ref, key='actual/' + lease.grant_ref.digest))
        selected = scheduler.composition_for(lease)
        assert selected['stage_ids'] == ('stage-0', 'stage-1')
        return resources.prepare(lease, stage, deadline_ms=deadline_ms)
    return scheduler.place(work, prepare=prepare, deadline_ms=1000)


def actual_binding(scheduler, resources, lease):
    original = resources.allocations[lease.allocation_id]
    run, attempt, fence = resources.state.resource_owner()
    return dict(schema=BINDING_SCHEMA, run_id=run, action_id='fixture', attempt=attempt,
        fence=fence, controller_epoch=attempt, plan_id=scheduler._physical.plan_id,
        plan_revision=scheduler._physical.plan_revision, scope_id=scheduler.scope_id,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id,
        grant_ref=artifact_reference_fields(lease.grant_ref), spec_hash=resources.state.read_allocation_identity(scheduler.scope_id, lease.allocation_id)['spec_hash'],
        observation_revision=original['observation_revision'],
        composition_id=scheduler.composition_for(lease)['composition_id'],
        effective_resources=dict(original['effective_resources']))


def confirm(scheduler, resources, lease):
    value = actual_binding(scheduler, resources, lease)
    scheduler.confirm_physical_binding(lease, value, deadline_ms=1000)
    return value


@pytest.mark.parametrize('shared', [True, False])
def test_original_profile_selection_normalization_and_sequential_reuse(shared):
    scheduler, resources, ready = fixture(shared=shared, extra_memory=MIB)
    lease = launch(scheduler, resources, ready)
    composition = scheduler.composition_for(lease)
    grant = scheduler.grants[lease.allocation_id]
    request, = resources.applied[0].desired_workers
    assert request.profile.to_dict() == dto.thaw_json(composition['required_profile'])
    assert json.loads(grant)['composition_id'] == composition['composition_id']
    assert scheduler.physical_binding(lease) is None
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.assign_work(lease, ready.work)
    value = confirm(scheduler, resources, lease)
    retained = scheduler.physical_binding(lease)
    scheduler.confirm_physical_binding(lease, value, deadline_ms=1000)
    assert scheduler.physical_binding(lease) == retained
    assert retained['effective_resources']['memory_bytes'] == request.profile.requests['memory_bytes'] + MIB
    assert scheduler.grants[lease.allocation_id] == grant  # actual normalization never rewrites the grant.
    epoch = scheduler.assign_work(lease, ready.work)
    next_work = make_logical_work('p1', stage_id='stage-1', resident=3*MIB)
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.place(next_work, prepare=resources.prepare, deadline_ms=1000)
    assert len(resources.applied) == 1
    scheduler.complete(ready.work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    reused = scheduler.place(next_work, prepare=resources.prepare, deadline_ms=1000)
    assert reused == lease
    next_epoch = scheduler.assign_work(reused, next_work.work)
    assert next_epoch > epoch
    assert len(resources.applied) == 1 and scheduler.grants[lease.allocation_id] == grant
    assert scheduler._resident_used == (6 if shared else 7)*MIB
    scheduler.complete(next_work.work.work_id, assignment_epoch=next_epoch, completion_ref=_ref('next'))
    resources.cleanup = 'PENDING'
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        scheduler.retire_worker(lease, deadline_ms=5)
    assert scheduler.physical_binding(lease) == retained and scheduler._resident_used > 0
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    scheduler.retire_worker(lease, deadline_ms=1000)
    assert scheduler._resident_used == 0 and not scheduler._physical_bindings
    assert not scheduler._composition_by_allocation


@pytest.mark.parametrize('field,value', [
    ('boot_id', 'other-boot'), ('composition_id', identity('other-composition')),
    ('spec_hash', identity('other-spec')), ('fence', 'other-fence'), ('scope_id', 'other-scope'),
    ('allocation_id', 'other-allocation'), ('action_id', 'other-action'),
])
def test_binding_conflict_keeps_original_physical_responsibility(field, value):
    scheduler, resources, ready = fixture()
    lease = launch(scheduler, resources, ready)
    binding = actual_binding(scheduler, resources, lease)
    binding[field] = value
    with pytest.raises(DataflowError, match='FENCED'):
        scheduler.confirm_physical_binding(lease, binding, deadline_ms=1000)
    assert scheduler.physical_binding(lease) is None
    assert scheduler._resident_used == 5*MIB and len(resources.applied) == 1
    confirm(scheduler, resources, lease)
    assert scheduler.assign_work(lease, ready.work) == 1


def test_changed_actual_binding_cannot_replace_original_without_retirement():
    scheduler, resources, ready = fixture()
    lease = launch(scheduler, resources, ready)
    original = confirm(scheduler, resources, lease)
    resources.allocations[lease.allocation_id]['observation_revision'] += 1
    changed = actual_binding(scheduler, resources, lease)
    with pytest.raises(DataflowError, match='FENCED'):
        scheduler.confirm_physical_binding(lease, changed, deadline_ms=1000)
    scheduler.confirm_physical_binding(lease, original, deadline_ms=1000)
    assert scheduler.physical_binding(lease)['observation_revision'] == 1


def test_unknown_launch_retries_same_operation_profile_composition_and_grant():
    scheduler, resources, ready = fixture()
    resources.fail_once = True
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        launch(scheduler, resources, ready)
    pending = scheduler._pending_apply
    grants = dict(scheduler.grants)
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.place(make_logical_work('p1', stage_id='stage-1', resident=3*MIB),
                        prepare=resources.prepare, deadline_ms=1000)
    assert scheduler._pending_apply is pending
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert resources.applied[0] is resources.applied[1]
    assert resources.contexts[0] is resources.contexts[1]
    assert scheduler.grants == grants
    confirm(scheduler, resources, lease)
    scheduler.assign_work(lease, ready.work)


@pytest.mark.parametrize('kind', ['one_byte_short', 'stale', 'old_revision', 'missing'])
def test_unconfirmed_actual_observation_never_opens_work(kind):
    scheduler, resources, ready = fixture()
    lease = launch(scheduler, resources, ready)
    value = actual_binding(scheduler, resources, lease)
    observation = resources.allocations[lease.allocation_id]
    if kind == 'one_byte_short':
        observation['effective_resources']['memory_bytes'] -= 1
        value['effective_resources'] = dict(observation['effective_resources'])
    elif kind == 'stale':
        observation['observation'] = 'STALE'
    elif kind == 'old_revision':
        value['observation_revision'] += 1
    else:
        value = None
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.confirm_physical_binding(lease, value, deadline_ms=1000)
    assert scheduler.physical_binding(lease) is None
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.assign_work(lease, ready.work)
    assert scheduler._resident_used == 5*MIB and len(resources.applied) == 1


def test_placement_identifies_runtime_drift_without_granting_a_foreign_worker():
    scheduler, resources, ready = fixture(two_hosts=True)
    pending = ((scheduler._stages['stage-0'], ready),)
    resources.state.runtime_revision = lambda: 'original-build'
    with pytest.raises(DataflowError, match='original runtime revision original-build') as error:
        scheduler.place_hosts(pending)
    assert error.value.code == 'CODE_MISMATCH' and not resources.applied
    first, second = scheduler._hosts
    scheduler._hosts = (first, replace(second, runtime_revision='original-build'))
    assert scheduler.place_hosts(pending) == {ready.operation_id: second.host_id}


def test_all_composition_members_require_verified_source_host_before_request():
    scheduler, resources, ready = fixture(two_hosts=True, source_domains={'occurrence-1': 'second-source'})
    hosts = scheduler.place_hosts(((scheduler._stages['stage-0'], ready),))
    assert hosts == {ready.operation_id: 'local'}
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert lease.host_id == 'local'
    resources.allocations[lease.allocation_id]['observation_revision'] = 1
    confirm(scheduler, resources, lease)
    scheduler._hosts = tuple(replace(host, source_domains=()) for host in scheduler._hosts)
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        scheduler.assign_work(lease, ready.work)


def test_normalization_over_host_capacity_retains_original_allocation():
    scheduler, resources, ready = fixture(extra_memory=MIB)
    scheduler._hosts = (replace(scheduler._hosts[0], logical_resources={
        'cpu_millis': 8000, 'memory_bytes': 6*MIB-1}),)
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        launch(scheduler, resources, ready)
    assert len(scheduler.leases) == 1 and scheduler._resident_used == 6*MIB
    lease, = scheduler.leases.values()
    scheduler.retire_worker(lease, deadline_ms=1000)
    assert scheduler._resident_used == 0


def test_renewal_extends_only_original_expiry_and_keeps_binding_and_request():
    scheduler, resources, ready = fixture()
    lease = launch(scheduler, resources, ready)
    original = confirm(scheduler, resources, lease)
    grant, request = scheduler.grants[lease.allocation_id], resources.applied[0]
    # 03 installs this only after 08's original renewal receipt; no new profile.
    renewed = replace(lease, expires_at_ms=lease.expires_at_ms + 1000)
    scheduler.leases[lease.allocation_id] = renewed
    scheduler.confirm_physical_binding(renewed, original, deadline_ms=1000)
    assert scheduler.physical_binding(renewed) == scheduler.physical_binding(lease)
    assert scheduler.grants[lease.allocation_id] == grant
    assert resources.applied == [request]
    assert scheduler.assign_work(renewed, ready.work) == 1


def test_actual_host_binding_projection_is_consumed_with_the_original_revision():
    from demiflow.execution.hosts.endpoints import LocalHostEndpoint
    from demiflow.execution.hosts.physical_binding import original_grant, bind_observation, retire_binding
    from demiflow.execution.scheduler.driver_control import prepare_control_budget
    from types import SimpleNamespace as NS
    scheduler, resources, ready = fixture(extra_memory=MIB)
    lease = launch(scheduler, resources, ready)
    assignment = dto.WorkerAssignment(schema='demiflow.dataflow_assignment.v3',
        run_id='run-1', action_id='fixture', attempt=1, fence='fence-1',
        plan_id=scheduler._physical.plan_id, plan_revision=scheduler._physical.plan_revision,
        lease=lease, sealed=scheduler._sealed, stages=scheduler._physical.stages,
        inputs=(), outputs=(), source_splits=(), restore_refs=(), bounds=scheduler._bounds)
    # Only the physical observation boundary is simulated. The 08 production
    # projection, public endpoint property and 16 frozen carrier are real.
    endpoint = object.__new__(LocalHostEndpoint)
    endpoint._scope_id, endpoint._allocation_id, endpoint._boot_id = scheduler.scope_id, lease.allocation_id, lease.boot_id
    endpoint._original_grant = endpoint._physical_binding = None
    budget = prepare_control_budget(None, capacity_bytes=8*MIB, raw_window_bytes=65540)
    endpoint._control_residency = NS(acquire=lambda size, lane: budget.acquire(
        ('original-binding', lease.allocation_id), size, lane=lane))
    raw = scheduler.grants[lease.allocation_id]
    grant = json.loads(raw)
    original_grant(endpoint, assignment, grant, raw)
    original = resources.state.read_allocation_identity(scheduler.scope_id, lease.allocation_id)
    bind_observation(endpoint, assignment, original, grant['resource_profile'])
    scheduler.confirm_physical_binding(lease, endpoint.physical_binding, deadline_ms=1000)
    resources.allocations[lease.allocation_id]['observation_revision'] += 1
    bind_observation(endpoint, assignment, original, grant['resource_profile'])
    scheduler.confirm_physical_binding(lease, endpoint.physical_binding, deadline_ms=1000)
    assert endpoint.physical_binding['observation_revision'] == 1
    assert scheduler.physical_binding(lease) == endpoint.physical_binding
    epoch = scheduler.assign_work(lease, ready.work)
    assert epoch == 1 and raw == scheduler.grants[lease.allocation_id]
    held = endpoint._binding_hold
    assert not held.released and budget.usage()['control'] == held.size
    scheduler.complete(ready.work.work_id, assignment_epoch=epoch, completion_ref=_ref())
    assert not held.released
    scheduler.retire_worker(lease, deadline_ms=1000)
    retire_binding(endpoint)
    assert held.released and budget.usage()['control'] == 0


def test_changed_staged_grant_is_rejected_before_resource_apply():
    scheduler, resources, ready = fixture()
    def changed(lease, stage, *, deadline_ms):
        return replace(lease, grant_ref=replace(lease.grant_ref, digest=identity('changed-grant')))
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        scheduler.place(ready, prepare=changed, deadline_ms=1000)
    assert not resources.applied and not scheduler.grants and not scheduler._composition_by_allocation


def test_actual_binding_cannot_name_another_stored_grant():
    scheduler, resources, ready = fixture()
    lease = launch(scheduler, resources, ready)
    value = actual_binding(scheduler, resources, lease)
    value['grant_ref']['key'] = 'another-stored-grant'
    with pytest.raises(DataflowError, match='FENCED'):
        scheduler.confirm_physical_binding(lease, value, deadline_ms=1000)
    assert scheduler.physical_binding(lease) is None


@pytest.mark.parametrize('resource', ['cpu_millis', 'scratch_bytes', 'accelerators', 'custom'])
def test_actual_binding_requires_every_original_resource_dimension(resource):
    scheduler, resources, ready = fixture()
    value = dto.thaw_json(next(iter(scheduler._physical.physical_compositions.values())))
    value['required_profile']['requests'].update(scratch_bytes=32,
        accelerators=[{'type': 'gpu', 'count': 2}], custom={'tokens': {'unit': 'slots', 'amount': 2}})
    value.pop('composition_id')
    value['composition_id'] = physical_composition_id(value, bounds=scheduler._bounds)
    physical = replace(scheduler._physical, physical_compositions={value['composition_id']: value})
    host = replace(scheduler._hosts[0], logical_resources={**scheduler._hosts[0].logical_resources, 'gpu': 2})
    resources.provider.device_host_feasible = lambda host, profile: True
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources,
        sealed=make_sealed(physical), hosts=(host,), scope_id=runtime_scope_id(physical.plan_id, 1))
    lease = launch(scheduler, resources, ready)
    binding = confirm(scheduler, resources, lease)
    assert scheduler.physical_binding(lease)['effective_resources']['accelerators'][0]['count'] == 2
    actual = resources.allocations[lease.allocation_id]['effective_resources']
    if resource == 'accelerators':
        actual[resource][0]['count'] -= 1
    elif resource == 'custom':
        actual[resource]['tokens']['amount'] -= 1
    else:
        actual[resource] -= 1
    with pytest.raises(DataflowError, match='CAPACITY_PENDING|FENCED'):
        scheduler.assign_work(lease, ready.work)
    assert scheduler._resident_used == 5*MIB


def test_another_sealed_alternative_can_fit_remaining_host_capacity():
    scheduler, resources, ready = fixture()
    source = dto.thaw_json(next(iter(scheduler._physical.physical_compositions.values())))
    values = {}
    for stage, cpu, memory in [('stage-0', 4000, 5*MIB), ('stage-0', 1000, 6*MIB), ('stage-1', 6000, 5*MIB)]:
        value = dict(source, stage_ids=[stage], resident_groups=[dict(instance_id=stage, stage_ids=[stage], resident_bytes=MIB)],
            work_window_bytes={stage: 2*MIB},
            required_profile=ResourceProfile({'cpu_millis': cpu, 'memory_bytes': memory}).to_dict())
        value.pop('composition_id')
        value['composition_id'] = physical_composition_id(value, bounds=scheduler._bounds)
        values[value['composition_id']] = value
    physical = replace(scheduler._physical, physical_compositions=values)
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources,
        sealed=make_sealed(physical), hosts=scheduler._hosts, scope_id=runtime_scope_id(physical.plan_id, 1))
    occupied = make_logical_work('p1', stage_id='stage-1', resident=3*MIB)
    first = scheduler.place(occupied, prepare=resources.prepare, deadline_ms=1000)
    assert scheduler.composition_for(first)['required_profile']['requests']['cpu_millis'] == 6000
    assert scheduler.place_hosts(((physical.stages[0], ready),)) == {ready.operation_id: 'local'}
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert scheduler.composition_for(lease)['required_profile']['requests']['cpu_millis'] == 1000
    assert scheduler._resident_used == 11*MIB
    assert len(resources.applied) == 2



def test_current_native_execution_cannot_fall_back_to_an_unproved_stage_grant():
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
    scheduler, resources, ready = fixture()
    physical = replace(scheduler._physical, native_call_schema=NATIVE_WORK_SCOPE_SCHEMA,
                       physical_compositions=None)
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources,
        sealed=make_sealed(physical), hosts=scheduler._hosts)
    with pytest.raises(DataflowError, match='INCOMPATIBLE_HISTORY'):
        scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert not scheduler.grants and not scheduler.leases and not resources.applied


def test_current_native_execution_requires_sealed_control_layout_before_any_grant():
    from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
    scheduler, resources, ready = fixture()
    physical = replace(scheduler._physical, native_call_schema=NATIVE_WORK_SCOPE_SCHEMA)
    scheduler = DataflowScheduler(physical, action_id='fixture', resources=resources,
        sealed=make_sealed(physical), hosts=scheduler._hosts)
    with pytest.raises(DataflowError, match='original sealed control layout'):
        scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert not scheduler.grants and not scheduler.leases and not resources.applied
