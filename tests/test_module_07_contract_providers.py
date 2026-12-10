"""M07-D09 / PHYSICAL-COMPOSITION, followup contract dated 2026-12-04.

Only the missing 06/08 pure cost ports and host observations are doubles.
04 selection/sealing, 09 inventory, 16 codecs and the 07 scheduler are real.
These are contract tests, never evidence of a real loaded Worker or business IO.
The separate unmodified public-compiler integration case still requires the
actual cost providers. Positive costs below are this fixture's declarations,
not estimates of the missing providers' production memory requirements.
"""
from dataclasses import replace
from types import MappingProxyType

import pytest

from demiflow.execution.contracts.dataflow import ReadyWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.scheduler import driver_control
from demiflow.execution.scheduler.placement import DataflowScheduler
from demiflow.planning.dataflow_place import compile_physical_dataflow
from test_module_04_finite_residency import whole
from test_module_04_completion_admission import source_work
from test_module_07_physical_compositions import ObservedResources, actual_binding, MIB
from test_runtime_v3_e import make_sealed, _ref


def compile_with_contract_costs(monkeypatch, *, missing=None):
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    calls = []

    def loading(graph, stages, *, constants_ref, bounds):
        calls.append(('06', graph, stages, bounds, constants_ref))
        return None if missing == '06' else MappingProxyType({'loading_bytes': 65536})

    def control(graph, stages, *, bounds):
        calls.append(('08', graph, stages, bounds, None))
        return None if missing == '08' else MappingProxyType({'control_bytes': 65536})

    monkeypatch.setattr(plan, 'program_loading_bound', loading, raising=False)
    monkeypatch.setattr(configuration, 'instance_control_requirements', control)
    graph, _, original, hosts, domains = whole()
    # The compiler-only helper expresses CPU in cores. This public host
    # observation double uses 08's cpu_millis units at the identical capacity.
    # The declaration fixture's kernel refs live in its separate test store.
    # The scheduler checks every original root, beyond compiler capacity facts.
    kernel_stores = {ref.store_id for stage in original.stages for ref in stage.kernel_refs}
    hosts = tuple(replace(host, store_domains=tuple(sorted(set(host.store_domains) | kernel_stores)), logical_resources={
        'cpu_millis': 1000 * host.logical_resources['cpu'],
        'memory_bytes': host.logical_resources['memory_bytes']}) for host in hosts)

    def forbidden(*args, **kwargs):
        pytest.fail('Pure compile must not create a second control account')

    with monkeypatch.context() as pure:
        pure.setattr(driver_control, 'ControlBudget', forbidden)
        physical = compile_physical_dataflow(graph, original.sources, original.splits,
            policy=original.policy, bounds=original.bounds, hosts=hosts,
            constants_ref=original.constants_ref, source_domains=domains,
            execution=ExecutionConfig())
    assert calls and {call[0] for call in calls} == {'06', '08'}
    assert all(call[3] == original.bounds for call in calls)
    assert physical.bounds == original.bounds
    assert physical.sources == original.sources and physical.splits == original.splits
    assert [(s.stage_id, s.partitions) for s in physical.stages] == [
        (s.stage_id, s.partitions) for s in original.stages]
    assert physical.control_layout['capacity_bytes'] - physical.control_layout['operation_bytes'] == 32 * MIB
    assert physical.control_layout['completion_peak_bytes'] > 2 * 65536
    assert all(c['fixed_bytes'] > 2 * 65536 for c in physical.physical_compositions.values())
    return graph, physical, hosts, domains


def test_contract_costs_reach_real_sealed_plan_and_original_scheduler_lifecycle(monkeypatch):
    graph, physical, hosts, domains = compile_with_contract_costs(monkeypatch)
    resources = ObservedResources(extra_memory=MIB)
    resources.state.runtime_revision = lambda: hosts[0].runtime_revision
    sealed = make_sealed(physical)
    # The synthetic launch roots belong to this fixture's original local store.
    sealed = replace(sealed, **{name: replace(getattr(sealed, name),
        store_id=physical.constants_ref.store_id) for name in
        ('logical_ref', 'physical_ref', 'code_pin_ref', 'identity_bridge_ref')})
    scheduler = DataflowScheduler(physical, action_id=graph.action_id, resources=resources,
        sealed=sealed, hosts=hosts, source_domains=domains)
    stage, work = source_work(graph, physical)
    ready = ReadyWork(work=work, resident_bytes=stage.resident_bytes)
    resources.fail_once = True
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    pending = scheduler._pending_apply
    grant_bytes = dict(scheduler.grants)
    lease = scheduler.place(ready, prepare=resources.prepare, deadline_ms=1000)
    assert pending is not None and resources.applied[0] is resources.applied[1]
    assert resources.contexts[0] is resources.contexts[1]
    assert scheduler.grants == grant_bytes
    composition = scheduler.composition_for(lease)
    assert composition in physical.physical_compositions.values()
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        scheduler.assign_work(lease, work)
    binding = actual_binding(scheduler, resources, lease)
    binding['action_id'] = graph.action_id
    scheduler.confirm_physical_binding(lease, binding, deadline_ms=1000)
    scheduler.confirm_physical_binding(lease, binding, deadline_ms=1000)
    epoch = scheduler.assign_work(lease, work)
    assert scheduler.assign_work(lease, work) == epoch
    assert scheduler.grants == grant_bytes
    retained = scheduler._resident_used
    assert retained == composition['required_profile']['requests']['memory_bytes'] + MIB
    scheduler.cancel_ready()
    scheduler.complete(work.work_id, assignment_epoch=epoch, completion_ref=_ref('completed'))
    assert scheduler._resident_used == retained
    resources.cleanup = 'PENDING'
    with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
        scheduler.retire_worker(lease, deadline_ms=5)
    assert scheduler._resident_used == retained and scheduler.physical_binding(lease)
    resources.allocations[lease.allocation_id]['cleanup'] = 'CONFIRMED'
    scheduler.retire_worker(lease, deadline_ms=1000)
    assert scheduler._resident_used == 0 and not scheduler.leases


@pytest.mark.parametrize('missing', ['06', '08'])
def test_unknown_contract_cost_never_creates_a_scheduler_or_grant(monkeypatch, missing):
    with pytest.raises(DataflowError, match='complete control/loading proof'):
        compile_with_contract_costs(monkeypatch, missing=missing)
