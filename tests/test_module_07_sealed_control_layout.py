"""Actual 16 sealed control DTO/codec consumed by the 07 budget gate.

Resource observations use the existing explicit boundary double. These tests
do not stand in for 04 proof production or real 03/08/09 business execution.
"""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, compute_physical_digest
from demiflow.execution.contracts.dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.scheduler.driver_control import control_base_capacity, control_budget_layout
from demiflow.execution.scheduler.placement import DataflowScheduler
from test_module_07_physical_compositions import fixture, launch, confirm, MIB
from test_runtime_v3_e import make_sealed


def sealed_layout_fixture():
    original, resources, ready = fixture()
    physical = original._physical
    args = dict(capacity_bytes=control_base_capacity(physical.bounds), raw_window_bytes=65540,
        operation_bytes=0, completion_peak_bytes=4*MIB, control_retained_bytes=MIB)
    layout = dict(schema='demiflow.control_budget_layout.v2', **args)
    layout.update(control_budget_layout(**args))
    physical = replace(physical, schema='demiflow.physical_dataflow.v9',
        native_call_schema=NATIVE_WORK_SCOPE_SCHEMA, control_layout=layout,
        residency=replace(physical.residency, control_reserved_bytes=args['capacity_bytes']))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    return physical, resources, ready, original._hosts


def test_actual_closed_layout_roundtrip_and_original_composition_admission():
    physical, resources, ready, hosts = sealed_layout_fixture()
    raw = encode_wire(physical, type_name='PhysicalDataflow', bounds=physical.bounds)
    decoded = decode_wire(raw, type_name='PhysicalDataflow', bounds=physical.bounds)
    assert decoded == physical and decoded.plan_id == compute_physical_digest(decoded)
    with pytest.raises(TypeError):
        decoded.control_layout['completion_bytes'] = 1
    scheduler = DataflowScheduler(decoded, action_id='fixture', resources=resources,
        sealed=make_sealed(decoded), hosts=hosts)
    lease = launch(scheduler, resources, ready)
    confirm(scheduler, resources, lease)
    epoch = scheduler.assign_work(lease, ready.work)
    assert epoch > 0 and scheduler.assign_work(lease, ready.work) == epoch
    assert len(resources.applied) == 1


@pytest.mark.parametrize('field,delta', [
    ('capacity_bytes', 1), ('operation_bytes', 1), ('raw_window_bytes', 1),
    ('completion_bytes', 1), ('failure_bytes', 1), ('ingress_bytes', 1),
    ('optional_bytes', 1), ('completion_peak_bytes', -1),
])
def test_closed_but_differently_partitioned_layout_is_rejected_before_resource_application(field, delta):
    physical, resources, _, hosts = sealed_layout_fixture()
    layout = thaw_json(physical.control_layout)
    layout[field] += delta
    changed = replace(physical, control_layout=layout)
    assert compute_physical_digest(changed) != physical.plan_id
    # 16 admits the closed finite value; 07 must still check the unique formula.
    with pytest.raises(DataflowError, match='Sealed control layout differs'):
        DataflowScheduler(changed, action_id='fixture', resources=resources,
            sealed=make_sealed(changed), hosts=hosts)
    assert not resources.applied


def test_real_driver_binds_the_sealed_layout_on_the_recovered_run_account(tmp_path):
    from types import SimpleNamespace as NS
    from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig
    from demiflow.execution.action_driver.control_residency import bind_control_budget
    from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
    physical, _, _, _ = sealed_layout_fixture()
    # This component has no publication or operation workspace. Its real
    # reservation interpreter must still preserve the sealed C, not H/S.
    reservation = PublicationReservation(NS(nodes=()), physical.stages, physical.bounds,
        declared=physical.residency.control_reserved_bytes, checkpoint_workspace_bytes=0)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig()) as run:
        account = bind_control_budget(run, physical=physical,
            actual_execution=run.execution, reservation=reservation)
        layout = physical.control_layout
        assert account.capacity_bytes == reservation.base == layout['capacity_bytes']
        assert account.capacities['completion'] == layout['completion_peak_bytes'] + 2*(64<<10)
        hold = account.acquire(('original-work',), layout['completion_bytes'], lane='completion')
        assert hold is not None
        usage = account.usage()
        assert bind_control_budget(run, physical=physical,
            actual_execution=run.execution, reservation=reservation) is account
        assert account.usage() == usage
        changed = dict(layout)
        changed['capacity_bytes'] += 1
        changed['control_retained_bytes'] += 1
        from demiflow.execution.scheduler.driver_control import prepare_control_budget
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            prepare_control_budget(account, **{name: changed[name] for name in (
                'capacity_bytes', 'raw_window_bytes', 'operation_bytes',
                'completion_peak_bytes', 'control_retained_bytes')})
        assert not hold.released
        hold.release()
        assert bind_control_budget(run, physical=physical,
            actual_execution=replace(run.execution, worker_mode='thread'), reservation=reservation) is account
        assert account.capacities['ingress'] == layout['ingress_bytes']
