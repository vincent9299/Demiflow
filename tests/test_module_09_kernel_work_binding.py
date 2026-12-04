"""Kernel and shared actor construction require the existing current work view."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel
from demiflow.execution.kernels.shared import shared_actors
from test_runtime_v3_k import services, spec


def bound_services(**kwargs):
    value = services(**kwargs)
    value.work = PartitionWork('demiflow.partition_work.v1', 'a'*64, 'stage', 'p0', (), ())
    value.assignment_epoch = 1
    from demiflow.execution.contracts.dataflow_kinds import kind_records
    from test_runtime_v3_k import rid
    value.assignment = NS(stages=(NS(stage_id='stage', partitions=('p0',),
        occurrences=tuple(rid('occ-'+kind) for kind in kind_records()),
        kernel_spill_bytes=None, work_buffer_bytes=value.bounds.max_resident_bytes,
        resident_bytes=value.bounds.max_resident_bytes,
        profile=NS(requests={'memory_bytes':value.bounds.max_resident_bytes})),))
    return value


@pytest.mark.parametrize('work,partition', [(None, 'p0'), (NS(partition_id='p0'), 'p0'),
    (PartitionWork('demiflow.partition_work.v1', 'a'*64, 'stage', 'p0', (), ()), 'p1')])
def test_kernel_rejects_unbound_or_cross_partition_before_constructing_any_state(work, partition, monkeypatch):
    svc = services()
    svc.work = work
    monkeypatch.setattr('demiflow.execution.operator_bindings.work.resolve_operator_adapter',
                        lambda *args: pytest.fail('work must be authenticated before adapter construction'))
    with pytest.raises(DataflowError, match='original bound work and partition'):
        OperatorKernel(spec('MapOp'), services=svc, partition_id=partition)


@pytest.mark.parametrize('change', ['work', 'epoch', 'missing'])
def test_finite_services_cannot_change_the_same_kernel_work_authority(change):
    svc, finite = bound_services(), bound_services()
    if change == 'work':
        finite.work = replace(svc.work, work_id='b'*64)
    elif change == 'epoch':
        finite.assignment_epoch += 1
    else:
        finite.work = None
    with pytest.raises(DataflowError, match='Finite services differ'):
        OperatorKernel(spec('RepartitionOp'), services=svc, partition_id='p0', finite_services=finite)


def test_same_work_services_build_a_passive_kernel_and_original_ports():
    from test_runtime_v3_k import InputPort
    svc, finite = bound_services(), bound_services()
    kernel = OperatorKernel(spec('RepartitionOp', inputs=[InputPort('main', 'finite_complete')]),
        services=svc, partition_id='p0', finite_services=finite)
    assert kernel._services.work is svc.work and not kernel._started and kernel._instance is None
    assert set(kernel._ports) == {'main'}
    kernel.close()


def assignment():
    return NS(lease=NS(partition_ids=('p0', 'p1'), stage_id='stage'),
              stages=(NS(stage_id='stage', occurrences=('node',), partitions=('p0', 'p1')),))


def test_shared_actors_no_longer_infer_a_work_from_single_partition_lease():
    single = assignment()
    single.lease.partition_ids = ('p0',)
    with pytest.raises(TypeError, match='work'):
        shared_actors({}, {}, single)
    with pytest.raises(DataflowError, match='original work and sealed composition'):
        shared_actors({}, {}, single, work=None)


@pytest.mark.parametrize('change', ['stage', 'partition', 'specs'])
def test_shared_actors_reject_cross_work_scope_before_program_loading(change):
    work = bound_services().work
    specs = {}
    if change == 'stage':
        work = replace(work, stage_id='foreign')
    elif change == 'partition':
        work = replace(work, partition_id='foreign')
    else:
        specs = {'foreign': object()}
    with pytest.raises(DataflowError, match='original work|sealed work stage'):
        shared_actors(specs, {}, assignment(), work=work)
    assert shared_actors({}, {}, assignment(), work=bound_services().work) == {}


def test_shared_actor_lease_cannot_extend_the_original_sealed_stage_partitions():
    value = assignment()
    value.stages[0].partitions = ('p1',)
    with pytest.raises(DataflowError, match='sealed work stage'):
        shared_actors({}, {}, value, work=bound_services().work)


def test_shared_actor_uses_current_allowed_stage_not_physical_birth_stage():
    value=assignment()
    value.stages += (NS(stage_id='next', occurrences=('other',), partitions=('next-partition',)),)
    work=replace(bound_services().work, stage_id='next', partition_id='next-partition')
    assert shared_actors({}, {}, value, work=work)=={}
