"""Original kernel grants fail before an impossible working view is installed."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import OperatorKernel, kernel_working_bytes
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.resources.contracts import ResourceProfile
from test_runtime_v3_k import InputPort, spec
from test_module_09_kernel_work_binding import bound_services as services


def declaration(**config):
    return spec('DropColumnsOp', {'columns': ['removed'], **config},
        inputs=[InputPort('main', 'incremental')],
        profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 65536}))


@pytest.mark.parametrize('costs', [dict(task_load_bytes=65536),
    dict(instance_resident_bytes=65537),
    dict(task_load_bytes=32768, instance_resident_bytes=32768)])
def test_fixed_owners_exhausting_grant_report_resource_failure_before_kernel_start(costs):
    value, original = declaration(**costs), services()
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        OperatorKernel(value, services=original, partition_id='p0')
    # No user function, program read, spill or new service view was needed.
    assert original.store.objects == {}


@pytest.mark.parametrize('value', [True, -1, 2**63, '4096'])
def test_invalid_fixed_quantities_are_contract_errors(value):
    original = declaration(task_load_bytes=value)
    with pytest.raises(DataflowError, match='original memory grant'):
        kernel_working_bytes(original)


def work_services():
    original = services()
    original.work = PartitionWork('demiflow.partition_work.v1', 'b'*64, 'stage', 'p0', (), ())
    original.assignment_epoch = 2
    # This test is only the 09 projection; authority of the incoming assignment
    # belongs to the real service provider and is not simulated here.
    original.assignment = NS(stages=(NS(stage_id='stage'),))
    original.sealed_bounds = original.bounds
    return original


@pytest.mark.parametrize('upper', [16384, 131072])
def test_work_view_borrows_original_ports_and_narrows_one_working_allowance(upper):
    original = work_services()
    original.bounds = replace(original.bounds, max_resident_bytes=upper)
    value = declaration(task_load_bytes=8192, instance_resident_bytes=4096)
    narrowed = DataflowWorkerExecutor._measured_services(value, original)
    assert narrowed.bounds.max_resident_bytes == min(65536-8192-4096, upper)
    assert original.bounds.max_resident_bytes == upper
    for name in ('assignment', 'work', 'store', 'journal', 'programs', 'sealed_bounds'):
        assert getattr(narrowed, name) is getattr(original, name)
    kernel = OperatorKernel(value, services=narrowed, partition_id='p0')
    try:
        kernel.start()
        assert kernel._services is narrowed
    finally:
        kernel.close()


@pytest.mark.parametrize('missing', ['work', 'stage'])
def test_missing_original_work_stage_refuses_projection(missing):
    original = work_services()
    if missing == 'work':
        original.work = None
    else:
        original.assignment = NS(stages=())
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        DataflowWorkerExecutor._measured_services(declaration(), original)
