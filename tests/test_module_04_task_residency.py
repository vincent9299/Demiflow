"""Task grouping must retain the selected kernel's original instance grant."""
import pytest
from dataclasses import replace

from demiflow import RequestClient
from demiflow.data.native_options import NativeOptions
from demiflow.data.plan import CallableSpec, LogicalPlan, MapBatchesOp, MapOp
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import compile_kernel_spec, lower_action
from demiflow.planning.dataflow_policy import resolve_runtime_policy


async def fetch(row, *, client):
    raise AssertionError('Compilation must never execute this callable')


@pytest.mark.parametrize('operation_type', [MapOp, MapBatchesOp])
def test_task_capture_retains_explicit_request_instance_memory(operation_type):
    operation = operation_type(CallableSpec(fetch, call_kwargs={'client': RequestClient('policy')}))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    selected = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert selected.configuration['instance_resident_bytes'] > 0
    request = CompileAction(kind='run', source=ItemsSource(({'url': 'unused'},)),
                            plan=LogicalPlan((operation,)), arguments={}, action_id='task-residency')
    graph = lower_action(request, bounds=bounds, inputs=CompileInputs()).graph
    captured = next(node.kernel for node in graph.nodes if node.kernel.kind == operation_type.__name__)
    assert ('task_group' in captured.configuration) is (operation_type is MapOp)
    assert captured.profile == selected.profile


def test_instance_memory_stays_inside_explicit_worker_memory():
    grant = 200 * 1024**2
    operation = MapOp(CallableSpec(fetch, call_kwargs={'client': RequestClient('policy')}),
                      native_options=NativeOptions('ray', worker_resources={'memory_bytes': grant}))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    kernel = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert kernel.profile.requests['memory_bytes'] == grant


def test_explicit_worker_memory_must_fit_both_payload_and_instance():
    operation = MapOp(CallableSpec(fetch, call_kwargs={'client': RequestClient('policy')}),
                      native_options=NativeOptions('ray', worker_resources={'memory_bytes': 64 * 1024**2}))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    with pytest.raises(DataflowError, match='working set'):
        compile_kernel_spec(operation, program_ref=None, bounds=bounds)


@pytest.mark.parametrize('explicit', [False, True])
def test_fixed_request_instance_cannot_exceed_the_original_run_memory(explicit):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    bounds = replace(bounds, max_resident_bytes=4096, max_batch_bytes=16,
                     max_row_bytes=16, max_state_bytes=128)
    native = NativeOptions('ray', worker_resources={'memory_bytes': 1 << 20}) if explicit else None
    operation = MapOp(CallableSpec(fetch, call_kwargs={'client': RequestClient('policy')}),
                      native_options=native)
    with pytest.raises(DataflowError, match='fixed residency'):
        compile_kernel_spec(operation, program_ref=None, bounds=bounds)
