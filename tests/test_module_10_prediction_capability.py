"""Compiler admission queries only prediction implementations that exist."""
from types import SimpleNamespace

from demiflow.data.plan import CallableSpec, MapBatchesOp, MapOp
from demiflow.execution.operator_bindings.passive_facts import prediction_consumer_supported
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_registered_batch_bridge_is_independent_of_output_cardinality():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    operation = MapBatchesOp(CallableSpec(lambda rows: rows), 2, 'default', False, None)
    spec = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert prediction_consumer_supported(spec)
    assert spec.configuration['execution_contract']['output_cardinality'] == 'unknown'


def test_ordinary_row_map_and_structural_lookalikes_do_not_claim_prediction():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    spec = compile_kernel_spec(MapOp(CallableSpec(lambda row: row)), program_ref=None, bounds=bounds)
    assert not prediction_consumer_supported(spec)
    assert not prediction_consumer_supported(SimpleNamespace(kind='MapBatchesOp', configuration={}))
