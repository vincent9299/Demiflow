"""Native external stores keep original identity and conservative capabilities."""
from dataclasses import replace

import pytest

from demiflow.data.plan import CallableSpec, LogicalPlan, MapOp
from demiflow.data.sources import ItemsSource
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for
from demiflow.objects import LocalObjectStore, ReadLocalObject
from demiflow.planning.dataflow_compile import compile_kernel_spec, lower_action
from demiflow.planning.dataflow_configuration import report_configuration_stage
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def reader(root, *, store=None):
    return ReadLocalObject(reference='ref', output='body', root=str(root),
                           max_bytes=1024, store=store, label='reader',
                           relocations=[], layout='sha256_prefix2', error_output=None,
                           concurrency=1, queue_depth=None)


def test_native_store_is_sealed_without_granting_fetch_or_row_local_capability(tmp_path):
    root = tmp_path / 'unopened'
    store = LocalObjectStore(root, store_id='original')
    operation = MapOp(CallableSpec(reader(root, store=store)))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    spec = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    config = spec.configuration
    assert config['external_content_stores'][0]['store_identity'] == store.recovery_identity()
    assert config['material_output'] is True and 'resource_budget' not in config
    assert config['binding_adapter'] == binding_adapter_for('MapOp', 'material_output')
    assert spec.effect == 'replayable_external' and spec.state == 'adapter'
    contract = config['execution_contract']
    assert contract['state_ownership'] == 'semantic_owner' and not contract['row_local']
    ordinary = compile_kernel_spec(MapOp(CallableSpec(reader(root))), program_ref=None, bounds=bounds)
    assert 'external_content_stores' not in ordinary.configuration
    assert ordinary.state == spec.state
    assert not root.exists()


@pytest.mark.parametrize('change', [
    {'material_output': False}, {'binding_adapter': binding_adapter_for('MapOp')},
    {'external_content_stores': []}, {'external_content_stores': [{'provider': 'custom'}]},
])
def test_new_configuration_rejects_malformed_store_or_wrong_material_binding(tmp_path, change):
    root = tmp_path / 'unopened'
    request = CompileAction(kind='run', action_id='preview', source=ItemsSource(({'ref': None},)),
        plan=LogicalPlan((MapOp(CallableSpec(reader(root, store=LocalObjectStore(root)))),)), arguments={})
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    compiled = lower_action(request, bounds=bounds, inputs=CompileInputs())
    node, = (n for n in compiled.graph.nodes if n.kernel.kind == 'MapOp')
    bad = replace(node, kernel=replace(node.kernel, configuration={**thaw_json(node.kernel.configuration), **change}))
    with pytest.raises(DataflowError, match='external_content'):
        report_configuration_stage((bad,), (), action_id='preview', stage='final', edge_count=0)



def test_document_receipt_uses_material_adapter_without_declaring_external_authority():
    from demiflow.collect.document_receipts import ReadDocumentReceipt
    from demiflow.execution.contracts.recovery_contract import RunRef
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    for run_ref in (None, RunRef(directory='/original/run', run_id='original-run')):
        actor = ReadDocumentReceipt(column='receipt', output='document', run_ref=run_ref)
        spec = compile_kernel_spec(MapOp(CallableSpec(actor)), program_ref=None, bounds=bounds)
        config = spec.configuration
        assert config['material_output'] is True
        assert config['binding_adapter'] == binding_adapter_for('MapOp', 'material_output')
        assert spec.effect == 'replayable_external' and spec.state == 'none'
        assert config['execution_contract']['state_ownership'] == 'none'
        assert config['execution_contract']['snapshot_mode'] == 'none'
        assert not config['execution_contract']['row_local']
        assert 'external_content_stores' not in config and 'resource_budget' not in config
        assert config.get('local_read_roots', ()) == (() if run_ref is None else (run_ref.directory,))
