"""Model lowering consumes normalized facts and keeps the original program."""
import pytest


@pytest.mark.parametrize('case,kind', [
    ('map_prompt', 'prompt'), ('map_prompt_routed', 'prompt'),
    ('map_prompt_service', 'prompt'), ('map_embeddings', 'embedding'),
    ('map_embeddings_service', 'embedding'), ('agentmap_async', 'agent'),
])
def test_actual_domain_projection_reaches_unique_kernel(tmp_path, case, kind):
    from compile_contract_corpus import Context, CASES, BOUNDS
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    from demiflow.execution.contracts.dataflow import thaw_json
    built = CASES[case](Context(tmp_path))
    dataset = built['dataset']
    plan, bounds = dataset._plan, BOUNDS[built.get('bounds', 'default')]()
    request = CompileAction(kind=built['kind'], source=dataset._source, plan=plan,
                            arguments=built['arguments'], action_id='model-projection')
    compiled = lower_action(request, bounds=bounds, inputs=CompileInputs())
    node, = (node for node in compiled.graph.nodes if node.kernel.kind == kind)
    facts = describe_operator(plan.operations[-1], bounds=bounds)
    definition = facts['model_definition']
    config = thaw_json(node.kernel.configuration)
    assert all(config[key] == value for key, value in definition['configuration'].items())
    assert node.kernel.state == definition['state']
    assert config['node_id'] and config['execution_contract']['lifecycle'] == facts['lifecycle']
    declaration, = (item for item in compiled.declarations if item.occurrence_id == node.occurrence_id)
    assert declaration.callable_spec is not None
    if config.get('managed_http_devices'):
        assert node.kernel.profile.requests['accelerators'][0]['count'] == len(config['managed_http_devices']['indices'])


def test_projection_unknown_native_bytes_cannot_replace_original_udf_grant():
    from demiflow.data.plan import CallableSpec, MapOp
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    from demiflow.planning.dataflow_budget import default_profile
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    def call(row):
        return row
    operation = MapOp(CallableSpec(call))
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    facts = describe_operator(operation, bounds=bounds)
    assert facts['resident_bytes'] is None and facts['instance_share_bytes'] is None
    assert default_profile(operation, bounds=bounds).requests['memory_bytes'] >= (
        bounds.max_batch_bytes + bounds.max_row_bytes)
