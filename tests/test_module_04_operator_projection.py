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
    assert config['node_id'] == definition['configuration']['node_id']
    for route in config.get('routes', {}).values():
        assert route['node_id']  # Original child model identity also survives.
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


@pytest.mark.parametrize('kind', ['fetch', 'receipt', 'ordinary'])
def test_original_native_read_roots_reach_sealed_kernel(tmp_path, kind):
    from demiflow import data
    from demiflow.collect import FetchPolicy, LocalSource, ReadDocumentReceipt
    from demiflow.data.plan import CallableSpec, MapOp
    from demiflow.execution.contracts.recovery_contract import RunRef
    from demiflow.execution.compiler_support.dataflow_native import describe_operator
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    root = str(tmp_path / 'original')
    if kind == 'fetch':
        operation = data.range(1).map_fetch(policy=FetchPolicy(local=LocalSource(root)),
                                            concurrency=1)._plan.operations[-1]
    elif kind == 'receipt':
        operation = MapOp(CallableSpec.create(ReadDocumentReceipt(column='receipt', output='value',
            run_ref=RunRef(root, 'original-run'))))
    else:
        operation = MapOp(CallableSpec.create(lambda row: row))
    facts = describe_operator(operation, bounds=bounds)
    expected = () if kind == 'ordinary' else (root,)
    assert facts['local_read_roots'] == expected
    kernel = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert tuple(kernel.configuration.get('local_read_roots', ())) == expected


@pytest.mark.parametrize('case', ['join', 'union', 'exclude_keys', 'fit_prompt_model'])
def test_relational_source_uses_owner_lifecycle_before_program_staging(tmp_path, case):
    from compile_contract_corpus import Context
    from test_dataflow_configuration import lower_case
    from demiflow.execution.contracts.operator_execution import require_execution_contract
    compiled, _, _, _ = lower_case(case, Context(tmp_path))
    relational = [node for node in compiled.graph.nodes if node.kind == 'relational']
    assert relational
    require_execution_contract(compiled.graph, historical=False)
    for node in relational:
        lifecycle = node.kernel.configuration['execution_contract']['lifecycle']
        assert lifecycle['resolution'] == 'static'
        assert set(lifecycle['hooks'].values()) == {False}
