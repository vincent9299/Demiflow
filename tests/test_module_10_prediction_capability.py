"""Compiler admission knows the one node that consumes a fitted model: a prompt answered by it."""
from types import SimpleNamespace

from demiflow.data.plan import CallableSpec, MapBatchesOp, MapOp
from demiflow.execution.operator_bindings.passive_facts import prediction_consumer_supported
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_ordinary_maps_and_structural_lookalikes_do_not_claim_a_model():
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    row = compile_kernel_spec(MapOp(CallableSpec(lambda row: row)), program_ref=None, bounds=bounds)
    batch = compile_kernel_spec(MapBatchesOp(CallableSpec(lambda rows: rows), 2, 'default', False, None),
                                program_ref=None, bounds=bounds)
    assert not prediction_consumer_supported(row) and not prediction_consumer_supported(batch)
    assert not prediction_consumer_supported(SimpleNamespace(kind='prompt', configuration={}))


def test_public_model_prompt_is_the_admitted_consumer_and_an_endpoint_prompt_is_not():
    from demiflow.data.dataset import Dataset
    from demiflow.data.plan import LogicalPlan
    from demiflow.data.sources import ItemsSource
    from demiflow.operator_llm import parse_prompt_pack
    from test_training_dataflow_plan import capture, recipe, scored
    owner = object()
    training = Dataset(ItemsSource(({'x': 's'},)), LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({'x': 'test'},)), LogicalPlan(), owner)
    compiled = capture(scored(holdout, training.fit(recipe=recipe()).select(steps=[2, 4])))
    nodes = [node for node in compiled.graph.nodes if 'predict_step' in node.kernel.configuration]
    assert len(nodes) == 2 and all(node.kernel.kind == 'prompt' for node in nodes)
    assert all(prediction_consumer_supported(node.kernel) for node in nodes)
    assert all(node.kernel.configuration['model']['transport'] == 'managed' for node in nodes)
    pack = parse_prompt_pack('''schema_version: demiflow_prompt_pack_v2
prompts:
  score:
    version: v1
    template: "{{ text }}"
    model: {name: m, transport: openai_compatible, api_key_env: TEST_KEY, base_url: "http://127.0.0.1:9/v1"}
    response_schema:
      type: object
      required: [score]
      properties:
        score: {type: number}
''')
    endpoint = holdout.map_prompt('score', config=pack, inputs={'text': 'x'}, output='score', max_requests=1)
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    kernel = compile_kernel_spec(endpoint._plan.operations[-1], program_ref=None, bounds=bounds)
    assert kernel.kind == 'prompt' and not prediction_consumer_supported(kernel)
