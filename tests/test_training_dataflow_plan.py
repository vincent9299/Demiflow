from dataclasses import replace
import json

import pytest

from demiflow.data.dataset import Dataset
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource, LanceSource
from demiflow.data.training import ResponderSpec, TrainingRecipe
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from demiflow.execution.contracts.dataflow import (
    ArtifactRef, HostDescriptor, SourceSnapshot,
)
from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.lance.model import LanceScanSpec
from demiflow.planning.dataflow_compile import capture_graph, compile_kernel_spec
from demiflow.planning.dataflow_place import validate_physical_dataflow
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def _driver_splits(snapshots):
    """One split per source, as the driver always plans (empty sources included)."""
    from demiflow.execution.sources.snapshots import _split
    return tuple(_split(snapshot.source_id, {'partition': 0, 'start': 0, 'end': 0}, {'index': 0},
                        estimated_bytes=None, required_domain='local') for snapshot in snapshots)


def trainer(request, context):
    raise AssertionError("planning ran the trainer")


class Responder:
    def __init__(self, *, model, parameters):
        raise AssertionError("planning loaded a model")

    def __call__(self, request):
        raise AssertionError("planning ran a request")


PACK = """schema_version: demiflow_prompt_pack_v2
prompts:
  score:
    version: v1
    template: "{{ text }}"
    response_schema:
      type: object
      required: [score]
      properties:
        score: {type: number}
"""


def recipe(**kwargs):
    kwargs.setdefault('responder', ResponderSpec(factory=Responder))
    return TrainingRecipe(trainer=trainer, train_schema={"x": "string"}, base_model_digest="a" * 64,
        environment_digest="b" * 64, model_format="test", budget={"optimizer_updates": 4},
        topology={"nodes": 1}, save_steps=(2, 4), **kwargs)


def scored(holdout, selection, **options):
    """The prompt answered by a model selection, as these plan tests declare it."""
    from demiflow.operator_llm import parse_prompt_pack
    options.setdefault('max_requests', 16)
    if len(selection.steps) > 1:
        options.setdefault('model_output', 'step')
    return holdout.map_prompt('score', config=parse_prompt_pack(PACK), inputs={'text': 'x'}, output='score',
                              model=selection, **options)


def capture(ds):
    request = CompileAction(kind='run', source=ds._source, plan=ds._plan, arguments={}, action_id='test')
    return capture_graph(request, bounds=resolve_runtime_policy({}, {}, provider="local")[1], inputs=CompileInputs())


def place(graph):
    # Assert passive topology before executable sealing: these fixture source
    # identities and programs intentionally have no actual material proofs.
    from demiflow.planning.dataflow_place import _compile_whole_physical
    policy, bounds = resolve_runtime_policy({}, {}, provider="local")
    host = HostDescriptor("node", "local", "test", (policy.store_id,),
                          {"cpu": 64, "memory_bytes": 1 << 46}, ())
    nodes = {node.occurrence_id: node for node in graph.nodes}
    snapshots = tuple(SourceSnapshot(n, "lance", {
        "version": 2, "fixed_dataset_source": dict(nodes[n].kernel.configuration["fixed_dataset_source"]),
    }, True, "seek", None) if "fixed_dataset_source" in nodes[n].kernel.configuration
        else SourceSnapshot(n, "source", {}, True, "seek", None) for n in graph.sources)
    ref = ArtifactRef("a" * 64, 1, "local", "a", "application/json")
    return _compile_whole_physical(graph, snapshots, _driver_splits(snapshots), policy=policy,
                                     hosts=(host,), bounds=bounds, constants_ref=ref)


@pytest.mark.parametrize("direct", [False, True])
def test_training_ports_and_model_ready_predict_branches(direct):
    owner = object()
    source = LanceSource(LanceScanSpec("/sample", version=2)) if direct else ItemsSource(({"x": "s"},))
    training = Dataset(source, LogicalPlan(), owner)
    holdout = Dataset(ItemsSource(({"x": "test"},)), LogicalPlan(), owner)
    scores = scored(holdout, training.fit(recipe=recipe()).select(steps=[4, 2]))
    # A model dependency and its fit job belong to graph capture: the standalone
    # prompt kernel carries no selected step until capture adds one branch per step.
    standalone = compile_kernel_spec(scores._plan.operations[-1], program_ref=None,
                                     bounds=resolve_runtime_policy({}, {}, provider="local")[1])
    assert standalone.kind == 'prompt' and 'predict_step' not in standalone.configuration
    compiled = capture(scores)
    graph = compiled.graph
    assert len(graph.jobs) == 1
    job = graph.jobs[0]
    assert {d.occurrence_id for d in compiled.declarations} >= {job.occurrence_id}
    selected = [edge for edge in graph.value_edges if edge.input_port == "model"]
    assert [edge.step for edge in selected] == [4, 2]
    assert all(edge.producer == job.occurrence_id for edge in selected)
    train = next(e for e in graph.value_edges if e.input_port == "train")
    assert (train.producer in graph.sources) is direct
    assert len(set(e.producer for e in graph.edges if e.consumer in {m.consumer for m in selected})) == 1
    physical = place(graph)
    assert len(physical.jobs) == 1
    occs = {occ for stage in physical.stages for occ in stage.occurrences}
    assert job.occurrence_id not in occs
    assert (train.producer in occs) is (not direct)
    predictions = {e.consumer for e in selected}
    modes = {edge.edge_id: edge.mode for edge in physical.exchanges}
    # The independent holdout can stream once the exact fit prerequisite is
    # ready. The multi-step union still needs each complete prediction input.
    assert all(modes[edge.edge_id] == "memory_incremental" for edge in graph.edges
               if edge.consumer in predictions)
    assert all(modes[edge.edge_id] == "finite_sealed" for edge in graph.edges
               if edge.producer in predictions)
    from demiflow.execution.scheduler.residency import value_predecessors
    from demiflow.planning.dataflow_training import validate_model_delivery
    phases = validate_model_delivery(physical)
    phase_of = {stage: index for index, phase in enumerate(phases) for stage in phase}
    assert all(phase_of[producer] < phase_of[consumer]
               for consumer, producers in value_predecessors(physical).items()
               for producer in producers)
    for value, name in [(graph, "DataflowGraph"), (physical, "PhysicalDataflow")]:
        raw = encode_wire(value, type_name=name, bounds=physical.bounds)
        assert json.loads(raw)["schema"] == ("demiflow.runtime_wire.v4" if name == "DataflowGraph"
                                            else "demiflow.runtime_wire.v6")
        assert decode_wire(raw, type_name=name, bounds=physical.bounds) == value
    with pytest.raises(DataflowError):
        validate_physical_dataflow(graph, replace(physical, value_edges=physical.value_edges[:-1]))


def test_plain_graph_roundtrips_current_wire_with_empty_training_fields():
    graph = capture(Dataset(ItemsSource(({"x": 1},)), LogicalPlan(), object())).graph
    physical = place(graph)
    for value, name in [(graph, "DataflowGraph"), (physical, "PhysicalDataflow")]:
        raw = encode_wire(value, type_name=name, bounds=physical.bounds)
        frame = json.loads(raw)
        assert frame["schema"] == ("demiflow.runtime_wire.v3" if name == "DataflowGraph"
                                   else "demiflow.runtime_wire.v6")
        assert not frame["payload"].get("jobs") and not frame["payload"].get("value_edges")
        assert encode_wire(decode_wire(raw, type_name=name, bounds=physical.bounds),
                           type_name=name, bounds=physical.bounds) == raw


def test_static_flow_resolves_training_and_selection_without_executing(tmp_path):
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.project_bindings import resolve_flow_resources
    root = tmp_path
    (root / "prompts.yaml").write_text(
        'schema_version: demiflow_prompt_pack_v2\n'
        'prompts:\n  score:\n    version: v1\n    input_mode: fields\n    fields: [x]\n'
        '    response_schema:\n      type: object\n      required: [score]\n'
        '      properties:\n        score: {type: integer}\n')
    (root / "flow.py").write_text(
        'from demiflow import data\n'
        'def trainer(request, context):\n    raise RuntimeError("training ran")\n'
        'class Responder:\n'
        '    def __init__(self, *, model, parameters):\n        raise RuntimeError("factory ran")\n'
        '    def __call__(self, request):\n        return {"score": 1}\n'
        'def evaluate(*, digest):\n'
        '    ds = data.range(5)\n'
        '    responder = data.ResponderSpec(factory=Responder,native_options={"ray":{"worker_resources":{"gpu":1}}})\n'
        '    recipe = data.TrainingRecipe(trainer=trainer,responder=responder,train_schema={"id":"int"},'
        'base_model_digest=digest,environment_digest=digest,model_format="m",budget={"optimizer_updates":4},'
        'save_steps=[2,4],topology={"nodes":1})\n'
        '    fitted = ds.fit(recipe=recipe)\n'
        '    answers = ds.map_prompt("score",config="prompts.yaml",inputs={"x":"id"},outputs={"score":"score"},'
        'model=fitted.select(steps=[4,2]),model_output="step",max_requests=10,'
        'options={"timeout_s":60,"max_request_bytes":1048576,"max_response_bytes":1048576})\n'
        '    return answers.count().take_all(max_rows=1,max_bytes=65536)\n')
    catalog = discover_catalog(["demiflow.data"])
    report = FlowChecker(root, catalog, {}, [], resource_resolver=lambda tree, refs, bindings:
        resolve_flow_resources(root, tree, refs, bindings)).inspect("flow.py:evaluate", {"digest": "a" * 64})
    assert report["status"] == "checked", report["diagnostics"]
    assert [n["kind"] for n in report["nodes"]] == ["range", "fit", "prompt", "count", "take_all"]
    assert report["value_edges"] == [{"from": report["nodes"][1]["id"], "to": report["nodes"][2]["id"]}]
    assert report["nodes"][1]["analysis"]["topology"] == {"nodes":1}
    assert report["nodes"][2]["capability_fact"]["resource_declaration"]["gpu"] == 1
    assert report["nodes"][2]["fields"]["step"]["type"]["kind"] == "int"
    assert len(report["actions"]) == 1


def test_multiple_consumers_and_continuation_share_immutable_fit_occurrences():
    from demiflow.execution.journal.program_materials import build_logical_plan_view
    port = object()
    ds = Dataset(ItemsSource(({"x": "s"},)), LogicalPlan(), port)
    first = ds.fit(recipe=recipe()).select(steps=[2])
    second = ds.fit(recipe=recipe(), resume_from=first).select(steps=[4])
    result = scored(ds, first).union(scored(ds, second))
    compiled = capture(result)
    graph = compiled.graph
    assert len(graph.jobs) == 2
    parent, = [e for e in graph.value_edges if e.input_port == "parent"]
    assert (parent.producer, parent.consumer, parent.step) == (graph.jobs[0].occurrence_id, graph.jobs[1].occurrence_id, 2)
    assert len({e.producer for e in graph.value_edges if e.kind == "fixed_dataset"}) == 1
    view = build_logical_plan_view(graph, declarations=compiled.declarations)
    assert len([n for n in view["nodes"] if n["op_kind"] == "fit"]) == 2
    assert {e["to"]["port"] for e in view["edges"] if e.get("kind") == "model_manifest"} == {"model", "parent"}


def test_known_schema_rejects_missing_predict_input_and_mismatched_struct():
    import pyarrow as pa
    from demiflow.data.training_schema import validate_columns
    schema = pa.schema([("media", pa.list_(pa.struct([("digest", pa.string()), ("uri", pa.string())])))])
    validate_columns(schema, {"media": "list<item: struct<uri: string, digest: string>>"})
    with pytest.raises(ValueError, match="media"):
        validate_columns(schema, {"media": "list<item: struct<uri: int64, digest: string>>"})


def test_v4_seal_rejects_a_forged_fit_identity():
    from demiflow.execution.seal.plan import verify_fit_membership, SEAL_SCHEMA, TRAINING_SEAL_SCHEMA
    ds = Dataset(ItemsSource(({"x": "s"},)), LogicalPlan(), object())
    graph = capture(scored(ds, ds.fit(recipe=recipe()).select(steps=[2]))).graph
    for marker in ({"schema": SEAL_SCHEMA}, {"schema": TRAINING_SEAL_SCHEMA, "fit_occurrences": [graph.sources[0]]}):
        with pytest.raises(DataflowError, match="seal"):
            verify_fit_membership(marker, graph)
    verify_fit_membership({"schema": TRAINING_SEAL_SCHEMA, "fit_occurrences": [graph.jobs[0].occurrence_id]}, graph)


def test_native_view_projects_fit_topology_and_responder_gpu_without_running(tmp_path):
    from dataclasses import replace
    import pyarrow as pa
    from demiflow import data
    from demiflow.execution.host.control import DEFAULT_LIMITS
    from demiflow.execution.host.inspection import capture_managed_pipeline, native_submission_view
    config = recipe()
    config = replace(config, topology={'nodes': 2, 'gpus_per_node': 4}, responder=replace(
        config.responder, native_options={'ray': {'worker_resources': {'gpu': 1}}}))
    def entry():
        rows = data.from_items([{'x':'text'}])
        fitted = rows.fit(recipe=config)
        from demiflow.lance.model import LanceWriteSpec
        return scored(rows, fitted.select(steps=[2,4])).write(
            LanceWriteSpec(str(tmp_path / 'scores.lance'), mode='create', schema=pa.schema(
                [('x', pa.string()), ('score', pa.float64()), ('step', pa.int64())])), mode='create').run()
    captured = capture_managed_pipeline(entry, {}, limits=DEFAULT_LIMITS)
    nodes = native_submission_view(captured)['nodes']
    job, = (n for n in nodes if n['kind'] == 'fit')
    assert job['analysis']['topology'] == {'nodes':2, 'gpus_per_node':4}
    branches = [n for n in nodes if n['parameters'].get('predict_step')]
    assert [n['parameters']['predict_step'] for n in branches] == [2,4]
    assert all(n['capability_fact']['resource_declaration'] == {'gpu':1} for n in branches)
    assert not (tmp_path / 'scores.lance').exists()
