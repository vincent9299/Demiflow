"""One passive source contract through schema, capture, fixed facts and real training."""
from test_runtime_v3_s import source_policy
from training_capacity import managed_training_capacity
from dataclasses import replace
import json
import os
from pathlib import Path
from types import SimpleNamespace

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.plan import LogicalPlan
from demiflow.data.sources import ItemsSource, LanceSource
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import ExecutionConfig
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs, compile_inputs
from demiflow.execution.contracts.dataflow import ActionExecutionInputs, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from demiflow.execution.sources.snapshots import (
    declared_fixed_dataset_source, snapshot_source, verify_source_snapshot,
)
from demiflow.execution.sources.training_inputs import direct_training_input
from demiflow.lance.model import LanceScanSpec, LanceVectorSearchSpec
from demiflow.planning.dataflow_compile import capture_graph, lower_action, revalidate_action, validate_graph
from demiflow.planning.dataflow_configuration import configuration_findings
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.planning.dataflow_training import validate_fixed_dataset_sources
from fixed_source_training_program import positive, train_fixed_source
from training_action_programs import SealedWeightReaderPredictor
from test_training_domain import setup_request

DESCRIPTOR = {'schema': 'demiflow.fixed_dataset_source.v1', 'reference_kind': 'lance'}
BOUNDS = resolve_runtime_policy({}, {}, provider='local')[1]


def request(source, plan=LogicalPlan()):
    return CompileAction(kind='run', source=source, plan=plan, arguments={}, action_id='fixed-source')


def forbidden(*args, **kwargs):
    pytest.fail('Passive fixed source declaration reached business execution or I/O')


def test_passive_connector_is_complete_exact_bounded_and_never_opens(monkeypatch):
    import builtins
    import io
    import socket
    import demiflow.lance.storage as storage
    import demiflow.execution.sources.snapshots as snapshots
    class ReaderSubclass(LanceSource):
        pass
    class QuerySubclass(LanceScanSpec):
        pass
    supported = [LanceSource(LanceScanSpec('/not-opened', **options)) for options in (
        {}, {'version': 7}, {'batch_size': 3, 'batch_readahead': 2, 'fragment_readahead': 1},
        {'storage_options': (('region', 'us-east-1'),)})]
    unsupported = [LanceSource(LanceScanSpec('/not-opened', **options)) for options in (
        {'columns': ('x',)}, {'projection': (('x', 'x+1'),)}, {'filter': 'x > 0'}, {'limit': 1})]
    unsupported += [ItemsSource(({'x': 1},)), ReaderSubclass(LanceScanSpec('/not-opened')),
        LanceSource(QuerySubclass('/not-opened')),
        LanceSource(LanceVectorSearchSpec('/not-opened', (1.,), 'vector', 1))]
    for owner, name in ((builtins, 'open'), (io, 'open'), (Path, 'open'),
                        (socket.socket, 'connect'), (lance, 'dataset'),
                        (lance.LanceDataset, 'count_rows'), (storage, 'open_lance_dataset'),
                        (snapshots, 'snapshot_source'), (snapshots, 'open_source_reader')):
        monkeypatch.setattr(owner, name, forbidden)
    for source in supported:
        value = declared_fixed_dataset_source(source, bounds=BOUNDS)
        assert value == DESCRIPTOR
        with pytest.raises(TypeError):
            value['reference_kind'] = 'other'
    assert all(declared_fixed_dataset_source(source, bounds=BOUNDS) is None for source in unsupported)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        declared_fixed_dataset_source(supported[0], bounds=replace(BOUNDS, max_control_bytes=8))
    for invalid in (object(), LanceSource(object())):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            declared_fixed_dataset_source(invalid, bounds=BOUNDS)


def test_all_capture_entries_share_default_factory_semantic_identity_and_no_io(monkeypatch):
    import demiflow.execution.sources.snapshots as snapshots
    import demiflow.lance.storage as storage
    source = LanceSource(LanceScanSpec('/not-opened'))
    seen = []
    original = snapshots.declared_fixed_dataset_source
    def observe(value, *, bounds):
        seen.append(value)
        return original(value, bounds=bounds)
    monkeypatch.setattr(snapshots, 'declared_fixed_dataset_source', observe)
    for owner, name in ((storage, 'open_lance_dataset'), (snapshots, 'snapshot_source'),
                        (snapshots, 'open_source_reader'), (lance.LanceDataset, 'count_rows')):
        monkeypatch.setattr(owner, name, forbidden)
    action = request(source)
    inputs = CompileInputs()
    assert inputs.source_fixed_dataset is compile_inputs(
        SimpleNamespace(execution=ActionExecutionInputs())).source_fixed_dataset is observe
    captured = capture_graph(action, bounds=BOUNDS, inputs=inputs).graph
    lowered = lower_action(action, bounds=BOUNDS, inputs=inputs).graph
    assert captured == lowered
    # A passive declaration is not authority to reconstruct a historical run.
    with pytest.raises(DataflowError, match='original control replay'):
        revalidate_action(action, bounds=BOUNDS, inputs=CompileInputs(control_replay=()))
    assert data.read_lance('/not-opened').schema() is None
    assert len(seen) == 3
    node = next(node for node in captured.nodes if node.kind == 'source')
    assert node.kernel.configuration['fixed_dataset_source'] == DESCRIPTOR
    assert not any('fixed_dataset_source' in item for item in configuration_findings(captured))
    declined = capture_graph(action, bounds=BOUNDS,
        inputs=CompileInputs(source_fixed_dataset=lambda source, **kwargs: None)).graph
    other = next(node for node in declined.nodes if node.kind == 'source')
    assert other.semantic_id != node.semantic_id and declined.dag_id != captured.dag_id


@pytest.mark.parametrize('callback', [None, False, {}])
def test_missing_or_invalid_callback_is_not_an_unsupported_source(callback):
    with pytest.raises(DataflowError, match='source_fixed_dataset'):
        capture_graph(request(ItemsSource(({'x': 1},))), bounds=BOUNDS,
                      inputs=CompileInputs(source_fixed_dataset=callback))


@pytest.mark.parametrize('descriptor', [False, [], {}, {'schema': DESCRIPTOR['schema']},
    {**DESCRIPTOR, 'extra': 1}, {**DESCRIPTOR, 'schema': 'future'},
    {**DESCRIPTOR, 'reference_kind': 'unknown'}, {**DESCRIPTOR, 'reference_kind': None}])
def test_invalid_descriptor_refused_before_placement(descriptor):
    with pytest.raises(DataflowError, match='fixed dataset source descriptor'):
        capture_graph(request(LanceSource(LanceScanSpec('/not-opened'))), bounds=BOUNDS,
            inputs=CompileInputs(source_fixed_dataset=lambda source, **kwargs: descriptor))


@pytest.mark.parametrize('descriptor', [None, {**DESCRIPTOR, 'future': True}])
def test_sealed_graph_rejects_invalid_source_configuration(descriptor):
    graph = capture_graph(request(LanceSource(LanceScanSpec('/not-opened'))), bounds=BOUNDS,
                          inputs=CompileInputs()).graph
    node = next(node for node in graph.nodes if node.kind == 'source')
    kernel = replace(node.kernel, configuration={**thaw_json(node.kernel.configuration), 'fixed_dataset_source': descriptor})
    with pytest.raises(DataflowError, match='fixed dataset source configuration'):
        validate_graph(replace(graph, nodes=tuple(replace(item, kernel=kernel) if item is node else item
                                                 for item in graph.nodes)), bounds=BOUNDS)


@pytest.mark.parametrize('variant', ['complete', 'columns', 'projection', 'filter', 'limit', 'operation'])
def test_only_complete_source_without_operations_is_a_direct_fit_input(variant):
    from test_training_dataflow_plan import capture, recipe
    options = {'columns': {'columns': ['x']}, 'projection': {'projection': {'x': 'x'}},
               'filter': {'filter': 'x > 0'}, 'limit': {'limit': 2}}.get(variant, {})
    source = data.read_lance('/not-opened', **options)
    if variant == 'operation':
        source = source.filter(positive)
    prediction = data.from_items([{'x': 'holdout'}]).map_batches(source.fit(recipe=recipe()).select(steps=[2]))
    graph = capture(prediction).graph
    edge, = [edge for edge in graph.value_edges if edge.input_port == 'train']
    node = next(node for node in graph.nodes if node.occurrence_id == edge.producer)
    assert (node.kind == 'source') is (variant == 'complete')
    assert (node.kernel.kind == 'fixed_dataset') is (variant != 'complete')


def real_snapshot(tmp_path):
    uri = str(tmp_path / 'source.lance')
    lance.write_dataset(pa.table({'x': [1, 2]}), uri)
    lance.write_dataset(pa.table({'x': [3]}), uri, mode='append')
    source = LanceSource(LanceScanSpec(uri))
    graph = capture_graph(request(source), bounds=BOUNDS, inputs=CompileInputs()).graph
    snapshot = snapshot_source(source, action=SimpleNamespace(action_id='fixed-source', declaration={}),
        source_id=graph.sources[0], store=None, bounds=BOUNDS, policy=source_policy())
    return graph, snapshot


def test_actual_snapshot_pins_version_and_direct_consumer_proves_the_original_content(tmp_path):
    graph, snapshot = real_snapshot(tmp_path)
    assert snapshot.immutable_identity['version'] == 2
    assert snapshot.immutable_identity['fixed_dataset_source'] == DESCRIPTOR
    validate_fixed_dataset_sources(graph, (snapshot,))
    # A later live version cannot replace the original snapshot selected by the run.
    lance.write_dataset(pa.table({'x': [100]}), snapshot.immutable_identity['query']['uri'], mode='append')
    fixed = direct_training_input(snapshot, {'x': 'int64'}, declaration=DESCRIPTOR, proof='a' * 64,
        bounds=BOUNDS, check_stop=lambda: None, media=(), media_roots=())
    assert fixed.rows == 3 and fixed.version == 2


@pytest.mark.parametrize('damage', ['missing', 'none', 'extra', 'kind', 'version', 'bool_version',
                                    'finite', 'replay', 'filter', 'query_version'])
def test_false_snapshot_capability_is_rejected_before_source_open(tmp_path, monkeypatch, damage):
    import demiflow.lance.storage as storage
    graph, snapshot = real_snapshot(tmp_path)
    facts = thaw_json(snapshot.immutable_identity)
    if damage == 'missing':
        del facts['fixed_dataset_source']
    elif damage == 'none':
        facts['fixed_dataset_source'] = None
    elif damage == 'extra':
        facts['fixed_dataset_source']['extra'] = True
    elif damage == 'kind':
        facts['fixed_dataset_source']['reference_kind'] = 'other'
    elif damage in ('version', 'bool_version'):
        facts['version'] = None if damage == 'version' else True
    elif damage in ('filter', 'query_version'):
        facts['query']['filter' if damage == 'filter' else 'version'] = 'x > 0' if damage == 'filter' else 1
    broken = replace(snapshot, immutable_identity=facts,
        **({'finite': False} if damage == 'finite' else {}),
        **({'replay': 'attempt_only'} if damage == 'replay' else {}))
    monkeypatch.setattr(storage, 'open_lance_dataset', forbidden)
    if damage not in ('filter', 'query_version'):
        with pytest.raises(DataflowError):
            validate_fixed_dataset_sources(graph, (broken,))
    with pytest.raises(DataflowError):
        direct_training_input(broken, {'x': 'int64'}, declaration=DESCRIPTOR, proof='a' * 64,
            bounds=BOUNDS, check_stop=lambda: None, media=(), media_roots=())
    if damage != 'missing':
        with pytest.raises(DataflowError):
            verify_source_snapshot(broken, None, store=None, bounds=BOUNDS)


@pytest.mark.parametrize('variant', ['complete', 'filter', 'projection', 'operation'])
def test_real_managed_training_consumes_direct_or_materialized_fixed_input(tmp_path, variant, managed_training_capacity):
    from demiflow.data.training import PredictorSpec, TrainingRecipe
    source = str(tmp_path / 'training.lance')
    values = list(range(12)) if variant == 'complete' else [-1, 0, 1, 2]
    lance.write_dataset(pa.table({'x': values, 'extra': ['kept'] * len(values)}), source)
    _, binding = setup_request(tmp_path, managed=True)
    binding = replace(binding, provider_options={'cpu_millis': 100, 'memory_bytes': 16 << 20})
    recipe = TrainingRecipe(trainer=train_fixed_source,
        predictor=PredictorSpec(factory=SealedWeightReaderPredictor, inputs={'x': 'x'},
            input_schema={'x': 'int64'}, output_schema={'x': 'int64', 'step': 'int64', 'weight': 'string'},
            batch_format='pyarrow'), train_schema={'x': 'int64'}, base_model_digest='a' * 64,
        environment_digest='b' * 64, model_format='native.test', budget={'optimizer_updates': 1},
        save_steps=(1,), topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})
    options = {'filter': {'filter': 'x > 0'}, 'projection': {'projection': {'x': 'x + 10'}}}.get(variant, {})
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding),
            limits={'max_output_rows': 4 if variant == 'complete' else 100},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        train = data.read_lance(source, **options)
        if variant == 'operation':
            train = train.filter(positive)
        result = data.from_items([{'x': 7}]).map_batches(train.fit(recipe=recipe).select(steps=[1]))
        row, = result.take_all(max_rows=1, max_bytes=65536)
    weight = json.loads(row['weight'])
    expected = [value for value in values if value > 0] if variant in ('filter', 'operation') else values
    if variant == 'projection':
        expected = [value + 10 for value in values]
    assert (weight['rows'], weight['sum']) == (len(expected), sum(expected))
    assert weight['pid'] != os.getpid() and weight['version'] == 1
    assert (weight['uri'] == source) is (variant == 'complete')
    assert ('extra' in weight['columns']) is (variant != 'projection')
    assert (tmp_path / 'run/materializations/fixed-datasets').exists() is (variant != 'complete')
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    import demiflow.lance.storage as storage
    with pytest.MonkeyPatch.context() as no_source_io:
        no_source_io.setattr(storage, 'open_lance_dataset', forbidden)
        sealed = load_execution_plan(tmp_path / 'run', 'action-1')
    graph, physical = sealed['graph'], sealed['physical']
    source_node, = [node for node in graph.nodes if node.kind == 'source' and node.kernel.kind == 'lance']
    expected_descriptor = DESCRIPTOR if variant in ('complete', 'operation') else None
    assert source_node.kernel.configuration.get('fixed_dataset_source') == expected_descriptor
    snapshot, = [value for value in physical.sources if value.source_id == source_node.occurrence_id]
    assert snapshot.immutable_identity.get('fixed_dataset_source') == expected_descriptor
    assert snapshot.immutable_identity['version'] == 1
    validate_fixed_dataset_sources(graph, physical.sources)
    edge, = [edge for edge in graph.value_edges if edge.input_port == 'train']
    assert (edge.producer == source_node.occurrence_id) is (variant == 'complete')
    (tmp_path / 'observed-training-input.json').write_text(json.dumps(weight, indent=2))
