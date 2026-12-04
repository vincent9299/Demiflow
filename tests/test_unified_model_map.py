"""Model selections remain original training value edges behind map APIs."""
from dataclasses import replace

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.training import PredictorSpec, TrainingRecipe
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from test_training_domain import Provider, setup_request
from training_action_programs import trainer, managed_trainer


class Predictor:
    def __init__(self, *, model, inputs, parameters):
        self.step, self.column = model['step'], inputs['x']
        self.mode, self.factor = parameters['mode'], parameters['factor']

    def __call__(self, batch):
        rows = batch.to_pylist()
        if self.mode == 'reject':
            raise ValueError('model business failure')
        if self.mode == 'empty':
            rows = []
        elif self.mode == 'expand':
            rows = [row for row in rows for _ in range(2)]
        elif self.mode == 'reverse':
            rows.reverse()
        fields = {'score': pa.int64(), 'step': pa.int64()}
        identity = '__demiflow_prediction_input_id'
        if identity in batch.column_names:
            fields[identity] = pa.string()
        result = [{'score': row[self.column] * self.factor, 'step': self.step,
                   **({identity: row[identity]} if identity in row else {})} for row in rows]
        return pa.Table.from_pylist(result, schema=pa.schema(fields))


def recipe(*, cardinality='arbitrary', batch_size=1, mode='identity', managed=False):
    return TrainingRecipe(trainer=managed_trainer if managed else trainer,
        predictor=PredictorSpec(factory=Predictor, inputs={'x': 'x'}, input_schema={'x': 'int64'},
            output_schema={'score': 'int64', 'step': 'int64'}, batch_size=batch_size,
            batch_format='pyarrow', output_cardinality=cardinality,
            parameters={'mode': mode, 'factor': 1}, parameter_schema={'type': 'object',
                'properties': {'mode': {'type': 'string'}, 'factor': {'type': 'integer'}}}),
        train_schema={'x': 'int64'}, base_model_digest='a' * 64, environment_digest='b' * 64,
        model_format='native.test', budget={'optimizer_updates': 3}, save_steps=(1, 3),
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})


def dataset_pair(tmp_path):
    import lance
    path = tmp_path / 'train.lance'
    lance.write_dataset(pa.table({'x': [0, 1]}), str(path))
    return data.read_lance(str(path), version=1), data.from_items([{'x': 4}, {'x': 4}, {'x': 8}])


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
@pytest.mark.parametrize('cached', [False, True])
def test_real_model_map_uses_single_original_manifest_and_checked_row_correspondence(tmp_path, worker_mode, cached):
    _, binding = setup_request(tmp_path)
    provider = Provider()
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, provider),
            execution=ExecutionConfig(worker_mode=worker_mode, workers=1)):
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(cardinality='one_to_one', batch_size=2)).select(steps=[1])
        cache = {'cache_dir': tmp_path / 'cache', 'version': 'v1'} if cached else None
        predictions = holdout.map(model, fn_kwargs={'factor': 2}, queue_depth=1, execution='inline',
                                  callable_scope='stage', cache=cache)
        result = predictions.take_all(max_rows=3, max_bytes=65536)
        if cached:
            assert predictions.take_all(max_rows=3, max_bytes=65536) == result
    assert result == [{'score': 8, 'step': 1}, {'score': 8, 'step': 1}, {'score': 16, 'step': 1}]
    assert len(provider.sends) == 1


@pytest.mark.parametrize('mode,expected', [('empty', []), ('expand', [4, 4, 4, 4, 8, 8]), ('reverse', [4, 4, 8])])
def test_arbitrary_model_batches_do_not_invent_one_to_one_capability(tmp_path, mode, expected):
    _, binding = setup_request(tmp_path)
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())):
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(batch_size=2, mode=mode)).select(steps=[1])
        result = holdout.map_batches(model).take_all(max_rows=6, max_bytes=65536)
    assert [row['score'] for row in result] == expected


@pytest.mark.parametrize('mode', ['empty', 'expand', 'reverse'])
def test_explicit_one_to_one_is_checked_against_actual_model_results(tmp_path, mode):
    _, binding = setup_request(tmp_path)
    with pytest.raises(DataflowError, match='Predictor'):
        with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())):
            train, holdout = dataset_pair(tmp_path)
            # Distinct values and occurrence ids expose reordering as well as a
            # drop/expansion. Equal values cannot masquerade as identity proof.
            holdout = data.from_items([{'x': 4}, {'x': 8}])
            model = train.fit(recipe=recipe(cardinality='one_to_one', batch_size=2, mode=mode)).select(steps=[1])
            holdout.map(model).take_all(max_rows=4, max_bytes=65536)


from training_capacity import managed_training_capacity


def test_managed_training_process_and_multi_step_batch_share_original_value_edges(tmp_path, managed_training_capacity):
    _, binding = setup_request(tmp_path, managed=True)
    binding = replace(binding, provider_options={'cpu_millis': 100, 'memory_bytes': 16 << 20})
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding)) as run:
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(managed=True)).select(steps=[3, 1])
        result = holdout.map_batches(model, node_concurrency=1).take_all(max_rows=6, max_bytes=65536)
    assert sorted((row['step'], row['score']) for row in result) == [(1, 4), (1, 4), (1, 8), (3, 4), (3, 4), (3, 8)]
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    graph = load_sealed_plan(run.directory, 'action-1')['graph']
    model_nodes = [node for node in graph.nodes if 'predict_step' in node.kernel.configuration]
    assert len(model_nodes) == 2
    assert {node.kernel.configuration['node_concurrency'] for node in model_nodes} == {1}
    assert len({node.kernel.configuration['control_declaration_id'] for node in model_nodes}) == 1


def test_model_declaration_rejects_unknown_correspondence_and_ordinary_binding_before_execution(tmp_path):
    train = data.from_items([{'x': 1}])
    model = train.fit(recipe=recipe()).select(steps=[1])
    with pytest.raises(ValueError, match='one_to_one'):
        train.map(model)
    proved = train.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1, 3])
    with pytest.raises(ValueError, match='one selected step'):
        train.map(proved)
    single = train.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1])
    for args in ({'fn_args': ()}, {'output': 'value'}, {'fn_constructor_kwargs': {}}):
        with pytest.raises(ValueError, match='ModelSelection'):
            train.map(single, **args)
    with pytest.raises(TypeError, match='must map'):
        train.map(single, inputs=['x'])
    with pytest.raises(ValueError, match='batch_size'):
        train.map_batches(single, batch_size=2)
    for invalid in (True, 0, 1.5):
        with pytest.raises(DataflowError, match='Execution control'):
            train.map(single, concurrency=invalid)
    cached = train.map(single, cache={'cache_dir': tmp_path / 'cache', 'version': '1'})
    operation, = cached._plan.operations
    assert operation.fit is single.declaration and operation.steps == single.steps
    assert operation.cache['version'] == '1'
    assert operation.cache['cache_dir'] == str(tmp_path / 'cache')
    assert not (tmp_path / 'cache').exists()


@pytest.mark.parametrize('scalar', [False, True])
def test_model_map_static_selection_keeps_original_fit_value_edge(tmp_path, scalar):
    import importlib.util
    import sys
    from demiflow.data.flow_contract import arrow_fields
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    from demiflow.forge.runs.manager import DEFAULT_LIMITS
    import lance
    path = tmp_path / 'model_checked_program.py'
    path.write_text('from demiflow import data\n'
        'def trainer(request, context):\n    raise RuntimeError("provider owns training")\n'
        'class Predictor:\n'
        '    def __init__(self, *, model, inputs, parameters):\n        self.column = inputs["x"]\n'
        '    def snapshot_state(self):\n        return {"column": self.column}\n'
        '    def restore_state(self, state):\n        assert state == self.snapshot_state()\n'
        '    def __call__(self, batch):\n        return {"score": batch[self.column]}\n'
        'def run(*, source):\n'
        '    rows = data.read_lance(source, version=1)\n'
        '    predictor = data.PredictorSpec(factory=Predictor,inputs={"x":"x"},input_schema={"x":"int64"},output_schema={"score":"int64"},output_cardinality="one_to_one")\n'
        '    recipe = data.TrainingRecipe(trainer=trainer,predictor=predictor,train_schema={"x":"int64"},'
        'base_model_digest="' + 'a' * 64 + '",environment_digest="' + 'b' * 64 + '",model_format="native.test",'
        'budget={"optimizer_updates":3},save_steps=[1,3],topology={"nodes":1,"world_size":1,"gpus_per_node":0})\n'
        '    selected = rows.fit(recipe=recipe).select(steps=[1])\n'
        '    return rows.' + ('map' if scalar else 'map_batches') + '(selected, concurrency=2, node_concurrency=2).take_all(max_rows=8,max_bytes=65536)\n')
    uri = str(tmp_path / 'input.lance')
    table = pa.table({'x': [2, 3]})
    lance.write_dataset(table, uri)
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data']), {'input': {'uri': uri,
        'version': 1, 'fields': arrow_fields(table.schema)}}, []).inspect(path.name + ':run', {'source': uri})
    assert report['status'] == 'checked', report['diagnostics']
    fitted, = [node for node in report['nodes'] if node['kind'] == 'fit']
    mapped, = [node for node in report['nodes'] if node['kind'] == ('map' if scalar else 'map_batches')]
    assert {'from': fitted['id'], 'to': mapped['id']} in report['value_edges']
    assert mapped['capability_fact']['kind'] == 'predict'
    spec = importlib.util.spec_from_file_location('model_checked_program', path)
    program = importlib.util.module_from_spec(spec)
    old = sys.modules.get(spec.name)
    sys.modules[spec.name] = program
    try:
        spec.loader.exec_module(program)
        _, binding = setup_request(tmp_path)
        with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())):
            assert program.run(source=uri) == [{'score': 2}, {'score': 3}]
    finally:
        if old is None:
            sys.modules.pop(spec.name, None)
        else:
            sys.modules[spec.name] = old


def test_only_map_consumes_model_selection_and_select_only_declared_steps():
    fitted = data.from_items([{'x': 1}]).fit(recipe=recipe())
    assert not hasattr(fitted, 'checkpoints')
    assert not hasattr(fitted.select(steps=[1]), 'predict')
    with pytest.raises(ValueError, match='save_steps'):
        fitted.select(steps=[2])


def test_managed_batch_policy_reaches_original_kernel_and_explicit_catch(tmp_path):
    _, binding = setup_request(tmp_path)
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())) as run:
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(batch_size=2, mode='reject')).select(steps=[1])
        result = holdout.map_batches(model, flush_interval=.02, queue_depth=2, catch=(ValueError,),
            batch_semantics='row_independent', label='model-batch').take_all(max_rows=6, max_bytes=65536)
    assert result == []
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    graph = load_sealed_plan(run.directory, 'action-1')['graph']
    node, = [node for node in graph.nodes if 'predict_step' in node.kernel.configuration]
    config = node.kernel.configuration
    assert config['batch_semantics'] == 'row_independent'
    assert config['flush_interval'] == .02 and config['queue_depth'] == 2
    assert list(config['catch']) == ['builtins.ValueError']
