"""A fitted model answers a prompt: one entry, the prompt contract, the original training value edge."""
import json

import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.training import ResponderSpec, TrainingRecipe
from demiflow.execution.pipeline.run_context import RunContext, ExecutionConfig
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from demiflow.operator_llm import parse_prompt_pack
from test_training_domain import Provider, setup_request
from training_action_programs import trainer, managed_trainer


class Scorer:
    def __init__(self, *, model, parameters):
        self.step, self.factor = model['step'], parameters['factor']

    def __call__(self, request):
        if request.response_format == 'text':
            return f'{request.prompt}@{self.step}'
        return {'score': request.fields['x'] * self.factor + self.step}


PACK = parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': {
    'score': {'version': 'v1', 'input_mode': 'fields', 'fields': ['x'],
              'response_schema': {'type': 'object', 'required': ['score'],
                                  'properties': {'score': {'type': 'integer'}}}},
    'say': {'version': 'v1', 'response_format': 'text', 'template': 'x={{ x }}',
            'response_schema': {'type': 'object', 'required': ['result'],
                                'properties': {'result': {'type': 'string'}}}}}}))


def recipe(*, managed=False, factor=1):
    return TrainingRecipe(trainer=managed_trainer if managed else trainer,
        responder=ResponderSpec(factory=Scorer, parameters={'factor': factor},
            parameter_schema={'type': 'object', 'properties': {'factor': {'type': 'integer'}}}),
        train_schema={'x': 'int64'}, base_model_digest='a' * 64, environment_digest='b' * 64,
        model_format='native.test', budget={'optimizer_updates': 3}, save_steps=(1, 3),
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})


def dataset_pair(tmp_path):
    import lance
    path = tmp_path / 'train.lance'
    lance.write_dataset(pa.table({'x': [0, 1]}), str(path))
    return data.read_lance(str(path), version=1), data.from_items([{'x': 4}, {'x': 4}, {'x': 8}])


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_fitted_model_answers_named_fields_through_map_prompt(tmp_path, worker_mode):
    _, binding = setup_request(tmp_path)
    provider = Provider()
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, provider),
            execution=ExecutionConfig(worker_mode=worker_mode, workers=1)):
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(factor=2)).select(steps=[1])
        answers = holdout.map_prompt('score', config=PACK, inputs={'x': 'x'}, outputs={'score': 'score'},
                                     model=model, model_output='step', max_requests=10)
        result = answers.take_all(max_rows=3, max_bytes=65536)
    assert sorted((row['x'], row['score'], row['step']) for row in result) == [(4, 9, 1), (4, 9, 1), (8, 17, 1)]
    assert len(provider.sends) == 1


from training_capacity import managed_training_capacity


def test_several_steps_answer_every_row_and_share_the_original_value_edges(tmp_path, managed_training_capacity):
    from dataclasses import replace
    _, binding = setup_request(tmp_path, managed=True)
    binding = replace(binding, provider_options={'cpu_millis': 100, 'memory_bytes': 16 << 20})
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding)) as run:
        train, holdout = dataset_pair(tmp_path)
        model = train.fit(recipe=recipe(managed=True)).select(steps=[3, 1])
        result = holdout.map_prompt('say', config=PACK, inputs={'x': 'x'}, output='said', model=model,
            model_output='step', node_concurrency=1, max_requests=3).take_all(max_rows=6, max_bytes=65536)
    assert sorted((row['step'], row['said']) for row in result) == [
        (1, 'x=4@1'), (1, 'x=4@1'), (1, 'x=8@1'), (3, 'x=4@3'), (3, 'x=4@3'), (3, 'x=8@3')]
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    graph = load_sealed_plan(run.directory, 'action-1')['graph']
    model_nodes = [node for node in graph.nodes if 'predict_step' in node.kernel.configuration]
    assert {node.kernel.kind for node in model_nodes} == {'prompt'} and len(model_nodes) == 2
    assert {node.kernel.configuration['predict_step'] for node in model_nodes} == {1, 3}
    assert {node.kernel.configuration['node_concurrency'] for node in model_nodes} == {1}
    assert len({node.kernel.configuration['control_declaration_id'] for node in model_nodes}) == 1
    assert sorted(edge.step for edge in graph.value_edges if edge.input_port == 'model') == [1, 3]


class Fussy:
    def __init__(self, *, model, parameters):
        self.refused = parameters['refuse']

    def __call__(self, request):
        if request.fields['x'] == self.refused:
            raise ValueError('refused by the model')
        return {'score': 'not a number'} if request.fields['x'] > 100 else {'score': request.fields['x']}


def fussy_recipe(refuse):
    return TrainingRecipe(trainer=trainer, responder=ResponderSpec(factory=Fussy, parameters={'refuse': refuse},
            parameter_schema={'type': 'object', 'properties': {'refuse': {'type': 'integer'}}}),
        train_schema={'x': 'int64'}, base_model_digest='a' * 64, environment_digest='b' * 64,
        model_format='native.test', budget={'optimizer_updates': 3}, save_steps=(1, 3),
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})


def test_failed_and_invalid_answers_follow_the_prompt_error_contract_and_budget(tmp_path):
    _, binding = setup_request(tmp_path)
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())):
        import lance
        lance.write_dataset(pa.table({'x': [0, 1]}), str(tmp_path / 'train.lance'))
        train = data.read_lance(str(tmp_path / 'train.lance'), version=1)
        holdout = data.from_items([{'x': 4}, {'x': 8}, {'x': 200}, {'x': 9}])
        model = train.fit(recipe=fussy_recipe(8)).select(steps=[1])
        rows = holdout.map_prompt('score', config=PACK, inputs={'x': 'x'}, outputs={'score': 'score'},
            model=model, call_output='call', error_output='error', max_requests=3,
        ).take_all(max_rows=4, max_bytes=1 << 20)
    by_x = {row['x']: row for row in rows}
    assert by_x[4]['score'] == 4 and by_x[4].get('error') is None
    assert by_x[4]['call']['model'] == 'fitted:native.test' and len(by_x[4]['call']['model_revision']) == 64
    assert by_x[8]['error']['type'] == 'ValueError' and 'refused' in by_x[8]['error']['detail']
    assert by_x[200]['error']['category'] == 'invalid_response'
    assert by_x[9]['error']['category'] == 'request_budget'


def test_model_selection_is_declared_only_through_map_prompt(tmp_path):
    train = data.from_items([{'x': 1}])
    fitted = train.fit(recipe=recipe())
    single, several = fitted.select(steps=[1]), fitted.select(steps=[1, 3])
    for retired in (train.map, train.map_batches):
        with pytest.raises(TypeError, match='map_prompt'):
            retired(single)
    with pytest.raises(AttributeError, match='ResponderSpec'):
        data.training.PredictorSpec
    with pytest.raises(TypeError):
        TrainingRecipe(trainer=trainer, predictor=None, train_schema={'x': 'int64'}, base_model_digest='a' * 64,
            environment_digest='b' * 64, model_format='native.test', budget={'optimizer_updates': 3},
            save_steps=(1, 3), topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})
    bind = dict(config=PACK, inputs={'x': 'x'}, outputs={'score': 'score'})
    with pytest.raises(ValueError, match='model_output'):
        train.map_prompt('score', **bind, model=several)
    with pytest.raises(ValueError, match='concurrency must be 1'):
        train.map_prompt('score', **bind, model=single, concurrency=2)
    with pytest.raises(ValueError, match='remove routes'):
        train.map_prompt('score', **bind, model=single, request_policy='shared')
    with pytest.raises(ValueError, match='requires model'):
        train.map_prompt('score', **bind, model_output='step')
    with pytest.raises(ValueError, match='private request cache'):
        train.map_prompt('score', **bind, model=single, options={'sqlite_journal': {'path': '/unused.sqlite'}})
    with pytest.raises(ValueError, match='distinct'):
        train.map_prompt('score', **bind, model=single, model_output='score')
    with pytest.raises(Exception, match='pass model='):
        train.map_prompt('score', **bind)
    with pytest.raises(ValueError, match='save_steps'):
        fitted.select(steps=[2])
    declared = train.map_prompt('score', **bind, model=several, model_output='step')
    operation, = declared._plan.operations
    actor = operation.callable.target
    actor = getattr(actor, '__self__', actor)
    assert actor.model_selection is several and actor.model_output == 'step'


class Painter:
    def __init__(self, *, model, parameters):
        self.step = model['step']

    def __call__(self, request):
        import io
        from PIL import Image
        if 'broken' in request.prompt:
            return b'not an image'
        source = Image.open(io.BytesIO(request.images[0]))
        buffer = io.BytesIO()
        Image.new('RGB', source.size, 'blue' if 'blue' in request.prompt else 'green').save(buffer, format='PNG')
        return buffer.getvalue()


def test_fitted_model_edits_images_and_the_platform_stores_them(tmp_path):
    import io
    from PIL import Image
    buffer = io.BytesIO()
    Image.new('RGB', (8, 6), 'red').save(buffer, format='PNG')
    picture = buffer.getvalue()
    pack = parse_prompt_pack(json.dumps({'schema_version': 'demiflow_prompt_pack_v2', 'prompts': {
        'edit': {'version': 'v1', 'response_format': 'image', 'template': '{{ instruction }} {{ source | image }}'}}}))
    painter = TrainingRecipe(trainer=trainer, responder=ResponderSpec(factory=Painter),
        train_schema={'x': 'int64'}, base_model_digest='a' * 64, environment_digest='b' * 64,
        model_format='native.test', budget={'optimizer_updates': 3}, save_steps=(1, 3),
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})
    _, binding = setup_request(tmp_path)
    settings = {'object_store': str(tmp_path / 'objects'), 'io_workers': 1, 'prepare_workers': 1, 'response_workers': 1,
                'limits': {'max_images': 3, 'max_image_bytes': 4096, 'max_text_bytes': 2048, 'max_pixels': 64,
                           'max_total_pixels': 192, 'max_request_bytes': 16384, 'max_response_bytes': 16384}}
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding, Provider())):
        train, _ = dataset_pair(tmp_path)
        holdout = data.from_items([{'instruction': 'make it blue', 'source': [picture]},
                                   {'instruction': 'broken request', 'source': [picture]}])
        model = train.fit(recipe=painter).select(steps=[3])
        rows = holdout.map_prompt('edit', config=pack, inputs={'instruction': 'instruction', 'source': 'source'},
            output='edited', call_output='call', error_output='error', max_requests=2, model=model,
            model_output='step', options=settings,
        ).take_all(max_rows=2, max_bytes=1 << 20)
    good, = [row for row in rows if row['instruction'] == 'make it blue']
    bad, = [row for row in rows if row['instruction'] == 'broken request']
    assert good['error'] is None and good['step'] == 3 and set(good['edited']) >= {'uri', 'sha256'}
    from demiflow.objects import _local_path
    stored = Image.open(_local_path(good['edited']['uri']))
    assert stored.size == (8, 6) and stored.convert('RGB').getpixel((0, 0)) == (0, 0, 255)
    assert bad['edited'] is None and bad['error'] and bad['step'] == 3
