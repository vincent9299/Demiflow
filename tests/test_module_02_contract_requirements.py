"""M02's public declaration and retryable delivery contracts, with real adapters."""
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow import data
from demiflow.data.training import analyze_managed_transform, _passive_recipe, training_json
from demiflow.execution.executors import dataflow_api, dataset_runtime
from demiflow.execution.pipeline import checked
from demiflow.data.training import PredictorSpec, TrainingRecipe


def trainer(request, context):
    raise AssertionError('declaration cannot train')


class Predictor:
    def __init__(self, *, model, inputs, parameters):
        raise AssertionError('declaration cannot instantiate a predictor')

    def __call__(self, batch):
        raise AssertionError('declaration cannot run prediction')


def recipe(*, cardinality='arbitrary', batch_size=1):
    return TrainingRecipe(trainer=trainer,
        predictor=PredictorSpec(factory=Predictor, inputs={'x': 'x'}, input_schema={'x': 'int64'},
            output_schema={'score': 'int64'}, batch_size=batch_size, batch_format='pyarrow',
            output_cardinality=cardinality, parameters={'mode': 'identity', 'factor': 1},
            parameter_schema={'type': 'object', 'properties': {
                'mode': {'type': 'string'}, 'factor': {'type': 'integer'}}}),
        train_schema={'x': 'int64'}, base_model_digest='a' * 64, environment_digest='b' * 64,
        model_format='native.test', budget={'optimizer_updates': 3}, save_steps=(1, 3),
        topology={'nodes': 1, 'world_size': 1, 'gpus_per_node': 0})


@pytest.fixture(autouse=True)
def own_checkout():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def cache_options(tmp_path):
    return dict(cache_dir=tmp_path / 'cache', version='model-v1', max_entries=7,
                max_input_bytes=4096, max_result_bytes=8192, max_cache_bytes=65536)


def test_public_model_cache_is_passive_and_preserves_recipe_and_original_configuration(tmp_path):
    source = data.from_items([{'x': 1}])
    model = source.fit(recipe=recipe(cardinality='one_to_one', batch_size=3)).select(steps=[1])
    cache = cache_options(tmp_path)
    declared = source.map(model, inputs={'x': 'x'}, fn_kwargs={'factor': 2}, cache=cache)
    op, = declared._plan.operations
    assert op.fit is model.declaration and op.steps == (1,)
    assert op.fit.recipe.predictor.batch_size == 3
    assert op.fit.recipe.predictor.batch_format == 'pyarrow'
    assert op.fit.recipe.model_format == 'native.test'
    assert dict(op.parameters) == {'factor': 2, 'mode': 'identity'}
    assert op.batch_semantics == 'batch_dependent'
    assert op.cache == {**cache, 'cache_dir': str(tmp_path / 'cache'), 'namespace': 'default',
                        'when': None, 'cache_when': None, 'wait_timeout_s': 120.}
    cache['version'] = 'changed-after-declaration'
    assert op.cache['version'] == 'model-v1'
    assert not (tmp_path / 'cache').exists()


@pytest.mark.parametrize('cache', [{}, {'cache_dir': 'cache', 'version': ''},
    {'cache_dir': 'cache', 'version': 'v', 'max_entries': True},
    {'cache_dir': 'cache', 'version': 'v', 'inputs': {'x': 'other'}}])
def test_model_cache_rejects_invalid_declarations_before_execution(cache):
    source = data.from_items([{'x': 1}])
    model = source.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1])
    with pytest.raises((TypeError, ValueError)):
        source.map(model, cache=cache)


def test_model_cache_does_not_relax_scalar_model_rules_or_add_batch_api(tmp_path):
    source = data.from_items([{'x': 1}])
    cache = cache_options(tmp_path)
    arbitrary = source.fit(recipe=recipe()).select(steps=[1])
    multiple = source.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1, 3])
    single = source.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1])
    for model in (arbitrary, multiple):
        with pytest.raises(ValueError, match='one selected step'):
            source.map(model, cache=cache)
    for options in ({'fn_args': ()}, {'output': 'value'}, {'fn_constructor_kwargs': {}}):
        with pytest.raises(ValueError, match='ModelSelection'):
            source.map(single, cache=cache, **options)
    with pytest.raises(TypeError, match='cache'):
        source.map_batches(single, cache=cache)
    assert source.map(single)._plan.operations[0].cache is None
    assert source.map_batches(multiple)._plan.operations[0].cache is None


@pytest.mark.parametrize('predicates', [False, True])
def test_model_pure_analysis_retains_normalized_cache_and_fixed_batch(tmp_path, predicates):
    from demiflow.data.flow_contract import arrow_fields
    import pyarrow as pa
    source = data.from_items([{'x': 1}])
    model = source.fit(recipe=recipe(cardinality='one_to_one', batch_size=3)).select(steps=[1])
    cache = cache_options(tmp_path)
    if predicates:
        cache.update(when={'callable': 'project:select_batch'}, cache_when={'symbol': 'project.keep'})
    arguments = {'model_selection': {'recipe': training_json(_passive_recipe(model.declaration.recipe)),
                                    'steps': [1]}, 'cache': cache, 'fn_kwargs': {'factor': 2}}
    result = analyze_managed_transform(arguments, scalar=True, inputs=[arrow_fields(pa.schema({'x': pa.int64()}))])
    stream = result['stream_arguments']
    assert result['kind'] == 'predict' and result['cardinality'] == 'one'
    assert stream['batch_size'] == 3 and stream['batch_semantics'] == 'batch_dependent'
    assert stream['parameters']['factor'] == 2 and stream['steps'] == [1]
    assert stream['cache']['cache_dir'] == str(tmp_path / 'cache')
    assert stream['cache']['max_entries'] == 7
    if predicates:
        assert stream['cache']['when'] == cache['when']
        assert stream['cache']['cache_when'] == cache['cache_when']
    else:
        actual = source.map(model, fn_kwargs={'factor': 2}, cache=cache)._plan.operations[0]
        assert stream['cache'] == actual.cache
    assert not (tmp_path / 'cache').exists()


def delivery_fixture(monkeypatch, *, kind, failing='delivery', business_failure=False,
                     observation_failure=False, public=False):
    """Fault only the terminal seam; retain both original M02 iterator classes."""
    from demiflow.execution.journal import run_telemetry
    events = []
    active = ContextVar('m02_test_scope', default=False)
    state = {'blocked': True, 'delivery': 0, 'handle': 0, 'metadata': 0, 'reads': 0}
    original = ValueError('original business failure')
    execution = SimpleNamespace(record={'result': None})
    @contextmanager
    def action(kind, source, plan, **kwargs):
        token = active.set(True)
        events.append('enter')
        try:
            yield SimpleNamespace(source=source, plan=plan, execution=execution,
                consumed=lambda **values: events.append(('consumed', values['rows'])))
        except BaseException as exc:
            events.append(('failed', exc))
            raise
        finally:
            active.reset(token)
            events.append('exit')
    monkeypatch.setattr(checked, 'action', action)
    def finish(step):
        assert active.get(), 'needed action scope exited before original cleanup'
        state[step] += 1
        if state['blocked'] and step == failing:
            raise RuntimeError(step + ' cleanup failed')
        if step == 'handle' and not business_failure and not observation_failure:
            execution.record['result'] = {'done': True}
    class Delivery:
        def __iter__(self):
            return self
        def __next__(self):
            state['reads'] += 1
            if business_failure:
                raise original
            if state['reads'] > 2:
                raise StopIteration
            return {'id': 1} if kind == 'iter_rows' else {'id': [1, 2]}
        def close(self):
            finish('delivery')
    request = SimpleNamespace(kind=kind, arguments={}, observe=None)
    handle = SimpleNamespace(close=lambda: finish('handle'), execution=object())
    inner = dataflow_api._ActionDeliveryIterator(Delivery(), request, handle)
    monkeypatch.setattr(dataflow_api, 'make_action_request', lambda *a, **kw: request)
    def start(request):
        events.append('action')
        return inner
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', start)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', lambda *a: finish('metadata'))
    if observation_failure:
        def fail(*a):
            raise original
        monkeypatch.setattr(dataset_runtime, 'observe_batches' if kind == 'iter_batches' else 'observe_rows', fail)
    source = data.range(2)
    if public:
        iterator = source.iter_rows() if kind == 'iter_rows' else source.iter_batches(batch_size=2, batch_format='numpy')
    else:
        iterator = dataset_runtime._ScopedDeliveryIterator(source._executor,
            SimpleNamespace(source=source._source, plan=source._plan), kind=kind,
            arguments={}, delivery_arguments={})
    return iterator, state, events, active, original


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('failing', ['delivery', 'handle', 'metadata'])
def test_closed_delivery_retains_scope_and_retries_only_original_unfinished_step(monkeypatch, kind, failing):
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind, failing=failing)
    assert events == []
    next(iterator)
    for _ in range(2):
        with pytest.raises(RuntimeError, match=failing):
            iterator.close()
        assert list(iterator) == [] and active.get() and 'exit' not in events
    assert state[failing] == 2
    assert all(state[step] == 1 for step in ('delivery', 'handle', 'metadata') if step != failing)
    state['blocked'] = False
    iterator.close()
    iterator.close()
    assert state[failing] == 3 and state['reads'] == 1
    assert events == ['enter', 'action', ('consumed', 2 if kind == 'iter_batches' else 1), 'exit']
    assert not active.get()


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
@pytest.mark.parametrize('observation_failure', [False, True])
def test_business_error_survives_repeated_cleanup_and_never_becomes_success(monkeypatch, kind, observation_failure):
    iterator, state, events, active, original = delivery_fixture(monkeypatch, kind=kind,
        business_failure=not observation_failure, observation_failure=observation_failure)
    with pytest.raises(ValueError) as caught:
        next(iterator)
    assert caught.value is original and any('cleanup' in note for note in original.__notes__)
    assert active.get() and 'exit' not in events
    with pytest.raises(RuntimeError, match='delivery'):
        iterator.close()
    state['blocked'] = False
    iterator.close()
    assert ('failed', original) in events and not any(isinstance(v, tuple) and v[0] == 'consumed' for v in events)
    assert state['reads'] == (0 if observation_failure else 1)
    assert events.count('action') == 1 and not active.get()


@pytest.mark.parametrize('kind', ['iter_rows', 'iter_batches'])
def test_close_unstarted_and_normal_exhaustion(monkeypatch, kind):
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind)
    iterator.close()
    assert list(iterator) == [] and events == []
    iterator, state, events, active, _ = delivery_fixture(monkeypatch, kind=kind)
    state['blocked'] = False
    assert len(list(iterator)) == 2
    iterator.close()
    assert [state[step] for step in ('delivery', 'handle', 'metadata')] == [1, 1, 1]
    assert events[-2:] == [('consumed', 4 if kind == 'iter_batches' else 2), 'exit']
    assert not active.get()


def _model_cache_source_report(tmp_path, fields):
    from demiflow.data.flow_contract import arrow_fields
    from demiflow.forge.flow_check import FlowChecker
    from demiflow.forge.platform import discover_catalog
    import pyarrow as pa
    import lance
    source = tmp_path / 'input.lance'
    table = pa.table({'x': [1, 2]})
    lance.write_dataset(table, str(source))
    program = tmp_path / 'cached_prediction.py'
    program.write_text('''from demiflow import data

def trainer(request, context):
    raise RuntimeError("no training during analysis")

class Predictor:
    def __init__(self, *, model, inputs, parameters):
        raise RuntimeError("no construction during analysis")
    def __call__(self, batch):
        raise RuntimeError("no prediction during analysis")

def keep(value):
    return True

def run(*, source, cache_dir):
    rows = data.read_lance(source, version=1)
    predictor = data.PredictorSpec(factory=Predictor, inputs={"x":"x"}, input_schema={"x":"int64"}, output_schema={"score":"int64"}, batch_size=3, output_cardinality="one_to_one")
    recipe = data.TrainingRecipe(trainer=trainer, predictor=predictor, train_schema={"x":"int64"}, base_model_digest="''' + 'a' * 64 + '''", environment_digest="''' + 'b' * 64 + '''", model_format="native.test", budget={"optimizer_updates":3}, save_steps=[1,3], topology={"nodes":1,"world_size":1,"gpus_per_node":0})
    selected = rows.fit(recipe=recipe).select(steps=[1])
    return rows.map(selected, cache={"cache_dir":cache_dir, "version":"v1"''' + fields + '''}).take_all(max_rows=8,max_bytes=65536)
''')
    report = FlowChecker(tmp_path, discover_catalog(['demiflow.data']), {'input': {
        'uri': str(source), 'version': 1, 'fields': arrow_fields(table.schema)}}, []).inspect(
            program.name + ':run', {'source': str(source), 'cache_dir': str(tmp_path / 'cache')})
    return report


@pytest.mark.parametrize('fields,expected', [('', ()), (', "when":keep', ('when',)),
    (', "cache_when":keep', ('cache_when',)),
    (', "when":keep, "cache_when":keep', ('when', 'cache_when'))])
def test_real_source_inspector_accepts_model_cache_without_running_user_code(tmp_path, fields, expected):
    report = _model_cache_source_report(tmp_path, fields)
    assert report['status'] == 'checked', report['diagnostics']
    mapped, = [node for node in report['nodes'] if node['kind'] == 'map']
    stream = mapped['analysis']['stream_arguments']
    assert stream['cache']['version'] == 'v1' and stream['batch_size'] == 3
    for name in expected:
        assert stream['cache'][name] == {'callable': 'cached_prediction:keep'}
        assert mapped['normalized_parameters']['cache'][name] == stream['cache'][name]
    fitted, = [node for node in report['nodes'] if node['kind'] == 'fit']
    assert {'from': fitted['id'], 'to': mapped['id']} in report['value_edges']
    assert not (tmp_path / 'cache').exists()


@pytest.mark.parametrize('fields', [', "unknown":keep', ', "when":{"hidden":keep}',
    ', "cache_when":[keep]', ', "when":keep, "cache_when":keep, "hidden":{"callback":keep}'])
def test_real_source_inspector_rejects_undeclared_nested_callbacks(tmp_path, fields):
    report = _model_cache_source_report(tmp_path, fields)
    assert report['status'] == 'invalid', report
    assert any(d['rule'] == 'OP-02' for d in report['diagnostics'])
    assert not (tmp_path / 'cache').exists()


def test_late_scope_failure_is_reported_without_replacing_business_failure(monkeypatch):
    iterator, state, events, active, original = delivery_fixture(monkeypatch,
        kind='iter_rows', business_failure=True)
    base = checked.action
    @contextmanager
    def scope(*args, **kwargs):
        try:
            with base(*args, **kwargs) as action:
                yield action
        finally:
            raise RuntimeError('scope cleanup failed')
    monkeypatch.setattr(checked, 'action', scope)
    with pytest.raises(ValueError) as caught:
        next(iterator)
    assert caught.value is original
    state['blocked'] = False
    with pytest.raises(RuntimeError, match='scope cleanup failed'):
        iterator.close()
    assert any('scope cleanup failed' in note for note in original.__notes__)
    iterator.close()
    assert events.count('exit') == 1 and state['reads'] == 1
