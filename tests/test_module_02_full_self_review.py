"""Public declarations and failed handoffs obey M02's passive/ownership contract."""
from contextlib import contextmanager
from functools import partial
import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow import data
from demiflow.data.flow_contract import normalize_arguments
from demiflow.data.plan import CallableSpec, MapStreamOptions
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.executors import dataflow_api, dataset_runtime


@pytest.fixture(autouse=True)
def own_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


async def generated_rows(row):
    yield row


class GeneratorActor:
    async def __call__(self, row):
        yield row


@pytest.mark.parametrize('callback', [generated_rows, partial(generated_rows), GeneratorActor,
                                     GeneratorActor(), GeneratorActor().__call__])
def test_thread_rejects_async_generator_at_declaration(callback):
    with pytest.raises(TypeError, match='synchronous callable'):
        data.range(1).map(callback, execution='thread')


def test_coroutine_map_remains_passive_and_supported():
    async def callback(row):
        raise AssertionError('declaration executed callback')
    declared = data.range(1).map(callback)
    MapStreamOptions(row_result='mapping').validate_callable(CallableSpec.create(callback))
    assert declared._plan.operations[0].callable.target is callback


def test_search_declaration_never_invokes_session_descriptors():
    events = []
    class Session:
        @property
        def search(self):
            events.append('search')
            return lambda *a: None
        async def aclose(self):
            raise AssertionError('declaration closed session')
    with pytest.raises(TypeError, match='search and aclose'):
        data.range(1).map_search_web(requests='request', output='result', session=Session())
    assert events == []


@pytest.mark.parametrize('field,value', [('concurrency', 0), ('concurrency', True),
    ('queue_depth', 0), ('execution', ''), ('callable_scope', ''), ('node_concurrency', False)])
def test_source_map_normalization_rejects_the_same_invalid_policy(field, value):
    with pytest.raises((TypeError, ValueError, DataflowError)):
        normalize_arguments('map', 'lazy', {field: value})


@pytest.mark.parametrize('method,arguments', [
    ('repartition', {'num_blocks': True}), ('repartition', {'num_blocks': 1.5}),
    ('repartition', {'num_blocks': 2, 'shuffle': 1}),
    ('random_shuffle', {'num_blocks': '2'}), ('sort', {'key': 'id', 'boundaries': [float('inf')]}),
    ('iter_batches', {'batch_size': 1.5}), ('iter_batches', {'prefetch_batches': -1}),
    ('iter_batches', {'drop_last': 1}), ('limit', {'limit': False}),
])
def test_static_declaration_rejects_values_rejected_by_public_api(method, arguments):
    function = getattr(data.Dataset, method)
    bound = inspect.signature(function).bind(None, **arguments)
    bound.apply_defaults()
    facts = dict(bound.arguments)
    kind = {'random_shuffle': 'shuffle'}.get(method, method)
    with pytest.raises((TypeError, ValueError)):
        normalize_arguments(kind, 'action' if method == 'iter_batches' else 'lazy', facts)
    with pytest.raises((TypeError, ValueError)):
        getattr(data.range(1), method)(**arguments)


@pytest.mark.parametrize('release_fails', [False, True])
def test_unreturned_materialization_is_released_if_action_cleanup_fails(monkeypatch, release_fails):
    from demiflow.execution.action_driver import services
    from demiflow.execution.journal import run_telemetry
    from demiflow.execution.outputs import terminals
    events = []
    failure = RuntimeError('action cleanup failed')
    def close():
        events.append('action')
        raise failure
    def release():
        events.append('release')
        if release_fails:
            raise ValueError('unpin failed')
    result = SimpleNamespace(release=release)
    handle = SimpleNamespace(close=close, _execution=object())
    request = SimpleNamespace(kind='materialize', arguments={}, observe=None)
    monkeypatch.setattr(services, 'resolve_action_runtime', lambda r: (None, None))
    monkeypatch.setattr(dataflow_api, 'execute_action', lambda *a, **kw: handle)
    monkeypatch.setattr(terminals, 'deliver_action_result', lambda *a, **kw: result)
    monkeypatch.setattr(run_telemetry, 'record_execution_metadata', lambda *a: None)
    with pytest.raises(RuntimeError) as caught:
        dataflow_api._run_dataset_action(request)
    assert caught.value is failure
    assert events == ['action', 'release']
    if release_fails:
        assert any('unpin failed' in note for note in failure.__notes__)


@pytest.mark.parametrize('fail_at', ['registration', 'scope_exit'])
def test_sdk_releases_materialization_if_checked_handoff_fails(monkeypatch, fail_at):
    from demiflow.execution.pipeline import checked
    events = []
    failure = ValueError('checked handoff failed')
    result = SimpleNamespace(row_count=1, blocks=(), release=lambda: events.append('release'))
    def materialized(handle):
        assert handle is result
        if fail_at == 'registration':
            raise failure
    @contextmanager
    def action(*a, **kw):
        yield SimpleNamespace(source=None, plan=None, materialized=materialized)
        if fail_at == 'scope_exit':
            raise failure
    @contextmanager
    def selection(*a):
        yield
    @contextmanager
    def observation(*a):
        yield SimpleNamespace(complete=lambda **kw: None)
    monkeypatch.setattr(checked, 'action', action)
    monkeypatch.setattr(dataset_runtime, '_selected_executor', selection)
    monkeypatch.setattr(dataset_runtime, 'observe_action', observation)
    monkeypatch.setattr(dataflow_api, 'make_action_request', lambda *a, **kw: object())
    monkeypatch.setattr(dataflow_api, 'run_dataset_action', lambda r: result)
    with pytest.raises(ValueError) as caught:
        dataset_runtime._materialize(object(), SimpleNamespace(source=None, plan=None))
    assert caught.value is failure
    assert events == ['release']


@pytest.mark.parametrize('fail_at', [None, 'registration', 'scope_exit'])
def test_public_items_handle_has_one_owner_after_checked_handoff(monkeypatch, fail_at):
    from demiflow.data.execution_contract import InputSpec
    from demiflow.execution.executors.base import prepare_public_items
    from demiflow.execution.pipeline import checked

    events = []
    failure = RuntimeError('input handoff failed')
    handle = SimpleNamespace(release=lambda: events.append('release'))
    executor = SimpleNamespace(prepare_input=lambda request: handle)
    def materialized(actual):
        assert actual is handle
        if fail_at == 'registration':
            raise failure
    @contextmanager
    def action(*args, **kwargs):
        yield SimpleNamespace(materialized=materialized)
        if fail_at == 'scope_exit':
            raise failure
    monkeypatch.setattr(checked, 'action', action)
    if fail_at is None:
        assert prepare_public_items(InputSpec('public_items', [{'id': 1}]),
                                    select_executor=lambda: executor) == (handle, executor)
        assert events == []
    else:
        with pytest.raises(RuntimeError) as caught:
            prepare_public_items(InputSpec('public_items', [{'id': 1}]),
                                 select_executor=lambda: executor)
        assert caught.value is failure
        assert events == ['release']


@pytest.mark.parametrize('arguments', [
    {'right_on': ['']}, {'right_on': [1]}, {'chunk_bytes': True}, {'chunk_bytes': 1.5}, {'suffix': 1},
])
def test_join_parameters_are_checked_before_planning(arguments):
    options = {'on': 'id', **arguments}
    left = data.range(1)
    right = data.range(1)
    with pytest.raises((TypeError, ValueError)):
        left.join(right, **options)
    with pytest.raises((TypeError, ValueError)):
        normalize_arguments('join', 'lazy', options)
    assert left._plan.is_empty and right._plan.is_empty


@pytest.mark.parametrize('arguments', [
    {'max_rows': True}, {'max_rows': 1.5}, {'output': ''}, {'output': 'group_last'},
    {'max_groups': 0}, {'buffer_bytes': False}, {'chunk_bytes': 1.5},
    {'on': ['id', 'id']}, {'on': ['']},
])
@pytest.mark.parametrize('flush_interval', [None, 1.0])
def test_finite_and_timed_grouping_share_passive_parameter_validation(arguments, flush_interval):
    from demiflow.data.flow_grouping import normalize_grouping
    options = dict(on='id', max_rows=32, output='items', chunk_bytes=32*1024**2,
                   flush_interval=flush_interval, max_groups=64, buffer_bytes=64*1024**2)
    options.update(arguments)
    with pytest.raises((TypeError, ValueError)):
        data.range(1).group_batches(**options)
    with pytest.raises((TypeError, ValueError)):
        normalize_grouping(options)


@pytest.mark.parametrize('arguments', [{'on': ['']}, {'on': [1]}, {'on': ['id', 'id']},
                                      {'chunk_bytes': True}, {'chunk_bytes': 1.5}])
def test_reducer_declaration_checks_fields_and_capacity_without_calling_reducer(arguments):
    options = {'on': 'id', 'chunk_bytes': 1024, **arguments}
    def reducer(*args):
        raise AssertionError('declaration called reducer')
    with pytest.raises((TypeError, ValueError)):
        data.range(1).reduce_by_key(reducer=reducer, **options)
    with pytest.raises((TypeError, ValueError)):
        normalize_arguments('reduce', 'lazy', options)


def test_valid_relational_declarations_preserve_all_original_values():
    left = data.range(1)
    right = data.range(1)
    result = left.join(right, on='id', right_on=[], how='left', suffix='', chunk_bytes=123)
    source = result._source
    assert source.left.executor is left._executor and source.right.executor is right._executor
    assert (source.on, source.right_on, source.how, source.suffix, source.chunk_bytes) == (
        ('id',), ('id',), 'left', '', 123)
    finite = left.group_batches('id', max_rows=2, output='rows')
    timed = left.group_batches('id', max_rows=2, output='rows', flush_interval=1)
    assert finite._source.max_rows == 2 and finite._source.output == 'rows'
    assert timed._plan.operations[-1].on == ('id',)
    assert timed._plan.operations[-1].output == 'rows'


def test_agent_exposes_and_forwards_the_declared_shared_controls():
    from demiflow.agent import AgentConfig
    from demiflow.environment import OperatorEnvironment
    from demiflow.operator_llm.parser import parse_prompt_pack
    from compile_contract_corpus import PACK
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(resources='resources'), {}, 1000)
    controls = dict(concurrency=2, node_concurrency=3, concurrency_group='shared', request_policy='paid')
    signature = inspect.signature(data.Dataset.map_agent)
    assert all(name in signature.parameters for name in controls)
    declared = data.range(1).map_agent('enrich', config=config, inputs={'payload': 'id'},
                                      output='answer', **controls)
    operation = declared._plan.operations[-1]
    assert operation.stream_options.concurrency == 2
    assert operation.stream_options.node_concurrency == 3
    assert operation.stream_options.concurrency_group == 'shared'
    assert declared._stages[-1]._request_policy == 'paid'


def test_write_does_not_read_arbitrary_target_schema_descriptors(monkeypatch):
    from demiflow.execution.outputs import sinks
    from demiflow.data.datasink import Datasink
    class Target(Datasink):
        @property
        def schema(self):
            raise AssertionError('write declaration evaluated target descriptor')
    monkeypatch.setattr(sinks, 'check_write_declaration', lambda *args, **kwargs: None)
    target = Target()
    result = data.range(1).write(target, mode='append', output_ref='result')
    assert result._plan.operations[-1].target is target
