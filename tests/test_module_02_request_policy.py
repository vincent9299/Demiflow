"""Named policies remain passive until explicit RequestClient resources execute."""
from pathlib import Path

import pytest

import demiflow
from demiflow import RequestClient, data
from demiflow.data.plan import CallableSpec, FilterOp, FlatMapOp, MapStreamOptions, PredictOp
from demiflow.execution.pipeline.run_context import RunContext
from test_request_client_kernel import config
from test_request_client_resource import server


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def forbidden(*args, **kwargs):
    raise AssertionError('declaration invoked the source or callable')


def forbidden_field(x):
    raise AssertionError('declaration invoked the field callback')


@pytest.mark.parametrize('kind', ['map', 'flat_map', 'filter'])
@pytest.mark.parametrize('reference', ['', ' ', ' policy', 'policy ', True, 1, {}, 'x' * 257])
def test_public_policy_name_rejects_invalid_values_without_invocation(kind, reference):
    source = data.from_iter(forbidden)
    with pytest.raises(ValueError, match='request_policy'):
        getattr(source, kind)(forbidden, request_policy=reference)


@pytest.mark.parametrize('factory', [
    lambda ref: MapStreamOptions(request_policy=ref),
    lambda ref: FlatMapOp(CallableSpec(forbidden), request_policy=ref),
    lambda ref: FilterOp(CallableSpec(forbidden), request_policy=ref),
])
def test_direct_passive_declarations_validate_policy(factory):
    with pytest.raises(ValueError, match='request_policy'):
        factory({'concurrency': 3})
    assert factory('policy').request_policy == 'policy'
    assert factory(None).request_policy is None


@pytest.mark.parametrize('kind', ['map', 'flat_map', 'filter'])
def test_static_normalization_uses_same_policy_contract(kind):
    from demiflow.data.flow_contract import normalize_arguments

    with pytest.raises(ValueError, match='request_policy'):
        normalize_arguments(kind, 'lazy', {'request_policy': {}})
    assert normalize_arguments(kind, 'lazy', {'request_policy': 'policy'})['request_policy'] == 'policy'


def test_policy_is_retained_by_bound_map_and_original_model_declaration():
    from test_unified_model_map import recipe

    source = data.range(1)
    bound = source.map(forbidden_field, inputs={'x': 'id'}, output='value', request_policy='policy')
    assert bound._plan.operations[-1].stream_options.request_policy == 'policy'
    model = source.fit(recipe=recipe(cardinality='one_to_one')).select(steps=[1])
    predicted = source.map(model, inputs={'x': 'id'}, request_policy='policy')
    operation = predicted._plan.operations[-1]
    assert isinstance(operation, PredictOp)
    assert operation.fit is model.declaration and operation.request_policy == 'policy'
    with pytest.raises(ValueError, match='request_policy'):
        source.map(model, inputs={'x': 'id'}, request_policy={})


async def fetch(row, *, client):
    return {'value': (await client.request('GET', row['url'])).text}


async def fetch_bound(url, *, client):
    return (await client.request('GET', url)).text


async def expand(row, *, client):
    response = await client.request('GET', row['url'])
    return [{'value': response.text}, {'value': response.text + '!'}]


async def predicate(row, *, client):
    return (await client.request('GET', row['url'])).text == 'xx'


async def fail_before_second_request(row, *, client):
    if row['ordinal']:
        raise ValueError('unfinished original request pipeline')
    return await fetch(row, client=client)


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('kind', ['map', 'bound_map', 'flat_map', 'filter'])
def test_public_policy_uses_original_request_client_and_one_real_request(tmp_path, mode, kind):
    client = RequestClient('policy')
    with server() as (origin, calls):
        row = {'url': origin + '/ok'}
        with RunContext.start(tmp_path/'run', execution=config(origin, mode),
                              limits={'max_requests': 1, 'max_row_bytes': 65536}) as run:
            source = data.from_items([row])
            arguments = dict(fn_kwargs={'client': client}, request_policy='policy')
            if kind == 'bound_map':
                declared = source.map(fetch_bound, inputs={'url': 'url'}, output='value', **arguments)
            else:
                callback = {'map': fetch, 'flat_map': expand, 'filter': predicate}[kind]
                declared = getattr(source, kind)(callback, **arguments)
            assert run.position == 0 and not calls and client._runtime is None
            actual = declared.take_all(max_rows=3, max_bytes=65536)
            expected = ([row] if kind == 'filter' else
                        [{'value': 'xx'}, {'value': 'xx!'}] if kind == 'flat_map' else
                        [{**row, 'value': 'xx'}] if kind == 'bound_map' else [{'value': 'xx'}])
            assert actual == expected
            assert run.position == 1 and run.journal.budget_consumed('requests') == 1
        assert len(calls) == 1 and client._runtime is None


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('boundary', ['partial', 'final_heads', 'final_commit'])
def test_unknown_request_effect_reads_only_complete_original_result(tmp_path, monkeypatch, mode, boundary):
    from contextlib import nullcontext
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.seal.sealed_plans import load_execution_plan

    client = RequestClient('policy')
    with server() as (origin, calls):
        execution = config(origin, mode)
        def pipeline():
            rows = [{'url': origin + '/ok', 'ordinal': i}
                    for i in range(2 if boundary == 'partial' else 1)]
            return data.from_items(rows).map(fail_before_second_request,
                fn_kwargs={'client': client}, request_policy='policy').take_all(max_rows=3, max_bytes=65536)
        def interrupt(*args, **kwargs):
            raise RuntimeError('interrupt before original request publication')
        expected = (pytest.raises(ValueError, match='unfinished original request pipeline') if boundary == 'partial'
            else pytest.raises(RuntimeError, match='before original request publication') if boundary == 'final_heads'
            else pytest.raises(RuntimeError, match='after original action commit'))
        with monkeypatch.context() as patch, expected:
            if boundary == 'final_heads':
                patch.setattr(operator_execution, '_publish', interrupt)
            with RunContext.start(tmp_path / 'run', execution=execution,
                    limits={'max_requests': 2, 'max_row_bytes': 65536}) as run:
                reference = run.ref
                assert pipeline() == [{'value': 'xx'}]
                if boundary == 'final_commit':
                    # The action is confirmed but the enclosing run failed
                    # before completion. A completed run cannot resume.
                    raise RuntimeError('interrupt after original action commit')
        assert len(calls) == 1 and client._runtime is None
        sealed = load_execution_plan(reference.directory, 'action-1')
        assert sealed['physical'].recovery == 'delivery_only'
        assert any(node.kernel.effect == 'unknown_replay_forbidden' for node in sealed['graph'].nodes)
        def forbidden(*args, **kwargs):
            raise AssertionError('Request recovery recompiled the original plan')
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        expected = (pytest.raises(DataflowError, match='delivery-only.*no complete independent result')
                    if boundary == 'partial' else nullcontext())
        with expected, RunContext.resume(reference, execution=execution):
            assert pipeline() == [{'value': 'xx'}]
        assert len(calls) == 1 and client._runtime is None
