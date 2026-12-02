"""Seal reads and replay consume one caller's bounded, original facts."""
from dataclasses import replace
from types import SimpleNamespace as NS
import time

import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.record_schema import KEY, encode
from demiflow.execution.seal import plan as seal
from test_runtime_v3_d import ACTION, env, compile_programs, current_program_bounds, _stage_graph
from test_work_completion_contract import make_physical


def sealed_action(env):
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    physical = make_physical(ACTION, compiled.graph, env.store, bounds=bounds)
    graph = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    sealed = seal.seal_dataflow(env.action, graph, physical, store=env.store)
    return bounds, graph, physical, sealed


@pytest.mark.parametrize('media', [seal.CONSTANTS_MEDIA, seal.CODE_PIN_MEDIA, seal.PROGRAM_MEDIA])
def test_nested_membership_read_cannot_continue_after_reader_cancel(env, monkeypatch, media):
    bounds, _, _, _ = sealed_action(env)
    reader = env.run.journal
    cancelled = False
    seen = []
    read = env.store.read

    def check_read():
        if cancelled:
            raise DataflowError('CANCELLED', 'original reader cancelled')

    def read_then_cancel(ref, **kwargs):
        nonlocal cancelled
        assert not cancelled, 'nested loader issued another read after cancellation'
        seen.append(ref.media_type)
        for chunk in read(ref, **kwargs):
            if ref.media_type == media:
                cancelled = True
            yield chunk

    monkeypatch.setattr(reader, 'check_read', check_read, raising=False)
    monkeypatch.setattr(env.store, 'read', read_then_cancel)
    with pytest.raises(DataflowError, match='original reader cancelled'):
        seal.load_dataflow(env.run_dir, ACTION, store=env.store, bounds=bounds, _reader=reader)
    assert seen[-1] == media
    assert cancelled


def test_every_member_inspection_receives_original_deadline(env, monkeypatch):
    bounds, graph, physical, sealed = sealed_action(env)
    deadline = time.monotonic() + 30
    inspect = env.store.inspect
    received = []

    def checked(ref, *, deadline=None):
        received.append(deadline)
        return inspect(ref, deadline=deadline)

    monkeypatch.setattr(env.store, 'inspect', checked)
    assert seal.load_dataflow(env.run_dir, ACTION, store=env.store, bounds=bounds,
                              _deadline=deadline) == (graph, physical, sealed)
    assert received and set(received) == {deadline}


def test_literal_replay_requires_same_compiled_and_never_recompiles(env, monkeypatch):
    import demiflow.planning.dataflow_compile as compiler
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    node = next(node for node in compiled.graph.nodes if node.kind == 'source')
    original = encode(pa.schema([pa.field('x', pa.int64())], metadata={b'v': b'1'}), bounds=bounds)
    changed = encode(pa.schema([pa.field('x', pa.int64())], metadata={b'v': b'2'}), bounds=bounds)

    def with_schema(value):
        return replace(compiled.graph, nodes=tuple(
            replace(n, kernel=replace(n.kernel, configuration={**thaw_json(n.kernel.configuration), KEY: value}))
            if n is node else n for n in compiled.graph.nodes))

    graph = with_schema(original)
    monkeypatch.setattr(compiler, 'revalidate_action', lambda *_a, **_k: pytest.fail('second compile'))
    seal.validate_literal_schema_replay(None, graph, bounds=bounds, compiled=replace(compiled, graph=graph))
    with pytest.raises(DataflowError, match='schema differs'):
        seal.validate_literal_schema_replay(None, graph, bounds=bounds,
                                           compiled=replace(compiled, graph=with_schema(changed)))
    with pytest.raises(DataflowError, match='revalidation result'):
        seal.validate_literal_schema_replay(None, compiled.graph, bounds=bounds, compiled=None)


@pytest.mark.parametrize('routes,edges,exchanges', [([], [], []), (['a','b'], [], []), (['a'], ['e'], [])])
def test_graph_replay_reports_missing_or_ambiguous_routing(monkeypatch, routes, edges, exchanges):
    import demiflow.execution.seal.sealed_plans as plans
    declaration = {'nodes': ['original']}
    terminal = NS(occurrence_id='terminal', kernel=NS(configuration={'arguments': {'graph': declaration}}))
    nodes = [terminal, *(NS(occurrence_id=name, kernel=NS(configuration={'graph_route': {}})) for name in routes)]
    graph = NS(nodes=nodes, terminals=('terminal',),
               edges=[NS(edge_id=e, producer='a', consumer='terminal') for e in edges])
    physical = NS(exchanges=exchanges)
    action = NS(action_id='action-1', context=NS(directory='unused', journal=NS(source_binding=lambda _key: {})))
    monkeypatch.setattr(plans, 'load_execution_plan', lambda *_a, **_k: dict(graph=graph, physical=physical))
    with pytest.raises(DataflowError) as error:
        seal.validate_graph_replay(action, declaration, {'rows': 1, 'bytes': 1})
    assert error.value.code == 'INVALID_CONTRACT'


def test_payload_final_verification_cannot_extend_loading_deadline(tmp_path, monkeypatch):
    import pickle
    from demiflow.execution.seal.program_pickle import load_payload
    from test_runtime_v3_artifact_accounting import store_fixture
    instant = [0.0]
    raw = pickle.dumps({'original': 'value'})
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        def chunks():
            yield raw
            instant[0] = 2.0
        import cloudpickle
        monkeypatch.setattr(cloudpickle, 'load', lambda _stream: pytest.fail('pickle executed after deadline'))
        monkeypatch.setattr(time, 'monotonic', lambda: instant[0])
        with pytest.raises(DataflowError, match='original deadline'):
            load_payload(chunks(), store=store, payload_ref=ref, bounds=replace(store._bounds, timeout_ms=1000))
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_unpickle_resource_failure_is_not_misreported_as_corruption(tmp_path, monkeypatch):
    import pickle
    import cloudpickle
    from demiflow.execution.seal.program_pickle import load_payload
    from test_runtime_v3_artifact_accounting import store_fixture
    raw = pickle.dumps({'original': 'value'})
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        def fail(_stream):
            raise MemoryError('admitted process memory exhausted')
        monkeypatch.setattr(cloudpickle, 'load', fail)
        with pytest.raises(MemoryError, match='memory exhausted'):
            load_payload([raw], store=store, payload_ref=ref, bounds=store._bounds)
        assert not list((store.root / store.store_id / 'staging').iterdir())
