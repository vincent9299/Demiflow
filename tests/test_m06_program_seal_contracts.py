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
from test_runtime_v3_d import ACTION, compile_programs, current_program_bounds, _stage_graph
from test_module_06_unified_decisions import env


def sealed_action(env):
    from test_module_06_unified_decisions import prepared_plan
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    graph, physical, sealed = prepared_plan(env, compiled=compiled)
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
    from demiflow.execution.seal import program_codec as codec
    raw, retained, peak = codec.encode({'original': 'value'}, maximum=32 * 1024**2)
    proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        def chunks():
            yield raw
            instant[0] = 2.0
        import cloudpickle
        monkeypatch.setattr(codec, 'decode', lambda *a, **k: pytest.fail('program decoded after deadline'))
        monkeypatch.setattr(time, 'monotonic', lambda: instant[0])
        with pytest.raises(DataflowError, match='original deadline'):
            load_payload(chunks(), store=store, payload_ref=ref, bounds=replace(store._bounds, timeout_ms=1000),
                loading_bytes=store._bounds.max_resident_bytes, deadline=1.0, proof=proof)
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_unpickle_resource_failure_is_not_misreported_as_corruption(tmp_path, monkeypatch):
    import pickle
    import cloudpickle
    from demiflow.execution.seal.program_pickle import load_payload
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.seal import program_codec as codec
    raw, retained, peak = codec.encode({'original': 'value'}, maximum=32 * 1024**2)
    proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
    with store_fixture(tmp_path) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type=seal.PAYLOAD_MEDIA)
        def fail(*a, **k):
            raise MemoryError('admitted process memory exhausted')
        monkeypatch.setattr(codec, 'decode', fail)
        with pytest.raises(MemoryError, match='memory exhausted'):
            load_payload([raw], store=store, payload_ref=ref, bounds=store._bounds,
                loading_bytes=store._bounds.max_resident_bytes, deadline=time.monotonic() + 30, proof=proof)
        assert not list((store.root / store.store_id / 'staging').iterdir())


@pytest.fixture
def business_module(tmp_path, monkeypatch):
    import importlib
    import sys
    import uuid
    name = 'seal_capture_' + uuid.uuid4().hex
    package = tmp_path / name
    package.mkdir()
    (package / '__init__.py').write_text('')
    (package / 'asset.bin').write_bytes(b'original declared asset')
    (package / 'rules.py').write_text(
        f'import {name}\n'
        'def transform(row):\n    return row\n'
        f'transform.__demiflow_package_files__ = {{{name!r}: ("asset.bin",)}}\n'
        'class Shared:\n'
        f'    __demiflow_package_files__ = {{{name!r}: ("asset.bin",)}}\n'
        '    def __call__(self, row):\n        return row\n'
        'from demiflow.data.aggregate import Count\n'
        'class Counter(Count):\n'
        f'    __demiflow_package_files__ = {{{name!r}: ("asset.bin",)}}\n'
        '    def aggregate_block(self, block):\n        raise AssertionError("must stay passive")\n')
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module(name + '.rules')
    try:
        yield module
    finally:
        for key in tuple(sys.modules):
            if key == name or key.startswith(name + '.'):
                sys.modules.pop(key)


def test_pin_uses_exact_capture_without_discovery_or_source_reread(business_module, monkeypatch):
    from pathlib import Path
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.seal import business_sources as sources
    spec = CallableSpec.create(business_module.transform)
    captured = sources.business_sources('callable', spec)
    captured_paths = {file.path for file in captured.values()}
    original = Path.read_bytes
    def refuse_reread(path):
        assert path not in captured_paths, 'identity reread captured business bytes'
        return original(path)
    monkeypatch.setattr(Path, 'read_bytes', refuse_reread)
    monkeypatch.setattr(sources, 'business_dependency_modules', lambda *_a, **_k: pytest.fail('second discovery'))
    pin = seal._code_identity_from_value('callable', spec, sources=captured)
    assert pin['imports'] == sources.source_identity(captured)
    assert pin['dependencies'] == {name: {'sha256': file.digest, 'bytes': file.size}
                                   for name, file in captured.items()}


def test_changed_file_after_capture_is_rejected_at_publication(business_module, tmp_path):
    from pathlib import Path
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.seal.business_sources import business_sources, source_identity, stage_sources
    from test_runtime_v3_artifact_accounting import store_fixture
    captured = business_sources('callable', CallableSpec.create(business_module.transform))
    path = Path(business_module.__file__)
    path.write_text(path.read_text() + '\n# changed after capture\n')
    pin = seal._code_identity_from_value('callable', CallableSpec.create(business_module.transform), sources=captured)
    assert pin['imports'] == source_identity(captured)
    with store_fixture(tmp_path / 'store') as (_, store, _):
        with pytest.raises(DataflowError, match='changed during sealing'):
            stage_sources(captured, store=store)


def test_new_complete_capture_does_not_claim_legacy_pin_equivalence(business_module):
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.seal.business_sources import business_sources, source_identity, PROJECT_IMPORTS
    spec = CallableSpec.create(business_module.transform)
    captured = business_sources('callable', spec)
    original = dict(import_policy=PROJECT_IMPORTS,
                    **seal._base_code_identity_from_value('callable', spec), imports=source_identity(captured))
    current = seal._code_identity_from_value('callable', spec, sources=captured)
    assert current['imports'] == original['imports']
    assert set(current['dependencies']) > set(original['dependencies'])
    assert not seal._matches_original_program('callable', spec, original)
    assert seal._matches_original_program('callable', spec, current)


def test_aggregate_methods_use_the_same_complete_capture(business_module, monkeypatch):
    from demiflow.execution.seal import business_sources as sources
    value = business_module.Counter()
    captured = sources.business_sources('aggregate', value)
    monkeypatch.setattr(sources, 'business_dependency_modules', lambda *_a, **_k: pytest.fail('method recapture'))
    pin = seal._code_identity_from_value('aggregate', value, sources=captured)
    expected = {name: {'sha256': file.digest, 'bytes': file.size} for name, file in captured.items()}
    assert expected
    assert all(method['dependencies'] == expected for method in pin['aggregates'][0]['methods'])


def test_shared_actor_members_are_not_captured_again_after_shared_payload(env, business_module, monkeypatch):
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.seal import business_sources as sources
    shared = business_module.Shared()
    spec = CallableSpec.create(shared)
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, specs=(spec, spec), bounds=bounds)
    capture = sources.business_sources
    calls = []
    def counted(kind, value, **kwargs):
        if kind == 'callable' and value.target is shared:
            calls.append(value)
        return capture(kind, value, **kwargs)
    monkeypatch.setattr(sources, 'business_sources', counted)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    assert len(calls) == 2
    nodes = [n for n in staged.nodes if n.kind == 'transform']
    assert len(nodes) == 2
    cache = {}
    for node in nodes:
        manifest = seal._read_json(env.store, node.program_ref, max_bytes=bounds.max_control_bytes,
                                   media_type=seal.PROGRAM_MEDIA)
        program = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
            store=env.store, bounds=bounds, shared_cache=cache, loading_bytes=(bounds).max_resident_bytes, deadline=time.monotonic() + (bounds).timeout_ms / 1000)
        assert program.value.instantiate()({'x': 1}) == {'x': 1}
    assert len(cache) == 1


def test_native_program_identity_binds_the_explicit_request_policy():
    from passive_identity_fixtures import declarations
    from demiflow.execution.seal.program_identity import operation_identity
    original = declarations()['map_embeddings:0']
    baseline = operation_identity(original)
    assert 'request_policy' not in baseline['policy']
    first = operation_identity(replace(original, request_policy='original-budget'))
    second = operation_identity(replace(original, request_policy='another-budget'))
    assert first['policy']['request_policy'] == 'original-budget'
    assert first != second
    first['policy'].pop('request_policy')
    # Only the new explicit field is added to the native policy projection.
    assert first['policy'] == baseline['policy']


def test_legacy_seal_keeps_original_bytes_and_honors_carrier_budget(tmp_path, legacy_seal_writer):
    from test_sealed_execution_bindings import _sealed, chain_fixture
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.execution.contracts.errors import PlanContractError
    fixture = chain_fixture()
    original = _sealed(tmp_path, legacy_seal_writer, fixture, fixture.ld['action_id'])
    sealed = load_sealed_plan(original.root, original.action_id, version='v2')
    assert sealed['logical_dag'] == original.fx.ld
    assert sealed['physical_plan'] == original.fx.pp
    with pytest.raises(PlanContractError) as error:
        load_sealed_plan(original.root, original.action_id, version='v2', _max_carrier_bytes=1)
    assert error.value.reason == 'artifact_too_large'
    assert load_sealed_plan(original.root, original.action_id, version='v2') == sealed


@pytest.mark.parametrize('failure', ['deadline', 'reader-cancel'])
def test_legacy_carrier_read_stops_on_original_deadline_or_reader_cancel(
        tmp_path, legacy_seal_writer, monkeypatch, failure):
    from pathlib import Path
    from demiflow.execution.seal import sealed_plans
    from test_sealed_execution_bindings import _sealed, chain_fixture
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    fixture = chain_fixture()
    original = _sealed(tmp_path, legacy_seal_writer, fixture, fixture.ld['action_id'])
    reader = _ReadonlyJournal(original.root)
    facts = reader.source_binding(original.action_id + '-sealed-plan')
    logical = original.root / facts['logical_dag_ref']['path']
    instant = [time.monotonic()]
    deadline = instant[0] + 10
    cancelled = False
    opened = []
    read_carrier = sealed_plans.read_plan_artifact

    def expire_within_original_read(directory, ref, **kwargs):
        # Fault the declared reader callback, not M14's choice of Path.open
        # versus no-follow os.open descriptors. Keep the real reader running.
        opened.append(Path(directory) / ref['path'])
        check = kwargs['check_read']
        checks = 0
        def while_reading():
            nonlocal checks, cancelled
            checks += 1
            if checks == 2:
                if failure == 'deadline':
                    instant[0] = deadline
                else:
                    cancelled = True
            check()
        kwargs['check_read'] = while_reading
        return read_carrier(directory, ref, **kwargs)

    def check_read():
        if cancelled:
            raise DataflowError('CANCELLED', 'original history reader cancelled')

    monkeypatch.setattr(sealed_plans, 'read_plan_artifact', expire_within_original_read)
    monkeypatch.setattr(time, 'monotonic', lambda: instant[0])
    monkeypatch.setattr(reader, 'check_read', check_read)
    with pytest.raises(DataflowError) as error:
        load_sealed_plan(original.root, original.action_id, version='v2',
                         _reader=reader, _deadline=deadline)
    assert error.value.code == ('BUDGET_EXCEEDED' if failure == 'deadline' else 'CANCELLED')
    assert opened == [logical]
