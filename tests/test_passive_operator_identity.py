"""Original identity bytes and passive boundaries across the 06/10 move."""
import ast
import hashlib
import json
from pathlib import Path

import pytest

from passive_identity_fixtures import declarations, refusals, actor
from demiflow.execution.compiler_support.dataflow_native import describe_operator
from demiflow.data.runtime_contract import RuntimeContractError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal.plan_facts import operation_facts, operation_capability
from demiflow.execution.seal.program_identity import describe
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS

_BASE = json.loads((Path(__file__).parent / 'fixtures/passive_identity_fc310.json').read_text())
_FETCH_ADDITIONS = json.loads((Path(__file__).parent / 'fixtures/passive_identity_fetch_additions.json').read_text())


def _record(call):
    try:
        raw = document(call())
        return {'ok': {'canonical': raw.decode(), 'sha256': hashlib.sha256(raw).hexdigest()}}
    except Exception as error:
        return {'error': type(error).__module__ + '.' + type(error).__qualname__, 'message': str(error)}


def _original_identity(name, call):
    actual = _record(call)
    if name in _FETCH_ADDITIONS:
        # Ordinary fetch now seals its real reference/bytes layout, policy and
        # fixed residency. Keep the original fixture byte-for-byte and verify
        # these reviewed additions exactly; all previous identity stays fixed.
        value = json.loads(actual['ok']['canonical'])
        for key, expected in _FETCH_ADDITIONS[name].items():
            if key == 'native':
                expected = {**expected, 'arguments': {**expected['arguments'], 'result_protocol': 'content-v2'}}
            assert value.pop(key) == expected
        actual = _record(lambda: value)
    return actual


@pytest.fixture(scope='module')
def cold():
    return declarations()


@pytest.mark.parametrize('name', [name for name in _BASE['values'] if not name.startswith('reject:')])
def test_original_fixed_identity_and_kernel_bytes(name, cold):
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    operation = cold[name]
    before = _BASE['values'][name]
    assert _record(lambda: operation_capability(operation)) == before['capability']
    assert _original_identity(name, lambda: operation_facts(operation)) == before['identity']
    assert _original_identity(name, lambda: describe_operator(operation, projection='operation_identity',
                                                            describe_value=describe)) == before['identity']
    def kernel():
        spec = compile_kernel_spec(operation, program_ref=None, bounds=PREFLIGHT_BOUNDS)
        return json.loads(encode_wire(spec, type_name='KernelSpec', bounds=PREFLIGHT_BOUNDS))
    actual = _record(kernel)
    native = json.loads(before['identity']['ok']['canonical']).get('native')
    if name in {'map_prompt:0', 'map_prompt_async_options:0', 'agentmap_async:0',
                'map_embeddings:0', 'map_embeddings_options:0'}:
        # D15 adds passive quota facts to the physical plan, never to business
        # identity. Compare its exact new field against the OLD fixed identity;
        # all other kernel bytes must remain the original snapshot.
        declaration = (json.loads(before['nested']['ok']['canonical'])['native_prompt']
                       if name == 'agentmap_async:0' else native.get('arguments', native))
        expected = [dict(route=None, group_max_requests=None,
            max_requests=declaration['max_requests'], http_error_retry=None, image=False)]
        encoded = json.loads(actual['ok']['canonical'])
        assert encoded['payload']['configuration'].pop('request_budgets') == expected
        actual = _record(lambda: encoded)
    encoded = json.loads(actual['ok']['canonical'])
    mode = encoded['payload']['configuration']['execution_contract'].pop('business_wait', None)
    expected_wait = ('work_retirement' if name in {'map_prompt:0', 'map_prompt_async_options:0',
        'map_embeddings:0', 'map_embeddings_options:0', 'agentmap_async:0',
        'map_fetch:0', 'map_fetch_bytes:0', 'map_search_web:0'} else None)
    assert mode == expected_wait
    pending = encoded['payload']['configuration']['execution_contract'].pop('pending_image', None)
    shapes = {'map_prompt:0': (1, 1), 'map_prompt_async_options:0': (1, 2),
              'map_embeddings:0': (16, 1), 'map_embeddings_options:0': (4, 2),
              'agentmap_async:0': (1, 1), 'map_lookup_lance:0': (1, 1),
              'map_fetch:0': (1, 1), 'map_fetch_bytes:0': (1, 1), 'map_search_web:0': (1, 1)}
    expected_shape = shapes.get(name)
    assert pending == (None if expected_shape is None else dict(input_rows=expected_shape[0],
        output_rows=expected_shape[0], concurrent_calls=expected_shape[1], material_refs=64,
        snapshot_pending=name in {'map_prompt:0', 'map_prompt_async_options:0',
                                  'map_embeddings:0', 'map_embeddings_options:0'}))
    # M10's explicit lifecycle/process facts are additions to the kernel
    # declaration, not changes to the fixed historical business identity.
    deferred = name in {'map_prompt:0', 'map_prompt_async_options:0', 'agentmap_async:0',
        'map_embeddings:0', 'map_embeddings_options:0', 'map_cached:0', 'map_fetch:0', 'map_fetch_bytes:0'}
    hooks = dict.fromkeys(('start', 'close', 'astart', 'astop', 'aclose'), None if deferred else False)
    if name in {'map_lookup_lance:0', 'map_search_vectors:0', 'map_search_web:0',
                'deduplicate:0', 'dedup-when-1', 'dedup-when-2'}:
        hooks.update(astart=True, aclose=True)
    if name in {'deduplicate:0', 'dedup-when-1', 'dedup-when-2'}:
        hooks['start'] = True
    if name == 'map_search_web:0':
        hooks['astop'] = True
    assert encoded['payload']['configuration']['execution_contract'].pop('lifecycle') == {
        'schema': 'demiflow.operator_lifecycle.v1', 'resolution': 'after_construct' if deferred else 'static',
        'hooks': hooks}
    assert encoded['payload']['configuration'].pop('process_lifecycle') == (
        [{'count': 1, 'inherited_files': 0, 'ipc_limit': 2 << 20}] if name == 'map_search_web:0' else [])
    config = encoded['payload']['configuration']
    original = json.loads(before['kernel']['ok']['canonical'])['payload']
    if encoded['payload']['kind'] in ('SearchWebOp', 'DeduplicateOp'):
        # These native row adapters return one original mapping. Their new
        # local image proof does not change the fixed business identity.
        assert config['execution_contract']['output_cardinality'] == 'one'
        config['execution_contract']['output_cardinality'] = original['configuration']['execution_contract']['output_cardinality']
    # Explicit reviewed physical-contract evolution; historical fixture bytes
    # and every unrelated semantic field remain fixed.
    if name == 'sort_descending:0':
        assert config.pop('codec_min_bytes') == 174761
    if name in {'map_embeddings:0', 'map_embeddings_options:0'}:
        assert config['binding_adapter']['adapter_id'] == 'demiflow.operator.embedding.detachable_http'
        config['binding_adapter']['adapter_id'] = original['configuration']['binding_adapter']['adapter_id']
        assert config['execution_contract']['instance_scope'] == 'instance'
        assert config['execution_contract']['output_cardinality'] == 'one'
        for key in ('instance_scope', 'output_cardinality'):
            config['execution_contract'][key] = original['configuration']['execution_contract'][key]
    if name in {'map_lookup_lance:0', 'map_search_vectors:0'}:
        assert config.pop('shared_instance_resident_bytes') == (8 if name == 'map_lookup_lance:0' else 10) << 20
    if name == 'map_search_web:0':
        assert encoded['payload']['profile']['requests']['memory_bytes'] == 143134720
        encoded['payload']['profile']['requests']['memory_bytes'] = original['profile']['requests']['memory_bytes']
    if name == 'map_lookup_lance:0':
        # Fixed-version handles/cache are reconstructible; a stateless lookup
        # has no mutable semantic snapshot or default 256 MiB state allowance.
        assert config['binding_adapter'] == {'adapter_id': 'demiflow.operator.MapOp.fixed_lookup', 'version': '1'}
        config['binding_adapter'] = original['configuration']['binding_adapter']
        assert encoded['payload']['state'] == 'none'
        encoded['payload']['state'] = original['state']
        for key, expected in {'instance_scope': 'work', 'snapshot_mode': 'none',
                              'state_ownership': 'none', 'row_local': True,
                              'output_cardinality': 'one', 'replay_equivalence': 'exact'}.items():
            assert config['execution_contract'][key] == expected
            config['execution_contract'][key] = original['configuration']['execution_contract'][key]
        assert encoded['payload']['profile']['requests']['memory_bytes'] == original['profile']['requests']['memory_bytes'] - (256 << 20)
        encoded['payload']['profile']['requests']['memory_bytes'] = original['profile']['requests']['memory_bytes']
    if name in _FETCH_ADDITIONS:
        from demiflow.execution.contracts.recovery_contract import identity
        declaration = _FETCH_ADDITIONS[name]['native']
        declaration = {**declaration, 'arguments': {**declaration['arguments'], 'result_protocol': 'content-v2'}}
        arguments = declaration['arguments']
        assert config['resource_budget']['declaration_digest'] == identity(['ordinary-fetch-v2',
            arguments['request'], arguments['output'], arguments['policy'], arguments['concurrency'],
            arguments['layout'], arguments['max_bytes'], arguments['result_protocol']])
        config['resource_budget']['declaration_digest'] = original['configuration']['resource_budget']['declaration_digest']
    actual = _record(lambda: encoded)
    assert actual == before['kernel']
    if 'nested' in before:
        assert _record(lambda: describe(actor(operation))) == before['nested']


def test_fixture_is_the_one_captured_before_production_changes():
    source = Path(__file__).with_name('passive_identity_fixtures.py').read_bytes()
    assert hashlib.sha256(source).hexdigest() == _BASE['fixture_sha256']
    assert _BASE['baseline_commit'] == 'fc3103721ff2f33add8432be2a851e1642dbbf8f'


@pytest.mark.parametrize('name', [name[7:] for name in _BASE['values'] if name.startswith('reject:')])
def test_forged_and_unknown_declarations_keep_original_refusals(name):
    operation = refusals()[name]
    expected = _BASE['values']['reject:' + name]
    assert _record(lambda: operation_capability(operation)) == expected['capability']
    assert _record(lambda: operation_facts(operation)) == expected['identity']
    if name == 'unknown-subclass':
        assert describe_operator(operation, projection='capability')['kind'] == 'unknown'


def test_identity_projections_never_enter_factories_runtime_budgets_or_business_io(monkeypatch):
    import sqlite3
    import socket
    import lance
    import demiflow.execution.compiler_support.dataflow_native as native
    import demiflow.execution.operator_bindings.dataflow_model_factory as factories
    import demiflow.execution.sources.snapshots as sources
    operations = declarations()
    def forbidden(*args, **kwargs):
        pytest.fail('passive identity reached a runtime factory, budget or business I/O')
    import demiflow.execution.operator_bindings.passive_facts as facts
    monkeypatch.setattr(facts, 'operator_declaration_facts', forbidden)
    monkeypatch.setattr(factories, 'native_model_declaration', forbidden)
    monkeypatch.setattr(sources, 'open_source_reader', forbidden)
    monkeypatch.setattr(sqlite3, 'connect', forbidden)
    monkeypatch.setattr(socket.socket, 'connect', forbidden)
    monkeypatch.setattr(lance, 'dataset', forbidden)
    monkeypatch.setattr(lance, 'write_dataset', forbidden)
    for operation in operations.values():
        assert isinstance(operation_facts(operation), dict)
    for name in ('map_prompt:0', 'agentmap_async:0'):
        assert 'native_prompt' in describe(actor(operations[name]))


def test_projection_parameters_cannot_install_business_callbacks():
    operation = declarations()['map:0']
    called = []
    def callback(value):
        called.append(value)
        raise AssertionError('must never be called')
    for projection in ('operation_identity', 'value_identity'):
        with pytest.raises(TypeError, match='original neutral'):
            describe_operator(operation, projection=projection, describe_value=callback)
        with pytest.raises(TypeError, match='runtime bounds'):
            describe_operator(operation, projection=projection, bounds=PREFLIGHT_BOUNDS,
                              describe_value=describe)
    with pytest.raises(TypeError, match='identity recursion'):
        describe_operator(operation, projection='capability', describe_value=describe)
    with pytest.raises(TypeError, match='requires bounds'):
        describe_operator(operation)
    with pytest.raises(ValueError, match='Unknown operator'):
        describe_operator(operation, projection='arbitrary')
    assert called == []


def test_domain_dedup_seal_preserves_closures_and_rejects_quota_drift(monkeypatch):
    import sqlite3
    from demiflow.operators.admission import seal_deduplicate_declaration, StreamAdmission
    values = declarations()
    first, second = (actor(values['dedup-when-' + str(n)]) for n in (1, 2))
    previous = first._deduplicate_declaration
    monkeypatch.setattr(sqlite3, 'connect', lambda *a, **k: pytest.fail('declaration opened state'))
    seal_deduplicate_declaration(first)
    assert first._deduplicate_declaration == previous != second._deduplicate_declaration
    assert describe_operator(first, projection='value_identity', describe_value=describe) is None
    first.quotas = [{'on': ['k'], 'limit': 1}]
    with pytest.raises(RuntimeContractError, match='policy differs'):
        seal_deduplicate_declaration(first)
    class Unknown(StreamAdmission):
        pass
    with pytest.raises(RuntimeContractError, match='native admission actor'):
        seal_deduplicate_declaration(object.__new__(Unknown))
    assert first._deduplicate_declaration == previous


def test_vector_factory_uses_its_original_domain_guard_without_seal_callback(monkeypatch):
    import demiflow.execution.seal.plan_facts as sealing
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    from dataclasses import replace
    value = declarations()['map_search_vectors:0']
    monkeypatch.setattr(sealing, 'operation_facts', lambda *a, **k: pytest.fail('factory returned to06'))
    assert native_model_declaration(value).target.__name__ == 'VectorSearch'
    with pytest.raises(RuntimeContractError, match='declared plan'):
        native_model_declaration(replace(value, query='changed'))
    with pytest.raises(RuntimeContractError, match='Backend option facts'):
        native_model_declaration(replace(value, native_options={'unsupported': True}))


def test_seal_operation_functions_have_only_the_approved_common_entry():
    import inspect
    for function in (operation_facts, operation_capability):
        tree = ast.parse(inspect.getsource(function))
        imports = [node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)]
        assert set(imports) <= {'demiflow.execution.compiler_support.dataflow_native',
                                'demiflow.execution.seal.program_identity'}
    tree = ast.parse(inspect.getsource(describe))
    domain = [node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
              and node.module and node.module.startswith('demiflow.operator_llm')]
    assert not domain


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_finite_operator_keeps_identity_and_state_on_both_carriers(tmp_path, mode):
    from demiflow import data
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    root = tmp_path / mode
    execution = ExecutionConfig(workers=3, partitions=1, worker_mode=mode, memory_bytes=512*1024**2)
    with RunContext.start(root / 'run', execution=execution, limits={'memory_bytes': execution.memory_bytes}):
        result = data.from_items([{'k': 'a', 'x': 1}, {'k': 'a', 'x': 2}, {'k': 'b', 'x': 3}]).deduplicate(
            'k', path=root / 'dedup', key='x', keep_duplicates=True).take_all(max_rows=3, max_bytes=65536)
    assert [row['deduplication']['status'] for row in result] == ['admitted', 'duplicate', 'admitted']
