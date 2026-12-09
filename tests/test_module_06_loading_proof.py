"""2026-12-04 loading-proof: actual 06 provider, codec and program loader."""
from dataclasses import replace
import pickle
import time
from types import SimpleNamespace

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal import program_codec as codec
from test_module_06_unified_decisions import env


def closure():
    captured = 5
    def transform(value, default=3, *, suffix=2):
        return value + default + suffix + captured
    return transform


class ColdActor:
    def __init__(self, value):
        raise AssertionError('loading executed the constructor')

    def __call__(self, value):
        return value + 2


@pytest.mark.parametrize('kind', ['fn', 'closure', 'actor', 'shared', 'private'])
def test_bounded_program_reconstruction_preserves_ordinary_declarations(kind):
    program = CallableSpec.create(closure())
    if kind == 'fn':
        program = closure()
    elif kind == 'actor':
        program = CallableSpec.create(ColdActor, fn_constructor_args=[4])
    elif kind == 'shared':
        program = (program, program)
    raw, retained, peak = codec.encode(program, maximum=32 * 1024**2)
    deadline = time.monotonic() + 30
    def load():
        return codec.decode(raw, loading_bytes=peak, deadline=deadline,
                            retained_bytes=retained, decode_peak_bytes=peak)
    result = load()
    if kind == 'actor':
        assert result.constructor_args == (4,)
        assert result.target.__call__(None, 3) == 5
    elif kind == 'shared':
        assert result[0] is result[1]
        assert result[0].target(1) == 11
    elif kind == 'fn':
        assert result(1) == 11
    else:
        assert result.target(1) == 11
        if kind == 'private':
            second = load()
            assert second is not result and second.target is not result.target
    with pytest.raises(DataflowError) as caught:
        codec.decode(raw, loading_bytes=peak - 1, deadline=deadline,
                     retained_bytes=retained, decode_peak_bytes=peak)
    assert caught.value.code == 'RESOURCE_INFEASIBLE'


def test_reducer_and_same_extent_allocation_attack_never_execute():
    calls = []
    class Dangerous:
        def __reduce__(self):
            calls.append('reduce')
            return bytearray, (1000000000,)
    with pytest.raises(DataflowError, match='hook'):
        codec.encode(Dangerous(), maximum=32 * 1024**2)
    assert calls == []
    # Built manually, so even producing the hostile fixture calls no reducer.
    raw = b'\x80\x04cbuiltins\nbytearray\nJ\x00\xca\x9a;\x85R.'
    with pytest.raises(DataflowError, match='passive recipe'):
        codec.analyse(raw, maximum=32 * 1024**2)


def test_stdlib_declarations_keep_original_identity_without_reconstructing_native_types():
    from contextlib import contextmanager
    from itertools import count

    @contextmanager
    def scope(value):
        yield value

    def callback(value):
        with scope(value) as start:
            return next(count(start))

    raw, retained, peak = codec.encode((callback, count), maximum=32 * 1024**2)
    restored, counter = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic() + 30,
        retained_bytes=retained, decode_peak_bytes=peak)
    assert restored(7) == 7 and counter is count
    # An artifact cannot ask the decoder to import even a stdlib module.
    with pytest.raises(DataflowError, match='already-loaded'):
        codec._resolve('itertools.not_loaded', 'count')


def test_expired_original_deadline_prevents_any_reconstruction(monkeypatch):
    raw, retained, peak = codec.encode(closure(), maximum=32 * 1024**2)
    monkeypatch.setattr(codec, 'analyse', lambda *a, **k: pytest.fail('decoded after deadline'))
    with pytest.raises(DataflowError) as caught:
        codec.decode(raw, loading_bytes=peak, deadline=time.monotonic() - 1,
                     retained_bytes=retained, decode_peak_bytes=peak)
    assert caught.value.code == 'DEADLINE_EXCEEDED'


def test_real_staging_query_and_loading_use_the_same_proof(env, monkeypatch):
    from test_runtime_v3_d import compile_programs, current_program_bounds
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.contracts.program_loading import validate_program_load_manifest
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    assert graph.schema == 'demiflow.dataflow_graph.v5'
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    from test_runtime_v3_c import make
    stages = (make('StageSpec', occurrences=tuple(n.occurrence_id for n in graph.nodes)),)
    read = env.store.read
    monkeypatch.setattr(env.store, 'read', lambda *a, **k: pytest.fail('pure loading query did IO'))
    proof = seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds)
    assert proof is not None and proof['loading_bytes'] > constants.size_bytes
    from demiflow.execution.seal.loading import compilation_loading_proofs
    occurrence, fact = next(iter(graph.program_loads.items()))
    changed_ref = replace(fact.manifest_ref, size_bytes=fact.manifest_ref.size_bytes + 1024)
    changed = replace(graph,
        nodes=tuple(replace(node, program_ref=changed_ref) if node.occurrence_id == occurrence else node
                    for node in graph.nodes),
        program_loads={**graph.program_loads, occurrence: replace(fact, manifest_ref=changed_ref)})
    changed_proof = seal.program_loading_bound(changed, stages, constants_ref=constants, bounds=bounds)
    assert changed_proof != proof
    with compilation_loading_proofs():
        for _ in range(2):
            assert seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds) == proof
            assert seal.program_loading_bound(changed, stages, constants_ref=constants, bounds=bounds) == changed_proof
    assert seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds) == proof
    with pytest.raises(TypeError):
        proof['loading_bytes'] = 0
    monkeypatch.setattr(env.store, 'read', read)
    deadline = time.monotonic() + 30
    for node in graph.nodes:
        if node.program_ref is None:
            continue
        manifest = seal._read_json(env.store, node.program_ref, max_bytes=bounds.max_control_bytes,
                                  media_type=seal.PROGRAM_MEDIA)
        validate_program_load_manifest(graph.program_loads[node.occurrence_id],
            manifest_ref=node.program_ref, loading=manifest['loading'], bounds=bounds)
        loaded = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
            store=env.store, bounds=bounds, loading_bytes=proof['loading_bytes'], deadline=deadline)
        assert loaded.kind in ('source', 'callable')


def test_facts_tampering_is_not_a_free_or_unknown_load(env):
    from test_runtime_v3_d import compile_programs, current_program_bounds
    from demiflow.execution.seal import plan as seal
    bounds = current_program_bounds(env.action)
    graph = seal.stage_dataflow_programs(compile_programs(env.action, bounds=bounds),
        action=env.action, store=env.store, bounds=bounds)
    fact = next(iter(graph.program_loads.values()))
    with pytest.raises(DataflowError):
        replace(fact, decode_peak_bytes=fact.retained_bytes - 1)


@pytest.mark.parametrize('variant', ['map_batches', 'aggregate', 'reduce', 'datasink',
                                     'selected_write', 'training', 'native_write', 'builtin', 'source', 'shared'])
def test_actual_declared_programs_load_without_activation(env, variant):
    from test_program_seal_membership import _compile_declaration_case
    from test_runtime_v3_c import make
    from demiflow.execution.seal import plan as seal
    compiled, bounds = _compile_declaration_case(env, variant)
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    stages = (make('StageSpec', occurrences=tuple(n.occurrence_id for n in (*graph.nodes, *graph.jobs))),)
    budget = seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds)
    assert budget is not None
    cache, loaded = {}, {}
    for node in (*graph.nodes, *graph.jobs):
        if node.program_ref is None:
            continue
        manifest = seal._read_json(env.store, node.program_ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
        result = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
            store=env.store, bounds=bounds, loading_bytes=budget['loading_bytes'],
            deadline=time.monotonic() + 30, shared_cache=cache)
        loaded[node.occurrence_id] = result
        if result.load_private is not None:
            copy = result.load_private()
            assert copy is not result.value
    if variant == 'shared':
        actors = [p.value for p in loaded.values() if p.kind == 'callable']
        assert len(actors) == 2 and actors[0].target is actors[1].target
    assert not (env.run_dir / 'never-created.lance').exists()
    assert not (env.run_dir / 'never-written').exists()
    assert not (env.run_dir / 'never-started').exists()


def test_arrow_schema_recipe_preserves_nested_types_metadata():
    import pyarrow as pa
    original = pa.schema([pa.field('items', pa.list_(pa.struct([
        pa.field('x', pa.decimal128(15, 2), metadata={b'original': b'field'})])), False),
        pa.field('at', pa.timestamp('us', 'UTC')), pa.field('tags', pa.map_(pa.string(), pa.int64()))],
        metadata={b'original': b'schema'})
    raw, retained, peak = codec.encode(original, maximum=32 * 1024**2)
    actual = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
                          retained_bytes=retained, decode_peak_bytes=peak)
    assert actual.equals(original, check_metadata=True)


def test_payload_original_pin_is_checked_before_reconstruction(monkeypatch):
    raw, retained, peak = codec.encode(closure(), maximum=32 * 1024**2, identities={'occ': {'code': 'original'}})
    monkeypatch.setattr(codec.types, 'FunctionType', lambda *a, **k: pytest.fail('reconstructed foreign pin'))
    with pytest.raises(DataflowError, match='original code pin'):
        codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
            retained_bytes=retained, decode_peak_bytes=peak, occurrence_id='occ', expected_pin={'code': 'foreign'})


def test_streaming_preparation_keeps_original_small_window_and_scratch_ownership(tmp_path, monkeypatch):
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.seal.program_pickle import stage_payload, load_private_payload
    from demiflow.execution.storage.scratch import KernelScratch
    from test_program_sealing_capacity import consumed
    payload = b'x' * (128 * 1024 + 7)
    with store_fixture(tmp_path, ceiling=512 * 1024) as (run, store, port):
        bounds = replace(store._bounds, max_resident_bytes=8192)
        original_files = store.open_file_slots
        writes, coexistence = [], []
        append, apply = KernelScratch.append, port.artifact
        def observed_append(scratch, raw):
            writes.append(len(raw))
            return append(scratch, raw)
        def observed_artifact(command):
            result = apply(command)
            pending = list((store.root / store.store_id / 'staging').glob('.pending-*'))
            if len(pending) == 2:
                physical = sum(path.stat().st_size for path in pending)
                assert consumed(run) >= physical
                coexistence.append((consumed(run), physical))
            return result
        monkeypatch.setattr(KernelScratch, 'append', observed_append)
        monkeypatch.setattr(port, 'artifact', observed_artifact)
        proof = {}
        ref = stage_payload(payload, store=store, media_type='application/x-program', bounds=bounds, proof=proof)
        assert writes and max(writes) <= 8192 and sum(writes) == ref.size_bytes
        assert coexistence and max(total for total, _ in coexistence) >= 2 * ref.size_bytes
        assert consumed(run) == ref.size_bytes and store.open_file_slots == original_files
        # Explicit future loading requirement; not added to preparation budget.
        loaded = load_private_payload(store, ref, loading_bytes=3*ref.size_bytes+proof['decode_peak_bytes'],
                                      deadline=time.monotonic()+30, proof=proof)
        assert loaded == payload
        assert not list((store.root / store.store_id / 'staging').iterdir())


@pytest.mark.parametrize('damage', ['profile', 'numbers', 'payload'])
def test_loader_refuses_tampered_materials_without_business_execution(env, monkeypatch, damage):
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
    from demiflow.execution.contracts.recovery_contract import document
    from test_runtime_v3_d import compile_programs, current_program_bounds
    bounds = current_program_bounds(env.action)
    graph = seal.stage_dataflow_programs(compile_programs(env.action, bounds=bounds),
        action=env.action, store=env.store, bounds=bounds)
    fact = next(iter(graph.program_loads.values()))
    manifest = seal._read_json(env.store, fact.manifest_ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
    if damage == 'profile':
        manifest['loading']['decoder_profile'] = 'unproven.decoder'
    elif damage == 'numbers':
        manifest['loading']['decode_peak_bytes'] += 1
    else:
        hostile = b'\x80\x04cbuiltins\nbytearray\nJ\x00\xca\x9a;\x85R.'
        payload = env.store.put([hostile], max_bytes=len(hostile), media_type=seal.PAYLOAD_MEDIA)
        manifest['payload_ref'] = manifest['loading']['payload_ref'] = artifact_reference_fields(payload)
    raw = document(manifest)
    ref = env.store.put([raw], max_bytes=len(raw), media_type=seal.PROGRAM_MEDIA)
    with pytest.raises(DataflowError):
        seal.verify_dataflow_program(ref, expected_pin=manifest['code_identity'], store=env.store,
            bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+30)
    assert not list((env.store.root / env.store.store_id / 'staging').iterdir())
    # The original immutable reference remains usable after every failed read.
    original = seal._read_json(env.store, fact.manifest_ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
    assert seal.verify_dataflow_program(fact.manifest_ref, expected_pin=original['code_identity'], store=env.store,
        bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+30).kind in ('source', 'callable')


def test_private_closure_keeps_original_deadline_and_releases_on_last_owner(env, monkeypatch):
    import gc
    import weakref
    from demiflow.execution.seal import plan as seal
    from test_runtime_v3_d import compile_programs, current_program_bounds
    bounds = current_program_bounds(env.action)
    graph = seal.stage_dataflow_programs(compile_programs(env.action, bounds=bounds),
        action=env.action, store=env.store, bounds=bounds)
    for fact in graph.program_loads.values():
        manifest = seal._read_json(env.store, fact.manifest_ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
        if manifest['kind'] == 'callable':
            break
    loaded = seal.verify_dataflow_program(fact.manifest_ref, expected_pin=manifest['code_identity'], store=env.store,
        bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+30)
    cutoff = time.monotonic() + 60
    with monkeypatch.context() as expired:
        expired.setattr(time, 'monotonic', lambda: cutoff)
        with pytest.raises(DataflowError) as failure:
            loaded.load_private()
        assert failure.value.code == 'DEADLINE_EXCEEDED'
    owner = {'original': loaded}
    reference = weakref.ref(loaded.value.target)
    del loaded
    gc.collect()
    assert reference() is not None
    owner.clear()
    gc.collect()
    assert reference() is None


# Pin the actual small actor program, independently of the test suite's
# transitive fixture imports. Production's 64-module source cap is unchanged.
from _loading_proof_program import LiveActor


def test_live_attempt_proof_is_passive_fenced_and_released_by_original_owner(env):
    import weakref
    import gc
    from demiflow.execution.seal import plan as seal, thread_programs
    from demiflow.execution.contracts.dataflow import ProgramDeclaration
    from demiflow.execution.contracts.recovery_contract import identity
    from test_runtime_v3_d import current_program_bounds
    bounds = current_program_bounds(env.action)
    actor = LiveActor()
    spec = CallableSpec.create(actor)
    declaration = ProgramDeclaration(identity('live-loading-contract'), spec, None, None, {})
    binding = thread_programs.owner(env.action)
    ref = seal._stage_one_program(declaration, store=env.store, bounds=bounds,
                                  live_binding=binding, force_live=True)
    manifest = seal._read_json(env.store, ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
    assert manifest['loading']['decoder_profile'] == codec.LIVE_PROFILE
    def load(owner=binding):
        return seal.verify_dataflow_program(ref, expected_pin=manifest['code_identity'], store=env.store,
            bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+30,
            live_binding=owner)
    assert load().value is spec
    with pytest.raises(DataflowError, match='absent|fenced'):
        load({**binding, 'attempt': binding['attempt'] + 1})
    actor.count += 1
    with pytest.raises(DataflowError, match='original passive seal'):
        load()
    reference = weakref.ref(actor)
    del actor, spec, declaration
    gc.collect()
    assert reference() is not None
    thread_programs.release(binding)
    gc.collect()
    assert reference() is None
    with pytest.raises(DataflowError):
        load()


def test_closed_declaration_loads_in_a_fresh_interpreter_without_business_import(tmp_path):
    import json
    import subprocess
    import sys
    from pathlib import Path
    spec = CallableSpec.create(closure())
    raw, retained, peak = codec.encode(spec, maximum=32 * 1024**2)
    payload = tmp_path / 'program.recipe'
    payload.write_bytes(raw)
    script = """
import sys,time,tracemalloc
from pathlib import Path
sys.path.insert(0, sys.argv[4])
from demiflow.execution.seal.program_codec import decode
raw=Path(sys.argv[1]).read_bytes()
retained,peak=int(sys.argv[2]),int(sys.argv[3])
tracemalloc.start()
program=decode(raw,loading_bytes=peak,deadline=time.monotonic()+30,
               retained_bytes=retained,decode_peak_bytes=peak)
assert program.target(1)==11
assert 'test_module_06_loading_proof' not in sys.modules
assert tracemalloc.get_traced_memory()[1] <= peak
"""
    result = subprocess.run([sys.executable, '-B', '-c', script, str(payload), str(retained), str(peak),
        str(Path(__file__).resolve().parents[1])], capture_output=True, text=True, timeout=40)
    assert result.returncode == 0, result.stdout + result.stderr


def test_public_loader_exact_window_and_original_stage_order(env):
    from test_runtime_v3_d import compile_programs, current_program_bounds
    from test_runtime_v3_c import make
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.seal.loading import program_retained_bound
    from demiflow.execution.contracts.control_memory import json_memory
    bounds = current_program_bounds(env.action)
    graph = seal.stage_dataflow_programs(compile_programs(env.action, bounds=bounds),
        action=env.action, store=env.store, bounds=bounds)
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    stages = tuple(make('StageSpec', stage_id='stage-' + str(index), occurrences=(n.occurrence_id,))
                   for index, n in enumerate(graph.nodes))
    proof = seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds)
    assert proof == seal.program_loading_bound(graph, tuple(reversed(stages)), constants_ref=constants, bounds=bounds)
    kept, retained = [], 0
    for fact in graph.program_loads.values():
        manifest = seal._read_json(env.store, fact.manifest_ref, max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
        exact = (4096 + 4 * fact.manifest_ref.size_bytes + 3 * json_memory(manifest, maximum=2**63-1)
                 + fact.decode_peak_bytes + 3 * fact.payload_ref.size_bytes)
        with pytest.raises(DataflowError) as failure:
            seal.verify_dataflow_program(fact.manifest_ref, expected_pin=manifest['code_identity'],
                store=env.store, bounds=bounds, loading_bytes=exact - 1, deadline=time.monotonic()+30)
        assert failure.value.code in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED')
        loaded = seal.verify_dataflow_program(fact.manifest_ref, expected_pin=manifest['code_identity'],
            store=env.store, bounds=bounds, loading_bytes=exact, deadline=time.monotonic()+30)
        kept.append(loaded)
        assert proof['loading_bytes'] - retained >= exact
        retained += program_retained_bound(fact)
    assert len(kept) == len(graph.program_loads) and proof['loading_bytes'] >= retained


def test_shared_function_globals_and_large_unused_slots_are_preserved():
    import types
    namespace = {'__name__': 'passive_test_module'}
    exec('counter = 0\ndef read(): return counter\ndef change():\n global counter\n counter += 1\n return read()\n', namespace)
    slots = type('Slotted', (), {'__slots__': tuple('s'+str(i) for i in range(200))})
    original = (namespace['read'], namespace['change'], [slots() for _ in range(20)])
    raw, retained, peak = codec.encode(original, maximum=32 * 1024**2)
    result = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
                         retained_bytes=retained, decode_peak_bytes=peak)
    assert result[0].__globals__ is result[1].__globals__
    assert result[1]() == 1 and result[0]() == 1 and result[1]() == 2
    assert len(result[2]) == 20 and len(type(result[2][0]).__slots__) == 200
    assert retained >= sum(type(value).__basicsize__ for value in result[2])


def test_private_large_unicode_preserves_original_single_buffer_peak(tmp_path):
    import tracemalloc
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.seal.program_pickle import load_private_payload
    value = 'a' * (4 << 20)
    raw, retained, peak = codec.encode(value, maximum=2**31)
    proof = dict(decoder_profile=codec.PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
    with store_fixture(tmp_path, ceiling=8 << 20) as (_, store, _):
        ref = store.put([raw], max_bytes=len(raw), media_type='application/octet-stream')
        tracemalloc.start()
        try:
            loaded = load_private_payload(store, ref, loading_bytes=3*len(raw)+peak,
                                           deadline=time.monotonic()+30, proof=proof)
            _, measured_peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    assert loaded == value
    assert measured_peak < len(raw) * 2.5


def test_captured_business_module_keeps_globals_and_verified_file_location(tmp_path):
    import types
    original = types.ModuleType('passive_business')
    original.__file__ = '/original/project/rules.py'
    exec('counter=0\ndef change():\n global counter\n counter+=1\ndef location(): return __file__\n', original.__dict__)
    raw, retained, peak = codec.encode(original, maximum=32 * 1024**2)
    mounted = tmp_path / 'mounted-rules.py'
    loaded = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
                         retained_bytes=retained, decode_peak_bytes=peak,
                         source_paths={'passive_business': mounted})
    assert loaded.change.__globals__ is loaded.__dict__
    loaded.change()
    assert loaded.counter == 1
    assert loaded.location() == loaded.__file__ == str(mounted)
    assert original.counter == 0 and original.__file__ == '/original/project/rules.py'


def test_runtime_annotations_preserve_union_generic_alias_and_none_type():
    from typing import Any
    namespace = {'Any': Any}
    exec('def transform(value: str | None, rows: list[dict[str, Any]], pair: tuple[int, ...]) -> type(None):\n return value or "empty"\n', namespace)
    original = namespace['transform']
    raw, retained, peak = codec.encode(original, maximum=32 * 1024**2)
    loaded = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
                         retained_bytes=retained, decode_peak_bytes=peak)
    assert loaded.__annotations__ == original.__annotations__
    assert loaded(None, [], ()) == 'empty'
    calls = []
    class ActiveMeta(type):
        def __hash__(self):
            calls.append('hash')
            return 1
    class Active(metaclass=ActiveMeta):
        pass
    with pytest.raises(DataflowError, match='unproved'):
        codec.encode(list[Active], maximum=32 * 1024**2)
    assert calls == []


def test_noquota_request_client_real_staging_and_loading_remain_passive(env, monkeypatch):
    from demiflow import RequestClient
    from test_request_client_resource import fetch
    from test_runtime_v3_d import compile_programs, current_program_bounds
    from test_runtime_v3_c import make
    from demiflow.execution.seal import plan as seal
    bounds = current_program_bounds(env.action)
    client = RequestClient('policy')
    declaration = CallableSpec.create(fetch, fn_kwargs={'client': client})
    compiled = compile_programs(env.action, specs=(declaration,), bounds=bounds)
    def forbidden(*a, **kw):
        pytest.fail('loading invoked a request client constructor/reducer')
    monkeypatch.setattr(RequestClient, '__reduce__', forbidden)
    monkeypatch.setattr(RequestClient, '__init__', forbidden)
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    stages = (make('StageSpec', occurrences=tuple(n.occurrence_id for n in graph.nodes)),)
    proof = seal.program_loading_bound(graph, stages, constants_ref=constants, bounds=bounds)
    assert proof is not None
    node, = (n for n in graph.nodes if n.kind == 'transform')
    manifest = seal._read_json(env.store, node.program_ref, media_type=seal.PROGRAM_MEDIA, max_bytes=bounds.max_control_bytes)
    loaded = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
        store=env.store, bounds=bounds, loading_bytes=proof['loading_bytes'], deadline=time.monotonic()+30)
    rebuilt = loaded.value.call_kwargs['client']
    assert type(rebuilt) is RequestClient and rebuilt.policy_ref == 'policy' and rebuilt._runtime is None
    with pytest.raises(DataflowError, match='current work'):
        rebuilt.stream('GET', 'https://example.invalid')
    client._runtime = object()
    with pytest.raises(DataflowError, match='bound request client'):
        codec.encode(client, maximum=32 * 1024**2)


def test_program_reader_keeps_original_recovery_depth_limit(env):
    import json
    from demiflow.execution.seal.read_budget import SealReadBudget
    from demiflow.execution.seal import plan as seal
    from test_runtime_v3_d import make_bounds
    bounds = make_bounds()
    assert bounds.max_depth == 8
    nested = None
    for _ in range(34):
        nested = [nested]
    raw = json.dumps({'code_identity': nested}).encode()
    ref = env.store.put([raw], max_bytes=len(raw), media_type=seal.PROGRAM_MEDIA)
    with pytest.raises(DataflowError, match='depth budget'):
        SealReadBudget(bounds, deadline=time.monotonic()+30).read_json(env.store, ref,
            media_type=seal.PROGRAM_MEDIA, max_bytes=bounds.max_control_bytes)


@pytest.mark.parametrize('opaque', [False, True], ids=['function-slots', 'sealed-private-class'])
def test_original_large_private_declaration_loads_in_original_small_bounds(env, opaque):
    # Isolate the real 06 boundary from lane K's unmigrated work-binding
    # fixture. Preserve D's original data, checkpoint and resident budgets.
    from test_runtime_v3_d import compile_programs, make_bounds
    from demiflow.execution.seal import plan as seal
    bounds = replace(make_bounds(), max_state_bytes=9661)
    lookup = 'x' * (128 * 1024)
    count = [0]
    def lookup_row(row):
        count[0] += 1
        return {'count': count[0], 'size': len(lookup)}
    class Lookup:
        def __init__(self, lookup):
            self.size, self.count = len(lookup), 0
        def __call__(self, row):
            self.count += 1
            return {'count': self.count, 'size': self.size}
    declaration = CallableSpec.create(Lookup, fn_constructor_args=[lookup]) if opaque else CallableSpec.create(lookup_row)
    graph = seal.stage_dataflow_programs(compile_programs(env.action, specs=(declaration,), bounds=bounds, batch_rows=2),
        action=env.action, store=env.store, bounds=bounds)
    node, = (n for n in graph.nodes if n.kind == 'transform')
    fact = graph.program_loads[node.occurrence_id]
    assert fact.payload_ref.size_bytes > bounds.max_state_bytes
    manifest = seal._read_json(env.store, node.program_ref, media_type=seal.PROGRAM_MEDIA, max_bytes=bounds.max_control_bytes)
    loaded = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
        store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+30)
    first = loaded.value.instantiate()
    other = loaded.load_private().instantiate()
    assert [first({}), first({}), other({})] == [{'count': n, 'size': len(lookup)} for n in (1, 2, 1)]
    assert bounds.max_depth == 8 and bounds.max_resident_bytes == 1 << 24


def test_original_f7_process_fixture_is_a_passive_supported_function(tmp_path):
    from pathlib import Path
    from test_code_pin_serialization import _crash_hook
    hook, marker = _crash_hook(tmp_path)
    raw, retained, peak = codec.encode(hook, maximum=32 * 1024**2)
    loaded = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
                         retained_bytes=retained, decode_peak_bytes=peak)
    assert loaded.__globals__['kill_owned_worker'].__globals__['Path'] is Path
    assert not marker.exists()  # The crash fixture was never activated.


def test_csv_read_options_keep_original_passive_fields_and_loading_window(monkeypatch):
    import pyarrow.csv as csv
    original = csv.ReadOptions(use_threads=False, block_size=4096, skip_rows=2,
        skip_rows_after_names=3, column_names=['first', '名字'], encoding='latin1')
    raw, retained, peak = codec.encode(original, maximum=1 << 20)
    actual = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+30,
        retained_bytes=retained, decode_peak_bytes=peak)
    for name in ('use_threads', 'block_size', 'skip_rows', 'skip_rows_after_names',
                 'column_names', 'autogenerate_column_names', 'encoding'):
        assert getattr(actual, name) == getattr(original, name)
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        codec.decode(raw, loading_bytes=peak-1, deadline=time.monotonic()+30,
            retained_bytes=retained, decode_peak_bytes=peak)


def test_attribute_name_does_not_capture_an_unrelated_driver_global():
    from types import SimpleNamespace
    class Unproved:
        def __getstate__(self):
            raise AssertionError('An unrelated global must not be inspected')
    namespace = {'__name__': 'passive_attribute_collision', 'request': Unproved(), 'increment': 3}
    exec('def transform(value):\n def nested(): return value.request() + increment\n return nested()\n', namespace)
    raw, retained, peak = codec.encode(namespace['transform'], maximum=32 << 20)
    restored = codec.decode(raw, loading_bytes=peak, deadline=time.monotonic()+10,
                          retained_bytes=retained, decode_peak_bytes=peak)
    assert 'request' not in restored.__globals__ and restored.__globals__['increment'] == 3
    assert restored(SimpleNamespace(request=lambda: 4)) == 7
