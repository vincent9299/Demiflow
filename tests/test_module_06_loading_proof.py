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


class LiveActor:
    def __init__(self):
        import threading
        self.lock = threading.Lock()
        self.count = 0

    def __call__(self, row):
        return row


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
    from demiflow.execution.contracts.record_codec import json_metadata_memory_bound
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
        exact = (4096 + 4 * fact.manifest_ref.size_bytes + 3 * json_metadata_memory_bound(fact.manifest_ref.size_bytes)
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
