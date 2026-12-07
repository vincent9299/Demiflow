"""Metadata acceleration preserves historical bytes and preallocation limits."""
import hashlib
import json
import random

import pytest

from demiflow.execution.contracts.recovery_contract import document, identity, RecoveryContractError


def original_bytes(value):
    encoder = json.JSONEncoder(sort_keys=True, ensure_ascii=False, allow_nan=False,
                               separators=(',', ':'))
    return b''.join(part.encode('utf-8') for part in encoder.iterencode(value))


@pytest.mark.parametrize('value', [None, True, False, -0.0, -1.7976931348623157e308,
    5e-324, -(10**1000), '', '\x01' * 1000, '中🙂é\"\\\n' * 100,
    {'z': (False, None, -0.0), 'a': [{'value': 'hello'}]},
    {'中\"': ''.join(chr(i) for i in range(32))}, list(range(300))])
def test_fast_and_incremental_paths_have_identical_bytes_and_exact_limit(value):
    raw = original_bytes(value)
    assert document(value) == raw
    assert identity(value) == hashlib.sha256(raw).hexdigest()
    assert document(value, len(raw)) == raw
    with pytest.raises(RecoveryContractError, match='byte budget'):
        document(value, len(raw)-1)


def test_deterministic_nested_corpus_preserves_original_identity_bytes():
    rng = random.Random(48291)
    leaves = [None, True, False, -0.0, 0, -77, 1e-200, 1e200,
              '', 'abc', '中🙂', '\x00\"\\\n', 10**300]
    def value(depth):
        choice = rng.randrange(4) if depth else 0
        if choice == 0:
            return rng.choice(leaves)
        items = [value(depth-1) for _ in range(rng.randrange(5))]
        if choice == 1:
            return {str(i) + '中\"': item for i, item in enumerate(items)}
        return tuple(items) if choice == 2 else items
    for _ in range(512):
        item = value(4)
        assert document(item) == original_bytes(item)


@pytest.mark.parametrize('value,maximum', [
    ({'bad': float('nan')}, 1024), ({'bad': float('inf')}, 1024),
    ({1: 'bad'}, 1024), ({'bad': object()}, 1024),
    ([None] * 16385, 1024*1024), ('x' * 1025, 1024),
])
def test_original_structural_and_indivisible_limits_run_before_fast_encoding(monkeypatch, value, maximum):
    def forbidden(*args, **kwargs):
        raise AssertionError('invalid metadata reached the allocating encoder')
    monkeypatch.setattr(json, 'dumps', forbidden)
    with pytest.raises(RecoveryContractError):
        document(value, maximum)


def test_cycles_and_node_limit_are_still_bounded_before_encoding():
    cycle = []; cycle.append(cycle)
    with pytest.raises(RecoveryContractError, match='structural budget'):
        document(cycle)
    with pytest.raises(RecoveryContractError, match='structural budget'):
        document([[None] * 16384 for _ in range(5)])


def test_unpaired_surrogate_is_rejected_before_allocating_the_encoding(monkeypatch):
    with pytest.raises(UnicodeEncodeError):
        original_bytes({'value': '\ud800'})
    def forbidden(*args, **kwargs):
        pytest.fail('Invalid Unicode reached the allocating encoder')
    monkeypatch.setattr(json, 'dumps', forbidden)
    with pytest.raises(RecoveryContractError, match='invalid Unicode'):
        document({'value': '\ud800'})


def test_private_wire_projection_preserves_complete_frame_bytes_and_admission():
    from dataclasses import replace
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import make, bounds

    def previous(value, name, budget):
        payload = wire._project_payload(value, name, bounds=budget)
        frame = dict(schema=wire._frame_schema(name, payload), type=name, payload=payload)
        return frame, wire._measure_document(frame, budget)

    def outcome(function, *args):
        try:
            return function(*args)
        except DataflowError as error:
            return error.code

    budget = bounds()
    values = [(name, make(name)) for name in wire._WIRE_TYPES]
    values.extend(('SourceCursor', make('SourceCursor', offset={'value': value})) for value in (
        '中🙂é\"\\\n' * 10, '\x00' * 30, 10**300, [False, None, -0.0],
        [{'a': {'b': {'c': []}}}], {str(i): [i, i + .5] for i in range(100)}))
    for name, value in values:
        original = previous(value, name, budget)
        assert original == wire._project_frame(value, name, bounds=budget)
        assert len(original_bytes(original[0])) == original[1]
        for maximum in (1, 100, original[1] - 1, original[1], original[1] + 1):
            limit = replace(budget, max_control_bytes=maximum)
            assert outcome(previous, value, name, limit) == outcome(
                lambda item, kind, b: wire._project_frame(item, kind, bounds=b), value, name, limit)
        for depth in (1, 2, 3, 4, 5, 8):
            limit = replace(budget, max_depth=depth)
            assert outcome(previous, value, name, limit) == outcome(
                lambda item, kind, b: wire._project_frame(item, kind, bounds=b), value, name, limit)


def test_wire_projection_counts_the_detached_pass_after_caller_growth(monkeypatch):
    from types import MappingProxyType
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from test_runtime_v3_c import make, bounds
    value = make('SourceCursor', offset={'value': 'small'})
    original = wire._Projection.payload
    def growing(self, *args, **kwargs):
        if self.emit:
            object.__setattr__(value, 'offset', MappingProxyType({'value': 'x' * 4096}))
        return original(self, *args, **kwargs)
    monkeypatch.setattr(wire._Projection, 'payload', growing)
    with pytest.raises(DataflowError) as failure:
        wire.encode_wire(value, type_name='SourceCursor', bounds=bounds(max_control_bytes=1024))
    assert failure.value.code == 'BUDGET_EXCEEDED'


@pytest.mark.parametrize('kind', ['record', 'format', 'control', 'wire'])
def test_completed_metadata_measurements_release_workspace_without_cyclic_gc(kind):
    import gc
    import tracemalloc
    from demiflow.execution.contracts import record_codec, control_memory, dataflow_codec
    from test_runtime_v3_c import bounds
    value = {str(index): [index, 'value-' + str(index)] for index in range(32)}
    budget = bounds()
    measure = {
        'record': lambda: record_codec.metadata_bytes(value),
        'format': lambda: record_codec.metadata_structure_bound(value),
        'control': lambda: control_memory.json_memory(value, maximum=budget.max_control_bytes),
        'wire': lambda: dataflow_codec._measure_document(
            {'schema': 'schema', 'type': 'type', 'payload': value}, budget),
    }[kind]
    expected = measure()  # Warm imports before measuring retained workspace.
    enabled = gc.isenabled()
    gc.collect()
    gc.disable()
    tracemalloc.start()
    try:
        before, _ = tracemalloc.get_traced_memory()
        for _ in range(512):
            assert measure() == expected
        after, _ = tracemalloc.get_traced_memory()
        assert after - before < 65536
    finally:
        tracemalloc.stop()
        if enabled:
            gc.enable()
