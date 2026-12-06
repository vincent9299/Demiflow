"""Finite-input windows divide the original grant, including recovery owners."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import InputPort
from test_runtime_v3_k import spec as make_spec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import finite_spool_windows
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def test_all_ports_and_recovery_owners_share_one_original_finite_memory_grant():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    spec = make_spec('join', {}, inputs=(
        InputPort('left', 'finite_complete', 'none', None), InputPort('right', 'finite_complete', 'none', None)))
    original = 64 * 1024
    result = finite_spool_windows(spec, bounds=bounds, memory_bytes=original)
    assert 0 < result['port_bytes'] < original
    assert (2 * result['port_bytes'] + result['recovery_input_bytes'] + result['recovery_output_bytes']
            + result['codec_bytes'] + result['execution_bytes']) <= original
    with pytest.raises(TypeError):
        result['port_bytes'] = original
    narrow = finite_spool_windows(spec, bounds=replace(bounds, max_resident_bytes=1024), memory_bytes=original)
    assert all(narrow[name] < result[name] for name in result)


def test_finite_window_rejects_unusable_or_non_original_grant_before_allocation():
    bounds = resolve_runtime_policy({}, {}, provider='local')[1]
    spec = make_spec('RepartitionOp', {}, inputs=(InputPort('main', 'finite_complete', 'none', None),))
    for value in (True, 0, -1, 2**63):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            finite_spool_windows(spec, bounds=bounds, memory_bytes=value)
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE'):
        finite_spool_windows(spec, bounds=bounds, memory_bytes=2)


@pytest.mark.parametrize('partitioned', [False, True])
def test_closed_fragment_proof_bounds_original_codec_without_clamping_to_batch(partitioned):
    from demiflow.execution.contracts.dataflow import ArtifactRef, Record, BlockPartition
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.contracts.record_codec import row_bytes
    from demiflow.execution.kernels.operator import finite_spool_record_bound
    from demiflow.execution.worker.checkpoint_budget import _closed_record_metadata
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    maximum = 2**63 - 1
    row = {'id': maximum - 1}
    payload = row_bytes(row, max_bytes=bounds.max_row_bytes)
    meta = _closed_record_metadata(policy=policy, block_partition=partitioned)
    value = Record('f' * 64, meta['sp'], None, row, payload, maximum,
                   ArtifactRef(**meta['s']),
                   block_partition=BlockPartition(**meta['bp']) if partitioned else None)
    expected = finite_spool_record_bound(bounds=bounds, policy=policy, payload_bytes=payload,
                                        block_partition=partitioned)
    raw = state_codec.record_fragment(value, max_bytes=bounds.max_batch_bytes, bounds=bounds)
    assert len(raw) + len(state_codec.RECORD_LIST_PREFIX) + len(state_codec.RECORD_LIST_SUFFIX) <= expected
    narrow = replace(bounds, max_batch_bytes=128)
    assert finite_spool_record_bound(bounds=narrow, policy=policy, payload_bytes=payload,
                                    block_partition=partitioned) == expected > narrow.max_batch_bytes


def memory_port(*, memory=1024 * 1024, spill=False, segment_rows=2):
    from test_runtime_v3_k import services
    from demiflow.execution.kernels.operator import _SpoolPort
    service = services(bounds=replace(resolve_runtime_policy({}, {}, provider='local')[1],
                                     max_resident_bytes=8 * 1024 * 1024))
    if spill:
        from test_module_09_contract_doubles import spill_services
        service=spill_services(service.store,service.bounds,service.bounds.max_spill_bytes)
    return _SpoolPort('main', service, segment_rows, memory_bytes=memory, allow_spill=spill)


def test_recovery_row_restore_installs_both_ports_and_cursors_atomically(monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.kernels.recovery_rows import RecoveryRows
    from test_runtime_v3_k import rec
    port = memory_port()
    kernel = SimpleNamespace(_services=port._services, _recovery_services=port._services,
        _finite_windows={'recovery_input_bytes': port._memory_bytes, 'recovery_output_bytes': port._memory_bytes})
    original = RecoveryRows(kernel)
    original.inputs.push(rec({'input': 1}))
    original.inputs.finish()
    original.outputs.push(rec({'output': 1}))
    original.outputs.finish()
    original.prepared = True
    image = original.snapshot()
    restored = RecoveryRows(kernel)
    empty = restored.inputs, restored.outputs
    monkeypatch.setattr(port._services.store, 'release', lambda *a, **k: pytest.fail('unadopted image released'))
    with pytest.raises(DataflowError, match='cursor'):
        restored.restore(dict(image, output_cursor=2))
    assert (restored.inputs, restored.outputs) == empty
    assert not restored.prepared and not restored.input_cursor and not restored.output_cursor
    assert not restored.inputs.count and not restored.outputs.count
    restored.restore(image)
    assert restored.prepared and restored.inputs.count == restored.outputs.count == 1
    assert list(restored.inputs.records()) == list(original.inputs.records())
    assert list(restored.outputs.records()) == list(original.outputs.records())
    with pytest.raises(DataflowError, match='already own'):
        restored.restore(image)


def test_memory_takeover_and_eoi_keep_original_records_without_encoding_or_io(monkeypatch):
    from test_runtime_v3_k import rec
    from demiflow.execution.contracts import state_codec
    port = memory_port()
    values = [rec({'value': index}, sequence=index) for index in range(5)]
    monkeypatch.setattr(state_codec, 'record_fragment', lambda *a, **k: pytest.fail('memory path encoded'))
    monkeypatch.setattr(port._services.store, 'put', lambda *a, **k: pytest.fail('memory path wrote'))
    for value in values:
        port.push(value)
    assert port.count == 5 and port._bytes == 0 and not port.eoi
    port.finish()
    assert port.eoi and not port._pending and len(port._refs) == 3
    assert all(actual is original for actual, original in zip(port.records(), values))
    with pytest.raises(DataflowError, match='spill permission'):
        port._flush(persist=True)


def test_ordering_reader_keeps_original_memory_port_in_p_without_charging_it_to_e(monkeypatch):
    from test_runtime_v3_k import rec
    port = memory_port()
    value = rec({'body': 'x' * 16000})
    port.push(value)
    port.finish()
    original = port.retained_resident_bytes
    assert original > 4096
    monkeypatch.setattr(port._services.store, 'read', lambda *a, **k: pytest.fail('memory input was read'))
    records, reader_held = port.bounded_order_records(port._services, 4096, 1024)
    assert reader_held < 1024 and port.retained_resident_bytes == original
    assert next(records) is value
    assert next(records, None) is None and port.retained_resident_bytes == original
    with pytest.raises(DataflowError, match='reader subwindow'):
        port.bounded_order_records(port._services, reader_held, 1024)


def test_ordering_reader_still_rejects_its_new_durable_decode_before_read(monkeypatch):
    from test_runtime_v3_k import rec
    port = memory_port(spill=True)
    port.push(rec({'body': 'x' * 16000}))
    port.finish()
    port._flush(persist=True)
    monkeypatch.setattr(port._services.store, 'read', lambda *a, **k: pytest.fail('oversized decode read'))
    records, _ = port.bounded_order_records(port._services, 4096, 1024)
    with pytest.raises(DataflowError, match='reader subwindow'):
        next(records)


def test_ordering_limit_only_narrows_conversion_and_keeps_memory_records(monkeypatch):
    from test_runtime_v3_k import rec
    port = memory_port(spill=True)
    record = rec({'body': 'x' * 16000})
    port.push(record)
    before = port.retained_resident_bytes
    monkeypatch.setattr(port._services.store, 'put', lambda *a, **k: pytest.fail('narrowing wrote'))
    port.limit_order_segments(4096)
    port.limit_order_segments(16384)
    assert port._order_write_window == 4096 and port.retained_resident_bytes == before
    assert list(port.records()) == [record]
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        port._flush(persist=True)
    assert port.count == 1 and list(port.records()) == [record]
    assert not port._services.store.objects and port._bytes == 0
    for maximum in (True, 0, -1, 2**63):
        with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
            port.limit_order_segments(maximum)


def test_ordering_accepted_conversion_uses_original_narrowed_window():
    from test_runtime_v3_k import rec
    port = memory_port(spill=True)
    values = [rec({'value': n}, sequence=n) for n in range(3)]
    port.limit_order_segments(65536)
    for record in values:
        port.push(record)
    port.finish()
    port._flush(persist=True)
    assert list(port.records()) == values and port.count == 3
    assert port._bytes > 0 and port._order_write_window == 65536


def test_memory_snapshot_is_independent_and_invalid_restore_is_transactional(monkeypatch):
    from test_runtime_v3_k import rec
    port = memory_port()
    values = [rec({'value': index}, sequence=index) for index in range(3)]
    for value in values:
        port.push(value)
    before = list(port._refs), list(port._pending), port.retained_resident_bytes
    monkeypatch.setattr(port._services.store, 'put', lambda *a, **k: pytest.fail('snapshot wrote'))
    snap = port.snapshot()
    assert (port._refs, port._pending, port.retained_resident_bytes) == before
    assert snap['pending'][0] == values[-1] and snap['pending'][0] is not values[-1]
    restored = memory_port()
    for broken in ({**snap, 'eoi': 1}, {**snap, 'count': 9}, {**snap, 'bytes': 1},
                   {**snap, 'foreign': 0}):
        with pytest.raises(DataflowError):
            restored.restore(broken)
        assert restored.count == 0 and not restored._refs and not restored._pending
    restored.restore(snap)
    assert list(restored.records()) == values
    restored.finish()
    assert list(restored.records()) == values


def test_memory_overflow_does_not_take_over_the_rejected_row():
    from test_runtime_v3_k import rec
    port = memory_port(memory=10000)
    admitted = []
    for index in range(100):
        value = rec({'body': 'x' * 1000}, sequence=index)
        try:
            port.push(value)
        except DataflowError as error:
            assert error.code == 'BUDGET_EXCEEDED'
            break
        admitted.append(value)
    else:
        pytest.fail('finite port admitted beyond its actual memory window')
    assert port.count == len(admitted) and list(port.records()) == admitted
    assert not port._services.store.objects


def test_explicit_spill_preserves_order_and_partial_failure_keeps_original_segments(monkeypatch):
    from test_runtime_v3_k import rec
    from demiflow.execution.contracts.dataflow import ArtifactRef
    port = memory_port(spill=True, segment_rows=1)
    values = [rec({'value': index}, sequence=index) for index in range(3)]
    for value in values:
        port.push(value)
    put = port._services.store.put
    calls = []
    def failing(chunks, **kwargs):
        calls.append(None)
        if len(calls) == 2:
            raise OSError('storage unavailable')
        return put(chunks, **kwargs)
    monkeypatch.setattr(port._services.store, 'put', failing)
    with pytest.raises(OSError, match='storage unavailable'):
        port._flush(persist=True)
    assert type(port._refs[0]) is ArtifactRef and type(port._refs[1]) is tuple
    assert port._bytes == port._refs[0].size_bytes and port.count == 3
    assert list(port.records()) == values
    first = port._refs[0]
    port._flush(persist=True)
    assert port._refs[0] is first and len(port._services.store.objects) == 3
    assert list(port.records()) == values


def test_native_rows_charge_original_body_once_and_release_only_own_references():
    from test_runtime_v3_k import rec
    from demiflow.execution.contracts.dataflow import BufferRowRef, describe_buffer_block, clone_record
    from demiflow.execution.contracts.buffer_layout import buffer_block_holding_facts
    port = memory_port(segment_rows=1)
    original = tuple(rec({'body': b'x' * 20000}, sequence=index) for index in range(3))
    block = describe_buffer_block(original, bounds=port._services.bounds)
    values = tuple(clone_record(value, inline=BufferRowRef(block, index)) for index, value in enumerate(original))
    port.push(values[0])
    first = port.retained_resident_bytes
    port.push(values[1]); port.push(values[2])
    assert port.retained_resident_bytes - first < block.resident_bytes
    assert port._holding.blocks[buffer_block_holding_facts(block).identity][1] == 3
    port.release()
    assert not port._holding.blocks and not port._refs
    assert values[1].inline['body'] == b'x' * 20000


def test_native_parent_interval_counts_keep_overlapping_live_owners_until_last_exit():
    from demiflow.execution.kernels.operator import _SpoolHolding
    spans, delta = _SpoolHolding._change_span([], 10, 30, 1)
    assert delta == 20
    spans, delta = _SpoolHolding._change_span(spans, 20, 40, 1)
    assert delta == 10
    spans, delta = _SpoolHolding._change_span(spans, 10, 30, -1)
    assert delta == -10 and sum(b - a for a, b, _ in spans) == 20
    spans, delta = _SpoolHolding._change_span(spans, 20, 40, -1)
    assert delta == -20 and not spans


def test_plain_complete_input_projection_covers_all_actual_segment_descriptors():
    from test_runtime_v3_k import rec
    from demiflow.execution.kernels.operator import finite_spool_input_bound
    from demiflow.execution.contracts.record_codec import retained_record_bytes, record_body_facts
    from demiflow.execution.contracts import state_codec
    port = memory_port(segment_rows=1)
    values = tuple(rec({'value': index}, sequence=index) for index in range(20))
    for value in values:
        record_body_facts(value, port._services.bounds, need='all')
    actual = max(retained_record_bytes(value, port._services.bounds) for value in values)
    frame = max(len(state_codec.record_fragment(value, max_bytes=port._services.bounds.max_batch_bytes))
                for value in values)
    maximum = finite_spool_input_bound(rows=len(values), record_bytes=frame,
        material_bytes=actual, segment_rows=8192, bounds=port._services.bounds)
    for value in values:
        port.push(value)
    port.finish()
    assert port.retained_resident_bytes <= maximum


def test_closed_ordering_view_drops_original_input_without_waiting_for_cycle_gc():
    import gc
    import weakref
    from test_runtime_v3_k import rec
    was_enabled = gc.isenabled()
    gc.disable()
    port = memory_port()
    try:
        row = rec({'id': 3})
        reference = weakref.ref(row)
        port.push(row)
        port.finish()
        records, _ = port.bounded_order_records(port._services, 4096, 1024)
        assert next(records) is row
        records.close()
        del records, row
        port.release()
        assert reference() is None, 'Closed ordering view still pins its original transport row'
    finally:
        port.release()
        if was_enabled:
            gc.enable()
