"""Post-review Q3/R4 contracts against real14 storage and lifetime code.

The snapshot, wire registry, v5 completion and v8 channel tests use actual
providers. Explicit root-fault doubles and the numerical OriginalWindow test
account exercise only public boundaries; they are not end-to-end evidence.
The physical store, resident mutation, closure ownership and GC remain real.
"""
from dataclasses import replace
import gc as python_gc
import time
import weakref

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_14_contract_followthrough import original_store


@pytest.fixture
def snapshot_contract():
    """Use16's real required residual and actual weak-reference lifecycle."""
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
    snapshot = NativeHoldingSnapshot(0, (), non_native_retained_bytes=512)
    assert weakref.ref(snapshot)() is snapshot
    with pytest.raises(TypeError):
        NativeHoldingSnapshot(0, ())
    return NativeHoldingSnapshot


class OriginalWindow:
    """Test-only09 public account: complete snapshots, real parent union/residual.

    Retains authenticated numeric facts, never a hidden pin on snapshot/body.
    This is not a claim that09's complete production Q3 consumer has passed.
    """
    def __init__(self, limit):
        self.limit = limit
        self.owners = {}
        self.refs = {}
        self.maximum = 0
    @staticmethod
    def size(owners):
        ordinary = sum(value[2] for value in owners.values())
        layouts, spans = {}, []
        for _, holdings, _ in owners.values():
            for _, identity, parent, layout in holdings:
                layouts[identity] = layout
                spans.extend(parent)
        body, high = 0, 0
        for low, stop in sorted(spans):
            body += max(0, stop - max(low, high))
            high = max(high, stop)
        return ordinary + sum(layouts.values()) + body
    @property
    def used(self):
        return self.size(self.owners)
    def __call__(self, owner, snapshot):
        key = id(owner)
        value = (snapshot.revision, tuple((k, f.identity, f.parent_spans, f.layout_bytes)
                  for k, f in snapshot.holdings), snapshot.non_native_retained_bytes)
        if key in self.owners:
            before = self.owners[key]
            assert value[0] >= before[0]
            if value[0] == before[0]:
                assert value == before
        proposed = dict(self.owners, **{})
        proposed[key] = value
        size = self.size(proposed)
        if size > self.limit:
            raise DataflowError('CAPACITY_PENDING', 'Original complete resident window rejected growth')
        self.owners[key] = value
        if key not in self.refs:
            self.refs[key] = weakref.ref(owner, lambda ref: self.owners.pop(key, None))
        self.maximum = max(self.maximum, size)


def blocks(store, bounds):
    from demiflow.execution.storage.segments import RecordBlocks
    return RecordBlocks(store, bounds, 'p', check_stop=lambda: None)


def test_q3_ordinary_metadata_changes_revision_and_rejected_growth_keeps_state(tmp_path, snapshot_contract):
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        before = owner.native_holdings(bounds=bounds)
        assert before.non_native_retained_bytes > 0 and not before.holdings
        assert owner.native_holdings(bounds=bounds) is before
        meter.limit = meter.used
        with pytest.raises(DataflowError, match='resident window'):
            owner.retain_columns(('ordinary-' + 'x' * 4096,))
        assert owner.columns is None and owner.native_holdings(bounds=bounds) is before
        meter.limit = bounds.max_resident_bytes
        owner.retain_columns(('ordinary-' + 'x' * 4096,))
        after = owner.native_holdings(bounds=bounds)
        assert after.revision > before.revision
        assert after.non_native_retained_bytes > before.non_native_retained_bytes
        assert not after.holdings
        owner.close()


def test_q3_old_snapshot_pins_native_after_close_until_every_old_view_drops(tmp_path, snapshot_contract):
    import pyarrow as pa
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        parent = pa.record_batch({'x': list(range(1000))})
        owner.append_arrow_batch(parent.slice(1, 2), durable=False)
        old = owner.native_holdings(bounds=bounds)
        assert old.holdings and old.non_native_retained_bytes < parent.get_total_buffer_size()
        owner.close()
        closed = owner.native_holdings(bounds=bounds)
        assert closed.holdings and meter.used >= parent.get_total_buffer_size()
        del old
        python_gc.collect()
        assert owner.native_holdings(bounds=bounds).holdings  # closed still pins it.
        del closed
        python_gc.collect()
        latest = owner.native_holdings(bounds=bounds)
        assert not latest.holdings
        assert latest.non_native_retained_bytes > 0  # The original forest is still a real object.
        del latest, owner
        python_gc.collect()
        assert meter.used == 0


def test_q3_capture_and_saver_share_parent_but_own_their_ordinary_residual(tmp_path, snapshot_contract):
    import pyarrow as pa
    from types import SimpleNamespace as NS
    from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
    from demiflow.execution.storage.segments import RecordBlocks
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        parent = pa.record_batch({'x': list(range(4096))})
        owner.append_arrow_batch(parent.slice(0, 1), durable=False)
        one = meter.used
        capture = capture_record_blocks(owner, bounds=bounds)
        assert 0 < meter.used - one < parent.get_total_buffer_size()
        saver = restore_record_blocks(capture, services=NS(store=store, bounds=bounds),
                                      frame_call=None, blocks_type=RecordBlocks)
        for item in (owner, capture, saver):
            sample = item.native_holdings(bounds=bounds)
            assert sample.holdings and sample.non_native_retained_bytes > 0
            del sample
        owner.close(); capture.close()
        assert saver.native_holdings(bounds=bounds).holdings
        saver.flush()
        assert not saver.native_holdings(bounds=bounds).holdings
        saver.close()
        del item, saver, capture, owner
        python_gc.collect()
        assert meter.used == 0


def test_q3_plain_capture_residual_and_borrowed_metadata_are_not_native(tmp_path, snapshot_contract):
    from demiflow.execution.storage.block_capture import capture_record_blocks
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        initial = owner.native_holdings(bounds=bounds)
        with owner.hold_metadata({'plain': b'x' * 3000}):
            held = owner.native_holdings(bounds=bounds)
            assert not held.holdings and held.non_native_retained_bytes >= 3000
            assert held.revision > initial.revision
        capture = capture_record_blocks(owner, bounds=bounds)
        frozen = capture.native_holdings(bounds=bounds)
        assert not frozen.holdings and frozen.non_native_retained_bytes > 0
        assert capture.native_holdings(bounds=bounds) is frozen
        capture.close(); owner.close()


@pytest.fixture
def wire_registry():
    """The actual16 version set is the only GC format authority."""
    from demiflow.execution.contracts.dataflow_codec import RUNTIME_WIRE_SCHEMAS
    assert type(RUNTIME_WIRE_SCHEMAS) is frozenset
    assert {'demiflow.runtime_wire.v13', 'demiflow.runtime_wire.v14'} <= RUNTIME_WIRE_SCHEMAS
    return RUNTIME_WIRE_SCHEMAS


def test_graph_v5_wire13_real_ack_gc_and_cold_recovery(tmp_path, monkeypatch, wire_registry):
    from demiflow.execution.contracts import dataflow_codec as wire
    from test_module_13_recovery_members import _exercise_members
    original, seen = wire.wire_artifact_roots, []
    def observe(frame, *, type_name, bounds):
        if type_name == 'DataflowGraph':
            seen.append((frame['schema'], frame['payload']['schema']))
        return original(frame, type_name=type_name, bounds=bounds)
    monkeypatch.setattr(wire, 'wire_artifact_roots', observe)
    _exercise_members(tmp_path)
    assert ('demiflow.runtime_wire.v13', 'demiflow.dataflow_graph.v5') in seen


@pytest.mark.parametrize('media', ['application/x-demiflow-graph-v3', 'application/json'])
@pytest.mark.parametrize('version', ['supported', 'unknown'])
def test_gc_registry_controls_both_entry_points_without_prefix_acceptance(tmp_path, monkeypatch, wire_registry, media, version):
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.storage import gc
    from demiflow.execution.contracts.errors import UnprovenGC
    from test_module_14_closure_decisions import put, trace, hold, release, collect, reopen
    with original_store(tmp_path) as (journal, store, bounds):
        child = put(store, b'new format original material')
        schema = 'demiflow.runtime_wire.v14' if version == 'supported' else 'demiflow.runtime_wire.v999'
        value = {'schema': schema, 'type': 'DataflowGraph', 'payload': {'original_material': child.digest}}
        def roots(frame, *, type_name, bounds):
            assert frame == value and type_name == 'DataflowGraph'
            if version == 'unknown':
                pytest.fail('Unknown registry version reached provider')
            return (child,)
        monkeypatch.setattr(wire, 'wire_artifact_roots', roots)
        root = put(store, value, media)
        if version == 'unknown':
            with pytest.raises(UnprovenGC):
                trace(journal, root, bounds)
            assert not journal.artifact_owners(child, limit=8)[0]
            return
        assert hold(journal, root, 'r4-root', bounds).present
        assert trace(journal, root, bounds) == {(r.store_id, r.digest) for r in (root, child)}
        collect(journal, store, bounds)
        journal, cold = reopen(journal, store, bounds)
        try:
            assert (child.store_id, child.digest) in trace(journal, root, bounds)
            release(journal, root, 'r4-root')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


@pytest.mark.parametrize('carrier', ['completion', 'generic_completion', 'channel'])
def test_r4_complete_material_projection_is_consumed_from_original_provider(tmp_path, monkeypatch, wire_registry, carrier):
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.exchange import dataflow_channels as channels
    from test_module_14_closure_decisions import put, trace, hold, release, collect
    with original_store(tmp_path) as (journal, store, bounds):
        origin_input = put(store, b'original upstream input')
        boundary = put(store, b'original downstream limit boundary')
        value = dict(schema='demiflow.runtime_wire.v14', type='WorkCompletion',
                     payload={'schema': 'demiflow.work_completion.v5', 'original': 'closed-provider-value'})
        if carrier == 'channel':
            value = dict(schema='demiflow.channel_state.v8', original='closed-provider-value')
            media = 'application/vnd.demiflow.channel_state.v8'
            def roots(document, *, media_type, bounds):
                assert document == value and media_type == media
                return origin_input, boundary
            monkeypatch.setattr(channels, 'channel_material_refs', roots)
        else:
            media = WORK_COMPLETION_MEDIA if carrier == 'completion' else 'application/json'
            def roots(document, *, type_name, bounds):
                assert document == value and type_name == 'WorkCompletion'
                return origin_input, boundary
            monkeypatch.setattr(wire, 'wire_artifact_roots', roots)
        root = put(store, value, media)
        assert hold(journal, root, 'r4-completion', bounds).present
        assert trace(journal, root, bounds) == {(r.store_id, r.digest) for r in (root, origin_input, boundary)}
        release(journal, root, 'r4-completion')
        collect(journal, store, bounds)
        assert journal.storage_usage() == 0


def test_q3_same_frame_does_not_add_legacy_retained_over_complete_residual(tmp_path, snapshot_contract):
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(12 * 1024)
        def frame(function, *args, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=meter.limit,
                            retained=meter.used + _frame_retained, **kwargs)
        owner.bind_native_accounting(meter, bounds=bounds)
        owner.bind_frame_accounting(frame, metadata_accounted=False)
        owner.prepare_blocks()
        owner.retain_columns(('x' * 6000,))
        assert owner.retained_bytes + meter.used > meter.limit
        assert owner.prepare_blocks() == [('p', -1)]
        assert 0 < meter.used <= meter.limit
        owner.close()


def test_q3_repeated_complete_snapshot_and_one_byte_less_reject_before_mutation(tmp_path, snapshot_contract):
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        original = OriginalWindow(bounds.max_resident_bytes)
        next_limit = [None]
        def account(provider, snapshot):
            if next_limit[0] is not None:
                values = dict(original.owners)
                values[id(provider)] = (snapshot.revision, (), snapshot.non_native_retained_bytes)
                original.limit = original.size(values) + next_limit[0]
                next_limit[0] = None
            original(provider, snapshot)
        owner.bind_native_accounting(account, bounds=bounds)
        before = owner.native_holdings(bounds=bounds)
        account(owner, before)
        account(owner, before)
        next_limit[0] = -1
        with pytest.raises(DataflowError, match='resident window'):
            owner.retain_columns(('exact original column',))
        assert owner.columns is None and owner.native_holdings(bounds=bounds) is before
        next_limit[0] = 0
        owner.retain_columns(('exact original column',))
        assert owner.columns == ('exact original column',) and original.used <= original.limit
        owner.close()


def test_q3_unknown_tail_close_preserves_actual_prefix_and_residual(tmp_path, monkeypatch, snapshot_contract):
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.contracts.record_codec import encode_frame
    from test_runtime_v3_d import make_record
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        record = make_record(1, {'body': 'ordinary'}, bounds)
        owner.append(record, encode_frame(record, bounds))
        capture = capture_record_blocks(owner, bounds=bounds)
        before = capture.native_holdings(bounds=bounds)
        prefix = capture.tail.prefix
        close = prefix.close
        def unknown():
            raise OSError('original prefix close outcome unknown')
        with monkeypatch.context() as patch:
            patch.setattr(prefix, 'close', unknown)
            with pytest.raises(OSError, match='unknown'):
                capture.close()
        after = capture.native_holdings(bounds=bounds)
        assert after.non_native_retained_bytes >= before.non_native_retained_bytes
        assert capture.tail.prefix is prefix and capture.tail.rows == 1
        capture.close(); owner.close()


@pytest.mark.parametrize('failure', ['changed', 'cancel', 'missing_child', 'digest', 'deadline'])
def test_r4_root_failure_preserves_original_hold_and_charge(tmp_path, monkeypatch, wire_registry, failure):
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.errors import UnprovenGC
    from demiflow.execution.storage import gc
    from test_module_14_closure_decisions import put, hold, trace
    with original_store(tmp_path) as (journal, store, bounds):
        original = put(store, b'previous confirmed root')
        assert hold(journal, original, 'previous-ack', bounds).present
        child = put(store, b'current R4 material')
        value = {'schema': 'demiflow.runtime_wire.v14', 'type': 'WorkCompletion', 'payload': {'fixed': True}}
        def roots(frame, *, type_name, bounds):
            if failure == 'cancel':
                raise DataflowError('CANCELLED', 'Original root projection cancelled')
            if frame != value:
                raise DataflowError('FENCED', 'Changed frozen R4 carrier')
            return (child,)
        monkeypatch.setattr(wire, 'wire_artifact_roots', roots)
        root = put(store, {**value, 'extra': 1} if failure == 'changed' else value, WORK_COMPLETION_MEDIA)
        if failure == 'missing_child': (store._objects / child.key).unlink()
        if failure == 'digest': (store._objects / root.key).write_bytes(b'X' * root.size_bytes)
        charged = journal.storage_usage()
        with pytest.raises((DataflowError, UnprovenGC, OSError)):
            if failure == 'deadline':
                gc._Trace(journal, bounds, typed_roots=True, deadline=time.monotonic() - 1).walk(roots=(root,))
            else:
                trace(journal, root, bounds)
        assert journal.storage_usage() == charged
        assert journal.artifact_owners(original, limit=8)[0]


def test_q3_snapshot_final_release_and_sampling_serialize_across_threads(tmp_path, snapshot_contract):
    import pyarrow as pa
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        owner.append_arrow_batch(pa.record_batch({'x': list(range(100))}), durable=False)
        pins = [owner.native_holdings(bounds=bounds)]
        owner.close()
        start = Event()
        def release():
            assert start.wait(2)
            pins.clear()
            python_gc.collect()
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(release)
            start.set()
            for _ in range(20):
                assert owner.native_holdings(bounds=bounds).non_native_retained_bytes >= 0
            pending.result(timeout=5)
        assert not owner.native_holdings(bounds=bounds).holdings


def test_q3_native_rejection_keeps_initial_forest_and_revision_unchanged(tmp_path, snapshot_contract):
    import pyarrow as pa
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        before = owner.native_holdings(bounds=bounds)
        meter.limit = meter.used
        with pytest.raises(DataflowError):
            owner.append_arrow_batch(pa.record_batch({'x': [1]}), durable=False)
        assert not owner.blocks and owner.rows == owner.bytes == 0
        assert owner.native_holdings(bounds=bounds) is before
        owner.close()


def test_q3_capture_rejection_precedes_forest_copy_and_native_fork(tmp_path, monkeypatch, snapshot_contract):
    import pyarrow as pa
    from demiflow.execution.storage import block_capture
    from demiflow.execution.storage.segments import _NativeBatchHold
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        meter = OriginalWindow(bounds.max_resident_bytes)
        owner.bind_native_accounting(meter, bounds=bounds)
        owner.append_arrow_batch(pa.record_batch({'x': [1]}), durable=False)
        before = owner.native_holdings(bounds=bounds)
        meter.limit = meter.used + 1
        def forbidden(*args, **kwargs):
            pytest.fail('Capture allocated a new forest/pin before original admission')
        monkeypatch.setattr(block_capture, 'FrozenForest', forbidden)
        monkeypatch.setattr(_NativeBatchHold, 'fork', forbidden)
        with pytest.raises(DataflowError):
            block_capture.capture_record_blocks(owner, bounds=bounds)
        assert owner.native_holdings(bounds=bounds) is before
        del before
        python_gc.collect()
        owner.close()


@pytest.mark.parametrize('generic', [False, True])
def test_r4_real16_completion_v5_all_roots_survive_gc_and_cold_decode(tmp_path, generic):
    from dataclasses import asdict
    import json
    from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire, work_satisfaction as ws
    from test_module_16_post_review import downstream
    from test_module_16_fixtures import done, chunk
    from test_module_14_closure_decisions import put, trace, hold, release, collect, reopen
    with original_store(tmp_path) as (journal, store, bounds):
        origin = put(store, b'original origin chunk input')
        lease = put(store, b'original source lease')
        target = put(store, b'original target chunk input')
        value = d.thaw_json(downstream())
        value.pop('proof_digest')
        def actual_refs(node):
            if isinstance(node, dict):
                if set(node) == {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
                    return asdict(lease if node['key'] != 'c' * 64 else origin)
                return {key: actual_refs(item) for key, item in node.items()}
            if isinstance(node, (tuple, list)):
                return [actual_refs(item) for item in node]
            return node
        fact = ws.make_work_satisfaction(actual_refs(value), bounds=bounds)
        finished = done(chunk(input_ref=target), schema=d.WORK_COMPLETION_SCHEMA_V5,
            source_window_usage=(), completion_reason='terminal_satisfied', work_satisfactions=(fact,))
        raw = wire.encode_wire(finished, type_name='WorkCompletion', bounds=bounds)
        assert json.loads(raw)['schema'] == 'demiflow.runtime_wire.v14'
        root = put(store, raw, 'application/json' if generic else d.WORK_COMPLETION_MEDIA)
        expected = {(ref.store_id, ref.digest) for ref in (root, origin, lease, target)}
        assert trace(journal, root, bounds) == expected
        hold(journal, root, 'real-r4', bounds)
        collect(journal, store, bounds)
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == expected
            assert wire.decode_wire(b''.join(cold.read(root, max_bytes=root.size_bytes)),
                                    type_name='WorkCompletion', bounds=bounds) == finished
            release(journal, root, 'real-r4')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


def test_r4_real11_state_v8_origin_input_survives_gc_and_channel_restore(tmp_path):
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from test_module_11_demand_evidence import proof_for
    from test_whole_channel_completion import _channel, _physical, _services, _completion, _cut
    from test_module_14_closure_decisions import put, trace, hold, release, collect, reopen
    with original_store(tmp_path) as (journal, store, bounds):
        material = put(store, b'original demand origin input')
        spec = _channel('input', 'p', 'c')
        physical = _physical(store, (), spec)
        consumer = PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id('action-1', 1, 'stage-c', 'c'), 'stage-c', 'c', (), (material,))
        proof = proof_for(physical, spec, 'c', work=consumer)
        state = channels.open_channels((spec,), services=_services(store))
        state.record_demand_evidence(proof)
        cut = _cut(_completion(physical, {}, partition='c'))
        refs = channels.snapshot_channels(state, cut=cut, store=store)
        root = refs[spec.channel_id]
        assert root.media_type == 'application/vnd.demiflow.channel_state.v8'
        expected = {(ref.store_id, ref.digest) for ref in (root, material)}
        assert trace(journal, root, bounds) == expected
        hold(journal, root, 'real-v8', bounds)
        collect(journal, store, bounds)
        journal, cold = reopen(journal, store, bounds)
        try:
            restored = channels.restore_channels((spec,), refs, services=_services(cold))
            assert restored.snapshot_document(spec.channel_id)['demand_evidence'] == state.snapshot_document(spec.channel_id)['demand_evidence']
            assert trace(journal, root, bounds) == expected
            release(journal, root, 'real-v8')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


def test_q3_real09_codec_scope_does_not_recharge_registered_ordinary_residual(tmp_path):
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    with original_store(tmp_path) as (_, store, bounds):
        owner = blocks(store, bounds)
        frame = FrameWorkspace(12 * 1024, lambda _: None)
        owner.bind_native_accounting(lambda provider, snapshot: frame.account_native(
            provider, snapshot, bounds=bounds), bounds=bounds)
        with frame.business_scope():
            owner.retain_columns(('x' * 6000,))
            sample = owner.native_holdings(bounds=bounds)
            assert sample.non_native_retained_bytes > 6000
            assert frame.query() >= 0
            del sample
        owner.close()
        reference = weakref.ref(owner)
        del owner
        python_gc.collect()
        assert reference() is None and frame.native_bytes == 0
