"""Durable delivery bytes serve recovery without another payload publication."""
from contextlib import closing
from dataclasses import asdict
import json
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
from demiflow.execution.contracts.operator_checkpoint import inline_operator_segment, operator_unit_id, SEGMENT_MEDIA_TYPES
from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE, encode_frame
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.operator_replay import OperatorReplay
from demiflow.execution.storage.segments import segment_refs, RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA
from test_checkpoint_plan_storage import prepared
from test_operator_checkpoint_output import buffer, stream
from test_operator_checkpoint_execution import operator_store_capability
from test_runtime_v3_d import make_record


def save(frozen, store, bounds):
    return frozen.persist(store=store, partition_id='p', check_stop=lambda: None,
        frame_call=lambda fn, *a, **k: fn(*a, resident_bytes=bounds.max_resident_bytes, **k))


def test_many_borrowed_leaves_keep_a_bounded_readable_index(tmp_path):
    from dataclasses import replace
    from demiflow.execution.storage.segments import SegmentForest
    from demiflow.execution.storage.operator_records import OperatorRecords
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_runtime_v3_x import make_bounds
    bounds = replace(make_bounds(), max_depth=8)
    with store_fixture(tmp_path) as (_, store, _):
        record = make_record(0, {'answer': 'same original'}, bounds)
        raw = encode_frame(record, bounds)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
        forest = SegmentForest(store, bounds)
        for _ in range(128):
            forest.append(ref, rows=1, coalesce=True)
            assert len(forest.roots) <= bounds.max_depth + 1
        sealed = forest.seal()
        assert list(OperatorRecords(store, sealed, bounds=bounds)) == [record] * 128


@pytest.mark.parametrize('mixed', [False, True])
def test_borrowed_frames_replay_original_rows_and_fanout_without_payload_rewrite(tmp_path, monkeypatch, mixed):
    with prepared(tmp_path, data.range(6)) as (execution, _):
        bounds, store = execution._bounds, execution._store
        live = buffer(bounds, max_rows=6)
        routes = [stream('p0'), stream('p1')]
        records = [make_record(41, {'answer': 'original-' + str(i)}, bounds) for i in range(6)]
        for record in records:
            live.append(record, streams=routes)
        borrowed = []
        for start, end in ([(1, 3), (4, 6)] if mixed else [(0, 3), (3, 6)]):
            body = b''.join(encode_frame(record, bounds) for record in records[start:end])
            ref = store.put(iter((body,)), max_bytes=len(body), media_type=RECORD_FRAMES_MEDIA_TYPE)
            assert live.reuse_delivery(ref, records[start:end], stream=routes[0], first=start)
            assert not live.reuse_delivery(ref, records[start:end], stream=routes[1], first=start)
            borrowed.append(ref)
        frozen = live.capture(); live.accept(frozen)
        original, writes = store._publish_staged, []
        def observe(operation, staging, ref, **kwargs):
            writes.append(ref.media_type)
            return original(operation, staging, ref, **kwargs)
        monkeypatch.setattr(store, '_publish_staged', observe)
        try:
            outputs = save(frozen, store, bounds)
            assert len(outputs) == 2
            assert outputs[0]['segments'][0]['material'] == outputs[1]['segments'][0]['material']
            for output in outputs:
                actual = list(OperatorReplay(output['segments'][0], stream=output['stream'], represented=[[0, 1]],
                    store=store, bounds=bounds))
                assert actual == list(zip(records[1:], range(1, 6)))
            segment = inline_operator_segment(outputs[0]['segments'][0], outputs[0]['stream'], bounds=bounds)
            assert segment is not None
            assert not any(media in SEGMENT_MEDIA_TYPES for media in writes)
            leaves = list(segment_refs(store, ArtifactRef(**segment['records_ref']), bounds))
            assert all(ref in leaves for ref in borrowed)
            assert sum(media in (RECORDS_MEDIA, MATERIAL_RECORDS_MEDIA, RECORD_FRAMES_MEDIA_TYPE)
                       for media in writes) == (2 if mixed else 0)
        finally:
            frozen.close(); live.close()


def test_partial_interleaved_and_full_metadata_windows_use_original_saver(tmp_path):
    with prepared(tmp_path, data.range(4)) as (execution, _):
        bounds, store = execution._bounds, execution._store
        live = buffer(bounds, max_rows=4)
        records = [make_record(41, {'answer': i}, bounds) for i in range(4)]
        routes = [stream('p0'), stream('p1')]
        for i, record in enumerate(records):
            live.append(record, streams=[routes[i % 2]])
        body = b''.join(encode_frame(record, bounds) for record in records[::2])
        ref = store.put(iter((body,)), max_bytes=len(body), media_type=RECORD_FRAMES_MEDIA_TYPE)
        assert not live.reuse_delivery(ref, records[::2], stream=routes[0], first=0)
        live.memory_bytes = live.retained_bytes  # Optional metadata cannot borrow another grant.
        assert not live.reuse_delivery(ref, records[:1], stream=routes[0], first=0)
        frozen = live.capture(); live.accept(frozen)
        assert not live.reuse_delivery(ref, records[::2], stream=routes[0], first=0)
        try:
            for output in save(frozen, store, bounds):
                expected = records[::2] if output['stream'] == routes[0] else records[1::2]
                assert list(OperatorReplay(output['segments'][0], stream=output['stream'], represented=[],
                    store=store, bounds=bounds)) == list(zip(expected, range(2)))
        finally:
            frozen.close(); live.close()


@pytest.mark.parametrize('release_first', [False, True])
def test_body_release_and_producer_confirmation_transfer_custody_in_either_order(
        tmp_path, monkeypatch, operator_store_capability, release_first):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.storage.operator_gc import collect_retired_operator_material
    from test_checkpoint_window_sdk import separated
    from test_operator_checkpoint_remote import independent_unfused
    from test_operator_checkpoint_storage import worker_store
    from test_operator_checkpoint_journal import persist, saved_value
    separated(monkeypatch, 'durable')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    # Use the existing admitted durable-phase test envelope, unchanged.
    with worker_store(tmp_path, register_peers=False, preparation=dict(control_bytes=16 << 20, memory_bytes=768 << 20,
            scratch_bytes=256 << 20)) as (execution, ledger, candidate, work, client, saved_store, wire):
        bounds = execution._bounds
        unit_id = operator_unit_id(candidate['unit'], bounds=bounds)
        edge = next(edge for edge in ledger.graph.edges if edge.producer == candidate['unit']['occurrence_id'])
        spec = next(spec for spec in ledger.physical.exchanges if spec.edge_id == edge.edge_id)
        target = spec.consumer_partitions[0]
        route = dict(producer_unit_id=unit_id, edge_id=edge.edge_id, output_port=edge.output_port,
                     target_partition=target, route_epoch=spec.route_epoch)
        delivery = identity(['borrowed-output', work.work_id])
        records = [make_record(41, {'paid': i}, bounds) for i in range(3)]
        raw = b''.join(encode_frame(record, bounds) for record in records)
        with closing(execution._store.with_journal(client)) as original:
            with closing(original.scoped(None, bounds=bounds, operator_delivery_id=delivery)) as transport:
                ref = transport.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
            payload = dict(delivery_id=delivery, producer_partition=work.partition_id, target_partition=target,
                edge_id=edge.edge_id, route_epoch=spec.route_epoch, first_route_sequence=0, last_route_sequence=2,
                block=asdict(TransferBlock('demiflow.transfer_block.v1', delivery, 3,
                    sum(record.encoded_bytes for record in records), ref, None)))
            origin = tuple(candidate['origin'][key] for key in ('allocation_id', 'boot_id', 'work_id', 'assignment_epoch'))
            def release():
                ledger.retire_transport_material(ref, delivery_id=delivery, origin=origin, released=payload)
            def retired():
                with ledger.journal._connection() as db:
                    return db.execute('SELECT operator_writer_retired FROM runtime_dataflow_staging '
                        'WHERE operator_delivery_id=?', (delivery,)).fetchone()[0]
            collect = lambda: collect_retired_operator_material(execution._action, bounds=bounds)
            if release_first:
                release()
                from demiflow.execution.contracts.dataflow_errors import DataflowError
                with closing(original.scoped(None, bounds=bounds, operator_delivery_id=delivery)) as closed_writer:
                    with pytest.raises(DataflowError, match='cannot reopen'):
                        closed_writer.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
            assert retired() == 0 and collect()['removed'] == 0 and original.inspect(ref)
            live = buffer(bounds, unit_id=unit_id)
            for record in records:
                live.append(record, streams=[route])
            assert live.reuse_delivery(ref, records, stream=route, first=0)
            frozen = live.capture(); live.accept(frozen)
            try:
                outputs = save(frozen, saved_store, bounds)
                # An index alone is not custody: a concurrent collector must
                # still respect the original released transport writer.
                assert retired() == 0 and collect()['removed'] == 0 and original.inspect(ref)
                cid, _, _ = persist(execution, ledger, saved_value(candidate, outputs=outputs))
                assert ledger.confirm(cid)
                ledger.finish(cid)
                assert retired() == int(release_first)
                if not release_first:
                    release()
                assert retired() == 1 and collect()['removed'] == 0 and original.inspect(ref)
                assert list(OperatorReplay(outputs[0]['segments'][0], stream=route, represented=[],
                    store=original, bounds=bounds)) == list(zip(records, range(3)))
                from test_operator_checkpoint_journal import participants
                from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
                _, members = participants(execution, declare_only=True)
                consumer, consumer_work = members['terminal']
                ledger.register(consumer, work=consumer_work)
                incoming = dict(stream=route, input_port=edge.input_port,
                    represented=[[0, 3]], completed=[[0, 3]], pending=[])
                consumer_id, _, _ = persist(execution, ledger, saved_value(consumer, inputs=[incoming]))
                assert ledger.confirm(consumer_id)
                ledger.finish(consumer_id)
                assert ledger.retire_output(operator_stream_id(route), outputs[0]['segments'][0]['segment_id'])
                ledger.drain_retirements()
                assert collect()['removed'] >= 1 and not original.inspect(ref)
            finally:
                frozen.close(); live.close()
