"""Measure finite spool writes against the bound used for transport selection."""
from dataclasses import replace

from demiflow.execution.contracts.dataflow import ProducerCompletion, Record
from demiflow.execution.contracts.record_codec import _encode_payload, decode_document, decode_frame, frame_parts
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_channels import seal_scope
from demiflow.execution.exchange.segments import seal_finite_blocks
from demiflow.execution.storage.segments import (
    MATERIAL_RECORDS_MEDIA, RecordBlocks, block_chunks, finite_spool_storage_bound, segment_refs,
)
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_finite_spool_bound_includes_live_copies_seal_versions_and_empty_producers(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=16 << 20) as (run, store, port):
        bounds = replace(port._bounds, max_row_bytes=128 << 10, max_control_bytes=8 << 10,
                         max_batch_bytes=256 << 10)
        material = store.put(iter((b'preexisting payload',)), max_bytes=32,
                             media_type='application/octet-stream')
        existing = consumed(run)
        charges, copies, grew = [], [], []
        apply, publish = port.artifact, store._publish_staged

        def observe_charge(command):
            reply = apply(command)
            charges.append(consumed(run) - existing)
            if command.kind == 'grow_staging':
                grew.append(command.size_bytes)
            return reply

        def observe_publication(operation, staging, ref):
            if ref.media_type == MATERIAL_RECORDS_MEDIA:
                sizes = [path.stat().st_size for path in staging.parent.glob('.pending-*-data')]
                copies.append(sizes)
                assert sizes == [ref.size_bytes, ref.size_bytes]
            return publish(operation, staging, ref)

        monkeypatch.setattr(port, 'artifact', observe_charge)
        monkeypatch.setattr(store, '_publish_staged', observe_publication)
        populated = RecordBlocks(store, bounds, 'p0', partitioned=False, check_stop=lambda: None)
        empty = RecordBlocks(store, bounds, 'p1', partitioned=False, check_stop=lambda: None)
        empty_ref, count = seal_finite_blocks(empty)
        assert count == 0
        assert 0 < max(charges) <= finite_spool_storage_bound(0, 1, bounds)
        assert not list(block_chunks(store, empty_ref, bounds))

        roots, records = [], []
        for sequence in range(4):
            value = {'payload': '\\"' * 15_000, 'offset': sequence}
            payload_bytes = len(_encode_payload(value, max_bytes=bounds.max_row_bytes))
            record = Record(identity(['row', sequence]), {'index': sequence}, None, value,
                            payload_bytes, sequence, material_refs=(material,))
            size, chunks = frame_parts(record, bounds, target='consumer')
            populated.append_parts(record, chunks, size=size)
            ref, count = seal_finite_blocks(populated)
            assert count == sequence + 1
            roots.append(ref)
            records.append(record)
        assert len(set(roots)) == len(copies) == 4
        assert grew
        last_ref = roots[-1]
        seal = seal_scope('scope', (ProducerCompletion('p0', 0, 'succeeded', 3, last_ref),
                                    ProducerCompletion('p1', 0, 'succeeded', -1, empty_ref)), store=store)
        assert store.inspect(seal)
        payload = b''.join(block_chunks(store, last_ref, bounds))
        assert len(list(segment_refs(store, last_ref, bounds))) == 4
        replayed = []
        for line in payload.splitlines(keepends=True):
            raw, metadata = decode_frame(line, bounds, finite=True)
            assert metadata['target'] == 'consumer'
            replayed.append(decode_document(raw, record_id=metadata['record_id'],
                                            sequence=metadata['sequence'], bounds=bounds))
        assert replayed == records
        assert max(charges) > len(payload)
        assert max(charges) <= finite_spool_storage_bound(len(records), 2, bounds)
        populated.close()
        empty.close()
