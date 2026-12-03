"""Actual source parents and reliable frames share one original passive proof."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pyarrow.csv as pacsv

from demiflow import data
from demiflow.data.sources import FileSource
from demiflow.execution.sources import snapshots as source
from demiflow.execution.contracts.record_codec import encode_frame, decode_frame, decode_document, retained_record_bytes
from demiflow.execution.worker.checkpoint_budget import (
    checkpoint_row_format_bound, checkpoint_work_windows, work_snapshot_bounds, chunk_snapshot_overhead,
)
from test_module_05_native_followthrough import fixture, collect
from test_runtime_v3_s import source_policy
from test_module_09_chunk_input_proof import prepared, identity_row
from test_chunk_checkpoint_bounds import candidate


def test_actual_native_parent_and_reliable_restore_fit_one_source_proof(tmp_path, source_openings):
    path = tmp_path / 'native.csv'
    path.write_text('x,s\n' + ''.join(f'{i},v{i}\n' for i in range(80)))
    snapshot, split, services = fixture(FileSource('csv', (str(path),),
        {'read_options': pacsv.ReadOptions(block_size=4096)}))
    graph = NS(nodes=(NS(kind='source', occurrence_id=snapshot.source_id,
        kernel=NS(kind=snapshot.kind, configuration={})),))
    args = dict(exchanges=(), sources=(snapshot,), splits=(split,),
                policy=source_policy(), bounds=services.bounds)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services, register_opening=source_openings.append)
    try:
        records = collect(reader)
    finally:
        source_openings[-1].close()
    # Format queries use the sealed facts even after the real source is gone.
    path.unlink()
    proof = checkpoint_row_format_bound(graph, **args)
    assert proof is not None
    frame, body, codec, layout = proof
    record = records[0]
    assert record.inline.block.resident_bytes > record.encoded_bytes
    assert record.inline.block.resident_bytes <= layout.backing_bytes
    assert retained_record_bytes(record, services.bounds) <= body
    raw = encode_frame(record, services.bounds)
    assert len(raw) <= frame
    document, outer = decode_frame(raw, services.bounds)
    restored = decode_document(document, record_id=outer['record_id'],
        sequence=outer['sequence'], bounds=services.bounds)
    assert restored.record_id == record.record_id
    assert dict(restored.inline) == dict(record.inline)
    assert retained_record_bytes(restored, services.bounds) <= body
    assert codec >= 2 * layout.backing_bytes
    assert checkpoint_row_format_bound(graph, **dict(args, sources=())) is None
    unknown = replace(snapshot, replay='attempt_only')
    assert checkpoint_row_format_bound(graph, **dict(args, sources=(unknown,))) is None


def test_original_native_graph_requires_sealed_source_in_each_passive_query(tmp_path):
    path = tmp_path / 'rows.csv'
    path.write_text('x\n1\n2\n3\n')
    dataset = data.read_csv(str(path), read_options=pacsv.ReadOptions(block_size=4096)).map(identity_row)
    with prepared(tmp_path, dataset, limits={'memory_bytes': 8 * 1024**3,
            'max_batch_bytes': 8 * 1024**2, 'max_row_bytes': 256,
            'max_scratch_bytes': 512 * 1024**2},
            options={'max_active_workers': 3, 'default_partitions': 1}) as execution:
        graph, physical = execution._graph, execution._physical
        cp = candidate(execution, rows=1)
        args = dict(exchanges=physical.exchanges, splits=physical.splits,
            sources=physical.sources, policy=physical.policy, bounds=physical.bounds, chunk_policy=cp)
        assert checkpoint_work_windows(graph, physical.stages, **args)
        assert checkpoint_work_windows(graph, physical.stages, **dict(args, sources=())) is None
        assert work_snapshot_bounds(graph, physical.stages, **args)
        proof = chunk_snapshot_overhead(graph, physical.stages, **args)
        assert proof is not None
        assert proof.input_bytes == cp.max_rows * physical.bounds.max_row_bytes
        assert proof.chunk_resident_bytes > proof.input_bytes
        assert proof.material_bytes > proof.input_bytes
        assert max(m.capture_bytes for _, m in proof.stage_capture_memory) > proof.input_bytes

import pytest


@pytest.fixture
def source_openings():
    owners = []
    yield owners
    for owner in reversed(owners):
        owner.close()
