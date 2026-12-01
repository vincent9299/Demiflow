"""Actual v4 leaves survive nullable schema growth without payload rewrites."""
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.outputs.arrow_rows import pack_result
from demiflow.execution.outputs.dataflow_handles import StoredMaterializedHandle
from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
from demiflow.execution.outputs.output_schema import merge_schema, project_batch
from demiflow.execution.outputs.sinks import publication_blocks
from demiflow.execution.storage.record_schema import RecordSchemas
from test_chunk_contract import chunk, work
from test_output_combine_v4 import blocks, combine, publication, delta
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_record_materials import record


def prepare(store, bounds, w, schema, row, form):
    schema_ref = RecordSchemas(store=store, bounds=bounds).put(schema)
    writer = blocks(store, bounds)
    try:
        if form == 'record':
            value = replace(record(row, bounds), schema_ref=schema_ref)
            writer.append(value, encode_frame(value, bounds))
        else:
            value = pa.RecordBatch.from_pylist([row], schema=schema)
            if form == 'wrapped':
                positions = pa.RecordBatch.from_arrays([pa.array([0]), pa.array([row['id']]), pa.array([row['id']])],
                    names=['fragment_id', 'row_offset', 'row_id'])
                value = pack_result(value, positions, source_id='source', split_id='split', version=1,
                                    occurrence='node', sequence=0, bounds=bounds)
            writer.append_arrow_batch(value)
        value = build_work_manifest(action_id='action-1', sink_id='sink', work=w,
            partitions=writer.manifest_partitions(), columns=schema.names, schema_ref=schema_ref,
            non_mapping_values=False, bounds=bounds)
        raw = document(value, bounds.max_control_bytes)
        return store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    finally:
        writer.close()


@pytest.mark.parametrize('form', ['record', 'native', 'wrapped'])
def test_new_nullable_field_reads_old_prefix_and_new_delta_without_changing_leaves(tmp_path, form):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        old = pa.schema([pa.field('id', pa.int64())], metadata={b'owner': b'output'})
        new = pa.schema([*old, pa.field('extra', pa.string(), metadata={b'unit': b'text'})], metadata=old.metadata)
        works = [work(chunk(n)) for n in range(2)]
        refs = [prepare(store, bounds, works[0], old, {'id': 1}, form),
                prepare(store, bounds, works[1], new, {'id': 2, 'extra': 'value'}, form)]
        first = combine(refs[:1], works[:1], store, bounds)
        old_root = ArtifactRef(**first['partitions'][0]['data_ref'])
        raw_before = b''.join(store.read(old_root, max_bytes=old_root.size_bytes))
        value = combine(refs[1:], works[1:], store, bounds, publication(first, store, bounds))
        assert value['columns'] == ['extra', 'id']
        schema = RecordSchemas(store=store, bounds=bounds).read(ArtifactRef(**value['schema_ref']))
        assert schema.metadata == old.metadata and schema.field('extra').metadata == new.field('extra').metadata
        assert b''.join(store.read(old_root, max_bytes=old_root.size_bytes)) == raw_before
        expected = [{'extra': None, 'id': 1}, {'extra': 'value', 'id': 2}]
        if form != 'wrapped':
            def read(manifest):
                stream = publication_blocks(manifest, store=store, bounds=bounds, batch_rows=1,
                    publication_workspace=False, publication_metadata=False, fixed_scan_batches=form == 'native')
                return [row for batch in stream for row in batch.to_pylist()]
            assert read(value) == expected
            assert read(delta(value, store, bounds)) == expected[1:]
        if form != 'native':
            handle = StoredMaterializedHandle(SimpleNamespace(result_ref=publication(value, store, bounds),
                complete=True, rows=2), store=store, bounds=bounds, owner=port._action.action_id + '-' + 'a' * 32)
            try:
                assert list(handle.rows()) == expected
                assert [row for row, _, _ in handle.material_rows()] == expected
            finally:
                handle.release()


@pytest.mark.parametrize('change', ['type', 'field_metadata', 'schema_metadata', 'nonnull', 'unknown_type'])
def test_schema_conflict_is_rejected_before_publication(tmp_path, change):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        old = pa.schema([pa.field('id', pa.int64(), metadata={b'unit': b'row'})])
        field = old.field('id')
        changed = {'type': pa.schema([pa.field('id', pa.string(), metadata=field.metadata)]),
            'field_metadata': pa.schema([field.with_metadata({b'unit': b'other'})]),
            'schema_metadata': old.with_metadata({b'new': b'meta'}),
            'nonnull': pa.schema([field, pa.field('extra', pa.string(), nullable=False)]),
            'unknown_type': pa.schema([field, pa.field('extra', pa.null())])}[change]
        with pytest.raises(DataflowError, match='SOURCE_CHANGED'):
            merge_schema(old, changed, bounds)


def test_null_padding_is_admitted_before_arrow_allocation(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        batch = pa.record_batch([pa.array([1])], names=['id'])
        schema = pa.schema([*batch.schema, pa.field('large', pa.binary(bounds.max_resident_bytes))])
        monkeypatch.setattr(pa, 'nulls', lambda *a, **kw: pytest.fail('allocation before admission'))
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            project_batch(batch, schema, bounds)
