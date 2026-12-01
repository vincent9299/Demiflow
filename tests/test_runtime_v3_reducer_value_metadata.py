"""Current sink metadata uses bounded artifacts for tables and value collections."""
from dataclasses import replace
import json

import pyarrow as pa
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import _encode_payload
from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
from demiflow.execution.contracts.recovery_contract import document
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_d import make_record
from output_v4_fixtures import whole_work, write_rows, write_records, combine, read_rows


def test_bounded_sink_table_consistency_drift_and_mixed_values(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        bounds, action = port._bounds, port._action.action_id
        works = {}
        def stage(partition, values, *, schema=None, external=False):
            work = whole_work(action, partition=partition)
            if external:
                records = []
                for i, value in enumerate(values):
                    raw = _encode_payload(value, max_bytes=bounds.max_row_bytes)
                    payload = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/octet-stream')
                    records.append(replace(make_record(i, value, bounds), inline=None, payload_ref=payload))
                ref = write_records(records, action_id=action, sink_id='out', work=work,
                    store=store, bounds=bounds)
            else:
                ref = write_rows(values, action_id=action, sink_id='out', work=work,
                    store=store, bounds=bounds, schema=schema)
            works[ref] = work
            manifest = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)))
            assert manifest['rows'] == len(values)
            return ref, manifest
        def merged(*refs):
            return combine(refs, [works[ref] for ref in refs], sink_id='out', store=store, bounds=bounds)
        first, first_manifest = stage('p0', [{'x': 1}], schema=pa.schema([('x', pa.int64())]))
        same, _ = stage('p1', [{'x': 2}], schema=pa.schema([('x', pa.int64())]))
        empty, _ = stage('empty', [])
        assert first_manifest['columns'] == ['x']
        consistent = merged(first, same, empty)
        assert consistent['columns'] == ['x'] and consistent['total_rows'] == 2
        assert read_rows(consistent, store=store, bounds=bounds) == [{'x': 1}, {'x': 2}]

        different, _ = stage('p2', [{'y': 3}], schema=pa.schema([('y', pa.int64())]))
        grown = merged(first, different)
        assert grown['columns'] == ['x', 'y']
        assert read_rows(grown, store=store, bounds=bounds) == [{'x': 1}, {'y': 3}]
        from demiflow.execution.outputs.sinks import publication_blocks
        batches = publication_blocks(grown, store=store, bounds=bounds, batch_rows=2,
            publication_workspace=False, publication_metadata=False)
        assert [row for batch in batches for row in batch.to_pylist()] == [{'x': 1, 'y': None}, {'x': None, 'y': 3}]
        incompatible, _ = stage('bad-type', [{'x': 'changed'}], schema=pa.schema([('x', pa.string())]))
        for refs in ((first, incompatible), (incompatible, first)):
            with pytest.raises(DataflowError, match='SOURCE_CHANGED'):
                merged(*refs)
        unknown, unknown_manifest = stage('unknown', [{'x': 4}], external=True)
        assert unknown_manifest['columns'] is None and unknown_manifest['non_mapping_values'] is False
        assert read_rows(merged(unknown), store=store, bounds=bounds) == [{'x': 4}]

        for values in ([['a', 'b']], [{'x': 1}, ['a', 'b'], {'y': 2}], [{'x': None}, {'x': None}]):
            value, value_manifest = stage('values', values)
            mixed = merged(first, value)
            assert read_rows(mixed, store=store, bounds=bounds) == [{'x': 1}, *values]
            if any(isinstance(row, list) for row in values):
                assert value_manifest['non_mapping_values'] is True
                assert mixed['columns'] is None and mixed['schema_ref'] is None
        for malformed in (None, 0, 1, 'true', []):
            raw = document({**unknown_manifest, 'non_mapping_values': malformed})
            invalid = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
            with pytest.raises(DataflowError, match='explicit boolean'):
                combine((invalid,), (works[unknown],), sink_id='out', store=store, bounds=bounds)
        assert not run.journal.execution_commits(action)
