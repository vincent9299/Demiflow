"""Original source producers/readers share one closed material projection."""
from dataclasses import replace
import json
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import FileSource, ItemsSource
from demiflow.execution.contracts.dataflow import SourceSnapshot, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.sources.literal_source import (
    LiteralRows, LiteralSourceReference, items_fingerprint, stage_literal,
)
from demiflow.execution.sources.snapshots import (
    _read_source_manifest, snapshot_source, source_manifest_material_refs,
)
from test_runtime_v3_s import FakeStore, make_bounds, source_policy


class Store(FakeStore):
    store_id = 'test-store'

    def read(self, ref, *, max_bytes, chunk_bytes=None):
        for raw in super().read(ref, max_bytes=max_bytes):
            width = chunk_bytes or max(1, len(raw))
            for index in range(0, len(raw), width):
                yield raw[index:index + width]


def call(function, *args, source_growth=False, **kwargs):
    return function(*args, **kwargs)


@pytest.mark.parametrize('rows', [(), ({'value': 'row'},)])
def test_actual_literal_manifest_projects_only_its_original_root_and_still_reads(rows):
    store, bounds = Store(), make_bounds()
    source = ItemsSource(rows)
    reference = LiteralSourceReference(len(rows), items_fingerprint(rows)[0])
    source_id = 'a' * 64
    ref = stage_literal(source, reference, source_id=source_id, store=store, bounds=bounds)
    value = json.loads(store.blobs[ref.key])
    root, = source_manifest_material_refs(value, bounds=bounds)
    assert root.digest == value['data_ref']['digest']
    snapshot = SourceSnapshot(source_id, 'items', {}, True, 'seek', ref)
    services = NS(store=store, bounds=bounds, assignment=None, check_stop=lambda: None)
    reader = LiteralRows(snapshot, reference, services=services, start=0, end=len(rows), frame_call=call)
    try:
        assert tuple(thaw_record_value(reader.next_row()) for _ in rows) == rows
        with pytest.raises(StopIteration):
            reader.next_row()
    finally:
        reader.close()
    # A business-looking extra reference is not a newly permitted root.
    with pytest.raises(DataflowError):
        source_manifest_material_refs({**value, 'metadata': value['data_ref']}, bounds=bounds)
    with pytest.raises(DataflowError):
        source_manifest_material_refs({**value, 'count': True}, bounds=bounds)


def test_actual_file_manifest_paths_never_become_artifact_roots(tmp_path, monkeypatch):
    path = tmp_path / 'rows.jsonl'
    path.write_text('{"row":1}\n')
    store, bounds = Store(), make_bounds()
    snapshot = snapshot_source(FileSource('json', (str(path),), {}), action=NS(action_id='a'),
                               store=store, bounds=bounds, policy=source_policy())
    value = _read_source_manifest(snapshot, store=store, bounds=bounds)
    assert source_manifest_material_refs(value, bounds=bounds) == ()
    # Projection has no filesystem dependency, even once the original is gone.
    path.unlink()
    monkeypatch.setattr(store, 'read', lambda *a, **k: pytest.fail('projection read storage'))
    assert source_manifest_material_refs(value, bounds=bounds) == ()
    with pytest.raises(DataflowError, match='budget'):
        source_manifest_material_refs(value, bounds=replace(bounds, max_control_bytes=1))


@pytest.mark.parametrize('value', [None, [], {'files': {}}, {'schema': 'unknown'},
    {'files': [{'path': '/not-a-root', 'data_ref': {'key': 'pretend'}}]}])
def test_unknown_source_carriers_are_not_traversed(value):
    with pytest.raises(DataflowError):
        source_manifest_material_refs(value, bounds=make_bounds())
