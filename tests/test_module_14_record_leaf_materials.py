"""Receipt leaves keep explicit material sidecars under the original grant."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.gc import _Trace
from demiflow.execution.storage.record_leaf import ReservedRecordLeaf, read_record_leaf
from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA, RECORDS_MEDIA
from test_module_14_material_closure import put
from test_reserved_record_leaf import bounds_for
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_fixed_receipt_leaf_keeps_only_declared_material_and_original_charge(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        material = put(store, b'actual receipt material')
        business = put(store, b'only a receipt value')
        before = consumed(run)
        with ReservedRecordLeaf(store, bounds, rows=1, payload_bytes=8192, origin='receipt') as leaf:
            leaf.append({'business': asdict(business)}, material_refs=(material,))
            ref = leaf.seal()
        assert ref.media_type == MATERIAL_RECORDS_MEDIA
        assert consumed(run) == before + ref.size_bytes
        records = list(read_record_leaf(store, bounds, ref, rows=1, origin='receipt', check_stop=lambda: None))
        assert records[0].material_refs == (material,)
        assert _Trace(run.journal, bounds, typed_roots=True).walk(roots=(ref,)) == {
            (ref.store_id, ref.digest), (material.store_id, material.digest)}
        with pytest.raises(DataflowError, match='original member order'):
            list(read_record_leaf(store, bounds, replace(ref, media_type=RECORDS_MEDIA),
                                  rows=1, origin='receipt', check_stop=lambda: None))
        store.close()


def test_material_metadata_failure_precedes_first_receipt_byte(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        material = put(store, b'real material')
        bounds = replace(bounds_for(store), max_control_bytes=128)
        with ReservedRecordLeaf(store, bounds, rows=1, payload_bytes=128, origin='receipt') as leaf:
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                leaf.append({'receipt': 1}, material_refs=(material,))
            assert leaf.count == 0
            assert leaf._scratch.size == 0
        store.close()


def test_partial_frame_failure_fences_receipt_append_and_publication(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        with ReservedRecordLeaf(store, bounds, rows=1, payload_bytes=128, origin='receipt') as leaf:
            original = leaf._scratch.append
            def interrupted(part):
                original(part)
                raise OSError('interrupted actual write')
            with monkeypatch.context() as patch:
                patch.setattr(leaf._scratch, 'append', interrupted)
                with pytest.raises(OSError, match='actual write'):
                    leaf.append({'receipt': 1})
            assert leaf._scratch.size > 0
            with pytest.raises(DataflowError, match='incomplete original append'):
                leaf.append({'receipt': 1})
            with pytest.raises(DataflowError, match='incomplete original append'):
                leaf.seal()
        assert consumed(run) == 0 and not list(store._objects.iterdir())
        store.close()
