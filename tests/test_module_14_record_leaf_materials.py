"""Receipt leaves keep explicit material sidecars under the original grant."""
from dataclasses import asdict, replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import codec_workspace_scope, metadata_bytes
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


def test_selected_material_stays_charged_through_remaining_leaf_authentication(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        material = put(store, b'selected actual material')
        with ReservedRecordLeaf(store, bounds, rows=2, payload_bytes=8192, origin='receipt') as leaf:
            leaf.append({'selected': True}, material_refs=(material,))
            leaf.append({'selected': False})
            ref = leaf.seal()
        charged = consumed(run)
        selected = ()
        observed = []
        reader = read_record_leaf(store, bounds, ref, rows=2, origin='receipt',
            check_stop=lambda: None, retained=137, retained_extra=lambda: metadata_bytes(selected))
        def observe(peak, retained, maximum, *, native_basis=()):
            assert not native_basis  # These scalar rows have no native buffer deduction.
            observed.append((peak, retained, maximum))
        with codec_workspace_scope(observe):
            first = next(reader)
            selected = first.material_refs
            del first
            observed.clear()
            assert next(reader).inline['selected'] is False
            assert observed and all(retained >= 137 + metadata_bytes(selected) for _, retained, _ in observed)
            with pytest.raises(StopIteration):
                next(reader)  # Includes the original artifact checksum and complete member count.
        assert selected == (material,) and consumed(run) == charged
        store.close()


def test_growing_retained_selection_stops_next_buffered_record_before_decode(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        with ReservedRecordLeaf(store, bounds, rows=2, payload_bytes=128, origin='receipt') as leaf:
            leaf.append({'i': 0})
            leaf.append({'i': 1})
            ref = leaf.seal()
        extra = 0
        reader = read_record_leaf(store, bounds, ref, rows=2, origin='receipt',
            check_stop=lambda: None, retained_extra=lambda: extra)
        assert next(reader).inline['i'] == 0
        extra = bounds.max_resident_bytes
        with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
            next(reader)
        # A rejected transient read does not delete or rewrite the original leaf.
        assert [r.inline['i'] for r in read_record_leaf(store, bounds, ref,
            rows=2, origin='receipt', check_stop=lambda: None)] == [0, 1]
        store.close()


@pytest.mark.parametrize('extra', [True, -1, 1.5, None])
def test_retained_selection_requires_actual_nonnegative_integer(tmp_path, extra):
    with store_fixture(tmp_path) as (_, store, _):
        bounds = bounds_for(store)
        with ReservedRecordLeaf(store, bounds, rows=1, payload_bytes=128, origin='receipt') as leaf:
            leaf.append({'i': 0})
            ref = leaf.seal()
        with pytest.raises(DataflowError, match='nonnegative integer'):
            list(read_record_leaf(store, bounds, ref, rows=1, origin='receipt',
                check_stop=lambda: None, retained_extra=lambda: extra))
        store.close()
