"""Typed receipt-capable leaves reuse original framing and ownership."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.record_leaf import ReservedRecordLeaf, read_record_leaf
from demiflow.execution.contracts.dataflow import thaw_record_value
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def bounds_for(store):
    return replace(store._bounds, max_row_bytes=8192, max_batch_bytes=32768,
                   max_control_bytes=16384, max_resident_bytes=4*1024**2)


def test_original_frame_leaf_reserves_all_members_before_any_effect(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        expected = [{'text': '中🌐', 'tuple': (1, 'x')}, {'raw': b'original'}]
        with ReservedRecordLeaf(store, bounds, rows=2, payload_bytes=8192, origin='original-scope') as leaf:
            assert consumed(run) >= leaf.maximum
            for row in expected:
                leaf.append(row)
            ref = leaf.seal()
            assert leaf.seal() == ref
        assert consumed(run) == ref.size_bytes
        records = list(read_record_leaf(store, bounds, ref, rows=2, origin='original-scope', check_stop=lambda: None))
        assert [thaw_record_value(record.inline) for record in records] == expected
        assert [record.record_id for record in records] == [identity(['original-scope', n]) for n in range(2)]
        assert not list((store.root / store.store_id / 'staging').iterdir())
        with pytest.raises(DataflowError, match='original member order'):
            list(read_record_leaf(store, bounds, ref, rows=2, origin='another-scope', check_stop=lambda: None))


def test_cannot_publish_a_partial_or_regrouped_material(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        with ReservedRecordLeaf(store, bounds, rows=2, payload_bytes=8192, origin='scope') as leaf:
            leaf.append({'i': 0})
            with pytest.raises(DataflowError, match='complete original members'):
                leaf.seal()
            leaf.append({'i': 1})
            with pytest.raises(DataflowError, match='remaining admitted member'):
                leaf.append({'i': 2})
            ref = leaf.seal()
        with pytest.raises(DataflowError, match='extra members'):
            list(read_record_leaf(store, bounds, ref, rows=1, origin='scope', check_stop=lambda: None))
        with pytest.raises(DataflowError, match='missing original members'):
            list(read_record_leaf(store, bounds, ref, rows=3, origin='scope', check_stop=lambda: None))


def test_actual_oversized_value_never_becomes_a_published_leaf(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        with ReservedRecordLeaf(store, bounds, rows=1, payload_bytes=128, origin='scope') as leaf:
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                leaf.append({'large': 'x'*129})
            assert leaf.count == 0
        assert consumed(run) == 0
        assert not list((store.root / store.store_id / 'objects').iterdir())


def test_original_inline_contract_preserves_nested_null_bytes_and_tuple(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        values = [b'plain bytes', (None, 'tuple'), {'null': None}]
        with ReservedRecordLeaf(store, bounds, rows=3, payload_bytes=8192, origin='scope') as leaf:
            with pytest.raises(DataflowError, match='non-null inline'):
                leaf.append(None)  # Original Record uses bare None for absence.
            assert leaf.count == 0
            for value in values:
                leaf.append(value)
            ref = leaf.seal()
        actual = list(read_record_leaf(store, bounds, ref, rows=3, origin='scope', check_stop=lambda: None))
        assert [thaw_record_value(record.inline) for record in actual] == values


def test_leaf_reader_refuses_a_payload_reference_in_place_of_original_inline(tmp_path):
    from demiflow.execution.contracts.dataflow import Record
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.storage.segments import RECORDS_MEDIA
    with store_fixture(tmp_path) as (run, store, _):
        bounds = bounds_for(store)
        payload = store.put(iter([b'external payload']), max_bytes=16, media_type='application/octet-stream')
        record = Record(record_id=identity(['scope', 0]), source_position={'scope': 'scope', 'ordinal': 0},
                        inline=None, payload_ref=payload, encoded_bytes=payload.size_bytes, sequence=0)
        _, parts = frame_parts(record, bounds)
        try:
            ref = store.put(parts, max_bytes=16384, media_type=RECORDS_MEDIA)
        finally:
            parts.close()
        with pytest.raises(DataflowError, match='original member order'):
            list(read_record_leaf(store, bounds, ref, rows=1, origin='scope', check_stop=lambda: None))
