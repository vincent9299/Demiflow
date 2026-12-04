"""Real-provider joint check (no doubles): 05 native batch identities through
12 source_batch_leaf and back through 16 source_rows_metadata
(M09-WHOLE-NATIVE-SOURCE-BATCH / 09 Q4, decision #native-source).

Only the 05->12->16 identity handoff is exercised; the 09 orchestration
(14 append_arrow_batch(durable=False), ACK after real acceptance) is owned
and verified by 09.
"""
import pytest
import pyarrow as pa

from demiflow.data.sources import LanceSource
from demiflow.execution.sources import snapshots as source
from test_module_05_native_followthrough import fixture, collect

_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def _lineage(value):
    return (value.record_id, dict(value.source_position), value.sequence,
            value.schema_ref, tuple(value.material_refs))


def test_cold_native_batch_identities_survive_the_12_source_leaf(tmp_path):
    lance = pytest.importorskip('lance')
    from demiflow.lance.model import LanceScanSpec
    from demiflow.execution.outputs.arrow_rows import source_batch_leaf
    from demiflow.execution.contracts.source_native import source_rows_metadata
    path = tmp_path / 'leaf.lance'
    lance.write_dataset(pa.table({'x': list(range(7)), 's': [f'v{i}' for i in range(7)]}), str(path))
    version = lance.dataset(str(path)).version
    snapshot, split, services = fixture(LanceSource(LanceScanSpec(uri=str(path), version=version, batch_size=4)))
    ordinary = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                         register_opening=register_opening)
    try:
        expected = [_lineage(record) for record in collect(ordinary)]
    finally:
        ordinary.close()
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                       register_opening=register_opening)
    got = []
    try:
        assert reader.supports_native_batches()
        while True:
            piece = reader.next_arrow_batch(3, services.bounds.max_batch_bytes)
            if piece is None:
                break
            native = reader.pending_native
            identities = tuple(native.identity_at(i) for i in range(native.row_count))
            leaf = source_batch_leaf(piece, identities, bounds=services.bounds)
            # Same body, business schema unchanged; identities round-trip exactly.
            assert leaf.column(0).buffers()[1].address == piece.column(0).buffers()[1].address
            assert leaf.schema.names == piece.schema.names
            decoded = source_rows_metadata(leaf, bounds=services.bounds)
            assert [_lineage(v) for v in decoded] == [_lineage(v) for v in identities]
            got.extend(_lineage(v) for v in decoded)
            reader.acknowledge_native_rows(native.row_count)  # after the real handoff
    finally:
        reader.close()
    assert got == expected
