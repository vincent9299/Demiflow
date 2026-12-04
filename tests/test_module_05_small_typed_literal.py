"""Tiny typed data uses the row codec and preserves the old literal identity."""
from datetime import date
from demiflow.data.sources import ItemsSource
from demiflow.execution.sources.literal_source import literal_reference, items_fingerprint
from test_runtime_v3_x import make_bounds


def test_small_rich_value_uses_typed_carrier_with_original_fingerprint():
    values = ({'day': date(2026, 12, 4)},)
    digest, size = items_fingerprint(values)
    assert size < 65536
    ref = literal_reference(ItemsSource(values), make_bounds())
    assert (ref.count, ref.items_digest, ref.kind) == (1, digest, 'items')
    assert literal_reference(ItemsSource(({'id': 1},)), make_bounds()) is None
