"""Completed delivery history keeps exact accounting without per-row rescans."""
from types import SimpleNamespace

from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.exchange.deliveries import DeliveryExchange, _Delivery
from test_d11_delivery_admission import plan


def test_summary_accounting_matches_full_wire_after_replacement_eviction_and_publication(monkeypatch):
    from demiflow.execution.exchange import deliveries
    _, physical, _ = plan(limit=64)
    exchange = DeliveryExchange(bounds=physical.bounds, physical=physical,
        store=SimpleNamespace(store_id=physical.policy.store_id))
    empty = exchange._control_metadata()
    def check():
        assert exchange._control_metadata() == empty + len(document(list(exchange._released_peers.items()))) - 2
    for index in range(100):
        entry = _Delivery(None, None, None, payload={'producer_partition': 'p'},
            registration=identity(index), producer_identity=(('producer', 'boot'), (identity('work'), index + 1)))
        exchange._remember(identity(index), entry)
        check()
    assert len(exchange._released_peers) == 64
    key = next(iter(exchange._released_peers))
    exchange._remember(key, _Delivery(None, None, None, payload={'producer_partition': 'p'},
        registration=identity('replacement'), operator_custody=('原始结果', 'quote"', 123)))
    check()
    calls = []
    original = deliveries.document
    def measured(value, *args, **kwargs):
        calls.append(value)
        return original(value, *args, **kwargs)
    monkeypatch.setattr(deliveries, 'document', measured)
    exchange._admit_delivery(dict(delivery_id=identity('next'), producer_partition='p', edge_id=None),
        producer=None, receiver=None, edge=None, rows=1, peer=False)
    # Constant number of encodings regardless of the 64 completed summaries.
    # One eviction can encode the one summary actually being removed.
    assert len(calls) <= 4
    check()
    captured = exchange.snapshot_ack_summaries(reserve_retained=lambda *a, **k: None)
    exchange.published(0, captured_summaries=captured)
    assert not exchange._released_peers
    assert exchange._released_metadata_bytes == 0
    check()
