"""Original 03/13/11 cold plumbing under a real resumed run entry.

This fixture has no parked bodies. Nonempty body custody and release are
covered separately; neither check is the full worker phase recovery flow.
"""
from dataclasses import replace

from demiflow.execution.action_driver.durable_residency import DurableResidency
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.exchange.deliveries import DeliveryExchange
from test_module_13_checkpoint_alignment import (
    test_transaction_native_whole_v2_completion_uses_original_p_ack_and_recovery as run_original_case)


def test_actual_resumed_entry_passes_original_custody_through_03_to_11(tmp_path, monkeypatch):
    import test_runtime_v3_d as native_fixture
    make_physical = native_fixture.make_physical
    def sealed_original_store(action_id, graph, store, **kwargs):
        value = make_physical(action_id, graph, store, **kwargs)
        # This narrow shared fixture otherwise uses the constant fake-store
        # name. Fix it before the original helper computes and seals its plan.
        return replace(value, policy=replace(value.policy, store_id=store.store_id))
    monkeypatch.setattr(native_fixture, 'make_physical', sealed_original_store)
    original = DataflowCheckpointCoordinator.assert_recovered_parked_custody
    observed = []

    def check_and_restore(coordinator, image, prior):
        original(coordinator, image, prior)
        physical = coordinator._physical
        exchange = DeliveryExchange(bounds=physical.bounds, physical=physical, store=coordinator._store)
        calls = []
        def original_assertion(actual_image, actual_prior):
            assert actual_image is image and actual_prior is prior
            calls.append((actual_image, actual_prior))
            return original(coordinator, actual_image, actual_prior)
        residency = DurableResidency(physical, coordinator._boundary_graph(), exchange,
            bounds=physical.bounds, prior=prior, image=image, assert_recovered_custody=original_assertion)
        assert len(calls) == 1 and residency.completed == residency.all_partitions
        assert not exchange._parked and not exchange._park_proofs and not exchange._credited
        observed.append(image)

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'assert_recovered_parked_custody', check_and_restore)
    run_original_case(tmp_path, monkeypatch, storage_bytes=None, register=False, residency_kind='durable', handoff=False)
    assert observed
