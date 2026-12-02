"""Pending native intent alone never proves that actual preparation exited cleanly."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from test_checkpoint_receipt_preflight import receipt_driver
from test_checkpoint_saved_boundary import saved_boundary
from test_runtime_v3_d import make_adapter, SINK_ID


def test_prepare_failure_keeps_original_candidate_closure_for_real_reconciliation(tmp_path, monkeypatch):
    with saved_boundary(tmp_path, rows=({'value': 4},)) as (
            coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        sink = make_adapter(service._action, coordinator._physical, store)
        prepare = type(sink).prepare
        actual = []
        def unknown_prepare(current, blocks, context):
            actual.append(prepare(current, blocks, context))
            raise OSError('preparation exit observation unavailable')
        monkeypatch.setattr(type(sink), 'prepare', unknown_prepare)
        pending = coordinator._pending[value.cut_id]
        held = set(pending.owned_refs)
        assert held
        with pytest.raises(OSError, match='exit observation unavailable'):
            coordinator.commit(value.cut_id, sinks={SINK_ID: sink},
                               preflight_receipts=driver._preflight_publication_receipts)
        assert actual and pending.preparation_uncertain
        with pytest.raises(DataflowError, match='no confirmed exit'):
            coordinator.commit(value.cut_id, sinks={SINK_ID: sink},
                               preflight_receipts=driver._preflight_publication_receipts)
        assert len(actual) == 1  # Unknown preparation is not automatically repeated.
        facts = service._journal.execution_commits(service._action.action_id)
        assert len(facts) == 1 and facts[0]['status'] == 'pending' and facts[0]['prepared'] is None
        with pytest.raises(DataflowError, match='original commit'):
            coordinator.abort(value.cut_id, reason='caller stopped')
        assert held <= pending.owned_refs.keys()
        assert not coordinator.close()
        assert held <= pending.owned_refs.keys() and value.cut_id in coordinator._pending
        assert all(service._journal.recoverable_driver_closure(ref, owner=value.cut_id) for ref in held)


def test_all_prepares_returned_then_preflight_rejection_can_release_only_original_candidate(tmp_path, monkeypatch):
    from demiflow.execution.hosts import worker_bootstrap
    with saved_boundary(tmp_path) as (coordinator, registration, captured, saved, value, store, service):
        coordinator.observe_captured(captured)
        coordinator.contribute_saved(registration.capture_id, value, event=saved)
        driver = receipt_driver(coordinator, registration, value)
        pending = coordinator._pending[value.cut_id]
        held = set(pending.owned_refs)
        def reject_candidate(image, proof):
            command = driver._publication_receipt(image, value,
                capture_id=registration.capture_id, proof=proof)
            monkeypatch.setattr(worker_bootstrap, '_MAX_CONTROL_BYTES', len(document(command)))
            driver._preflight_publication_receipts(image, proof)
        with pytest.raises(DataflowError, match='byte budget'):
            coordinator.commit(value.cut_id, sinks={SINK_ID:
                make_adapter(service._action, coordinator._physical, store)},
                preflight_receipts=reject_candidate)
        assert not pending.preparation_uncertain
        assert coordinator._can_abandon_candidate(pending)
        coordinator.abort(value.cut_id, reason='candidate did not pass control admission')
        assert pending.aborted and not pending.owned_refs
        assert all(not service._journal.recoverable_driver_closure(ref, owner=value.cut_id) for ref in held)
        # Prepared bytes may still occupy the original P purpose. Releasing
        # this temporary owner does not pretend that 14/15 already reclaimed it.
