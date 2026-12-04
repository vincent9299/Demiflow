"""R2 component contract: real 11 material checks plus 13's fixed saver set.

The missing 16 range-key extension is replaced only at its public pure codec.
Journal authorization/events use 13's explicit test seams; this is not physical
08/09 integration and does not substitute for their authenticated events.
"""
from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.recovery_contract import identity


def test_two_segments_save_before_adopt_and_retry_original_saver_members(monkeypatch):
    from test_d14_boundary_proof import fixture
    from test_module_13_followup_contracts import test_two_disjoint_savers_cannot_seal_until_both_actual_adoptions
    bounds = fixture()[0]
    original = contract.checkpoint_gap_capture_key
    def range_key(cut_key, *, start_range, **coordinates):
        # Frozen second-round R2: original identity AND canonical range. This
        # test-only function grants no material access or saved/adopted receipt.
        selected = contract.decode_checkpoint_coverage(start_range, bounds=bounds)
        return identity(['test-contract-range-key-v2', original(cut_key, **coordinates), thaw_json(selected)])
    monkeypatch.setattr(contract, 'checkpoint_gap_capture_key', range_key)
    test_two_disjoint_savers_cannot_seal_until_both_actual_adoptions(None, monkeypatch)
