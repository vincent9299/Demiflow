"""An ACKed pause before the real EOF read must not rebuild the same source."""
from demiflow.execution.action_driver.durable_residency import DurableResidency
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from test_runtime_v3_worker_connection_loss import (
    test_owned_worker_loss_before_registration_preserves_recovery_admission as _original_loss,
)


def test_original_ack_recovery_resumes_same_source_after_pause_wins_before_eof(tmp_path, monkeypatch):
    send, committed = LocalHostEndpoint.send_business, DurableResidency.committed
    paused, acknowledged, resumed, cursors = set(), set(), set(), []

    def pause_before_source_read(endpoint, command):
        assignment = endpoint._assignment
        if (command['kind'] == 'resume' and assignment.attempt == 2
                and assignment.source_splits):
            owner = endpoint._allocation_id
            if owner not in acknowledged:
                # Arrange a valid control ordering deterministically: after
                # cold restore, pause wins before the source is admitted. The
                # ordinary cut must ACK this unchanged cursor. Each new boot
                # would hit that same ordering again; stop at the first such
                # replacement, not after an unbounded restart loop.
                assert not acknowledged, 'confirmed paused source was replaced before its next real read'
                paused.add(owner)
                return send(endpoint, {'kind': 'pause'})
            resumed.add(owner)
        return send(endpoint, command)

    def observe_ack(controller, image, phase_done, **kwargs):
        for contribution in image.contributions:
            if contribution.allocation_id in paused and contribution.sources:
                acknowledged.add(contribution.allocation_id)
                cursors.extend(contribution.sources)
        return committed(controller, image, phase_done, **kwargs)

    monkeypatch.setattr(LocalHostEndpoint, 'send_business', pause_before_source_read)
    monkeypatch.setattr(DurableResidency, 'committed', observe_ack)
    # Original four rows, workers=1, fusion=False, real bootstrap SIGKILL,
    # original budgets, output assertion and preservation of every prior ACK.
    _original_loss(tmp_path, monkeypatch, True)
    assert len(paused) == 1 and resumed == acknowledged == paused
    assert any(cursor.next_sequence == 4 and not cursor.end_of_input for cursor in cursors)
    assert any(cursor.next_sequence == 4 and cursor.end_of_input for cursor in cursors)
