"""An ACK requests real cleanup; failed cleanup and notifications retain duties."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_capture_command
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import decode_checkpoint_prefix
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from test_checkpoint_control import case


def executor_case():
    command, assignment, work, bounds = case()
    command = decode_checkpoint_capture_command(command, bounds=bounds)
    executor = DataflowWorkerExecutor(services=SimpleNamespace(bounds=bounds,
        store=SimpleNamespace(), assignment=assignment), mailbox=SimpleNamespace())
    events = []
    executor._wake_checkpoint = lambda: events.append('wake')
    executor._checkpoint_saver = SimpleNamespace(busy=False)
    executor._frame_workspace = SimpleNamespace(release_capture=lambda value: events.append('workspace'))
    prefix = decode_checkpoint_prefix(dict(inputs=[], outputs=[], output_positions=[]), bounds=bounds)
    handle = SimpleNamespace(command=command, work=work, completed_handles=(), completed_material=None,
        saved={'next_prefix': prefix}, close_roots=lambda: events.append('roots'),
        services=SimpleNamespace(store=SimpleNamespace(close=lambda: events.append('store'))))
    executor._checkpoint_handle = handle
    executor._checkpoint_receipt_prefix = prefix
    executor._snapshot_contributions[command.cut.cut_id] = object()
    receipt = dict(kind='receipt', cut_id=command.cut.cut_id, capture_id=command.capture_id,
        work_id=work.work_id, assignment_epoch=command.assignment_epoch, commit_id=identity('commit'),
        next_prefix=dict(inputs=[], outputs=[], output_positions=[]))
    return executor, handle, receipt, events


def test_receipt_cannot_lose_original_contribution_when_save_has_not_exited():
    executor, handle, receipt, events = executor_case()
    cut, commit = receipt['cut_id'], receipt['commit_id']
    with pytest.raises(DataflowError, match='still-running checkpoint save'):
        executor.accept_receipt(commit, cut_id=cut)
    assert cut in executor._snapshot_contributions
    assert not executor._receipts and not executor._released_cuts
    executor._checkpoint_saved = True
    executor.accept_receipt(commit, cut_id=cut)
    assert executor._checkpoint_release_requested == commit
    assert cut not in executor._snapshot_contributions
    assert events == ['wake']  # Receipt alone releases no material or workspace.
    executor.accept_receipt(commit, cut_id=cut)
    assert events == ['wake', 'wake']
    with pytest.raises(DataflowError, match='conflicting receipt'):
        executor.accept_receipt(identity('other'), cut_id=cut)


def test_physical_close_failure_keeps_handle_and_original_release_request():
    executor, handle, receipt, events = executor_case()
    executor._checkpoint_saved = True
    executor.accept_receipt(receipt['commit_id'], cut_id=receipt['cut_id'])
    def fail_close():
        events.append('roots-pending')
        raise DataflowError('CAPACITY_PENDING', 'original holder has not exited')
    handle.close_roots = fail_close
    with pytest.raises(DataflowError, match='original holder'):
        executor._release_checkpoint_handle()
    assert executor._checkpoint_handle is handle
    assert executor._checkpoint_release_requested == receipt['commit_id']
    assert executor._checkpoint_released is None
    assert events == ['wake', 'roots-pending']
    handle.close_roots = lambda: events.append('roots')
    executor._emit_checkpoint_released = lambda *args: events.append('released')
    executor._release_checkpoint_handle()
    assert events[-4:] == ['roots', 'store', 'workspace', 'released']
    assert executor._checkpoint_handle is None


def test_repeated_bundle_receipt_reemits_every_original_member_after_send_failure():
    executor, handle, receipt, events = executor_case()
    child_work = replace(handle.work, work_id=identity('original child'))
    child_command = replace(handle.command, capture_id=identity('original child capture'))
    handle.completed_handles = (SimpleNamespace(command=child_command, work=child_work),)
    executor._checkpoint_saved = True
    executor.accept_receipt(receipt['commit_id'], cut_id=receipt['cut_id'])
    delivered = []
    def interrupted(command, work):
        delivered.append((command, work))
        if command is child_command:
            raise OSError('original carrier disconnected')
    executor._emit_checkpoint_released = interrupted
    with pytest.raises(OSError, match='carrier disconnected'):
        executor._release_checkpoint_handle()
    assert executor._checkpoint_handle is None
    assert events == ['wake', 'roots', 'store', 'workspace']
    expected = [(handle.command, handle.work), (child_command, child_work)]
    assert delivered == expected
    executor._emit_checkpoint_released = lambda command, work: delivered.append((command, work))
    executor.receive(receipt)
    assert delivered == expected * 2
    assert events == ['wake', 'roots', 'store', 'workspace']  # No second physical refund.
    with pytest.raises(DataflowError, match='retired capture'):
        executor.receive(dict(receipt, commit_id=identity('forged')))


def test_late_work_receipt_preserves_pending_fact_when_release_request_fails():
    executor, handle, receipt, events = executor_case()
    owner = receipt['work_id'], receipt['assignment_epoch']
    executor._last_work_receipts[receipt['cut_id']] = owner, None
    # Ordinary late receipt uses the same original work owner without a capture envelope.
    receipt = {key: value for key, value in receipt.items() if key not in ('capture_id', 'next_prefix')}
    with pytest.raises(DataflowError, match='still-running checkpoint save'):
        executor.receive(receipt)
    assert executor._last_work_receipts[receipt['cut_id']] == (owner, None)
    executor._checkpoint_saved = True
    executor.receive(receipt)
    assert executor._last_work_receipts[receipt['cut_id']] == (owner, receipt['commit_id'])
    assert events == ['wake']
