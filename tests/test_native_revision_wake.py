import pytest
from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_09_physical_native_holdings import setup


def test_revision_only_snapshot_is_validated_without_false_readiness():
    bounds,frame,wakes,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    held=(('live',facts),)
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,held,non_native_retained_bytes=64))
    expected=frame.native_bytes;before=len(wakes)
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(2,held,non_native_retained_bytes=64))
    assert len(wakes)==before and frame.native_bytes==expected
    assert frame._native.owners['source-work1'][0]==2
    with pytest.raises(DataflowError,match='backwards'):
        frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,held,non_native_retained_bytes=64))
    assert len(wakes)==before and frame.native_bytes==expected
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(3,held,non_native_retained_bytes=65))
    assert len(wakes)==before+1 and frame.native_bytes==expected+1
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(4,(),non_native_retained_bytes=65))
    assert len(wakes)==before+2 and frame._native.body_bytes==0


def test_same_hold_revision_keeps_real_transient_admission_and_failed_retry():
    bounds,frame,wakes,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=bounds)
    held=(('live',facts),)
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,held,non_native_retained_bytes=64))
    snapshot=NativeHoldingSnapshot(2,held,non_native_retained_bytes=64)
    proposal=frame._native.prepare('source-work1',snapshot)
    needed=frame._native.admission_size(proposal,())
    frame.limit=needed-1;before=len(wakes)
    with pytest.raises(DataflowError,match='physical workspace'):
        frame.update_native_holdings('source-work1',snapshot)
    assert frame._native.owners['source-work1'][0]==1 and len(wakes)==before
    frame.limit=needed
    frame.update_native_holdings('source-work1',snapshot)
    assert frame._native.owners['source-work1'][0]==2 and len(wakes)==before
