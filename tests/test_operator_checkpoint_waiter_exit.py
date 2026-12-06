"""Stopped checkpoint receivers preserve original remote and sibling effects."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import ControlReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.mailbox import ControlMailbox
from test_operator_checkpoint_control import request, sample_candidate
from test_runtime_v3_x import make_bounds


@pytest.mark.parametrize('replied', [False, True])
def test_stopped_async_waiter_cannot_cancel_siblings_or_erase_remote_event(replied):
    mailbox = ControlMailbox(bounds=make_bounds(), check_stop=lambda: None)
    first, sibling = request(sample_candidate()), request(sample_candidate(), sequence=2)
    try:
        assert mailbox.begin_request(first) and mailbox.begin_request(sibling)
        changed = replace(sibling, operation_id=first.operation_id, payload=thaw_json(sibling.payload))
        with pytest.raises(DataflowError, match='original asynchronous request'):
            mailbox.retire_request(changed)
        reply = ControlReply(first.operation_id, 'ok', {'receipt': 'original'}, None, None)
        if replied:
            mailbox.deliver(reply)
        assert mailbox.retire_request(first) is None  # Retirement supplies no ACK.
        assert mailbox.drain(max_events=2) == (first, sibling)
        mailbox.deliver(reply)  # A late reply cannot resurrect its stopped owner.
        assert mailbox.take_reply(sibling.operation_id) is None
        with pytest.raises(DataflowError, match='original asynchronous request'):
            mailbox.take_reply(first.operation_id)
        sibling_reply = replace(reply, operation_id=sibling.operation_id, payload=thaw_json(reply.payload))
        mailbox.deliver(sibling_reply)
        assert mailbox.take_reply(sibling.operation_id) == sibling_reply
    finally:
        mailbox.close()
