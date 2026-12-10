"""Read original storage facts without granting or changing any byte owner."""
import time

from ..contracts.artifact_read import decode_artifact_read, checkpoint_purpose, decode_artifact_read_reply
from ..contracts.dataflow import thaw_json


def observe(action, payload, *, binding, bounds):
    """Recheck original work/capture on the same ledger as actual staging."""
    value = decode_artifact_read(payload, bounds=bounds)
    purpose = value['purpose']
    checkpoint = checkpoint_purpose(value, action_id=action.action_id, bounds=bounds)
    journal, fence = action.context.journal, action.context.fence
    if value['kind'] == 'staging_status':
        result = journal.dataflow_staging_owner(fence, value['reservation_id'],
            kernel_scope=value['kernel_scope'], binding=binding, checkpoint=checkpoint, bounds=bounds,
            allocation_scope_id=purpose['allocation_scope_id'] if checkpoint is None else None)
    else:
        # The authenticated RPC fixes work and kernel coordinates. Recheck
        # the current revision/capture immediately before reading the ledger;
        # a read is never an execution grant, a reservation or a refund.
        with journal._execution_read(fence) as db:
            journal._staging_authority(db, fence, binding, checkpoint, cleanup=True)
        result = journal.kernel_spill_usage(fence, kernel_scope=value['kernel_scope'], bounds=bounds,
            deadline=time.monotonic() + value['timeout_ms'] / 1000, binding=binding)
    reply = dict(operation_id=value['operation_id'], value=thaw_json(result))
    decode_artifact_read_reply(reply, value, bounds=bounds)
    return reply
