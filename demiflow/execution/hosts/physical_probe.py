"""Original-account admission for a finite Ray physical observation.

The driver holds both its reply workspace and the remote observation's bounded
FD/metadata peak until that exact task returns after closing its readers.
"""
from contextlib import ExitStack
from dataclasses import dataclass

from ..contracts.dataflow_errors import DataflowError

WIRE_BYTES = 65536
REPLY_BYTES = 8192
FILE_SLOTS = 8
EVIDENCE_BYTES = 8192


@dataclass(frozen=True)
class ProbeAccounts:
    """Borrow the existing store FD and driver control accounts; create no pool."""
    file_slots: object
    control_memory: object
    max_bytes: int


def reserve(accounts, value):
    """Hold the request/reply and physical reader peak before serializing or RPC."""
    from ..contracts.control_memory import json_memory
    if accounts is None:
        raise DataflowError('UNKNOWN_EFFECT', 'Original physical probe accounts are unavailable')
    size = json_memory(value, maximum=accounts.max_bytes)
    # Original inputs, encoder/Ray copies and detached remote JSON trees can
    # coexist. Original provider evidence readers cap each file at 8KiB,
    # independently of the request's 64KiB wire ceiling.
    peak = 8 * size + 16 * EVIDENCE_BYTES + 8 * REPLY_BYTES
    if peak > accounts.max_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Original physical observation workspace is insufficient')
    held = ExitStack()
    try:
        hold = accounts.control_memory(peak)
        if hold is None:
            raise DataflowError('CAPACITY_PENDING', 'Physical observation awaits original control credit', retryable=True)
        held.callback(hold.release)
        held.enter_context(accounts.file_slots(FILE_SLOTS))
        return held, peak
    except BaseException:
        held.close()
        raise


def observe(raw, *, request_id, node_id, deadline_ms):
    """One bounded original-node call; a returned envelope proves reader closure."""
    import json
    import time
    from ..contracts.recovery_contract import document, identity
    from .ray_unit import observe_unit, verify_child
    if type(raw) is not bytes or len(raw) > WIRE_BYTES:
        raise DataflowError('INVALID_CONTRACT', 'Physical probe exceeds its original wire bound')
    request = json.loads(raw)
    if identity(request) != request_id or request[-1] != node_id:
        raise DataflowError('FENCED', 'Physical probe changed its original request or node')
    operation, args, kwargs, _ = request
    deadline = time.monotonic() + deadline_ms / 1000
    try:
        if operation == 'unit':
            result = observe_unit(*args, **kwargs, node_id=node_id, deadline=deadline)
        elif operation == 'child':
            result = verify_child(*args, **kwargs, node_id=node_id, deadline=deadline)
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unknown original physical observation')
    except Exception:
        # All evidence readers have context/finally closure. A failed task or
        # transport exception cannot produce this normal physical-close reply.
        result = None
    return document(dict(request_id=request_id, closed=True, result=result), maximum=REPLY_BYTES)
