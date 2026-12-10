"""Narrow read observations; the Worker never opens the original SQL ledger."""
import math
import time
from uuid import uuid4

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import identity
from ..contracts.artifact_read import (
    SCHEMA, PURPOSE_FIELDS, decode_artifact_read, decode_artifact_read_reply,
)


def observe(client, kind, *, bounds, reservation_id=None, kernel_scope=None, purpose=None, deadline=None):
    """Use one bounded original RPC; its result grants no storage or execution."""
    from dataclasses import fields
    from ..contracts.dataflow import Bounds
    if type(bounds) is not Bounds or any(getattr(bounds, f.name) > getattr(client._bounds, f.name)
                                        for f in fields(Bounds)):
        raise DataflowError('FENCED', 'Storage read enlarged its original Worker bounds')
    if deadline is None:
        deadline = time.monotonic() + bounds.timeout_ms / 1000
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'Storage read requires its original finite deadline')
    remaining = min(bounds.timeout_ms, int((deadline - time.monotonic()) * 1000))
    if remaining <= 0:
        raise DataflowError('DEADLINE_EXCEEDED', 'Storage observation has no remaining time budget')
    # Observations need a fresh transport receipt; the original reservation
    # stays unchanged. Reusing a write receipt would make a later read stale.
    operation = identity(['artifact-read-v1', kind, uuid4().hex])
    request = thaw_json(decode_artifact_read(dict(schema=SCHEMA, operation_id=operation,
        kind=kind, reservation_id=reservation_id, kernel_scope=kernel_scope,
        purpose=dict.fromkeys(PURPOSE_FIELDS) if purpose is None else purpose,
        timeout_ms=remaining), bounds=bounds))
    value = client._request('artifact_read', operation, request, timeout_ms=remaining)
    return decode_artifact_read_reply(value, request, bounds=bounds)
