"""Operator state implementation."""
from __future__ import annotations

import json
from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
from demiflow.data.runtime_contract import check_size, RuntimeContractError
from demiflow.execution.compiler_support.operator_policy import AUTO_STATE_SCHEMA, _auto_json_eligible, _json_fields


def _state_budget(max_bytes, occurrence):
    return f"limit_bytes={max_bytes}" + (f", occurrence_id={occurrence}" if occurrence is not None else "")

def _check_auto_state(fields, max_bytes, occurrence):
    budget = _state_budget(max_bytes, occurrence)
    try:
        check_size(fields, max_bytes)
    except RuntimeContractError as error:
        raise RecoveryContractError(f"auto_state rejected before encoding ({budget}): {error}") from error


def _encode_auto_state(fields, max_bytes, occurrence):
    _check_auto_state(fields, max_bytes, occurrence)
    budget = _state_budget(max_bytes, occurrence)
    try:
        return document(fields, max_bytes)
    except RecoveryContractError as error:
        raise RecoveryContractError(f"auto_state encoding failed ({budget}): {error}") from error

def snapshot_auto_state(owner, *, max_bytes, occurrence=None, detach=True):
    """Validate plain fields; borrow only until the caller's locked encoding."""
    if type(detach) is not bool:
        raise RecoveryContractError("auto_state detach must be boolean")
    if type(max_bytes) is not int or max_bytes < 1:
        raise RecoveryContractError("auto_state max_bytes must be a positive integer")
    eligible, reason = _auto_json_eligible(owner)
    if not eligible:
        raise RecoveryContractError(f"auto_json snapshot rejected ({_state_budget(max_bytes, occurrence)}): {reason}")
    fields = vars(owner)
    if not detach:
        _check_auto_state(fields, max_bytes, occurrence)
        return {"schema": AUTO_STATE_SCHEMA, "fields": fields}
    raw = _encode_auto_state(fields, max_bytes, occurrence)
    return {"schema": AUTO_STATE_SCHEMA, "fields": json.loads(raw)}

def restore_auto_state(owner, state, *, max_bytes, occurrence=None, adopt=False):
    """Validate schema/budget/fields fully, then atomically replace instance fields."""
    if type(adopt) is not bool:
        raise RecoveryContractError("auto_state adopt must be boolean")
    if type(max_bytes) is not int or max_bytes < 1:
        raise RecoveryContractError("auto_state max_bytes must be a positive integer")
    if type(state) is not dict or set(state) != {"schema", "fields"}:
        raise RecoveryContractError("invalid auto_state document")
    if state["schema"] != AUTO_STATE_SCHEMA:
        raise RecoveryContractError("unsupported auto_state schema: " + str(state["schema"]))
    fields = state["fields"]
    if type(fields) is not dict:
        raise RecoveryContractError("auto_state fields must be a dict")
    for key in fields:
        if type(key) is not str or (key.startswith("__") and key.endswith("__")):
            raise RecoveryContractError("auto_state refuses prototype/dunder field injection")
    valid, reason = _json_fields(fields, max_bytes)
    if not valid:
        raise RecoveryContractError(f"auto_state restore rejected ({_state_budget(max_bytes, occurrence)}): {reason}")
    eligible, reason = _auto_json_eligible(owner)
    if not eligible:
        raise RecoveryContractError(f"auto_state restore rejected ({_state_budget(max_bytes, occurrence)}): {reason}")
    if adopt:
        # Only a private, already decoded full image can transfer ownership.
        # Public callers keep detached-copy semantics by default.
        _check_auto_state(fields, max_bytes, occurrence)
        detached = fields
    else:
        raw = _encode_auto_state(fields, max_bytes, occurrence)
        detached = json.loads(raw)
    # Owner is untouched until every check above has passed; the swap preserves
    # exactly the restored field set with no shared mutable aliases.
    current = vars(owner)
    current.clear()
    current.update(detached)
