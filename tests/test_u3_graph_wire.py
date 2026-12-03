"""Retired cut-only K3 requests cannot bypass registered member capture."""
import pytest
from demiflow.execution.contracts.errors import ProtocolError
from demiflow.execution.contracts.worker import validate_payload

def _code(exc):
    return exc.value.code


def test_wire_k3_checkpoint_request_stays_closed_no_final():
    # Neither the former shape nor an added final flag grants capture authority.
    valid = {"checkpoint_id": "ck-1", "epoch": 1, "cut": {"producer_sequence_bound": 4},
             "topology_revision": 0, "deadline_ms": 60000}
    for payload in (valid, dict(valid, final=True)):
        with pytest.raises(ProtocolError) as exc:
            validate_payload("CheckpointRequest", payload)
        assert _code(exc) == "INVALID_SPEC"
