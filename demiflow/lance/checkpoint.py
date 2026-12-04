"""Read original Lance checkpoint sidecars without a legacy execution path.

Confirmed historical registrations remain readable at their caller-resolved
location. New writes and recovery use the standard WriteOp/run protocol.
"""
import json
from pathlib import Path

from demiflow.errors import LanceExecutionError
from .control import control_directory
from .storage import normalize_lance_uri

_CHECKPOINT_SCHEMA = "demiflow_lance_checkpoint_v1"


def checkpoint_sidecar_path(uri: str) -> str:
    return str(control_directory(normalize_lance_uri(uri)) / 'checkpoint.json')


def read_checkpoint_record(uri: str) -> dict | None:
    """Return the registered checkpoint record, or None when absent."""
    sidecar = Path(checkpoint_sidecar_path(uri))
    if not sidecar.exists():
        return None
    try:
        payload = json.loads(sidecar.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise LanceExecutionError(
            "Lance checkpoint sidecar is unreadable; inspect it manually",
        ) from exc
    _validate_record(payload, sidecar)
    return payload



def _validate_record(payload, sidecar: Path) -> None:
    required = {
        "schema_version", "fingerprint", "uri", "committed_version",
        "row_count", "schema_hash",
    }
    if not isinstance(payload, dict) or set(payload) != required:
        raise LanceExecutionError(
            f"Lance checkpoint sidecar has unsupported fields: {sidecar.name}",
        )
    if payload["schema_version"] != _CHECKPOINT_SCHEMA:
        raise LanceExecutionError(
            f"unsupported Lance checkpoint schema: {payload['schema_version']!r}",
        )


__all__ = ["checkpoint_sidecar_path", "read_checkpoint_record"]
