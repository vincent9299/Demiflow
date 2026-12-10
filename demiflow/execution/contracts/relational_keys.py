"""Canonical relational-key-v1 bytes shared by grouping and data routing.

Mapping insertion order is not equality; scalar type and IEEE spelling are.
This module defines representation only, without joins, reads or dispatch.
"""
from collections.abc import Mapping
from typing import Any
from .record_codec import canonical_record_json as _canonical


def key_token(value: Any) -> Any:
    """Type-tagged encoding keeping -0.0/bytes/tuple/IEEE distinct (C01/C06)."""
    if value is None:
        return ["n"]
    if isinstance(value, bool):
        return ["b", value]
    if isinstance(value, int):
        return ["i", value]
    if isinstance(value, float):
        return ["f", repr(value)]
    if isinstance(value, str):
        return ["s", value]
    if isinstance(value, bytes):
        return ["y", value.hex()]
    if isinstance(value, tuple):
        return ["t", [key_token(item) for item in value]]
    if isinstance(value, list):
        return ["l", [key_token(item) for item in value]]
    if isinstance(value, Mapping):
        items = sorted(value.items(), key=lambda kv: _canonical(key_token(kv[0])))
        return ["d", [[key_token(k), key_token(v)] for k, v in items]]
    raise TypeError(f'Object of type {type(value).__name__} is not JSON serializable')

def group_key(row: Mapping[str, Any], fields: tuple[str, ...]) -> str:
    return _canonical([key_token(row[field]) for field in fields])
