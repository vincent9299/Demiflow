"""Structured errors, bounded value checks, diagnostic records, and canonical JSON identity for Forge and the workbench."""
from __future__ import annotations

import hashlib
import json
from typing import Any


class ForgeError(ValueError):
    CODES = frozenset({'invalid_request', 'not_found', 'conflict', 'inputs_changed', 'inspection_incomplete', 'busy',
                       'resource_limit', 'operation_rejected', 'operation_failed'})

    def __init__(self, message, *, code='operation_rejected'):
        if code not in self.CODES:
            raise ValueError('Unknown Forge error code')
        self.code = code
        super().__init__(message)


def reject(message, code='operation_rejected'):
    raise ForgeError(message, code=code)


def text(value, maximum=32768):
    if type(value) is not str or not value.strip() or len(value.encode()) > maximum:
        reject('Text is empty or exceeds byte budget', 'invalid_request')
    return value


def integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        reject('Integer outside development budget', 'invalid_request')
    return value


def canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def diagnostic(rule, path, detail, *, line=None, status='invalid'):
    return dict(rule=rule, path=path, line=line, detail=detail, status=status)


def required_text(value: Any, label: str, *, maximum: int = 100_000) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > maximum:
        raise ForgeError(f"{label} must be non-empty text within {maximum} bytes")
    return value
