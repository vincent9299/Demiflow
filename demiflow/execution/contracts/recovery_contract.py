"""Bounded execution metadata shared by native executors and their adapters.

These are storage/effect contracts, not another plan or scheduling API. Payloads
belong to sinks/state artifacts; the run journal only stores bounded references.
"""
from dataclasses import dataclass
import hashlib
import json
import math
import re
import types

from .control_errors import RuntimeContractError

PROTOCOL_VERSION = 1
MAX_DOCUMENT_BYTES = 1024 * 1024
MAX_RECORDS = 16384
MAX_SINKS = 64
MAX_STATES = 256
_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_JSON_ESCAPES = re.compile(r'["\\\x00-\x1f]')
_UTF8_EXTRA = tuple(re.compile(pattern) for pattern in (
    r'[\u0080-\u07ff]+', r'[\u0800-\uffff]+', r'[\U00010000-\U0010ffff]+'))
_SURROGATES = re.compile(r'[\ud800-\udfff]')
COMMIT_STATES = ("pending", "prepared", "data_committed", "checkpoint_committed", "acked")


class RecoveryContractError(RuntimeContractError):
    """A replay cannot safely satisfy the recorded execution contract."""


class UnresolvedCommit(RecoveryContractError):
    """An external publication has no conclusive durable outcome."""


def identifier(value):
    if type(value) is not str or not _IDENTIFIER.fullmatch(value):
        raise RecoveryContractError("Invalid execution identity")
    return value


def _document_size(value, maximum):
    """Measure the original canonical JSON before allocating encoded fragments."""
    if type(maximum) is not int or maximum <= 0:
        raise RecoveryContractError("Execution metadata requires a positive byte budget")
    size = nodes = 0

    def add(amount):
        nonlocal size
        size += amount
        if size > maximum:
            raise RecoveryContractError("Execution metadata exceeds byte budget")

    def string(item):
        if len(item) + 2 > maximum - size:
            raise RecoveryContractError("Execution metadata exceeds byte budget")
        add(len(item) + 2)
        if not item.isascii():
            if _SURROGATES.search(item) is not None:
                raise RecoveryContractError("Execution metadata contains invalid Unicode")
            # Count codepoint runs without encoding or copying their text.
            # Large Unicode identity bounds are measured on every material
            # admission; a Python callback per character is unnecessary.
            for extra, pattern in enumerate(_UTF8_EXTRA, 1):
                for match in pattern.finditer(item):
                    add(extra * (match.end() - match.start()))
        for match in _JSON_ESCAPES.finditer(item):
            add(1 if match.group() in '\"\\\b\f\n\r\t' else 5)

    def walk(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 65536 or depth > 32:
            raise RecoveryContractError("Execution metadata exceeds structural budget")
        kind = type(item)
        if kind is dict:
            if len(item) > 16384:
                raise RecoveryContractError("Invalid execution metadata keys")
            add(2 + max(0, len(item) - 1) + len(item))
            for key, child in item.items():
                if type(key) is not str:
                    raise RecoveryContractError("Invalid execution metadata keys")
                string(key)
                walk(child, depth + 1)
        elif kind in (list, tuple):
            if len(item) > 16384:
                raise RecoveryContractError("Execution metadata collection exceeds budget")
            add(2 + max(0, len(item) - 1))
            for child in item:
                walk(child, depth + 1)
        elif kind is str:
            string(item)
        elif kind is int:
            if item.bit_length() > 4 * (maximum - size):
                raise RecoveryContractError("Execution metadata integer exceeds byte budget")
            try:
                add(len(str(item)))
            except ValueError as exc:
                raise RecoveryContractError("Execution metadata integer exceeds decimal conversion budget") from exc
        elif kind is float:
            if not math.isfinite(item):
                raise RecoveryContractError("Nonfinite execution metadata")
            add(len(repr(item)))
        elif kind is bool:
            add(4 if item else 5)
        elif item is None:
            add(4)
        else:
            raise RecoveryContractError("Execution metadata must be strict JSON")

    try:
        walk(value, 0)
        return size
    finally:
        walk = None


def document(value, maximum=MAX_DOCUMENT_BYTES):
    """Encode strict canonical JSON only after its complete byte/structure check."""
    expected = _document_size(value, maximum)
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                     separators=(",", ":")).encode("utf-8")
    if len(raw) != expected:
        raise RecoveryContractError("Execution metadata changed after byte admission")
    return raw


def identity(value):
    return hashlib.sha256(document(value)).hexdigest()


@dataclass(frozen=True)
class RunRef:
    directory: str
    run_id: str


@dataclass(frozen=True)
class CommitContext:
    """Passed by the execution owner, never selected by a business row."""
    run_id: str
    action_id: str
    commit_id: str
    attempt: int
    fence: str

    def __post_init__(self):
        for value in (self.run_id, self.action_id, self.commit_id, self.fence):
            identifier(value)
        if type(self.attempt) is not int or self.attempt < 1:
            raise RecoveryContractError("Invalid execution attempt")


@dataclass(frozen=True)
class SourcePosition:
    """Occurrence position in a fixed source, independent of row values/keys."""
    source_id: str
    next_ordinal: int

    def __post_init__(self):
        identifier(self.source_id)
        if type(self.next_ordinal) is not int or not 0 <= self.next_ordinal < 2**63:
            raise RecoveryContractError("Invalid source position")

    def to_dict(self):
        return dict(source_id=self.source_id, next_ordinal=self.next_ordinal)


def validate_receipt(receipt, context, sink_id):
    if type(receipt) is not dict:
        raise RecoveryContractError("A durable sink must return a receipt")
    required = {"commit_id", "sink_id", "status", "data"}
    if set(receipt) != required or receipt["commit_id"] != context.commit_id:
        raise RecoveryContractError("Sink receipt belongs to another commit")
    if receipt["sink_id"] != sink_id or receipt["status"] != "committed":
        raise UnresolvedCommit("Sink has no matching durable commit evidence")
    document(receipt)
    return receipt


def code_record(code):
    """Stable executable description; excludes interpreter interning/cache state."""
    def constant(value):
        if isinstance(value,types.CodeType):return {'code':code_record(value)}
        if isinstance(value,tuple):return {'tuple':[constant(v) for v in value]}
        if isinstance(value,frozenset):return {'frozenset':sorted((constant(v) for v in value),key=lambda v:json.dumps(v,sort_keys=True))}
        return {'type':type(value).__name__,'value':repr(value)}
    return {'bytecode':code.co_code.hex(),'constants':[constant(c) for c in code.co_consts],
            'names':list(code.co_names),'varnames':list(code.co_varnames),
            'freevars':list(code.co_freevars),'cellvars':list(code.co_cellvars),
            'argcount':code.co_argcount,'posonlyargcount':code.co_posonlyargcount,
            'kwonlyargcount':code.co_kwonlyargcount,'flags':code.co_flags,
            'stacksize':code.co_stacksize,'exceptiontable':code.co_exceptiontable.hex()}
