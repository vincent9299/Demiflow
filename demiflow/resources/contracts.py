"""Neutral resource contracts: value types, narrow ports, stable errors.

Standard library only. This package must never import execution, planning,
forge, or business modules; Ray is loaded only inside resources/ray.py.
"""
from dataclasses import dataclass
import hashlib
import gc
import json
import math
import re
from typing import Protocol
from types import MappingProxyType

RESOURCE_PROTOCOL_VERSION = {"major": 1, "minor": 1}

_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
MAX_DOCUMENT_BYTES = 65536


def _plain_mapping(value):
    """Return only a proven builtin dict backing, without invoking mapping hooks.

    A mappingproxy can wrap an arbitrary user Mapping. GC referents inspect its
    immediate backing without iteration; an unrecognized runtime shape is
    rejected. No registry retains caller objects or gives a mapping authority.
    """
    if type(value) is dict:
        return value
    if type(value) is MappingProxyType:
        referents = gc.get_referents(value)
        if len(referents) == 1 and type(referents[0]) is dict:
            return referents[0]
    return None


def is_plain_mapping(value):
    """Check for a builtin dict or its proxy without invoking caller hooks.

    This passive contract predicate exposes no mutable backing or resource
    authority. A proxy over a user-defined Mapping is rejected as unknown.
    """
    return _plain_mapping(value) is not None


def _resource_mapping(value):
    backing = _plain_mapping(value)
    return backing is not None and len(backing) <= 256 and all(type(key) is str for key in backing)


def decode_allocation_envelope(value, *, allow_legacy=False):
    """Validate and freeze an original allocation slice without granting one.

    New work requires the complete v2 declaration, including explicit scratch
    and optional control-family shares. Legacy five-field identities are only
    returned unchanged when an observation/cleanup caller opts in explicitly.
    """
    from types import MappingProxyType
    if type(allow_legacy) is not bool:
        raise ResourceError('INVALID_SPEC', 'allow_legacy must be boolean')
    def pairs(items):
        result = {}
        for key, item in items:
            if key in result:
                raise ValueError('duplicate envelope key')
            result[key] = item
        return result
    try:
        if type(value) is bytes:
            if len(value) > 4096:
                raise ValueError('envelope byte bound')
            value = json.loads(value.decode('utf-8'), object_pairs_hook=pairs,
                               parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite envelope')))
        if not _resource_mapping(value):
            raise ValueError('envelope object')
        value = dict(value)
        legacy = {'allocation_id', 'spec_hash', 'cpu_millis', 'memory_bytes', 'resource_directory'}
        if set(value) == legacy:
            if not allow_legacy:
                raise ResourceError('UNSUPPORTED_CAPABILITY', 'New work requires allocation envelope v2')
        elif (set(value) != legacy | {'schema', 'scratch_bytes', 'control_reserved'}
                or value['schema'] != 'demiflow.allocation_envelope.v2'):
            raise ResourceError('UNSUPPORTED_CAPABILITY', 'Unsupported allocation envelope schema or fields')
        identifier(value['allocation_id'])
        if type(value['spec_hash']) is not str or not re.fullmatch(r'[0-9a-f]{64}', value['spec_hash']):
            raise ValueError('envelope spec hash')
        if type(value['resource_directory']) is not str or not 0 < len(value['resource_directory'].encode()) <= 4096:
            raise ValueError('envelope resource directory')
        for name in ('cpu_millis', 'memory_bytes', 'scratch_bytes'):
            if name not in value:
                continue
            if type(value[name]) is not int or not (0 if name == 'scratch_bytes' else 1) <= value[name] < 2**63:
                raise ValueError('envelope finite resource')
        reserved = value.get('control_reserved')
        if reserved is not None:
            if not _resource_mapping(reserved) or set(reserved) != {'cpu_millis', 'memory_bytes', 'scratch_bytes'}:
                raise ValueError('control-family resource shape')
            reserved = dict(reserved)
            for name, amount in reserved.items():
                if type(amount) is not int or not (0 if name == 'scratch_bytes' else 1) <= amount <= value[name]:
                    raise ValueError('control-family resource exceeds original parent')
            value['control_reserved'] = reserved
        document(value, 4096)
        if reserved is not None:
            value['control_reserved'] = MappingProxyType(reserved)
        return MappingProxyType(value)
    except (ValueError, TypeError, KeyError, UnicodeError) as error:
        raise ResourceError('INVALID_SPEC', 'Invalid allocation envelope') from error

ERROR_CODES = frozenset({
    "INVALID_SPEC", "UNSUPPORTED_CAPABILITY", "RESOURCE_QUANTIZATION_EXCEEDS_BUDGET",
    "IDEMPOTENCY_CONFLICT", "REVISION_CONFLICT", "FENCED", "SCOPE_CLOSED",
    "EXPIRED_OPERATION", "PERMISSION_DENIED", "QUOTA_EXCEEDED", "CAPACITY_PENDING",
    "UNSATISFIABLE_CONSTRAINT", "PROVISION_DEADLINE_EXCEEDED", "ARTIFACT_MISMATCH",
    "LAUNCH_FAILED", "PROVIDER_UNAVAILABLE", "OUTCOME_UNKNOWN", "RESYNC_REQUIRED",
    "CLEANUP_UNCONFIRMED",
})
SCOPE_STATES = frozenset({"OPEN", "CLOSING", "CLOSED"})
HOST_PHASES = frozenset({
    "REQUESTED", "PENDING", "RESERVED", "STARTING", "RUNNING",
    "TERMINATING", "TERMINATED", "FAILED", "LOST",
})
TERMINAL_HOST_PHASES = frozenset({"TERMINATED", "FAILED", "LOST"})
FRESHNESS = frozenset({"FRESH", "STALE_UNKNOWN"})
CLEANUP_STATES = frozenset({"NONE", "REQUESTED", "CONFIRMED", "UNCONFIRMED"})
RELEASE_MODES = frozenset({"DRAINED", "ABANDON"})

_PROFILE_RESOURCES = frozenset({"cpu_millis", "memory_bytes", "scratch_bytes"})
_BUDGET_KEYS = frozenset({"cpu_millis", "memory_bytes", "scratch_bytes", "max_workers", "max_creates_per_minute"})
# minor 1.1 additive family: per-device-type authorization ceilings, e.g.
# accelerator_gpu. Documents without these keys remain valid minor-1.0 input.
ACCELERATOR_BUDGET_PREFIX = "accelerator_"


def accelerator_budget_key(device_type):
    return ACCELERATOR_BUDGET_PREFIX + identifier(device_type)


def _validate_budget_key(key):
    if type(key) is not str:
        raise ResourceError("INVALID_SPEC", "budget keys must be strings")
    if key in _BUDGET_KEYS:
        return key
    if key.startswith(ACCELERATOR_BUDGET_PREFIX):
        identifier(key[len(ACCELERATOR_BUDGET_PREFIX):])
        return key
    raise ResourceError("INVALID_SPEC", "budget has unsupported key: " + str(key))


class ResourceError(Exception):
    """A resource/control fact, never a business success or paid-effect ruling."""

    def __init__(self, code, reason, *, scope_id=None, allocation_id=None,
                 operation_id=None, retriable=False, retry_after_ms=None,
                 observed_revision=None, evidence_ref=None):
        if code not in ERROR_CODES:
            raise ValueError("Unknown resource error code: " + str(code))
        super().__init__(reason)
        self.code = code
        self.reason = str(reason)[:1024]
        self.scope_id = scope_id
        self.allocation_id = allocation_id
        self.operation_id = operation_id
        self.retriable = bool(retriable)
        self.retry_after_ms = retry_after_ms
        self.observed_revision = observed_revision
        self.evidence_ref = evidence_ref

    def to_dict(self):
        return {
            "code": self.code, "scope_id": self.scope_id,
            "allocation_id": self.allocation_id, "operation_id": self.operation_id,
            "reason": self.reason, "retriable": self.retriable,
            "retry_after_ms": self.retry_after_ms,
            "observed_revision": self.observed_revision,
            "evidence_ref": self.evidence_ref,
        }


def identifier(value):
    if type(value) is not str or not _IDENTIFIER.fullmatch(value):
        raise ResourceError("INVALID_SPEC", "Invalid resource identity")
    return value


def _resource_value(value, *, freeze):
    """Copy closed resource values into frozen containers or independent JSON."""
    if type(freeze) is not bool:
        raise ResourceError("INVALID_SPEC", "freeze must be boolean")
    nodes = 0
    def copy(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 8192 or depth > 16:
            raise ResourceError("INVALID_SPEC", "Resource metadata exceeds structural budget")
        if _resource_mapping(item):
            if len(item) > 256 or any(type(key) is not str for key in item):
                raise ResourceError("INVALID_SPEC", "Invalid resource metadata keys")
            result = {key: copy(part, depth + 1) for key, part in item.items()}
            return MappingProxyType(result) if freeze else result
        if type(item) in (list, tuple):
            if len(item) > 256:
                raise ResourceError("INVALID_SPEC", "Resource metadata collection exceeds budget")
            result = [copy(part, depth + 1) for part in item]
            return tuple(result) if freeze else result
        if type(item) not in (str, int, float, bool, type(None)) or (
                type(item) is float and not math.isfinite(item)):
            raise ResourceError("INVALID_SPEC", "Resource metadata must be finite strict JSON")
        return item
    return copy(value, 0)


def _measure_document(value, maximum=MAX_DOCUMENT_BYTES, *, _shape=False):
    """Validate and count a resource document without producing a copy or bytes."""
    if type(maximum) is not int or maximum <= 0:
        raise ResourceError("INVALID_SPEC", "Resource document bound must be positive")
    size = nodes = 0
    def add(amount):
        nonlocal size
        size += amount
        if size > maximum:
            raise ResourceError("INVALID_SPEC", "Resource metadata exceeds byte budget")
    def string(item):
        if len(item) + size + 2 > maximum:
            raise ResourceError("INVALID_SPEC", "Resource metadata exceeds byte budget")
        add(2)
        for char in item:
            code = ord(char)
            if 0xD800 <= code <= 0xDFFF:
                raise ResourceError("INVALID_SPEC", "Resource metadata contains invalid UTF-8")
            if char in '\"\\\b\f\n\r\t':
                add(2)
            elif code < 32:
                add(6)
            else:
                add(1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4)
    def walk(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 8192 or depth > 16:
            raise ResourceError("INVALID_SPEC", "Resource metadata exceeds structural budget")
        kind = type(item)
        if _resource_mapping(item):
            if len(item) > 256 or any(type(key) is not str for key in item):
                raise ResourceError("INVALID_SPEC", "Invalid resource metadata keys")
            add(2 + max(0, len(item) - 1) + len(item))
            for key, part in item.items():
                string(key)
                walk(part, depth + 1)
        elif kind in (list, tuple):
            if len(item) > 256:
                raise ResourceError("INVALID_SPEC", "Resource metadata collection exceeds budget")
            add(2 + max(0, len(item) - 1))
            for part in item:
                walk(part, depth + 1)
        elif kind is str:
            string(item)
        elif item is None:
            add(4)
        elif kind is bool:
            add(4 if item else 5)
        elif kind is int:
            if item.bit_length() > 4 * (maximum - size):
                raise ResourceError("INVALID_SPEC", "Resource metadata exceeds byte budget")
            try:
                add(len(str(item)))
            except ValueError as error:
                raise ResourceError("INVALID_SPEC", "Resource integer exceeds encoding bound") from error
        elif kind is float and math.isfinite(item):
            add(len(repr(item)))
        else:
            raise ResourceError("INVALID_SPEC", "Resource metadata must be finite strict JSON")
    walk(value, 0)
    return (size, nodes) if _shape else size


def document(value, maximum=MAX_DOCUMENT_BYTES):
    """Admit the complete canonical UTF-8 document before creating its bytes."""
    size = _measure_document(value, maximum)
    raw = json.dumps(_resource_value(value, freeze=False), sort_keys=True, ensure_ascii=False,
                     allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(raw) != size:
        raise ResourceError("INVALID_SPEC", "Resource document size differs from admission")
    return raw


def spec_hash(value):
    return hashlib.sha256(document(value)).hexdigest()


def negotiate_version(local, remote):
    for value in (local, remote):
        if not _resource_mapping(value) or set(value) != {"major", "minor"}:
            raise ResourceError("INVALID_SPEC", "protocol_version needs major/minor")
        if any(type(v) is not int or v < 0 for v in value.values()):
            raise ResourceError("INVALID_SPEC", "protocol_version components must be nonnegative ints")
    if local["major"] != remote["major"]:
        raise ResourceError("UNSUPPORTED_CAPABILITY", "Resource protocol major version differs")
    return {"major": local["major"], "minor": min(local["minor"], remote["minor"])}


def _positive_int(value, name):
    if type(value) is not int or value <= 0:
        raise ResourceError("INVALID_SPEC", name + " must be a positive int")
    return value


def _validate_requests(requests, name):
    if not _resource_mapping(requests) or not {"cpu_millis", "memory_bytes"} <= set(requests):
        raise ResourceError("INVALID_SPEC", name + " needs cpu_millis and memory_bytes")
    extra = set(requests) - _PROFILE_RESOURCES - {"accelerators", "custom"}
    if extra:
        raise ResourceError("INVALID_SPEC", name + " has unsupported resources: " + str(sorted(extra)))
    for key in _PROFILE_RESOURCES & set(requests):
        _positive_int(requests[key], name + "." + key)
    accelerators = requests.get("accelerators", [])
    if type(accelerators) not in (list, tuple) or len(accelerators) > 8:
        raise ResourceError("INVALID_SPEC", name + ".accelerators must be a bounded list")
    for item in accelerators:
        if not _resource_mapping(item) or set(item) != {"type", "count"}:
            raise ResourceError("INVALID_SPEC", name + ".accelerators entry needs type/count")
        identifier(item["type"])
        _positive_int(item["count"], name + ".accelerators.count")
    custom = requests.get("custom", {})
    if not _resource_mapping(custom) or len(custom) > 16:
        raise ResourceError("INVALID_SPEC", name + ".custom must be a bounded map")
    for key, item in custom.items():
        identifier(key)
        if not _resource_mapping(item) or set(item) != {"amount", "unit"}:
            raise ResourceError("INVALID_SPEC", name + ".custom entry needs amount/unit")
        _positive_int(item["amount"], name + ".custom.amount")
        identifier(item["unit"])
    return requests


def validate_budget(budget):
    if not _resource_mapping(budget) or not {"cpu_millis", "memory_bytes"} <= set(budget):
        raise ResourceError("INVALID_SPEC", "budget needs cpu_millis/memory_bytes within a closed key set")
    for key in set(budget):
        _validate_budget_key(key)
        _positive_int(budget[key], "budget." + key)
    return dict(budget)


@dataclass(frozen=True)
class ResourceProfile:
    requests: dict
    limits: object = None
    requirements: object = None

    def __post_init__(self):
        _validate_requests(self.requests, "profile.requests")
        if self.limits is not None:
            _validate_requests(self.limits, "profile.limits")
        if self.requirements is not None:
            document(self.requirements, 4096)
        document(self.to_dict())
        for name in ("requests", "limits", "requirements"):
            object.__setattr__(self, name, _resource_value(getattr(self, name), freeze=True))

    def to_dict(self):
        value = {"requests": _resource_value(self.requests, freeze=False)}
        if self.limits is not None:
            value["limits"] = _resource_value(self.limits, freeze=False)
        if self.requirements is not None:
            value["requirements"] = _resource_value(self.requirements, freeze=False)
        return value


@dataclass(frozen=True)
class WorkerLaunchSpec:
    artifact_refs: dict
    entrypoint: str
    argv: tuple
    bootstrap_ref: str
    access_refs: dict
    runtime_protocol_version: dict

    def __post_init__(self):
        if not _resource_mapping(self.artifact_refs) or not 1 <= len(self.artifact_refs) <= 8:
            raise ResourceError("INVALID_SPEC", "artifact_refs must be a bounded nonempty map")
        for name, ref in self.artifact_refs.items():
            identifier(name)
            if not _resource_mapping(ref) or set(ref) != {"digest", "location"}:
                raise ResourceError("INVALID_SPEC", "artifact ref needs digest/location")
            if type(ref["digest"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", ref["digest"]):
                raise ResourceError("INVALID_SPEC", "artifact digest must be sha256 hex")
            if type(ref["location"]) is not str or not 1 <= len(ref["location"]) <= 1024:
                raise ResourceError("INVALID_SPEC", "artifact location must be a bounded string")
        if type(self.entrypoint) is not str or not 1 <= len(self.entrypoint) <= 256:
            raise ResourceError("INVALID_SPEC", "entrypoint must be a bounded string")
        if type(self.argv) not in (tuple, list) or len(self.argv) > 64 or any(
                type(item) is not str or len(item) > 4096 for item in self.argv):
            raise ResourceError("INVALID_SPEC", "argv must be bounded strings")
        identifier(self.bootstrap_ref)
        if not _resource_mapping(self.access_refs) or len(self.access_refs) > 16 or any(
                type(k) is not str or type(v) is not str or len(v) > 1024
                for k, v in self.access_refs.items()):
            raise ResourceError("INVALID_SPEC", "access_refs must be bounded string references")
        negotiate_version(RESOURCE_PROTOCOL_VERSION, self.runtime_protocol_version)
        document(self.to_dict())
        for name in ("artifact_refs", "argv", "access_refs", "runtime_protocol_version"):
            object.__setattr__(self, name, _resource_value(getattr(self, name), freeze=True))

    def to_dict(self):
        return {
            "artifact_refs": {k: dict(v) for k, v in self.artifact_refs.items()},
            "entrypoint": self.entrypoint, "argv": list(self.argv),
            "bootstrap_ref": self.bootstrap_ref,
            "access_refs": dict(self.access_refs),
            "runtime_protocol_version": dict(self.runtime_protocol_version),
        }


@dataclass(frozen=True)
class WorkerRequest:
    worker_id: str
    allocation_id: str
    profile: ResourceProfile
    launch: WorkerLaunchSpec
    provision_deadline_ms: int
    placement: object = None
    reservation_group: object = None

    def __post_init__(self):
        identifier(self.worker_id)
        if type(self.profile) is not ResourceProfile or type(self.launch) is not WorkerLaunchSpec:
            raise ResourceError("INVALID_SPEC", "Worker request needs the exact resource profile and launch types")
        identifier(self.allocation_id)
        if type(self.provision_deadline_ms) is not int or self.provision_deadline_ms <= 0:
            raise ResourceError("INVALID_SPEC", "provision_deadline_ms must be a positive int")
        if self.placement is not None:
            if not _resource_mapping(self.placement) or set(self.placement) - {"required", "preferred"}:
                raise ResourceError("INVALID_SPEC", "placement supports required/preferred only")
            document(self.placement, 4096)
            object.__setattr__(self, "placement", _resource_value(self.placement, freeze=True))
        if self.reservation_group is not None:
            identifier(self.reservation_group)

    def to_dict(self):
        value = {
            "worker_id": self.worker_id, "allocation_id": self.allocation_id,
            "profile": self.profile.to_dict(), "launch": self.launch.to_dict(),
            "provision_deadline_ms": self.provision_deadline_ms,
        }
        if self.placement is not None:
            value["placement"] = _resource_value(self.placement, freeze=False)
        if self.reservation_group is not None:
            value["reservation_group"] = self.reservation_group
        return value


@dataclass(frozen=True)
class ReleaseSpec:
    allocation_id: str
    mode: str
    engine_receipt_ref: str
    terminate_deadline_ms: int
    reason: str

    def __post_init__(self):
        identifier(self.allocation_id)
        if type(self.mode) is not str or self.mode not in RELEASE_MODES:
            raise ResourceError("INVALID_SPEC", "release mode must be DRAINED or ABANDON")
        identifier(self.engine_receipt_ref)
        if type(self.terminate_deadline_ms) is not int or self.terminate_deadline_ms <= 0:
            raise ResourceError("INVALID_SPEC", "terminate_deadline_ms must be a positive int")
        if type(self.reason) is not str or not 1 <= len(self.reason) <= 256:
            raise ResourceError("INVALID_SPEC", "release reason must be a bounded string")

    def to_dict(self):
        return {
            "allocation_id": self.allocation_id, "mode": self.mode,
            "engine_receipt_ref": self.engine_receipt_ref,
            "terminate_deadline_ms": self.terminate_deadline_ms, "reason": self.reason,
        }


@dataclass(frozen=True)
class MutationContext:
    protocol_version: dict
    scope_id: str
    controller_epoch: int
    authority_token: str
    operation_id: str
    expected_revision: int

    def __post_init__(self):
        negotiate_version(RESOURCE_PROTOCOL_VERSION, self.protocol_version)
        object.__setattr__(self, "protocol_version", _resource_value(self.protocol_version, freeze=True))
        identifier(self.scope_id)
        if type(self.controller_epoch) is not int or self.controller_epoch < 0:
            raise ResourceError("INVALID_SPEC", "controller_epoch must be a nonnegative int")
        if type(self.authority_token) is not str or not 1 <= len(self.authority_token) <= 128:
            raise ResourceError("INVALID_SPEC", "authority_token must be a bounded opaque reference")
        identifier(self.operation_id)
        if type(self.expected_revision) is not int or self.expected_revision < 0:
            raise ResourceError("INVALID_SPEC", "expected_revision must be a nonnegative int")

    def to_dict(self):
        return {
            "protocol_version": dict(self.protocol_version), "scope_id": self.scope_id,
            "controller_epoch": self.controller_epoch, "authority_token": self.authority_token,
            "operation_id": self.operation_id, "expected_revision": self.expected_revision,
        }


@dataclass(frozen=True)
class ResourceScope:
    scope_id: str
    run_id: str
    provider_binding: dict
    authority_ref: str
    budget: dict

    def __post_init__(self):
        identifier(self.scope_id)
        identifier(self.run_id)
        if not _resource_mapping(self.provider_binding) or not 1 <= len(self.provider_binding) <= 16:
            raise ResourceError("INVALID_SPEC", "provider_binding must be a bounded map")
        document(self.provider_binding, 4096)
        identifier(self.authority_ref)
        validate_budget(self.budget)
        document(self.budget)
        for name in ("provider_binding", "budget"):
            object.__setattr__(self, name, _resource_value(getattr(self, name), freeze=True))

    def to_dict(self):
        return {
            "scope_id": self.scope_id, "run_id": self.run_id,
            "provider_binding": _resource_value(self.provider_binding, freeze=False),
            "authority_ref": self.authority_ref, "budget": dict(self.budget),
        }


@dataclass(frozen=True)
class ResourcePlan:
    scope_id: str
    desired_workers: tuple
    retirements: tuple
    budgets: object = None

    def __post_init__(self):
        identifier(self.scope_id)
        if type(self.desired_workers) not in (list, tuple) or type(self.retirements) not in (list, tuple):
            raise ResourceError("INVALID_SPEC", "Resource plan members must be closed sequences")
        if any(type(item) is not WorkerRequest for item in self.desired_workers):
            raise ResourceError("INVALID_SPEC", "desired_workers must be WorkerRequest values")
        if any(type(item) is not ReleaseSpec for item in self.retirements):
            raise ResourceError("INVALID_SPEC", "retirements must be ReleaseSpec values")
        workers = [item.allocation_id for item in self.desired_workers]
        if len(set(workers)) != len(workers):
            raise ResourceError("INVALID_SPEC", "duplicate allocation in desired_workers")
        retired = [item.allocation_id for item in self.retirements]
        if len(set(retired)) != len(retired) or set(retired) & set(workers):
            raise ResourceError("INVALID_SPEC", "retirements must be unique and absent from desired")
        if self.budgets is not None:
            validate_budget(self.budgets)
            document(self.budgets)
            object.__setattr__(self, "budgets", _resource_value(self.budgets, freeze=True))
        object.__setattr__(self, "desired_workers", tuple(self.desired_workers))
        object.__setattr__(self, "retirements", tuple(self.retirements))

    def to_dict(self):
        value = {
            "scope_id": self.scope_id,
            "desired_workers": [item.to_dict() for item in self.desired_workers],
            "retirements": [item.to_dict() for item in self.retirements],
        }
        if self.budgets is not None:
            value["budgets"] = dict(self.budgets)
        return value


def _profile(value):
    if type(value) is not dict or set(value) - {"requests", "limits", "requirements"} or "requests" not in value:
        raise ResourceError("INVALID_SPEC", "profile needs requests within a closed key set")
    return ResourceProfile(value["requests"], value.get("limits"), value.get("requirements"))


def _launch(value):
    if type(value) is not dict or set(value) != {
            "artifact_refs", "entrypoint", "argv", "bootstrap_ref",
            "access_refs", "runtime_protocol_version"}:
        raise ResourceError("INVALID_SPEC", "launch spec key set is unsupported")
    return WorkerLaunchSpec(
        value["artifact_refs"], value["entrypoint"], value["argv"],
        value["bootstrap_ref"], value["access_refs"], value["runtime_protocol_version"],
    )


def parse_plan(value, *, max_workers=64, max_retirements=64):
    """Accept the protocol v1 plan shape (inline or shared profile/launch refs)."""
    if type(value) is not dict or set(value) - {
            "scope_id", "profiles", "launches", "desired_workers",
            "retirements", "reservation_groups", "budgets", "note"}:
        raise ResourceError("INVALID_SPEC", "plan key set is unsupported")
    if "scope_id" not in value or "desired_workers" not in value:
        raise ResourceError("INVALID_SPEC", "plan needs scope_id and desired_workers")
    for name, limit in (("max_workers", max_workers), ("max_retirements", max_retirements)):
        _positive_int(limit, name)
    groups = value.get("reservation_groups")
    if groups is not None and (type(groups) is not list or len(groups) > 16):
        raise ResourceError("INVALID_SPEC", "reservation_groups must be a bounded list")
    if groups:
        raise ResourceError("UNSUPPORTED_CAPABILITY", "Reservation groups are not supported")
    if "note" in value:
        document(value["note"])
    profiles = value.get("profiles", {})
    launches = value.get("launches", {})
    if type(profiles) is not dict or type(launches) is not dict or len(profiles) > 64 or len(launches) > 64:
        raise ResourceError("INVALID_SPEC", "plan templates must be bounded maps")
    workers = value["desired_workers"]
    if type(workers) is not list or len(workers) > max_workers:
        raise ResourceError("INVALID_SPEC", "desired_workers exceeds the plan bound")
    parsed = []
    for item in workers:
        if type(item) is not dict or not {"worker_id", "allocation_id"} <= set(item) or set(item) - {
                "worker_id", "allocation_id", "profile", "profile_ref", "launch", "launch_ref",
                "placement", "provision_deadline_ms", "reservation_group"}:
            raise ResourceError("INVALID_SPEC", "worker request key set is unsupported")
        for inline, reference in (("profile", "profile_ref"), ("launch", "launch_ref")):
            if (inline in item) == (reference in item):
                raise ResourceError("INVALID_SPEC", inline + " and " + reference + " require exactly one")
        if "profile" in item:
            profile = item["profile"]
        else:
            ref = item["profile_ref"]
            if type(ref) is not str or ref not in profiles:
                raise ResourceError("INVALID_SPEC", "unknown profile_ref")
            profile = profiles[ref]
        if "launch" in item:
            launch = item["launch"]
        else:
            ref = item["launch_ref"]
            if type(ref) is not str or ref not in launches:
                raise ResourceError("INVALID_SPEC", "unknown launch_ref")
            launch = launches[ref]
        deadline = item.get("provision_deadline_ms")
        if deadline is None:
            raise ResourceError("INVALID_SPEC", "worker request needs provision_deadline_ms")
        parsed.append(WorkerRequest(
            item["worker_id"], item["allocation_id"], _profile(profile), _launch(launch),
            deadline, item.get("placement"), item.get("reservation_group"),
        ))
    retirements = value.get("retirements", [])
    if type(retirements) is not list or len(retirements) > max_retirements:
        raise ResourceError("INVALID_SPEC", "retirements exceeds the plan bound")
    releases = []
    for item in retirements:
        if type(item) is not dict or set(item) != {
                "allocation_id", "mode", "engine_receipt_ref", "terminate_deadline_ms", "reason"}:
            raise ResourceError("INVALID_SPEC", "release spec key set is unsupported")
        releases.append(ReleaseSpec(**item))
    return ResourcePlan(value["scope_id"], tuple(parsed), tuple(releases), value.get("budgets"))


_OBSERVATION_KEYS = frozenset({
    "allocation_id", "provider_uid", "boot_id", "phase", "observation",
    "observed_at_ms", "cleanup", "effective_resources", "conditions",
    "evidence_ref", "placement", "ownership", "observation_revision", "unit_exit_verification",
})


def validate_observation(value):
    if type(value) is not dict or set(value) - _OBSERVATION_KEYS or not {
            "allocation_id", "phase", "observation", "observed_at_ms",
            "cleanup", "observation_revision"} <= set(value):
        raise ResourceError("INVALID_SPEC", "allocation observation key set is unsupported")
    identifier(value["allocation_id"])
    if type(value["phase"]) is not str or value["phase"] not in HOST_PHASES:
        raise ResourceError("INVALID_SPEC", "unknown host phase")
    if type(value["observation"]) is not str or value["observation"] not in FRESHNESS:
        raise ResourceError("INVALID_SPEC", "observation must be FRESH or STALE_UNKNOWN")
    if type(value["cleanup"]) is not str or value["cleanup"] not in CLEANUP_STATES:
        raise ResourceError("INVALID_SPEC", "unknown cleanup state")
    if type(value["observed_at_ms"]) is not int or value["observed_at_ms"] < 0:
        raise ResourceError("INVALID_SPEC", "observed_at_ms must be a nonnegative int")
    if type(value["observation_revision"]) is not int or value["observation_revision"] < 0:
        raise ResourceError("INVALID_SPEC", "observation_revision must be a nonnegative int")
    for name in ("provider_uid", "boot_id", "evidence_ref"):
        item = value.get(name)
        if item is not None and (type(item) is not str or len(item) > 256):
            raise ResourceError("INVALID_SPEC", name + " must be a bounded string or null")
    if value["cleanup"] == "CONFIRMED" and not value.get("evidence_ref"):
        raise ResourceError("INVALID_SPEC", "confirmed cleanup requires exit evidence")
    effective = value.get("effective_resources")
    if effective is not None:
        _validate_requests(effective, "effective_resources")
    for name in ("conditions", "placement", "ownership"):
        item = value.get(name)
        if item is not None:
            document(item, 4096)
    placement = value.get('placement')
    if _plain_mapping(placement) is not None:
        if 'process_unit' in placement:
            validate_allocation_process_unit(placement['process_unit'])
        if 'exit_coverage' in placement:
            validate_process_exit_coverage(placement['exit_coverage'], allocation_id=value['allocation_id'], boot_id=value.get('boot_id'))
    if value.get('unit_exit_verification') is not None:
        validate_unit_exit_verification(value['unit_exit_verification'],
            allocation_id=value['allocation_id'], boot_id=value.get('boot_id'))
    document(value)
    return value


def required_isolation(profile: ResourceProfile) -> tuple[str, ...]:
    """Project bounded isolation tokens without granting resources or querying hosts."""
    if type(profile) is not ResourceProfile:
        raise ResourceError('INVALID_SPEC', 'Isolation requires a ResourceProfile')
    requirements = profile.requirements
    if requirements is None:
        return ()
    _measure_document(requirements)
    value = requirements.get('isolation')
    if value is None and 'isolation' not in requirements:
        return ()
    if type(value) is str:
        value = (value,)
    if (type(value) not in (tuple, list) or len(value) > 256
            or any(type(item) is not str or not item for item in value)):
        raise ResourceError('INVALID_SPEC', 'Isolation must contain finite nonempty strings')
    return tuple(sorted(set(value)))


class WorkerPlacementProvider(Protocol):
    """Read original host capabilities and birth facts; no resource mutation."""
    def worker_argv(self, host_id) -> tuple[str, ...]:
        """Return the original finite argv for this bound host without launching."""
        ...
    def verifies_running_observation(self, scope_id, allocation_id, boot_id,
                                    observation, *, work_authority: bool) -> bool:
        """Verify fresh physical birth and capacity; work authority also needs K3."""
        ...
    def device_host_feasible(self, host_id, profile) -> bool:
        """Read verified static device feasibility, independently of current usage."""
        ...


class ResourceProvider(Protocol):
    def describe_and_normalize(self, binding, requirements, spec): ...

    def ensure_present(self, allocation_id, immutable_spec, *, deadline: float):
        """Ensure the same immutable allocation by the caller's monotonic deadline."""
        ...

    def inspect(self, scope_id, page_token, *, deadline: float):
        """Return a bounded observation page within the same monotonic deadline."""
        ...

    def ensure_absent(self, exact_identity, terminate_deadline_ms): ...


class ResourceState(Protocol):
    def child_process_page(self, scope_id, allocation_id, *, after=None, limit=32, bounds):
        """Read original inventory; missing legacy coverage never means zero children."""
        ...
    def runtime_revision(self) -> str:
        """Read the original resource owner's platform revision; absent proof is fenced."""
        ...
    def accept_plan(self, context, validated_plan): ...

    def begin_close(self, context, close_spec): ...

    def read_snapshot(self, scope_id, page_token): ...

    def claim_operations(self, authority, now_ms, limit): ...

    def record_observations(self, authority, observations): ...

    def read_events(self, scope_id, cursor, limit): ...


def _process_fields(value, keys):
    if _plain_mapping(value) is None or set(value) != set(keys):
        raise ResourceError('INVALID_SPEC', 'Process evidence fields are not closed')


def _process_integer(value, positive=False):
    if type(value) is not int or not int(positive) <= value < 2**63:
        raise ResourceError('INVALID_SPEC', 'Process evidence requires an int63')


def _process_text(value, maximum=256):
    if type(value) is not str or not 0 < len(value) <= maximum or '\x00' in value:
        raise ResourceError('INVALID_SPEC', 'Process evidence requires bounded nonempty text')


def _process_digest(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{64}', value) is None:
        raise ResourceError('INVALID_SPEC', 'Process evidence requires an original digest')


def _process_birth_pair(value):
    _process_fields(value, {'pid', 'start'})
    _process_integer(value['pid'], True)
    start = value['start']
    if type(start) is not str or not 1 <= len(start) <= 32 or not start.isascii() or not start.isdecimal():
        raise ResourceError('INVALID_SPEC', 'Process birth requires its original Linux start string')


def _process_unit_pair(value):
    _process_fields(value, {'device', 'inode'})
    _process_integer(value['device']); _process_integer(value['inode'], True)


def validate_child_process_fact_fields(value):
    """One stdlib-only fact grammar shared by resource pages and execution DTOs."""
    _measure_document(value, 8192)
    if _plain_mapping(value) is None:
        raise ResourceError('INVALID_SPEC', 'Child fact must be a closed object')
    schema = value.get('schema')
    if schema == 'demiflow.child_process_birth.v1':
        names = {'run_id', 'fence', 'scope_id', 'allocation_id', 'boot_id', 'provider_uid',
                 'host_id', 'intent_id', 'machine_id', 'host_boot_id', 'pid_namespace'}
        _process_fields(value, names | {'schema', 'attempt', 'parent', 'guardian', 'command', 'unit', 'evidence_ref'})
        _process_integer(value['attempt'])
        for name in names: _process_text(value[name])
        for name in ('parent', 'guardian', 'command'): _process_birth_pair(value[name])
        _process_unit_pair(value['unit'])
        if len({value[name]['pid'] for name in ('parent', 'guardian', 'command')}) != 3:
            raise ResourceError('INVALID_SPEC', 'Original child births must be distinct')
    elif schema == 'demiflow.child_process_exit.v1':
        flags = {'guardian_gone', 'command_gone', 'descendants_empty'}
        _process_fields(value, {'schema', 'intent_id', 'kind', 'evidence_ref', 'observed_at_ms', 'birth_digest'} |
                        (flags if value.get('kind') == 'tree_exited' else set()))
        _process_text(value['intent_id']); _process_integer(value['observed_at_ms'])
        if value['kind'] == 'tree_exited':
            _process_digest(value['birth_digest'])
            if any(value[name] is not True for name in flags):
                raise ResourceError('INVALID_SPEC', 'Tree exit requires every original physical fact')
        elif value['kind'] != 'never_spawned' or value['birth_digest'] is not None:
            raise ResourceError('INVALID_SPEC', 'Invalid original never-spawned proof')
    else:
        raise ResourceError('INVALID_SPEC', 'Unknown child fact version')
    _process_text(value['evidence_ref'], 4096)
    return value


def validate_allocation_process_unit(value):
    """Preserve None as legacy unknown; never infer an empty process unit."""
    if value is None:
        return None
    _measure_document(value, 4096)
    _process_fields(value, {'schema', 'host_id', 'machine_id', 'host_boot_id', 'pid_namespace', 'process', 'unit', 'evidence_ref'})
    if value['schema'] != 'demiflow.allocation_process_unit.v1':
        raise ResourceError('INVALID_SPEC', 'Unknown allocation process unit version')
    for name in ('host_id', 'machine_id', 'host_boot_id', 'pid_namespace'): _process_text(value[name])
    _process_text(value['evidence_ref'], 4096)
    _process_birth_pair(value['process']); _process_unit_pair(value['unit'])
    return _resource_value(value, freeze=True)


def _child_cursor(value):
    _process_fields(value, {'schema', 'allocation_id', 'inventory_revision', 'offset', 'total_count', 'coverage', 'last_intent_id'})
    if value['schema'] != 'demiflow.child_process_cursor.v1' or value['coverage'] not in ('complete_v3', 'legacy_unknown'):
        raise ResourceError('INVALID_SPEC', 'Unknown child inventory cursor version')
    identifier(value['allocation_id']); _process_digest(value['inventory_revision'])
    _process_text(value['last_intent_id'])
    _process_integer(value['offset'], True); _process_integer(value['total_count'])
    if value['offset'] >= value['total_count']:
        raise ResourceError('INVALID_SPEC', 'Child inventory cursor exceeds its original count')


def validate_child_inventory_member(member, *, allocation_id):
    """Validate one original member shared by paging and whole-unit digests."""
    _measure_document(member, 8192)
    owner_fields = {'run_id', 'attempt', 'fence', 'scope_id', 'allocation_id', 'boot_id'}
    _process_fields(member, {'intent_id', 'owner', 'occurrence_id', 'birth', 'exit_proof'})
    _process_fields(member['owner'], owner_fields)
    _process_text(member['intent_id']); _process_digest(member['occurrence_id'])
    owner = member['owner']
    for name in owner_fields - {'attempt'}: _process_text(owner[name])
    _process_integer(owner['attempt'])
    if owner['allocation_id'] != allocation_id:
        raise ResourceError('FENCED', 'Child member changed original allocation')
    birth, proof = member['birth'], member['exit_proof']
    if birth is not None:
        validate_child_process_fact_fields(birth)
        if (birth['schema'] != 'demiflow.child_process_birth.v1' or birth['intent_id'] != member['intent_id']
                or any(birth[name] != owner[name] for name in owner_fields)):
            raise ResourceError('FENCED', 'Child inventory birth differs from original intent owner')
    if proof is not None:
        validate_child_process_fact_fields(proof)
        if proof['schema'] != 'demiflow.child_process_exit.v1' or proof['intent_id'] != member['intent_id']:
            raise ResourceError('FENCED', 'Child inventory exit differs from original intent')
        # A missing durable birth ACK is not proof of never-spawned.
        # For birth=None/tree_exited, 08 still verifies the referenced physical
        # birth and the complete unit inventory before 15 can retire its hold.
        if birth is not None and proof['kind'] == 'never_spawned':
            raise ResourceError('FENCED', 'Child exit does not match its actual birth state')
        if birth is not None and proof['birth_digest'] != hashlib.sha256(document(birth, 8192)).hexdigest():
            raise ResourceError('FENCED', 'Child exit differs from original physical birth digest')
    return member


def validate_child_process_page(value, *, allocation_id, after=None, limit=32, bounds):
    """Check a bounded consistent inventory page; only 15 proves completeness."""
    if type(limit) is not int or not 1 <= limit <= 32:
        raise ResourceError('INVALID_SPEC', 'Child page limit must be in 1..32')
    _measure_document(value, min(MAX_DOCUMENT_BYTES, bounds.max_control_bytes))
    _process_fields(value, {'schema', 'allocation_id', 'inventory_revision', 'members', 'next_cursor', 'total_count', 'coverage'})
    identifier(allocation_id)
    if (value['schema'] != 'demiflow.child_process_page.v1' or value['allocation_id'] != allocation_id
            or value['coverage'] not in ('complete_v3', 'legacy_unknown')):
        raise ResourceError('FENCED', 'Child inventory belongs to another allocation or coverage version')
    _process_digest(value['inventory_revision']); _process_integer(value['total_count'])
    if type(value['members']) not in (tuple, list) or len(value['members']) > min(limit, bounds.max_pending_events):
        raise ResourceError('INVALID_SPEC', 'Child page exceeds its original bounded member window')
    offset = 0
    if after is not None:
        _measure_document(after, 4096); _child_cursor(after)
        if any(after[name] != value[name] for name in ('allocation_id', 'inventory_revision', 'total_count', 'coverage')):
            raise ResourceError('FENCED', 'Child inventory changed during original pagination')
        offset = after['offset']
    identities = []
    for member in value['members']:
        validate_child_inventory_member(member, allocation_id=allocation_id)
        identities.append(member['intent_id'])
    if identities != sorted(set(identities)):
        raise ResourceError('INVALID_SPEC', 'Child page members must be canonical and unique')
    if after is not None and identities and identities[0] <= after['last_intent_id']:
        raise ResourceError('FENCED', 'Child page repeated or reordered a previous original intent')
    following = offset + len(identities)
    if following > value['total_count'] or (following < value['total_count'] and not identities):
        raise ResourceError('FENCED', 'Child inventory page omits its original members')
    cursor = value['next_cursor']
    if following == value['total_count']:
        if cursor is not None: raise ResourceError('FENCED', 'Complete child page cannot append members')
    else:
        _child_cursor(cursor)
        if cursor['offset'] != following or cursor['last_intent_id'] != identities[-1] or any(cursor[name] != value[name] for name in ('allocation_id', 'inventory_revision', 'total_count', 'coverage')):
            raise ResourceError('FENCED', 'Child cursor changed original inventory or skipped members')
    return _resource_value(value, freeze=True)


def validate_process_exit_coverage(value, *, allocation_id, boot_id):
    """Shape of 08's verified original exit coverage; absent stays legacy unknown."""
    if value is None:
        return None
    _measure_document(value, 4096)
    _process_fields(value, {'schema', 'allocation_id', 'boot_id', 'inventory_revision', 'coverage',
        'total_count', 'verified_intents', 'parent_gone', 'unit_empty', 'evidence_ref'})
    if (value['schema'] != 'demiflow.process_exit_coverage.v1'
            or (value['allocation_id'], value['boot_id']) != (allocation_id, boot_id)
            or value['coverage'] not in ('complete_v3', 'legacy_unknown')):
        raise ResourceError('FENCED', 'Exit coverage changed original allocation or version')
    identifier(allocation_id); _process_text(boot_id); _process_digest(value['inventory_revision'])
    for name in ('total_count', 'verified_intents'): _process_integer(value[name])
    _process_text(value['evidence_ref'], 4096)
    if (value['parent_gone'] is not True or type(value['unit_empty']) is not bool
            or value['verified_intents'] > value['total_count']
            or value['coverage'] == 'complete_v3' and value['verified_intents'] != value['total_count']
            or (value['coverage'] == 'legacy_unknown' or value['total_count'] > 0) and not value['unit_empty']):
        raise ResourceError('FENCED', 'Exit coverage lacks original complete inventory or whole-unit evidence')
    return _resource_value(value, freeze=True)


UNIT_EXIT_VERIFICATION_SCHEMA = 'demiflow.unit_exit_verification.v1'


def validate_unit_exit_verification(value, *, bounds=None, run_id=None, prior_attempt=None,
        scope_id=None, allocation_id=None, boot_id=None, spec_hash=None, fence=None,
        inventory_revision=None, member_count=None, member_digest=None, coverage=None):
    """Freeze 08's whole-unit verification with the original inventory identity.

    None stays unknown. This passive grammar neither probes a host nor releases
    quota. 15 must match the full authenticated page inventory and old scope;
    a complete empty census alone never proves that the physical unit exited.
    All optional expected fields, when provided, are exact original identities.
    """
    if value is None:
        return None
    maximum = min(16384, MAX_DOCUMENT_BYTES, bounds.max_control_bytes if bounds is not None else MAX_DOCUMENT_BYTES)
    size = _measure_document(value, maximum)
    _process_fields(value, {'schema','run_id','prior_attempt','scope_id','allocation_id','boot_id','spec_hash',
        'inventory_revision','member_count','member_digest','evidence_kind','exit_evidence_ref','fence'})
    if value['schema'] != UNIT_EXIT_VERIFICATION_SCHEMA:
        raise ResourceError('INVALID_SPEC','Unknown whole-unit verification version')
    for name in ('run_id','scope_id','allocation_id','boot_id','fence'): _process_text(value[name],128)
    for name in ('spec_hash','inventory_revision','member_digest'): _process_digest(value[name])
    _process_integer(value['prior_attempt']);_process_integer(value['member_count'])
    _process_text(value['exit_evidence_ref'],4096)
    if value['evidence_kind'] == 'complete_zero_intents':
        if value['member_count'] != 0 or value['member_digest'] != hashlib.sha256(b'[]').hexdigest():
            raise ResourceError('FENCED','Zero-intent verification requires the original complete empty inventory')
    elif value['evidence_kind'] != 'physical_unit_exit':
        raise ResourceError('INVALID_SPEC','Unknown whole-unit exit evidence kind')
    if coverage is not None and (coverage not in ('complete_v3','legacy_unknown')
            or coverage == 'legacy_unknown' and value['evidence_kind'] != 'physical_unit_exit'):
        raise ResourceError('FENCED','Legacy inventory requires original whole-unit exit evidence')
    expected=dict(run_id=run_id,prior_attempt=prior_attempt,scope_id=scope_id,allocation_id=allocation_id,
        boot_id=boot_id,spec_hash=spec_hash,fence=fence,inventory_revision=inventory_revision,
        member_count=member_count,member_digest=member_digest)
    if any(expected[name] is not None and value[name] != expected[name] for name in expected):
        raise ResourceError('FENCED','Whole-unit verification changed its original scope, fence or inventory')
    # The closed document has 14 scalar fields. Bound original/clone/frozen/
    # parse/encoding coexistence before constructing the independent copy.
    peak = 6*(2048*29 + 8*size) + 4*size
    if bounds is not None and peak > bounds.max_resident_bytes:
        raise ResourceError('QUOTA_EXCEEDED','Whole-unit verification exceeds its original copy/codec workspace')
    return _resource_value(value, freeze=True)


def unit_exit_member_digest(members, *, bounds):
    """Hash a bounded canonical original child inventory, including empty [].

    Members are the original child-page member objects in increasing intent
    order. For larger paged inventories use the identical canonical JSON array
    stream (opening bracket, canonical member bytes separated by commas, closing
    bracket); 08/15 retain their original fixed-page traversal and census proof.
    """
    if type(members) not in (tuple,list) or len(members)>bounds.max_pending_events:
        raise ResourceError('INVALID_SPEC','Child digest needs its bounded original inventory')
    size,nodes=_measure_document(members,min(MAX_DOCUMENT_BYTES,bounds.max_control_bytes),_shape=True)
    if 6*(2048*nodes+8*size)+4*size>bounds.max_resident_bytes:
        raise ResourceError('QUOTA_EXCEEDED','Child digest exceeds its original codec workspace')
    previous=None
    for member in members:
        _process_fields(member, {'intent_id','owner','occurrence_id','birth','exit_proof'})
        _process_text(member['intent_id'])
        if previous is not None and member['intent_id']<=previous:
            raise ResourceError('FENCED','Child digest inventory is reordered or duplicated')
        validate_child_inventory_member(member,allocation_id=member['owner']['allocation_id'])
        previous=member['intent_id']
    return hashlib.sha256(document(members,min(MAX_DOCUMENT_BYTES,bounds.max_control_bytes))).hexdigest()
