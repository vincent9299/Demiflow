"""Frozen v3 dataflow contracts (C01; cards C007-C074, C076-C088).

Design authority: ``docs/unified-runtime-v3-20261114/interfaces.pyi``. Every DTO
is a frozen dataclass whose inner Json/mapping/tuple state is deep-frozen and
detached from the caller in ``__post_init__``; live runtime objects (services,
callables, plans, sinks) are held by reference and never force-frozen. Runtime
type imports are TYPE_CHECKING-only so contracts never reverse-import
run_context/runtime; the few structural base/value types come from lower-level
modules that cannot import execution.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from collections.abc import Mapping

import ipaddress
import inspect
import math
import re
from collections.abc import Mapping as _RuntimeMapping
from copy import copy
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    AsyncIterator,
    Callable,
    Iterator,
    Literal,
    Mapping,
    Protocol,
    Sequence,
    runtime_checkable,
)

from .write_result import WriteResult
from .source_native import SourceNativeIdentity, SourceNativePending, SourceProbe
from .whole_finite_input import WholeFiniteSeal, validate_whole_finite_input, validate_whole_finite_inputs
from .worker_process import WorkerProcessControl
from .request_shares import RequestBindings, RequestControl
from demiflow.resources.contracts import ResourceProfile

from .dataflow_errors import DATAFLOW_ERROR_CODES, DataflowError
from .operator_execution import HISTORICAL_KERNEL_EFFECTS, validate_execution_contract
from .dataflow_kinds import REQUEST_SHARE_EVENTS, EXECUTION_SHARE_EVENTS, CHILD_PROCESS_EVENTS
from .execution_shares import (
    ExecutionLimits, ExecutionSlots, execution_cohort_id, freeze_control_bindings, freeze_execution_progress,
)

TERMINAL_WORKSPACE = 'demiflow.terminal_workspace.v1'

if TYPE_CHECKING:
    from socket import socket as Socket
    from .whole_registration import WholeInputRegistration
    from .kernel_spill import KernelSpillScope
    from .buffer_layout import NativeHoldingSnapshot
    from demiflow.data.datasink import Datasink
    from demiflow.data.datasource import Datasource, ReadTask
    from demiflow.data.plan import CallableSpec, LogicalPlan
    from demiflow.data.sources import SourcePlan
    from demiflow.data.stats import ExecutionMetadata
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    from demiflow.execution.pipeline.run_context import RunAction
    from demiflow.resources.contracts import WorkerLaunchSpec
    from demiflow.resources.manager import ResourceManager

Json = None | bool | int | float | str | list["Json"] | dict[str, "Json"]
Row = Mapping[str, object]
Provider = Literal["local", "native_remote", "ray_core"]
Mode = Literal["memory_incremental", "durable_incremental", "finite_sealed"]
Recovery = Literal["checkpoint", "final_commit", "delivery_only", "attempt_only"]

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_IDENT = re.compile(r"[A-Za-z0-9_.:\-]{1,128}\Z")
_JSON_MAX_DEPTH = 32
_JSON_MAX_NODES = 65536
_JSON_LEAF_TYPES = (type(None), bool, int, float, str)
_ROW_MAX_DEPTH = 64

# A fixed source is staged as native batches in its co-located terminal.
FIXED_SCAN_BATCHES = 'fixed_scan_batches.v1'

WORKER_PROVIDERS = frozenset({"local", "native_remote", "ray_core"})
_MODES = frozenset({"memory_incremental", "durable_incremental", "finite_sealed"})
_RECOVERIES = frozenset({"checkpoint", "final_commit", "delivery_only", "attempt_only"})
_NODE_KINDS = frozenset({"source", "transform", "relational", "terminal"})
_INPUT_REQUIREMENTS = frozenset({"incremental", "finite_complete"})
_ORDERINGS = frozenset({"none", "source_partition", "key_sequence", "global"})
_KERNEL_STATES = frozenset({"none", "auto_json", "adapter", "nonrecoverable"})
_KERNEL_EFFECTS = HISTORICAL_KERNEL_EFFECTS
_RESOURCE_ROLES = frozenset({"cpu", "gpu", "remote_api", "io"})
_REPLAYS = frozenset({"seek", "durable_spool", "attempt_only"})
_ROUTINGS = frozenset({"forward", "hash", "rebalance", "broadcast", "target", "adaptive"})
_DURABILITIES = frozenset({"ephemeral", "durable"})
_EFFECT_KINDS = frozenset({"lookup", "reserve", "mark_sent", "confirm", "unknown", "release_unsent"})
_EFFECT_STATUSES = frozenset({"absent", "reserved", "sent", "confirmed", "unknown", "unsent"})
JOURNAL_EVENT_KINDS = frozenset({
    "effect", "artifact", "artifact_read", "reserve", "read_action", "check_grant",
    "restrict_recovery", "native_request", "operator_checkpoint",
}) | REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS | CHILD_PROCESS_EVENTS
_EVENT_KINDS = JOURNAL_EVENT_KINDS | frozenset({
    "ready", "work_started", "work_finished", "work_released", "work_satisfaction", "work_frontier", "progress", "cut", "failure", "eoi", "closed", "data", "ack", "idle", "terminal", "checkpoint_wait", "checkpoint_pressure",
})
from .checkpoint_kinds import CHECKPOINT_EVENTS
_EVENT_KINDS |= CHECKPOINT_EVENTS
from .checkpoint_storage_control import STORAGE_CHECKPOINT_EVENTS
_EVENT_KINDS |= STORAGE_CHECKPOINT_EVENTS
_COMPLETIONS = frozenset({"source_exhausted", "terminal_satisfied", "cancelled", "incomplete"})
_PRODUCER_STATUSES = frozenset({"succeeded", "failed", "cancelled", "unknown"})
_POLL_STATUSES = frozenset({"record", "pending", "eoi"})
_ARTIFACT_KINDS = frozenset({"pin", "unpin", "inspect", "reserve_staging", "begin_staging", "prepare_staging",
                            "grow_staging", "settle_staging", "release_staging", "retain_closure",
                            "release_closure", "retire_scope"})
_REPLY_STATUSES = frozenset({"ok", "error", "pending"})
_SCOPE_CONDITIONS = frozenset({"input_eoi", "terminal_limit"})
NATIVE_JOURNAL_OPERATIONS = frozenset({
    "lookup", "reserve", "reserve_http_retry", "response", "failed",
    "references", "media_references", "bind_membership", "stage_image", "offline_lookup", "batch_membership", "write",
    "resource_budget", "optional_document", "external_content_binding",
})
_PROGRAM_KINDS = frozenset({"source", "callable", "aggregate", "sink", "native"})
_ACTION_PROGRAM_KINDS = frozenset({"aggregate", "sink"})
_EXECUTION_STATES = frozenset({"preparing", "running", "draining", "succeeded", "failed", "cancelled"})
CONTROL_INT_MAX = 2**63 - 1
_ACTION_KINDS = frozenset({"take", "take_all", "iter_rows", "iter_batches", "materialize", "run"})


def _err(message: str) -> DataflowError:
    return DataflowError("INVALID_CONTRACT", message)


def _budget_err(message: str) -> DataflowError:
    return DataflowError("BUDGET_EXCEEDED", message)


def _sha256(value, label: str) -> str:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise _err(label + " must be lowercase sha256 hex")
    return value


def _ident(value, label: str) -> str:
    if type(value) is not str or _IDENT.fullmatch(value) is None:
        raise _err(label + " must be a bounded identifier")
    return value


def _text(value, label: str, *, max_len: int = 256) -> str:
    if type(value) is not str or not 1 <= len(value) <= max_len:
        raise _err(label + " must be a bounded nonempty string")
    return value


def _opt_text(value, label: str, *, max_len: int = 256):
    if value is None:
        return None
    return _text(value, label, max_len=max_len)


def _int(value, label: str, *, minimum: int = 0, maximum: int | None = None) -> int:
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        limit = " >= " + str(minimum) if maximum is None else " in " + str(minimum) + ".." + str(maximum)
        raise _err(label + " must be an integer" + limit)
    return value


def _bool(value, label: str) -> bool:
    if type(value) is not bool:
        raise _err(label + " must be a bool")
    return value


def _enum(value, label: str, allowed) -> str:
    if type(value) is not str or value not in allowed:
        raise _err(label + " must be one of " + ",".join(sorted(allowed)))
    return value


def _artifact_key(value, label: str) -> str:
    if type(value) is not str or not 1 <= len(value) <= 1024:
        raise _err(label + " must be a bounded relative store key")
    if value.startswith("/") or "\\" in value:
        raise _err(label + " must be a relative POSIX key")
    if ".." in value.split("/"):
        raise _err(label + " must not traverse parent directories")
    if "?" in value or "#" in value or "://" in value or "@" in value:
        raise _err(label + " must not carry URL query, scheme or credentials")
    return value


def _freeze_json(value, label: str, depth: int = 0, budget: list | None = None):
    if budget is None:
        budget = [0, 0]
    budget[0] += 1
    if budget[0] > _JSON_MAX_NODES:
        raise _budget_err(label + " exceeds Json node budget")
    if depth > _JSON_MAX_DEPTH:
        raise _budget_err(label + " exceeds Json depth budget")
    if value is None or type(value) is bool or type(value) is int:
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise _err(label + " must be a finite number")
        return value
    if type(value) is str:
        budget[1] += len(value.encode("utf-8"))
        return value
    if type(value) is dict:
        frozen = {}
        for key, item in value.items():
            if type(key) is not str:
                raise _err(label + " keys must be strings")
            frozen[key] = _freeze_json(item, label, depth + 1, budget)
        return MappingProxyType(frozen)
    if type(value) is list:
        return tuple(_freeze_json(item, label, depth + 1, budget) for item in value)
    raise _err(label + " must be finite Json (no tuple/bytes/NaN)")


def _json_map(value, label: str) -> Mapping[str, Json]:
    if not isinstance(value, _RuntimeMapping):
        raise _err(label + " must be a mapping")
    budget = [0, 0]
    frozen = {}
    for key, item in value.items():
        if type(key) is not str or not 1 <= len(key) <= 256:
            raise _err(label + " keys must be bounded strings")
        frozen[key] = _freeze_json(item, label + "." + key, 1, budget)
    return MappingProxyType(frozen)


def _json_scalar(value, label: str):
    return _freeze_json(value, label)


def _tuple(value, label: str, check) -> tuple:
    if type(value) not in (tuple, list):
        raise _err(label + " must be a tuple or list")
    return tuple(check(item, label + "[" + str(index) + "]")
                 for index, item in enumerate(value))


def _ref(value, label: str):
    if not isinstance(value, ArtifactRef):
        raise _err(label + " must be an ArtifactRef")
    return value


def _opt_ref(value, label: str):
    if value is None:
        return None
    return _ref(value, label)


def _ref_tuple(value, label: str) -> tuple:
    return _tuple(value, label, _ref)


def _str_tuple(value, label: str) -> tuple:
    return _tuple(value, label, lambda v, l: _ident(v, l))


def _ref_map(value, label: str) -> Mapping[str, ArtifactRef]:
    if not isinstance(value, _RuntimeMapping):
        raise _err(label + " must be a mapping")
    frozen = {}
    for key, item in value.items():
        _ident(key, label + " key")
        frozen[key] = _ref(item, label + "." + key)
    return MappingProxyType(frozen)


def _int_map(value, label: str) -> Mapping[str, int]:
    if not isinstance(value, _RuntimeMapping):
        raise _err(label + " must be a mapping")
    frozen = {}
    for key, item in value.items():
        _ident(key, label + " key")
        frozen[key] = _int(item, label + "." + key, maximum=CONTROL_INT_MAX)
    return MappingProxyType(frozen)


def _float_map(value, label: str) -> Mapping[str, float]:
    if not isinstance(value, _RuntimeMapping):
        raise _err(label + " must be a mapping")
    frozen = {}
    for key, item in value.items():
        _ident(key, label + " key")
        try:
            valid = type(item) in (int, float) and math.isfinite(item) and item >= 0
        except OverflowError:
            valid = False
        if not valid:
            raise _err(label + "." + key + " must be a finite nonnegative number")
        frozen[key] = float(item)
    return MappingProxyType(frozen)


def thaw_json(value):
    """Return JSON containers for a contract's deep-frozen configuration."""
    kind = type(value)
    if kind in _JSON_LEAF_TYPES:
        return value
    if kind is dict or kind is MappingProxyType:
        return {key: thaw_json(item) for key, item in value.items()}
    if kind is tuple or kind is list:
        return [thaw_json(item) for item in value]
    if isinstance(value, _RuntimeMapping):
        return {key: thaw_json(item) for key, item in value.items()}
    return value


class _FrozenRowList(tuple):
    """Immutable list payload retaining its business type across decoding."""


class _FrozenRowSet(frozenset):
    """Immutable set payload retaining its mutable business container type."""


def thaw_record_value(value):
    """Return ordinary business containers without changing list/tuple identity."""
    from .buffer_layout import BufferRowRef
    if type(value) is BufferRowRef:
        return {key: thaw_record_value(value[key]) for key in value}
    kind = type(value)
    if (value is None or kind is str or kind is int or kind is float
            or kind is bool or kind is bytes):
        return value
    if isinstance(value, _RuntimeMapping):
        return {key: thaw_record_value(item) for key, item in value.items()}
    if isinstance(value, _FrozenRowList):
        return [thaw_record_value(item) for item in value]
    if type(value) is tuple:
        return tuple(thaw_record_value(item) for item in value)
    if type(value) is list:
        return [thaw_record_value(item) for item in value]
    if type(value) in (_FrozenRowSet, set):
        return {thaw_record_value(item) for item in value}
    if type(value) is frozenset:
        return frozenset(thaw_record_value(item) for item in value)
    from .array_values import numpy_value
    if numpy_value(value) is not None:
        return value.copy()
    return value


def _freeze_row_value(value, depth: int):
    if depth > _ROW_MAX_DEPTH:
        raise _budget_err("record row exceeds depth budget")
    if isinstance(value, _RuntimeMapping):
        return MappingProxyType({k: _freeze_row_value(v, depth + 1) for k, v in value.items()})
    if type(value) is list or isinstance(value, _FrozenRowList):
        return _FrozenRowList(_freeze_row_value(v, depth + 1) for v in value)
    if type(value) is tuple:
        return tuple(_freeze_row_value(v, depth + 1) for v in value)
    if type(value) in (set, _FrozenRowSet):
        return _FrozenRowSet(_freeze_row_value(v, depth + 1) for v in value)
    if type(value) is frozenset:
        return frozenset(_freeze_row_value(v, depth + 1) for v in value)
    from .array_values import numpy_value, freeze_array
    if numpy_value(value) is not None:
        try:
            return freeze_array(value)
        except ValueError as exc:
            raise _err(str(exc)) from exc
    return value


def _row(value, label: str) -> Mapping[str, object]:
    if not isinstance(value, _RuntimeMapping):
        raise _err(label + " must be a mapping row")
    frozen = {}
    for key, item in value.items():
        if type(key) is not str:
            raise _err(label + " keys must be strings")
        frozen[key] = _freeze_row_value(item, 1)
    return MappingProxyType(frozen)


def _record_value(value, label: str):
    """Freeze the same closed business domain at the payload root.

    Column rows retain their original string-key check. The shared typed codec
    validates every leaf and its byte/node budget before transport; this root
    check does not admit code objects or invoke serialization hooks.
    """
    from .buffer_layout import BufferRowRef
    if type(value) is BufferRowRef:
        return value  # Exact internal validated layout; its owner stays live.
    if isinstance(value, _RuntimeMapping):
        return _row(value, label)
    if type(value) in (bool, int, float, str, bytes, list, tuple, set, frozenset,
                       _FrozenRowList, _FrozenRowSet):
        return _freeze_row_value(value, 0)
    from .scalar_values import _TYPES
    if type(value) in _TYPES:
        return value  # Closed immutable temporal/decimal types; codec checks details.
    from .array_values import numpy_value
    if numpy_value(value) is not None:
        return _freeze_row_value(value, 0)
    raise _err(label + " must be a non-null data value supported by the record codec")


def _profile(value, label: str) -> ResourceProfile:
    if not isinstance(value, ResourceProfile):
        raise _err(label + " must be a ResourceProfile")
    return value


def _write_result(value, label: str):
    if value is None:
        return None
    if not isinstance(value, WriteResult):
        raise _err(label + " must be a WriteResult")
    return value


def _exactly_one(a, b, label: str) -> None:
    if (a is None) == (b is None):
        raise _err(label + " requires exactly one of the two alternatives")


def _at_most_one(a, b, label: str) -> None:
    if a is not None and b is not None:
        raise _err(label + " allows at most one of the two alternatives")

@dataclass(frozen=True)
class ArtifactRef:
    digest: str
    size_bytes: int
    store_id: str
    key: str
    media_type: str

    def __post_init__(self):
        _sha256(self.digest, "ArtifactRef.digest")
        _int(self.size_bytes, "ArtifactRef.size_bytes", maximum=CONTROL_INT_MAX)
        _ident(self.store_id, "ArtifactRef.store_id")
        _artifact_key(self.key, "ArtifactRef.key")
        _text(self.media_type, "ArtifactRef.media_type")


@dataclass(frozen=True)
class Bounds:
    max_nodes: int
    max_edges: int
    max_partitions: int
    max_depth: int
    max_control_bytes: int
    max_row_bytes: int
    max_batch_bytes: int
    max_resident_bytes: int
    max_spill_bytes: int
    max_state_bytes: int
    max_pending_events: int
    max_open_files: int
    max_output_rows: int
    timeout_ms: int

    def __post_init__(self):
        for name in (
            "max_nodes", "max_edges", "max_partitions", "max_depth", "max_control_bytes",
            "max_row_bytes", "max_batch_bytes", "max_resident_bytes", "max_spill_bytes",
            "max_state_bytes", "max_pending_events", "max_open_files", "max_output_rows",
            "timeout_ms",
        ):
            _int(getattr(self, name), "Bounds." + name, minimum=1, maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class InputPort:
    name: str
    requirement: Literal["incremental", "finite_complete"]
    ordering: Literal["none", "source_partition", "key_sequence", "global"]
    schema_ref: ArtifactRef | None

    def __post_init__(self):
        _ident(self.name, "InputPort.name")
        _enum(self.requirement, "InputPort.requirement", _INPUT_REQUIREMENTS)
        _enum(self.ordering, "InputPort.ordering", _ORDERINGS)
        _opt_ref(self.schema_ref, "InputPort.schema_ref")


@dataclass(frozen=True)
class KernelSpec:
    kind: str
    implementation_ref: ArtifactRef | None
    configuration: Mapping[str, Json]
    inputs: tuple[InputPort, ...]
    state: Literal["none", "auto_json", "adapter", "nonrecoverable"]
    effect: Literal["pure", "replayable_external", "committing", "unknown_replay_forbidden", "journaled"]
    resource_role: Literal["cpu", "gpu", "remote_api", "io"]
    profile: ResourceProfile
    output_bound_bytes: int
    mergeable: bool

    def __post_init__(self):
        _ident(self.kind, "KernelSpec.kind")
        _opt_ref(self.implementation_ref, "KernelSpec.implementation_ref")
        object.__setattr__(self, "configuration", _json_map(self.configuration, "KernelSpec.configuration"))
        object.__setattr__(self, "inputs", _tuple(self.inputs, "KernelSpec.inputs", lambda v, l: _is_input_port(v, l)))
        _enum(self.state, "KernelSpec.state", _KERNEL_STATES)
        _enum(self.effect, "KernelSpec.effect", _KERNEL_EFFECTS)
        _enum(self.resource_role, "KernelSpec.resource_role", _RESOURCE_ROLES)
        _profile(self.profile, "KernelSpec.profile")
        _int(self.output_bound_bytes, "KernelSpec.output_bound_bytes", maximum=CONTROL_INT_MAX)
        _bool(self.mergeable, "KernelSpec.mergeable")
        validate_execution_contract(self)
        if 'local_read_roots' in self.configuration:
            from .filesystem_access import local_read_roots
            local_read_roots(self.configuration['local_read_roots'])

    def uses_measured_workspace(self, sealed_bounds):
        """Did this physical grant select actual occupancy for codec and task state?"""
        if 'codec_min_bytes' not in self.configuration:
            return False
        from demiflow.execution.contracts.relational_region import MEASURED_KINDS, relational_full_bytes
        if self.kind in MEASURED_KINDS:
            return self.profile.requests['memory_bytes'] < relational_full_bytes(self, sealed_bounds)
        full = sealed_bounds.max_batch_bytes + sealed_bounds.max_row_bytes
        if 'task_batch_rows' in self.configuration and self.state != 'none':
            full += sealed_bounds.max_state_bytes
        return self.profile.requests['memory_bytes'] < full

    def with_memory_bytes(self, memory_bytes, *, sealed_bounds=None):
        """Bind the codec and terminal workspace to this kernel's selected grant."""
        preferred = self.profile.requests['memory_bytes']
        minimum = self.configuration.get('codec_min_bytes', preferred)
        native = self.configuration.get('native_input_min_bytes')
        if native is not None:
            contract = self.configuration.get('execution_contract') or {}
            if (contract.get('native_input') != 'preserve_backing' or type(native) is not int
                    or not 1 <= native <= minimum):
                raise _err('native input window requires its sealed preserve_backing floor')
            # The 04 physical proof admits this floor only for actual sealed
            # same_host_shared inputs (validate_native_windows).
            minimum = native
        _int(memory_bytes, 'kernel memory window', minimum=1, maximum=CONTROL_INT_MAX)
        if not minimum <= memory_bytes <= preferred:
            raise _err('physical codec window exceeds declared range')
        config = thaw_json(self.configuration)
        terminal = config.get('terminal_memory')
        if terminal is not None:
            if 'payload_bytes' in terminal:
                payload = memory_bytes - terminal['metadata_bytes']
                if (sealed_bounds is not None and 'carrier' not in terminal and
                        payload < sealed_bounds.max_batch_bytes + sealed_bounds.max_row_bytes):
                    config['terminal_memory'] = {'schema': TERMINAL_WORKSPACE, 'resident_bytes': memory_bytes}
                else:
                    terminal['payload_bytes'] = payload
            elif 'resident_bytes' in terminal:
                terminal['resident_bytes'] = memory_bytes
        profile = replace(self.profile, requests={**self.profile.requests, 'memory_bytes': memory_bytes})
        return replace(self, profile=profile, configuration=config)


def _is_input_port(value, label):
    if not isinstance(value, InputPort):
        raise _err(label + " must be an InputPort")
    return value


@dataclass(frozen=True)
class GraphNode:
    occurrence_id: str
    semantic_id: str
    kind: Literal["source", "transform", "relational", "terminal"]
    kernel: KernelSpec
    program_ref: ArtifactRef | None
    shared_token: str

    def __post_init__(self):
        _sha256(self.occurrence_id, "GraphNode.occurrence_id")
        _sha256(self.semantic_id, "GraphNode.semantic_id")
        _enum(self.kind, "GraphNode.kind", _NODE_KINDS)
        if not isinstance(self.kernel, KernelSpec):
            raise _err("GraphNode.kernel must be a KernelSpec")
        _opt_ref(self.program_ref, "GraphNode.program_ref")
        if type(self.shared_token) is not str or not re.fullmatch(r"[0-9]{1,20}", self.shared_token):
            raise _err("GraphNode.shared_token must be the decimal first-occurrence index")


@dataclass(frozen=True)
class GraphEdge:
    edge_id: str
    producer: str
    output_port: str
    consumer: str
    input_port: str

    def __post_init__(self):
        _sha256(self.edge_id, "GraphEdge.edge_id")
        _sha256(self.producer, "GraphEdge.producer")
        _ident(self.output_port, "GraphEdge.output_port")
        _sha256(self.consumer, "GraphEdge.consumer")
        _ident(self.input_port, "GraphEdge.input_port")


@dataclass(frozen=True)
class FitJobNode:
    occurrence_id: str
    semantic_id: str
    configuration: Mapping[str, Json]
    program_ref: ArtifactRef | None

    def __post_init__(self):
        _sha256(self.occurrence_id, "FitJobNode.occurrence_id")
        _sha256(self.semantic_id, "FitJobNode.semantic_id")
        _opt_ref(self.program_ref, "FitJobNode.program_ref")
        object.__setattr__(self, "configuration", _json_map(self.configuration, "FitJobNode.configuration"))


@dataclass(frozen=True)
class FitJobStage:
    stage_id: str
    occurrence_id: str

    def __post_init__(self):
        _ident(self.stage_id, "FitJobStage.stage_id")
        _sha256(self.occurrence_id, "FitJobStage.occurrence_id")


@dataclass(frozen=True)
class ValueEdge:
    """One complete value. Logical endpoints name occurrences, physical endpoints name stages."""
    producer: str
    output_port: str
    consumer: str
    input_port: str
    kind: Literal["fixed_dataset", "model_manifest"]
    step: int | None = None

    def __post_init__(self):
        for name in ("producer", "consumer", "output_port", "input_port"):
            _ident(getattr(self, name), "ValueEdge." + name)
        if self.kind == "fixed_dataset" and self.step is None and self.output_port == "dataset":
            return
        if self.kind == "model_manifest" and self.output_port == "manifest":
            _int(self.step, "ValueEdge.step", minimum=1, maximum=CONTROL_INT_MAX)
            return
        raise _err("invalid value edge type, selector or output port")


def _value_ports(owner, job_type, schema_name):
    for name, expected in (("jobs", job_type), ("value_edges", ValueEdge)):
        value = getattr(owner, name)
        if type(value) not in (tuple, list) or any(type(item) is not expected for item in value):
            raise _err(name + " has incorrect member type")
        object.__setattr__(owner, name, tuple(value))
    expected_schema = schema_name + (".v4" if owner.jobs else ".v3")
    current_physical = schema_name == 'demiflow.physical_dataflow' and owner.schema in (schema_name + '.v5', schema_name + '.v6', schema_name + '.v7', schema_name + '.v8', schema_name + '.v9')
    current_graph = schema_name == 'demiflow.dataflow_graph' and owner.schema == schema_name + '.v5'
    if (owner.schema != expected_schema and not current_physical and not current_graph) or bool(owner.jobs) != bool(owner.value_edges):
        raise _err("value ports require a training graph and its original format")


@dataclass(frozen=True)
class ProgramLoadFacts:
    """Authenticated loading materials and an optional trusted decoder proof.

    The graph artifact authenticates these facts. Only the program owner can
    establish a profile's ABI/helper semantics or actual shared lifetime; this
    passive value grants neither resources nor execution permission.
    """
    schema: str
    manifest_ref: ArtifactRef
    mode: str
    payload_ref: ArtifactRef | None
    source_refs: Mapping[str, ArtifactRef]
    shared_owner: str | None
    decoder_profile: str | None
    retained_bytes: int | None
    decode_peak_bytes: int | None

    def __post_init__(self):
        from .program_loading import validate_program_load_facts
        validate_program_load_facts(self)
        object.__setattr__(self, 'source_refs', MappingProxyType(dict(self.source_refs)))


@dataclass(frozen=True)
class DataflowGraph:
    schema: Literal["demiflow.dataflow_graph.v3", "demiflow.dataflow_graph.v4", "demiflow.dataflow_graph.v5"]
    action_id: str
    dag_id: str
    nodes: tuple[GraphNode, ...]
    edges: tuple[GraphEdge, ...]
    terminals: tuple[str, ...]
    sources: tuple[str, ...]

    jobs: tuple[FitJobNode, ...] = ()
    value_edges: tuple[ValueEdge, ...] = ()
    program_loads: Mapping[str, ProgramLoadFacts] | None = None

    def __post_init__(self):
        _value_ports(self, FitJobNode, "demiflow.dataflow_graph")
        _ident(self.action_id, "DataflowGraph.action_id")
        _sha256(self.dag_id, "DataflowGraph.dag_id")
        object.__setattr__(self, "nodes", _tuple(self.nodes, "DataflowGraph.nodes", lambda v, l: _is_graph_node(v, l)))
        object.__setattr__(self, "edges", _tuple(self.edges, "DataflowGraph.edges", lambda v, l: _is_graph_edge(v, l)))
        object.__setattr__(self, "terminals", _str_tuple(self.terminals, "DataflowGraph.terminals"))
        object.__setattr__(self, "sources", _str_tuple(self.sources, "DataflowGraph.sources"))
        from .program_loading import freeze_graph_program_loads
        object.__setattr__(self, 'program_loads', freeze_graph_program_loads(self))


def _is_graph_node(value, label):
    if not isinstance(value, GraphNode):
        raise _err(label + " must be a GraphNode")
    return value


def _is_graph_edge(value, label):
    if not isinstance(value, GraphEdge):
        raise _err(label + " must be a GraphEdge")
    return value


@dataclass(frozen=True)
class SourceSnapshot:
    source_id: str
    kind: str
    immutable_identity: Mapping[str, Json]
    finite: bool
    replay: Literal["seek", "durable_spool", "attempt_only"]
    manifest_ref: ArtifactRef | None

    def __post_init__(self):
        _sha256(self.source_id, "SourceSnapshot.source_id")
        _ident(self.kind, "SourceSnapshot.kind")
        object.__setattr__(self, "immutable_identity", _json_map(self.immutable_identity, "SourceSnapshot.immutable_identity"))
        _bool(self.finite, "SourceSnapshot.finite")
        _enum(self.replay, "SourceSnapshot.replay", _REPLAYS)
        _opt_ref(self.manifest_ref, "SourceSnapshot.manifest_ref")


@dataclass(frozen=True)
class SourceSplit:
    split_id: str
    source_id: str
    locator: Mapping[str, Json]
    start_cursor: Mapping[str, Json]
    estimated_bytes: int | None
    required_domain: str

    def __post_init__(self):
        _sha256(self.split_id, "SourceSplit.split_id")
        _sha256(self.source_id, "SourceSplit.source_id")
        object.__setattr__(self, "locator", _json_map(self.locator, "SourceSplit.locator"))
        object.__setattr__(self, "start_cursor", _json_map(self.start_cursor, "SourceSplit.start_cursor"))
        if self.estimated_bytes is not None:
            _int(self.estimated_bytes, "SourceSplit.estimated_bytes", maximum=CONTROL_INT_MAX)
        _ident(self.required_domain, "SourceSplit.required_domain")


@dataclass(frozen=True)
class SourceCursor:
    split_id: str
    offset: Mapping[str, Json]
    next_sequence: int
    end_of_input: bool
    lease_ref: ArtifactRef | None
    pending_refs: tuple[ArtifactRef, ...]

    def __post_init__(self):
        _sha256(self.split_id, "SourceCursor.split_id")
        frozen = _json_map(self.offset, "SourceCursor.offset")
        if not frozen:
            raise _err("SourceCursor.offset must not be empty")
        object.__setattr__(self, "offset", frozen)
        _int(self.next_sequence, "SourceCursor.next_sequence", maximum=CONTROL_INT_MAX)
        _bool(self.end_of_input, "SourceCursor.end_of_input")
        _opt_ref(self.lease_ref, "SourceCursor.lease_ref")
        object.__setattr__(self, "pending_refs", _ref_tuple(self.pending_refs, "SourceCursor.pending_refs"))


@dataclass(frozen=True)
class BlockPartition:
    """Logical output block, independent of its bounded physical worker host."""
    occurrence_id: str
    index: int
    count: int

    def __post_init__(self):
        _sha256(self.occurrence_id, "BlockPartition.occurrence_id")
        _int(self.index, "BlockPartition.index", maximum=CONTROL_INT_MAX)
        _int(self.count, "BlockPartition.count", minimum=1, maximum=CONTROL_INT_MAX)
        if self.index >= self.count:
            raise _err("BlockPartition.index must be below count")


@dataclass(frozen=True)
class ExternalContent:
    """A typed material dependency; actual access and custody belong to 14.

    The original URI/digest and DomainProof describe content and observed
    reachability. They do not authenticate a provider or prove a physical
    incarnation. No I/O or secret/provider resolution occurs in this value.
    """
    kind: str
    provider: str
    store_id: str
    object_ref: Mapping[str, str]
    size_bytes: int
    domain: DomainProof
    retention: str

    def __post_init__(self):
        from urllib.parse import urlsplit
        if type(self.kind) is not str or self.kind != 'external_content':
            raise _err('ExternalContent requires its explicit kind')
        _ident(self.provider, 'ExternalContent.provider')
        _ident(self.store_id, 'ExternalContent.store_id')
        if not isinstance(self.object_ref, _RuntimeMapping) or set(self.object_ref) != {'uri', 'sha256'}:
            raise _err('ExternalContent.object_ref requires only uri and sha256')
        uri = _text(self.object_ref['uri'], 'ExternalContent.object_ref.uri', max_len=4096)
        if any(ord(char) < 32 or ord(char) == 127 for char in uri):
            raise _err('ExternalContent URI contains control characters')
        try:
            if not urlsplit(uri).scheme:
                raise ValueError('missing scheme')
        except ValueError as exc:
            raise _err('ExternalContent URI requires an explicit valid scheme') from exc
        _sha256(self.object_ref['sha256'], 'ExternalContent.object_ref.sha256')
        object.__setattr__(self, 'object_ref', MappingProxyType(dict(self.object_ref)))
        _int(self.size_bytes, 'ExternalContent.size_bytes', maximum=CONTROL_INT_MAX)
        if (type(self.domain) is not DomainProof or not self.domain.durable
                or self.domain.store_id != self.store_id):
            raise _err('ExternalContent requires its original durable store domain')
        _enum(self.retention, 'ExternalContent.retention', {'provider_persistent', 'engine_owned'})

    def __hash__(self):
        # Equality includes every field. This smaller hash is only a bounded
        # in-process collection key and never a content/permission identity.
        return hash((self.provider, self.store_id, self.object_ref['uri'], self.object_ref['sha256']))


MAX_RECORD_MATERIAL_REFS = 64


def validate_record_material_refs(refs):
    """Closed material dependencies, without granting access or retention."""
    if type(refs) is not tuple:
        raise _err('Record.material_refs must be a tuple of material references')
    if len(refs) > MAX_RECORD_MATERIAL_REFS:
        raise _budget_err('Record.material_refs exceeds its reference budget')
    seen = {}
    for ref in refs:
        if type(ref) is ArtifactRef and ref.key == ref.digest:
            key = ('artifact', ref.store_id, ref.digest)
        elif type(ref) is ExternalContent:
            domain = ref.domain
            key = ('external', ref.provider, ref.store_id, ref.object_ref['uri'], ref.object_ref['sha256'],
                   domain.host_id, domain.namespace_digest, domain.challenge_digest, ref.retention)
        else:
            raise _err('Record.material_refs requires content-addressed ArtifactRef or exact ExternalContent')
        previous = seen.setdefault(key, ref.size_bytes)
        if previous != ref.size_bytes:
            raise _err('Record.material_refs has conflicting material sizes')
    if len(set(refs)) != len(refs):
        raise _err('Record.material_refs contains duplicate references')
    return refs


@dataclass(frozen=True)
class MaterialOutput:
    """In-process result from an adapter with a sealed material-output capability."""
    value: object
    material_refs: tuple[ArtifactRef | ExternalContent, ...] = ()

    def __post_init__(self):
        validate_record_material_refs(self.material_refs)


class _RecordBodyFacts:
    """Lazy measurements owned only by an engine-frozen Record body.

    These are sizes, never encoded data, resource grants or shell metadata.
    The private object is not a dataclass field or a wire/checkpoint member.
    """
    __slots__ = ('native_bytes', 'typed_bytes', 'typed_workspace_bytes')

    def __init__(self):
        self.native_bytes = self.typed_bytes = self.typed_workspace_bytes = None


@dataclass(frozen=True)
class Record:
    """One typed business value or payload ref; None still means no inline value.

    Row remains the mapping contract for operations addressing named columns.
    Reducer outputs may instead be any non-null value in the closed data codec.
    """
    record_id: str
    source_position: Mapping[str, Json]
    payload_ref: ArtifactRef | None
    inline: object | None
    encoded_bytes: int
    sequence: int
    schema_ref: ArtifactRef | None = None
    block_partition: BlockPartition | None = None
    material_refs: tuple[ArtifactRef | ExternalContent, ...] = ()
    _transport_hold: object | None = field(default=None, repr=False, compare=False)

    def __post_init__(self):
        _sha256(self.record_id, "Record.record_id")
        object.__setattr__(self, "source_position", _json_map(self.source_position, "Record.source_position"))
        _opt_ref(self.payload_ref, "Record.payload_ref")
        _exactly_one(self.payload_ref, self.inline, "Record payload")
        if self.inline is not None:
            object.__setattr__(self, "inline", _record_value(self.inline, "Record.inline"))
        _int(self.encoded_bytes, "Record.encoded_bytes", maximum=CONTROL_INT_MAX)
        _int(self.sequence, "Record.sequence", maximum=CONTROL_INT_MAX)
        _opt_ref(self.schema_ref, "Record.schema_ref")
        if self.block_partition is not None and type(self.block_partition) is not BlockPartition:
            raise _err("Record.block_partition must be a BlockPartition")
        validate_record_material_refs(self.material_refs)
        # Deliberately outside dataclass fields: public construction cannot
        # inject another body's measurements, and identity/wire stay unchanged.
        object.__setattr__(self, '_body_facts', _RecordBodyFacts())


@dataclass(frozen=True)
class SourcePoll:
    status: Literal["record", "pending", "eoi"]
    record: Record | None
    retry_after_ms: int

    def __post_init__(self):
        _enum(self.status, "SourcePoll.status", _POLL_STATUSES)
        _int(self.retry_after_ms, "SourcePoll.retry_after_ms", maximum=CONTROL_INT_MAX)
        if self.status == "record":
            if not isinstance(self.record, Record):
                raise _err("SourcePoll.record status requires a Record")
            if self.retry_after_ms != 0:
                raise _err("SourcePoll.record status requires retry_after_ms=0")
        elif self.status == "pending":
            if self.record is not None:
                raise _err("SourcePoll.pending status must not carry a record")
            if self.retry_after_ms <= 0:
                raise _err("SourcePoll.pending status requires retry_after_ms>0")
        else:
            if self.record is not None:
                raise _err("SourcePoll.eoi status must not carry a record")
            if self.retry_after_ms != 0:
                raise _err("SourcePoll.eoi status requires retry_after_ms=0")


@dataclass(frozen=True)
class Distribution:
    schema: str
    kind: str
    partitions: tuple[str, ...]
    keys: tuple[str, ...] = ()
    key_encoding_version: str | None = None
    partition_function: str | None = None
    order: str = 'none'
    boundaries_ref: ArtifactRef | None = None

    def __post_init__(self):
        from .distribution import validate_layout, KINDS, ORDERS, SCHEMA
        _enum(self.schema, 'Distribution.schema', {SCHEMA})
        _enum(self.kind, 'Distribution.kind', KINDS)
        _enum(self.order, 'Distribution.order', ORDERS)
        object.__setattr__(self, 'partitions', _str_tuple(self.partitions, 'Distribution.partitions'))
        if not isinstance(self.keys, (list, tuple)):
            raise _err('Distribution.keys must be a bounded column sequence')
        keys = tuple(_text(key, 'Distribution.keys') for key in self.keys)
        object.__setattr__(self, 'keys', keys)
        _opt_text(self.key_encoding_version, 'Distribution.key_encoding_version')
        _opt_text(self.partition_function, 'Distribution.partition_function')
        if self.boundaries_ref is not None:
            _ref(self.boundaries_ref, 'Distribution.boundaries_ref')
        validate_layout(schema=self.schema, kind=self.kind, partitions=self.partitions,
            keys=keys, key_encoding_version=self.key_encoding_version,
            partition_function=self.partition_function, order=self.order,
            boundaries_ref=self.boundaries_ref)


@dataclass(frozen=True)
class StageSpec:
    stage_id: str
    occurrences: tuple[str, ...]
    partitions: tuple[str, ...]
    profile: ResourceProfile
    replica_min: int
    replica_target: int
    replica_max: int
    resident_bytes: int
    output_bytes: int
    state_bytes: int
    kernel_refs: tuple[ArtifactRef, ...]

    kernel_memory_bytes: Mapping[str, int] | None = None
    instance_resident_bytes: int | None = None
    work_buffer_bytes: int | None = None
    output_distributions: Mapping[str, Distribution] | None = None
    kernel_spill_bytes: Mapping[str, int] | None = None

    def __post_init__(self):
        _ident(self.stage_id, "StageSpec.stage_id")
        object.__setattr__(self, "occurrences", _str_tuple(self.occurrences, "StageSpec.occurrences"))
        object.__setattr__(self, "partitions", _str_tuple(self.partitions, "StageSpec.partitions"))
        _profile(self.profile, "StageSpec.profile")
        _int(self.replica_min, "StageSpec.replica_min", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.replica_target, "StageSpec.replica_target", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.replica_max, "StageSpec.replica_max", minimum=1, maximum=CONTROL_INT_MAX)
        if not self.replica_min <= self.replica_target <= self.replica_max:
            raise _err("StageSpec replicas must satisfy min<=target<=max")
        _int(self.resident_bytes, "StageSpec.resident_bytes", maximum=CONTROL_INT_MAX)
        _int(self.output_bytes, "StageSpec.output_bytes", maximum=CONTROL_INT_MAX)
        _int(self.state_bytes, "StageSpec.state_bytes", maximum=CONTROL_INT_MAX)
        object.__setattr__(self, "kernel_refs", _ref_tuple(self.kernel_refs, "StageSpec.kernel_refs"))
        if self.kernel_memory_bytes is not None:
            windows = _json_map(self.kernel_memory_bytes, "StageSpec.kernel_memory_bytes")
            if not windows or not windows.keys() <= set(self.occurrences):
                raise _err("kernel memory windows must name assigned occurrences")
            for value in windows.values():
                _int(value, "kernel memory window", minimum=1, maximum=CONTROL_INT_MAX)
            object.__setattr__(self, "kernel_memory_bytes", windows)
        if self.kernel_spill_bytes is not None:
            windows = _json_map(self.kernel_spill_bytes, 'StageSpec.kernel_spill_bytes')
            if not windows.keys() <= set(self.occurrences):
                raise _err('Kernel spill windows must name assigned occurrences')
            for value in windows.values():
                _int(value, 'Kernel spill window', maximum=CONTROL_INT_MAX)
            object.__setattr__(self, 'kernel_spill_bytes', windows)
        if any(value is not None for value in (self.instance_resident_bytes, self.work_buffer_bytes,
                                               self.output_distributions)):
            _int(self.instance_resident_bytes, 'StageSpec.instance_resident_bytes', maximum=CONTROL_INT_MAX)
            _int(self.work_buffer_bytes, 'StageSpec.work_buffer_bytes', maximum=CONTROL_INT_MAX)
            if self.resident_bytes != self.instance_resident_bytes + self.work_buffer_bytes:
                raise _err('StageSpec resident budget differs from instance plus work windows')
            if (not isinstance(self.output_distributions, _RuntimeMapping)
                    or set(self.output_distributions) != set(self.occurrences)
                    or any(type(value) is not Distribution or value.partitions != self.partitions
                           for value in self.output_distributions.values())):
                raise _err('StageSpec output layouts must cover its original occurrences and bucket order')
            object.__setattr__(self, 'output_distributions', MappingProxyType(dict(self.output_distributions)))


@dataclass(frozen=True)
class ExchangeSpec:
    channel_id: str
    edge_id: str
    producer_partitions: tuple[str, ...]
    consumer_partitions: tuple[str, ...]
    mode: Mode
    routing: Literal["forward", "hash", "rebalance", "broadcast", "target", "adaptive"]
    keys: tuple[str, ...]
    scope_id: str | None
    route_epoch: int
    credit_rows: int
    credit_bytes: int
    storage_bytes: int
    read_domain: str
    reason: str
    chunk_domain_id: str | None = None
    distribution: Distribution | None = None
    transport_requirement: Literal['any', 'same_process', 'same_host_shared'] = 'any'

    def __post_init__(self):
        _ident(self.channel_id, "ExchangeSpec.channel_id")
        _sha256(self.edge_id, "ExchangeSpec.edge_id")
        object.__setattr__(self, "producer_partitions", _str_tuple(self.producer_partitions, "ExchangeSpec.producer_partitions"))
        object.__setattr__(self, "consumer_partitions", _str_tuple(self.consumer_partitions, "ExchangeSpec.consumer_partitions"))
        _enum(self.mode, "ExchangeSpec.mode", _MODES)
        _enum(self.routing, "ExchangeSpec.routing", _ROUTINGS)
        object.__setattr__(self, "keys", _tuple(self.keys, "ExchangeSpec.keys", _text))
        _opt_text(self.scope_id, "ExchangeSpec.scope_id")
        _int(self.route_epoch, "ExchangeSpec.route_epoch", maximum=CONTROL_INT_MAX)
        _int(self.credit_rows, "ExchangeSpec.credit_rows", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.credit_bytes, "ExchangeSpec.credit_bytes", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.storage_bytes, "ExchangeSpec.storage_bytes", maximum=CONTROL_INT_MAX)
        _ident(self.read_domain, "ExchangeSpec.read_domain")
        _text(self.reason, "ExchangeSpec.reason", max_len=1024)
        _enum(self.transport_requirement, 'ExchangeSpec.transport_requirement', {'any', 'same_process', 'same_host_shared'})
        if self.distribution is not None:
            if type(self.distribution) is not Distribution or self.distribution.partitions != self.consumer_partitions:
                raise _err('ExchangeSpec distribution differs from its ordered consumer buckets')
            if self.routing == 'hash' and (self.distribution.kind != 'hash' or self.distribution.keys != self.keys):
                raise _err('Hash exchange requires the corresponding distribution key proof')
        elif self.transport_requirement != 'any':
            raise _err('A constrained transport requires an explicit current exchange declaration')
        if self.chunk_domain_id is not None:
            _sha256(self.chunk_domain_id, 'ExchangeSpec.chunk_domain_id')
            if self.mode == 'finite_sealed' or self.scope_id is not None or self.storage_bytes:
                raise _err('Chunk exchanges use their domain budget, without a finite scope or edge storage')
        if self.routing == 'adaptive':
            _validate_adaptive_exchange(self.mode, self.keys, self.chunk_domain_id, self.consumer_partitions,
                self.distribution.kind if self.distribution else 'unknown',
                self.distribution.order if self.distribution else 'none')


def _validate_adaptive_exchange(mode, keys, chunk_domain_id, consumers, kind, order):
    """Validate the one live, unordered route shape in both DTO and wire form."""
    if (mode != 'memory_incremental' or keys or chunk_domain_id is not None
            or len(consumers) < 2 or len(set(consumers)) != len(consumers)
            or kind != 'unknown' or order != 'none'):
        raise _err('Adaptive routing requires unordered, keyless live memory exchange to distinct readers')


def _validate_native_limits(value):
    allowed = {'memory_bytes', 'max_rss_bytes', 'max_scratch_bytes', 'max_row_bytes',
               'batch_rows', 'threads', 'partitions', 'timeout_s', 'admission_timeout_s',
               'cgroup_headroom_bytes'}
    if not isinstance(value, _RuntimeMapping) or set(value) - allowed:
        raise _err('unknown native resource limit')
    for key, amount in value.items():
        valid = (type(amount) in (int, float) and 0 < amount <= CONTROL_INT_MAX and math.isfinite(amount)
                 if key.endswith('_s') else type(amount) is int and 0 < amount <= CONTROL_INT_MAX)
        if not valid:
            raise _err('native resource limit must be finite and positive: ' + key)


def _native_limits(value):
    _validate_native_limits(value)
    return _json_map(value, 'native_limits')


@dataclass(frozen=True)
class RuntimePolicy:
    provider: Provider
    durability: Literal["ephemeral", "durable"]
    default_partitions: int
    max_replicas: int
    fusion: bool
    checkpoint_rows: int
    checkpoint_interval_ms: int
    fairness_quantum_bytes: int
    control_timeout_ms: int
    store_id: str
    required_recovery: Recovery
    max_active_workers: int | None = None
    native_limits: Mapping[str, Json] | None = None
    worker_mode: Literal["thread"] | None = None

    def __post_init__(self):
        _enum(self.provider, "RuntimePolicy.provider", WORKER_PROVIDERS)
        _enum(self.durability, "RuntimePolicy.durability", _DURABILITIES)
        _int(self.default_partitions, "RuntimePolicy.default_partitions", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.max_replicas, "RuntimePolicy.max_replicas", minimum=1, maximum=CONTROL_INT_MAX)
        _bool(self.fusion, "RuntimePolicy.fusion")
        _int(self.checkpoint_rows, "RuntimePolicy.checkpoint_rows", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.checkpoint_interval_ms, "RuntimePolicy.checkpoint_interval_ms", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.fairness_quantum_bytes, "RuntimePolicy.fairness_quantum_bytes", minimum=1, maximum=CONTROL_INT_MAX)
        _int(self.control_timeout_ms, "RuntimePolicy.control_timeout_ms", minimum=1, maximum=CONTROL_INT_MAX)
        _ident(self.store_id, "RuntimePolicy.store_id")
        _enum(self.required_recovery, "RuntimePolicy.required_recovery", _RECOVERIES)
        if self.worker_mode is not None:
            _enum(self.worker_mode, "RuntimePolicy.worker_mode", frozenset({"thread"}))
            if self.provider != "local":
                raise _err("thread worker mode requires the local provider")
        if self.max_active_workers is not None:
            _int(self.max_active_workers, "RuntimePolicy.max_active_workers", minimum=1, maximum=CONTROL_INT_MAX)
        if self.native_limits is not None:
            object.__setattr__(self, 'native_limits', _native_limits(self.native_limits))


@dataclass(frozen=True)
class ResidencyPlan:
    simultaneous_groups: tuple[tuple[str, ...], ...]
    control_reserved_bytes: int
    consumer_reserved_slots: int
    required_spill_bytes: int
    execution_progress: Mapping[str, Mapping[str, int]] = field(default_factory=dict)
    execution_group_progress: Mapping[str, Mapping[str, int]] = field(default_factory=dict)
    checkpoint_workspace_bytes: int | None = None

    def __post_init__(self):
        groups = _tuple(self.simultaneous_groups, "ResidencyPlan.simultaneous_groups", lambda v, l: _str_tuple(v, l))
        object.__setattr__(self, "simultaneous_groups", groups)
        _int(self.control_reserved_bytes, "ResidencyPlan.control_reserved_bytes", maximum=CONTROL_INT_MAX)
        _int(self.consumer_reserved_slots, "ResidencyPlan.consumer_reserved_slots", maximum=CONTROL_INT_MAX)
        _int(self.required_spill_bytes, "ResidencyPlan.required_spill_bytes", maximum=CONTROL_INT_MAX)
        if self.checkpoint_workspace_bytes is not None:
            _int(self.checkpoint_workspace_bytes, 'ResidencyPlan.checkpoint_workspace_bytes',
                 maximum=self.control_reserved_bytes)
        object.__setattr__(self, 'execution_progress', freeze_execution_progress(self.execution_progress))
        object.__setattr__(self, 'execution_group_progress', freeze_execution_progress(self.execution_group_progress))


@dataclass(frozen=True)
class FiniteScope:
    scope_id: str
    generation: int
    membership: tuple[str, ...]
    completion_condition: Literal["input_eoi", "terminal_limit"]

    def __post_init__(self):
        _ident(self.scope_id, "FiniteScope.scope_id")
        _int(self.generation, "FiniteScope.generation", maximum=CONTROL_INT_MAX)
        object.__setattr__(self, "membership", _str_tuple(self.membership, "FiniteScope.membership"))
        if len(self.membership) != len(set(self.membership)):
            raise _err("FiniteScope.membership must be unique")
        _enum(self.completion_condition, "FiniteScope.completion_condition", _SCOPE_CONDITIONS)


@dataclass(frozen=True)
class PhysicalDataflow:
    schema: Literal["demiflow.physical_dataflow.v3", "demiflow.physical_dataflow.v4", "demiflow.physical_dataflow.v5", "demiflow.physical_dataflow.v6", "demiflow.physical_dataflow.v7", "demiflow.physical_dataflow.v8", "demiflow.physical_dataflow.v9"]
    dag_id: str
    plan_id: str
    plan_revision: int
    stages: tuple[StageSpec, ...]
    exchanges: tuple[ExchangeSpec, ...]
    residency: ResidencyPlan
    scopes: tuple[FiniteScope, ...]
    sources: tuple[SourceSnapshot, ...]
    splits: tuple[SourceSplit, ...]
    policy: RuntimePolicy
    bounds: Bounds
    recovery: Recovery
    limitations: tuple[str, ...]
    constants_ref: ArtifactRef

    jobs: tuple[FitJobStage, ...] = ()
    value_edges: tuple[ValueEdge, ...] = ()
    chunk_policies: Mapping[str, ChunkPolicy] = field(default_factory=dict)
    checkpoint_storage_bytes: int | None = None
    native_call_schema: str | None = None
    physical_compositions: Mapping[str, Json] | None = None
    control_layout: Mapping[str, Json] | None = None
    operator_checkpoint: Mapping[str, Json] | None = None

    def __post_init__(self):
        if self.operator_checkpoint is not None:
            if self.schema not in ('demiflow.physical_dataflow.v8', 'demiflow.physical_dataflow.v9'):
                raise _err('Operator checkpoints require the current physical proof format')
            from .operator_checkpoint_spec import freeze_operator_checkpoint_spec
            object.__setattr__(self, 'operator_checkpoint', freeze_operator_checkpoint_spec(
                self.operator_checkpoint, stages=self.stages, bounds=self.bounds))
        if self.schema=='demiflow.physical_dataflow.v9':
            from .control_layout import freeze_control_layout
            object.__setattr__(self,'control_layout',freeze_control_layout(self.control_layout,bounds=self.bounds))
        elif self.control_layout is not None:
            raise _err('New control layout requires physical format v9')
        from .dataflow_kinds import validate_native_call_schema
        validate_native_call_schema(self.native_call_schema)
        if self.native_call_schema is not None and self.schema in ('demiflow.physical_dataflow.v3', 'demiflow.physical_dataflow.v4'):
            raise _err('Historical physical format cannot acquire new native identity')
        _value_ports(self, FitJobStage, "demiflow.physical_dataflow")
        if not isinstance(self.chunk_policies, _RuntimeMapping):
            raise _err('PhysicalDataflow.chunk_policies must be a mapping')
        if self.chunk_policies and self.schema not in ('demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9'):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk policies require the D14 execution chain')
        for key, policy in self.chunk_policies.items():
            if not isinstance(policy, ChunkPolicy) or key != policy.domain_id:
                raise _err('Physical chunk policies must bind their typed original domain')
        object.__setattr__(self, 'chunk_policies', MappingProxyType(dict(self.chunk_policies)))
        _sha256(self.dag_id, "PhysicalDataflow.dag_id")
        _sha256(self.plan_id, "PhysicalDataflow.plan_id")
        _int(self.plan_revision, "PhysicalDataflow.plan_revision", maximum=CONTROL_INT_MAX)
        object.__setattr__(self, "stages", _tuple(self.stages, "PhysicalDataflow.stages", lambda v, l: _is_stage(v, l)))
        object.__setattr__(self, "exchanges", _tuple(self.exchanges, "PhysicalDataflow.exchanges", lambda v, l: _is_exchange(v, l)))
        if not isinstance(self.residency, ResidencyPlan):
            raise _err("PhysicalDataflow.residency must be a ResidencyPlan")
        if ((self.residency.execution_progress or self.residency.execution_group_progress)
                and self.schema not in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9')):
            raise _err('Execution progress requires the current physical schema')
        object.__setattr__(self, "scopes", _tuple(self.scopes, "PhysicalDataflow.scopes", lambda v, l: _is_scope(v, l)))
        object.__setattr__(self, "sources", _tuple(self.sources, "PhysicalDataflow.sources", lambda v, l: _is_snapshot(v, l)))
        object.__setattr__(self, "splits", _tuple(self.splits, "PhysicalDataflow.splits", lambda v, l: _is_split(v, l)))
        if not isinstance(self.policy, RuntimePolicy):
            raise _err("PhysicalDataflow.policy must be a RuntimePolicy")
        if not isinstance(self.bounds, Bounds):
            raise _err("PhysicalDataflow.bounds must be a Bounds")
        if self.schema in ('demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7') or (
                self.schema in ('demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9') and self.checkpoint_storage_bytes is not None):
            _int(self.checkpoint_storage_bytes, 'PhysicalDataflow.checkpoint_storage_bytes',
                 minimum=1, maximum=self.bounds.max_spill_bytes)
        elif self.checkpoint_storage_bytes is not None:
            raise _err('Checkpoint storage proof requires its explicit physical schema')
        if self.schema in ('demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9') and (
                any(stage.output_distributions is None for stage in self.stages)
                or any(exchange.distribution is None for exchange in self.exchanges)):
            raise _err('Current physical plans require explicit stage resource and distribution proofs')
        if self.chunk_policies and self.checkpoint_storage_bytes is None:
            raise _err('Chunk policies require the original positive checkpoint storage proof')
        from .chunk_assignment import validate_chunk_domain_membership
        validate_chunk_domain_membership(stages=self.stages, splits=self.splits,
            policies=self.chunk_policies, exchanges=self.exchanges, complete=True)
        _enum(self.recovery, "PhysicalDataflow.recovery", _RECOVERIES)
        object.__setattr__(self, "limitations", _tuple(self.limitations, "PhysicalDataflow.limitations", lambda v, l: _text(v, l, max_len=1024)))
        _ref(self.constants_ref, "PhysicalDataflow.constants_ref")
        if self.physical_compositions is not None:
            from .physical_composition import freeze_physical_compositions
            object.__setattr__(self, 'physical_compositions', freeze_physical_compositions(
                self.physical_compositions, stages=self.stages, bounds=self.bounds))


def _is_stage(value, label):
    if not isinstance(value, StageSpec):
        raise _err(label + " must be a StageSpec")
    return value


def _is_exchange(value, label):
    if not isinstance(value, ExchangeSpec):
        raise _err(label + " must be an ExchangeSpec")
    return value


def _is_scope(value, label):
    if not isinstance(value, FiniteScope):
        raise _err(label + " must be a FiniteScope")
    return value


def _is_snapshot(value, label):
    if not isinstance(value, SourceSnapshot):
        raise _err(label + " must be a SourceSnapshot")
    return value


def _is_split(value, label):
    if not isinstance(value, SourceSplit):
        raise _err(label + " must be a SourceSplit")
    return value


@dataclass(frozen=True)
class SealedExecution:
    logical_ref: ArtifactRef
    physical_ref: ArtifactRef
    programs: tuple[ArtifactRef, ...]
    code_pin_ref: ArtifactRef
    identity_bridge_ref: ArtifactRef
    source_refs: tuple[ArtifactRef, ...]
    constants_ref: ArtifactRef

    def __post_init__(self):
        _ref(self.logical_ref, "SealedExecution.logical_ref")
        _ref(self.physical_ref, "SealedExecution.physical_ref")
        object.__setattr__(self, "programs", _ref_tuple(self.programs, "SealedExecution.programs"))
        _ref(self.code_pin_ref, "SealedExecution.code_pin_ref")
        _ref(self.identity_bridge_ref, "SealedExecution.identity_bridge_ref")
        object.__setattr__(self, "source_refs", _ref_tuple(self.source_refs, "SealedExecution.source_refs"))
        _ref(self.constants_ref, "SealedExecution.constants_ref")



def _chunk_int(value, label, minimum=0):
    return _int(value, label, minimum=minimum, maximum=CONTROL_INT_MAX)


def _chunk_material(value, label):
    from .transport import TransferBlock
    if type(value) not in (ArtifactRef, TransferBlock):
        raise _err(label + ' requires an ArtifactRef or TransferBlock')
    return value


@dataclass(frozen=True)
class DrainedDomainOutput:
    """A cut's accepted output and original source range; never commit authority."""
    schema: Literal['demiflow.drained_domain_output.v1', 'demiflow.drained_domain_output.v2']
    cut_id: str
    domain_id: str
    sink_id: str
    start_cursors: Mapping[str, SourceCursor]
    end_cursors: Mapping[str, SourceCursor]
    data_ref: ArtifactRef
    row_count: int
    encoded_bytes: int
    completion: Literal['prefix', 'source_exhausted', 'terminal_satisfied']
    terminal_prefix: Mapping[str, Json] | None = None

    def __post_init__(self):
        if self.schema not in ('demiflow.drained_domain_output.v1', 'demiflow.drained_domain_output.v2'):
            raise _err('Unsupported DrainedDomainOutput schema')
        _ident(self.cut_id, 'DrainedDomainOutput.cut_id')
        _sha256(self.domain_id, 'DrainedDomainOutput.domain_id')
        _ident(self.sink_id, 'DrainedDomainOutput.sink_id')
        _ref(self.data_ref, 'DrainedDomainOutput.data_ref')
        for name in ('row_count', 'encoded_bytes'):
            _chunk_int(getattr(self, name), 'DrainedDomainOutput.' + name)
        _enum(self.completion, 'DrainedDomainOutput.completion',
              {'prefix', 'source_exhausted', 'terminal_satisfied'})
        from .terminal_prefix import freeze_terminal_prefix, validate_drained_terminal_prefix
        prefix = None if self.terminal_prefix is None else freeze_terminal_prefix(self.terminal_prefix)
        validate_drained_terminal_prefix(None if prefix is None else thaw_json(prefix), schema=self.schema,
            completion=self.completion, cut_id=self.cut_id, domain_id=self.domain_id,
            sink_id=self.sink_id, row_count=self.row_count)
        object.__setattr__(self, 'terminal_prefix', prefix)
        for name in ('start_cursors', 'end_cursors'):
            values = getattr(self, name)
            if not isinstance(values, Mapping) or not values:
                raise _err('DrainedDomainOutput requires an ordered source cursor mapping')
            detached = {}
            for source, cursor in values.items():
                _sha256(source, 'DrainedDomainOutput source')
                _is_cursor(cursor, 'DrainedDomainOutput cursor')
                _chunk_int(cursor.next_sequence, 'DrainedDomainOutput cursor next_sequence')
                detached[source] = cursor
            object.__setattr__(self, name, MappingProxyType(detached))
        if tuple(self.start_cursors) != tuple(self.end_cursors):
            raise _err('DrainedDomainOutput requires the same ordered source members')
        for source, start in self.start_cursors.items():
            end = self.end_cursors[source]
            if (start.split_id != end.split_id or start.next_sequence > end.next_sequence
                    or start.end_of_input and start != end):
                raise _err('DrainedDomainOutput requires an original forward cursor range')
        # Filtering/expansion and an authorized early stop can all make output
        # cardinality differ from source progress. 03/13 verify the real range.


@dataclass(frozen=True)
class WorkChunk:
    """One persisted source range, independent of any stage's output count.

    Cursors name the same sealed split and delimit exactly ``row_count`` source
    records. ``input_ref`` is real retained material, never a reservation or an
    unsealed source tail. A live TransferBlock is valid only at runtime; recovery
    must replace it with reliable material before confirming a cut.
    """
    schema: Literal['demiflow.work_chunk.v1']
    domain_id: str
    split_ordinal: int
    chunk_ordinal: int
    input_ref: ArtifactRef | TransferBlock
    start_cursor: SourceCursor
    end_cursor: SourceCursor
    row_count: int
    encoded_bytes: int
    last_in_split: bool

    def __post_init__(self):
        if self.schema != 'demiflow.work_chunk.v1':
            raise _err('Unsupported WorkChunk schema')
        _sha256(self.domain_id, 'WorkChunk.domain_id')
        for name in ('split_ordinal', 'chunk_ordinal', 'row_count', 'encoded_bytes'):
            _chunk_int(getattr(self, name), 'WorkChunk.' + name)
        _bool(self.last_in_split, 'WorkChunk.last_in_split')
        _chunk_material(self.input_ref, 'WorkChunk.input_ref')
        for cursor in (self.start_cursor, self.end_cursor):
            _is_cursor(cursor, 'WorkChunk cursor')
            _chunk_int(cursor.next_sequence, 'WorkChunk cursor next_sequence')
        if (self.start_cursor.split_id != self.end_cursor.split_id
                or self.end_cursor.next_sequence - self.start_cursor.next_sequence != self.row_count
                or self.start_cursor.end_of_input
                or self.last_in_split != self.end_cursor.end_of_input):
            raise _err('WorkChunk requires one original cursor range and actual EOF')
        if self.row_count == 0 and (not self.last_in_split or self.encoded_bytes != 0):
            raise _err('An empty WorkChunk requires the real empty source EOF')
        from .transport import TransferBlock
        if type(self.input_ref) is TransferBlock and (self.input_ref.row_count != self.row_count
                or self.input_ref.encoded_bytes != self.encoded_bytes):
            raise _err('WorkChunk material rows/bytes differ from its source range')


@dataclass(frozen=True)
class ChunkPolicy:
    """Sealed bounds for one ordered, independent source-to-terminal domain.

    W counts distinct positions across building/ready/active/completed/retained,
    not only active workers. Resident, spill and metadata limits are proofs, not
    grants. Memory handoff has no chunk disk scope and therefore zero spill.
    """
    schema: Literal['demiflow.chunk-policy.v1']
    domain_id: str
    occurrences: tuple[str, ...]
    source_split_ids: tuple[str, ...]
    max_rows: int
    max_input_bytes: int
    max_pending_chunks: int
    handoff_mode: Literal['memory_incremental', 'durable_incremental']
    max_chunk_resident_bytes: int
    max_chunk_spill_bytes: int
    max_chunk_metadata_bytes: int
    source_cursor_metadata_bytes: int
    source_record_metadata_bytes: int
    ordered: Literal[True] = True

    def __post_init__(self):
        if self.schema != 'demiflow.chunk-policy.v1' or self.ordered is not True:
            raise _err('ChunkPolicy requires the ordered v1 contract')
        _sha256(self.domain_id, 'ChunkPolicy.domain_id')
        for name in ('occurrences', 'source_split_ids'):
            items = _tuple(getattr(self, name), 'ChunkPolicy.' + name, _sha256)
            if not items or len(set(items)) != len(items):
                raise _err('ChunkPolicy requires nonempty unique ordered members')
            object.__setattr__(self, name, items)
        _enum(self.handoff_mode, 'ChunkPolicy.handoff_mode', {'memory_incremental', 'durable_incremental'})
        for name in ('max_rows', 'max_input_bytes', 'max_pending_chunks',
                     'max_chunk_resident_bytes', 'max_chunk_metadata_bytes',
                     'source_cursor_metadata_bytes', 'source_record_metadata_bytes'):
            _chunk_int(getattr(self, name), 'ChunkPolicy.' + name, 1)
        _chunk_int(self.max_chunk_spill_bytes, 'ChunkPolicy.max_chunk_spill_bytes')
        if ((self.handoff_mode == 'memory_incremental') != (self.max_chunk_spill_bytes == 0)):
            raise _err('ChunkPolicy spill must match its original handoff mode')


@dataclass(frozen=True)
class PartitionWork:
    """Immutable logical work, with an optional original persisted chunk range.

    Constructing a chunk does not admit or execute it. Its stable identity is
    authenticated against the sealed action/revision before any runtime access.
    """
    schema: Literal["demiflow.partition_work.v1"]
    work_id: str
    stage_id: str
    partition_id: str
    source_split_ids: tuple[str, ...]
    input_refs: tuple[ArtifactRef | TransferBlock, ...]
    chunk: WorkChunk | None = None

    def __post_init__(self):
        if self.schema != "demiflow.partition_work.v1" or (self.chunk is not None and type(self.chunk) is not WorkChunk):
            raise _err("invalid partition work schema or chunk")
        _sha256(self.work_id, "PartitionWork.work_id")
        _ident(self.stage_id, "PartitionWork.stage_id")
        _ident(self.partition_id, "PartitionWork.partition_id")
        splits = _str_tuple(self.source_split_ids, "PartitionWork.source_split_ids")
        for split in splits:
            _ident(split, "PartitionWork.source_split_ids")
        if len(splits) != len(set(splits)):
            raise _err("PartitionWork.source_split_ids must be unique")
        object.__setattr__(self, "source_split_ids", splits)
        object.__setattr__(self, "input_refs", _tuple(self.input_refs, "PartitionWork.input_refs",
                          _ref if self.chunk is None else _chunk_material))


WORK_CHUNK_MEDIA = "application/x-demiflow-work-chunk-v1"
WORK_COMPLETION_MEDIA = "application/x-demiflow-work-completion-v1"
WORK_COMPLETION_SCHEMA_V2 = 'demiflow.work_completion.v2'
WORK_COMPLETION_SCHEMA_V3 = 'demiflow.work_completion.v3'
WORK_COMPLETION_SCHEMA_V4 = 'demiflow.work_completion.v4'
WORK_COMPLETION_SCHEMA_V5 = 'demiflow.work_completion.v5'
CUT_CONTRIBUTION_SCHEMA_V7 = 'demiflow.dataflow_cut_contribution.v7'
RECOVERY_IMAGE_SCHEMA_V7 = 'demiflow.dataflow_recovery_image.v7'


@dataclass(frozen=True)
class WorkCompletion:
    """A finished logical work and its held evidence, never a commit receipt."""
    schema: Literal["demiflow.work_completion.v1", "demiflow.work_completion.v2", "demiflow.work_completion.v3", "demiflow.work_completion.v4", "demiflow.work_completion.v5"]
    run_id: str
    action_id: str
    attempt: int
    fence: str
    plan_id: str
    plan_revision: int
    stage_id: str
    partition_id: str
    work_id: str
    participant_id: str
    allocation_id: str
    boot_id: str
    assignment_epoch: int
    sources: tuple[SourceCursor, ...]
    operator_states: Mapping[str, ArtifactRef]
    channels: Mapping[str, Mapping[str, Json]]
    buffers: tuple[ArtifactRef, ...]
    effects: tuple[ArtifactRef, ...]
    sinks: Mapping[str, ArtifactRef]
    completion_reason: Literal["source_exhausted", "terminal_satisfied", "chunk_exhausted"]
    chunk: WorkChunk | None = None
    boundary_ref: ArtifactRef | None = None
    source_window_usage: tuple | None = None
    terminal_stop_digest: str | None = None
    work_satisfaction: Mapping[str, Json] | None = None
    work_satisfactions: tuple | None = None

    def __post_init__(self):
        if self.schema not in ("demiflow.work_completion.v1", WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3, WORK_COMPLETION_SCHEMA_V4, WORK_COMPLETION_SCHEMA_V5) or (self.chunk is not None and type(self.chunk) is not WorkChunk):
            raise _err("WorkCompletion requires a supported schema and typed chunk")
        if self.schema in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
            from .execution_shares import freeze_source_window_usage
            object.__setattr__(self, 'source_window_usage', freeze_source_window_usage(self.source_window_usage))
        elif self.source_window_usage is not None:
            raise _err('Historical completion cannot infer source window usage')
        if self.terminal_stop_digest is not None:
            _sha256(self.terminal_stop_digest, 'WorkCompletion.terminal_stop_digest')
            if self.schema not in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5) or self.completion_reason != 'terminal_satisfied':
                raise _err('Terminal stop proof requires its current completion and original reason')
        if self.schema in (WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
            if self.work_satisfaction is not None:
                raise _err('New completion cannot carry the historical single fact')
            from .work_satisfaction import validate_work_completion_satisfactions
            object.__setattr__(self,'work_satisfactions',validate_work_completion_satisfactions(self,self.work_satisfactions))
        elif self.work_satisfactions is not None:
            raise _err('Historical completion cannot acquire a satisfaction set')
        if self.work_satisfaction is not None:
            from .work_satisfaction import validate_work_completion_satisfaction
            object.__setattr__(self, 'work_satisfaction',
                validate_work_completion_satisfaction(self, self.work_satisfaction))
        from .local_boundary import COMPLETED_SOURCE_BOUNDARY_MEDIA, COMPLETED_SOURCE_BOUNDARY_MEDIA_V2, COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES
        source_boundary = (self.schema in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5)
                           and type(self.boundary_ref) is ArtifactRef
                           and self.boundary_ref.media_type in COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES)
        whole_boundary = (self.schema == WORK_COMPLETION_SCHEMA_V2
                          or self.schema in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5) and self.chunk is None
                          and not source_boundary)
        if whole_boundary:
            from .local_boundary import COMPLETED_BOUNDARY_MEDIA
            if (self.chunk is not None or type(self.boundary_ref) is not ArtifactRef
                    or self.boundary_ref.media_type != COMPLETED_BOUNDARY_MEDIA):
                raise _err('Whole completion v2 requires its original completed boundary')
        elif self.boundary_ref is not None and not source_boundary:
            raise _err('Historical completion cannot infer a completed boundary')
        for name in ('run_id', 'action_id', 'fence', 'stage_id', 'partition_id',
                     'allocation_id', 'boot_id', 'participant_id'):
            _ident(getattr(self, name), 'WorkCompletion.' + name)
        _sha256(self.plan_id, 'WorkCompletion.plan_id')
        _sha256(self.work_id, 'WorkCompletion.work_id')
        _int(self.attempt, 'WorkCompletion.attempt', minimum=1, maximum=2**63-1)
        _int(self.plan_revision, 'WorkCompletion.plan_revision', maximum=2**63-1)
        _int(self.assignment_epoch, 'WorkCompletion.assignment_epoch', minimum=1, maximum=2**63-1)
        from .dataflow_codec import compute_whole_work_id, compute_chunk_work_id, compute_participant_id
        expected = (compute_whole_work_id(self.action_id, self.plan_revision, self.stage_id, self.partition_id)
                    if self.chunk is None else compute_chunk_work_id(self.action_id, self.plan_revision,
                        self.stage_id, self.partition_id, self.chunk.domain_id,
                        self.chunk.split_ordinal, self.chunk.chunk_ordinal))
        if self.work_id != expected:
            raise _err('WorkCompletion.work_id differs from its stable logical identity')
        if self.participant_id != compute_participant_id(self.stage_id, self.partition_id,
                                                        work_id=None if self.chunk is None else self.work_id):
            raise _err('WorkCompletion.participant_id differs from its logical work')
        _enum(self.completion_reason, 'WorkCompletion.completion_reason',
              {'source_exhausted', 'terminal_satisfied'} if self.chunk is None else {'chunk_exhausted', 'terminal_satisfied'})
        object.__setattr__(self, 'sources', _tuple(self.sources, 'WorkCompletion.sources', _is_cursor))
        if len({c.split_id for c in self.sources}) != len(self.sources):
            raise _err('WorkCompletion has duplicate source cursors')
        if self.completion_reason == 'source_exhausted' and any(not c.end_of_input for c in self.sources):
            raise _err('Whole source exhaustion requires actual source EOF cursors')
        states = _ref_map(self.operator_states, 'WorkCompletion.operator_states')
        if states and not whole_boundary:
            raise _err('A finished work cannot carry resumable operator state')
        object.__setattr__(self, 'operator_states', states)
        if not isinstance(self.channels, _RuntimeMapping):
            raise _err('WorkCompletion.channels must be a mapping')
        channels = {}
        for channel, value in self.channels.items():
            _ident(channel, 'WorkCompletion.channels key')
            if self.chunk is not None:
                channels[channel] = _chunk_output(value, self.chunk)
                continue
            if (not isinstance(value, _RuntimeMapping) or set(value) != {'kind', 'state_ref'}
                    or value['kind'] != 'whole_frontier' or not isinstance(value['state_ref'], _RuntimeMapping)
                    or set(value['state_ref']) != {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}):
                raise _err('Whole completion channels require closed whole_frontier descriptors')
            ArtifactRef(**dict(value['state_ref']))
            channels[channel] = _json_map(thaw_json(value), 'WorkCompletion.channels.' + channel)
        object.__setattr__(self, 'channels', MappingProxyType(channels))
        object.__setattr__(self, 'buffers', _ref_tuple(self.buffers, 'WorkCompletion.buffers'))
        object.__setattr__(self, 'effects', _ref_tuple(self.effects, 'WorkCompletion.effects'))
        object.__setattr__(self, 'sinks', _ref_map(self.sinks, 'WorkCompletion.sinks'))
        if source_boundary:
            if (self.chunk is not None or len(self.sources) != 1 or self.operator_states
                    or self.channels or self.buffers or self.effects or self.sinks):
                raise _err('Completed source boundary requires one source and no ordinary work output/state')
            if self.boundary_ref.media_type == COMPLETED_SOURCE_BOUNDARY_MEDIA:
                if self.completion_reason != 'source_exhausted' or not self.sources[0].end_of_input:
                    raise _err('Historical source boundary requires actual EOF')
            else:
                from .local_boundary import source_completion_satisfaction_ids
                source_completion_satisfaction_ids(self)


def _chunk_output(value, chunk):
    fields = {'kind', 'root_ref', 'rows', 'encoded_bytes', 'domain_id', 'split_ordinal', 'chunk_ordinal'}
    if not isinstance(value, _RuntimeMapping) or set(value) != fields or value['kind'] != 'chunk_output':
        raise _err('Chunk completion requires a closed chunk_output descriptor')
    _chunk_material(value['root_ref'], 'chunk output root_ref')
    for name in ('rows', 'encoded_bytes'):
        _chunk_int(value[name], 'chunk output ' + name)
    for name in ('domain_id', 'split_ordinal', 'chunk_ordinal'):
        if type(value[name]) is not type(getattr(chunk, name)) or value[name] != getattr(chunk, name):
            raise _err('Chunk output differs from the original source position')
    from .transport import TransferBlock
    if type(value['root_ref']) is TransferBlock and (value['root_ref'].row_count != value['rows']
            or value['root_ref'].encoded_bytes != value['encoded_bytes']):
        raise _err('Chunk output material differs from actual output rows/bytes')
    return MappingProxyType(dict(value))


@dataclass(frozen=True)
class ChunkFrontier:
    """Bounded logical window at an original chunk-domain boundary.

    Active work is carried by the original CutRequest, not duplicated here.
    Completed holes and retained deliveries may hold runtime completion values;
    persistence must project them to reliable evidence refs. ``finished`` does
    not claim retained output has physically exited.
    """
    schema: Literal['demiflow.chunk_frontier.v1']
    domain_id: str
    next_split_ordinal: int
    next_chunk_ordinal: int
    source_cursors: tuple[SourceCursor, ...]
    ready_work: tuple[PartitionWork, ...]
    completed: Mapping[str, ArtifactRef | WorkCompletion]
    finished: bool
    building_chunks: tuple[WorkChunk, ...]
    head_output_rows: int
    released_position: tuple[int, int]
    retained_deliveries: Mapping[str, ArtifactRef | WorkCompletion]

    def __post_init__(self):
        if self.schema != 'demiflow.chunk_frontier.v1':
            raise _err('Unsupported ChunkFrontier schema')
        _sha256(self.domain_id, 'ChunkFrontier.domain_id')
        for name in ('next_split_ordinal', 'next_chunk_ordinal', 'head_output_rows'):
            _chunk_int(getattr(self, name), 'ChunkFrontier.' + name)
        position = _tuple(self.released_position, 'ChunkFrontier.released_position', _chunk_int)
        if len(position) != 2 or position > (self.next_split_ordinal, self.next_chunk_ordinal):
            raise _err('ChunkFrontier released position exceeds its logical head')
        object.__setattr__(self, 'released_position', position)
        cursors = _tuple(self.source_cursors, 'ChunkFrontier.source_cursors', _is_cursor)
        if len({c.split_id for c in cursors}) != len(cursors):
            raise _err('ChunkFrontier requires unique original source cursors')
        for cursor in cursors:
            _chunk_int(cursor.next_sequence, 'ChunkFrontier source sequence')
        object.__setattr__(self, 'source_cursors', cursors)
        positions, works = set(), set()
        def add_chunk(chunk):
            if type(chunk) is not WorkChunk or chunk.domain_id != self.domain_id:
                raise _err('ChunkFrontier member differs from its original domain')
            coord = (chunk.split_ordinal, chunk.chunk_ordinal)
            if coord in positions:
                raise _err('ChunkFrontier repeats an original source position')
            positions.add(coord)
        ready = tuple(self.ready_work)
        building = tuple(self.building_chunks)
        for work in ready:
            if type(work) is not PartitionWork or work.work_id in works:
                raise _err('ChunkFrontier ready work must be unique typed work')
            works.add(work.work_id)
            add_chunk(work.chunk)
        for chunk in building:
            add_chunk(chunk)
            if chunk.last_in_split or not chunk.row_count:
                raise _err('Building chunks require real persisted nonfinal nonempty material')
        object.__setattr__(self, 'ready_work', ready)
        object.__setattr__(self, 'building_chunks', building)
        for name in ('completed', 'retained_deliveries'):
            value = getattr(self, name)
            if not isinstance(value, _RuntimeMapping):
                raise _err('ChunkFrontier.' + name + ' must be a typed mapping')
            frozen = {}
            for key, item in value.items():
                _sha256(key, 'ChunkFrontier work id')
                if key in works or type(item) not in (ArtifactRef, WorkCompletion):
                    raise _err('ChunkFrontier has duplicate or untyped completed work')
                works.add(key)
                if type(item) is WorkCompletion:
                    if item.work_id != key:
                        raise _err('ChunkFrontier completion key differs from original work')
                    add_chunk(item.chunk)
                elif item.media_type != WORK_COMPLETION_MEDIA:
                    raise _err('ChunkFrontier evidence must name an original WorkCompletion')
                frozen[key] = item
            object.__setattr__(self, name, MappingProxyType(frozen))
        _bool(self.finished, 'ChunkFrontier.finished')
        if self.finished and (ready or building or self.completed or self.head_output_rows):
            raise _err('Finished frontier cannot contain unfinished delivery positions')


@dataclass(frozen=True, init=False)
class ReadyWork:
    """A physical preparation request or one immutable logical work demand.

    Pass ``work`` for business scheduling; its identity and inputs are exposed
    as read-only projections. Without it, the original fields describe only
    physical preparation. ``resident_bytes`` is the required resident budget,
    never a resource grant.
    """

    resident_bytes: int
    work: PartitionWork | None
    _preparation: tuple | None = field(repr=False)

    def __init__(self, stage_id=None, partition_id=None, input_refs=None,
                 resident_bytes=0, operation_id=None, *, work=None, _preparation=None):
        supplied = (stage_id, partition_id, input_refs, operation_id)
        if work is not None:
            if any(value is not None for value in supplied) or _preparation is not None:
                raise _err('ReadyWork logical work cannot carry duplicate preparation fields')
        elif _preparation is None:
            _preparation = supplied
        elif any(value is not None for value in supplied):
            raise _err('ReadyWork preparation has two definitions')
        object.__setattr__(self, 'resident_bytes', resident_bytes)
        object.__setattr__(self, 'work', work)
        object.__setattr__(self, '_preparation', _preparation)
        self.__post_init__()

    def __post_init__(self):
        _int(self.resident_bytes, "ReadyWork.resident_bytes", maximum=CONTROL_INT_MAX)
        if self.work is not None:
            if not isinstance(self.work, PartitionWork) or self._preparation is not None:
                raise _err('ReadyWork requires one immutable PartitionWork')
            return
        if type(self._preparation) is not tuple or len(self._preparation) != 4:
            raise _err('ReadyWork requires a closed physical preparation request')
        stage, partition, refs, operation = self._preparation
        _ident(stage, 'ReadyWork.stage_id')
        _ident(partition, 'ReadyWork.partition_id')
        _sha256(operation, 'ReadyWork.operation_id')
        refs = _ref_tuple(refs, 'ReadyWork.input_refs')
        object.__setattr__(self, '_preparation', (stage, partition, refs, operation))

    @property
    def stage_id(self):
        return self.work.stage_id if self.work is not None else self._preparation[0]

    @property
    def partition_id(self):
        return self.work.partition_id if self.work is not None else self._preparation[1]

    @property
    def input_refs(self):
        return self.work.input_refs if self.work is not None else self._preparation[2]

    @property
    def operation_id(self):
        return self.work.work_id if self.work is not None else self._preparation[3]


@dataclass(frozen=True)
class WorkerLease:
    """A physical Worker and its sealed stage partition allowance.

    ``partition_ids`` is the immutable service range, not its currently assigned
    work. The scheduler and authenticated work binding own the active partition.
    ``grant_ref`` identifies the original physical resource grant.
    """
    allocation_id: str
    boot_id: str
    stage_id: str
    partition_ids: tuple[str, ...]
    host_id: str
    endpoint_ref: str
    grant_ref: ArtifactRef
    expires_at_ms: int

    def __post_init__(self):
        _ident(self.allocation_id, "WorkerLease.allocation_id")
        _ident(self.boot_id, "WorkerLease.boot_id")
        _ident(self.stage_id, "WorkerLease.stage_id")
        partitions = _str_tuple(self.partition_ids, "WorkerLease.partition_ids")
        if not partitions or len(partitions) != len(set(partitions)):
            raise _err('WorkerLease.partition_ids must be nonempty and unique')
        for partition in partitions:
            _ident(partition, 'WorkerLease.partition_ids')
        object.__setattr__(self, "partition_ids", partitions)
        _ident(self.host_id, "WorkerLease.host_id")
        _text(self.endpoint_ref, "WorkerLease.endpoint_ref", max_len=1024)
        _ref(self.grant_ref, "WorkerLease.grant_ref")
        _int(self.expires_at_ms, "WorkerLease.expires_at_ms", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class WorkerAssignment:
    schema: Literal["demiflow.dataflow_assignment.v3", "demiflow.dataflow_assignment.v4", "demiflow.dataflow_assignment.v5", "demiflow.dataflow_assignment.v6", "demiflow.dataflow_assignment.v7", "demiflow.dataflow_assignment.v8", "demiflow.dataflow_assignment.v9", "demiflow.dataflow_assignment.v10"]
    run_id: str
    action_id: str
    attempt: int
    fence: str
    plan_id: str
    plan_revision: int
    lease: WorkerLease
    sealed: SealedExecution
    stages: tuple[StageSpec, ...]
    inputs: tuple[ExchangeSpec, ...]
    outputs: tuple[ExchangeSpec, ...]
    source_splits: tuple[SourceSplit, ...]
    restore_refs: tuple[ArtifactRef, ...]
    bounds: Bounds
    native_limits: Mapping[str, Json] | None = None

    model_bindings: Mapping[str, Json] | None = None
    exchange_shared_min_bytes: int = 1 << 20
    chunk_policies: Mapping[str, Json | ChunkPolicy] | None = None
    diagnostics: tuple[tuple[str, float], ...] = ()
    diagnostic_buffer_bytes: int = 0
    capture_cohort: tuple[str, ...] = ()
    track_input_progress: bool = False
    request_bindings: RequestBindings | None = None
    restore_index: Mapping[str, Json] | None = None
    native_call_schema: str | None = None
    physical_binding: Mapping[str, Json] | None = None

    def __post_init__(self):
        from .dataflow_kinds import validate_native_call_schema
        validate_native_call_schema(self.native_call_schema)
        if not isinstance(self.bounds, Bounds):
            raise _err('WorkerAssignment.bounds must be a Bounds')
        if self.physical_binding is not None:
            from .physical_composition import validate_assignment_physical_binding
            object.__setattr__(self, 'physical_binding', validate_assignment_physical_binding(
                self.physical_binding, assignment=self, bounds=self.bounds))
        if self.restore_index is not None:
            from .restore_index import freeze_restore_index_binding
            value = freeze_restore_index_binding(self.restore_index, bounds=self.bounds)
            if (self.restore_refs or (value['run_id'], value['action_id'], value['plan_id'], value['plan_revision']) !=
                    (self.run_id, self.action_id, self.plan_id, self.plan_revision)):
                raise _err('Physical restore index conflicts with original assignment identity or legacy state refs')
            object.__setattr__(self, 'restore_index', value)
        if self.schema == 'demiflow.dataflow_assignment.v10':
            if type(self.request_bindings) is not RequestBindings:
                raise _err('Assignment v10 requires explicit original request bindings')
            from .request_shares import check_request_bindings_bounds
            check_request_bindings_bounds(self.request_bindings, self.bounds)
        elif self.request_bindings is not None:
            raise _err('Historical assignments cannot acquire inferred request bindings')
        cohort = _str_tuple(self.capture_cohort, "WorkerAssignment.capture_cohort")
        if cohort != tuple(sorted(set(cohort))) or len(cohort) > self.bounds.max_partitions:
            raise _err("capture cohort must be bounded unique canonical partitions")
        if type(self.track_input_progress) is not bool or (self.track_input_progress
                and self.schema not in ('demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')):
            raise _err('input progress requires a bool in assignment v8')
        if cohort and self.schema not in ("demiflow.dataflow_assignment.v7", "demiflow.dataflow_assignment.v8", "demiflow.dataflow_assignment.v9", "demiflow.dataflow_assignment.v10"):
            raise _err("capture cohort requires assignment v7")
        object.__setattr__(self, "capture_cohort", cohort)
        from .diagnostics import diagnostic_selection
        object.__setattr__(self, 'diagnostics', diagnostic_selection(self.diagnostics, self.diagnostic_buffer_bytes))
        if self.schema not in ('demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') and self.diagnostics:
            raise _err('diagnostic deployment configuration requires assignment v6')
        if self.model_bindings is not None:
            object.__setattr__(self, "model_bindings", _json_map(self.model_bindings, "WorkerAssignment.model_bindings"))
        version = "v4" if self.model_bindings is not None else "v3"
        if self.schema not in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') and self.schema != "demiflow.dataflow_assignment." + version:
            raise _err("assignment model bindings differ from its schema")
        _int(self.exchange_shared_min_bytes, 'WorkerAssignment.exchange_shared_min_bytes', minimum=1, maximum=2**63 - 1)
        if self.schema not in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            if self.exchange_shared_min_bytes != 1 << 20 or self.chunk_policies is not None:
                raise _err('transport configuration requires explicit assignment v5')
        if self.schema in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            if not isinstance(self.chunk_policies, _RuntimeMapping):
                raise _err('assignment v9 requires its typed chunk policy map')
            if len(self.chunk_policies) > self.bounds.max_pending_events:
                raise _err('assignment chunk policy count exceeds the original control bound')
            for key, value in self.chunk_policies.items():
                if type(value) is not ChunkPolicy or key != value.domain_id:
                    raise _err('assignment chunk policy requires its original typed domain')
            object.__setattr__(self, 'chunk_policies', MappingProxyType(dict(self.chunk_policies)))
        elif self.chunk_policies is not None:
            object.__setattr__(self, 'chunk_policies', _json_map(self.chunk_policies, 'WorkerAssignment.chunk_policies'))
            if self.chunk_policies:
                raise _err('nonempty assignment chunk policies require explicit assignment v9')
        _ident(self.run_id, "WorkerAssignment.run_id")
        _ident(self.action_id, "WorkerAssignment.action_id")
        _int(self.attempt, "WorkerAssignment.attempt", maximum=CONTROL_INT_MAX)
        _ident(self.fence, "WorkerAssignment.fence")
        _sha256(self.plan_id, "WorkerAssignment.plan_id")
        _int(self.plan_revision, "WorkerAssignment.plan_revision", maximum=CONTROL_INT_MAX)
        if not isinstance(self.lease, WorkerLease):
            raise _err("WorkerAssignment.lease must be a WorkerLease")
        if not isinstance(self.sealed, SealedExecution):
            raise _err("WorkerAssignment.sealed must be a SealedExecution")
        object.__setattr__(self, "stages", _tuple(self.stages, "WorkerAssignment.stages", _is_stage))
        object.__setattr__(self, "inputs", _tuple(self.inputs, "WorkerAssignment.inputs", _is_exchange))
        object.__setattr__(self, "outputs", _tuple(self.outputs, "WorkerAssignment.outputs", _is_exchange))
        if self.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') and any(
                item.chunk_domain_id is not None for item in (*self.inputs, *self.outputs)):
            raise _err('Chunk exchange assignment requires the complete D14 activation protocol')
        object.__setattr__(self, "source_splits", _tuple(self.source_splits, "WorkerAssignment.source_splits", _is_split))
        object.__setattr__(self, "restore_refs", _ref_tuple(self.restore_refs, "WorkerAssignment.restore_refs"))
        if not isinstance(self.bounds, Bounds):
            raise _err("WorkerAssignment.bounds must be a Bounds")
        if self.native_limits is not None:
            object.__setattr__(self, 'native_limits', _native_limits(self.native_limits))

        if self.schema in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            from .chunk_assignment import validate_chunk_assignment
            validate_chunk_assignment(self)


@dataclass(frozen=True)
class CutRequest:
    cut_id: str
    sequence: int
    plan_revision: int
    route_epoch: int
    participants: tuple[str, ...]
    final: bool
    schema: str = 'demiflow.dataflow_cut_request.v3'
    work_assignments: Mapping[str, tuple[str, str, int]] | None = None
    work_specs: Mapping[str, PartitionWork] | None = None
    chunk_frontiers: Mapping[str, Json | ChunkFrontier] | None = None
    handoff_completions: Mapping[str, ArtifactRef | WorkCompletion] | None = None

    def __post_init__(self):
        _sha256(self.cut_id, "CutRequest.cut_id")
        _int(self.sequence, "CutRequest.sequence", maximum=CONTROL_INT_MAX)
        _int(self.plan_revision, "CutRequest.plan_revision", maximum=CONTROL_INT_MAX)
        _int(self.route_epoch, "CutRequest.route_epoch", maximum=CONTROL_INT_MAX)
        object.__setattr__(self, "participants", _str_tuple(self.participants, "CutRequest.participants"))
        if len(self.participants) != len(set(self.participants)):
            raise _err("CutRequest.participants must be unique")
        _bool(self.final, "CutRequest.final")

        from .chunk_checkpoint import CUT_SCHEMA, freeze_cut
        if self.schema == CUT_SCHEMA:
            freeze_cut(self)
            return

        extras = (self.work_assignments, self.work_specs, self.chunk_frontiers, self.handoff_completions)
        if self.schema == 'demiflow.dataflow_cut_request.v3':
            if any(value is not None for value in extras):
                raise _err('Legacy cut cannot carry inferred logical-work authority')
            return
        if self.schema != 'demiflow.dataflow_cut_request.v4' or any(not isinstance(value, _RuntimeMapping) for value in extras):
            raise _err('Current cut requires explicit work membership maps')
        if not self.participants and not self.final:
            raise _err('An empty logical-work cut must be final')
        if self.chunk_frontiers or self.handoff_completions:
            raise _err('This cut supports whole work only')
        if set(self.work_specs) != set(self.work_assignments):
            raise _err('Cut work specs and owner assignments differ')
        owners, specs, participants = {}, {}, []
        from .dataflow_codec import compute_participant_id
        for work_id, work in self.work_specs.items():
            if type(work) is not PartitionWork or work.work_id != work_id:
                raise _err('Cut work spec differs from its map identity')
            owner = self.work_assignments[work_id]
            if not isinstance(owner, (tuple, list)) or len(owner) != 3:
                raise _err('Cut work owner requires allocation, boot and epoch')
            allocation, boot, epoch = owner
            _ident(allocation, 'CutRequest allocation')
            _ident(boot, 'CutRequest boot')
            _int(epoch, 'CutRequest assignment_epoch', minimum=1, maximum=2**63-1)
            owners[work_id] = (allocation, boot, epoch)
            specs[work_id] = work
            participants.append(compute_participant_id(work.stage_id, work.partition_id))
        if len(set(participants)) != len(participants) or set(participants) != set(self.participants):
            raise _err('Cut participants differ from the frozen logical works')
        object.__setattr__(self, 'work_assignments', MappingProxyType(owners))
        object.__setattr__(self, 'work_specs', MappingProxyType(specs))
        object.__setattr__(self, 'chunk_frontiers', MappingProxyType({}))
        object.__setattr__(self, 'handoff_completions', MappingProxyType({}))


@dataclass(frozen=True)
class CutContribution:
    cut_id: str
    participant_id: str
    boot_id: str
    sources: tuple[SourceCursor, ...]
    operator_states: Mapping[str, ArtifactRef]
    channels: Mapping[str, Mapping[str, Json]]
    buffers: tuple[ArtifactRef, ...]
    effects: tuple[ArtifactRef, ...]
    sinks: Mapping[str, ArtifactRef]
    final: bool
    schema: str = 'demiflow.dataflow_cut_contribution.v3'
    work_id: str | None = None
    allocation_id: str | None = None
    assignment_epoch: int | None = None
    chunk: WorkChunk | None = None
    completion_ref: ArtifactRef | None = None
    local_boundary_ref: ArtifactRef | None = None

    def __post_init__(self):
        _sha256(self.cut_id, "CutContribution.cut_id")
        _ident(self.participant_id, "CutContribution.participant_id")
        _ident(self.boot_id, "CutContribution.boot_id")
        object.__setattr__(self, "sources", _tuple(self.sources, "CutContribution.sources", lambda v, l: _is_cursor(v, l)))
        object.__setattr__(self, "operator_states", _ref_map(self.operator_states, "CutContribution.operator_states"))
        if not isinstance(self.channels, _RuntimeMapping):
            raise _err("CutContribution.channels must be a mapping")
        channels = {}
        for key, value in self.channels.items():
            _ident(key, "CutContribution.channels key")
            channels[key] = _json_map(value, "CutContribution.channels." + key)
        object.__setattr__(self, "channels", MappingProxyType(channels))
        object.__setattr__(self, "buffers", _ref_tuple(self.buffers, "CutContribution.buffers"))
        object.__setattr__(self, "effects", _ref_tuple(self.effects, "CutContribution.effects"))
        object.__setattr__(self, "sinks", _ref_map(self.sinks, "CutContribution.sinks"))
        _bool(self.final, "CutContribution.final")

        if self.schema == 'demiflow.dataflow_cut_contribution.v3':
            if any(value is not None for value in (self.work_id, self.allocation_id,
                    self.assignment_epoch, self.chunk, self.completion_ref, self.local_boundary_ref)):
                raise _err('Legacy contribution cannot carry inferred logical work')
            return
        from .chunk_checkpoint import CONTRIBUTION_SCHEMA
        chunk_version = self.schema == CONTRIBUTION_SCHEMA
        if (self.schema not in ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5', CONTRIBUTION_SCHEMA, CUT_CONTRIBUTION_SCHEMA_V7)
                or (self.chunk is not None and (not chunk_version or type(self.chunk) is not WorkChunk))):
            raise _err('Unsupported work contribution schema')
        _sha256(self.work_id, 'CutContribution.work_id')
        _ident(self.allocation_id, 'CutContribution.allocation_id')
        _int(self.assignment_epoch, 'CutContribution.assignment_epoch', minimum=1, maximum=2**63-1)
        _opt_ref(self.completion_ref, 'CutContribution.completion_ref')
        if self.schema == CUT_CONTRIBUTION_SCHEMA_V7:
            from .local_boundary import LOCAL_BOUNDARY_MEDIA_V4
            if (type(self.completion_ref) is not ArtifactRef or self.completion_ref.media_type != WORK_COMPLETION_MEDIA
                    or type(self.local_boundary_ref) is not ArtifactRef
                    or self.local_boundary_ref.media_type != LOCAL_BOUNDARY_MEDIA_V4):
                raise _err('Completed whole contribution requires original completion and local v4 boundary')
            return
        if self.completion_ref is not None and self.operator_states:
            raise _err('Completion contribution cannot carry resumable operator state')
        completed_source = chunk_version and self.chunk is None and self.completion_ref is not None
        if completed_source:
            from .local_boundary import LOCAL_BOUNDARY_MEDIA_V3
            if (self.completion_ref.media_type != WORK_COMPLETION_MEDIA
                    or type(self.local_boundary_ref) is not ArtifactRef
                    or self.local_boundary_ref.media_type != LOCAL_BOUNDARY_MEDIA_V3
                    or len(self.sources) != 1
                    or self.channels or self.buffers or self.effects or self.sinks):
                raise _err('Completed source contribution requires one actual cursor and original completion/local v3 evidence')
        if self.schema == 'demiflow.dataflow_cut_contribution.v5' or chunk_version and self.local_boundary_ref is not None:
            from .local_boundary import LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3
            allowed_media = ((LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3)
                             if chunk_version else (LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2))
            completed_chunk = (chunk_version and self.chunk is not None
                and isinstance(self.local_boundary_ref, ArtifactRef)
                and self.local_boundary_ref.media_type == LOCAL_BOUNDARY_MEDIA_V3)
            if (not isinstance(self.local_boundary_ref, ArtifactRef)
                    or self.local_boundary_ref.media_type not in allowed_media
                    or self.completion_ref is not None and not (completed_chunk or completed_source)):
                raise _err('Local contribution requires its own boundary material and no completion substitute')
        elif self.local_boundary_ref is not None:
            raise _err('Legacy contribution cannot acquire a local boundary by inference')
        if chunk_version and self.completion_ref is None and self.local_boundary_ref is None:
            raise _err('Chunk contribution requires actual captured boundary or completion evidence')


def _is_cursor(value, label):
    if not isinstance(value, SourceCursor):
        raise _err(label + " must be a SourceCursor")
    return value


@dataclass(frozen=True)
class RecoveryImage:
    commit_id: str
    cut: CutRequest
    contributions: tuple[CutContribution, ...]
    confirmed_sinks: Mapping[str, ArtifactRef]
    source_vector: tuple[SourceCursor, ...]

    model_bindings: Mapping[str, Json] | None = None
    schema: str = 'demiflow.dataflow_recovery_image.v3'
    completed_work: Mapping[str, ArtifactRef] = field(default_factory=dict)
    chunk_frontiers: Mapping[str, Json | ChunkFrontier] = field(default_factory=dict)
    resume_work_ids: tuple[str, ...] = ()
    material_roots: tuple[ArtifactRef, ...] = ()
    evidence_refs: tuple[ArtifactRef, ...] = ()
    drained_outputs: tuple[DrainedDomainOutput, ...] = ()

    def __post_init__(self):
        if self.model_bindings is not None:
            object.__setattr__(self, "model_bindings", _json_map(self.model_bindings, "RecoveryImage.model_bindings"))
        _sha256(self.commit_id, "RecoveryImage.commit_id")
        if not isinstance(self.cut, CutRequest):
            raise _err("RecoveryImage.cut must be a CutRequest")
        object.__setattr__(self, "contributions", _tuple(self.contributions, "RecoveryImage.contributions", lambda v, l: _is_contribution(v, l)))
        object.__setattr__(self, "confirmed_sinks", _ref_map(self.confirmed_sinks, "RecoveryImage.confirmed_sinks"))
        object.__setattr__(self, "source_vector", _tuple(self.source_vector, "RecoveryImage.source_vector", _is_cursor))
        completed = _ref_map(self.completed_work, 'RecoveryImage.completed_work')
        object.__setattr__(self, 'completed_work', completed)
        from .chunk_checkpoint import IMAGE_SCHEMA, freeze_image
        if self.schema == IMAGE_SCHEMA:
            freeze_image(self)
            return
        object.__setattr__(self, 'chunk_frontiers', _json_map(self.chunk_frontiers, 'RecoveryImage.chunk_frontiers'))
        if self.chunk_frontiers or self.drained_outputs or type(self.drained_outputs) is not tuple:
            raise _err('RecoveryImage currently supports whole work only')
        if self.schema == 'demiflow.dataflow_recovery_image.v3':
            if completed or self.resume_work_ids or self.material_roots or self.evidence_refs:
                raise _err('Historical RecoveryImage cannot carry inferred work or artifact roles')
            return
        if self.schema not in (RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7) or self.cut.work_specs is None:
            raise _err('Current RecoveryImage requires a logical-work cut')
        if self.schema == RECOVERY_IMAGE_SCHEMA_V7 and self.cut.schema != 'demiflow.dataflow_cut_request.v4':
            raise _err('Whole recovery v7 requires its original whole-work cut')
        ids = _str_tuple(self.resume_work_ids, 'RecoveryImage.resume_work_ids')
        object.__setattr__(self, 'resume_work_ids', ids)
        material, evidence = canonical_recovery_roots(self.material_roots, self.evidence_refs)
        object.__setattr__(self, 'material_roots', material)
        object.__setattr__(self, 'evidence_refs', evidence)
        ordinary = set()
        finished = {}
        active = set()
        participants = set()
        work_ids = set()
        from .dataflow_codec import compute_participant_id
        contribution_versions = (('demiflow.dataflow_cut_contribution.v5', CUT_CONTRIBUTION_SCHEMA_V7)
            if self.schema == RECOVERY_IMAGE_SCHEMA_V7 else
            ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5'))
        for contribution in self.contributions:
            if contribution.schema not in contribution_versions:
                raise _err('Current RecoveryImage cannot inherit participant-only contributions')
            if contribution.participant_id in participants or contribution.work_id in work_ids:
                raise _err('RecoveryImage repeats a participant or logical work')
            participants.add(contribution.participant_id)
            work_id = contribution.work_id
            work_ids.add(work_id)
            if contribution.cut_id == self.cut.cut_id:
                work = self.cut.work_specs.get(work_id)
                owner = (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)
                if (work is None or work_id in active or self.cut.work_assignments[work_id] != owner
                        or contribution.participant_id != compute_participant_id(work.stage_id, work.partition_id)
                        or contribution.final != self.cut.final
                        or {cursor.split_id for cursor in contribution.sources} != set(work.source_split_ids)):
                    raise _err('RecoveryImage contribution differs from its frozen active work')
                active.add(work_id)
                if contribution.completion_ref is None:
                    ordinary.add(work_id)
            elif work_id in self.cut.work_specs:
                raise _err('RecoveryImage cannot substitute an inherited contribution for an active work')
            ref = contribution.completion_ref
            if ref is not None:
                if ref.media_type != WORK_COMPLETION_MEDIA or work_id in finished:
                    raise _err('RecoveryImage completion identity or media type differs')
                finished[work_id] = ref
        if active != set(self.cut.work_specs) or ids != tuple(sorted(ordinary)):
            raise _err('RecoveryImage active or resumable work coverage differs from this cut')
        material_set = set(material)
        if finished != completed or not set(finished.values()) <= (material_set | set(evidence)):
            raise _err('RecoveryImage lacks its exact completed-work roots')
        if not set(evidence) <= set(finished.values()):
            raise _err('RecoveryImage evidence has no proved whole-work role')
        if not recovery_material_lower_bound(
                self.cut, self.contributions, self.source_vector, self.confirmed_sinks) <= material_set:
            raise _err('RecoveryImage is missing a required material root')


RECOVERY_IMAGE_SCHEMA = 'demiflow.dataflow_recovery_image.v5'


def _recovery_root_key(ref):
    return ref.store_id, ref.key, ref.digest, ref.size_bytes, ref.media_type


def canonical_recovery_roots(material, evidence):
    material = set(_ref_tuple(material, 'RecoveryImage.material_roots'))
    evidence = set(_ref_tuple(evidence, 'RecoveryImage.evidence_refs')) - material
    refs = {}
    for ref in material | evidence:
        address = ref.store_id, ref.key
        if refs.setdefault(address, ref) != ref:
            raise _err('RecoveryImage has conflicting artifact identities')
    return tuple(sorted(material, key=_recovery_root_key)), tuple(sorted(evidence, key=_recovery_root_key))


def recovery_material_lower_bound(cut, contributions, source_vector, confirmed_sinks, *, consumed_work_ids=()):
    """Direct typed dependencies the whole-work recovery image must hold."""
    roots = set(confirmed_sinks.values())
    for key, work in cut.work_specs.items():
        if key not in consumed_work_ids:
            roots.update(work.input_refs)
    for contribution in contributions:
        consumed = contribution.work_id in consumed_work_ids
        if contribution.local_boundary_ref is not None and not consumed:
            roots.add(contribution.local_boundary_ref)
        if not consumed:
            roots.update(contribution.operator_states.values())
        roots.update(contribution.buffers)
        roots.update(contribution.effects)
        roots.update(contribution.sinks.values())
        for ref in (() if consumed else contribution.channels.values()):
            if set(ref) != {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
                raise _err('RecoveryImage channel must use a durable typed reference')
            roots.add(ArtifactRef(**ref))
    for cursor in (*source_vector, *(cursor for item in contributions for cursor in item.sources)):
        if cursor.lease_ref is not None:
            roots.add(cursor.lease_ref)
        roots.update(cursor.pending_refs)
    return roots


def _is_contribution(value, label):
    if not isinstance(value, CutContribution):
        raise _err(label + " must be a CutContribution")
    return value


@dataclass(frozen=True)
class EffectCommand:
    operation_id: str
    kind: Literal["lookup", "reserve", "mark_sent", "confirm", "unknown", "release_unsent"]
    effect_id: str
    actor_id: str
    request_digest: str
    payload_ref: ArtifactRef | None
    budget: Mapping[str, int]

    def __post_init__(self):
        _sha256(self.operation_id, "EffectCommand.operation_id")
        _enum(self.kind, "EffectCommand.kind", _EFFECT_KINDS)
        _ident(self.effect_id, "EffectCommand.effect_id")
        _ident(self.actor_id, "EffectCommand.actor_id")
        _sha256(self.request_digest, "EffectCommand.request_digest")
        _opt_ref(self.payload_ref, "EffectCommand.payload_ref")
        object.__setattr__(self, "budget", _int_map(self.budget, "EffectCommand.budget"))


@dataclass(frozen=True)
class EffectReply:
    operation_id: str
    status: Literal["absent", "reserved", "sent", "confirmed", "unknown", "unsent"]
    result_ref: ArtifactRef | None
    receipt_ref: ArtifactRef | None

    def __post_init__(self):
        _sha256(self.operation_id, "EffectReply.operation_id")
        _enum(self.status, "EffectReply.status", _EFFECT_STATUSES)
        _opt_ref(self.result_ref, "EffectReply.result_ref")
        _opt_ref(self.receipt_ref, "EffectReply.receipt_ref")


def _validate_worker_event_binding(schema, kind, payload):
    """Check passive event/work shape; original journal/host authority is separate."""
    physical_only = {'ready', 'closed'}
    if schema == 'demiflow.dataflow_event.v3':
        # Storage observations describe the actual physical lease even while
        # idle. A real startup failure likewise has no invented business work.
        if kind in physical_only | {'idle', 'failure', 'check_grant'} | STORAGE_CHECKPOINT_EVENTS:
            return
        if (kind == 'artifact' and isinstance(payload, _RuntimeMapping)
                and payload.get('kind') in {'begin_staging', 'grow_staging', 'inspect', 'release_staging'}):
            return
        raise _err('Business WorkerEvent requires its original work and assignment epoch')
    if schema == 'demiflow.dataflow_event.v4' and kind in physical_only:
        raise _err('Physical WorkerEvent cannot acquire a business work identity')
    # Runner idle describes the quiet frontier of its frozen original work.
    # It keeps that work/epoch even after the physical executor is rebound.
    # 03 authenticates the current owner and activity generation separately.
    if kind == 'idle' and payload is not None and ('operator_heads' in payload or 'source_can_advance' in payload):
        # A local head observation must never acquire the physical-only v3
        # identity accepted for historical idle events.
        if schema != 'demiflow.dataflow_event.v4':
            raise _err('Independent idle requires its original work identity')


@dataclass(frozen=True)
class WorkerEvent:
    schema: Literal["demiflow.dataflow_event.v3", "demiflow.dataflow_event.v4", "demiflow.dataflow_event.v5", "demiflow.dataflow_event.v6", "demiflow.dataflow_event.v7", "demiflow.dataflow_event.v8"]
    kind: Literal["artifact_read", "operator_checkpoint", "ready", "work_started", "work_finished", "work_released", "work_satisfaction", "work_frontier", "chunk_ready", "progress", "cut", "effect", "artifact", "reserve", "read_action", "restrict_recovery", "check_grant", "native_request", "failure", "eoi", "closed", "data", "ack", "idle", "terminal", "checkpoint_wait", "checkpoint_pressure", "checkpoint_captured", "checkpoint_saved", "checkpoint_gap_saved", "checkpoint_released", "checkpoint_completed", "checkpoint_storage_quiesced", "checkpoint_storage_resumed"]
    operation_id: str
    run_id: str
    attempt: int
    fence: str
    allocation_id: str
    boot_id: str
    plan_revision: int
    scope_id: str
    controller_epoch: int
    payload_ref: ArtifactRef | None
    payload: Mapping[str, Json] | None
    work_id: str | None = None
    assignment_epoch: int | None = None

    def __post_init__(self):
        if self.schema in ("demiflow.dataflow_event.v4", "demiflow.dataflow_event.v5", "demiflow.dataflow_event.v6", "demiflow.dataflow_event.v7", "demiflow.dataflow_event.v8"):
            _sha256(self.work_id, "WorkerEvent.work_id")
            _int(self.assignment_epoch, "WorkerEvent.assignment_epoch", minimum=1, maximum=CONTROL_INT_MAX)
        elif (self.schema != "demiflow.dataflow_event.v3" or self.work_id is not None
                or self.assignment_epoch is not None or self.kind in {"work_started", "work_finished", "work_released"}):
            raise _err("WorkerEvent work identity differs from its schema")
        from .chunk_control import CHUNK_EVENT_SCHEMA, CHUNK_EVENT_KINDS, validate_chunk_event_shape
        _enum(self.kind, "WorkerEvent.kind",
              {'checkpoint_completed'} if self.schema == 'demiflow.dataflow_event.v6'
              else {'checkpoint_captured'} if self.schema in ('demiflow.dataflow_event.v7', 'demiflow.dataflow_event.v8')
              else CHUNK_EVENT_KINDS if self.schema == CHUNK_EVENT_SCHEMA else _EVENT_KINDS)
        _sha256(self.operation_id, "WorkerEvent.operation_id")
        _ident(self.run_id, "WorkerEvent.run_id")
        _int(self.attempt, "WorkerEvent.attempt", maximum=CONTROL_INT_MAX)
        _ident(self.fence, "WorkerEvent.fence")
        _ident(self.allocation_id, "WorkerEvent.allocation_id")
        _ident(self.boot_id, "WorkerEvent.boot_id")
        _int(self.plan_revision, "WorkerEvent.plan_revision", maximum=CONTROL_INT_MAX)
        _ident(self.scope_id, "WorkerEvent.scope_id")
        _int(self.controller_epoch, "WorkerEvent.controller_epoch", maximum=CONTROL_INT_MAX)
        _opt_ref(self.payload_ref, "WorkerEvent.payload_ref")
        _exactly_one(self.payload_ref, self.payload, "WorkerEvent payload")
        if self.kind == 'idle' and self.payload is not None and ('operator_heads' in self.payload or 'source_can_advance' in self.payload):
            from .operator_park import validate_operator_idle
            validate_operator_idle(self.payload, work_id=self.work_id, assignment_epoch=self.assignment_epoch)
        from .checkpoint_control import validate_checkpoint_event_shape
        validate_checkpoint_event_shape(self.kind, self.payload, work_id=self.work_id,
                                        assignment_epoch=self.assignment_epoch, event_schema=self.schema)
        if self.kind in {'checkpoint_capture_installed', 'checkpoint_gap_adopted'}:
            from .checkpoint_gap_control import validate_checkpoint_gap_event
            validate_checkpoint_gap_event(self.kind, self.payload, work_id=self.work_id,
                assignment_epoch=self.assignment_epoch, allocation_id=self.allocation_id, boot_id=self.boot_id)
        from .checkpoint_storage_control import validate_checkpoint_storage_event_shape
        validate_checkpoint_storage_event_shape(self.kind, self.payload)
        if self.payload is not None:
            object.__setattr__(self, "payload", _json_map(self.payload, "WorkerEvent.payload"))
            from .transport import validate_event_transport
            validate_event_transport(self.kind, self.payload, work_id=self.work_id,
                                     assignment_epoch=self.assignment_epoch)
        _validate_worker_event_binding(self.schema, self.kind, self.payload)
        if self.kind == 'operator_checkpoint':
            from .operator_checkpoint_control import validate_operator_checkpoint_control
            validate_operator_checkpoint_control(self.payload, identity=vars(self))
        if self.kind == 'artifact_read':
            from .artifact_read import validate_artifact_read
            validate_artifact_read(self.payload, identity=vars(self))
        if self.kind == 'work_frontier':
            from .work_satisfaction import validate_work_frontier_payload
            validate_work_frontier_payload(self.payload,work_id=self.work_id)
        if self.kind == 'work_satisfaction':
            from .work_satisfaction import validate_work_satisfaction_report
            validate_work_satisfaction_report(self.payload,work_id=self.work_id,
                assignment_epoch=self.assignment_epoch,plan_revision=self.plan_revision)
        if self.kind in CHILD_PROCESS_EVENTS:
            from .worker_process import validate_child_process_control
            validate_child_process_control(self.kind, self.payload, identity=vars(self))
        validate_chunk_event_shape(self.schema, self.kind, self.payload, self.payload_ref, identity=vars(self))
        if self.schema == CHUNK_EVENT_SCHEMA:
            return
        if self.kind == 'work_finished':
            if self.payload is not None or self.payload_ref.media_type != WORK_COMPLETION_MEDIA:
                raise _err('Whole work_finished requires its original completion ArtifactRef')
        elif self.kind == 'work_released':
            if self.payload_ref is not None or set(self.payload) != {'completion_ref'}:
                raise _err('Whole work_released requires its original completion identity')
            ref = self.payload['completion_ref']
            if not isinstance(ref, _RuntimeMapping) or set(ref) != {'digest', 'key', 'size_bytes', 'store_id', 'media_type'}:
                raise _err('Whole work_released completion_ref must be a closed ArtifactRef')
            if ArtifactRef(**dict(ref)).media_type != WORK_COMPLETION_MEDIA:
                raise _err('Whole work_released has an unexpected completion media')


@dataclass(frozen=True)
class TerminalResult:
    """Confirmed terminal facts, including the last receipt of each write node.

    Rows may be unknown. Complete agrees with completion; receipts preserve
    backend status/data and do not themselves authorize publication.
    """
    kind: str
    rows: int | None
    scalar: Json
    result_ref: ArtifactRef | None
    write_result: WriteResult | None
    complete: bool
    completion: Literal["source_exhausted", "terminal_satisfied", "cancelled", "incomplete"]
    write_receipts: Mapping[str, Mapping[str, Json]]

    def __post_init__(self):
        _enum(self.kind, "TerminalResult.kind", _ACTION_KINDS)
        _terminal_result_facts(self)


@dataclass(frozen=True)
class _HistoricalTerminalResult(TerminalResult):
    """Original result fields for reading only; absent from the wire whitelist."""
    write_receipts: Mapping[str, Mapping[str, Json]] = field(default_factory=dict, init=False)

    def __post_init__(self):
        _terminal_result_facts(self)


def _terminal_result_facts(value):
    """Keep the original read checks without promoting old action kinds."""
    _ident(value.kind, "TerminalResult.kind")
    if value.rows is not None:
        _int(value.rows, "TerminalResult.rows", maximum=CONTROL_INT_MAX)
    object.__setattr__(value, "scalar", _json_scalar(value.scalar, "TerminalResult.scalar"))
    _opt_ref(value.result_ref, "TerminalResult.result_ref")
    _write_result(value.write_result, "TerminalResult.write_result")
    _bool(value.complete, "TerminalResult.complete")
    _enum(value.completion, "TerminalResult.completion", _COMPLETIONS)
    if value.complete != (value.completion in {"source_exhausted", "terminal_satisfied"}):
        raise _err("TerminalResult completion and complete disagree")
    if value.kind in _ACTION_KINDS and (value.scalar is not None or value.write_result is not None):
        raise _err("Consumer actions do not return legacy scalar or write results")
    object.__setattr__(value, "write_receipts", _result_write_receipts(value.write_receipts))


def _validate_result_write_receipts(value):
    if not isinstance(value, _RuntimeMapping) or len(value) > _JSON_MAX_NODES:
        raise _err("write_receipts must be a bounded mapping")
    for occurrence, receipt in value.items():
        _ident(occurrence, "write_receipts occurrence")
        if not isinstance(receipt, _RuntimeMapping) or set(receipt) != {"commit_id", "sink_id", "status", "data"}:
            raise _err("write receipt must contain only commit_id, sink_id, status and data")
        _ident(receipt["commit_id"], "write receipt commit_id")
        _ident(receipt["sink_id"], "write receipt sink_id")
        _text(receipt["status"], "write receipt status")
        if not isinstance(receipt["data"], _RuntimeMapping):
            raise _err("write receipt data must be a Json mapping")


def _result_write_receipts(value):
    _validate_result_write_receipts(value)
    return _json_map(thaw_json(value), "write_receipts")


@dataclass(frozen=True)
class RunResult:
    """Result of one Dataset run without collecting its business rows.

    Run_ref and action_id identify the original execution. Completion and the
    optional committed row count preserve its confirmed terminal facts.
    Write_receipts contains each write occurrence's last ACKed receipt,
    including unchanged backend status/data; full batch history stays in the run.
    """

    schema: Literal["demiflow.run_result.v1"]
    run_ref: "RunRef"
    action_id: str
    completion: Literal["source_exhausted", "terminal_satisfied", "cancelled", "incomplete"]
    committed_output_rows: int | None
    write_receipts: Mapping[str, Mapping[str, Json]]

    def __post_init__(self):
        from .recovery_contract import RunRef

        _enum(self.schema, "RunResult.schema", {"demiflow.run_result.v1"})
        if type(self.run_ref) is not RunRef:
            raise _err("RunResult.run_ref must be the original RunRef")
        _text(self.run_ref.directory, "RunResult.run_ref.directory", max_len=4096)
        _ident(self.run_ref.run_id, "RunResult.run_ref.run_id")
        _ident(self.action_id, "RunResult.action_id")
        _enum(self.completion, "RunResult.completion", _COMPLETIONS)
        if self.committed_output_rows is not None:
            _int(self.committed_output_rows, "RunResult.committed_output_rows", maximum=2**63 - 1)
        object.__setattr__(self, "write_receipts", _result_write_receipts(self.write_receipts))


@dataclass(frozen=True)
class CapabilityReport:
    supported: bool
    reasons: tuple[str, ...]
    recovery: Recovery
    required_domains: tuple[str, ...]
    required_profiles: tuple[ResourceProfile, ...]

    def __post_init__(self):
        _bool(self.supported, "CapabilityReport.supported")
        object.__setattr__(self, "reasons", _tuple(self.reasons, "CapabilityReport.reasons", lambda v, l: _text(v, l, max_len=1024)))
        _enum(self.recovery, "CapabilityReport.recovery", _RECOVERIES)
        object.__setattr__(self, "required_domains", _str_tuple(self.required_domains, "CapabilityReport.required_domains"))
        object.__setattr__(self, "required_profiles", _tuple(self.required_profiles, "CapabilityReport.required_profiles", _profile))


@dataclass(frozen=True)
class HostDescriptor:
    """Observed host resources and reachability for candidate planning.

    shared_memory is true only after the host adapter's local sealed-buffer and
    descriptor-transfer probe. Actual worker-pair authorization is independent;
    absent historical observations conservatively default to false.
    """
    host_id: str
    provider: Provider
    runtime_revision: str
    store_domains: tuple[str, ...]
    logical_resources: Mapping[str, float]
    isolation_capabilities: tuple[str, ...]
    source_domains: tuple[str, ...] = ()
    online_reclamation_domains: tuple[str, ...] = ()
    shared_memory: bool = False
    browser_network: str | None = None

    def __post_init__(self):
        if self.browser_network not in (None,'isolated_http_v1'):
            raise _err('Unknown browser host capability')
        _bool(self.shared_memory, "HostDescriptor.shared_memory")
        _ident(self.host_id, "HostDescriptor.host_id")
        _enum(self.provider, "HostDescriptor.provider", WORKER_PROVIDERS)
        _text(self.runtime_revision, "HostDescriptor.runtime_revision")
        object.__setattr__(self, "store_domains", _str_tuple(self.store_domains, "HostDescriptor.store_domains"))
        object.__setattr__(self, "logical_resources", _float_map(self.logical_resources, "HostDescriptor.logical_resources"))
        object.__setattr__(self, "isolation_capabilities", _str_tuple(self.isolation_capabilities, "HostDescriptor.isolation_capabilities"))
        for name in ('source_domains', 'online_reclamation_domains'):
            value = _str_tuple(getattr(self, name), 'HostDescriptor.' + name)
            if len(value) != len(set(value)):
                raise _err('Host capability domains must be unique')
            object.__setattr__(self, name, value)
        if not set(self.online_reclamation_domains) <= set(self.store_domains):
            raise _err('Online reclamation requires the same host store domain')


@dataclass(frozen=True)
class HistoricalBinding:
    schema_version: str
    original_plan_ref: ArtifactRef
    original_code_pin_ref: ArtifactRef
    compatible: bool
    reason: str | None
    restore_image: RecoveryImage | None

    def __post_init__(self):
        _text(self.schema_version, "HistoricalBinding.schema_version")
        _ref(self.original_plan_ref, "HistoricalBinding.original_plan_ref")
        _ref(self.original_code_pin_ref, "HistoricalBinding.original_code_pin_ref")
        _bool(self.compatible, "HistoricalBinding.compatible")
        _opt_text(self.reason, "HistoricalBinding.reason", max_len=1024)
        if self.restore_image is not None and not isinstance(self.restore_image, RecoveryImage):
            raise _err("HistoricalBinding.restore_image must be a RecoveryImage")


@dataclass(frozen=True)
class PlanInputBinding:
    port: str
    source: SourcePlan
    plan: LogicalPlan
    path: tuple[str, ...]

    def __post_init__(self):
        _ident(self.port, "PlanInputBinding.port")
        object.__setattr__(self, "path", _str_tuple(self.path, "PlanInputBinding.path"))


@dataclass(frozen=True)
class OperatorDefinition:
    kind: str
    compiler_symbol: str
    kernel_symbol: str
    inputs: tuple[str, ...]

    def __post_init__(self):
        _ident(self.kind, "OperatorDefinition.kind")
        _text(self.compiler_symbol, "OperatorDefinition.compiler_symbol")
        _text(self.kernel_symbol, "OperatorDefinition.kernel_symbol")
        object.__setattr__(self, "inputs", _str_tuple(self.inputs, "OperatorDefinition.inputs"))


@dataclass(frozen=True)
class SourceDefinition:
    kind: str
    reader_symbol: str
    cursor_fields: tuple[str, ...]

    def __post_init__(self):
        _ident(self.kind, "SourceDefinition.kind")
        _text(self.reader_symbol, "SourceDefinition.reader_symbol")
        object.__setattr__(self, "cursor_fields", _str_tuple(self.cursor_fields, "SourceDefinition.cursor_fields"))


@dataclass(frozen=True)
class TerminalDefinition:
    kind: str
    adapter_symbol: str
    result_kind: str

    def __post_init__(self):
        _ident(self.kind, "TerminalDefinition.kind")
        _text(self.adapter_symbol, "TerminalDefinition.adapter_symbol")
        _ident(self.result_kind, "TerminalDefinition.result_kind")


@dataclass(frozen=True)
class EncodedRecord:
    record_id: str
    encoding: str
    data: bytes | None
    ref: ArtifactRef | None
    encoded_bytes: int
    decoded_upper_bytes: int
    sequence: int

    def __post_init__(self):
        _sha256(self.record_id, "EncodedRecord.record_id")
        _text(self.encoding, "EncodedRecord.encoding")
        if self.data is not None and type(self.data) is not bytes:
            raise _err("EncodedRecord.data must be bytes")
        _opt_ref(self.ref, "EncodedRecord.ref")
        _exactly_one(self.data, self.ref, "EncodedRecord payload")
        _int(self.encoded_bytes, "EncodedRecord.encoded_bytes", maximum=CONTROL_INT_MAX)
        if self.data is not None and self.encoded_bytes != len(self.data):
            raise _err("EncodedRecord.encoded_bytes must equal its inline byte length")
        _int(self.decoded_upper_bytes, "EncodedRecord.decoded_upper_bytes", maximum=CONTROL_INT_MAX)
        _int(self.sequence, "EncodedRecord.sequence", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class RoutedRecord:
    reader_id: str
    delivery_id: str
    record: Record

    def __post_init__(self):
        _ident(self.reader_id, "RoutedRecord.reader_id")
        _ident(self.delivery_id, "RoutedRecord.delivery_id")
        if not isinstance(self.record, Record):
            raise _err("RoutedRecord.record must be a Record")


@dataclass(frozen=True)
class ProducerCompletion:
    partition_id: str
    generation: int
    status: Literal["succeeded", "failed", "cancelled", "unknown"]
    last_sequence: int
    manifest_ref: ArtifactRef

    def __post_init__(self):
        _ident(self.partition_id, "ProducerCompletion.partition_id")
        _int(self.generation, "ProducerCompletion.generation", maximum=CONTROL_INT_MAX)
        _enum(self.status, "ProducerCompletion.status", _PRODUCER_STATUSES)
        # No record was emitted by an empty producer: its last index is -1.
        _int(self.last_sequence, "ProducerCompletion.last_sequence", minimum=-1, maximum=CONTROL_INT_MAX)
        _ref(self.manifest_ref, "ProducerCompletion.manifest_ref")


@dataclass(frozen=True)
class CreditLease:
    operation_id: str
    channel_id: str
    reader_id: str
    rows: int
    size_bytes: int

    def __post_init__(self):
        _sha256(self.operation_id, "CreditLease.operation_id")
        _ident(self.channel_id, "CreditLease.channel_id")
        _ident(self.reader_id, "CreditLease.reader_id")
        _int(self.rows, "CreditLease.rows", maximum=CONTROL_INT_MAX)
        _int(self.size_bytes, "CreditLease.size_bytes", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class AggregateState:
    kind: str
    schema_version: str
    state_ref: ArtifactRef
    count: int

    def __post_init__(self):
        _ident(self.kind, "AggregateState.kind")
        _text(self.schema_version, "AggregateState.schema_version")
        _ref(self.state_ref, "AggregateState.state_ref")
        _int(self.count, "AggregateState.count", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class DomainProof:
    """One host's observed access and optional reclamation capability.

    Ordinary durable reads do not imply deletion safety. An online capability
    carries its original provider protocol and bounded identity document; 14
    validates that provider's shape and 08 must actually prove its semantics.
    """
    host_id: str
    store_id: str
    challenge_digest: str
    namespace_digest: str
    durable: bool
    online_reclamation: bool = False
    reclamation_protocol: str | None = None
    root_identity: Mapping[str, Json] | None = None
    capability_digest: str | None = None

    def __post_init__(self):
        _ident(self.host_id, "DomainProof.host_id")
        _ident(self.store_id, "DomainProof.store_id")
        _sha256(self.challenge_digest, "DomainProof.challenge_digest")
        _sha256(self.namespace_digest, "DomainProof.namespace_digest")
        _bool(self.durable, "DomainProof.durable")
        _bool(self.online_reclamation, "DomainProof.online_reclamation")
        if not self.online_reclamation:
            if any(value is not None for value in (
                    self.reclamation_protocol, self.root_identity, self.capability_digest)):
                raise _err('DomainProof without online reclamation cannot carry a capability')
            return
        if not self.durable:
            raise _err('Online reclamation requires original durable access')
        _ident(self.reclamation_protocol, 'DomainProof.reclamation_protocol')
        _sha256(self.capability_digest, 'DomainProof.capability_digest')
        if not isinstance(self.root_identity, _RuntimeMapping) or not self.root_identity:
            raise _err('DomainProof requires its nonempty provider root identity')
        raw = thaw_json(self.root_identity)
        from .recovery_contract import document, identity, RecoveryContractError
        try:
            document(raw, 64 * 1024)
            pending = [(raw, 0)]
            while pending:
                value, depth = pending.pop()
                if depth > 8:
                    raise RecoveryContractError('Reclamation identity exceeds depth budget')
                if type(value) is dict:
                    pending.extend((item, depth + 1) for item in value.values())
                elif type(value) is list:
                    pending.extend((item, depth + 1) for item in value)
            if self.capability_digest != identity([self.reclamation_protocol, raw]):
                raise RecoveryContractError('Reclamation capability digest differs')
        except RecoveryContractError as exc:
            raise _err(str(exc)) from exc
        object.__setattr__(self, 'root_identity', _json_map(raw, 'DomainProof.root_identity'))


@dataclass(frozen=True)
class DataLocation:
    domain: str
    temporary_locator: str | None
    durable_ref: ArtifactRef

    def __post_init__(self):
        _ident(self.domain, "DataLocation.domain")
        _opt_text(self.temporary_locator, "DataLocation.temporary_locator", max_len=1024)
        _ref(self.durable_ref, "DataLocation.durable_ref")


@dataclass(frozen=True)
class WorkerStep:
    processed: int
    blocked: bool
    end_of_input: bool
    events: tuple[WorkerEvent, ...]

    def __post_init__(self):
        _int(self.processed, "WorkerStep.processed", maximum=CONTROL_INT_MAX)
        _bool(self.blocked, "WorkerStep.blocked")
        _bool(self.end_of_input, "WorkerStep.end_of_input")
        object.__setattr__(self, "events", _tuple(self.events, "WorkerStep.events", lambda v, l: _is_event(v, l)))


def _is_event(value, label):
    if not isinstance(value, WorkerEvent):
        raise _err(label + " must be a WorkerEvent")
    return value


@dataclass(frozen=True)
class ExecutionStatus:
    state: Literal["preparing", "running", "draining", "succeeded", "failed", "cancelled"]
    pending_events: int
    confirmed_rows: int

    def __post_init__(self):
        _enum(self.state, "ExecutionStatus.state", _EXECUTION_STATES)
        _int(self.pending_events, "ExecutionStatus.pending_events", maximum=CONTROL_INT_MAX)
        _int(self.confirmed_rows, "ExecutionStatus.confirmed_rows", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class NodeObservation:
    occurrence_id: str
    attempt: int
    plan_id: str
    observed: bool
    metrics: Mapping[str, Json]

    def __post_init__(self):
        _sha256(self.occurrence_id, "NodeObservation.occurrence_id")
        _int(self.attempt, "NodeObservation.attempt", maximum=CONTROL_INT_MAX)
        _sha256(self.plan_id, "NodeObservation.plan_id")
        _bool(self.observed, "NodeObservation.observed")
        object.__setattr__(self, "metrics", _json_map(self.metrics, "NodeObservation.metrics"))


@dataclass(frozen=True)
class RuntimeServices:
    store: ArtifactStore
    journal: WorkerJournalPort
    bounds: Bounds
    assignment: WorkerAssignment
    clock_ms: Callable[[], int]
    check_stop: Callable[[], None]
    constants: Mapping[str, Json]
    programs: Mapping[str, LoadedProgram]
    # Original admitted host facts, supplied by the host through the worker.
    # An explicit empty tuple grants no source access; there is no local default.
    host_source_domains: tuple[str, ...]
    host_store_domains: tuple[str, ...]

    # Installed by the worker host. SQL and all relational semantics belong
    # to the operator; this one port supervises the process under the grant.

    # Installed by the worker once it has loaded and verified this assignment's
    # sealed plan: its pinned source snapshots by source_id. A reader takes its
    # snapshot here and does not load the sealed plan again.
    source_snapshots: Mapping[str, SourceSnapshot] | None = None

    # The host supplies the actual address before this process runs an assignment.
    # It is used for both the listener and its advertised peer locators.
    peer_bind_host: str = "127.0.0.1"

    # Physical services have neither field; every business view fixes both.
    work: PartitionWork | None = None
    assignment_epoch: int | None = None
    sealed_bounds: Bounds | None = None
    execution_slots: ExecutionSlots | None = None
    # Optional process-local diagnostic binding, owned by this physical Worker.
    # This is never a wire value, recovery field or resource authority.
    diagnostics: object | None = None
    # Already bound by09 after its original work/epoch admission;10 consumes
    # only the operator's spawn/device/actual-exit port, never host constructors.
    processes: WorkerProcessControl | None = None
    # Original work-scoped producer buffer port; never a wire grant.
    output_buffer: Callable[..., object] | None = None

    # Passive original stage closure and one physical sender, never wire authority.
    request_bindings: RequestBindings | None = None
    request_control: RequestControl | None = None
    measured_workspace: bool = False

    def __post_init__(self):
        if not isinstance(self.bounds, Bounds):
            raise _err("RuntimeServices.bounds must be a Bounds")
        domains = self.host_source_domains
        if type(domains) is not tuple or len(domains) > self.bounds.max_nodes:
            raise _err('RuntimeServices.host_source_domains requires a bounded tuple')
        for domain in domains:
            _ident(domain, 'RuntimeServices.host_source_domains member')
        if domains != tuple(sorted(set(domains))):
            raise _err('RuntimeServices.host_source_domains must be unique and sorted')
        domains = self.host_store_domains
        if type(domains) is not tuple or len(domains) > self.bounds.max_nodes:
            raise _err('RuntimeServices.host_store_domains requires a bounded tuple')
        for domain in domains:
            _ident(domain, 'RuntimeServices.host_store_domains member')
        if domains != tuple(sorted(set(domains))):
            raise _err('RuntimeServices.host_store_domains must be unique and sorted')
        from .control_memory import json_memory
        if domains:
            json_memory(domains, maximum=self.bounds.max_control_bytes)
        _bool(self.measured_workspace, 'RuntimeServices.measured_workspace')
        if self.execution_slots is not None:
            # Shape only: 09 still binds the actual admitted physical owner.
            # Static lookup never executes a property or a dynamic user hook.
            for name in ('try_begin', 'finish', 'callbacks_idle'):
                if not callable(inspect.getattr_static(self.execution_slots, name, None)):
                    raise _err('RuntimeServices.execution_slots requires its declared callable ports')
        if type(self.peer_bind_host) is not str:
            raise _err("RuntimeServices.peer_bind_host must be an IPv4 address")
        try:
            peer = ipaddress.IPv4Address(self.peer_bind_host)
        except ValueError as exc:
            raise _err("RuntimeServices.peer_bind_host must be an IPv4 address") from exc
        if peer.is_unspecified or peer.is_multicast:
            raise _err("RuntimeServices.peer_bind_host requires an advertised unicast address")
        if not isinstance(self.assignment, WorkerAssignment):
            raise _err("RuntimeServices.assignment must be a WorkerAssignment")
        if self.assignment.schema == 'demiflow.dataflow_assignment.v10':
            if (type(self.request_bindings) is not RequestBindings
                    or self.request_bindings != self.assignment.request_bindings):
                raise _err('Runtime services must retain the assignment request bindings')
            has_quota = (any(policy.quotas for policy in self.request_bindings.policies.values())
                         or any(resource.limit is not None for resource in self.request_bindings.resources.values()))
            if not has_quota and self.request_control is not None:
                raise _err('A request declaration without quotas has no sender control')
        elif self.request_bindings is not None or self.request_control is not None:
            raise _err('Historical runtime services cannot infer new request authority')
        self._validate_work_view()
        object.__setattr__(self, "constants", _json_map(self.constants, "RuntimeServices.constants"))
        if not isinstance(self.programs, _RuntimeMapping):
            raise _err("RuntimeServices.programs must be a mapping")
        programs = {}
        for key, value in self.programs.items():
            _ident(key, "RuntimeServices.programs key")
            if not isinstance(value, LoadedProgram):
                raise _err("RuntimeServices.programs values must be LoadedProgram")
            programs[key] = value
        object.__setattr__(self, "programs", MappingProxyType(programs))
        if self.source_snapshots is not None:
            object.__setattr__(self, "source_snapshots", _source_snapshots(self.source_snapshots))

    def _validate_work_view(self):
        if not isinstance(self.bounds, Bounds):
            raise _err('RuntimeServices.bounds must be a Bounds')
        sealed = self.assignment.bounds if self.sealed_bounds is None else self.sealed_bounds
        if not isinstance(sealed, Bounds) or sealed != self.assignment.bounds:
            raise _err('RuntimeServices.sealed_bounds must preserve the physical assignment bounds')
        if any(getattr(self.bounds, name) > getattr(sealed, name) for name in Bounds.__dataclass_fields__):
            raise _err('RuntimeServices.bounds exceeds the sealed bounds')
        object.__setattr__(self, 'sealed_bounds', sealed)
        if (self.work is None) != (self.assignment_epoch is None):
            raise _err('RuntimeServices work and assignment_epoch must be bound together')
        if self.output_buffer is not None and (self.work is None or not callable(self.output_buffer)):
            raise _err('RuntimeServices.output_buffer requires its original work and callable port')
        if self.work is not None:
            if not isinstance(self.work, PartitionWork):
                raise _err('RuntimeServices.work must be a PartitionWork')
            _int(self.assignment_epoch, 'RuntimeServices.assignment_epoch', minimum=1, maximum=2**63-1)
            lease = self.assignment.lease
            stage = next((value for value in self.assignment.stages if value.stage_id == self.work.stage_id), None)
            if stage is None or (stage.work_buffer_bytes is not None
                    and self.bounds.max_resident_bytes > stage.work_buffer_bytes):
                raise _err('RuntimeServices work exceeds its sealed work buffer')
            if self.assignment.physical_binding is not None:
                # 09 constructs these services only after authenticating the
                # complete composition against the original plan and grant.
                # Recheck the binding identity when making every private view.
                from .physical_composition import validate_assignment_physical_binding
                validate_assignment_physical_binding(self.assignment.physical_binding,
                    assignment=self.assignment, bounds=sealed)
                if self.work.partition_id not in stage.partitions:
                    raise _err('RuntimeServices.work is outside its composed stage partitions')
            elif self.work.stage_id != lease.stage_id or self.work.partition_id not in lease.partition_ids:
                raise _err('RuntimeServices.work is outside the physical service range')
            if self.work.chunk is not None:
                from .chunk_work import validate_chunk_work
                if self.assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
                    raise _err('RuntimeServices chunk work requires its explicit deployed domain')
                validate_chunk_work(self.work, action_id=self.assignment.action_id,
                    plan_revision=self.assignment.plan_revision, stages=self.assignment.stages,
                    splits=self.assignment.source_splits, policies=self.assignment.chunk_policies,
                    bounds=self.assignment.bounds)
            else:
                from .dataflow_codec import compute_whole_work_id
                if self.work.work_id != compute_whole_work_id(self.assignment.action_id,
                        self.assignment.plan_revision, self.work.stage_id, self.work.partition_id):
                    raise _err('RuntimeServices.work differs from its sealed logical identity')

    def with_work(self, work, *, assignment_epoch, journal, store, bounds=None, processes=None, output_buffer=None):
        """Make a private work view while borrowing the physical sealed services.

        The caller supplies already authenticated journal/store views. This
        projection checks identity and bounds; it does not grant authorization.
        Constants, programs and source snapshots retain their original objects.
        """
        if self.work is not None or work is None:
            raise _err('A work view must be created from physical services')
        stage = next((value for value in self.assignment.stages if value.stage_id == work.stage_id), None)
        working = self.bounds if bounds is None else bounds
        if stage is not None and stage.work_buffer_bytes is not None:
            working = replace(working, max_resident_bytes=min(
                working.max_resident_bytes, stage.work_buffer_bytes, stage_work_buffer_bytes(self.assignment, work=work)))
        bound = copy(self)
        for name, value in (('work', work), ('assignment_epoch', assignment_epoch),
                            ('journal', journal), ('store', store),
                            ('bounds', working), ('processes', processes), ('output_buffer', output_buffer)):
            object.__setattr__(bound, name, value)
        bound._validate_work_view()
        return bound

    def with_source_snapshots(self, snapshots):
        """This value plus the worker's verified snapshots.

        The other fields were validated when this value was built and are shared
        unchanged; rebuilding it would validate its frozen constants a second time.
        """
        frozen = _source_snapshots(snapshots)
        bound = copy(self)
        object.__setattr__(bound, "source_snapshots", frozen)
        return bound

    def with_journal(self, journal, *, store=None):
        """Bind the current work's journal view over the same runtime services."""
        bound = copy(self)
        object.__setattr__(bound, "journal", journal)
        if store is not None:
            object.__setattr__(bound, "store", store)
        return bound


def _source_snapshots(value):
    if not isinstance(value, _RuntimeMapping):
        raise _err("RuntimeServices.source_snapshots must be a mapping")
    snapshots = {}
    for key, snapshot in value.items():
        if not isinstance(snapshot, SourceSnapshot) or snapshot.source_id != key:
            raise _err("RuntimeServices.source_snapshots must map source_id to its SourceSnapshot")
        snapshots[key] = snapshot
    return MappingProxyType(snapshots)


@dataclass(frozen=True)
class DriverServices:
    action: RunAction
    journal_service: DriverAuthority
    store: ArtifactStore
    resources: ResourceManager
    policy: RuntimePolicy
    bounds: Bounds
    hosts: tuple[HostDescriptor, ...]
    clock_ms: Callable[[], int]
    job_resources: Callable[[str], ResourceManager] | None = None
    job_gpu: int = 0
    # Borrowed from the run owner; private 07 state is never encoded or copied.
    execution_shares: object | None = None
    exchange_shared_min_bytes: int = 1 << 20
    diagnostics: tuple[tuple[str, float], ...] = ()
    diagnostic_buffer_bytes: int = 0
    peer_control_hosts: tuple[PeerControlHost, ...] = ()

    def __post_init__(self):
        from .diagnostics import diagnostic_selection
        object.__setattr__(self, 'diagnostics', diagnostic_selection(self.diagnostics, self.diagnostic_buffer_bytes))
        _int(self.exchange_shared_min_bytes, 'DriverServices.exchange_shared_min_bytes', minimum=1, maximum=2**63 - 1)
        if not isinstance(self.policy, RuntimePolicy):
            raise _err("DriverServices.policy must be a RuntimePolicy")
        if not isinstance(self.bounds, Bounds):
            raise _err("DriverServices.bounds must be a Bounds")
        object.__setattr__(self, "hosts", _tuple(self.hosts, "DriverServices.hosts", lambda v, l: _is_host(v, l)))
        peers = self.peer_control_hosts
        revisions = {h.host_id: h.runtime_revision for h in self.hosts}
        if (type(peers) is not tuple or len(peers) > min(len(revisions), 64)
                or any(type(p) is not PeerControlHost or revisions.get(p.host_id) != p.runtime_revision for p in peers)
                or len({p.host_id for p in peers}) != len(peers)
                or len({p.ipv4 for p in peers}) != len(peers) or len({p.domain for p in peers}) > 1):
            raise _err('Invalid or repeated peer control host observation')


def _is_host(value, label):
    if not isinstance(value, HostDescriptor):
        raise _err(label + " must be a HostDescriptor")
    return value


@dataclass(frozen=True)
class ScheduleChoice:
    work: ReadyWork | None
    retry_after_ms: int
    reason: str | None

    def __post_init__(self):
        if self.work is not None and not isinstance(self.work, ReadyWork):
            raise _err("ScheduleChoice.work must be a ReadyWork")
        _int(self.retry_after_ms, "ScheduleChoice.retry_after_ms", maximum=CONTROL_INT_MAX)
        if self.work is None and self.retry_after_ms <= 0:
            raise _err("ScheduleChoice.work=None must be a bounded wait (retry_after_ms>0)")
        _opt_text(self.reason, "ScheduleChoice.reason", max_len=1024)


@dataclass(frozen=True)
class ArtifactCommand:
    """Artifact control only; business bytes remain in immutable objects.

    begin_staging: operation_id=reservation, owner=store_id, ref=None,
    size_bytes=initial admission; the writer already holds its physical lease.
    prepare_staging: owner=reservation, ref=exact future published object,
    size_bytes=ref.size_bytes; durable intent must precede any hardlink.
    grow/settle/release retain owner=reservation and existing idempotency rules.
    """
    operation_id: str
    kind: Literal["pin", "unpin", "inspect", "reserve_staging", "begin_staging", "prepare_staging",
                  "grow_staging", "settle_staging", "release_staging", "retain_closure", "release_closure",
                  "retire_scope"]
    ref: ArtifactRef | None
    owner: str
    size_bytes: int
    allocation_scope_id: str | None = None
    scope_proposal: Mapping[str, Json] | None = None
    transfer_operation_id: str | None = None
    checkpoint_id: str | None = None
    checkpoint_capture_id: str | None = None
    kernel_scope: Mapping[str, Json] | None = None
    operator_candidate_id: str | None = None
    operator_delivery_id: str | None = None

    def __post_init__(self):
        _sha256(self.operation_id, "ArtifactCommand.operation_id")
        _enum(self.kind, "ArtifactCommand.kind", _ARTIFACT_KINDS)
        _opt_ref(self.ref, "ArtifactCommand.ref")
        _ident(self.owner, "ArtifactCommand.owner")
        _int(self.size_bytes, "ArtifactCommand.size_bytes", maximum=CONTROL_INT_MAX)
        if self.allocation_scope_id is not None:
            _sha256(self.allocation_scope_id, "ArtifactCommand.allocation_scope_id")
        if self.transfer_operation_id is not None:
            _sha256(self.transfer_operation_id, "ArtifactCommand.transfer_operation_id")
            if self.kind != "retire_scope":
                raise _err("Artifact transfer is limited to producer retirement")
        if (self.checkpoint_id is None) != (self.checkpoint_capture_id is None):
            raise _err("Artifact checkpoint and capture identities must be paired")
        if self.checkpoint_id is not None:
            _ident(self.checkpoint_id, "ArtifactCommand.checkpoint_id")
            _sha256(self.checkpoint_capture_id, "ArtifactCommand.checkpoint_capture_id")
            if self.kind not in {"begin_staging", "prepare_staging", "grow_staging", "settle_staging", "release_staging"}:
                raise _err("Artifact checkpoints are limited to registered staging commands")
        if self.operator_candidate_id is not None:
            _sha256(self.operator_candidate_id, 'ArtifactCommand.operator_candidate_id')
            if (self.checkpoint_id is not None or self.allocation_scope_id is not None
                    or self.scope_proposal is not None or self.kind not in {
                        'begin_staging', 'prepare_staging', 'grow_staging', 'settle_staging', 'release_staging'}):
                raise _err('Operator save purpose requires only its original registered candidate')
        if self.operator_delivery_id is not None:
            _sha256(self.operator_delivery_id, 'ArtifactCommand.operator_delivery_id')
            if (any(value is not None for value in (self.operator_candidate_id, self.checkpoint_id,
                    self.allocation_scope_id, self.scope_proposal, self.kernel_scope))
                    or self.kind not in {'begin_staging', 'prepare_staging', 'grow_staging',
                                         'settle_staging', 'release_staging'}):
                raise _err('Operator transport requires its original independent staging purpose')
        if self.kernel_scope is not None:
            from .kernel_spill import freeze_kernel_spill_scope
            from .bounded_values import limits
            if self.kind not in {"begin_staging", "prepare_staging", "grow_staging", "settle_staging", "release_staging"}:
                raise _err("Kernel spill attribution is limited to original staging commands")
            object.__setattr__(self, "kernel_scope", freeze_kernel_spill_scope(self.kernel_scope,bounds=limits()))
        if self.scope_proposal is not None:
            proposal = _json_map(thaw_json(self.scope_proposal), "ArtifactCommand.scope_proposal")
            if (self.kind != "begin_staging" or self.allocation_scope_id is None
                    or set(proposal) != {"domain_id", "split_ordinal", "chunk_ordinal", "start"}):
                raise _err("Invalid artifact scope proposal fields")
            _sha256(proposal["domain_id"], "ArtifactCommand.scope_proposal.domain_id")
            _int(proposal["split_ordinal"], "ArtifactCommand.scope_proposal.split_ordinal", maximum=CONTROL_INT_MAX)
            _int(proposal["chunk_ordinal"], "ArtifactCommand.scope_proposal.chunk_ordinal", maximum=CONTROL_INT_MAX)
            from .dataflow_codec import decode_artifact_reference

            start = thaw_json(proposal["start"])
            if type(start) is not dict or set(start) != {
                    "split_id", "offset", "next_sequence", "end_of_input", "lease_ref", "pending_refs"} \
                    or type(start["pending_refs"]) is not list:
                raise _err("Artifact scope proposal needs an original source cursor")
            SourceCursor(**{**start, "lease_ref": decode_artifact_reference(start["lease_ref"]),
                            "pending_refs": tuple(decode_artifact_reference(ref) for ref in start["pending_refs"])})
            object.__setattr__(self, "scope_proposal", proposal)
        if self.kind in {"retain_closure", "release_closure"} and (self.ref is None or self.size_bytes != 0):
            raise _err("Artifact closure commands need a root reference and zero bytes")
        if self.kind == "retire_scope" and (self.ref is not None or self.size_bytes != 0
                                             or self.allocation_scope_id is None):
            raise _err("Artifact retirement needs a scope and zero bytes without a reference")


@dataclass(frozen=True)
class ArtifactReply:
    operation_id: str
    present: bool | None
    charged_bytes: int

    def __post_init__(self):
        _sha256(self.operation_id, "ArtifactReply.operation_id")
        if self.present is not None:
            _bool(self.present, "ArtifactReply.present")
        _int(self.charged_bytes, "ArtifactReply.charged_bytes", maximum=CONTROL_INT_MAX)


@dataclass(frozen=True)
class ControlReply:
    operation_id: str
    status: Literal["ok", "error", "pending"]
    payload: Mapping[str, Json] | None
    payload_ref: ArtifactRef | None
    error_code: str | None

    def __post_init__(self):
        _sha256(self.operation_id, "ControlReply.operation_id")
        _enum(self.status, "ControlReply.status", _REPLY_STATUSES)
        _at_most_one(self.payload, self.payload_ref, "ControlReply payload")
        if self.payload is not None:
            object.__setattr__(self, "payload", _json_map(self.payload, "ControlReply.payload"))
        _opt_ref(self.payload_ref, "ControlReply.payload_ref")
        if self.error_code is not None and (type(self.error_code) is not str
                or self.error_code not in DATAFLOW_ERROR_CODES):
            raise _err("ControlReply.error_code must be a closed dataflow error code")
        if self.status == "error":
            if self.error_code is None:
                raise _err("ControlReply.error status requires error_code")
        elif self.error_code is not None:
            raise _err("ControlReply non-error status must not carry error_code")


@dataclass(frozen=True)
class CompletedControl:
    allocation_id: str
    boot_id: str
    reply: ControlReply

    def __post_init__(self):
        _ident(self.allocation_id, "CompletedControl.allocation_id")
        _ident(self.boot_id, "CompletedControl.boot_id")
        if not isinstance(self.reply, ControlReply):
            raise _err("CompletedControl.reply must be a ControlReply")


_RESOURCE_BUDGET_FIELDS = {
    "open": {"record_id", "declaration_digest"},
    "start": {"expected_attempt"},
    "extend": {"attempt", "expected_grant", "requests", "bytes"},
    "finish": {"attempt", "used_bytes"},
    "release_storage": {"attempt", "stage_id"},
    "totals": set(),
}


def resource_budget_scope(action_id, node_id, record_id, declaration_digest):
    from .recovery_contract import identity
    return identity(["resource-budget-scope-v1", action_id, node_id, record_id, declaration_digest])


def resource_budget_operation_id(action_id, node_id, scope_id, step, sequence):
    from .recovery_contract import identity
    return identity(["native-journal-rpc", action_id, node_id, scope_id, "resource_budget", step, sequence])


def _resource_budget_options(command, options):
    _validate_resource_budget_options(options, request_key=command.request_key,
        operation_id=command.operation_id, action_id=command.action_id, node_id=command.node_id)


def _validate_resource_budget_options(options, *, request_key, operation_id, action_id, node_id):
    step = options.get("step")
    if type(step) is not str or step not in _RESOURCE_BUDGET_FIELDS:
        raise _err("Invalid resource_budget step")
    if set(options) != {"step", "scope_id", "sequence"} | _RESOURCE_BUDGET_FIELDS[step]:
        raise _err("Invalid resource_budget step fields")
    scope = _sha256(options["scope_id"], "resource_budget.scope_id")
    sequence = _int(options["sequence"], "resource_budget.sequence", minimum=1, maximum=2**31-1)
    if scope != request_key or operation_id != resource_budget_operation_id(
            action_id, node_id, scope, step, sequence):
        raise _err("resource_budget control identity differs")
    if step == "open":
        record = _sha256(options["record_id"], "resource_budget.record_id")
        digest = _sha256(options["declaration_digest"], "resource_budget.declaration_digest")
        if scope != resource_budget_scope(action_id, node_id, record, digest):
            raise _err("resource_budget scope identity differs")
    for name in _RESOURCE_BUDGET_FIELDS[step] - {"declaration_digest", "record_id", "stage_id"}:
        _int(options[name], "resource_budget." + name,
             minimum=int(name in {"expected_attempt", "attempt"}), maximum=2**63-1)
    if step == "release_storage":
        _sha256(options["stage_id"], "resource_budget.stage_id")


def _optional_document_options(options):
    # Only this explicitly versioned, finite document variant may omit refs.
    # The operator owns the meaning of the opaque documents and arguments.
    if (set(options) != {'schema', 'method', 'input_document', 'value_document', 'arguments'}
            or options['schema'] != 'demiflow.optional_document.v1'
            or type(options['method']) is not str or options['method'] not in {'read', 'store'}
            or not isinstance(options['arguments'], Mapping) or len(options['arguments']) > 4):
        raise _err('Optional document fields are not closed')
    _text(options['input_document'], 'Optional document input', max_len=16 * 1024**2)
    documents = [options['input_document']]
    if options['method'] == 'read':
        if options['value_document'] is not None:
            raise _err('Optional document read cannot carry a value')
    else:
        _text(options['value_document'], 'Optional document value', max_len=16 * 1024**2)
        documents.append(options['value_document'])
    size = 0
    for value in documents:
        if value.isascii():
            size += len(value)
            if size > 16 * 1024**2:
                raise _err('Optional documents exceed their finite wire maximum')
            continue
        for char in value:
            code = ord(char)
            if 0xD800 <= code <= 0xDFFF:
                raise _err('Optional documents must contain valid UTF-8 text')
            size += 1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4
            if size > 16 * 1024**2:
                raise _err('Optional documents exceed their finite wire maximum')


def _validate_external_binding_query(options, *, request_key, operation_id, action_id, node_id):
    """Validate passive query coordinates; the original journal authenticates their owner."""
    from .recovery_contract import identity
    if set(options) != {'provider', 'store_identity'} or options['provider'] != 'local_sha256_v1':
        raise _err('External binding query requires its closed provider and store identity')
    store = options['store_identity']
    if (not isinstance(store, Mapping)
            or set(store) != {'directory', 'read_domain', 'domain_id', 'store_id', 'layout'}
            or store['layout'] != 'sha256_prefix2'
            or type(store['directory']) is not str or not store['directory']
            or store['read_domain'] not in ('host', 'shared')):
        raise _err('External binding query has an unknown store identity shape')
    _ident(store['store_id'], 'External binding store_id')
    if store['read_domain'] == 'shared':
        _ident(store['domain_id'], 'External binding domain_id')
    elif store['domain_id'] is not None:
        raise _err('Host domain identity must come from the original provider')
    if (request_key != identity(['external-content-binding-query-v1', options['provider'], thaw_json(store)])
            or operation_id != identity(['external-content-binding-query-v1', action_id, node_id, request_key])):
        raise _err('External binding query differs from its original request identity')


@dataclass(frozen=True)
class NativeJournalCommand:
    operation_id: str
    operation: Literal["lookup", "reserve", "reserve_http_retry", "response", "failed", "references", "media_references", "bind_membership", "stage_image", "offline_lookup", "batch_membership", "write", "resource_budget", "optional_document", "external_content_binding"]
    action_id: str
    node_id: str
    request_key: str
    request_ref: ArtifactRef | None
    value_ref: ArtifactRef | None
    reservation: tuple[str, Mapping[str, tuple[int, int]]] | None
    options: Mapping[str, Json]

    def __post_init__(self):
        _sha256(self.operation_id, "NativeJournalCommand.operation_id")
        _enum(self.operation, "NativeJournalCommand.operation", NATIVE_JOURNAL_OPERATIONS)
        _ident(self.action_id, "NativeJournalCommand.action_id")
        _ident(self.node_id, "NativeJournalCommand.node_id")
        _text(self.request_key, "NativeJournalCommand.request_key", max_len=512)
        if self.operation in {"resource_budget", "optional_document", "external_content_binding"}:
            if self.request_ref is not None or self.value_ref is not None or self.reservation is not None:
                raise _err(self.operation + " carries only its closed options")
        elif self.operation == "write":
            _ref(self.request_ref, "NativeJournalCommand.request_ref")
            if self.value_ref is not None or self.reservation is not None or self.options:
                raise _err("write carries only its original request_ref and empty options")
        elif self.reservation is None:
            _ref(self.request_ref, "NativeJournalCommand.request_ref")
        _opt_ref(self.value_ref, "NativeJournalCommand.value_ref")
        if self.reservation is not None:
            object.__setattr__(self, "reservation", _freeze_reservation(self.reservation))
        object.__setattr__(self, "options", _json_map(self.options, "NativeJournalCommand.options"))
        if self.operation == "optional_document":
            _optional_document_options(self.options)
        elif self.operation == "resource_budget":
            _resource_budget_options(self, self.options)
        elif self.operation == 'external_content_binding':
            _validate_external_binding_query(self.options, request_key=self.request_key,
                operation_id=self.operation_id, action_id=self.action_id, node_id=self.node_id)
        elif self.reservation is not None:
            from .request_budget import validate_budget_command
            validate_budget_command(self)


def _freeze_reservation(value):
    if type(value) not in (tuple, list) or len(value) != 2:
        raise _err("NativeJournalCommand.reservation must be a (id, charges) pair")
    reservation_id, charges = value
    _ident(reservation_id, "NativeJournalCommand.reservation id")
    if not isinstance(charges, _RuntimeMapping):
        raise _err("NativeJournalCommand.reservation charges must be a mapping")
    frozen = {}
    for key, amount in charges.items():
        _ident(key, "NativeJournalCommand.reservation charge key")
        if type(amount) not in (tuple, list) or len(amount) != 2:
            raise _err("NativeJournalCommand.reservation charge must be an (amount, limit) pair")
        frozen[key] = (_int(amount[0], "reservation amount", maximum=CONTROL_INT_MAX), _int(amount[1], "reservation limit", maximum=CONTROL_INT_MAX))
    return (reservation_id, MappingProxyType(frozen))


@dataclass(frozen=True)
class NativeJournalReply:
    operation_id: str
    value: Json
    value_ref: ArtifactRef | None

    def __post_init__(self):
        _sha256(self.operation_id, "NativeJournalReply.operation_id")
        object.__setattr__(self, "value", _json_scalar(self.value, "NativeJournalReply.value"))
        _opt_ref(self.value_ref, "NativeJournalReply.value_ref")
        _at_most_one(self.value, self.value_ref, "NativeJournalReply value")


@dataclass(frozen=True)
class NativeRunView:
    limits: Mapping[str, Json]
    fence: str
    check_stop: Callable[[], None]

    def __post_init__(self):
        object.__setattr__(self, "limits", _json_map(self.limits, "NativeRunView.limits"))
        _ident(self.fence, "NativeRunView.fence")


@dataclass(frozen=True)
class NativeActionView:
    action_id: str
    context: NativeRunView
    object_sinks: Mapping[str, object]
    native_image_effects: bool

    def __post_init__(self):
        _ident(self.action_id, "NativeActionView.action_id")
        if not isinstance(self.context, NativeRunView):
            raise _err("NativeActionView.context must be a NativeRunView")
        if not isinstance(self.object_sinks, _RuntimeMapping):
            raise _err("NativeActionView.object_sinks must be a mapping")
        object.__setattr__(self, "object_sinks", MappingProxyType(dict(self.object_sinks)))
        _bool(self.native_image_effects, "NativeActionView.native_image_effects")


@dataclass(frozen=True)
class LoadedProgram:
    kind: Literal["source", "callable", "aggregate", "sink", "native"]
    value: object
    digest: str

    # Worker-local access to a private copy of the verified executable.
    load_private: Callable[[], object] | None = None

    def __post_init__(self):
        _enum(self.kind, "LoadedProgram.kind", _PROGRAM_KINDS)
        _sha256(self.digest, "LoadedProgram.digest")


@dataclass(frozen=True)
class ActionProgram:
    name: str
    kind: Literal["aggregate", "sink"]
    value: object

    def __post_init__(self):
        _ident(self.name, "ActionProgram.name")
        _enum(self.kind, "ActionProgram.kind", _ACTION_PROGRAM_KINDS)


@dataclass(frozen=True)
class ProgramDeclaration:
    occurrence_id: str
    callable_spec: CallableSpec | None
    source_spec: SourcePlan | None
    action_program: ActionProgram | None
    code_identity: Mapping[str, Json]

    def __post_init__(self):
        _sha256(self.occurrence_id, "ProgramDeclaration.occurrence_id")
        present = sum(
            value is not None
            for value in (self.callable_spec, self.source_spec, self.action_program)
        )
        if present != 1:
            raise _err("ProgramDeclaration requires exactly one of callable_spec/source_spec/action_program")
        if self.action_program is not None and not isinstance(self.action_program, ActionProgram):
            raise _err("ProgramDeclaration.action_program must be an ActionProgram")
        object.__setattr__(self, "code_identity", _json_map(self.code_identity, "ProgramDeclaration.code_identity"))


@dataclass(frozen=True)
class CompiledDataflow:
    """In-process capture, its original declarations and optional schema query.

    Schema_result_occurrence names the queried row node in a graph without
    execution terminals. Such a graph is for static inspection, never placement.
    """
    graph: DataflowGraph
    declarations: tuple[ProgramDeclaration, ...]
    report_bindings: tuple[Mapping[str, Json], ...] = ()
    observation_labels: Mapping[str, str] | None = None
    control_bindings: Mapping[str, str] = field(default_factory=dict)
    schema_result_occurrence: str | None = None

    def __post_init__(self):
        if not isinstance(self.graph, DataflowGraph):
            raise _err("CompiledDataflow.graph must be a DataflowGraph")
        if self.schema_result_occurrence is not None:
            _sha256(self.schema_result_occurrence, "CompiledDataflow.schema_result_occurrence")
            if self.graph.terminals or self.schema_result_occurrence not in {node.occurrence_id for node in self.graph.nodes}:
                raise _err("Static schema query requires its original row node and no execution terminal")
        object.__setattr__(self, 'control_bindings', freeze_control_bindings(self.control_bindings))
        object.__setattr__(self, "declarations", _tuple(self.declarations, "CompiledDataflow.declarations", lambda v, l: _is_declaration(v, l)))
        object.__setattr__(self, "report_bindings", tuple(_json_map(v, "report binding") for v in self.report_bindings))
        if self.observation_labels is not None:
            labels = _json_map(self.observation_labels, 'observation labels')
            if (not set(labels) <= {n.occurrence_id for n in self.graph.nodes}
                    or any(type(v) is not str or not v for v in labels.values())
                    or len(set(labels.values())) != len(labels)):
                raise _err('observation labels must uniquely name graph occurrences')
            object.__setattr__(self, 'observation_labels', labels)


def _is_declaration(value, label):
    if not isinstance(value, ProgramDeclaration):
        raise _err(label + " must be a ProgramDeclaration")
    return value


@dataclass(frozen=True)
class ActionExecutionInputs:
    """In-process snapshot of the execution settings applied to one action.

    SDK adapters translate their settings into these fields. Compile and
    runtime code receive values and never inspect the originating executor.
    """

    workers: int | None = None
    memory_bytes: int | None = None
    batch_rows: int | None = None
    block_size: int | None = None
    partitions: int | None = None
    default_partitions: int | None = None
    worker_mode: Literal["process", "thread"] | None = None
    worker_mode_explicit: bool = False
    native_resources: Mapping[str, Json] | None = None
    native_resources_inherited: bool = False
    limits: Mapping[str, Json] | None = None
    explicit_limits: frozenset[str] = frozenset()

    def __post_init__(self):
        for name in ("workers", "memory_bytes", "batch_rows", "block_size", "partitions", "default_partitions"):
            value = getattr(self, name)
            if value is not None:
                _int(value, "ActionExecutionInputs." + name, minimum=0 if name == "batch_rows" else 1, maximum=CONTROL_INT_MAX)
        if self.worker_mode is not None:
            _enum(self.worker_mode, "ActionExecutionInputs.worker_mode", ("process", "thread"))
        _bool(self.worker_mode_explicit, "ActionExecutionInputs.worker_mode_explicit")
        _bool(self.native_resources_inherited, "ActionExecutionInputs.native_resources_inherited")
        if self.worker_mode_explicit and self.worker_mode is None:
            raise _err("An explicit worker mode requires a mode")
        if self.native_resources is not None:
            resources = _native_limits(self.native_resources)
            object.__setattr__(self, "native_resources", resources)
        if self.limits is not None:
            object.__setattr__(self, "limits", _json_map(self.limits, "ActionExecutionInputs.limits"))
        if type(self.explicit_limits) is not frozenset or any(
            type(name) is not str or not name for name in self.explicit_limits
        ):
            raise _err("ActionExecutionInputs.explicit_limits must be a frozen set of limit names")


TAKE_FORMATS = ("rows", "default", "numpy", "pandas", "pyarrow")


def validate_take(limit, format):
    """Check bounded consumption parameters shared by SDK and driver requests."""
    if type(limit) is not int or limit < 0:
        raise ValueError("Dataset.take n must be a non-negative integer")
    if type(format) is not str or format not in TAKE_FORMATS:
        raise ValueError("Dataset.take format must be rows, default, numpy, pandas or pyarrow")


def validate_take_all(max_rows, max_bytes):
    """Check explicit row and byte bounds without allocating or consuming rows."""
    if type(max_rows) is not int or max_rows < 0:
        raise ValueError("Dataset.take_all max_rows must be a non-negative integer")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("Dataset.take_all max_bytes must be a positive integer")


def validate_compile_action_fields(*, kind, action_id, arguments) -> Mapping[str, Json]:
    """Return detached frozen consumer arguments after bounded passive validation.

    Accept ordinary JSON and its original frozen representation. The original
    1 MiB control document, 32-level and 65536-node limits apply before copying.
    This does not receive a live plan, run, source or execution authority.
    """
    from types import SimpleNamespace
    from .dataflow_codec import _Projection
    from .recovery_contract import MAX_DOCUMENT_BYTES
    _enum(kind, 'CompileAction.kind', _ACTION_KINDS)
    _ident(action_id, 'CompileAction.action_id')
    limits = SimpleNamespace(max_control_bytes=MAX_DOCUMENT_BYTES, max_depth=32)
    checker = _Projection(limits, emit=False, exact_only=True)
    checker.plain_map(arguments, checker.json, 1)
    projector = _Projection(limits, emit=True, exact_only=True)
    result = _json_map(projector.plain_map(arguments, projector.json, 1), 'CompileAction.arguments')
    try:
        if kind == 'take':
            validate_take(result.get('limit', 20), result.get('format', 'rows'))
        elif kind == 'take_all':
            validate_take_all(result.get('max_rows'), result.get('max_bytes'))
    except ValueError as exc:
        raise _err(str(exc)) from exc
    return result


@dataclass(frozen=True, eq=False)
class WorkerHostRef:
    """Borrow the original admitted host; equal fields never create authority.

    01 publishes one instance from 08's actual control after run admission.
    03 verifies that same object and complete original execution binding before
    borrowing the control. This local value has no wire or history format.
    """
    provider: Provider
    deployment_ref: str | None
    execution_binding: tuple[str, int, str, str]
    control: object

    def __post_init__(self):
        _enum(self.provider, 'WorkerHostRef.provider', WORKER_PROVIDERS)
        if self.deployment_ref is not None:
            _ident(self.deployment_ref, 'WorkerHostRef.deployment_ref')
        binding = self.execution_binding
        if type(binding) is not tuple or len(binding) != 4:
            raise _err('WorkerHostRef requires its original four-part execution binding')
        _ident(binding[0], 'WorkerHostRef.run_id')
        _int(binding[1], 'WorkerHostRef.attempt', minimum=1, maximum=CONTROL_INT_MAX)
        _ident(binding[2], 'WorkerHostRef.fence')
        _sha256(binding[3], 'WorkerHostRef.configuration_identity')
        if self.control is None or type(self.control) in (str, bytes, bool, int, float, dict, list, tuple, MappingProxyType) or callable(self.control):
            raise _err('WorkerHostRef requires the original admitted host control object')


@dataclass(frozen=True)
class ActionRequest:
    """Driver-local action declaration, execution inputs and observation endpoint."""
    kind: str
    source: SourcePlan
    plan: LogicalPlan
    arguments: Mapping[str, Json]
    sink: Datasink | None
    programs: tuple[ActionProgram, ...]
    worker_host_ref: WorkerHostRef
    action: RunAction
    execution: ActionExecutionInputs = ActionExecutionInputs()
    observe: Callable[[ExecutionMetadata], None] | None = None

    def __post_init__(self):
        _enum(self.kind, "ActionRequest.kind", _ACTION_KINDS)
        object.__setattr__(self, "arguments", _json_map(self.arguments, "ActionRequest.arguments"))
        arguments = self.arguments
        try:
            if self.kind == "take":
                validate_take(arguments.get("limit", 20), arguments.get("format", "rows"))
            elif self.kind == "take_all":
                validate_take_all(arguments.get("max_rows"), arguments.get("max_bytes"))
        except ValueError as exc:
            raise _err(str(exc)) from exc
        if self.sink is not None or self.programs:
            raise _err("Consumer actions cannot carry terminal sink or aggregate programs; declare operators")
        object.__setattr__(self, "programs", _tuple(self.programs, "ActionRequest.programs", lambda v, l: _is_action_program(v, l)))
        if type(self.worker_host_ref) is not WorkerHostRef:
            raise _err('ActionRequest requires its original admitted WorkerHostRef')
        if not isinstance(self.execution, ActionExecutionInputs):
            raise _err("ActionRequest.execution must be ActionExecutionInputs")
        if self.observe is not None and not callable(self.observe):
            raise _err("ActionRequest.observe must be callable")


def _is_action_program(value, label):
    if not isinstance(value, ActionProgram):
        raise _err(label + " must be an ActionProgram")
    return value


@dataclass(frozen=True)
class ArtifactFileWindow:
    """Passive file costs and current free slots of one bound artifact store.

    Costs include the store's leases and temporary files for a read, put or
    scratch extent. Zero costs explicitly describe a store that opens no files.
    This snapshot grants no slots; each actual operation still acquires them
    from the original owner and can fail if another operation consumes them.
    """
    available: int
    read_files: int
    put_files: int
    scratch_files: int

    def __post_init__(self):
        for value in (self.available, self.read_files, self.put_files, self.scratch_files):
            if type(value) is not int or not 0 <= value < 2**63:
                raise DataflowError('INVALID_CONTRACT', 'Artifact file costs must be finite nonnegative integers')

    def require(self, count: int) -> None:
        """Reject an infeasible concurrent file window without reserving it."""
        if type(count) is not int or count < 0:
            raise DataflowError('INVALID_CONTRACT', 'Required artifact file count must be nonnegative')
        if count > self.available:
            raise DataflowError('BUDGET_EXCEEDED', 'Artifact open file budget is insufficient')


@runtime_checkable
class ArtifactStore(Protocol):
    @property
    def allocation_scope_id(self) -> str | None:
        """Read this original store view's scope; None grants no scoped budget."""
        ...
    def file_window(self, *, maximum: int) -> ArtifactFileWindow:
        """Read original file costs/free slots under the caller's finite bound."""
        ...
    def for_kernel_spill(self, scope: KernelSpillScope | Mapping, *, bounds: Bounds) -> ArtifactStore:
        """Borrow the same store under original sealed attribution; create no quota."""
        ...
    def spill_usage(self, *, bounds: Bounds, deadline: float) -> Mapping[str, int]:
        """Query original deduplicated charges and overlapping holding categories."""
        ...
    def scratch(self, *, max_bytes: int, max_io_bytes: int, operation_id: str | None = None) -> Any:
        """Use one original reservation; kernel views require a stable operation_id."""
        ...
    def put(self, chunks: Iterator[bytes], *, max_bytes: int, media_type: str,
            operation_id: str | None = None) -> ArtifactRef:
        """Persist with the same original operation on unknown-effect retries."""
        ...
    def read(self, ref: ArtifactRef, *, max_bytes: int, chunk_bytes: int | None = None) -> Iterator[bytes]: ...
    def read_into(self, ref: ArtifactRef, destination: bytearray) -> None: ...
    def inspect(self, ref: ArtifactRef) -> bool: ...
    def retain(self, ref: ArtifactRef, *, owner: str) -> None: ...
    def release(self, ref: ArtifactRef, *, owner: str) -> None: ...


@runtime_checkable
class SourceReader(Protocol):
    def bind_native_accounting(self, account, *, bounds: Bounds) -> None:
        """Bind nullable account(owner, snapshot) and submit the current holdings.

        New holdings are admitted before mutation; a rejected admission leaves
        the original revision unchanged. Releases report only after real release.
        The callback uses the original account and never grants another budget.
        """
        ...
    def bind_native_wakeup(self, wakeup) -> None:
        """Bind a nullable no-argument notification for real changes on this reader."""
        ...
    @property
    def pending_native(self) -> 'SourceNativePending | None':
        """Borrow original unacknowledged batch/probe slice; never a consumption ACK."""
        ...
    @property
    def native_holdings(self) -> NativeHoldingSnapshot:
        """Original revision and pinned parent/layout facts, including remainders."""
        ...
    @property
    def hydration_bytes(self) -> int:
        """Additional live source/probe hydration objects, excluding native_holdings."""
        ...
    @property
    def buffered_bytes(self) -> int:
        """Original full parent holding, including borrowed native slices."""
        ...
    @property
    def retained_bytes(self) -> int:
        """All current source-owned memory, including native/pending/hydration."""
        ...
    def acknowledge_native_rows(self, count: int) -> None:
        """ACK only the actually transferred prefix; remainder keeps original lineage.

        Capture under the same work lock freezes all remaining records through
        original SourceCapture/Record/pending_refs. A later read is allowed only
        after the prior remainder actually transfers. Failed close retains its
        owner and holdings until a successful retry; capture never means ACK.
        """
        ...
    def bind_frame_call(self, frame_call) -> None:
        """Bind original frame accounting without transferring pending ownership."""
        ...
    @property
    def end_of_input(self) -> bool:
        """Whether real source EOF was read; restored pending replay may remain."""
        ...
    @property
    def input_exhausted(self) -> bool:
        """Whether real EOF and original restored pending replay are exhausted."""
        ...
    @property
    def pending_record(self) -> Record | None:
        """Borrow the original pending record; this is not consumption ACK."""
        ...
    @property
    def read_sequence(self) -> int:
        """Read the source's original sequence, never a consumer frontier."""
        ...
    def open(self, split: SourceSplit, cursor: SourceCursor | None) -> None: ...
    def next_record(self) -> SourcePoll: ...
    def acknowledge_output(self) -> None:
        """Transfer returned rows to their original execution owner, not durable progress.

        The caller has retained every returned row for the applicable recovery
        protocol. Unreplayed restored rows keep their original cursor roots.
        """
        ...
    def snapshot(self) -> SourceCursor: ...
    def close(self) -> None: ...


class NativeSourceReader(SourceReader, Protocol):
    """Optional native capability; ordinary readers need no synthetic fast path."""
    def supports_native_batches(self) -> bool: ...
    def next_arrow_batch(self, max_rows: int, max_bytes: int):
        """Whole source only, same cursor/credits; chunk cannot bypass per-row boundaries."""
        ...
    def pinned_keys(self, field, *, positions) -> SourceProbe: ...


@runtime_checkable
class Kernel(Protocol):
    def start(self) -> None: ...
    def push(self, port: str, record: Record) -> Iterator[Record]: ...
    def finish(self, port: str) -> Iterator[Record]: ...
    def snapshot(self) -> bytes | None: ...
    def restore(self, ref: ArtifactRef | None) -> None: ...
    def close(self, *, cancel: bool = True, deadline: float | None = None) -> None:
        """Drain by the monotonic deadline; accepted completion may detach a healthy owner."""
        ...


@runtime_checkable
class WorkerJournalPort(Protocol):
    def native_request(self, command: NativeJournalCommand) -> NativeJournalReply: ...
    def effect(self, command: EffectCommand) -> EffectReply: ...
    def artifact(self, command: ArtifactCommand) -> ArtifactReply: ...
    def reserve(self, operation_id: str, amounts: Mapping[str, int]) -> None: ...
    def read_action(self, action_id: str) -> Mapping[str, Json]: ...
    def restrict_recovery(self, occurrence_id: str) -> None: ...
    def check_grant(self) -> None: ...


@runtime_checkable
class HostEndpoint(Protocol):
    @property
    def physical_binding(self) -> Mapping[str, Json] | None:
        """08's original admitted immutable fact; absent remains unknown."""
        ...

    @property
    def worker_identity(self) -> tuple[str, str]: ...

    @property
    def logical_worker_identity(self) -> tuple[tuple[str, str], tuple[str, int] | None]:
        """Original ((allocation, boot), (work, epoch) or None) projection.

        The physical pair remains present while no work is dispatched. The
        work pair alone never proves that the dispatched work has started.
        """
        ...

    def binding_snapshot(self):
        """Read one immutable EndpointBindingSnapshot without IO or installation.

        The host supplies same-version physical, transport and work facts;
        inability to obtain consistent facts fails instead of guessing defaults.
        """
        ...

    def input_dispatch_ready(self, command: Mapping[str, Json]) -> bool:
        """Read the original material-capture installation gate without IO.

        False leaves the same unsent delivery registered in 11 until 03
        retries after its actual capture receipt. True grants no work, credit
        or new capture; send_business still enforces all original boundaries.
        """
        ...

    def deliver_reply(self, reply: ControlReply) -> None: ...
    def prepare(self, assignment: WorkerAssignment, *, deadline_ms: int,
                recovery_image: RecoveryImage | None = None) -> None:
        """Prepare the original assignment within the remaining admission time."""
        ...
    def activate(self, assignment: WorkerAssignment, *, deadline_ms: int) -> None:
        """Start the admitted instance shell within the same remaining deadline."""
        ...
    def assign_work(self, work: PartitionWork, *, assignment_epoch: int,
                    restore_ref: ArtifactRef | None = None, whole_inputs: WholeInputRegistration | Mapping | None = None) -> None:
        """Send original pending WholeInputRegistration with one exact dispatch; only work_started proves admission."""
        ...
    def poll(self, *, max_events: int, deadline_ms: int) -> tuple[WorkerEvent, ...]: ...
    def request_cut(self, request: CutRequest) -> None: ...
    def request_capture(self, command: Mapping[str, Json]) -> None: ...
    def adopt_checkpoint_gap(self, command: Mapping[str, Json], *, deadline_ms: int) -> WorkerEvent:
        """Wait for the original business handle's actual gap-adopted ACK.

        An unknown response retains the original capture and first deadline;
        enqueue/flush alone does not acknowledge adoption.
        """
        ...
    def request_work_frontier(self, work_id: str, assignment_epoch: int, request_id: str) -> None:
        """Request the same common boundary on retry; its actual event arrives via poll."""
        ...
    def send_checkpoint_frontier(self, command: Mapping[str, Json]) -> None: ...
    def acknowledge_checkpoint_release(self, event: WorkerEvent) -> None: ...
    def acknowledge_completed_capture(self, event: WorkerEvent, *, completion_ref: ArtifactRef) -> None: ...
    def request_checkpoint_storage(self, command: Mapping[str, Json]) -> None: ...
    def acknowledge_checkpoint_storage_resumed(self, event: WorkerEvent) -> None: ...
    def begin_stop(self, *, reason: str, cancel: bool, deadline: float) -> None:
        """Send once under the original monotonic deadline, without awaiting receipt."""
        ...
    def finish_stop(self, *, deadline: float, progress=None) -> None:
        """Consume that stop receipt; timeout retains its owner and original budget."""
        ...
    def cancel(self, reason: str, *, deadline_ms: int) -> None: ...
    def closed(self) -> bool: ...


@runtime_checkable
class ControlTransport(Protocol):
    def request(self, event: WorkerEvent, *, deadline_ms: int) -> ControlReply: ...


@runtime_checkable
class ActionHandle(Protocol):
    @property
    def execution(self):
        """Borrow the same original execution object; this property is read-only."""
        ...
    def advance(self, deadline_ms: int):
        """Pump within a nonnegative integer millisecond deadline and return its status.

        Closed handles start no work. Preserve the original pump exception for
        close to handle through the same execution's cleanup responsibility.
        """
        ...
    def rows(self) -> Iterator[Record]: ...
    def result(self) -> TerminalResult: ...
    def close(self) -> None: ...


@runtime_checkable
class CallableInstance(Protocol):
    def __call__(self, row: object) -> object: ...


@runtime_checkable
class NativeEffectTransport(Protocol):
    def lookup(self, command: EffectCommand) -> EffectReply: ...
    def submit(self, command: EffectCommand) -> EffectReply: ...


@runtime_checkable
class MaterializedHandle(Protocol):
    def num_blocks(self) -> int: ...
    def rows(self) -> Iterator[object]: ...
    def release(self) -> None: ...


@runtime_checkable
class ChannelSet(Protocol):
    def close(self) -> None: ...


@runtime_checkable
class RoutingState(Protocol):
    def next_ordinal(self, channel_id: str) -> int: ...


@runtime_checkable
class SocketConnection(Protocol):
    def send_bytes(self, value: bytes) -> None: ...
    def recv_bytes(self, maxlength: int) -> bytes: ...
    def poll(self, timeout: float) -> bool: ...
    def close(self) -> None: ...


@runtime_checkable
class WorkerControlMailbox(Protocol):
    def request(self, event: WorkerEvent, *, deadline_ms: int) -> ControlReply: ...
    def begin_request(self, event: WorkerEvent, *, wake: Callable[[], None] | None = None) -> bool:
        """Enqueue one bounded asynchronous request; wake its original local pump on completion."""
        ...
    def take_reply(self, operation_id: str) -> ControlReply | None:
        """Consume the original asynchronous reply, or report that it is still outstanding."""
        ...
    def drain(self, *, max_events: int) -> tuple[WorkerEvent, ...]: ...
    def take_transport_acks(self, *, max_bytes: int) -> tuple[dict, ...]: ...
    def deliver(self, reply: ControlReply) -> None: ...
    def close(self) -> None: ...


@runtime_checkable
class ArtifactAuthorityPort(Protocol):
    def reserve(self, operation_id: str, amounts: Mapping[str, int]) -> None: ...
    def artifact(self, command: ArtifactCommand) -> ArtifactReply: ...


@runtime_checkable
class DriverAuthority(Protocol):
    def submit(self, event: WorkerEvent) -> bool: ...
    def reply_waitable(self) -> Socket | None: ...
    def has_pending_replies(self) -> bool: ...
    def poll_replies(self, *, max_replies: int) -> tuple[CompletedControl, ...]: ...
    def acknowledge_reply(self, completed: CompletedControl) -> None: ...
    def close(self, *, deadline_ms: int) -> None: ...


EXECUTION_LIMITS = 'native_execution_limits'
DELIVERY_LIMIT = 'native_delivery_limit'

def execution_ceilings(value):
    """Small declaration borrowed from an old placement, never a new grant."""
    names = {'cpu_millis', 'memory_bytes', 'scratch_bytes', 'inflight_rows',
             'inflight_bytes', 'output_bytes'}
    if value is None:
        return {}
    if not isinstance(value, _RuntimeMapping) or set(value) - names:
        raise DataflowError('INVALID_CONTRACT', 'invalid native execution ceilings')
    result = {key: amount for key, amount in value.items() if amount is not None}
    if any(type(amount) is not int or not 0 < amount < 2**63 for amount in result.values()):
        raise DataflowError('INVALID_CONTRACT', 'native execution ceilings must be bounded positive integers')
    if result.get('cpu_millis', 1000) < 1000:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'native execution requires one whole CPU worker')
    return result

def sealed_execution_ceilings(graph):
    values = [execution_ceilings(node.kernel.configuration.get('arguments', {}).get(EXECUTION_LIMITS))
              for node in graph.nodes if node.kind == 'terminal']
    return {key: min(value[key] for value in values if key in value)
            for key in set().union(*(value.keys() for value in values))}

def validate_native_limits(value):
    _native_limits(value)


def clone_record(record, **changes):
    """Revalidate metadata; unchanged immutable bodies retain their owner.

    Only the original, bounded source-position document is thawed. Its tuples
    are frozen JSON arrays, unlike business payload tuples whose type matters.
    Do not broaden Record's public constructor to accept arbitrary objects.
    """
    if type(record) is not Record:
        raise DataflowError('INVALID_CONTRACT', 'clone_record requires a validated Record')
    if 'source_position' not in changes:
        changes['source_position'] = thaw_json(record.source_position)
    if 'inline' not in changes and record.inline is not None:
        # Validate the new shell through the normal constructor, then retain
        # only this exact Record's already frozen body. No public bypass flag.
        result = replace(record, inline=False, **changes)
        object.__setattr__(result, 'inline', record.inline)
        object.__setattr__(result, '_body_facts', record._body_facts)
        return result
    return replace(record, **changes)


def stage_resident_bytes(assignment):
    """Project the immutable assignment's resident grant; no runtime capability."""
    stages = getattr(assignment, 'stages', ())
    return (sum(max(stage.resident_bytes, stage.profile.requests['memory_bytes'])
                for stage in stages) if stages else None)


def stage_work_buffer_bytes(assignment, *, work=None):
    """Project only the current work's sealed window; never sum allowed stages.

    Multiple allowed templates do not prove a simultaneous physical grant.
    Without a selected work (or one unambiguous stage), the capacity is unknown.
    Actual effective profile/composition admission remains with 07/08/09.
    """
    stages = getattr(assignment, 'stages', ())
    if work is None:
        if len(stages) != 1:
            return None
        stage, = stages
    else:
        if type(work) is not PartitionWork:
            raise _err('Work window projection requires its original logical work')
        matching = tuple(stage for stage in stages if stage.stage_id == work.stage_id
                         and work.partition_id in stage.partitions)
        if len(matching) != 1:
            raise _err('Current work has no unambiguous original stage window')
        stage, = matching
    return stage.work_buffer_bytes


def shared_binding(configuration, occurrence):
    value = configuration.get('shared_actor')
    if value is None:
        return None
    if (not isinstance(value, Mapping) or set(value) != {'owner', 'members', 'state_owner'}
            or not isinstance(value['members'], (tuple, list)) or len(value['members']) < 2
            or any(type(o) is not str for o in value['members'])
            or len(set(value['members'])) != len(value['members'])
            or occurrence not in value['members'] or value['owner'] != value['members'][0]
            or value['state_owner'] != value['members'][-1]):
        raise DataflowError('INVALID_CONTRACT', 'Invalid shared actor occurrence binding')
    return {'owner': value['owner'], 'members': list(value['members']), 'state_owner': value['state_owner']}


def inherits_bound_port(value, port):
    """Require a real base, bypassing virtual registration and metaclass hooks."""
    bases = type.__dict__['__mro__'].__get__(type(value))
    return any(base is port for base in bases)


class PromptJournalPort(ABC):
    """Bound model journal operations; driver still verifies occurrence and lease.

    read_only, limit, max_record_bytes and timeout_s are the original sealed
    finite constraints. Consumers require real inheritance; ABC virtual
    registration does not confer bound-journal eligibility.
    """
    read_only: bool
    limit: int
    max_record_bytes: int
    timeout_s: float

    @abstractmethod
    def lookup(self, request): raise NotImplementedError
    @abstractmethod
    def lookup_with_references(self, request): raise NotImplementedError
    @abstractmethod
    def reserve(self, request): raise NotImplementedError
    @abstractmethod
    def reserve_http_retry(self, request, **kwargs): raise NotImplementedError
    @abstractmethod
    def response(self, request, record): raise NotImplementedError
    @abstractmethod
    def failed(self, request, error, elapsed: float | None = None):
        """Retain actual failure; None means duration was not measured."""
        raise NotImplementedError
    @abstractmethod
    def references(self, request): raise NotImplementedError
    @abstractmethod
    def media_references(self, record, *, register=False): raise NotImplementedError
    @abstractmethod
    def offline_lookup(self, record): raise NotImplementedError
    @abstractmethod
    def close(self): raise NotImplementedError

class PrivatePromptJournalPort(PromptJournalPort):
    """Original private-cache declaration and route, not native paid recovery.

    Reserve/retry preserve the private journal's row scope. Native-only
    operations remain rejected by the actual bound implementation and driver.
    """
    @property
    @abstractmethod
    def declaration(self): raise NotImplementedError
    @property
    @abstractmethod
    def route(self): raise NotImplementedError

BATCH_TARGET_BYTES = 8 * 1024**2
MAX_NATIVE_ROW_BYTES = 128 * 1024**2
PAYLOAD_FIELDS = ('memory_bytes', 'max_rss_bytes', 'max_row_bytes', 'max_batch_bytes', 'batch_rows')


REF_CARRIER = 'stored_typed_row.v1'

MIN_TERMINAL_WORKSPACE = 8192

MIN_TERMINAL_INDEX = 3072  # First block and its first forest root.

# One neutral import surface for planning and execution consumers. The value
# modules below contain no transport service, allocation or runtime authority.
from .transport import PeerControlHost, TransportEndpoint, TransferBlock
from .buffer_layout import BufferBlock, BufferRowRef, describe_buffer_block, restore_buffer_block
