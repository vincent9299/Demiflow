"""Closed v3 wire codec and canonical identity digests (C01; cards C001-C005).

The wire is a closed whitelist of persistent frozen DTOs. Top-level frames are
``{"schema": "demiflow.runtime_wire.v3", "type": <fixed name>, "payload": {...}}``
with explicit closed fields only; unknown versions, unknown fields, runtime
service objects, arbitrary classes, ``__reduce__`` payloads, NaN/Infinity and
bool-as-int are rejected. Depth/byte/element budgets are enforced before the
output is allocated. Identity formulas (IDENTITY.md) live here exactly once:
``compute_graph_digest`` for dag_id and ``compute_physical_digest`` for plan_id.
"""
from __future__ import annotations

from types import MappingProxyType

RECORDS_MEDIA = "application/x-demiflow-records-v3"
MANIFEST_MEDIA = "application/x-demiflow-sink-manifest-v3"
PUBLICATION_MEDIA = "application/x-demiflow-sink-publication-v3"
_MANIFEST_SCHEMA = "demiflow.dataflow_sink_manifest.v3"
_COMBINED_SCHEMA = "demiflow.dataflow_sink_combined.v3"
_PUBLICATION_SCHEMA = "demiflow.dataflow_sink_publication.v3"

from demiflow.execution.contracts.dataflow_errors import DataflowError as _err
_JSON_MEDIA = "application/json"
RUN_STORE_ID = "run"

from demiflow.execution.contracts.recovery_contract import document, identity

import math
from dataclasses import fields, is_dataclass
from typing import Mapping
from demiflow.execution.contracts.dataflow_errors import DataflowError

import dataclasses
import hashlib
import json

import re


from .write_result import WriteResult
from demiflow.resources.contracts import ResourceProfile, ResourceError, _plain_mapping

from .dataflow import CONTROL_INT_MAX
from .dataflow import thaw_json as _thaw_json, AggregateState, ArtifactCommand, ArtifactRef, ArtifactReply, Bounds, CapabilityReport, CompletedControl, ControlReply, CreditLease, CutContribution, CutRequest, DataLocation, DataflowGraph, ProgramLoadFacts, FitJobNode, FitJobStage, ValueEdge, DomainProof, EffectCommand, EffectReply, ExchangeSpec, ExecutionStatus, FiniteScope, GraphEdge, GraphNode, HistoricalBinding, HostDescriptor, InputPort, KernelSpec, NativeJournalCommand, NativeJournalReply, NodeObservation, OperatorDefinition, PhysicalDataflow, ProducerCompletion, ReadyWork, Record, BlockPartition, RecoveryImage, ResidencyPlan, RoutedRecord, RuntimePolicy, ScheduleChoice, SealedExecution, SourceCursor, SourceDefinition, SourcePoll, SourceSnapshot, SourceSplit, StageSpec, TerminalDefinition, TerminalResult, WorkerAssignment, WorkerEvent, WorkerLease, WorkerStep, _artifact_key
from .dataflow import JOURNAL_EVENT_KINDS, NATIVE_JOURNAL_OPERATIONS, WORKER_PROVIDERS, PartitionWork, RECOVERY_IMAGE_SCHEMA, WorkCompletion, canonical_recovery_roots
from .dataflow import WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3, CUT_CONTRIBUTION_SCHEMA_V7, RECOVERY_IMAGE_SCHEMA_V7
from .dataflow import RunResult, _validate_result_write_receipts, WorkChunk, ChunkFrontier, ChunkPolicy, DrainedDomainOutput
from .recovery_contract import RunRef
from .dataflow_errors import DATAFLOW_ERROR_CODES, DataflowError
from .dataflow_kinds import REQUEST_SHARE_EVENTS, EXECUTION_SHARE_EVENTS, CHILD_PROCESS_EVENTS
from .transport import TransportEndpoint, TransferBlock

from .execution_shares import (ExecutionGrant, ExecutionShareRequest, ExecutionShareReturn,
    ExecutionDemand, ExecutionShareReclaim, ExecutionShareWakeup)
from .request_shares import (QuotaGrant, ShareWait, RequestIdentity, RequestShareRequest,
    RequestShareReturn, RequestShareCancel, RequestShareReclaim, RequestShareWakeup, RateLimit, QuotaLimit, QuotaRule,
    RequestResourceDeclaration, RequestPolicyDeclaration, RequestBindings)

WIRE_SCHEMA = "demiflow.runtime_wire.v3"
from .dataflow import WORK_COMPLETION_SCHEMA_V4, WORK_COMPLETION_SCHEMA_V5

_WIRE_VERSIONS = MappingProxyType({f"demiflow.runtime_wire.v{version}": version for version in range(3, 20)})
RUNTIME_WIRE_SCHEMAS = frozenset(_WIRE_VERSIONS)

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_IDENT = re.compile(r"[A-Za-z0-9_.:\-]{1,128}\Z")
_DECIMAL = re.compile(r"[0-9]{1,20}\Z")
_WIRE_MAX_NODES = 65536
_JSON_ESCAPES = re.compile(r'["\\\x00-\x1f]')

_MODES = frozenset({"memory_incremental", "durable_incremental", "finite_sealed"})
_RECOVERIES = frozenset({"checkpoint", "final_commit", "delivery_only", "attempt_only"})
_NODE_KINDS = frozenset({"source", "transform", "relational", "terminal"})
_INPUT_REQUIREMENTS = frozenset({"incremental", "finite_complete"})
_ORDERINGS = frozenset({"none", "source_partition", "key_sequence", "global"})
_KERNEL_STATES = frozenset({"none", "auto_json", "adapter", "nonrecoverable"})
from .operator_execution import HISTORICAL_KERNEL_EFFECTS as _KERNEL_EFFECTS
_RESOURCE_ROLES = frozenset({"cpu", "gpu", "remote_api", "io"})
_REPLAYS = frozenset({"seek", "durable_spool", "attempt_only"})
_ROUTINGS = frozenset({"forward", "hash", "rebalance", "broadcast", "target", "adaptive"})
_DURABILITIES = frozenset({"ephemeral", "durable"})
_EFFECT_KINDS = frozenset({"lookup", "reserve", "mark_sent", "confirm", "unknown", "release_unsent"})
_EFFECT_STATUSES = frozenset({"absent", "reserved", "sent", "confirmed", "unknown", "unsent"})
_EVENT_KINDS = frozenset({
    "operator_checkpoint",
    "ready", "progress", "cut", "effect", "artifact", "artifact_read", "reserve", "read_action",
    "restrict_recovery", "check_grant", "native_request", "failure", "eoi", "closed", "data", "ack", "idle", "terminal", "checkpoint_wait", "checkpoint_pressure", "work_started", "work_finished", "work_released", "work_satisfaction", "work_frontier",
}) | REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS | CHILD_PROCESS_EVENTS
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
_EXECUTION_STATES = frozenset({"preparing", "running", "draining", "succeeded", "failed", "cancelled"})


def _err(message: str) -> DataflowError:
    return DataflowError("INVALID_CONTRACT", message)


def _budget_err(message: str) -> DataflowError:
    return DataflowError("BUDGET_EXCEEDED", message)

# Field specs: (kind, *args). The closed whitelist of persistent wire DTOs.
# In-process declarations/services (ActionRequest, RuntimeServices, DriverServices,
# ProgramDeclaration, CompiledDataflow, NativeOperation, Native*View, LoadedProgram,
# ActionProgram, PlanInputBinding), bytes-bearing EncodedRecord and every Protocol
# are deliberately absent and cannot be encoded.
_S = ("sha256",)
_OS = ("opt_sha256",)
_I = ("ident",)
_OI = ("opt_ident",)
_B = ("bool",)
_OB = ("opt_bool",)
_J = ("json",)
_JM = ("jmap",)
_OJM = ("opt_jmap",)
_R = ("ref",)
_OR = ("opt_ref",)
_RS = ("refs",)
_STRS = ("strs",)
_IM = ("imap",)
_FM = ("fmap",)
_RM = ("refmap",)
_JMM = ("jmapmap",)
_P = ("profile",)
_PS = ("profiles",)


def _i(minimum=0, maximum=None):
    return ("int", minimum, maximum)


def _oi(minimum=0, maximum=None):
    return ("opt_int", minimum, maximum)


def _t(maxlen=256):
    return ("text", maxlen)


def _ot(maxlen=256):
    return ("opt_text", maxlen)


def _e(values):
    return ("enum", values)


def _dto(name):
    return ("dto", name)


def _odto(name):
    return ("opt_dto", name)


def _dtos(name):
    return ("dtos", name)


from .dataflow import Distribution
from .distribution import SCHEMA as DISTRIBUTION_SCHEMA, KINDS as DISTRIBUTION_KINDS, ORDERS as DISTRIBUTION_ORDERS


_SHARE_IDENT = ('share_ident',)
_SHARE_SEQUENCE = ('share_sequence',)
_SHARE_HOLDER = ('share_holder',)
_SHARE_WIRE_TYPES = frozenset(('ExecutionGrant', 'QuotaGrant', 'ShareWait', 'RequestIdentity',
    'ExecutionShareRequest', 'ExecutionShareReturn', 'RequestShareRequest', 'RequestShareReturn', 'RequestShareCancel',
    'ExecutionDemand', 'ExecutionShareReclaim', 'ExecutionShareWakeup', 'RequestShareReclaim', 'RequestShareWakeup', 'RateLimit', 'QuotaLimit', 'QuotaRule',
    'RequestResourceDeclaration', 'RequestPolicyDeclaration', 'RequestBindings'))

_WIRE_TYPES = {
    'RateLimit': (RateLimit, (('starts', _i(1, maximum=CONTROL_INT_MAX)), ('period_s', ('rate_period',)))),
    'QuotaLimit': (QuotaLimit, (('concurrency', _oi(1, maximum=CONTROL_INT_MAX)), ('rate', _odto('RateLimit')))),
    'QuotaRule': (QuotaRule, (('selector', ('share_strmap',)), ('limit', _dto('QuotaLimit')))),
    'RequestResourceDeclaration': (RequestResourceDeclaration, (
        ('kind', _e({'account', 'egress', 'target', 'replica', 'pool'})), ('quota_identity', _t(128)),
        ('limit', _odto('QuotaLimit')), ('credential_ref', ('opt_secret',)),
        ('credential_header', _t(128)), ('credential_prefix', ('blank_text', 128)),
        ('proxy', ('request_proxy',)), ('endpoint', _ot(2048)), ('origins', ('request_origins',)),
        ('egress_identity_kind', _OI), ('members', ('share_idents',)), ('member_kind', _OI),
        ('allowed_pairs', ('share_pairs',)))),
    'RequestPolicyDeclaration': (RequestPolicyDeclaration, (
        ('quotas', ('share_dtomap', 'QuotaRule')), ('accounts', ('share_idents',)),
        ('egresses', ('share_idents',)), ('services', ('share_idents',)),
        ('allowed_pairs', ('share_pairs',)), ('adaptive', ('share_adaptive',)),
        ('scope', ('request_scope',)), ('namespace', _SHARE_IDENT))),
    'RequestBindings': (RequestBindings, (
        ('policies', ('share_dtomap', 'RequestPolicyDeclaration')),
        ('resources', ('share_dtomap', 'RequestResourceDeclaration')),
        ('member_pools', ('share_membership',)))),
    'ExecutionDemand': (ExecutionDemand, (
        ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)), ('declaration_id', _SHARE_IDENT),
        ('revision', _i(1, maximum=CONTROL_INT_MAX)),
        ('reason', _e({'ready', 'input_wait', 'output_blocked', 'share_wait'})),
        ('desired', _i(0, maximum=CONTROL_INT_MAX)))),
    'ExecutionShareReclaim': (ExecutionShareReclaim, (
        ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)), ('grant_id', _SHARE_SEQUENCE),
        ('dimensions', ('share_idents',)), ('control_kind', ('lit', 'execution')))),
    'RequestShareReclaim': (RequestShareReclaim, (
        ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)), ('grant_id', _SHARE_SEQUENCE),
        ('dimensions', ('share_idents',)), ('control_kind', ('lit', 'request')))),
    'ExecutionShareWakeup': (ExecutionShareWakeup, (
        ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)), ('operation_id', _SHARE_SEQUENCE))),
    'RequestShareWakeup': (RequestShareWakeup, (
        ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)), ('operation_id', _SHARE_SEQUENCE))),
    'ExecutionGrant': (ExecutionGrant, (
        ('grant_id', _SHARE_SEQUENCE), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)),
        ('holder', _SHARE_HOLDER), ('declaration_id', _SHARE_IDENT), ('slots', _i(1, maximum=CONTROL_INT_MAX)))),
    'QuotaGrant': (QuotaGrant, (
        ('grant_id', _SHARE_SEQUENCE), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)),
        ('holder', _SHARE_HOLDER), ('sender_id', _SHARE_IDENT), ('quota_key', _SHARE_IDENT),
        ('concurrency', _oi(1, maximum=CONTROL_INT_MAX)), ('rate_shares', _oi(1, maximum=CONTROL_INT_MAX)),
        ('period_s', ('share_period',)))),
    'ShareWait': (ShareWait, (
        ('reason', _e({'capacity', 'cooldown', 'progress_reservation'})),
        ('retry_after_ms', _oi(1, maximum=CONTROL_INT_MAX)))),
    'RequestIdentity': (RequestIdentity, (
        ('policy_ref', _SHARE_IDENT), ('account', ('opt_share_ident',)),
        ('egress', ('opt_share_ident',)), ('target', ('share_target',)),
        ('replica', ('opt_share_ident',)), ('pools', ('share_idents',)))),
    'ExecutionShareRequest': (ExecutionShareRequest, (
        ('declaration_id', _SHARE_IDENT), ('desired', _i(1, maximum=CONTROL_INT_MAX)),
        ('operation_id', _SHARE_SEQUENCE), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)))),
    'ExecutionShareReturn': (ExecutionShareReturn, (
        ('grant_id', _SHARE_SEQUENCE), ('idle_slots', _i(1, maximum=CONTROL_INT_MAX)),
        ('operation_id', _SHARE_SEQUENCE), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)))),
    'RequestShareRequest': (RequestShareRequest, (
        ('sender_id', _SHARE_IDENT), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)),
        ('operation_id', _SHARE_SEQUENCE), ('identity', _dto('RequestIdentity')),
        ('desired_concurrency', _oi(1, maximum=CONTROL_INT_MAX)), ('desired_rate_shares', ('share_imap',)))),
    'RequestShareReturn': (RequestShareReturn, (
        ('sender_id', _SHARE_IDENT), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)),
        ('operation_id', _SHARE_SEQUENCE), ('grant_id', _SHARE_SEQUENCE),
        ('idle_concurrency', _i(0, maximum=CONTROL_INT_MAX)), ('return_rate', _B))),
    'RequestShareCancel': (RequestShareCancel, (
        ('sender_id', _SHARE_IDENT), ('quota_epoch', _i(1, maximum=CONTROL_INT_MAX)),
        ('operation_id', _SHARE_SEQUENCE), ('wait_id', _SHARE_SEQUENCE),
        ('schema', ('lit', 'demiflow.request_share_cancel.v2')))),
    'DrainedDomainOutput': (DrainedDomainOutput, (
        ('schema', ('lit', 'demiflow.drained_domain_output.v1')),
        ('cut_id', _I), ('domain_id', _S), ('sink_id', _I),
        ('start_cursors', ('dtomap', 'SourceCursor')),
        ('end_cursors', ('dtomap', 'SourceCursor')), ('data_ref', _R),
        ('row_count', _i(maximum=CONTROL_INT_MAX)), ('encoded_bytes', _i(maximum=CONTROL_INT_MAX)),
        ('completion', _e({'prefix', 'source_exhausted', 'terminal_satisfied'})),
    )),
    'Distribution': (Distribution, (
        ('schema', ('lit', DISTRIBUTION_SCHEMA)), ('kind', _e(DISTRIBUTION_KINDS)),
        ('partitions', _STRS), ('keys', ('texts', 256)), ('key_encoding_version', _ot()),
        ('partition_function', _ot()), ('order', _e(DISTRIBUTION_ORDERS)), ('boundaries_ref', _OR),
    )),
    "WorkChunk": (WorkChunk, (
        ('schema', ('lit', 'demiflow.work_chunk.v1')), ('domain_id', _S),
        ('split_ordinal', _i(maximum=CONTROL_INT_MAX)), ('chunk_ordinal', _i(maximum=CONTROL_INT_MAX)),
        ('input_ref', ('union', ('ArtifactRef', 'TransferBlock'))),
        ('start_cursor', _dto('SourceCursor')), ('end_cursor', _dto('SourceCursor')),
        ('row_count', _i(maximum=CONTROL_INT_MAX)), ('encoded_bytes', _i(maximum=CONTROL_INT_MAX)), ('last_in_split', _B),
    )),
    "ChunkPolicy": (ChunkPolicy, (
        ('schema', ('lit', 'demiflow.chunk-policy.v1')), ('domain_id', _S),
        ('occurrences', _STRS), ('source_split_ids', _STRS), ('max_rows', _i(1, maximum=CONTROL_INT_MAX)),
        ('max_input_bytes', _i(1, maximum=CONTROL_INT_MAX)), ('max_pending_chunks', _i(1, maximum=CONTROL_INT_MAX)),
        ('handoff_mode', _e({'memory_incremental', 'durable_incremental'})),
        ('max_chunk_resident_bytes', _i(1, maximum=CONTROL_INT_MAX)), ('max_chunk_spill_bytes', _i(maximum=CONTROL_INT_MAX)),
        ('max_chunk_metadata_bytes', _i(1, maximum=CONTROL_INT_MAX)), ('source_cursor_metadata_bytes', _i(1, maximum=CONTROL_INT_MAX)),
        ('source_record_metadata_bytes', _i(1, maximum=CONTROL_INT_MAX)), ('ordered', ('lit', True)),
    )),
    "ChunkFrontier": (ChunkFrontier, (
        ('schema', ('lit', 'demiflow.chunk_frontier.v1')), ('domain_id', _S),
        ('next_split_ordinal', _i(maximum=CONTROL_INT_MAX)), ('next_chunk_ordinal', _i(maximum=CONTROL_INT_MAX)),
        ('source_cursors', _dtos('SourceCursor')), ('ready_work', _dtos('PartitionWork')),
        ('completed', ('unionmap', ('ArtifactRef', 'WorkCompletion'))), ('finished', _B),
        ('building_chunks', _dtos('WorkChunk')), ('head_output_rows', _i(maximum=CONTROL_INT_MAX)),
        ('released_position', ('position',)),
        ('retained_deliveries', ('unionmap', ('ArtifactRef', 'WorkCompletion'))),
    )),
    "TransportEndpoint": (TransportEndpoint, (
        ("allocation_id", _ot()), ("controller_id", _ot()), ("boot_id", _t()),
        ("host_id", _t()), ("process_key", _t()), ("sharing_domain", _ot()),
        ("carriers", _STRS), ("formats", _STRS),
    )),
    "TransferBlock": (TransferBlock, (
        ("schema", ("lit", "demiflow.transfer_block.v1")), ("block_id", _S),
        ("row_count", _i(maximum=CONTROL_INT_MAX)), ("encoded_bytes", _i(maximum=CONTROL_INT_MAX)), ("artifact", _OR), ("peer", _OJM),
    )),
    "ArtifactRef": (ArtifactRef, (
        ("digest", _S), ("size_bytes", _i(maximum=CONTROL_INT_MAX)), ("store_id", _I), ("key", ("key",)), ("media_type", _t()),
    )),
    "Bounds": (Bounds, tuple((name, _i(1, maximum=CONTROL_INT_MAX)) for name in (
        "max_nodes", "max_edges", "max_partitions", "max_depth", "max_control_bytes",
        "max_row_bytes", "max_batch_bytes", "max_resident_bytes", "max_spill_bytes",
        "max_state_bytes", "max_pending_events", "max_open_files", "max_output_rows", "timeout_ms",
    ))),
    "InputPort": (InputPort, (
        ("name", _I), ("requirement", _e(_INPUT_REQUIREMENTS)), ("ordering", _e(_ORDERINGS)), ("schema_ref", _OR),
    )),
    "KernelSpec": (KernelSpec, (
        ("kind", _I), ("implementation_ref", _OR), ("configuration", _JM), ("inputs", _dtos("InputPort")),
        ("state", _e(_KERNEL_STATES)), ("effect", _e(_KERNEL_EFFECTS)), ("resource_role", _e(_RESOURCE_ROLES)),
        ("profile", _P), ("output_bound_bytes", _i(maximum=CONTROL_INT_MAX)), ("mergeable", _B),
    )),
    "GraphNode": (GraphNode, (
        ("occurrence_id", _S), ("semantic_id", _S), ("kind", _e(_NODE_KINDS)), ("kernel", _dto("KernelSpec")),
        ("program_ref", _OR), ("shared_token", ("decimal",)),
    )),
    "GraphEdge": (GraphEdge, (
        ("edge_id", _S), ("producer", _S), ("output_port", _I), ("consumer", _S), ("input_port", _I),
    )),
    "FitJobNode": (FitJobNode, (
        ("occurrence_id", _S), ("semantic_id", _S), ("configuration", _JM), ("program_ref", _OR),
    )),
    "FitJobStage": (FitJobStage, (("stage_id", _I), ("occurrence_id", _S))),
    "ValueEdge": (ValueEdge, (
        ("producer", _I), ("output_port", _I), ("consumer", _I), ("input_port", _I),
        ("kind", _e({"fixed_dataset", "model_manifest"})), ("step", _oi(1, maximum=CONTROL_INT_MAX)),
    )),
    "ProgramLoadFacts": (ProgramLoadFacts, (
        ("schema", ("lit", "demiflow.program_load_facts.v1")), ("manifest_ref", _R),
        ("mode", _e({"pickle", "thread_live"})), ("payload_ref", _OR),
        ("source_refs", ("source_refmap",)), ("shared_owner", _OI), ("decoder_profile", _OI),
        ("retained_bytes", _oi(maximum=CONTROL_INT_MAX)), ("decode_peak_bytes", _oi(maximum=CONTROL_INT_MAX)),
    )),
    "DataflowGraph": (DataflowGraph, (
        ("schema", ("lit", "demiflow.dataflow_graph.v3")), ("action_id", _I), ("dag_id", _S),
        ("nodes", _dtos("GraphNode")), ("edges", _dtos("GraphEdge")), ("terminals", _STRS), ("sources", _STRS),
    )),
    "SourceSnapshot": (SourceSnapshot, (
        ("source_id", _S), ("kind", _I), ("immutable_identity", _JM), ("finite", _B),
        ("replay", _e(_REPLAYS)), ("manifest_ref", _OR),
    )),
    "SourceSplit": (SourceSplit, (
        ("split_id", _S), ("source_id", _S), ("locator", _JM), ("start_cursor", _JM),
        ("estimated_bytes", _oi(maximum=CONTROL_INT_MAX)), ("required_domain", _I),
    )),
    "SourceCursor": (SourceCursor, (
        ("split_id", _S), ("offset", _JM), ("next_sequence", _i(maximum=CONTROL_INT_MAX)), ("end_of_input", _B),
        ("lease_ref", _OR), ("pending_refs", _RS),
    )),
    "BlockPartition": (BlockPartition, (("occurrence_id", _S), ("index", _i(maximum=CONTROL_INT_MAX)), ("count", _i(1, maximum=CONTROL_INT_MAX)))),
    "Record": (Record, (
        ("record_id", _S), ("source_position", _JM), ("payload_ref", _OR), ("inline", ("opt_row",)),
        ("encoded_bytes", _i(maximum=CONTROL_INT_MAX)), ("sequence", _i(maximum=CONTROL_INT_MAX)), ("schema_ref", _OR), ("block_partition", _odto("BlockPartition")),
    )),
    "SourcePoll": (SourcePoll, (
        ("status", _e(_POLL_STATUSES)), ("record", _odto("Record")), ("retry_after_ms", _i(maximum=CONTROL_INT_MAX)),
    )),
    "StageSpec": (StageSpec, (
        ("stage_id", _I), ("occurrences", _STRS), ("partitions", _STRS), ("profile", _P),
        ("replica_min", _i(1, maximum=CONTROL_INT_MAX)), ("replica_target", _i(1, maximum=CONTROL_INT_MAX)), ("replica_max", _i(1, maximum=CONTROL_INT_MAX)),
        ("resident_bytes", _i(maximum=CONTROL_INT_MAX)), ("output_bytes", _i(maximum=CONTROL_INT_MAX)), ("state_bytes", _i(maximum=CONTROL_INT_MAX)), ("kernel_refs", _RS),
        ("kernel_memory_bytes", _OJM),
    )),
    "ExchangeSpec": (ExchangeSpec, (
        ("channel_id", _I), ("edge_id", _S), ("producer_partitions", _STRS), ("consumer_partitions", _STRS),
        ("mode", _e(_MODES)), ("routing", _e(_ROUTINGS)), ("keys", ("texts", 256)), ("scope_id", _OI),
        ("route_epoch", _i(maximum=CONTROL_INT_MAX)), ("credit_rows", _i(1, maximum=CONTROL_INT_MAX)), ("credit_bytes", _i(1, maximum=CONTROL_INT_MAX)), ("storage_bytes", _i(maximum=CONTROL_INT_MAX)),
        ("read_domain", _I), ("reason", _t(1024)),
    )),
    "RuntimePolicy": (RuntimePolicy, (
        ("provider", _e(WORKER_PROVIDERS)), ("durability", _e(_DURABILITIES)), ("default_partitions", _i(1, maximum=CONTROL_INT_MAX)),
        ("max_replicas", _i(1, maximum=CONTROL_INT_MAX)), ("fusion", _B), ("checkpoint_rows", _i(1, maximum=CONTROL_INT_MAX)), ("checkpoint_interval_ms", _i(1, maximum=CONTROL_INT_MAX)),
        ("fairness_quantum_bytes", _i(1, maximum=CONTROL_INT_MAX)), ("control_timeout_ms", _i(1, maximum=CONTROL_INT_MAX)), ("store_id", _I),
        ("required_recovery", _e(_RECOVERIES)),
        ("max_active_workers", _oi(1, maximum=CONTROL_INT_MAX)), ("worker_mode", _ot(16)),
        ("native_limits", _OJM),
    )),
    "ResidencyPlan": (ResidencyPlan, (
        ("simultaneous_groups", ("strs_nested",)), ("control_reserved_bytes", _i(maximum=CONTROL_INT_MAX)),
        ("consumer_reserved_slots", _i(maximum=CONTROL_INT_MAX)), ("required_spill_bytes", _i(maximum=CONTROL_INT_MAX)),
    )),
    "FiniteScope": (FiniteScope, (
        ("scope_id", _I), ("generation", _i(maximum=CONTROL_INT_MAX)), ("membership", _STRS), ("completion_condition", _e(_SCOPE_CONDITIONS)),
    )),
    "PhysicalDataflow": (PhysicalDataflow, (
        ("schema", ("lit", "demiflow.physical_dataflow.v3")), ("dag_id", _S), ("plan_id", _S),
        ("plan_revision", _i(maximum=CONTROL_INT_MAX)), ("stages", _dtos("StageSpec")), ("exchanges", _dtos("ExchangeSpec")),
        ("residency", _dto("ResidencyPlan")), ("scopes", _dtos("FiniteScope")), ("sources", _dtos("SourceSnapshot")),
        ("splits", _dtos("SourceSplit")), ("policy", _dto("RuntimePolicy")), ("bounds", _dto("Bounds")),
        ("recovery", _e(_RECOVERIES)), ("limitations", ("texts", 1024)), ("constants_ref", _R),
    )),
    "SealedExecution": (SealedExecution, (
        ("logical_ref", _R), ("physical_ref", _R), ("programs", _RS), ("code_pin_ref", _R),
        ("identity_bridge_ref", _R), ("source_refs", _RS), ("constants_ref", _R),
    )),
    "ReadyWork": (ReadyWork, (
        ("stage_id", _I), ("partition_id", _I), ("input_refs", _RS), ("resident_bytes", _i(maximum=CONTROL_INT_MAX)), ("operation_id", _S),
    )),
    "WorkerLease": (WorkerLease, (
        ("allocation_id", _I), ("boot_id", _I), ("stage_id", _I), ("partition_ids", _STRS),
        ("host_id", _I), ("endpoint_ref", _t(1024)), ("grant_ref", _R), ("expires_at_ms", _i(maximum=CONTROL_INT_MAX)),
    )),
    "PartitionWork": (PartitionWork, (
        ("schema", ("lit", "demiflow.partition_work.v1")), ("work_id", _S),
        ("stage_id", _I), ("partition_id", _I), ("source_split_ids", _STRS),
        ("input_refs", _RS), ("chunk", ("lit", None)),
    )),
    "WorkCompletion": (WorkCompletion, (
        ("schema", ("lit", "demiflow.work_completion.v1")), ("run_id", _I), ("action_id", _I),
        ("attempt", _i(1, maximum=CONTROL_INT_MAX)), ("fence", _I), ("plan_id", _S), ("plan_revision", _i(maximum=CONTROL_INT_MAX)),
        ("stage_id", _I), ("partition_id", _I), ("work_id", _S), ("participant_id", _I),
        ("allocation_id", _I), ("boot_id", _I), ("assignment_epoch", _i(1, maximum=CONTROL_INT_MAX)),
        ("sources", _dtos("SourceCursor")), ("operator_states", _RM), ("channels", _JMM),
        ("buffers", _RS), ("effects", _RS), ("sinks", _RM),
        ("completion_reason", _e({"source_exhausted", "terminal_satisfied"})), ("chunk", ("lit", None)),
    )),
    "WorkerAssignment": (WorkerAssignment, (
        ("schema", ("lit", "demiflow.dataflow_assignment.v3")), ("run_id", _I), ("action_id", _I),
        ("attempt", _i(maximum=CONTROL_INT_MAX)), ("fence", _I), ("plan_id", _S), ("plan_revision", _i(maximum=CONTROL_INT_MAX)),
        ("lease", _dto("WorkerLease")), ("sealed", _dto("SealedExecution")), ("stages", _dtos("StageSpec")),
        ("inputs", _dtos("ExchangeSpec")), ("outputs", _dtos("ExchangeSpec")), ("source_splits", _dtos("SourceSplit")),
        ("restore_refs", _RS), ("bounds", _dto("Bounds")), ("native_limits", _OJM),
    )),
    "CutRequest": (CutRequest, (
        ("cut_id", _S), ("sequence", _i(maximum=CONTROL_INT_MAX)), ("plan_revision", _i(maximum=CONTROL_INT_MAX)), ("route_epoch", _i(maximum=CONTROL_INT_MAX)),
        ("participants", _STRS), ("final", _B),
    )),
    "CutContribution": (CutContribution, (
        ("cut_id", _S), ("participant_id", _I), ("boot_id", _I), ("sources", _dtos("SourceCursor")),
        ("operator_states", _RM), ("channels", _JMM), ("buffers", _RS), ("effects", _RS),
        ("sinks", _RM), ("final", _B),
    )),
    "RecoveryImage": (RecoveryImage, (
        ("commit_id", _S), ("cut", _dto("CutRequest")), ("contributions", _dtos("CutContribution")),
        ("confirmed_sinks", _RM), ("source_vector", _dtos("SourceCursor")),
    )),
    "EffectCommand": (EffectCommand, (
        ("operation_id", _S), ("kind", _e(_EFFECT_KINDS)), ("effect_id", _I), ("actor_id", _I),
        ("request_digest", _S), ("payload_ref", _OR), ("budget", _IM),
    )),
    "EffectReply": (EffectReply, (
        ("operation_id", _S), ("status", _e(_EFFECT_STATUSES)), ("result_ref", _OR), ("receipt_ref", _OR),
    )),
    "WorkerEvent": (WorkerEvent, (
        ("schema", ("lit", "demiflow.dataflow_event.v3")), ("kind", _e(_EVENT_KINDS)), ("operation_id", _S),
        ("run_id", _I), ("attempt", _i(maximum=CONTROL_INT_MAX)), ("fence", _I), ("allocation_id", _I), ("boot_id", _I),
        ("plan_revision", _i(maximum=CONTROL_INT_MAX)), ("scope_id", _I), ("controller_epoch", _i(maximum=CONTROL_INT_MAX)),
        ("payload_ref", _OR), ("payload", _OJM),
    )),
    "TerminalResult": (TerminalResult, (
        ("kind", _I), ("rows", _oi(maximum=CONTROL_INT_MAX)), ("scalar", _J), ("result_ref", _OR),
        ("write_result", ("opt_writeresult",)), ("complete", _B), ("completion", _e(_COMPLETIONS)),
    )),
    "RunResult": (RunResult, (
        ("schema", ("lit", "demiflow.run_result.v1")), ("run_ref", ("runref",)),
        ("action_id", _I), ("completion", _e(_COMPLETIONS)),
        ("committed_output_rows", _oi(maximum=CONTROL_INT_MAX)), ("write_receipts", _JMM),
    )),
    "CapabilityReport": (CapabilityReport, (
        ("supported", _B), ("reasons", ("texts", 1024)), ("recovery", _e(_RECOVERIES)),
        ("required_domains", _STRS), ("required_profiles", _PS),
    )),
    "HostDescriptor": (HostDescriptor, (
        ("host_id", _I), ("provider", _e(WORKER_PROVIDERS)), ("runtime_revision", _t()),
        ("store_domains", _STRS), ("logical_resources", _FM), ("isolation_capabilities", _STRS),
    )),
    "HistoricalBinding": (HistoricalBinding, (
        ("schema_version", _t()), ("original_plan_ref", _R), ("original_code_pin_ref", _R),
        ("compatible", _B), ("reason", _ot(1024)), ("restore_image", _odto("RecoveryImage")),
    )),
    "OperatorDefinition": (OperatorDefinition, (
        ("kind", _I), ("compiler_symbol", _t()), ("kernel_symbol", _t()), ("inputs", _STRS),
    )),
    "SourceDefinition": (SourceDefinition, (
        ("kind", _I), ("reader_symbol", _t()), ("cursor_fields", _STRS),
    )),
    "TerminalDefinition": (TerminalDefinition, (
        ("kind", _I), ("adapter_symbol", _t()), ("result_kind", _I),
    )),
    "RoutedRecord": (RoutedRecord, (
        ("reader_id", _I), ("delivery_id", _I), ("record", _dto("Record")),
    )),
    "ProducerCompletion": (ProducerCompletion, (
        ("partition_id", _I), ("generation", _i(maximum=CONTROL_INT_MAX)), ("status", _e(_PRODUCER_STATUSES)),
        ("last_sequence", _i(-1, maximum=CONTROL_INT_MAX)), ("manifest_ref", _R),
    )),
    "CreditLease": (CreditLease, (
        ("operation_id", _S), ("channel_id", _I), ("reader_id", _I), ("rows", _i(maximum=CONTROL_INT_MAX)), ("size_bytes", _i(maximum=CONTROL_INT_MAX)),
    )),
    "AggregateState": (AggregateState, (
        ("kind", _I), ("schema_version", _t()), ("state_ref", _R), ("count", _i(maximum=CONTROL_INT_MAX)),
    )),
    "DomainProof": (DomainProof, (
        ("host_id", _I), ("store_id", _I), ("challenge_digest", _S), ("namespace_digest", _S), ("durable", _B),
    )),
    "DataLocation": (DataLocation, (
        ("domain", _I), ("temporary_locator", _ot(1024)), ("durable_ref", _R),
    )),
    "WorkerStep": (WorkerStep, (
        ("processed", _i(maximum=CONTROL_INT_MAX)), ("blocked", _B), ("end_of_input", _B), ("events", _dtos("WorkerEvent")),
    )),
    "ExecutionStatus": (ExecutionStatus, (
        ("state", _e(_EXECUTION_STATES)), ("pending_events", _i(maximum=CONTROL_INT_MAX)), ("confirmed_rows", _i(maximum=CONTROL_INT_MAX)),
    )),
    "NodeObservation": (NodeObservation, (
        ("occurrence_id", _S), ("attempt", _i(maximum=CONTROL_INT_MAX)), ("plan_id", _S), ("observed", _B), ("metrics", _JM),
    )),
    "ScheduleChoice": (ScheduleChoice, (
        ("work", _odto("ReadyWork")), ("retry_after_ms", _i(maximum=CONTROL_INT_MAX)), ("reason", _ot(1024)),
    )),
    "ArtifactCommand": (ArtifactCommand, (
        ("operation_id", _S), ("kind", _e(_ARTIFACT_KINDS)), ("ref", _OR), ("owner", _I), ("size_bytes", _i(maximum=CONTROL_INT_MAX)),
        ("allocation_scope_id", _OS), ("scope_proposal", _OJM), ("transfer_operation_id", _OS), ("checkpoint_id", _OI),
        ("checkpoint_capture_id", _OS),
    )),
    "ArtifactReply": (ArtifactReply, (
        ("operation_id", _S), ("present", _OB), ("charged_bytes", _i(maximum=CONTROL_INT_MAX)),
    )),
    "ControlReply": (ControlReply, (
        ("operation_id", _S), ("status", _e(_REPLY_STATUSES)), ("payload", _OJM),
        ("payload_ref", _OR), ("error_code", ("opt_errorcode",)),
    )),
    "CompletedControl": (CompletedControl, (
        ("allocation_id", _I), ("boot_id", _I), ("reply", _dto("ControlReply")),
    )),
    "NativeJournalCommand": (NativeJournalCommand, (
        ("operation_id", _S), ("operation", _e(NATIVE_JOURNAL_OPERATIONS)), ("action_id", _I), ("node_id", _I),
        ("request_key", _t(512)), ("request_ref", _R), ("value_ref", _OR),
        ("reservation", ("opt_reservation",)), ("options", _JM),
    )),
    "NativeJournalReply": (NativeJournalReply, (
        ("operation_id", _S), ("value", _J), ("value_ref", _OR),
    )),
}


def _is_json(value, depth=0):
    if depth > 32:
        return False
    if value is None or type(value) in (bool, int, str):
        return True
    if type(value) is float:
        return math.isfinite(value)
    if type(value) is dict:
        return all(type(k) is str and _is_json(v, depth + 1) for k, v in value.items())
    if type(value) is list:
        return all(_is_json(v, depth + 1) for v in value)
    return False


def _check_ident(value, label):
    if type(value) is not str or _IDENT.fullmatch(value) is None:
        raise _err(label + " must be a bounded identifier")


def _check_sha(value, label):
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise _err(label + " must be lowercase sha256 hex")


def _check_text(value, label, maxlen):
    if type(value) is not str or not 1 <= len(value) <= maxlen:
        raise _err(label + " must be a bounded nonempty string")


def _check_int(value, label, minimum, maximum=CONTROL_INT_MAX):
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        raise _err(label + " must be an integer >= " + str(minimum))


def _validate_field(value, spec, label, *, wire_schema=None, _history=False):
    kind = spec[0]
    if kind == 'source_usage':
        from .execution_shares import _validate_source_window_usage
        _validate_source_window_usage(value)
        return
    if kind == 'union':
        if (type(value) is not dict or set(value) != {'type', 'payload'}
                or type(value['type']) is not str or value['type'] not in spec[1]):
            raise _err(label + ' requires a closed tagged DTO union')
        _validate_payload(value['payload'], value['type'], wire_schema=wire_schema, _history=_history)
        return
    if kind == 'unions':
        _validate_list(value, label, lambda v, l: _validate_field(v, ('union', spec[1]), l, wire_schema=wire_schema, _history=_history))
        return
    if kind == 'unionmap':
        _validate_map(value, label, lambda v, l: _validate_field(v, ('union', spec[1]), l, wire_schema=wire_schema, _history=_history))
        return
    if kind == 'position':
        if type(value) is not list or len(value) != 2:
            raise _err(label + ' requires an original source position pair')
        for item in value:
            _check_int(item, label, 0)
        return
    if kind == 'chunkchannels':
        if type(value) is not dict:
            raise _err(label + ' requires typed chunk output channels')
        for key, item in value.items():
            _check_ident(key, label + ' key')
            _validate_closed_fields(item, _CHUNK_CHANNEL_FIELDS, label, wire_schema=wire_schema, _history=_history)
        return
    if kind == 'dtomap':
        if type(value) is not dict:
            raise _err(label + ' must be a typed mapping')
        for key, item in value.items():
            _check_ident(key, label + ' key')
            _validate_payload(item, spec[1], wire_schema=wire_schema, _history=_history)
        return
    if kind in ('rate_period', 'opt_secret', 'blank_text', 'request_proxy', 'request_origins',
                'share_pairs', 'share_adaptive', 'request_scope', 'share_strmap', 'share_dtomap', 'share_membership'):
        _validate_request_field(value, spec, label, wire_schema=wire_schema, _history=_history)
        return
    if kind in ('share_ident', 'opt_share_ident', 'share_sequence', 'share_holder',
                'share_period', 'share_target', 'share_idents', 'share_imap'):
        from .request_shares import _identifier, _period, request_operation_sequence, request_origin
        if kind == 'share_ident' or kind == 'opt_share_ident' and value is not None:
            _identifier(value)
        elif kind == 'share_sequence':
            request_operation_sequence(value)
        elif kind == 'share_holder':
            if type(value) is not list or len(value) != 2:
                raise _err(label + ' requires allocation and boot')
            for item in value:
                _identifier(item)
        elif kind == 'share_period' and value is not None:
            _period(value)
        elif kind == 'share_target':
            if type(value) is str and '://' in value:
                request_origin(value)
            else:
                _identifier(value)
        elif kind == 'share_idents':
            _validate_list(value, label, lambda item, _: _identifier(item))
            if len(set(value)) != len(value):
                raise _err(label + ' contains duplicate members')
        elif kind == 'share_imap':
            if type(value) is not dict:
                raise _err(label + ' must be an object')
            for key, item in value.items():
                _identifier(key)
                _check_int(item, label, 1)
        return
    if kind == "sha256":
        _check_sha(value, label)
    elif kind == "opt_sha256":
        if value is not None:
            _check_sha(value, label)
    elif kind == "ident":
        _check_ident(value, label)
    elif kind == "opt_ident":
        if value is not None:
            _check_ident(value, label)
    elif kind == "text":
        _check_text(value, label, spec[1])
    elif kind == "opt_text":
        if value is not None:
            _check_text(value, label, spec[1])
    elif kind == "int":
        _check_int(value, label, spec[1], spec[2])
    elif kind == "opt_int":
        if value is not None:
            _check_int(value, label, spec[1], spec[2])
    elif kind == "bool":
        if type(value) is not bool:
            raise _err(label + " must be a bool")
    elif kind == "opt_bool":
        if value is not None and type(value) is not bool:
            raise _err(label + " must be a bool or null")
    elif kind == "enum":
        if type(value) is not str or value not in spec[1]:
            raise _err(label + " must be one of " + ",".join(sorted(spec[1])))
    elif kind == "lit":
        if type(value) is not type(spec[1]) or value != spec[1]:
            raise _err(label + " must equal " + repr(spec[1]))
    elif kind == "decimal":
        if type(value) is not str or _DECIMAL.fullmatch(value) is None:
            raise _err(label + " must be a decimal index string")
    elif kind == "key":
        _artifact_key(value, label)
    elif kind == "json":
        if not _is_json(value):
            raise _err(label + " must be finite Json")
    elif kind == "jmap":
        _validate_jmap(value, label)
    elif kind == "opt_jmap":
        if value is not None:
            _validate_jmap(value, label)
    elif kind == "opt_errorcode":
        if value is not None and (type(value) is not str or value not in DATAFLOW_ERROR_CODES):
            raise _err(label + " must be a closed dataflow error code")
    elif kind in ("ref", "opt_ref"):
        if value is None and kind == "opt_ref":
            return
        _validate_payload(value, "ArtifactRef", wire_schema=wire_schema, _history=_history)
    elif kind == "refs":
        _validate_list(value, label, lambda v, l: _validate_payload(v, "ArtifactRef", wire_schema=wire_schema, _history=_history))
    elif kind == "dto":
        _validate_payload(value, spec[1], wire_schema=wire_schema, _history=_history)
    elif kind == "opt_dto":
        if value is not None:
            _validate_payload(value, spec[1], wire_schema=wire_schema, _history=_history)
    elif kind == "dtos":
        _validate_list(value, label, lambda v, l: _validate_payload(v, spec[1], wire_schema=wire_schema, _history=_history))
    elif kind == "strs":
        _validate_list(value, label, lambda v, l: _check_ident(v, l))
    elif kind == "strs_nested":
        _validate_list(value, label, lambda v, l: _validate_list(v, l, lambda x, lx: _check_ident(x, lx)))
    elif kind == "texts":
        _validate_list(value, label, lambda v, l: _check_text(v, l, spec[1]))
    elif kind == "imap":
        _validate_map(value, label, lambda v, l: _check_int(v, l, 0))
    elif kind == "fmap":
        _validate_map(value, label, _check_finite_nonneg)
    elif kind == "source_refmap":
        if type(value) is not dict:
            raise _err(label + " must be an original source mapping")
        for key, ref in value.items():
            _check_text(key, label + " source name", 4096)
            if not key: raise _err("Empty source name")
            _validate_payload(ref, "ArtifactRef", wire_schema=wire_schema)
    elif kind in ("refmap", "source_refmap"):
        _validate_map(value, label, lambda v, l: _validate_payload(v, "ArtifactRef", wire_schema=wire_schema, _history=_history))
    elif kind == "jmapmap":
        _validate_map(value, label, _validate_jmap)
    elif kind == "runref":
        if type(value) is not dict or set(value) != {"directory", "run_id"}:
            raise _err(label + " must contain only directory and run_id")
        _check_text(value["directory"], label + ".directory", 4096)
        _check_ident(value["run_id"], label + ".run_id")
    elif kind == "profile":
        _validate_profile(value, label)
    elif kind == "profiles":
        _validate_list(value, label, _validate_profile)
    elif kind == "opt_writeresult":
        if value is not None:
            _validate_writeresult(value, label)
    elif kind == "opt_row":
        if value is not None:
            _validate_jmap(value, label)
    elif kind == "opt_reservation":
        if value is not None:
            _validate_reservation(value, label)
    else:
        raise _err("unknown wire field kind " + kind)


def _validate_request_field(value, spec, label, *, wire_schema=None, _history=False):
    from .request_shares import _identifier, _period, _finite_number, _validate_proxy, request_origin
    kind = spec[0]
    if kind == 'rate_period':
        _period(value)
    elif kind == 'opt_secret':
        if value is not None and (type(value) is not dict or set(value) != {'secret_env'}
                or type(value['secret_env']) is not str
                or re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', value['secret_env']) is None):
            raise _err(label + ' requires an explicit environment secret reference')
    elif kind == 'blank_text':
        if type(value) is not str or len(value) > spec[1]:
            raise _err(label + ' requires bounded text')
    elif kind == 'request_proxy':
        if value is not None:
            if type(value) is dict:
                _validate_request_field(value, ('opt_secret',), label)
            else:
                _validate_proxy(value)
    elif kind == 'request_origins':
        _validate_list(value, label, lambda item, _: request_origin(item))
        origins = {request_origin(item) for item in value}
        if len(origins) != len(value):
            raise _err(label + ' contains duplicate origins')
    elif kind == 'share_pairs':
        if value is not None:
            _validate_list(value, label, lambda item, name: _validate_field(item, _SHARE_HOLDER, name))
            if len({tuple(item) for item in value}) != len(value):
                raise _err(label + ' contains duplicate pairs')
    elif kind == 'request_scope':
        if value == 'shared':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Request quotas support only run authority')
        if type(value) is not str or value != 'run':
            raise _err(label + ' requires run scope')
    elif kind in ('share_adaptive', 'share_strmap', 'share_dtomap', 'share_membership'):
        if kind == 'share_adaptive' and value is None:
            return
        if type(value) is not dict:
            raise _err(label + ' must be an object')
        for key, item in value.items():
            _identifier(key)
            if kind == 'share_adaptive':
                _finite_number(item)
            elif kind == 'share_strmap':
                _identifier(item)
            elif kind == 'share_membership':
                _validate_field(item, ('share_idents',), label)
            else:
                _validate_payload(item, spec[1], wire_schema=wire_schema, _history=_history)


def _validate_list(value, label, check):
    if type(value) is not list:
        raise _err(label + " must be a list")
    for index, item in enumerate(value):
        check(item, label + "[" + str(index) + "]")


def _validate_map(value, label, check):
    if type(value) is not dict:
        raise _err(label + " must be an object")
    for key, item in value.items():
        _check_ident(key, label + " key")
        check(item, label + "." + key)


def _validate_jmap(value, label):
    if type(value) is not dict:
        raise _err(label + " must be an object")
    for key, item in value.items():
        if type(key) is not str or not 1 <= len(key) <= 256:
            raise _err(label + " keys must be bounded strings")
        if not _is_json(item):
            raise _err(label + "." + key + " must be finite Json")


def _check_finite_nonneg(value, label):
    try:
        valid = type(value) in (int, float) and math.isfinite(value) and value >= 0
    except OverflowError:
        valid = False
    if not valid:
        raise _err(label + " must be a finite nonnegative number")


def _validate_profile(value, label):
    if type(value) is not dict or not {"requests"} <= set(value) or set(value) - {"requests", "limits", "requirements"}:
        raise _err(label + " must be a closed ResourceProfile object")
    from demiflow.resources.contracts import ResourceError, _validate_requests, _measure_document as resource_size
    try:
        _validate_requests(value["requests"], label + ".requests")
        if value.get("limits") is not None:
            _validate_requests(value["limits"], label + ".limits")
        if value.get("requirements") is not None:
            resource_size(value["requirements"], 4096)
        resource_size(value)
    except ResourceError as error:
        raise _err(label + " has invalid resource declarations: " + error.reason) from error


def _validate_writeresult(value, label):
    keys = {"written_rows", "failed_rows", "blocks_written", "target", "metadata"}
    if type(value) is not dict or set(value) != keys:
        raise _err(label + " must be a closed WriteResult object")
    for name in ("written_rows", "failed_rows", "blocks_written"):
        if value[name] is not None:
            _check_int(value[name], label + "." + name, 0)
    _check_text(value["target"], label + ".target", 4096)
    if not _is_json(value["metadata"]):
        raise _err(label + ".metadata must be finite Json")


def _validate_reservation(value, label):
    if type(value) is not list or len(value) != 2:
        raise _err(label + " must be an [id, charges] pair")
    _check_ident(value[0], label + " id")
    charges = value[1]
    if type(charges) is not dict:
        raise _err(label + " charges must be an object")
    for key, amount in charges.items():
        _check_ident(key, label + " charge key")
        if type(amount) is not list or len(amount) != 2:
            raise _err(label + " charge must be an [amount, limit] pair")
        _check_int(amount[0], label + " amount", 0)
        _check_int(amount[1], label + " limit", 0)


_V4_FIELDS = {
    "DataflowGraph": ("demiflow.dataflow_graph.v4", (("jobs", _dtos("FitJobNode")), ("value_edges", _dtos("ValueEdge")))),
    "PhysicalDataflow": ("demiflow.physical_dataflow.v4", (("jobs", _dtos("FitJobStage")), ("value_edges", _dtos("ValueEdge")))),
    "WorkerAssignment": ("demiflow.dataflow_assignment.v4", (("model_bindings", _JM),)),
    "WorkerEvent": ("demiflow.dataflow_event.v4", (("work_id", _S), ("assignment_epoch", _i(1, maximum=CONTROL_INT_MAX)))),
    "RecoveryImage": (None, (("model_bindings", _JM),)),
}


_CHUNK_CHANNEL_FIELDS = (
    ('kind', ('lit', 'chunk_output')),
    ('root_ref', ('union', ('ArtifactRef', 'TransferBlock'))),
    ('rows', _i(maximum=CONTROL_INT_MAX)), ('encoded_bytes', _i(maximum=CONTROL_INT_MAX)), ('domain_id', _S),
    ('split_ordinal', _i(maximum=CONTROL_INT_MAX)), ('chunk_ordinal', _i(maximum=CONTROL_INT_MAX)),
)


def _validate_closed_fields(payload, fields, label, *, wire_schema=None, _history=False):
    if type(payload) is not dict or set(payload) != {name for name, _ in fields}:
        raise _err(label + ' key set is not closed')
    for name, spec in fields:
        _validate_field(payload[name], spec, label + '.' + name, wire_schema=wire_schema, _history=_history)


_HISTORY_PHYSICAL_TYPES = frozenset({
    'PhysicalDataflow', 'ArtifactRef', 'Bounds', 'StageSpec', 'ExchangeSpec',
    'ResidencyPlan', 'FiniteScope', 'SourceSnapshot', 'SourceSplit',
    'RuntimePolicy', 'FitJobStage', 'ValueEdge',
})


def _wire_fields(type_name, payload, *, wire_schema=None, _history=False):
    original = _WIRE_TYPES[type_name][1]
    if wire_schema is not None and (type(wire_schema) is not str or wire_schema not in _WIRE_VERSIONS):
        raise _err("Unsupported runtime wire version")
    if _history:
        if wire_schema not in (WIRE_SCHEMA, 'demiflow.runtime_wire.v4') or type_name not in _HISTORY_PHYSICAL_TYPES:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Unsupported physical history type/version')
        if type_name == 'PhysicalDataflow' and wire_schema == 'demiflow.runtime_wire.v4':
            schema, extra = _V4_FIELDS[type_name]
            return (('schema', ('lit', schema)), *original[1:], *extra)
        return original
    if type_name == 'DataflowGraph' and payload.get('schema') == 'demiflow.dataflow_graph.v5':
        return (('schema', ('lit', payload['schema'])), *original[1:],
                *_V4_FIELDS['DataflowGraph'][1], ('program_loads', ('dtomap', 'ProgramLoadFacts')))
    if type_name == 'ArtifactCommand' and payload.get('operator_delivery_id') is not None:
        base = {key: value for key, value in payload.items() if key != 'operator_delivery_id'}
        return (*_wire_fields(type_name, base, wire_schema=wire_schema), ('operator_delivery_id', _S))
    if type_name == 'ArtifactCommand' and payload.get('operator_candidate_id') is not None:
        base = {key: value for key, value in payload.items() if key != 'operator_candidate_id'}
        return (*_wire_fields(type_name, base, wire_schema=wire_schema), ('operator_candidate_id', _S))
    if type_name=='ArtifactCommand' and payload.get('kernel_scope') is not None:
        return (*original,('kernel_scope',_JM))
    if type_name == 'PhysicalDataflow' and payload.get('operator_checkpoint') is not None:
        base = {key: value for key, value in payload.items() if key != 'operator_checkpoint'}
        return (*_wire_fields(type_name, base, wire_schema=wire_schema), ('operator_checkpoint', _JM))
    if type_name=='PhysicalDataflow' and payload.get('schema')=='demiflow.physical_dataflow.v9':
        base={k:v for k,v in payload.items() if k!='control_layout'}
        base['schema']='demiflow.physical_dataflow.v8'
        fields=_wire_fields(type_name,base,wire_schema=wire_schema)
        return tuple((name,('lit',payload['schema']) if name=='schema' else spec) for name,spec in fields)+(('control_layout',_JM),)
    if type_name=='WorkCompletion' and payload.get('schema') in (WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
        base={k:v for k,v in payload.items() if k!='work_satisfactions'}
        base['schema']=WORK_COMPLETION_SCHEMA_V3
        if base.get('work_satisfaction') is not None:
            raise _err('New completion cannot carry a historical single fact')
        fields=_wire_fields(type_name,base,wire_schema=wire_schema)
        return tuple((name,('lit',payload['schema']) if name=='schema' else spec) for name,spec in fields)+(('work_satisfactions',_J),)
    extension = {'PhysicalDataflow': 'physical_compositions', 'WorkerAssignment': 'physical_binding',
                 'WorkCompletion': 'work_satisfaction'}.get(type_name)
    if extension is not None and payload.get(extension) is not None:
        fields = _wire_fields(type_name, {key: value for key,value in payload.items() if key != extension},
                              wire_schema=wire_schema)
        return (*fields, (extension, _JM))
    if type_name in ('PhysicalDataflow', 'WorkerAssignment') and payload.get('native_call_schema') is not None:
        from .dataflow_kinds import NATIVE_WORK_SCOPE_SCHEMA
        if type_name == 'PhysicalDataflow' and payload.get('schema') in ('demiflow.physical_dataflow.v3', 'demiflow.physical_dataflow.v4'):
            raise _err('Historical physical format cannot acquire new native identity')
        fields = _wire_fields(type_name, {key: value for key, value in payload.items() if key != 'native_call_schema'}, wire_schema=wire_schema)
        return (*fields, ('native_call_schema', ('lit', NATIVE_WORK_SCOPE_SCHEMA)))
    if type_name == 'WorkerAssignment' and payload.get('restore_index') is not None:
        fields = _wire_fields(type_name, {key: value for key, value in payload.items() if key != 'restore_index'}, wire_schema=wire_schema)
        return (*fields, ('restore_index', _JM))
    if type_name == 'DrainedDomainOutput' and payload.get('schema') == 'demiflow.drained_domain_output.v2':
        return (('schema', ('lit', 'demiflow.drained_domain_output.v2')), *original[1:], ('terminal_prefix', _OJM))
    if type_name in ('RequestShareRequest', 'RequestShareWakeup') and payload.get('schema') is not None:
        suffix = 'request' if type_name == 'RequestShareRequest' else 'wakeup'
        return (*original, ('wait_id', _SHARE_SEQUENCE),
                ('schema', ('lit', 'demiflow.request_share_' + suffix + '.v2')))
    if type_name == 'StageSpec':
        fields = original
        if payload.get('output_distributions') is not None:
            fields = (*fields, ('instance_resident_bytes', _i(maximum=CONTROL_INT_MAX)),
                      ('work_buffer_bytes', _i(maximum=CONTROL_INT_MAX)),
                      ('output_distributions', ('dtomap', 'Distribution')))
        if payload.get('kernel_spill_bytes') is not None:
            fields = (*fields, ('kernel_spill_bytes', _JM))
        return fields
    if type_name == 'ResidencyPlan':
        fields = original
        if payload.get('execution_progress') or payload.get('execution_group_progress'):
            fields = (*fields, ('execution_progress', _JMM), ('execution_group_progress', _JMM))
        if payload.get('checkpoint_workspace_bytes') is not None:
            fields = (*fields, ('checkpoint_workspace_bytes', _i(maximum=CONTROL_INT_MAX)))
        return fields
    if type_name == 'ExchangeSpec' and payload.get('distribution') is not None:
        return (*original, ('distribution', _dto('Distribution')),
                ('transport_requirement', _e({'any', 'same_process', 'same_host_shared'})),
                *((('chunk_domain_id', _S),) if payload.get('chunk_domain_id') is not None else ()))
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v5':
        from .chunk_control import CHUNK_EVENT_KINDS
        return tuple((name, ('lit', 'demiflow.dataflow_event.v5') if name == 'schema'
                      else _e(CHUNK_EVENT_KINDS) if name == 'kind' else spec)
                     for name, spec in original) + (('work_id', _S), ('assignment_epoch', _i(1, maximum=CONTROL_INT_MAX)))
    if type_name == 'WorkerEvent' and payload.get('schema') in ('demiflow.dataflow_event.v6', 'demiflow.dataflow_event.v7', 'demiflow.dataflow_event.v8'):
        kind = 'checkpoint_captured' if payload['schema'] in ('demiflow.dataflow_event.v7', 'demiflow.dataflow_event.v8') else 'checkpoint_completed'
        return tuple((name, ('lit', payload['schema']) if name == 'schema'
                      else ('lit', kind) if name == 'kind' else spec)
                     for name, spec in original) + (('work_id', _S), ('assignment_epoch', _i(1, maximum=CONTROL_INT_MAX)))
    if type_name == 'HostDescriptor':
        domains = ((('source_domains', _STRS), ('online_reclamation_domains', _STRS))
                   if 'source_domains' in payload or 'online_reclamation_domains' in payload else ())
        shared = (('shared_memory', _B),) if 'shared_memory' in payload else ()
        return (*original, *domains, *shared, *(((('browser_network', ('lit','isolated_http_v1')),)) if payload.get('browser_network') is not None else ()))
    if type_name == 'DomainProof' and any(key in payload for key in (
            'online_reclamation', 'reclamation_protocol', 'root_identity', 'capability_digest')):
        return (*original, ('online_reclamation', _B), ('reclamation_protocol', _OI),
                ('root_identity', _OJM), ('capability_digest', _OS))
    if type_name == 'ExchangeSpec' and 'chunk_domain_id' in payload:
        return (*original, ('chunk_domain_id', _S))
    if type_name == 'WorkCompletion' and payload.get('schema') in (WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3):
        current = payload['schema'] == WORK_COMPLETION_SCHEMA_V3
        chunk = payload.get('chunk') is not None
        fields = (('schema', ('lit', payload['schema'])), *original[1:])
        if chunk:
            overrides = {'chunk': _dto('WorkChunk'), 'channels': ('chunkchannels',),
                         'completion_reason': _e({'chunk_exhausted', 'terminal_satisfied'})}
            fields = tuple((name, overrides.get(name, spec)) for name, spec in fields)
        return (*fields, ('boundary_ref', ('lit', None) if current and chunk else _R),
                *((('source_window_usage', ('source_usage',)),) if current else ()),
                *((('terminal_stop_digest', _S),) if payload.get('terminal_stop_digest') is not None else ()))
    if type_name in ('PartitionWork', 'WorkCompletion') and payload.get('chunk') is not None:
        overrides = {'chunk': _dto('WorkChunk')}
        if type_name == 'PartitionWork':
            overrides['input_refs'] = ('unions', ('ArtifactRef', 'TransferBlock'))
        if type_name == 'WorkCompletion':
            overrides.update(channels=('chunkchannels',), completion_reason=_e({'chunk_exhausted', 'terminal_satisfied'}))
        return tuple((name, overrides.get(name, spec)) for name, spec in original)
    if type_name == "TerminalResult" and "write_receipts" in payload:
        from .dataflow import _ACTION_KINDS
        return tuple((name, _e(_ACTION_KINDS) if name == 'kind' else spec)
                     for name, spec in original) + (("write_receipts", _JMM),)
    if type_name == 'WorkerAssignment' and payload.get('schema') in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
        fields = (('schema', ('lit', payload['schema'])), *original[1:],
                ('model_bindings', _OJM), ('exchange_shared_min_bytes', _i(1, maximum=CONTROL_INT_MAX)), ('chunk_policies', ('dtomap', 'ChunkPolicy') if payload['schema'] in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') else _OJM))
        return fields + ((('diagnostics', _J), ('diagnostic_buffer_bytes', _i(maximum=CONTROL_INT_MAX)))
                         if payload['schema'] in ('demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') else ()) + (
                             (('capture_cohort', _STRS),) if payload['schema'] in ('demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') else ()) + (
                             (('track_input_progress', _B),) if payload['schema'] in ('demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') else ()) + (
                             (('request_bindings', _dto('RequestBindings')),) if payload['schema'] == 'demiflow.dataflow_assignment.v10' else ())
    if type_name == 'PhysicalDataflow' and payload.get('schema') in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9'):
        fields = (('schema', ('lit', payload['schema'])), *original[1:],
                  ('jobs', _dtos('FitJobStage')), ('value_edges', _dtos('ValueEdge')),
                  ('chunk_policies', ('dtomap', 'ChunkPolicy') if payload['schema'] in ('demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9') else _JM))
        return fields + ((('checkpoint_storage_bytes', _oi(1, maximum=CONTROL_INT_MAX)),) if payload['schema'] == 'demiflow.physical_dataflow.v8' else ()) + ((('checkpoint_storage_bytes', _i(1, maximum=CONTROL_INT_MAX)),) if payload['schema'] in ('demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7') else ())
    if type_name == 'ReadyWork' and 'work' in payload:
        if payload['work'] is None:
            return (("work", ("lit", None)), *original)
        return (("work", _dto('PartitionWork')), ("resident_bytes", _i(maximum=CONTROL_INT_MAX)))
    if type_name == "NativeJournalCommand" and (type(payload.get("operation")) is str
            and payload["operation"] in {"resource_budget", "optional_document", "external_content_binding"}
            or payload.get('reservation') is not None):
        return tuple((name, ("lit", None) if name == "request_ref" else spec) for name, spec in original)
    from .chunk_checkpoint import CUT_SCHEMA, CONTRIBUTION_SCHEMA, IMAGE_SCHEMA
    if type_name == 'CutRequest' and payload.get('schema') == CUT_SCHEMA:
        return (("schema", ("lit", CUT_SCHEMA)), *original,
                ("work_assignments", _JM), ("work_specs", ('dtomap', 'PartitionWork')),
                ("chunk_frontiers", ('dtomap', 'ChunkFrontier')),
                ("handoff_completions", ('unionmap', ('ArtifactRef', 'WorkCompletion'))))
    if type_name == 'CutContribution' and payload.get('schema') == CONTRIBUTION_SCHEMA:
        return (("schema", ("lit", CONTRIBUTION_SCHEMA)), *original,
                ("work_id", _S), ("allocation_id", _I), ("assignment_epoch", _i(1, maximum=CONTROL_INT_MAX)),
                ("chunk", _odto('WorkChunk')), ("completion_ref", _OR), ("local_boundary_ref", _OR))
    if type_name == 'RecoveryImage' and payload.get('schema') == IMAGE_SCHEMA:
        return (("schema", ("lit", IMAGE_SCHEMA)), *original,
                ("completed_work", _RM), ("chunk_frontiers", ('dtomap', 'ChunkFrontier')),
                ("resume_work_ids", _STRS), ("material_roots", _RS), ("evidence_refs", _RS),
                ("drained_outputs", _dtos('DrainedDomainOutput')), ("model_bindings", _OJM))
    work_schema = {'CutRequest': 'demiflow.dataflow_cut_request.v4',
                   'CutContribution': 'demiflow.dataflow_cut_contribution.v4'}.get(type_name)
    if type_name == 'CutContribution' and payload.get('schema') in ('demiflow.dataflow_cut_contribution.v5', CUT_CONTRIBUTION_SCHEMA_V7):
        work_schema = payload['schema']
    if work_schema is not None and payload.get('schema') == work_schema:
        extra = (("work_assignments", _JM), ("work_specs", ("dtomap", "PartitionWork")),
                 ("chunk_frontiers", _JM), ("handoff_completions", _RM)) if type_name == 'CutRequest' else (
                 ("work_id", _S), ("allocation_id", _I), ("assignment_epoch", _i(1, maximum=CONTROL_INT_MAX)),
                 ("chunk", ("lit", None)), ("completion_ref", _R if work_schema == CUT_CONTRIBUTION_SCHEMA_V7 else _OR))
        if work_schema in ('demiflow.dataflow_cut_contribution.v5', CUT_CONTRIBUTION_SCHEMA_V7):
            extra += (("local_boundary_ref", _R),)
        return (("schema", ("lit", work_schema)), *original, *extra)
    if type_name == 'RecoveryImage' and payload.get('schema') in (RECOVERY_IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7):
        return (("schema", ("lit", payload['schema'])), *original,
                ("completed_work", _RM), ("chunk_frontiers", _JM), ("resume_work_ids", _STRS),
                ("material_roots", _RS), ("evidence_refs", _RS), ("drained_outputs", _STRS),
                ("model_bindings", _OJM))
    variant = _V4_FIELDS.get(type_name)
    if variant is None:
        return original
    schema, extra = variant
    if schema is None:
        return original + extra if payload.get("model_bindings") is not None else original
    if payload.get("schema") != schema:
        return original
    return (("schema", ("lit", schema)), *original[1:], *extra)


def _source_window_completions(type_name, payload, _state=None):
    """Visit only the declared completion roles, never JSON lookalikes.

    This fixed carrier graph has no recursion through user metadata. Map size
    is bounded before iteration, including during frame-version selection.
    """
    if type(payload) is not dict:
        return
    if _state is None:
        _state = [0]
    if type_name == 'WorkCompletion':
        yield payload
        return
    def members(value):
        if type(value) is not dict:
            return ()
        _state[0] += len(value)
        if _state[0] > _WIRE_MAX_NODES:
            raise _budget_err('Completion members exceed the original node bound')
        return value.values()
    outputs = ((payload,) if type_name == 'DrainedDomainOutput' else
               payload.get('drained_outputs', ()) if type_name == 'RecoveryImage' else ())
    for output in outputs:
        prefix = output.get('terminal_prefix')
        if type(prefix) is dict and prefix.get('schema') == 'demiflow.terminal_prefix.v2':
            for proof in members(prefix.get('member_proofs')):
                frame = proof.get('completion')
                if type(frame) is dict and frame.get('type') == 'WorkCompletion':
                    yield from _source_window_completions('WorkCompletion', frame.get('payload'), _state)
    if (type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v5'
            and payload.get('kind') == 'work_finished' and type(payload.get('payload')) is dict):
        frame = payload['payload'].get('completion_wire')
        if type(frame) is dict and frame.get('type') == 'WorkCompletion':
            yield from _source_window_completions('WorkCompletion', frame.get('payload'), _state)
    if type_name == 'RecoveryImage':
        yield from _source_window_completions('CutRequest', payload.get('cut'), _state)
    if type_name in ('RecoveryImage', 'CutRequest'):
        for frontier in members(payload.get('chunk_frontiers')):
            yield from _source_window_completions('ChunkFrontier', frontier, _state)
    roles = (('completed', 'retained_deliveries') if type_name == 'ChunkFrontier'
             else ('handoff_completions',) if type_name == 'CutRequest' else ())
    for role in roles:
        for union in members(payload.get(role)):
            if type(union) is dict and union.get('type') == 'WorkCompletion':
                yield from _source_window_completions('WorkCompletion', union.get('payload'), _state)


def _check_runtime_value_budget(payload, type_name, bounds):
    if (type_name == 'WorkerEvent' and payload.get('kind') == 'idle'
            and 'operator_heads' in (payload.get('payload') or {})):
        from .operator_park import decode_operator_quiet_heads
        decode_operator_quiet_heads(payload['payload']['operator_heads'], bounds=bounds)
    if type_name == 'WorkerEvent' and payload.get('kind') == 'artifact_read':
        from .artifact_read import decode_artifact_read
        decode_artifact_read(payload['payload'], bounds=bounds, identity=payload)
    if type_name == 'WorkerEvent' and payload.get('kind') == 'operator_checkpoint':
        from .operator_checkpoint_control import decode_operator_checkpoint_control
        decode_operator_checkpoint_control(payload['payload'], bounds=bounds, identity=payload)
    drained = (payload,) if type_name == 'DrainedDomainOutput' else payload.get('drained_outputs', ()) if type_name == 'RecoveryImage' else ()
    for output in drained:
        if output.get('terminal_prefix') is not None:
            from .terminal_prefix import freeze_terminal_prefix
            freeze_terminal_prefix(output['terminal_prefix'],bounds=bounds)
    if type_name == 'RequestBindings':
        _check_request_declaration_budget(payload, bounds)
    artifact = (payload if type_name=='ArtifactCommand' else payload.get('payload')
        if type_name=='WorkerEvent' and payload.get('kind')=='artifact' else None)
    if artifact is not None and artifact.get('kernel_scope') is not None:
        from .kernel_spill import freeze_kernel_spill_scope
        freeze_kernel_spill_scope(artifact['kernel_scope'],bounds=bounds)
    if type_name == 'WorkerEvent' and payload.get('schema') in ('demiflow.dataflow_event.v7', 'demiflow.dataflow_event.v8'):
        if len(payload['payload']['source_window_usage']) > bounds.max_pending_events:
            raise _budget_err('Source usage exceeds original pending-event bound')
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v8':
        from .checkpoint_gap_control import decode_checkpoint_input_boundary
        decode_checkpoint_input_boundary(payload['payload']['input_boundary'], bounds=bounds)
    if type_name == 'WorkerEvent' and payload.get('kind') == 'work_satisfaction':
        from .work_satisfaction import freeze_work_satisfaction
        from .work_satisfaction import validate_work_satisfaction_report
        validate_work_satisfaction_report(payload['payload'],work_id=payload['work_id'],assignment_epoch=payload['assignment_epoch'],plan_revision=payload['plan_revision'],bounds=bounds)
    if type_name=='WorkerEvent' and payload.get('kind')=='work_frontier':
        from .work_satisfaction import validate_work_frontier_payload
        validate_work_frontier_payload(payload['payload'],work_id=payload['work_id'],bounds=bounds)
    for completion in _source_window_completions(type_name, payload):
        if completion.get('schema') in (WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
            from .work_satisfaction import validate_work_completion_satisfactions
            validate_work_completion_satisfactions(completion,completion['work_satisfactions'],bounds=bounds)
        if completion.get('work_satisfaction') is not None:
            from .work_satisfaction import freeze_work_satisfaction
            freeze_work_satisfaction(completion['work_satisfaction'],bounds=bounds)
        if completion.get('schema') in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
            if len(completion['source_window_usage']) > bounds.max_pending_events:
                raise _budget_err('Source usage exceeds original pending-event bound')


def _frame_schema(type_name, payload):
    if (type_name == 'WorkerEvent' and payload.get('kind') == 'idle'
            and 'source_can_advance' in (payload.get('payload') or {})):
        return 'demiflow.runtime_wire.v19'
    if (type_name == 'WorkerEvent' and payload.get('kind') == 'ack'
            and (payload.get('payload') or {}).get('phase') == 'producer_handed_off'):
        return 'demiflow.runtime_wire.v18'
    if (type_name == 'WorkerEvent' and payload.get('kind') == 'idle'
            and 'operator_heads' in (payload.get('payload') or {})):
        return 'demiflow.runtime_wire.v18'
    if (type_name == 'ArtifactCommand' and payload.get('operator_delivery_id') is not None
            or type_name == 'WorkerEvent' and payload.get('kind') == 'artifact'
            and (payload.get('payload') or {}).get('operator_delivery_id') is not None):
        return 'demiflow.runtime_wire.v17'
    if type_name == 'WorkerEvent' and payload.get('kind') == 'artifact_read':
        return 'demiflow.runtime_wire.v16'
    if type_name == 'PhysicalDataflow' and payload.get('operator_checkpoint') is not None:
        return 'demiflow.runtime_wire.v15'
    if type_name == 'WorkerEvent' and payload.get('kind') == 'operator_checkpoint':
        return 'demiflow.runtime_wire.v15'
    if (type_name == 'ArtifactCommand' and payload.get('operator_candidate_id') is not None
            or type_name == 'WorkerEvent' and payload.get('kind') == 'artifact'
            and (payload.get('payload') or {}).get('operator_candidate_id') is not None):
        return 'demiflow.runtime_wire.v15'
    if any(v.get('schema') == WORK_COMPLETION_SCHEMA_V5 for v in _source_window_completions(type_name, payload)):
        return "demiflow.runtime_wire.v14"
    if (type_name == "ProgramLoadFacts"
            or type_name == "DataflowGraph" and payload.get("schema") == "demiflow.dataflow_graph.v5"
            or type_name == "WorkerAssignment" and (payload.get("restore_index") or {}).get("schema") == "demiflow.participant_restore_binding.v3"):
        return "demiflow.runtime_wire.v13"
    if (type_name=='ArtifactCommand' and payload.get('kernel_scope') is not None
            or type_name=='WorkerEvent' and payload.get('kind')=='artifact'
            and (payload.get('payload') or {}).get('kernel_scope') is not None):
        return 'demiflow.runtime_wire.v12'
    if (type_name=='WorkerAssignment' and (payload.get('restore_index') or {}).get('schema')=='demiflow.participant_restore_binding.v2'
            or type_name=='DrainedDomainOutput' and (payload.get('terminal_prefix') or {}).get('schema')=='demiflow.terminal_prefix.v2'
            or type_name=='RecoveryImage' and any((v.get('terminal_prefix') or {}).get('schema')=='demiflow.terminal_prefix.v2' for v in payload.get('drained_outputs',()))):
        return 'demiflow.runtime_wire.v12'
    if (type_name=='PhysicalDataflow' and payload.get('schema')=='demiflow.physical_dataflow.v9'
            or type_name=='HostDescriptor' and payload.get('browser_network') is not None
            or type_name=='WorkerEvent' and (payload.get('kind')=='work_frontier'
                or payload.get('kind')=='work_satisfaction' and payload.get('payload',{}).get('schema')=='demiflow.work_satisfaction_report.v2')
            or any(v.get('schema')==WORK_COMPLETION_SCHEMA_V4 for v in _source_window_completions(type_name,payload))):
        return 'demiflow.runtime_wire.v12'

    if (type_name == 'WorkerEvent' and payload.get('kind') == 'work_satisfaction'
            or type_name == 'PhysicalDataflow' and payload.get('physical_compositions') is not None
            or type_name == 'WorkerAssignment' and payload.get('physical_binding') is not None
            or any(value.get('work_satisfaction') is not None
                   for value in _source_window_completions(type_name, payload))):
        return 'demiflow.runtime_wire.v11'
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v8':
        return 'demiflow.runtime_wire.v10'
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v7':
        return 'demiflow.runtime_wire.v9'
    if any(value.get('schema') == WORK_COMPLETION_SCHEMA_V3
           for value in _source_window_completions(type_name, payload)):
        return 'demiflow.runtime_wire.v9'
    if (type_name, payload.get('schema')) in {
            ('WorkCompletion', WORK_COMPLETION_SCHEMA_V2),
            ('CutContribution', CUT_CONTRIBUTION_SCHEMA_V7), ('RecoveryImage', RECOVERY_IMAGE_SCHEMA_V7)}:
        return 'demiflow.runtime_wire.v8'
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v6':
        return 'demiflow.runtime_wire.v8'
    if type_name == 'WorkerAssignment' and payload.get('schema') == 'demiflow.dataflow_assignment.v10':
        return 'demiflow.runtime_wire.v7'
    if type_name in _SHARE_WIRE_TYPES:
        return "demiflow.runtime_wire.v6"
    if type_name == 'NativeJournalCommand' and payload.get('reservation') is not None:
        return 'demiflow.runtime_wire.v5'
    from .chunk_checkpoint import CUT_SCHEMA, CONTRIBUTION_SCHEMA, IMAGE_SCHEMA
    if (type_name, payload.get('schema')) in {
            ('CutRequest', CUT_SCHEMA), ('CutContribution', CONTRIBUTION_SCHEMA),
            ('RecoveryImage', IMAGE_SCHEMA)}:
        return 'demiflow.runtime_wire.v6'
    if type_name == 'WorkerAssignment' and payload.get('schema') == 'demiflow.dataflow_assignment.v9':
        return 'demiflow.runtime_wire.v6'
    if type_name == 'WorkerEvent' and payload.get('schema') == 'demiflow.dataflow_event.v5':
        return 'demiflow.runtime_wire.v6'
    if (type_name == 'Distribution'
            or type_name == 'StageSpec' and 'output_distributions' in payload
            or type_name == 'ExchangeSpec' and 'distribution' in payload
            or type_name == 'WorkerAssignment' and any('output_distributions' in stage for stage in payload['stages'])):
        return 'demiflow.runtime_wire.v6'
    if (type_name == 'PhysicalDataflow' and payload.get('schema') in ('demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9')
            or type_name == 'HostDescriptor' and any(key in payload for key in (
                'source_domains', 'online_reclamation_domains', 'shared_memory'))
            or type_name == 'ExchangeSpec' and 'chunk_domain_id' in payload
            or type_name == 'DomainProof' and any(key in payload for key in (
                'online_reclamation', 'reclamation_protocol', 'root_identity', 'capability_digest'))):
        return 'demiflow.runtime_wire.v6'
    if type_name in ('WorkChunk', 'ChunkFrontier', 'ChunkPolicy', 'DrainedDomainOutput'):
        return 'demiflow.runtime_wire.v6'
    if type_name in ('PartitionWork', 'WorkCompletion') and payload.get('chunk') is not None:
        return 'demiflow.runtime_wire.v6'
    if type_name == 'ReadyWork' and payload.get('work') is not None:
        if _frame_schema('PartitionWork', payload['work']) == 'demiflow.runtime_wire.v6':
            return 'demiflow.runtime_wire.v6'
    if type_name == 'ScheduleChoice' and payload.get('work') is not None:
        if _frame_schema('ReadyWork', payload['work']) == 'demiflow.runtime_wire.v6':
            return 'demiflow.runtime_wire.v6'
    if type_name == "RunResult" or type_name == "TerminalResult" and "write_receipts" in payload:
        return "demiflow.runtime_wire.v5"
    if type_name in {'TransportEndpoint', 'TransferBlock'} or (type_name == 'WorkerAssignment'
            and payload.get('schema') in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')):
        return 'demiflow.runtime_wire.v5'
    if (type_name == 'ResidencyPlan' and (payload.get('execution_progress') or payload.get('execution_group_progress'))
            or type_name == 'PhysicalDataflow' and payload.get('schema') in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6')):
        return 'demiflow.runtime_wire.v5'
    if (type_name == 'ReadyWork' and 'work' in payload
            or type_name == 'ScheduleChoice' and isinstance(payload.get('work'), dict)
            and 'work' in payload['work']):
        return "demiflow.runtime_wire.v5"
    if type_name == 'RecoveryImage' and type(payload) is dict and payload.get('schema') == RECOVERY_IMAGE_SCHEMA:
        return "demiflow.runtime_wire.v5"
    if (type_name in {'CutRequest', 'CutContribution'} and type(payload) is dict
            and payload.get('schema') in {'demiflow.dataflow_cut_request.v4', 'demiflow.dataflow_cut_contribution.v4',
                                          'demiflow.dataflow_cut_contribution.v5'}):
        return "demiflow.runtime_wire.v5"
    if type_name in {"PartitionWork", "WorkCompletion", "ArtifactCommand"} or (type_name == "WorkerEvent" and type(payload) is dict
                                      and payload.get("schema") == "demiflow.dataflow_event.v4"):
        return "demiflow.runtime_wire.v5"
    if type_name in {"FitJobNode", "FitJobStage", "ValueEdge"}:
        return "demiflow.runtime_wire.v4"
    if type(payload) is dict and type_name in _V4_FIELDS and _wire_fields(type_name, payload) != _WIRE_TYPES[type_name][1]:
        return "demiflow.runtime_wire.v4"
    return WIRE_SCHEMA


def _validate_payload(payload, type_name, *, wire_schema=None, _history=False):
    entry = _WIRE_TYPES.get(type_name)
    if entry is None:
        raise _err("unknown wire type " + str(type_name))
    if type(payload) is not dict:
        raise _err(type_name + " payload must be an object")
    fields = _wire_fields(type_name, payload, wire_schema=wire_schema, _history=_history)
    expected = {name for name, _ in fields}
    if type_name == "Record" and "schema_ref" not in payload:
        # The optional typed-row sidecar does not rewrite legacy row frames.
        payload = dict(payload, schema_ref=None)
    if type_name == "Record" and "block_partition" not in payload:
        payload = dict(payload, block_partition=None)
    if type_name == "RuntimePolicy" and "max_active_workers" not in payload:
        payload = dict(payload, max_active_workers=None)
    if type_name == "RuntimePolicy" and "worker_mode" not in payload:
        payload = dict(payload, worker_mode=None)
    if type_name == "StageSpec" and "kernel_memory_bytes" not in payload:
        payload = dict(payload, kernel_memory_bytes=None)
    if type_name in ("RuntimePolicy", "WorkerAssignment") and "native_limits" not in payload:
        payload = dict(payload, native_limits=None)
    if set(payload) != expected:
        raise _err(type_name + " payload key set is not closed: " + str(sorted(set(payload) ^ expected)))
    for name, spec in fields:
        _validate_field(payload[name], spec, type_name + "." + name, wire_schema=wire_schema, _history=_history)
    if _history:
        _validate_physical_history_rules(payload, type_name)
        return
    if wire_schema is not None and _WIRE_VERSIONS[_frame_schema(type_name, payload)] > _WIRE_VERSIONS[wire_schema]:
        raise _err('Nested value requires a newer explicit runtime wire version')
    cross = _CROSS_VALIDATORS.get(type_name)
    if cross is not None:
        cross(payload)


def _cross_terminalresult(p):
    from .dataflow import _ACTION_KINDS
    if 'write_receipts' in p and p['kind'] not in _ACTION_KINDS:
        raise _err('Current TerminalResult requires an original consumer action')
    if p["complete"] != (p["completion"] in {"source_exhausted", "terminal_satisfied"}):
        raise _err("TerminalResult completion and complete disagree")
    if p["kind"] in _ACTION_KINDS:
        if p["scalar"] is not None or p["write_result"] is not None:
            raise _err("Consumer actions do not return legacy scalar or write results")
    if "write_receipts" in p:
        _validate_result_write_receipts(p["write_receipts"])


def _cross_runresult(p):
    if p["committed_output_rows"] is not None and p["committed_output_rows"] > 2**63 - 1:
        raise _err("RunResult committed_output_rows exceeds the control integer bound")
    _validate_result_write_receipts(p["write_receipts"])


def _cross_record(p):
    has_ref = p["payload_ref"] is not None
    has_inline = p["inline"] is not None
    if has_ref == has_inline:
        raise _err("Record payload must have exactly one of inline/payload_ref")


def _cross_transportendpoint(payload):
    from .transport import _validate_endpoint_fields
    _validate_endpoint_fields(payload)


def _cross_transferblock(payload):
    if (payload['row_count'] == 0) != (payload['encoded_bytes'] == 0):
        raise _err('Transfer logical row/byte counts are inconsistent')
    if (payload['artifact'] is None) == (payload['peer'] is None):
        raise _err('Transfer requires exactly one artifact or peer')
    if payload['peer'] is not None:
        from .transport import _validate_peer_locator_document
        _validate_peer_locator_document(payload['peer'], row_count=payload['row_count'])


def _cross_transport_assignment(payload):
    if payload.get('physical_binding') is not None:
        from types import SimpleNamespace
        from .physical_composition import validate_assignment_physical_binding
        validate_assignment_physical_binding(payload['physical_binding'], assignment=payload,
            bounds=SimpleNamespace(**payload['bounds']))
    if payload.get('restore_index') is not None:
        from .restore_index import validate_restore_index_binding_shape
        value = validate_restore_index_binding_shape(payload['restore_index'])
        if payload['restore_refs'] or any(value[key] != payload[key] for key in ('run_id', 'action_id', 'plan_id', 'plan_revision')):
            raise _err('Physical restore index conflicts with assignment identity or legacy refs')
        limits = payload['bounds']
        if (value['member_count'] > limits['max_pending_events'] or value['encoded_bytes'] > limits['max_control_bytes']
                or value['load_peak_bytes'] > limits['max_resident_bytes']):
            raise _budget_err('Physical restore index exceeds original loading workspace')
    if payload.get('schema') in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
        policies = payload['chunk_policies']
        if len(policies) > payload['bounds']['max_pending_events']:
            raise _err('Assignment chunk policy count exceeds original control bound')
        assigned = {occ for stage in payload['stages'] for occ in stage['occurrences']}
        if len(assigned) > payload['bounds']['max_nodes']:
            raise _err('Chunk assignment exceeds original node bound')
        from .chunk_assignment import validate_chunk_domain_membership
        validate_chunk_domain_membership(stages=payload['stages'], splits=payload['source_splits'],
            policies=policies, exchanges=(*payload['inputs'], *payload['outputs']), complete=False)
    if payload.get('schema') == 'demiflow.dataflow_assignment.v10':
        _check_request_declaration_budget(payload['request_bindings'], payload['bounds']['max_nodes'])
    if payload.get('native_limits') is not None:
        from .dataflow import _validate_native_limits
        _validate_native_limits(payload['native_limits'])
    if payload.get('schema') not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') and any(
            item.get('chunk_domain_id') is not None for item in (*payload['inputs'], *payload['outputs'])):
        raise _err('Chunk exchange assignment requires the complete D14 activation protocol')
    if payload.get('schema') in ('demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
        cohort = payload['capture_cohort']
        if cohort != sorted(set(cohort)) or len(cohort) > payload['bounds']['max_partitions']:
            raise _err('capture cohort must be bounded unique canonical partitions')
    if payload.get('schema') in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
        from .dataflow import _int
        _int(payload['exchange_shared_min_bytes'], 'WorkerAssignment.exchange_shared_min_bytes',
             minimum=1, maximum=2**63 - 1)
        if payload['chunk_policies'] and payload['schema'] not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            raise _err('nonempty assignment chunk policies require explicit assignment v9')
        if payload['schema'] in ('demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            from .diagnostics import diagnostic_selection
            try:
                value = payload['diagnostics']
                if type(value) is not list or any(type(item) is not list for item in value):
                    raise ValueError('diagnostic selection must be an array of pairs')
                diagnostic_selection(tuple(tuple(item) for item in value), payload['diagnostic_buffer_bytes'])
            except (TypeError, ValueError) as exc:
                raise _err(str(exc)) from None


def _cross_sourcecursor(payload):
    if not payload['offset']:
        raise _err('SourceCursor.offset must not be empty')


def _cross_blockpartition(payload):
    if payload['index'] >= payload['count']:
        raise _err('BlockPartition.index must be below count')


def _cross_valueedge(payload):
    if (payload['kind'] == 'fixed_dataset' and payload['step'] is None
            and payload['output_port'] == 'dataset'):
        return
    if payload['kind'] == 'model_manifest' and payload['output_port'] == 'manifest':
        _check_int(payload['step'], 'ValueEdge.step', 1)
        return
    raise _err('Invalid value edge type, selector or output port')


def _cross_runtimepolicy(payload):
    if payload.get('worker_mode') is not None and (payload['worker_mode'] != 'thread' or payload['provider'] != 'local'):
        raise _err('Thread worker mode requires the local provider')
    if payload.get('native_limits') is not None:
        from .dataflow import _validate_native_limits
        _validate_native_limits(payload['native_limits'])


def _cross_hostdescriptor(payload):
    for name in ('source_domains', 'online_reclamation_domains'):
        values = payload.get(name, ())
        if len(values) != len(set(values)):
            raise _err('Host capability domains must be unique')
    if not set(payload.get('online_reclamation_domains', ())) <= set(payload['store_domains']):
        raise _err('Online reclamation requires the same host store domain')


def _cross_exchange(payload):
    distribution = payload.get('distribution')
    if payload['routing'] == 'adaptive':
        from .dataflow import _validate_adaptive_exchange
        _validate_adaptive_exchange(payload['mode'], payload['keys'], payload.get('chunk_domain_id'),
            payload['consumer_partitions'], distribution['kind'] if distribution else 'unknown',
            distribution['order'] if distribution else 'none')
    if distribution is not None:
        if distribution['partitions'] != payload['consumer_partitions']:
            raise _err('Exchange distribution differs from its ordered consumer buckets')
        if payload['routing'] == 'hash' and (distribution['kind'] != 'hash'
                or distribution['keys'] != payload['keys']):
            raise _err('Hash exchange requires its distribution key proof')
    elif payload.get('transport_requirement', 'any') != 'any':
        raise _err('A constrained transport requires an explicit current exchange declaration')
    if payload.get('chunk_domain_id') is not None and (payload['mode'] == 'finite_sealed'
            or payload['scope_id'] is not None or payload['storage_bytes']):
        raise _err('Chunk exchange uses its domain budget without finite scope or edge storage')


def _cross_sourcepoll(p):
    status = p["status"]
    retry = p["retry_after_ms"]
    if status == "record":
        if p["record"] is None:
            raise _err("SourcePoll.record status requires a Record")
        if retry != 0:
            raise _err("SourcePoll.record status requires retry_after_ms=0")
    elif status == "pending":
        if p["record"] is not None:
            raise _err("SourcePoll.pending status must not carry a record")
        if retry <= 0:
            raise _err("SourcePoll.pending status requires retry_after_ms>0")
    else:
        if p["record"] is not None:
            raise _err("SourcePoll.eoi status must not carry a record")
        if retry != 0:
            raise _err("SourcePoll.eoi status requires retry_after_ms=0")


def _cross_workerevent(p):
    from .dataflow import _validate_worker_event_binding
    _validate_worker_event_binding(p['schema'], p['kind'], p['payload'])
    if p['kind'] == 'idle' and ('operator_heads' in (p['payload'] or {}) or 'source_can_advance' in (p['payload'] or {})):
        from .operator_park import validate_operator_idle
        validate_operator_idle(p['payload'], work_id=p.get('work_id'), assignment_epoch=p.get('assignment_epoch'))
    if p['kind'] == 'operator_checkpoint':
        from .operator_checkpoint_control import validate_operator_checkpoint_control
        validate_operator_checkpoint_control(p['payload'], identity=p)
    if p['kind']=='work_frontier':
        from .work_satisfaction import validate_work_frontier_payload
        validate_work_frontier_payload(p['payload'],work_id=p.get('work_id'))
    if p['kind'] == 'work_satisfaction':
        from .work_satisfaction import validate_work_satisfaction_report
        validate_work_satisfaction_report(p['payload'],work_id=p.get('work_id'),
            assignment_epoch=p.get('assignment_epoch'),plan_revision=p['plan_revision'])
    from .chunk_control import CHUNK_EVENT_SCHEMA, validate_chunk_event_shape
    validate_chunk_event_shape(p['schema'], p['kind'], p['payload'], p['payload_ref'], identity=p)
    if p['schema'] == CHUNK_EVENT_SCHEMA:
        return
    from .checkpoint_control import validate_checkpoint_event_shape
    validate_checkpoint_event_shape(p['kind'], p['payload'], work_id=p.get('work_id'),
                                    assignment_epoch=p.get('assignment_epoch'), event_schema=p['schema'])
    if p['schema'] == 'demiflow.dataflow_event.v8':
        from .checkpoint_gap_control import validate_checkpoint_input_boundary_shape
        validate_checkpoint_input_boundary_shape(p['payload']['input_boundary'])
    if p['kind'] in {'checkpoint_capture_installed', 'checkpoint_gap_adopted'}:
        from .checkpoint_gap_control import validate_checkpoint_gap_event
        validate_checkpoint_gap_event(p['kind'], p['payload'], work_id=p.get('work_id'),
            assignment_epoch=p.get('assignment_epoch'), allocation_id=p['allocation_id'], boot_id=p['boot_id'])
    if (p["payload"] is not None) == (p["payload_ref"] is not None):
        raise _err("WorkerEvent payload must have exactly one of payload/payload_ref")
    from .transport import validate_event_transport
    validate_event_transport(p['kind'], p['payload'], work_id=p.get('work_id'),
                             assignment_epoch=p.get('assignment_epoch'))
    if p['kind'] in {'work_finished', 'work_released'}:
        from .dataflow import WORK_COMPLETION_MEDIA
        if p['schema'] != 'demiflow.dataflow_event.v4':
            raise _err('Work completion lifecycle requires its original work identity')
        if p['kind'] == 'work_finished':
            if p['payload'] is not None or p['payload_ref']['media_type'] != WORK_COMPLETION_MEDIA:
                raise _err('Whole work_finished requires its original completion artifact')
        else:
            if type(p['payload']) is not dict or set(p['payload']) != {'completion_ref'}:
                raise _err('Whole work_released requires the original closed completion identity')
            ref = p['payload']['completion_ref']
            _validate_payload(ref, 'ArtifactRef')
            if ref['media_type'] != WORK_COMPLETION_MEDIA:
                raise _err('Whole work_released has an unexpected completion media')
    if p['kind'] in REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS:
        if (p['schema'] != 'demiflow.dataflow_event.v4' or type(p['payload']) is not dict
                or (p['payload'].keys() != {'occurrence_id', 'command'}
                    and (p['kind'] not in REQUEST_SHARE_EVENTS
                         or p['payload'].keys() != {'schema', 'child_intent_id', 'occurrence_id', 'command'}
                         or p['payload']['schema'] != 'demiflow.worker_request_share.v2'))):
            raise _err('Worker share event requires an original work and a closed inline command')
        command_type = {
            'request_share_request': 'RequestShareRequest', 'request_share_return': 'RequestShareReturn',
            'request_share_cancel': 'RequestShareCancel',
            'execution_share_request': 'ExecutionShareRequest', 'execution_share_return': 'ExecutionShareReturn',
            'execution_demand': 'ExecutionDemand',
        }[p['kind']]
        _validate_payload(p['payload']['command'], command_type)
        if p['kind'] in REQUEST_SHARE_EVENTS:
            from .request_shares import _identifier
            occurrence = p['payload']['occurrence_id']
            if p['kind'] == 'request_share_request':
                _identifier(occurrence)
            elif occurrence is not None:
                raise _err('Request cleanup cannot carry a new occurrence authority')
            if p['payload'].get('child_intent_id') is not None:
                _identifier(p['payload']['child_intent_id'])
        if p['kind'] in EXECUTION_SHARE_EVENTS:
            occurrence = p['payload']['occurrence_id']
            _validate_field(occurrence, _OS if p['kind'] == 'execution_share_return' else _S,
                            'WorkerEvent.control_occurrence')
    elif p['kind'] in JOURNAL_EVENT_KINDS:
        if p['kind'] == 'artifact_read':
            from .artifact_read import validate_artifact_read
            validate_artifact_read(p['payload'], identity=p)
        from .dataflow_kinds import CHILD_PROCESS_EVENTS
        if p['kind'] in CHILD_PROCESS_EVENTS:
            from .worker_process import validate_child_process_control
            validate_child_process_control(p['kind'], p['payload'], identity=p)
        if p['schema'] == 'demiflow.dataflow_event.v4':
            if type(p['payload']) is not dict or 'operation_id' not in p['payload']:
                raise _err('Worker journal RPC requires an inline inner operation ID')
            _validate_field(p['payload']['operation_id'], _I, 'WorkerEvent.inner_operation_id')
        if p['kind'] == 'artifact':
            if p['schema'] == 'demiflow.dataflow_event.v4':
                _validate_payload(p['payload'], 'ArtifactCommand')
            else:
                _artifact_command_fields(p['payload'], work_wire=False)
    if p["kind"] == "work_started":
        payload = p["payload"]
        if (p["schema"] != "demiflow.dataflow_event.v4" or type(payload) is not dict
                or set(payload) != {"worker_process_id", "runner_thread_id"}):
            raise _err("work_started requires a work identity and actual worker PID/TID")
        for name, value in payload.items():
            _validate_field(value, _i(1, maximum=CONTROL_INT_MAX), "work_started." + name)


def _cross_controlreply(p):
    if p["payload"] is not None and p["payload_ref"] is not None:
        raise _err("ControlReply payload must have at most one of payload/payload_ref")
    if p["status"] == "error":
        if p["error_code"] is None:
            raise _err("ControlReply.error status requires error_code")
    elif p["error_code"] is not None:
        raise _err("ControlReply non-error status must not carry error_code")


def _cross_artifactcommand(p):
    kind = p['kind']
    if p.get('operator_delivery_id') is not None:
        _check_sha(p['operator_delivery_id'], 'Artifact operator delivery')
        if (any(p.get(key) is not None for key in ('operator_candidate_id', 'checkpoint_id',
                'allocation_scope_id', 'scope_proposal', 'kernel_scope'))
                or kind not in {'begin_staging', 'prepare_staging', 'grow_staging',
                                'settle_staging', 'release_staging'}):
            raise _err('Operator transport requires its original independent staging purpose')
    if p.get('operator_candidate_id') is not None:
        _check_sha(p['operator_candidate_id'], 'Artifact operator candidate')
        if (p.get('checkpoint_id') is not None or p.get('allocation_scope_id') is not None
                or p.get('scope_proposal') is not None or kind not in {
                    'begin_staging', 'prepare_staging', 'grow_staging', 'settle_staging', 'release_staging'}):
            raise _err('Operator save purpose requires only its original registered candidate')
    if p.get('kernel_scope') is not None:
        from .kernel_spill import freeze_kernel_spill_scope
        from .bounded_values import limits
        if kind not in {'begin_staging','prepare_staging','grow_staging','settle_staging','release_staging'}:
            raise _err('Kernel spill attribution is limited to original staging commands')
        freeze_kernel_spill_scope(p['kernel_scope'],bounds=limits())
    if p.get('transfer_operation_id') is not None and kind != 'retire_scope':
        raise _err('Artifact transfer is limited to producer retirement')
    if (p.get('checkpoint_id') is None) != (p.get('checkpoint_capture_id') is None):
        raise _err('Artifact checkpoint and capture identities must be paired')
    if p.get('checkpoint_id') is not None and kind not in {
            'begin_staging', 'prepare_staging', 'grow_staging', 'settle_staging', 'release_staging'}:
        raise _err('Artifact checkpoints are limited to registered staging commands')
    proposal = p.get('scope_proposal')
    if proposal is not None:
        if (kind != 'begin_staging' or p.get('allocation_scope_id') is None
                or set(proposal) != {'domain_id', 'split_ordinal', 'chunk_ordinal', 'start'}):
            raise _err('Invalid artifact scope proposal fields')
        _check_sha(proposal['domain_id'], 'Artifact scope domain')
        _check_int(proposal['split_ordinal'], 'Artifact scope split', 0)
        _check_int(proposal['chunk_ordinal'], 'Artifact scope chunk', 0)
        _validate_payload(proposal['start'], 'SourceCursor')
    if kind in {'retain_closure', 'release_closure'} and (p['ref'] is None or p['size_bytes'] != 0):
        raise _err('Artifact closure commands need a root reference and zero bytes')
    if kind == 'retire_scope' and (p['ref'] is not None or p['size_bytes'] != 0
            or p.get('allocation_scope_id') is None):
        raise _err('Artifact retirement needs a scope and zero bytes without a reference')


def _cross_journalreply(p):
    if p["value"] is not None and p["value_ref"] is not None:
        raise _err("NativeJournalReply must have at most one of value/value_ref")


def _cross_native_command(p):
    operation = p['operation']
    if operation in {'resource_budget', 'optional_document', 'external_content_binding'}:
        if p['request_ref'] is not None or p['value_ref'] is not None or p['reservation'] is not None:
            raise _err(operation + ' carries only its closed options')
    elif operation == 'write':
        if p['request_ref'] is None or p['value_ref'] is not None or p['reservation'] is not None or p['options']:
            raise _err('Write carries only its original request_ref and empty options')
    elif p['reservation'] is None and p['request_ref'] is None:
        raise _err('Native command requires its original request reference')
    if operation == 'optional_document':
        from .dataflow import _optional_document_options
        _optional_document_options(p['options'])
    elif operation == 'resource_budget':
        from .dataflow import _validate_resource_budget_options
        _validate_resource_budget_options(p['options'], request_key=p['request_key'],
            operation_id=p['operation_id'], action_id=p['action_id'], node_id=p['node_id'])
    elif operation == 'external_content_binding':
        from .dataflow import _validate_external_binding_query
        _validate_external_binding_query(p['options'], request_key=p['request_key'],
            operation_id=p['operation_id'], action_id=p['action_id'], node_id=p['node_id'])
    elif p['reservation'] is not None:
        from .request_budget import validate_budget_command_fields
        validate_budget_command_fields(**p)


def _cross_schedulechoice(p):
    if p["work"] is None and p["retry_after_ms"] <= 0:
        raise _err("ScheduleChoice.work=None must be a bounded wait (retry_after_ms>0)")


def _cross_request_wait(p, kind):
    from .request_shares import _wait_version
    _wait_version(p.get('schema'), p.get('wait_id'), p['operation_id'], kind)


def _cross_residency(p):
    workspace = p.get('checkpoint_workspace_bytes')
    if workspace is not None and workspace > p['control_reserved_bytes']:
        raise _err('Checkpoint workspace exceeds the original control reserve')


def _cross_stagespec(p):
    spill = p.get('kernel_spill_bytes')
    if spill is not None:
        if not spill.keys() <= set(p['occurrences']):
            raise _err('Kernel spill windows must name assigned occurrences')
        for value in spill.values():
            _check_int(value, 'Kernel spill window', 0, CONTROL_INT_MAX)
    windows = p.get('kernel_memory_bytes')
    if windows is not None:
        if not windows or not windows.keys() <= set(p['occurrences']):
            raise _err('Kernel memory windows must name assigned occurrences')
        for value in windows.values():
            _check_int(value, 'Kernel memory window', 1)
    if not p["replica_min"] <= p["replica_target"] <= p["replica_max"]:
        raise _err("StageSpec replicas must satisfy min<=target<=max")
    if 'output_distributions' in p:
        if (p['resident_bytes'] != p['instance_resident_bytes'] + p['work_buffer_bytes']
                or set(p['output_distributions']) != set(p['occurrences'])
                or any(value['partitions'] != p['partitions'] for value in p['output_distributions'].values())):
            raise _err('StageSpec resource split or output distributions differ from its original ownership')


def _cross_distribution(payload):
    from .distribution import validate_layout
    validate_layout(**payload)


def _cross_finitescope(p):
    if len(p["membership"]) != len(set(p["membership"])):
        raise _err("FiniteScope.membership must be unique")


def _cross_program_load(p):
    if (p['manifest_ref']['media_type'] != 'application/x-demiflow-program-v4'
            or (p['mode'] == 'pickle') != (p['payload_ref'] is not None)):
        raise _err('Loading mode or original manifest/payload differs')
    if p['shared_owner'] is not None:
        _check_sha(p['shared_owner'], 'Original shared owner')
    if p['decoder_profile'] is None:
        if p['retained_bytes'] is not None or p['decode_peak_bytes'] is not None:
            raise _err('Unknown decoder cannot claim a memory proof')
    elif p['retained_bytes'] is None or p['decode_peak_bytes'] is None or p['decode_peak_bytes'] < p['retained_bytes']:
        raise _err('Decoder peak must include its returned program')


def _cross_graph(p):
    if bool(p.get('jobs')) != bool(p.get('value_edges')) or (p['schema'] != 'demiflow.dataflow_graph.v5' and bool(p.get('jobs')) != (p['schema'] == 'demiflow.dataflow_graph.v4')):
        raise _err('Value ports require their original training graph format')
    if p['schema'] == 'demiflow.dataflow_graph.v5':
        programs = [n for n in (*p['nodes'], *p['jobs']) if n['program_ref'] is not None]
        if len({n['occurrence_id'] for n in (*p['nodes'], *p['jobs'])}) != len(p['nodes']) + len(p['jobs']):
            raise _err('Graph program occurrences are not unique')
        if set(p['program_loads']) != {n['occurrence_id'] for n in programs} or any(
                p['program_loads'][n['occurrence_id']]['manifest_ref'] != n['program_ref'] for n in programs):
            raise _err('Graph loading facts differ from original program membership')
        from .dataflow import shared_binding
        shared_groups = {}
        for node in programs:
            config = node['configuration'] if 'configuration' in node else node['kernel']['configuration']
            shared = shared_binding(config, node['occurrence_id'])
            fact = p['program_loads'][node['occurrence_id']]
            if fact['shared_owner'] != (None if shared is None else shared['owner']):
                raise _err('Loading facts changed the original shared owner')
            if shared is not None:
                original_group = (tuple(shared['members']), shared['state_owner'])
                if shared_groups.setdefault(shared['owner'], original_group) != original_group:
                    raise _err('Shared loading declarations disagree on original membership')
                for member in shared['members']:
                    other = p['program_loads'].get(member)
                    if other is None or any(other[key] != fact[key] for key in ('shared_owner', 'mode', 'payload_ref')):
                        raise _err('Shared loading facts changed original members or payload')


def _cross_physical(p):
    if p.get('operator_checkpoint') is not None:
        if p.get('schema') != 'demiflow.physical_dataflow.v9':
            raise _err('Operator checkpoints require the current physical proof format')
        from types import SimpleNamespace
        from .operator_checkpoint_spec import freeze_operator_checkpoint_spec
        freeze_operator_checkpoint_spec(p['operator_checkpoint'],
            stages=tuple(SimpleNamespace(**stage) for stage in p['stages']),
            bounds=_construct_payload(p['bounds'], 'Bounds'))
    if p.get('schema')=='demiflow.physical_dataflow.v9':
        from .control_layout import freeze_control_layout
        freeze_control_layout(p['control_layout'],bounds=_construct_payload(p['bounds'],'Bounds'))
    if p.get('physical_compositions') is not None:
        from types import SimpleNamespace
        from .physical_composition import freeze_physical_compositions
        freeze_physical_compositions(p['physical_compositions'],stages=p['stages'],
            bounds=SimpleNamespace(**p['bounds']))
    schema = p['schema']
    jobs = p.get('jobs', ())
    if bool(jobs) != bool(p.get('value_edges')) or (schema in ('demiflow.physical_dataflow.v3', 'demiflow.physical_dataflow.v4')
            and bool(jobs) != (schema == 'demiflow.physical_dataflow.v4')):
        raise _err('Value ports require their original physical training format')
    policies = p.get('chunk_policies', {})
    if policies and schema not in ('demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9'):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk policies require the D14 execution chain')
    storage = p.get('checkpoint_storage_bytes')
    if schema in ('demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7') or schema in ('demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9') and storage is not None:
        _check_int(storage, 'Physical checkpoint storage', 1, p['bounds']['max_spill_bytes'])
    elif storage is not None:
        raise _err('Checkpoint storage proof requires its explicit physical schema')
    if schema in ('demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9') and (
            any(stage.get('output_distributions') is None for stage in p['stages'])
            or any(edge.get('distribution') is None for edge in p['exchanges'])):
        raise _err('Current physical plans require explicit resource and distribution proofs')
    if policies and storage is None:
        raise _err('Chunk policies require original checkpoint storage proof')
    if schema in ('demiflow.physical_dataflow.v3', 'demiflow.physical_dataflow.v4') and (
            p['residency'].get('execution_progress') or p['residency'].get('execution_group_progress')):
        raise _err('Execution progress requires the current physical schema')
    from .chunk_assignment import validate_chunk_domain_membership
    validate_chunk_domain_membership(stages=p['stages'], splits=p['splits'],
        policies=policies, exchanges=p['exchanges'], complete=True)


def _cross_partitionwork(p):
    if len(p['source_split_ids']) != len(set(p['source_split_ids'])):
        raise _err('Partition work requires unique original source splits')


def _cross_workerlease(p):
    if not p['partition_ids'] or len(set(p['partition_ids'])) != len(p['partition_ids']):
        raise _err('Worker lease requires nonempty unique partitions')


def _cross_chunkpolicy(p):
    for name in ('occurrences', 'source_split_ids'):
        values = p[name]
        if not values or len(set(values)) != len(values):
            raise _err('Chunk policy requires nonempty unique ordered members')
        for value in values:
            _check_sha(value, 'Chunk policy member')
    if (p['handoff_mode'] == 'memory_incremental') != (p['max_chunk_spill_bytes'] == 0):
        raise _err('Chunk policy spill differs from its original handoff mode')


def _cross_workchunk(p):
    start, end = p['start_cursor'], p['end_cursor']
    if (start['split_id'] != end['split_id'] or end['next_sequence'] - start['next_sequence'] != p['row_count']
            or start['end_of_input'] or p['last_in_split'] != end['end_of_input']):
        raise _err('WorkChunk requires one original cursor range and actual EOF')
    if p['row_count'] == 0 and (not p['last_in_split'] or p['encoded_bytes'] != 0):
        raise _err('An empty WorkChunk requires real empty source EOF')
    material = p['input_ref']
    if material['type'] == 'TransferBlock' and (material['payload']['row_count'] != p['row_count']
            or material['payload']['encoded_bytes'] != p['encoded_bytes']):
        raise _err('WorkChunk material rows/bytes differ from its original source range')


def _cross_drained(p):
    from .terminal_prefix import validate_drained_terminal_prefix
    validate_drained_terminal_prefix(p.get('terminal_prefix'), **{key: p[key] for key in
        ('schema', 'completion', 'cut_id', 'domain_id', 'sink_id', 'row_count')})
    starts, ends = p['start_cursors'], p['end_cursors']
    if not starts or list(starts) != list(ends):
        raise _err('Drained output requires the same ordered nonempty source members')
    for source, start in starts.items():
        _check_sha(source, 'Drained output source')
        end = ends[source]
        if (start['split_id'] != end['split_id'] or start['next_sequence'] > end['next_sequence']
                or start['end_of_input'] and start != end):
            raise _err('Drained output requires an original forward cursor range')


def _payload_participant(work):
    return compute_participant_id(work['stage_id'], work['partition_id'],
                                  work_id=work['work_id'] if work.get('chunk') is not None else None)


def _cross_workcompletion(p):
    if p['schema'] in (WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5):
        from .work_satisfaction import validate_work_completion_satisfactions
        validate_work_completion_satisfactions(p,p['work_satisfactions'])
    if p.get('work_satisfaction') is not None:
        from .work_satisfaction import validate_work_completion_satisfaction
        validate_work_completion_satisfaction(p,p['work_satisfaction'])
    if p.get('terminal_stop_digest') is not None and (
            p['schema'] not in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5) or p['completion_reason'] != 'terminal_satisfied'):
        raise _err('Terminal stop proof requires its current completion and original reason')
    chunk = p.get('chunk')
    from .local_boundary import COMPLETED_SOURCE_BOUNDARY_MEDIA, COMPLETED_SOURCE_BOUNDARY_MEDIA_V2, COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES
    source_boundary = (p['schema'] in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5)
                       and p.get('boundary_ref') is not None
                       and p['boundary_ref']['media_type'] in COMPLETED_SOURCE_BOUNDARY_MEDIA_TYPES)
    whole_boundary = (p['schema'] == WORK_COMPLETION_SCHEMA_V2
                      or p['schema'] in (WORK_COMPLETION_SCHEMA_V3,WORK_COMPLETION_SCHEMA_V4,WORK_COMPLETION_SCHEMA_V5) and chunk is None and not source_boundary)
    if whole_boundary:
        from .local_boundary import COMPLETED_BOUNDARY_MEDIA
        if chunk is not None or p['boundary_ref']['media_type'] != COMPLETED_BOUNDARY_MEDIA:
            raise _err('Whole completion v2 requires its original completed boundary')
    expected = (compute_whole_work_id(p['action_id'], p['plan_revision'], p['stage_id'], p['partition_id'])
        if chunk is None else compute_chunk_work_id(p['action_id'], p['plan_revision'], p['stage_id'],
            p['partition_id'], chunk['domain_id'], chunk['split_ordinal'], chunk['chunk_ordinal']))
    if p['work_id'] != expected or p['participant_id'] != _payload_participant(p):
        raise _err('Work completion differs from its original logical identity')
    sources = p['sources']
    if len({cursor['split_id'] for cursor in sources}) != len(sources):
        raise _err('Work completion repeats a source cursor')
    if p['completion_reason'] == 'source_exhausted' and any(not cursor['end_of_input'] for cursor in sources):
        raise _err('Whole source exhaustion requires actual source EOF cursors')
    if p['operator_states'] and not whole_boundary:
        raise _err('Finished work cannot carry resumable operator state')
    if source_boundary:
        if (chunk is not None or len(sources) != 1 or p['operator_states']
                or p['channels'] or p['buffers'] or p['effects'] or p['sinks']):
            raise _err('Completed source boundary requires one source and no ordinary work output/state')
        if p['boundary_ref']['media_type'] == COMPLETED_SOURCE_BOUNDARY_MEDIA:
            if p['completion_reason'] != 'source_exhausted' or not sources[0]['end_of_input']:
                raise _err('Historical source boundary requires actual EOF')
        else:
            from .local_boundary import source_completion_satisfaction_ids
            source_completion_satisfaction_ids(p)
    for value in p['channels'].values():
        if chunk is None:
            if set(value) != {'kind', 'state_ref'} or value['kind'] != 'whole_frontier':
                raise _err('Whole completion channel requires a closed whole_frontier')
            _validate_payload(value['state_ref'], 'ArtifactRef')
        else:
            if any(value[name] != chunk[name] for name in ('domain_id', 'split_ordinal', 'chunk_ordinal')):
                raise _err('Chunk output differs from its original source position')
            root = value['root_ref']
            if root['type'] == 'TransferBlock' and (root['payload']['row_count'] != value['rows']
                    or root['payload']['encoded_bytes'] != value['encoded_bytes']):
                raise _err('Chunk output material differs from actual output rows/bytes')


def _cross_chunkfrontier(p):
    if tuple(p['released_position']) > (p['next_split_ordinal'], p['next_chunk_ordinal']):
        raise _err('Chunk frontier released position exceeds its logical head')
    if len({c['split_id'] for c in p['source_cursors']}) != len(p['source_cursors']):
        raise _err('Chunk frontier repeats original source cursors')
    positions, works = set(), set()
    def add(chunk):
        if chunk is None or chunk['domain_id'] != p['domain_id']:
            raise _err('Chunk frontier member differs from its original domain')
        position = chunk['split_ordinal'], chunk['chunk_ordinal']
        if position in positions:
            raise _err('Chunk frontier repeats an original source position')
        positions.add(position)
    for work in p['ready_work']:
        if work['work_id'] in works:
            raise _err('Chunk frontier repeats ready work')
        works.add(work['work_id'])
        add(work.get('chunk'))
    for chunk in p['building_chunks']:
        add(chunk)
        if chunk['last_in_split'] or not chunk['row_count']:
            raise _err('Building chunks require persisted nonfinal nonempty material')
    from .dataflow import WORK_COMPLETION_MEDIA
    for name in ('completed', 'retained_deliveries'):
        for key, item in p[name].items():
            _check_sha(key, 'Chunk frontier work')
            if key in works:
                raise _err('Chunk frontier repeats completed work')
            works.add(key)
            value = item['payload']
            if item['type'] == 'WorkCompletion':
                if value['work_id'] != key:
                    raise _err('Chunk frontier completion differs from its original work')
                add(value.get('chunk'))
            elif value['media_type'] != WORK_COMPLETION_MEDIA:
                raise _err('Chunk frontier evidence must name original WorkCompletion')
    if p['finished'] and (p['ready_work'] or p['building_chunks'] or p['completed'] or p['head_output_rows']):
        raise _err('Finished frontier cannot contain unfinished delivery positions')


def _cross_cutcontribution(p):
    schema = p.get('schema', 'demiflow.dataflow_cut_contribution.v3')
    if schema == 'demiflow.dataflow_cut_contribution.v3':
        return
    chunk_version = schema == 'demiflow.dataflow_cut_contribution.v6'
    completion, boundary = p['completion_ref'], p.get('local_boundary_ref')
    if schema == CUT_CONTRIBUTION_SCHEMA_V7:
        from .dataflow import WORK_COMPLETION_MEDIA
        from .local_boundary import LOCAL_BOUNDARY_MEDIA_V4
        if (p.get('chunk') is not None or completion is None or completion['media_type'] != WORK_COMPLETION_MEDIA
                or boundary is None or boundary['media_type'] != LOCAL_BOUNDARY_MEDIA_V4):
            raise _err('Completed whole contribution requires original completion and local v4 boundary')
        return
    if completion is not None and p['operator_states']:
        raise _err('Completion contribution cannot carry resumable operator state')
    completed_source = chunk_version and p.get('chunk') is None and completion is not None
    if completed_source:
        from .dataflow import WORK_COMPLETION_MEDIA
        from .local_boundary import LOCAL_BOUNDARY_MEDIA_V3
        if (completion['media_type'] != WORK_COMPLETION_MEDIA or boundary is None
                or boundary['media_type'] != LOCAL_BOUNDARY_MEDIA_V3
                or len(p['sources']) != 1
                or p['channels'] or p['buffers'] or p['effects'] or p['sinks']):
            raise _err('Completed source contribution requires one EOF cursor and original completion/local v3 evidence')
    if schema == 'demiflow.dataflow_cut_contribution.v5' or chunk_version and boundary is not None:
        from .local_boundary import LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3
        allowed = (LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_MEDIA_V3) if chunk_version else (LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_MEDIA_V2)
        completed_chunk = (chunk_version and p.get('chunk') is not None and boundary is not None
                           and boundary['media_type'] == LOCAL_BOUNDARY_MEDIA_V3)
        if boundary is None or boundary['media_type'] not in allowed or completion is not None and not (completed_chunk or completed_source):
            raise _err('Local contribution requires original boundary material and no completion substitute')
    elif boundary is not None:
        raise _err('Legacy contribution cannot acquire inferred local boundary')
    if chunk_version and completion is None and boundary is None:
        raise _err('Chunk contribution requires captured boundary or completion evidence')


def _cross_cutrequest(p):
    from .chunk_checkpoint import CUT_SCHEMA
    from .transport import reject_runtime_transport
    from .dataflow import WORK_COMPLETION_MEDIA
    chunk = p.get('schema') == CUT_SCHEMA
    if not chunk:
        reject_runtime_transport(p)
        if (p.get('chunk_frontiers') or p.get('handoff_completions')
                or any(work.get('chunk') is not None for work in p.get('work_specs', {}).values())):
            raise _err('Nonempty chunk cuts require the production D14 implementation')
    if len(p['participants']) != len(set(p['participants'])):
        raise _err('Cut participants must be unique')
    if 'work_specs' not in p:
        return
    specs, owners = p['work_specs'], p['work_assignments']
    if specs.keys() != owners.keys():
        raise _err('Cut work specs and owner assignments differ')
    participants = set()
    for key, work in specs.items():
        if key != work['work_id']:
            raise _err('Cut work spec differs from its map identity')
        owner = owners[key]
        if type(owner) is not list or len(owner) != 3:
            raise _err('Cut work owner requires allocation, boot and epoch')
        _check_ident(owner[0], 'Cut allocation')
        _check_ident(owner[1], 'Cut boot')
        _check_int(owner[2], 'Cut assignment epoch', 1)
        participants.add(_payload_participant(work))
    if len(participants) != len(specs) or participants != set(p['participants']):
        raise _err('Cut participants differ from original logical works')
    for key, frontier in p['chunk_frontiers'].items():
        if key != frontier['domain_id']:
            raise _err('Cut frontier differs from original domain identity')
    for key, union in p['handoff_completions'].items():
        _check_sha(key, 'Cut handoff work')
        value = union['payload']
        if union['type'] == 'ArtifactRef':
            if value['media_type'] != WORK_COMPLETION_MEDIA:
                raise _err('Cut handoff requires original completion evidence')
        elif (value['work_id'] != key or key in owners and owners[key] !=
                [value['allocation_id'], value['boot_id'], value['assignment_epoch']]
                or key in specs and specs[key].get('chunk') != value.get('chunk')):
            raise _err('Cut inline handoff differs from its original work or owner')
    if not specs and not p['final'] and (not chunk or not p['chunk_frontiers'] and not p['handoff_completions']):
        raise _err('Empty nonfinal cut needs actual frontier or completion evidence')


def _ref_value_key(ref):
    return tuple(ref[name] for name in ('store_id', 'key', 'digest', 'size_bytes', 'media_type'))


def _canonical_root_values(p):
    material = [_ref_value_key(ref) for ref in p['material_roots']]
    evidence = [_ref_value_key(ref) for ref in p['evidence_refs']]
    if material != sorted(set(material)) or evidence != sorted(set(evidence) - set(material)):
        raise _err('RecoveryImage wire roots must already be canonical')
    addresses = {}
    for key in (*material, *evidence):
        if addresses.setdefault(key[:2], key) != key:
            raise _err('Recovery image has conflicting artifact identities')
    return set(material), set(evidence)


def _recovery_direct_roots(p, consumed):
    roots = {_ref_value_key(ref) for ref in p['confirmed_sinks'].values()}
    for key, work in p['cut']['work_specs'].items():
        if key not in consumed:
            for value in work['input_refs']:
                ref = value['payload'] if work.get('chunk') is not None else value
                if work.get('chunk') is not None and value['type'] != 'ArtifactRef':
                    raise _err('Recovery requires reliable material, not runtime transport')
                roots.add(_ref_value_key(ref))
    cursors = list(p['source_vector'])
    for item in p['contributions']:
        discarded = item['work_id'] in consumed
        if not discarded:
            if item.get('local_boundary_ref') is not None:
                roots.add(_ref_value_key(item['local_boundary_ref']))
            roots.update(_ref_value_key(ref) for ref in item['operator_states'].values())
            for ref in item['channels'].values():
                _validate_payload(ref, 'ArtifactRef')
                roots.add(_ref_value_key(ref))
        roots.update(_ref_value_key(ref) for ref in (*item['buffers'], *item['effects'], *item['sinks'].values()))
        cursors.extend(item['sources'])
    for cursor in cursors:
        if cursor['lease_ref'] is not None:
            roots.add(_ref_value_key(cursor['lease_ref']))
        roots.update(_ref_value_key(ref) for ref in cursor['pending_refs'])
    return roots


def _chunk_recovery_roots(p, evidence):
    from .dataflow import WORK_COMPLETION_MEDIA
    cut, frontiers, drained = p['cut'], p['chunk_frontiers'], p['drained_outputs']
    domains = {value['domain_id'] for value in drained}
    from .terminal_prefix import terminal_domain_consumed, terminal_prefix_root_values
    # Read the original v1 material grammar, including roots already pruned
    # before terminal proofs existed. Resume requires the separate v2 gate.
    terminal = terminal_domain_consumed((v['domain_id'], v['completion'], v.get('terminal_prefix')) for v in drained
        if v['schema'] != 'demiflow.drained_domain_output.v1')
    consumed = set()
    for key, work in cut['work_specs'].items():
        chunk, handoff = work.get('chunk'), cut['handoff_completions'].get(key)
        if (chunk is not None and chunk['domain_id'] in domains and handoff is not None
                and (chunk['domain_id'] not in terminal or key in terminal[chunk['domain_id']])
                and handoff['type'] == 'ArtifactRef' and _ref_value_key(handoff['payload']) in evidence):
            frontier = frontiers.get(chunk['domain_id'])
            if frontier is None:
                raise _err('Consumed chunk lacks original frozen domain')
            position = chunk['split_ordinal'], chunk['chunk_ordinal']
            if tuple(frontier['released_position']) <= position < (frontier['next_split_ordinal'], frontier['next_chunk_ordinal']):
                consumed.add(key)
    roots, completed = set(), {}
    def cursor(value):
        if value['lease_ref'] is not None:
            roots.add(_ref_value_key(value['lease_ref']))
        roots.update(_ref_value_key(ref) for ref in value['pending_refs'])
    def material(union):
        if union['type'] != 'ArtifactRef':
            raise _err('Chunk recovery requires reliable material, not live transport')
        roots.add(_ref_value_key(union['payload']))
    def chunk(value):
        material(value['input_ref'])
        cursor(value['start_cursor'])
        cursor(value['end_cursor'])
    def work(value):
        if value.get('chunk') is not None:
            chunk(value['chunk'])
            for ref in value['input_refs']:
                material(ref)
        else:
            roots.update(_ref_value_key(ref) for ref in value['input_refs'])
    def done(key, union):
        if union['type'] != 'ArtifactRef' or union['payload']['media_type'] != WORK_COMPLETION_MEDIA:
            raise _err('Chunk recovery completion must be original reliable evidence')
        ref = union['payload']
        if key in completed and completed[key] != ref:
            raise _err('Chunk recovery repeats work with different completion evidence')
        completed[key] = ref
    for key, value in cut['work_specs'].items():
        if key not in consumed:
            work(value)
    for key, value in cut['handoff_completions'].items():
        done(key, value)
    for frontier in frontiers.values():
        for value in frontier['source_cursors']:
            cursor(value)
        for value in frontier['building_chunks']:
            chunk(value)
        for value in frontier['ready_work']:
            work(value)
        for name in ('completed', 'retained_deliveries'):
            for key, value in frontier[name].items():
                done(key, value)
    for output in drained:
        roots.add(_ref_value_key(output['data_ref']))
        roots.update(_ref_value_key(ref) for ref in terminal_prefix_root_values(output.get('terminal_prefix')))
        for value in (*output['start_cursors'].values(), *output['end_cursors'].values()):
            cursor(value)
    return roots, completed, consumed


def _cross_recoveryimage(p):
    from .chunk_checkpoint import IMAGE_SCHEMA, CUT_SCHEMA, CONTRIBUTION_SCHEMA
    from .transport import reject_runtime_transport
    from .dataflow import WORK_COMPLETION_MEDIA
    reject_runtime_transport(p)
    if p.get('schema') not in (RECOVERY_IMAGE_SCHEMA, IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7):
        return
    material, evidence = _canonical_root_values(p)
    chunk_version = p['schema'] == IMAGE_SCHEMA
    cut = p['cut']
    if p['schema'] == RECOVERY_IMAGE_SCHEMA_V7 and cut.get('schema') != 'demiflow.dataflow_cut_request.v4':
        raise _err('Whole recovery v7 requires its original whole-work cut')
    if chunk_version:
        if cut.get('schema') != CUT_SCHEMA or p['chunk_frontiers'] != cut['chunk_frontiers']:
            raise _err('Chunk image requires its exact original cut and frontier')
        for key, frontier in p['chunk_frontiers'].items():
            if key != frontier['domain_id']:
                raise _err('Chunk image frontier differs from original domain')
        previous = None
        for output in p['drained_outputs']:
            if output.get('terminal_prefix') is not None and output['terminal_prefix']['plan_revision'] != cut['plan_revision']:
                raise _err('Terminal prefix differs from original plan revision')
            key = output['domain_id'], output['sink_id']
            if (output['cut_id'] != cut['cut_id'] or key[0] not in p['chunk_frontiers']
                    or previous is not None and key <= previous):
                raise _err('Drained output requires canonical original cut and domain')
            previous = key
        roots, finished, consumed = _chunk_recovery_roots(p, evidence)
    else:
        if p['chunk_frontiers'] or p['drained_outputs'] or 'work_specs' not in cut:
            raise _err('Whole recovery image requires its original logical-work cut')
        roots, finished, consumed = set(), {}, set()
    seen, participants, active, resumable, whole_finished = set(), set(), set(), set(), {}
    contribution_versions = ((CONTRIBUTION_SCHEMA,) if chunk_version else
        ('demiflow.dataflow_cut_contribution.v5', CUT_CONTRIBUTION_SCHEMA_V7)
        if p['schema'] == RECOVERY_IMAGE_SCHEMA_V7 else
        ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5'))
    for item in p['contributions']:
        key = item.get('work_id')
        if (item.get('schema') not in contribution_versions
                or key in seen or item['participant_id'] in participants):
            raise _err('Recovery image repeats work or carries incompatible contributions')
        seen.add(key)
        participants.add(item['participant_id'])
        if item['cut_id'] == cut['cut_id']:
            work = cut['work_specs'].get(key)
            if (work is None or item['participant_id'] != _payload_participant(work)
                    or cut['work_assignments'][key] != [item['allocation_id'], item['boot_id'], item['assignment_epoch']]
                    or item['final'] != cut['final']
                    or {c['split_id'] for c in item['sources']} != set(work['source_split_ids'])
                    or chunk_version and item.get('chunk') != work.get('chunk')):
                raise _err('Recovery contribution differs from its frozen original work')
            active.add(key)
            if item['completion_ref'] is None:
                resumable.add(key)
        elif chunk_version or key in cut['work_specs']:
            raise _err('Recovery cannot substitute an inherited contribution for active work')
        ref = item['completion_ref']
        if ref is not None:
            if (ref['media_type'] != WORK_COMPLETION_MEDIA or key in finished
                    and (not chunk_version or finished[key] != ref)):
                raise _err('Recovery completion differs from its original evidence')
            finished[key] = ref
            if not chunk_version or item.get('chunk') is None:
                whole_finished[key] = ref
    if active != set(cut['work_specs']) or p['resume_work_ids'] != sorted(resumable):
        raise _err('Recovery active or resumable work coverage differs from original cut')
    if p['completed_work'] != whole_finished:
        raise _err('Recovery completed_work differs from original whole-work evidence')
    finished_roots = {_ref_value_key(ref) for ref in finished.values()}
    if not finished_roots <= material | evidence or not evidence <= finished_roots:
        raise _err('Recovery image has missing or unrelated completion evidence roles')
    roots.update(_recovery_direct_roots(p, consumed))
    if not roots <= material:
        raise _err('Recovery image is missing required reliable material roots')


def _canonical_stream_sha(value):
    """Hash admitted exact JSON using the original canonical bytes, without a buffer."""
    digest = hashlib.sha256()
    escapes = {'"': b'\\"', '\\': b'\\\\', '\b': b'\\b', '\f': b'\\f', '\n': b'\\n', '\r': b'\\r', '\t': b'\\t'}
    def string(text):
        digest.update(b'"')
        for char in text:
            digest.update(escapes.get(char) or (('\\u%04x' % ord(char)).encode('ascii')
                if ord(char) < 32 else char.encode('utf8')))
        digest.update(b'"')
    def walk(item):
        if type(item) is dict:
            digest.update(b'{')
            for index, key in enumerate(sorted(item)):
                if index:
                    digest.update(b',')
                string(key)
                digest.update(b':')
                walk(item[key])
            digest.update(b'}')
        elif type(item) in (list, tuple):
            digest.update(b'[')
            for index, child in enumerate(item):
                if index:
                    digest.update(b',')
                walk(child)
            digest.update(b']')
        elif type(item) is str:
            string(item)
        else:
            digest.update(b'null' if item is None else b'true' if item is True else
                          b'false' if item is False else repr(item).encode('ascii'))
    walk(value)
    return digest.hexdigest()


def _cross_domainproof(p):
    if not p.get('online_reclamation', False):
        if any(p.get(name) is not None for name in ('reclamation_protocol', 'root_identity', 'capability_digest')):
            raise _err('Domain without online reclamation cannot carry a capability')
        return
    if not p['durable']:
        raise _err('Online reclamation requires original durable access')
    _check_ident(p['reclamation_protocol'], 'Reclamation protocol')
    _check_sha(p['capability_digest'], 'Reclamation capability digest')
    root = p['root_identity']
    if type(root) is not dict or not root:
        raise _err('Reclamation capability requires its nonempty original root identity')
    # Match the original declaration's exact document limit and extra depth 8.
    # No DTO, document encoder or provider hook is needed for this comparison.
    from types import SimpleNamespace
    try:
        projection = _Projection(SimpleNamespace(max_control_bytes=65536, max_depth=10), emit=False, exact_only=True)
        projection.json(root, 1)
        def check(value, depth=0):
            if depth > 8:
                raise _err('Reclamation identity exceeds depth budget')
            if type(value) in (dict, list):
                if len(value) > 16384:
                    raise _err('Reclamation identity collection exceeds budget')
                for child in value.values() if type(value) is dict else value:
                    check(child, depth + 1)
        check(root)
    except DataflowError as exc:
        raise _err('Reclamation root identity exceeds its original bounded document') from exc
    if p['capability_digest'] != _canonical_stream_sha([p['reclamation_protocol'], root]):
        raise _err('Reclamation capability digest differs')


def _validate_record_material_reference(value):
    if type(value) is not dict:
        raise _err('Record material reference must be a closed object')
    if set(value) == {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
        _validate_payload(value, 'ArtifactRef')
        return
    if set(value) != {'kind', 'provider', 'store_id', 'object_ref', 'size_bytes', 'domain', 'retention'}:
        raise _err('External material fields are not closed')
    _validate_field(value['kind'], ('lit', 'external_content'), 'External content kind')
    _check_ident(value['provider'], 'External content provider')
    _check_ident(value['store_id'], 'External content store')
    _check_int(value['size_bytes'], 'External content size', 0)
    _validate_field(value['retention'], _e({'provider_persistent', 'engine_owned'}), 'External retention')
    ref, domain = value['object_ref'], value['domain']
    if type(ref) is not dict or set(ref) != {'uri', 'sha256'}:
        raise _err('External content object reference fields are not closed')
    _check_text(ref['uri'], 'External content URI', 4096)
    _check_sha(ref['sha256'], 'External content digest')
    from urllib.parse import urlsplit
    try:
        if any(ord(char) < 32 or ord(char) == 127 for char in ref['uri']) or not urlsplit(ref['uri']).scheme:
            raise ValueError('invalid scheme or control character')
    except ValueError as exc:
        raise _err('External content requires an explicit valid URI') from exc
    if type(domain) is not dict or set(domain) != {field.name for field in dataclasses.fields(DomainProof)}:
        raise _err('External material requires its complete original DomainProof')
    _validate_payload(domain, 'DomainProof')
    if not domain['durable'] or domain['store_id'] != value['store_id']:
        raise _err('External content requires its original durable store domain')


def _cross_quota_grant(payload):
    if payload['concurrency'] is None and payload['rate_shares'] is None:
        raise _err('Request grant has no quota')
    if (payload['rate_shares'] is None) != (payload['period_s'] is None):
        raise _err('Request rate grant requires both shares and period')


def _cross_request_return(payload):
    if not (payload['idle_concurrency'] or payload['return_rate']):
        raise _err('Request return must release an actual quota dimension')


def _cross_quota_limit(payload):
    if payload['concurrency'] is None and payload['rate'] is None:
        raise _err('Quota limit needs at least one finite dimension')


def _cross_quota_rule(payload):
    from .request_shares import _RESOURCE_KINDS
    if not payload['selector'] or not payload['selector'].keys() <= _RESOURCE_KINDS:
        raise _err('Quota selector has no roles or an unknown role')


def _request_resource_identity(payload):
    from .request_shares import _identifier
    value = payload['quota_identity']
    if payload['kind'] != 'egress' or payload['egress_identity_kind'] == 'entry':
        _identifier(value)
        return value
    if payload['egress_identity_kind'] != 'ip' or '%' in value:
        raise _err('Egress requires a stable IP or entry identity')
    import ipaddress
    try:
        address = ipaddress.ip_address(value)
    except ValueError as exc:
        raise _err('Egress IP identity is not a valid address') from exc
    return str(getattr(address, 'ipv4_mapped', None) or address)


def _cross_request_resource(p):
    from .request_shares import _RESERVED_HEADERS, _POOL_MEMBER_KINDS, request_origin
    kind = p['kind']
    _request_resource_identity(p)
    if kind != 'egress' and (p['proxy'] is not None or p['egress_identity_kind'] is not None):
        raise _err('Only an egress can declare a proxy or identity kind')
    header, prefix = p['credential_header'], p['credential_prefix']
    if kind != 'account':
        if p['credential_ref'] is not None or header != 'Authorization' or prefix != 'Bearer ':
            raise _err('Only an account can declare credential fields')
    elif (re.fullmatch(r"[!#$%&'+*.^_0-9a-zA-Z|~\-]{1,128}", header) is None
            or header.lower() in _RESERVED_HEADERS or any(not 32 <= ord(c) <= 126 for c in prefix)):
        raise _err('Invalid or reserved request credential header')
    if p['origins'] and kind not in ('account', 'target'):
        raise _err('Only account and target declarations accept origins')
    if (kind == 'target' or p['credential_ref'] is not None) and not p['origins']:
        raise _err('Request target or credential requires explicit origins')
    if kind == 'replica':
        request_origin(p['endpoint'], endpoint=True)
    elif p['endpoint'] is not None:
        raise _err('Only a service replica can declare an endpoint')
    if kind != 'pool':
        if p['members'] or p['member_kind'] is not None or p['allowed_pairs'] is not None:
            raise _err('Only a request pool can declare members or pairs')
    elif not p['members'] or p['member_kind'] not in _POOL_MEMBER_KINDS:
        raise _err('Request pool requires nonempty same-kind members')
    elif p['allowed_pairs'] is not None and p['member_kind'] == 'replica':
        raise _err('A replica pool cannot configure account/egress pairs')


def _cross_request_bindings(payload):
    resources = payload['resources']
    pools = {}
    for pool_id, pool in resources.items():
        if pool['kind'] != 'pool':
            continue
        for member_id in pool['members']:
            member = resources.get(member_id)
            if member is None or member['kind'] != pool['member_kind']:
                raise _err('Request pool references an unknown or wrong-kind member')
            key = member['kind'], _request_resource_identity(member)
            pools.setdefault(key, set()).add(pool_id)
    expected = {name: sorted(related) for name, item in resources.items()
                if (related := pools.get((item['kind'], _request_resource_identity(item))))}
    if {name: sorted(items) for name, items in payload['member_pools'].items()} != expected:
        raise _err('Request bindings omit or alter the exact member pool index')


def _check_request_declaration_budget(payload, bounds):
    count = len(payload['policies']) + len(payload['resources'])
    count += sum(len(policy['quotas']) for policy in payload['policies'].values())
    maximum = bounds if type(bounds) is int else bounds.max_nodes
    if count > maximum:
        raise _budget_err('Request declarations exceed their control bound')


def _cross_share_reclaim(payload):
    dimensions = payload['dimensions']
    if (not dimensions or set(dimensions) - {'concurrency', 'rate'}
            or payload['control_kind'] == 'execution' and dimensions != ['concurrency']):
        raise _err('Invalid share reclaim dimensions')


_CROSS_VALIDATORS = {
    'RequestShareRequest': lambda p: _cross_request_wait(p, 'request'),
    'RequestShareWakeup': lambda p: _cross_request_wait(p, 'wakeup'),
    'RequestShareCancel': lambda p: _cross_request_wait(p, 'cancel'),
    'ResidencyPlan': lambda p: _cross_residency(p),
    'DomainProof': _cross_domainproof,
    'ProgramLoadFacts': _cross_program_load,
    'DataflowGraph': _cross_graph,
    'PhysicalDataflow': _cross_physical,
    'WorkerLease': _cross_workerlease,
    'PartitionWork': _cross_partitionwork,
    'WorkChunk': _cross_workchunk,
    'ChunkPolicy': _cross_chunkpolicy,
    'ChunkFrontier': _cross_chunkfrontier,
    'DrainedDomainOutput': _cross_drained,
    'WorkCompletion': _cross_workcompletion,
    'CutContribution': _cross_cutcontribution,
    'QuotaLimit': _cross_quota_limit,
    'QuotaRule': _cross_quota_rule,
    'RequestResourceDeclaration': _cross_request_resource,
    'RequestBindings': _cross_request_bindings,
    'ExecutionShareReclaim': _cross_share_reclaim,
    'RequestShareReclaim': _cross_share_reclaim,
    'SourceCursor': _cross_sourcecursor,
    'BlockPartition': _cross_blockpartition,
    'ValueEdge': _cross_valueedge,
    'RuntimePolicy': _cross_runtimepolicy,
    'HostDescriptor': _cross_hostdescriptor,
    'ExchangeSpec': _cross_exchange,
    'QuotaGrant': _cross_quota_grant,
    'RequestShareReturn': _cross_request_return,
    'Distribution': _cross_distribution,
    "TerminalResult": _cross_terminalresult,
    "RunResult": _cross_runresult,
    "WorkerAssignment": _cross_transport_assignment,
    "TransportEndpoint": _cross_transportendpoint,
    "TransferBlock": _cross_transferblock,
    "Record": _cross_record,
    "SourcePoll": _cross_sourcepoll,
    "WorkerEvent": _cross_workerevent,
    "ArtifactCommand": _cross_artifactcommand,
    "ControlReply": _cross_controlreply,
    "NativeJournalReply": _cross_journalreply,
    "NativeJournalCommand": _cross_native_command,
    "ScheduleChoice": _cross_schedulechoice,
    "StageSpec": _cross_stagespec,
    "FiniteScope": _cross_finitescope,
    "CutRequest": _cross_cutrequest,
    "RecoveryImage": _cross_recoveryimage,
}


def _construct_field(value, spec, label, *, wire_schema=None):
    kind = spec[0]
    if kind == 'source_usage':
        from .execution_shares import _construct_source_window_usage
        return _construct_source_window_usage(value)
    if kind in ('opt_secret', 'request_proxy'):
        if type(value) is dict:
            from demiflow.secrets import Secret
            return Secret(value['secret_env'])
        return value
    if kind == 'share_dtomap':
        return {key: _construct_payload(item, spec[1], wire_schema=wire_schema) for key, item in value.items()}
    if kind == 'share_pairs':
        return None if value is None else tuple(tuple(item) for item in value)
    if kind == 'request_origins':
        return tuple(value)
    if kind == 'union':
        return _construct_payload(value['payload'], value['type'], wire_schema=wire_schema)
    if kind == 'unions':
        return tuple(_construct_field(item, ('union', spec[1]), label, wire_schema=wire_schema) for item in value)
    if kind == 'unionmap':
        return {key: _construct_field(item, ('union', spec[1]), label, wire_schema=wire_schema) for key, item in value.items()}
    if kind in ('position', 'share_holder', 'share_idents'):
        return tuple(value)
    if kind == 'chunkchannels':
        return {key: {name: _construct_field(item[name], field, label + '.' + name, wire_schema=wire_schema)
                      for name, field in _CHUNK_CHANNEL_FIELDS} for key, item in value.items()}
    if kind == "runref":
        return RunRef(**value)
    if kind == 'dtomap':
        return {key: _construct_payload(item, spec[1], wire_schema=wire_schema) for key, item in value.items()}
    if kind in ("ref",):
        return _construct_payload(value, "ArtifactRef", wire_schema=wire_schema)
    if kind == "opt_ref":
        return None if value is None else _construct_payload(value, "ArtifactRef", wire_schema=wire_schema)
    if kind == "refs":
        return tuple(_construct_payload(v, "ArtifactRef", wire_schema=wire_schema) for v in value)
    if kind in ("refmap", "source_refmap"):
        return {k: _construct_payload(v, "ArtifactRef", wire_schema=wire_schema) for k, v in value.items()}
    if kind == "dto":
        return _construct_payload(value, spec[1], wire_schema=wire_schema)
    if kind == "opt_dto":
        return None if value is None else _construct_payload(value, spec[1], wire_schema=wire_schema)
    if kind == "dtos":
        return tuple(_construct_payload(v, spec[1], wire_schema=wire_schema) for v in value)
    if kind == "profile":
        return _construct_profile(value, label)
    if kind == "profiles":
        return tuple(_construct_profile(v, label) for v in value)
    if kind == "opt_writeresult":
        return None if value is None else WriteResult(**value)
    if kind == "opt_reservation":
        return None if value is None else (value[0], {k: tuple(v) for k, v in value[1].items()})
    if kind in ("strs", "texts"):
        return tuple(value)
    if kind == "strs_nested":
        return tuple(tuple(group) for group in value)
    return value


def _construct_profile(value, label):
    return ResourceProfile(
        requests=value["requests"],
        limits=value.get("limits"),
        requirements=value.get("requirements"),
    )


def _construct_payload(payload, type_name, *, wire_schema=None):
    entry = _WIRE_TYPES[type_name]
    cls = entry[0]
    fields = _wire_fields(type_name, payload, wire_schema=wire_schema)
    kwargs = {}
    for name, spec in fields:
        optional = (type_name, name) in {("StageSpec", "kernel_memory_bytes"), ("Record", "schema_ref"), ("Record", "block_partition"), ("RuntimePolicy", "max_active_workers"), ("RuntimePolicy", "native_limits"), ("RuntimePolicy", "worker_mode"), ("WorkerAssignment", "native_limits")}
        value = payload.get(name) if optional else payload[name]
        kwargs[name] = _construct_field(value, spec, type_name + "." + name, wire_schema=wire_schema)
    if type_name == 'WorkerAssignment' and 'diagnostics' in kwargs:
        kwargs['diagnostics'] = tuple(tuple(item) for item in kwargs['diagnostics'])
    if type_name == "TerminalResult" and "write_receipts" not in kwargs:
        # Old fields remain readable without becoming a new executable result.
        from .dataflow import _HistoricalTerminalResult
        cls = _HistoricalTerminalResult
    return cls(**kwargs)


_JSON_MAPPING_TYPES = (dict, MappingProxyType)
_JSON_SEQUENCE_TYPES = (tuple, list)


class _Projection:
    """Two passes over exact passive values: admit, then allocate the projection."""
    def __init__(self, bounds, *, emit, exact_only=False):
        self.bounds, self.emit = bounds, emit
        self.exact_only = exact_only
        self.nodes = self.size = self.legacy = 0
        self.requires_peak_admission = False

    def add(self, size, legacy=0):
        self.size += size
        self.legacy += legacy
        if self.size > self.bounds.max_control_bytes or not self.exact_only and self.legacy > self.bounds.max_control_bytes:
            raise _budget_err('wire projection exceeds control byte budget')

    def text(self, value):
        if type(value) is not str:
            raise _err('wire projection keys must be strings')
        if len(value) + 2 + self.size > self.bounds.max_control_bytes:
            raise _budget_err('wire projection exceeds control byte budget')
        ascii_text = value.isascii()
        width = len(value) if ascii_text else 0
        if not ascii_text:
            for char in value:
                code = ord(char)
                if 0xD800 <= code <= 0xDFFF:
                    raise _err('Wire text contains an invalid Unicode scalar')
                width += 1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4
                if width + 2 + self.size > self.bounds.max_control_bytes:
                    raise _budget_err('wire projection exceeds control byte budget')
        self.add(width + 2)
        if _JSON_ESCAPES.search(value) is None:
            return width
        for match in _JSON_ESCAPES.finditer(value):
            self.add(1 if match.group() in '\"\\\b\f\n\r\t' else 5)
        return width

    def node(self, depth, count=None):
        self.nodes += 1
        if self.nodes + (count or 0) > _WIRE_MAX_NODES:
            raise _budget_err('wire projection exceeds node budget')
        # The enclosing frame is depth 0; the projected payload is depth 1.
        if depth - 1 > self.bounds.max_depth or count is not None and depth + 1 > self.bounds.max_depth:
            raise _budget_err('wire projection exceeds depth budget')

    def mapping(self, count, items, project, depth):
        self.node(depth, count)
        self.add(2 + max(0, count - 1) + count, 2 + 3 * count)
        result = {} if self.emit else None
        for key, value in items:
            width = self.text(key)
            self.add(0, width + 3)
            child = project(value, depth + 1)
            if self.emit:
                result[key] = child
        return result

    def sequence(self, value, project, depth):
        if type(value) not in _JSON_SEQUENCE_TYPES:
            raise _err('wire projection requires a builtin sequence')
        count = len(value)
        self.node(depth, count)
        self.add(2 + max(0, count - 1), 2 + count)
        result = [] if self.emit else None
        for item in value:
            child = project(item, depth + 1)
            if self.emit:
                result.append(child)
        return result

    def plain_map(self, value, project, depth):
        mapping = _plain_mapping(value)
        if mapping is None:
            raise _err('wire projection requires a builtin mapping backing')
        return self.mapping(len(mapping), mapping.items(), project, depth)

    def json(self, value, depth):
        kind = type(value)
        if kind in _JSON_MAPPING_TYPES:
            return self.plain_map(value, self.json, depth)
        if kind in _JSON_SEQUENCE_TYPES:
            return self.sequence(value, self.json, depth)
        self.node(depth)
        if kind is str:
            width = self.text(value)
            self.add(0, width + 2)
        elif value is None or kind is bool:
            self.add(4 if value is None or value is True else 5, 5)
        elif kind is int:
            if value.bit_length() > 4 * (self.bounds.max_control_bytes - self.size):
                raise _budget_err('Wire integer exceeds projection budget')
            try:
                width = len(str(value))
            except ValueError as exc:
                raise _budget_err('Wire integer exceeds decimal conversion bound') from exc
            self.add(width, 32)
        elif kind is float:
            if not math.isfinite(value):
                raise _err('wire projection must contain finite Json')
            self.add(len(repr(value)), 32)
        else:
            raise _err('wire projection requires exact passive values')
        return value if self.emit else None

    def fixed(self, fields, depth, *, wire_schema=None):
        return self.mapping(len(fields), fields,
            lambda pair, d: self.field(pair[0], pair[1], d, wire_schema=wire_schema), depth)

    def field(self, value, spec, depth, *, wire_schema=None):
        kind = spec[0]
        if kind == 'source_usage':
            from .execution_shares import SourceWindowGrant, SourceWindowUsage
            if type(value) not in _JSON_SEQUENCE_TYPES or len(value) > self.bounds.max_pending_events:
                raise _budget_err('Source usage exceeds original pending-event bound')
            def usage(item, d):
                if type(item) is not SourceWindowUsage or type(item.grant) is not SourceWindowGrant:
                    raise _err('Source usage requires exact passive values')
                # Use the same preflight projector; do not allocate JSON copies
                # of a whole usage array before admitting its wire workspace.
                return self.mapping(3, (
                    ('grant', item.grant), ('consumed_rows', item.consumed_rows),
                    ('consumed_bytes', item.consumed_bytes)),
                    lambda field, level: self.fixed(tuple((name, (getattr(field, name), _J))
                        for name in ('grant_id', 'rows', 'bytes')), level)
                        if type(field) is SourceWindowGrant else self.json(field, level), d)
            return self.sequence(value, usage, depth)
        dto = lambda item, d: self.payload(item, spec[1], d, wire_schema=wire_schema)
        artifact = lambda item, d: self.payload(item, 'ArtifactRef', d, wire_schema=wire_schema)
        union = lambda item, d: self.field(item, ('union', spec[1]), d, wire_schema=wire_schema)
        if value is None:
            return self.json(None, depth)
        if kind in ('opt_secret', 'request_proxy'):
            from demiflow.secrets import Secret
            if type(value) is Secret:
                return self.fixed((('secret_env', (value.env, _J)),), depth)
        if kind == 'union':
            name = type(value).__name__
            if name not in spec[1] or type(value) is not _WIRE_TYPES[name][0]:
                raise _err('Typed union requires an exact frozen DTO')
            return self.fixed((('type', (name, _J)), ('payload', (value, _dto(name)))), depth,
                              wire_schema=wire_schema)
        if kind == 'unions':
            return self.sequence(value, union, depth)
        if kind == 'unionmap':
            return self.plain_map(value, union, depth)
        if kind in ('share_dtomap', 'dtomap'):
            return self.plain_map(value, dto, depth)
        if kind in ('dto', 'opt_dto'):
            return dto(value, depth)
        if kind == 'dtos':
            return self.sequence(value, dto, depth)
        if kind in ('ref', 'opt_ref'):
            return artifact(value, depth)
        if kind == 'refs':
            return self.sequence(value, artifact, depth)
        if kind in ('refmap', 'source_refmap'):
            return self.plain_map(value, artifact, depth)
        if kind == 'chunkchannels':
            def channel(item, d):
                mapping = _plain_mapping(item)
                if (mapping is None or len(mapping) != len(_CHUNK_CHANNEL_FIELDS)
                        or set(mapping) != {name for name, _ in _CHUNK_CHANNEL_FIELDS}):
                    raise _err('Chunk channel requires its exact passive fields')
                return self.fixed(tuple((name, (mapping[name], field)) for name, field in _CHUNK_CHANNEL_FIELDS),
                                  d, wire_schema=wire_schema)
            return self.plain_map(value, channel, depth)
        if kind == 'runref':
            if type(value) is not RunRef:
                raise _err('Run reference requires the original passive RunRef')
            return self.fixed((('directory', (value.directory, _J)), ('run_id', (value.run_id, _J))), depth)
        if kind == 'profile':
            if type(value) is not ResourceProfile:
                raise _err('Resource profile requires an exact passive ResourceProfile')
            fields = tuple((name, (getattr(value, name), _J))
                           for name in ('requests', 'limits', 'requirements') if getattr(value, name) is not None)
            return self.fixed(fields, depth)
        if kind == 'profiles':
            return self.sequence(value, lambda item, d: self.field(item, _P, d), depth)
        if kind == 'opt_writeresult':
            if type(value) is not WriteResult:
                raise _err('Write result requires an exact passive WriteResult')
            return self.fixed(tuple((name, (getattr(value, name), _J)) for name in
                ('written_rows', 'failed_rows', 'blocks_written', 'target', 'metadata')), depth)
        return self.json(value, depth)

    def payload(self, value, type_name, depth, *, wire_schema=None):
        if type_name not in _WIRE_TYPES or type(value) is not _WIRE_TYPES[type_name][0]:
            raise _err('Wire projection requires the exact registered frozen DTO')
        if type_name == 'Record':
            from .buffer_layout import BufferRowRef
            if value.material_refs:
                raise _err('material-bearing Record requires the versioned record document')
            if type(value.inline) is BufferRowRef:
                raise _err('native row views require an explicit buffer layout or record document')
        # Only field-selection facts are read. Never copy an unbounded __dict__.
        shape = vars(value)
        if ((type_name == 'PhysicalDataflow' and (value.physical_compositions is not None or value.control_layout is not None
                                               or value.operator_checkpoint is not None))
                or (type_name == 'WorkerAssignment' and value.physical_binding is not None)
                or (type_name == 'WorkCompletion' and (value.work_satisfaction is not None or value.work_satisfactions is not None))
                or (type_name == 'ArtifactCommand' and value.kernel_scope is not None)
                or (type_name == 'WorkerEvent' and (value.kind in ('work_satisfaction','work_frontier', 'artifact_read')
                    or value.kind=='artifact' and (value.payload or {}).get('kernel_scope') is not None))):
            self.requires_peak_admission = True
        if type_name == 'ExchangeSpec':
            shape = {'distribution': value.distribution}
            if value.chunk_domain_id is not None:
                shape['chunk_domain_id'] = value.chunk_domain_id
        if type_name == 'HostDescriptor':
            shape = {name: getattr(value, name) for name in ('source_domains', 'online_reclamation_domains')
                     if value.source_domains or value.online_reclamation_domains}
            if value.shared_memory:
                shape['shared_memory'] = True
            if value.browser_network is not None:shape['browser_network']=value.browser_network
        if type_name == 'DomainProof' and not value.online_reclamation:
            shape = {}
        fields = _wire_fields(type_name, shape, wire_schema=wire_schema)
        optional = {'Record': {'schema_ref', 'block_partition'},
                    'RuntimePolicy': {'max_active_workers', 'native_limits', 'worker_mode'},
                    'StageSpec': {'kernel_memory_bytes'}, 'WorkerAssignment': {'native_limits'}}.get(type_name, ())
        selected = tuple((name, (getattr(value, name), spec)) for name, spec in fields
                         if name not in optional or getattr(value, name) is not None)
        return self.fixed(selected, depth, wire_schema=wire_schema)


def _project_field(value, spec, *, bounds: Bounds, wire_schema=None, _state=None):
    _check_bounds(bounds)
    if _state is not None:
        projector, depth = _state
        return projector.field(value, spec, depth, wire_schema=wire_schema)
    _Projection(bounds, emit=False).field(value, spec, 1, wire_schema=wire_schema)
    return _Projection(bounds, emit=True).field(value, spec, 1, wire_schema=wire_schema)


def _project_payload(value, type_name, *, bounds: Bounds, wire_schema=None, _state=None):
    _check_bounds(bounds)
    if _state is not None:
        projector, depth = _state
        return projector.payload(value, type_name, depth, wire_schema=wire_schema)
    return _project_payload_size(value, type_name, bounds=bounds, wire_schema=wire_schema)[0]


def _project_payload_size(value, type_name, *, bounds, wire_schema=None):
    """Admit while copying ordinary messages; preflight versioned owners."""
    # Ordinary event/reply fields contain only closed JSON and ArtifactRefs.
    # The projector admits each empty container, node, key and scalar before
    # retaining it; strings remain shared immutable leaves. A second complete
    # traversal adds no byte/depth/node protection to these bounded copies.
    # Owners requiring the historical whole-tree resident proof keep it.
    incremental = (type_name == 'ControlReply' or type_name == 'WorkerEvent'
        and type(value) is WorkerEvent
        and value.kind not in ('work_satisfaction', 'work_frontier', 'artifact_read')
        and not (value.kind == 'artifact' and (value.payload or {}).get('kernel_scope') is not None))
    if not incremental:
        proof = _Projection(bounds, emit=False)
        proof.payload(value, type_name, 1, wire_schema=wire_schema)
        if proof.requires_peak_admission and 6*(2048*proof.nodes+8*proof.size)+4*proof.size > bounds.max_resident_bytes:
            raise _budget_err('Versioned contract projection exceeds its original copy/codec workspace')
    projection = _Projection(bounds, emit=True)
    payload = projection.payload(value, type_name, 1, wire_schema=wire_schema)
    return payload, projection.size


def _project_frame(value, type_name, *, bounds):
    """Compose the original envelope with the private payload's measured size.

    Projection enforces the original payload byte, legacy, node and
    container-depth limits. The detached result contains only private builtin
    containers and immutable scalars. Measuring that same tree a third time
    adds no admission; only the enclosing frame's bytes remain to be charged.
    """
    payload, size = _project_payload_size(value, type_name, bounds=bounds)
    frame = {"schema": _frame_schema(type_name, payload), "type": type_name, "payload": {}}
    size += _measure_document(frame, bounds) - 2
    if size > bounds.max_control_bytes:
        raise _budget_err('wire frame exceeds control byte budget')
    frame['payload'] = payload
    return frame, size


def _walk_budget(value, max_depth, depth=0, state=None):
    if state is None:
        state = [0, 0]
    state[0] += 1
    if state[0] > _WIRE_MAX_NODES:
        raise _budget_err("wire frame exceeds node budget")
    if depth > max_depth:
        raise _budget_err("wire frame exceeds depth budget")
    kind = type(value)
    if kind is dict:
        state[1] += 2 + 3 * len(value)
        for key, item in value.items():
            if type(key) is not str:
                raise _err("wire frame keys must be strings")
            state[1] += len(key.encode("utf-8")) + 3
            _walk_budget(item, max_depth, depth + 1, state)
    elif kind is list:
        state[1] += 2 + len(value)
        for item in value:
            _walk_budget(item, max_depth, depth + 1, state)
    elif kind is str:
        state[1] += len(value.encode("utf-8")) + 2
    elif kind is bool or value is None:
        state[1] += 5
    elif kind in (int, float):
        state[1] += 32
    else:
        raise _err("wire frame must be finite Json")
    return state


def _scan_depth(raw, max_depth):
    depth = 0
    in_string = False
    escaped = False
    for byte in raw:
        if in_string:
            if escaped:
                escaped = False
            elif byte == 0x5C:
                escaped = True
            elif byte == 0x22:
                in_string = False
            continue
        if byte == 0x22:
            in_string = True
        elif byte in (0x5B, 0x7B):
            depth += 1
            if depth > max_depth:
                raise _budget_err("wire frame exceeds depth budget")
        elif byte in (0x5D, 0x7D):
            depth -= 1


def _reject_constant(token):
    raise _err("wire frame must not contain NaN/Infinity")


def _no_duplicate_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise _err("wire frame has duplicate key " + key)
        obj[key] = value
    return obj


def _check_type_name(type_name):
    if type(type_name) is not str or type_name not in _WIRE_TYPES:
        raise _err("unknown wire type " + str(type_name))


def _check_bounds(bounds):
    if not isinstance(bounds, Bounds):
        raise _err("bounds must be a Bounds")


def validate_dataflow_record(value, *, type_name: str, bounds: Bounds) -> None:
    _check_type_name(type_name)
    _check_bounds(bounds)
    cls = _WIRE_TYPES[type_name][0]
    if isinstance(value, cls):
        frame, _ = _project_frame(value, type_name, bounds=bounds)
        payload = frame['payload']
    elif type(value) is dict:
        payload = value
        if type_name == "TerminalResult" and "write_receipts" not in payload:
            raise _err("New TerminalResult payload requires write_receipts")
        frame = {"schema": _frame_schema(type_name, payload), "type": type_name, "payload": payload}
        _measure_document(frame, bounds)
    else:
        raise _err(type_name + " must be a frozen DTO or a closed payload object")
    _validate_payload(payload, type_name, wire_schema=frame['schema'])
    _check_runtime_value_budget(payload, type_name, bounds)


def encode_wire(value: object, *, type_name: str, bounds: Bounds) -> bytes:
    _check_type_name(type_name)
    _check_bounds(bounds)
    cls = _WIRE_TYPES[type_name][0]
    if not isinstance(value, cls):
        raise _err(type_name + " encode requires the frozen DTO instance")
    frame, size = _project_frame(value, type_name, bounds=bounds)
    payload = frame['payload']
    _validate_payload(payload, type_name, wire_schema=frame['schema'])
    _check_runtime_value_budget(payload, type_name, bounds)
    raw = json.dumps(
        frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    if len(raw) != size:
        raise _err("wire frame size differs from admission")
    return raw


def _frame_payload(frame, type_name):
    if type(frame) is not dict or set(frame) != {"schema", "type", "payload"}:
        raise _err("wire frame must have closed schema/type/payload")
    if type(frame['payload']) is not dict:
        raise _err('wire payload must be a closed object')
    if type(frame["schema"]) is not str or frame["schema"] != _frame_schema(type_name, frame["payload"]):
        raise _err("unsupported wire schema")
    if type(frame["type"]) is not str or frame["type"] != type_name:
        raise _err("wire type mismatch: expected " + type_name)
    return frame["payload"]


def _measure_document(frame, bounds):
    """Count the full canonical frame before any encoded copy is allocated.

    The same walk keeps the original payload conservative estimate/node
    ceiling and counts exact UTF-8, escaping and envelope bytes;
    container depth matches the raw decoder's pre-parse scan.
    """
    size = 0
    legacy = [0, 0]  # Same payload node/estimate accounting as _walk_budget.
    def add(amount):
        nonlocal size
        size += amount
        if size > bounds.max_control_bytes:
            raise _budget_err("wire frame exceeds control byte budget")

    def string(value):
        # UTF-8 needs at least one byte/codepoint. Reject an indivisible string
        # before creating even its bounded UTF-8 view; never create escaped raw.
        if len(value) + size + 2 > bounds.max_control_bytes:
            raise _budget_err("wire frame exceeds control byte budget")
        # Most control fields are ASCII identifiers. Their codepoint length is
        # already the exact UTF-8 width; do not allocate another bytes object.
        if value.isascii():
            utf8_bytes = len(value)
        else:
            utf8_bytes = 0
            for char in value:
                code = ord(char)
                if 0xD800 <= code <= 0xDFFF:
                    raise _err('Wire text contains an invalid Unicode scalar')
                utf8_bytes += 1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4
                if utf8_bytes + size + 2 > bounds.max_control_bytes:
                    raise _budget_err('wire frame exceeds control byte budget')
        add(utf8_bytes + 2)
        if _JSON_ESCAPES.search(value) is None:
            return utf8_bytes
        for match in _JSON_ESCAPES.finditer(value):
            char = match.group()
            add(1 if char in '\"\\\b\f\n\r\t' else 5)
        return utf8_bytes

    def walk(value, depth, in_payload=False):
        if in_payload:
            legacy[0] += 1
            if legacy[0] > _WIRE_MAX_NODES:
                raise _budget_err('wire frame exceeds node budget')
            if depth - 1 > bounds.max_depth:
                raise _budget_err('wire frame exceeds depth budget')
        kind = type(value)
        if kind in (dict, list):
            if depth + 1 > bounds.max_depth:
                raise _budget_err("wire frame exceeds depth budget")
            if kind is dict:
                if in_payload:
                    legacy[1] += 2 + 3 * len(value)
                add(2 + max(0, len(value) - 1) + len(value))
                for key, item in value.items():
                    if type(key) is not str:
                        raise _err("wire frame keys must be strings")
                    key_bytes = string(key)
                    if in_payload:
                        legacy[1] += key_bytes + 3
                    walk(item, depth + 1, in_payload or depth == 0 and key == "payload")
            else:
                if in_payload:
                    legacy[1] += 2 + len(value)
                add(2 + max(0, len(value) - 1))
                for item in value:
                    walk(item, depth + 1, in_payload)
        elif kind is str:
            width = string(value)
            if in_payload:
                legacy[1] += width + 2
        elif value is None:
            if in_payload:
                legacy[1] += 5
            add(4)
        elif kind is bool:
            if in_payload:
                legacy[1] += 5
            add(4 if value else 5)
        elif kind is int:
            if in_payload:
                legacy[1] += 32
            # A decimal digit needs fewer than four bits. Avoid converting an
            # integer that cannot possibly fit the remaining byte allowance.
            if value.bit_length() > 4 * (bounds.max_control_bytes - size):
                raise _budget_err("wire frame exceeds control byte budget")
            try:
                width = len(str(value))
            except ValueError as exc:
                raise _budget_err('Wire integer exceeds the decimal conversion bound') from exc
            add(width)
        elif kind is float:
            if in_payload:
                legacy[1] += 32
            if not math.isfinite(value):
                raise _err("wire frame must not contain NaN/Infinity")
            add(len(repr(value)))
        else:
            raise _err("wire frame must be finite Json")
        if legacy[1] > bounds.max_control_bytes:
            raise _budget_err("wire frame exceeds control byte budget")
    try:
        walk(frame, 0)
        return size
    finally:
        walk = None


def decode_wire_document(frame: dict, *, type_name: str, bounds: Bounds) -> object:
    """Validate an already decoded JSON frame without an encode/decode detour.

    This is the same wire authority as decode_wire, with exact canonical frame
    size/depth checking because there is no incoming byte string to measure.
    Byte carriers must keep decode_wire so duplicate JSON keys are still rejected.
    """
    _check_type_name(type_name)
    _check_bounds(bounds)
    payload = _frame_payload(frame, type_name)
    if type_name == 'PhysicalDataflow' and frame['schema'] in (WIRE_SCHEMA, 'demiflow.runtime_wire.v4'):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Historical physical plans are read-only projections')
    _measure_document(frame, bounds)
    _validate_payload(payload, type_name, wire_schema=frame['schema'])
    _check_runtime_value_budget(payload, type_name, bounds)
    return _construct_payload(payload, type_name, wire_schema=frame['schema'])


def recovery_image_roots(image, *, bounds: Bounds) -> tuple[tuple[ArtifactRef, ...], tuple[ArtifactRef, ...]]:
    """Read material/evidence roles from the explicit reliable v5/v6/v7 shapes."""
    from .chunk_checkpoint import IMAGE_SCHEMA
    from types import MappingProxyType
    _check_bounds(bounds)
    if type(image) is RecoveryImage:
        payload = _project_payload(image, 'RecoveryImage', bounds=bounds)
    elif type(image) is dict:
        payload = image
    elif type(image) is MappingProxyType:
        _Projection(bounds, emit=False).json(image, 1)
        payload = _Projection(bounds, emit=True).json(image, 1)
    else:
        raise _err('RecoveryImage root extraction requires a DTO or its closed payload')
    if payload.get('schema') not in (RECOVERY_IMAGE_SCHEMA, IMAGE_SCHEMA, RECOVERY_IMAGE_SCHEMA_V7):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Recovery image has no v5 artifact roles')
    frame = dict(schema=_frame_schema('RecoveryImage', payload), type='RecoveryImage', payload=payload)
    _measure_document(frame, bounds)
    _validate_payload(payload, 'RecoveryImage', wire_schema=frame['schema'])
    _check_runtime_value_budget(payload, 'RecoveryImage', bounds)
    if type(image) is RecoveryImage:
        return image.material_roots, image.evidence_refs
    return (tuple(ArtifactRef(**ref) for ref in payload['material_roots']),
            tuple(ArtifactRef(**ref) for ref in payload['evidence_refs']))


def _decode_control_document(raw, *, bounds, resident_bytes=None, retained=0):
    """Decode with the same preallocated lifecycle proof used by format queries."""
    _check_bounds(bounds)
    from .record_codec import resident_limit
    from .control_json import decode_control_document
    if type(retained) is not int or retained < 0 or (resident_bytes is not None
            and (type(resident_bytes) is not int or resident_bytes < 1)):
        raise _err('Wire workspace requires original retained bytes and positive capacity')
    return decode_control_document(raw, bounds=bounds,
        maximum=resident_limit(bounds, resident_bytes), retained=retained)


def wire_decode_format_bound(value, *, type_name, bounds):
    """Pure full decode/validation/freeze proof for this original wire value.

    The caller separately accounts already retained objects and IO buffers.
    This proof uses the exact same representation algorithm as decode_wire.
    """
    from .control_json import control_document_format_bound
    payload = _project_payload(value, type_name, bounds=bounds)
    _validate_payload(payload, type_name)
    return control_document_format_bound(dict(schema=_frame_schema(type_name, payload),
        type=type_name, payload=payload), bounds=bounds)


def decode_wire(raw: bytes, *, type_name: str, bounds: Bounds, resident_bytes=None, retained=0) -> object:
    _check_type_name(type_name)
    # New extension-bearing frames use the same original resident ceiling even
    # when a caller supplies only Bounds. Admit parsing before constructing any
    # value; no schema inspection may allocate an uncharged JSON tree first.
    frame = _decode_control_document(raw, bounds=bounds,
        resident_bytes=bounds.max_resident_bytes if resident_bytes is None else resident_bytes, retained=retained)
    payload = _frame_payload(frame, type_name)
    if type_name == 'PhysicalDataflow' and frame['schema'] in (WIRE_SCHEMA, 'demiflow.runtime_wire.v4'):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Historical physical plans are read-only projections')
    _measure_document(frame, bounds)
    _validate_payload(payload, type_name, wire_schema=frame['schema'])
    _check_runtime_value_budget(payload, type_name, bounds)
    # Every field/cross-field rule has already run on the closed payload;
    # constructors retain all DTO invariants and freeze nested values. Projecting
    # this new DTO merely rebuilds the same validated document a second time.
    return _construct_payload(payload, type_name, wire_schema=frame['schema'])


def _canonical_bytes(document):
    return json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def _validate_physical_history_rules(payload, type_name):
    """Original value rules only; never instantiate an old execution DTO."""
    if type_name == 'StageSpec':
        _cross_stagespec(payload)
        windows = payload.get('kernel_memory_bytes')
        if windows is not None:
            if not windows or not windows.keys() <= set(payload['occurrences']):
                raise _err('Historical kernel windows must name assigned occurrences')
            for value in windows.values():
                _check_int(value, 'Historical kernel window', 1)
        _validate_profile(payload['profile'], 'Historical profile')
    elif type_name == 'FiniteScope':
        _cross_finitescope(payload)
    elif type_name == 'RuntimePolicy':
        mode = payload.get('worker_mode')
        if mode is not None and (mode != 'thread' or payload['provider'] != 'local'):
            raise _err('Historical thread worker mode requires local provider')
        if payload.get('native_limits') is not None:
            from .dataflow import _validate_native_limits
            _validate_native_limits(payload['native_limits'])
    elif type_name == 'ValueEdge':
        if not (payload['kind'] == 'fixed_dataset' and payload['step'] is None
                and payload['output_port'] == 'dataset' or
                payload['kind'] == 'model_manifest' and payload['step'] is not None
                and payload['output_port'] == 'manifest'):
            raise _err('Historical value edge has incompatible selector/port')
    elif type_name == 'PhysicalDataflow':
        jobs = payload.get('jobs', ())
        if (bool(jobs) != bool(payload.get('value_edges', ())) or
                bool(jobs) != (payload['schema'] == 'demiflow.physical_dataflow.v4')):
            raise _err('Historical value ports require their original training format')


def _physical_history_identity(payload, type_name, wire_schema):
    """Project typed fields; an ordinary Json map is never mistaken for a ref."""
    if type_name == 'ArtifactRef':
        return {key: payload[key] for key in ('digest', 'size_bytes', 'media_type')}

    def field_value(value, spec):
        kind = spec[0]
        if value is None:
            return None
        if kind in ('ref', 'opt_ref', 'dto', 'opt_dto'):
            name = 'ArtifactRef' if kind in ('ref', 'opt_ref') else spec[1]
            return _physical_history_identity(value, name, wire_schema)
        if kind in ('refs', 'dtos'):
            name = 'ArtifactRef' if kind == 'refs' else spec[1]
            return [_physical_history_identity(item, name, wire_schema) for item in value]
        return value

    omitted = {'RuntimePolicy': {'max_active_workers', 'native_limits', 'worker_mode'},
               'StageSpec': {'kernel_memory_bytes'}}.get(type_name, ())
    return {name: field_value(payload.get(name), spec)
            for name, spec in _wire_fields(type_name, payload, wire_schema=wire_schema, _history=True)
            if not (name in omitted and payload.get(name) is None)
            and not (type_name == 'PhysicalDataflow' and not payload.get('jobs')
                     and name in {'jobs', 'value_edges'})}


def _physical_history_frame(frame, *, bounds):
    """Same original full format and digest check for bytes and parsed readers."""
    if type(frame) is not dict or set(frame) != {'schema', 'type', 'payload'}:
        raise _err('Physical history frame must have closed schema/type/payload')
    if frame['schema'] not in (WIRE_SCHEMA, 'demiflow.runtime_wire.v4'):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unsupported physical history wire version')
    if frame['type'] != 'PhysicalDataflow':
        raise _err('Physical history type differs')
    _measure_document(frame, bounds)
    payload = frame['payload']
    _validate_payload(payload, 'PhysicalDataflow', wire_schema=frame['schema'], _history=True)
    projection = _physical_history_identity(payload, 'PhysicalDataflow', frame['schema'])
    del projection['plan_id']
    digest = _canonical_sha(['dataflow-physical-v4' if payload.get('jobs') else
                             'dataflow-physical-v3', projection])
    if digest != payload['plan_id']:
        raise _err('Historical physical digest differs from its original plan_id')
    return payload, digest


def decode_physical_history_projection(raw: bytes, *, bounds: Bounds) -> Mapping[str, object]:
    """Authenticate v3/v4 physical bytes without granting execution authority."""
    from types import MappingProxyType
    _check_bounds(bounds)
    if type(raw) is not bytes:
        raise _err('Physical history requires bytes')
    if len(raw) > bounds.max_control_bytes:
        raise _budget_err('Physical history exceeds control byte budget')
    _scan_depth(raw, bounds.max_depth)
    try:
        frame = json.loads(raw.decode('utf-8'), parse_constant=_reject_constant,
                           object_pairs_hook=_no_duplicate_keys)
        payload, digest = _physical_history_frame(frame, bounds=bounds)
        return MappingProxyType(dict(
            schema=payload['schema'], dag_id=payload['dag_id'], plan_id=payload['plan_id'],
            plan_revision=payload['plan_revision'], bounds=Bounds(**payload['bounds']),
            constants_ref=ArtifactRef(**payload['constants_ref']),
            source_refs=tuple(ArtifactRef(**source['manifest_ref']) for source in payload['sources']
                              if source['manifest_ref'] is not None), physical_digest=digest))
    except DataflowError as exc:
        if exc.code in {'BUDGET_EXCEEDED', 'INCOMPATIBLE_HISTORY'}:
            raise
        raise DataflowError('CORRUPT_ARTIFACT', str(exc)) from exc
    except (UnicodeError, ValueError, TypeError, KeyError, ResourceError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid physical history document') from exc


def wire_artifact_roots(frame: dict, *, type_name: str, bounds: Bounds) -> tuple[ArtifactRef, ...]:
    """Read only declared reference fields; ordinary JSON never grants a root.

    The result is a bounded passive dependency projection. The original storage
    owner separately authenticates reachability, physical versions and holds.
    """
    _check_bounds(bounds)
    if type_name not in ('DataflowGraph', 'PhysicalDataflow', 'WorkerAssignment','CutContribution','WorkCompletion','PartitionWork','ChunkFrontier'):
        raise _err('Unsupported artifact root wire carrier')
    if type(frame) is not dict:
        raise _err('Artifact root projection requires the original closed wire frame')
    historical = (type_name == 'PhysicalDataflow'
                  and frame.get('schema') in (WIRE_SCHEMA, 'demiflow.runtime_wire.v4'))
    wire_schema = frame.get('schema') if historical else None
    if historical:
        try:
            payload, _ = _physical_history_frame(frame, bounds=bounds)
        except DataflowError as exc:
            if exc.code in {'BUDGET_EXCEEDED', 'INCOMPATIBLE_HISTORY'}:
                raise
            raise DataflowError('CORRUPT_ARTIFACT', str(exc)) from exc
    else:
        payload = _frame_payload(frame, type_name)
        _measure_document(frame, bounds)
        _validate_payload(payload, type_name, wire_schema=frame['schema'])
    roots = {}

    def record(ref):
        key = ref['store_id'], ref['key']
        previous = roots.setdefault(key, ref)
        if previous != ref:
            raise _err('Artifact root projection contains conflicting original identities')

    def visit(value, name):
        if name == 'WorkCompletion':
            from .work_satisfaction import work_satisfaction_roots
            for facts in ((value['work_satisfaction'],) if value.get('work_satisfaction') is not None else value.get('work_satisfactions',())):
                for ref in work_satisfaction_roots(facts,bounds=bounds):
                    record(artifact_reference_fields(ref))
        if name in ('WorkCompletion','CutContribution'):
            for channel in value.get('channels',{}).values():
                if name=='CutContribution':
                    _validate_payload(channel,'ArtifactRef');record(channel)
                elif channel['kind']=='whole_frontier':
                    record(channel['state_ref'])
                else:
                    root=channel['root_ref']
                    if root['type']=='ArtifactRef':record(root['payload'])
                    else:raise _err('Persistent completion cannot root a live transport locator')
        if name == 'WorkerAssignment' and value.get('restore_index') is not None:
            record(value['restore_index']['index_ref']);record(value['restore_index']['image_ref'])
        if name == 'WorkerAssignment' and value.get('physical_binding') is not None:
            record(value['physical_binding']['grant_ref'])
        if name == 'ArtifactRef':
            record(value)
            return
        for field, spec in _wire_fields(name, value, wire_schema=wire_schema, _history=historical):
            walk(value.get(field), spec)

    def walk(value, spec):
        if value is None:
            return
        kind = spec[0]
        if kind in ('ref', 'opt_ref'):
            record(value)
        elif kind == 'refs':
            for item in value:
                record(item)
        elif kind in ('refmap', 'source_refmap'):
            for item in value.values():
                record(item)
        elif kind in ('dto', 'opt_dto'):
            visit(value, spec[1])
        elif kind == 'dtos':
            for item in value:
                visit(item, spec[1])
        elif kind in ('dtomap', 'share_dtomap'):
            for item in value.values():
                visit(item, spec[1])
        elif kind == 'union':
            visit(value['payload'], value['type'])
        elif kind == 'unions':
            for item in value:
                walk(item, ('union', spec[1]))
        elif kind == 'unionmap':
            for item in value.values():
                walk(item, ('union', spec[1]))
        # JSON, credentials, profiles, strings and private runtime values have
        # no declared ArtifactRef semantics and are deliberately not traversed.

    visit(payload, type_name)
    return tuple(ArtifactRef(**ref) for _, ref in sorted(roots.items()))


def _canonical_sha(document):
    return hashlib.sha256(_canonical_bytes(document)).hexdigest()


def _identity_project(value):
    if isinstance(value, ArtifactRef):
        return {
            "digest": value.digest,
            "size_bytes": value.size_bytes,
            "media_type": value.media_type,
        }
    if isinstance(value, ResourceProfile):
        return value.to_dict()
    if isinstance(value, WriteResult):
        return {
            "written_rows": value.written_rows,
            "failed_rows": value.failed_rows,
            "blocks_written": value.blocks_written,
            "target": value.target,
            "metadata": _thaw_json(value.metadata),
        }
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _identity_project(getattr(value, field.name))
            for field in dataclasses.fields(value)
            if not (isinstance(value, Record) and field.name == '_transport_hold')
            and not (isinstance(value, RuntimePolicy) and field.name in ("max_active_workers", "native_limits", "worker_mode")
                    and getattr(value, field.name) is None)
            and not (isinstance(value, StageSpec) and field.name in {'kernel_memory_bytes', 'kernel_spill_bytes'}
                     and getattr(value, field.name) is None)
            and not (isinstance(value, ResidencyPlan) and field.name == 'checkpoint_workspace_bytes'
                     and value.checkpoint_workspace_bytes is None)
            and not (isinstance(value, (PhysicalDataflow, WorkerAssignment)) and field.name == 'native_call_schema'
                     and value.native_call_schema is None)
            and not (isinstance(value, (PhysicalDataflow, WorkerAssignment, WorkCompletion))
                     and field.name in {'physical_compositions','physical_binding','work_satisfaction','work_satisfactions','control_layout','operator_checkpoint'}
                     and getattr(value,field.name) is None)
            and not (isinstance(value, ArtifactCommand) and field.name=='kernel_scope' and value.kernel_scope is None)
            and not (isinstance(value, ArtifactCommand) and field.name in ('operator_candidate_id', 'operator_delivery_id') and getattr(value, field.name) is None)
            and not (isinstance(value, HostDescriptor) and field.name=='browser_network' and value.browser_network is None)
            and not (isinstance(value, WorkerAssignment) and field.name == "native_limits"
                     and value.native_limits is None)
            and not (isinstance(value, WorkerAssignment) and field.name in {'exchange_shared_min_bytes', 'chunk_policies'}
                     and value.schema not in ('demiflow.dataflow_assignment.v5', 'demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'))
            and not (isinstance(value, WorkerAssignment) and field.name in {'diagnostics', 'diagnostic_buffer_bytes'}
                     and value.schema not in ('demiflow.dataflow_assignment.v6', 'demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'))
            and not (isinstance(value, WorkerAssignment) and field.name == 'capture_cohort'
                     and value.schema not in ('demiflow.dataflow_assignment.v7', 'demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'))
            and not (isinstance(value, WorkerAssignment) and field.name == 'track_input_progress'
                     and value.schema not in ('demiflow.dataflow_assignment.v8', 'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'))
            and not (isinstance(value, (WorkerAssignment, RecoveryImage)) and field.name == "model_bindings"
                     and value.model_bindings is None)
            and not (isinstance(value, DataflowGraph) and field.name == 'program_loads')
            and not (isinstance(value, (PhysicalDataflow, DataflowGraph)) and field.name in {"jobs", "value_edges"}
                     and not value.jobs and value.schema not in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9'))
            and not (isinstance(value, PhysicalDataflow) and field.name == 'chunk_policies'
                     and value.schema not in ('demiflow.physical_dataflow.v5', 'demiflow.physical_dataflow.v6', 'demiflow.physical_dataflow.v7', 'demiflow.physical_dataflow.v8','demiflow.physical_dataflow.v9'))
            and not (isinstance(value, PhysicalDataflow) and field.name == 'checkpoint_storage_bytes'
                     and value.checkpoint_storage_bytes is None)
            and not (isinstance(value, ResidencyPlan) and field.name in {'execution_progress', 'execution_group_progress'}
                     and not value.execution_progress and not value.execution_group_progress)
            and not (isinstance(value, Record) and field.name == "block_partition"
                     and value.block_partition is None)
            and not (isinstance(value, ExchangeSpec) and field.name == 'chunk_domain_id'
                     and value.chunk_domain_id is None)
            and not (isinstance(value, StageSpec) and value.output_distributions is None
                     and field.name in {'instance_resident_bytes', 'work_buffer_bytes', 'output_distributions'})
            and not (isinstance(value, ExchangeSpec) and value.distribution is None
                     and field.name in {'distribution', 'transport_requirement'})
            and not (isinstance(value, HostDescriptor) and field.name in {'source_domains', 'online_reclamation_domains'}
                     and not value.source_domains and not value.online_reclamation_domains)
            and not (isinstance(value, HostDescriptor) and field.name == 'shared_memory' and not value.shared_memory)
            and not (isinstance(value, DomainProof) and not value.online_reclamation and field.name in {
                'online_reclamation', 'reclamation_protocol', 'root_identity', 'capability_digest'})
        }
    if isinstance(value, Mapping):
        return {key: _identity_project(item) for key, item in value.items()}
    if type(value) in (tuple, list):
        return [_identity_project(item) for item in value]
    if value is None or type(value) in (bool, int, str):
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise _err("identity projection requires finite numbers")
        return value
    raise _err("identity projection rejects non-Json value " + type(value).__name__)


def compute_graph_digest(graph: DataflowGraph) -> str:
    if not isinstance(graph, DataflowGraph):
        raise _err("compute_graph_digest requires a DataflowGraph")
    nodes = [
        [node.occurrence_id, node.semantic_id, node.kind, node.shared_token]
        for node in graph.nodes
    ]
    edges = [
        [edge.edge_id, edge.producer, edge.output_port, edge.consumer, edge.input_port]
        for edge in graph.edges
    ]
    document = [
        "dataflow-dag-v3",
        graph.action_id,
        nodes,
        edges,
        list(graph.terminals),
        list(graph.sources),
    ]
    if graph.jobs:
        document[0] = "dataflow-dag-v4"
        document.extend(([[j.occurrence_id, j.semantic_id, _identity_project(j.configuration)] for j in graph.jobs],
                         _identity_project(graph.value_edges)))
    return _canonical_sha(document)


def compute_physical_digest(physical: PhysicalDataflow) -> str:
    if not isinstance(physical, PhysicalDataflow):
        raise _err("compute_physical_digest requires a PhysicalDataflow")
    projection = {
        field.name: _identity_project(getattr(physical, field.name))
        for field in dataclasses.fields(physical)
        if field.name != "plan_id" and (physical.jobs or field.name not in {"jobs", "value_edges"})
        and not (field.name == 'checkpoint_storage_bytes' and physical.checkpoint_storage_bytes is None)
        and not (field.name in {'native_call_schema','physical_compositions','control_layout','operator_checkpoint'} and getattr(physical,field.name) is None)
    }
    return _canonical_sha(["dataflow-physical-v4" if physical.jobs else "dataflow-physical-v3", projection])


def compute_participant_id(stage_id: str, partition_id: str, *, work_id: str | None = None) -> str:
    """Bounded identity of one stage/partition checkpoint participant.

    Both source names can already be 128 characters. Concatenating them does
    not satisfy the C identifier contract; one domain-separated digest does.
    """
    from .dataflow import _ident
    _ident(stage_id, "participant stage")
    _ident(partition_id, "participant partition")
    if work_id is not None:
        _check_sha(work_id, 'participant work_id')
        return identity(['chunk-participant-v1', stage_id, partition_id, work_id])
    return _canonical_sha(["dataflow-participant-v3", stage_id, partition_id])


def compute_whole_work_id(action_id: str, plan_revision: int, stage_id: str, partition_id: str) -> str:
    """Stable logical work identity independent of attempt, host, and boot."""
    return identity(["partition-work-v1", action_id, plan_revision, stage_id, partition_id])


def compute_chunk_domain_id(action_id: str, plan_revision: int, occurrences,
                            source_split_ids) -> str:
    """Identify one sealed ordered domain without attempt or deployment facts."""
    _check_ident(action_id, 'chunk action')
    _bounded_chunk_int(plan_revision, 'chunk plan revision')
    for members in (occurrences, source_split_ids):
        if type(members) not in (tuple, list) or not members or len(set(members)) != len(members):
            raise _err('Chunk domain requires unique ordered members')
        for member in members:
            _check_sha(member, 'chunk domain member')
    return identity(['row-chunk-domain-v1', action_id, plan_revision,
                     list(occurrences), list(source_split_ids)])


def _bounded_chunk_int(value, label):
    _check_int(value, label, 0)
    if value > 2**63 - 1:
        raise _err(label + ' exceeds the control integer bound')


def compute_chunk_work_id(action_id: str, plan_revision: int, stage_id: str,
                          partition_id: str, domain_id: str, split_ordinal: int,
                          chunk_ordinal: int) -> str:
    """Identify one stage's original source chunk, unchanged by retries or output."""
    for value in (action_id, stage_id, partition_id):
        _check_ident(value, 'chunk work identity')
    _check_sha(domain_id, 'chunk domain')
    for value in (plan_revision, split_ordinal, chunk_ordinal):
        _bounded_chunk_int(value, 'chunk work coordinate')
    return identity(['chunk-work-v1', action_id, plan_revision, stage_id,
                     partition_id, domain_id, split_ordinal, chunk_ordinal])


def compute_chunk_allocation_scope_id(run_id: str, action_id: str, domain_id: str,
                                      split_ordinal: int, chunk_ordinal: int) -> str:
    """Name original durable custody; this pure identity never grants storage."""
    _check_ident(run_id, 'chunk run')
    _check_ident(action_id, 'chunk action')
    _check_sha(domain_id, 'chunk domain')
    _bounded_chunk_int(split_ordinal, 'chunk split')
    _bounded_chunk_int(chunk_ordinal, 'chunk ordinal')
    return identity(['chunk-allocation-scope-v1', run_id, action_id, domain_id,
                     split_ordinal, chunk_ordinal])


def worker_rpc_id(*, run_id, action_id, attempt, fence, allocation_id, boot_id,
                  work_id, assignment_epoch, kind, payload):
    """Correlate an authenticated work RPC without changing its inner operation."""
    return identity(["worker-rpc-v4", run_id, action_id, attempt, fence, allocation_id, boot_id,
                     work_id, assignment_epoch, kind, payload])


def runtime_scope_id(plan_id: str, attempt: int) -> str:
    """Resource authority is attempt-scoped; semantic plan identity is unchanged."""
    _check_sha(plan_id, "runtime scope plan_id")
    _check_int(attempt, "runtime scope attempt", 1)
    result = "df-" + plan_id + ("-a" + str(attempt) if attempt > 1 else "")
    _check_ident(result, "runtime scope")
    return result


def _json_config(value):
    """Copy declarative configuration with one budget for the complete tree.

    Configuration keys retain their original meaning. This is a control
    declaration, not the business-value codec: integers use signed int63.
    No encoder, repr, pickle or application conversion hook is used.
    """
    from .recovery_contract import MAX_DOCUMENT_BYTES, MAX_RECORDS

    nodes = 0
    size = 0

    def charge(amount):
        nonlocal size
        size += amount
        if size > MAX_DOCUMENT_BYTES:
            raise _budget_err('Model configuration exceeds byte budget')

    def text_size(text):
        if len(text) + size + 2 > MAX_DOCUMENT_BYTES:
            raise _budget_err('Model configuration exceeds byte budget')
        charge(2)
        if text.isascii() and _JSON_ESCAPES.search(text) is None:
            charge(len(text))
            return
        for char in text:
            code = ord(char)
            if 0xD800 <= code <= 0xDFFF:
                raise _err('Model configuration contains an invalid Unicode scalar')
            charge((2 if char in '\"\\\b\f\n\r\t' else 6) if code < 32 or char in '\"\\'
                   else 1 if code < 128 else 2 if code < 2048 else 3 if code < 65536 else 4)

    def project(item, depth):
        nonlocal nodes
        nodes += 1
        if nodes > _WIRE_MAX_NODES or depth > 32:
            raise _budget_err('Model configuration exceeds structural budget')
        kind = type(item)
        if item is None or kind is bool:
            charge(4 if item is None or item is True else 5)
            return item
        if kind is str:
            text_size(item)
            return item
        if kind is int:
            if not -CONTROL_INT_MAX - 1 <= item <= CONTROL_INT_MAX:
                raise _err('Model configuration integer exceeds signed int63')
            charge(len(str(item)))
            return item
        if kind is float:
            if not math.isfinite(item):
                raise _err('Model configuration has a nonfinite number')
            charge(len(str(item)))
            return item
        if isinstance(item, Mapping):
            count = len(item)
            members = item.items
            mapping = True
        elif kind in (list, tuple):
            count = len(item)
            mapping = False
        elif is_dataclass(item) and not isinstance(item, type):
            declared = fields(item)
            count = len(declared)
            members = lambda: ((field.name, getattr(item, field.name)) for field in declared)
            mapping = True
        else:
            raise _err('Model configuration must be declarative code/config, not a live object')
        if count > MAX_RECORDS or count + nodes > _WIRE_MAX_NODES:
            raise _budget_err('Model configuration exceeds collection budget')
        charge(2 + max(0, count - 1) + (count if mapping else 0))
        if mapping:
            result = {}
            for key, child in members():
                if type(key) is not str:
                    raise _err('Model configuration keys must be strings')
                text_size(key)
                result[key] = project(child, depth + 1)
            return result
        return [project(child, depth + 1) for child in item]

    return project(value, 0)


def decode_artifact_reference(value):
    from demiflow.execution.contracts.dataflow import ArtifactRef
    if value is None:
        return None
    if type(value) is not dict or set(value) != {"digest", "size_bytes", "store_id", "key", "media_type"}:
        raise DataflowError("INVALID_CONTRACT", "artifact ref payload is unsupported")
    return ArtifactRef(**value)

def encode_artifact_reference(ref):
    if ref is None:
        return None
    return artifact_reference_fields(ref)

def encode_record_material_reference(ref):
    """Project one already validated material descriptor without inspecting it."""
    from .dataflow import ExternalContent
    if type(ref) is ArtifactRef:
        return artifact_reference_fields(ref)
    if type(ref) is not ExternalContent:
        raise _err('Unknown record material reference type')
    domain = {field.name: _thaw_json(getattr(ref.domain, field.name))
              for field in dataclasses.fields(DomainProof)}
    return {'kind': ref.kind, 'provider': ref.provider, 'store_id': ref.store_id,
            'object_ref': dict(ref.object_ref), 'size_bytes': ref.size_bytes,
            'domain': domain, 'retention': ref.retention}


def decode_record_material_reference(value):
    """Construct only a closed value; trusted provider checks remain external."""
    from .dataflow import ExternalContent
    if type(value) is not dict:
        raise _err('Record material reference must be a closed object')
    if set(value) == {'digest', 'size_bytes', 'store_id', 'key', 'media_type'}:
        return decode_artifact_reference(value)
    if set(value) != {'kind', 'provider', 'store_id', 'object_ref', 'size_bytes', 'domain', 'retention'}:
        raise _err('External material fields are not closed')
    domain = value['domain']
    if type(domain) is not dict or set(domain) != {field.name for field in dataclasses.fields(DomainProof)}:
        raise _err('External material requires its complete original DomainProof')
    return ExternalContent(**dict(value, domain=DomainProof(**domain)))


def validate_control_payload(event: WorkerEvent, bounds: "Bounds") -> None:
    """Validate the complete control frame, including references and envelope."""
    validate_dataflow_record(event, type_name='WorkerEvent', bounds=bounds)

def decode_effect_command(payload) -> EffectCommand:
    required = {"operation_id", "kind", "effect_id", "actor_id", "request_digest"}
    if type(payload) is not dict or not required <= payload.keys() <= required | {"payload_ref", "budget"}:
        raise _err("Effect command fields are not closed")
    return EffectCommand(operation_id=payload["operation_id"], kind=payload["kind"],
                         effect_id=payload["effect_id"], actor_id=payload["actor_id"],
                         request_digest=payload["request_digest"],
                         payload_ref=decode_artifact_reference(payload.get("payload_ref")),
                         budget=payload.get("budget", {}))

_ARTIFACT_SCOPE_FIELDS = frozenset(("allocation_scope_id", "scope_proposal", "transfer_operation_id", "checkpoint_id", "checkpoint_capture_id"))


def _artifact_command_fields(payload, *, work_wire):
    """Validate original physical/work fields without constructing any DTO."""
    required = {"operation_id", "kind", "owner"}
    allowed = required | {"ref", "size_bytes"}
    if work_wire:
        required = allowed = allowed | _ARTIFACT_SCOPE_FIELDS
        allowed = allowed | {'kernel_scope', 'operator_candidate_id', 'operator_delivery_id'}
    if type(payload) is not dict or not required <= payload.keys() <= allowed:
        raise _err("Artifact command fields are not closed for this work wire")
    fields = dict(operation_id=payload['operation_id'], kind=payload['kind'],
                  ref=payload.get('ref'), owner=payload['owner'], size_bytes=payload.get('size_bytes', 0),
                  **{name: payload.get(name) for name in _ARTIFACT_SCOPE_FIELDS})
    if payload.get('kernel_scope') is not None:fields['kernel_scope']=payload['kernel_scope']
    if payload.get('operator_candidate_id') is not None:fields['operator_candidate_id']=payload['operator_candidate_id']
    if payload.get('operator_delivery_id') is not None:fields['operator_delivery_id']=payload['operator_delivery_id']
    _validate_payload(fields, 'ArtifactCommand')
    return fields


def decode_artifact_command(payload, *, work_wire=False) -> ArtifactCommand:
    fields = _artifact_command_fields(payload, work_wire=work_wire)
    return ArtifactCommand(**dict(fields, ref=decode_artifact_reference(fields['ref'])))

def decode_native_command(payload) -> NativeJournalCommand:
    if type(payload) is not dict or set(payload) != {
            "operation_id", "operation", "action_id", "node_id", "request_key",
            "request_ref", "value_ref", "reservation", "options"}:
        raise _err("Native command fields are not closed")
    return NativeJournalCommand(operation_id=payload["operation_id"], operation=payload["operation"],
                                action_id=payload["action_id"], node_id=payload["node_id"],
                                request_key=payload["request_key"],
                                request_ref=decode_artifact_reference(payload.get("request_ref")),
                                value_ref=decode_artifact_reference(payload.get("value_ref")),
                                reservation=payload.get("reservation"), options=payload.get("options", {}))

def private_prompt_rpc_id(command, scope, route):
    return identity(['private-prompt-rpc-v1', command.action_id, command.node_id,
                     command.request_key, command.operation, scope, route, dict(command.options)])

def private_embedding_rpc_id(command):
    return identity(['private-embedding-rpc-v1', command.action_id, command.node_id,
                     command.request_key, command.operation, dict(command.options)])


def image_request_budget(action_id):
    return 'image-requests-'+identity(action_id)


def artifact_reference_fields(ref: "ArtifactRef") -> dict:
    if type(ref) is not ArtifactRef:
        raise _err("artifact reference requires its exact frozen type")
    return {"digest": ref.digest, "size_bytes": ref.size_bytes, "store_id": ref.store_id,
            "key": ref.key, "media_type": ref.media_type}


def artifact_reference_from_fields(value) -> ArtifactRef:
    if type(value) is not dict or set(value) != {
            "digest", "size_bytes", "store_id", "key", "media_type"}:
        raise DataflowError("CORRUPT_ARTIFACT", "Invalid artifact reference in sealed execution")
    try:
        return ArtifactRef(**value)
    except DataflowError as error:
        if error.code == "BUDGET_EXCEEDED":
            raise
        raise DataflowError("CORRUPT_ARTIFACT", "Invalid artifact reference in sealed execution") from error


def history_carrier_reference(ref, *, media_type=_JSON_MEDIA):
    """Present a run-relative {path, sha256, bytes} carrier as an ArtifactRef."""
    if type(ref) is not dict or set(ref) != {"path", "sha256", "bytes"}:
        raise _err("history carrier requires only path, sha256 and bytes")
    return ArtifactRef(digest=ref["sha256"], size_bytes=ref["bytes"],
                       store_id=RUN_STORE_ID, key=ref["path"], media_type=media_type)

def decode_history_reference(value, label):
    try:
        return artifact_reference_from_fields(value)
    except DataflowError as error:
        if error.code == "BUDGET_EXCEEDED":
            raise
        raise _err(label + " is not a valid closed artifact reference") from error


def history_reference_list(value):
    if type(value) is not list:
        raise _err("sealed reference sequence is not a list")
    return value


def decode_sink_reference(value) -> ArtifactRef:
    return artifact_reference_from_fields(value)


def validate_sink_reference(ref, *, what: str) -> None:
    if not isinstance(ref, ArtifactRef):
        raise DataflowError("INVALID_CONTRACT", what + " must be a durable ArtifactRef")
    if (type(ref.digest) is not str or len(ref.digest) != 64
            or any(c not in "0123456789abcdef" for c in ref.digest)):
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid digest")
    if type(ref.key) is not str or not ref.key or ".." in ref.key.split("/"):
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid store key")
    if type(ref.size_bytes) is not int or ref.size_bytes < 0:
        raise DataflowError("INVALID_CONTRACT", what + " has an invalid size")

def sink_non_mapping_values(manifest):
    flag = manifest.get('non_mapping_values', False)
    if type(flag) is not bool:
        raise DataflowError('CORRUPT_ARTIFACT', 'Sink non_mapping_values must be a boolean')
    if flag and (not manifest['rows'] or manifest['columns'] is not None
                 or manifest.get('schema_ref') is not None):
        raise DataflowError('CORRUPT_ARTIFACT', 'Sink non_mapping_values contradicts its table metadata')
    return flag


def wire_digest(value: object, type_name: str, bounds: "Bounds") -> str:
    return hashlib.sha256(encode_wire(value, type_name=type_name, bounds=bounds)).hexdigest()

def event_from_dict(data: dict, *, bounds) -> "WorkerEvent":
    frame = {"schema": _frame_schema("WorkerEvent", data), "type": "WorkerEvent", "payload": data}
    return decode_wire_document(frame, type_name="WorkerEvent", bounds=bounds)

def reply_frame(reply: "ControlReply", *, bounds) -> dict:
    return {"type": "control_reply", "wire": encode_wire(reply, type_name="ControlReply", bounds=bounds).decode()}
