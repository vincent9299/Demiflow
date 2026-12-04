"""One row per kernel kind: what the compiler and the runtime must agree on.

Before this table the facts about one kind were spread over the operator
registry, two trait tables and two kind sets in the compiler, seven kind sets
and two derived sets in the kernel modules, and three more sets elsewhere. A
new operation had to be added to each of them, and nothing said they agreed.
Every one of those tables is now a view of the rows below, built where it was
defined before, under the name it had before.

A row gives, for one kind name:

``entry``     how a plan can declare it: ``TYPED`` is a typed operation class,
              ``NATIVE`` is a ``NativeOperation`` kind, ``None`` means it is
              not a registered operator (a relational source kind, the
              aggregate terminal, or a kernel kind only the model factory's
              direct callers produce).
``roles``     every role the kind has; see ``ROLES``. A registered operator
              with no kernel family is one the kernel factory does not admit:
              the native names at the end of the operator rows.

A ``NATIVE`` row is a declaration name: what a public entry preflights against
before it appends a typed operation, which is what gets lowered and run. The
compiler refuses every native declaration name placed in a plan directly.
The symbols and traits of a native row describe no lowering that exists today; they are kept because the registry record needs
them and because the names, and their order, are load-bearing (see below).
``operator``  compiler symbol, kernel symbol and input ports, for a registered
              operator. The symbols are strings and are resolved on use.
``traits``    default state model, effect, resource role and mergeability a
              lowering starts from; a lowering may only tighten them.

This module holds data only and imports nothing from the engine, so the worker
can load it for its kind sets without loading the compiler.

The names registered as operators, and their order, are load-bearing: sealing
admits a node without a user program by membership in the operator registry.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

PROMPT_WORK_ADAPTER = 'detachable_http'
EMBEDDING_WORK_ADAPTER = 'detachable_http'

SHUFFLE_ORDER_FIELD = "shuffle_order_version"
SHUFFLE_ORDER_VERSION = "typed-multiset-v1"
REQUEST_SHARE_EVENTS = frozenset(('request_share_request', 'request_share_return', 'request_share_cancel'))
CHILD_PROCESS_EVENTS = frozenset(('child_process_intent', 'child_process_birth',
                                'bind_child_request_scope', 'child_process_retired'))
EXECUTION_SHARE_EVENTS = frozenset(('execution_share_request', 'execution_share_return', 'execution_demand'))
ARTIFACT_CLEANUP_KINDS = frozenset(('inspect', 'settle_staging', 'release_staging', 'unpin',
                                    'release_closure', 'retire_scope'))
PROGRAM_SCRATCH_WRITE_KINDS = frozenset(('begin_staging', 'grow_staging'))
PROGRAM_SCRATCH_CLEANUP_KINDS = frozenset(('inspect', 'release_staging'))

TYPED = "typed"
NATIVE = "native"

# Authoring aliases only affect admission, not the declared operation.kind.
# Declaration-only names are not additional runtime kernel registrations.
NATIVE_DECLARATION_ALIASES = MappingProxyType({
    "embeddings": "embedding", "lookup": "lance_lookup",
    "admit": "deduplicate",
})
NATIVE_DECLARATION_ONLY = frozenset({"cache"})

# Kernel families. The kernel factory admits a kind that is in at least one.
FAMILIES = ("unary", "batch", "model", "relational", "ordering", "aggregate", "stream_group", "write")
ROLES = FAMILIES + (
    "instance",          # the operator kernel constructs and owns a callable instance
    "batch_instance",    # the instance is called with a batch
    "task",              # task-scoped: rows are grouped into tasks unless the map is streaming
    "batch_membership",  # batches are recorded in the native batch-membership journal
    "keeps_layout",      # a declared block layout survives this kind
    "native_input_view", # the actual unary implementation returns its input without materialization
    "global_ordering",   # its input port requires a globally ordered input
    "finite_complete",   # its input port requires a finite, complete input
)

_COMPILE = "demiflow.planning.dataflow_compile:compile_kernel_spec"
_MODEL_COMPILE = "demiflow.planning.dataflow_models:build_model_factory"
_UNARY = "demiflow.execution.kernels.dataflow:invoke_unary"
_BATCH = "demiflow.execution.kernels.dataflow:invoke_batch"
_ORDER = "demiflow.execution.kernels.ordering:build_sort_runs"
_REPARTITION = "demiflow.execution.kernels.block_partition:partition_records"
_MODEL_KERNEL = "demiflow.execution.operator_bindings.dataflow_models:bind_model_services"


@dataclass(frozen=True)
class KindRecord:
    name: str
    entry: str | None
    roles: frozenset
    operator: tuple | None
    traits: tuple | None
    row_local_adapters: tuple[str, ...] = ()
    resident_adapters: tuple[str, ...] = ()


def _kind(name, entry, roles, operator, traits, *, row_local_adapters=(), resident_adapters=()):
    unknown = set(roles) - set(ROLES)
    if unknown:
        raise ValueError("unknown kind role: " + ", ".join(sorted(unknown)))
    if (entry is None) != (operator is None) or (operator is None) != (traits is None):
        raise ValueError("a registered operator has an entry, symbols and traits together: " + name)
    return KindRecord(name, entry, frozenset(roles), operator, traits, row_local_adapters, resident_adapters)


# Unary operations take a single ``main`` port. Model, acquisition and cache nodes are
# assembled inside workers from the sealed CallableSpec factory.
_RECORDS = (
    # -- registered operators, in registry order ---------------------------------
    _kind("MapOp", TYPED, ("unary", "instance", "task", "keeps_layout"), (_COMPILE, _UNARY, ("main",)),
          ("none", "pure", "cpu", True), row_local_adapters=('material_output',)),
    _kind("FlatMapOp", TYPED, ("unary", "instance", "task", "keeps_layout"), (_COMPILE, _UNARY, ("main",)), ("none", "pure", "cpu", True)),
    _kind("PredictOp", TYPED, (), (_COMPILE, _BATCH, ("main",)), ("auto_json", "pure", "cpu", False)),
    _kind("MapBatchesOp", TYPED, ("batch", "instance", "batch_instance", "keeps_layout"), (_COMPILE, _BATCH, ("main",)), ("auto_json", "pure", "cpu", False)),
    _kind("BoundMapOp", TYPED, ("unary", "instance", "task", "keeps_layout"), (_COMPILE, _UNARY, ("main",)), ("none", "pure", "cpu", True)),
    _kind("FilterOp", TYPED, ("unary", "instance", "task", "keeps_layout"), (_COMPILE, _UNARY, ("main",)), ("none", "pure", "cpu", True)),
    _kind("DeduplicateOp", TYPED, ("model", "instance"), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "cpu", False)),
    _kind("AgentMapOp", TYPED, ("model", "instance", "finite_complete"), (_MODEL_COMPILE, _MODEL_KERNEL, ("main",)), ("adapter", "journaled", "remote_api", False)),
    _kind("EmbeddingMapOp", TYPED, ("batch", "model", "instance", "batch_instance", "batch_membership", "keeps_layout", "finite_complete"), (_MODEL_COMPILE, _MODEL_KERNEL, ("main",)), ("adapter", "journaled", "remote_api", False)),
    _kind("StreamGroupBatchesOp", TYPED, ("stream_group",), (_COMPILE, _BATCH, ("main",)), ("auto_json", "pure", "cpu", False)),
    _kind("LimitOp", TYPED, ("unary", "keeps_layout", "native_input_view"), (_COMPILE, _UNARY, ("main",)), ("none", "pure", "cpu", False)),
    _kind("SelectColumnsOp", TYPED, ("unary", "keeps_layout"), (_COMPILE, _UNARY, ("main",)),
          ("none", "pure", "cpu", True), row_local_adapters=('',)),
    _kind("DropColumnsOp", TYPED, ("unary", "keeps_layout"), (_COMPILE, _UNARY, ("main",)),
          ("none", "pure", "cpu", True), row_local_adapters=('',)),
    _kind("RenameColumnsOp", TYPED, ("unary", "keeps_layout"), (_COMPILE, _UNARY, ("main",)),
          ("none", "pure", "cpu", True), row_local_adapters=('',)),
    _kind("RandomSampleOp", TYPED, ("unary", "keeps_layout"), (_COMPILE, _UNARY, ("main",)), ("none", "pure", "cpu", True)),
    _kind("SortOp", TYPED, ("ordering", "global_ordering", "finite_complete"), (_COMPILE, _ORDER, ("main",)), ("none", "pure", "cpu", False)),
    _kind("RepartitionOp", TYPED, ("ordering", "keeps_layout", "finite_complete"), (_COMPILE, _REPARTITION, ("main",)), ("none", "pure", "cpu", False)),
    _kind("RandomShuffleOp", TYPED, ("ordering", "keeps_layout", "global_ordering", "finite_complete"), (_COMPILE, _ORDER, ("main",)), ("none", "pure", "cpu", False)),
    _kind("RandomizeBlockOrderOp", TYPED, ("ordering", "keeps_layout", "global_ordering", "finite_complete"), (_COMPILE, _ORDER, ("main",)), ("none", "pure", "cpu", False)),
    _kind("VectorSearchOp", TYPED, ("model", "instance"), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "io", False)),
    _kind("SearchWebOp", TYPED, ("model", "instance"), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "remote_api", False)),
    _kind("AggregateOp", TYPED, ("aggregate", "finite_complete", "global_ordering"),
          ("demiflow.planning.dataflow_compile:compile_aggregate",
           "demiflow.execution.kernels.aggregate:finish_aggregate", ("main",)),
          ("none", "pure", "cpu", False)),
    _kind("WriteOp", TYPED, ("write", "finite_complete", "global_ordering"),
          ("demiflow.planning.dataflow_compile:compile_write",
           "demiflow.execution.outputs.write_operator:submit_write", ("main",)),
          ("none", "journaled", "cpu", False)),
    _kind("prompt", NATIVE, ("model", "instance"), (_MODEL_COMPILE, _MODEL_KERNEL, ("main",)),
          ("adapter", "journaled", "remote_api", False),
          row_local_adapters=(PROMPT_WORK_ADAPTER,), resident_adapters=(PROMPT_WORK_ADAPTER,)),
    _kind("embedding", NATIVE, ("model", "instance", "batch_instance", "batch_membership"), (_MODEL_COMPILE, _MODEL_KERNEL, ("main",)), ("adapter", "journaled", "remote_api", False),
          resident_adapters=(EMBEDDING_WORK_ADAPTER,)),
    _kind("agent", NATIVE, ("model", "instance"), (_MODEL_COMPILE, _MODEL_KERNEL, ("main",)), ("adapter", "journaled", "remote_api", False)),
    _kind("lance_lookup", NATIVE, (), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "io", False)),
    _kind("search_vectors", NATIVE, (), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "io", False)),
    _kind("map_search_web", NATIVE, (), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "remote_api", False)),
    _kind("deduplicate", NATIVE, (), (_COMPILE, _UNARY, ("main",)), ("adapter", "journaled", "cpu", False)),
    _kind("group_batches", NATIVE, (), (_COMPILE, _BATCH, ("main",)), ("auto_json", "pure", "cpu", False)),
    # -- kernel kinds that are not registered operators --------------------------
    # 'fetch' and 'document' are produced only by direct callers of the model
    # factory. The relational kinds are registered as sources; here they
    # carry their kernel family. Aggregation only uses the public AggregateOp.
    _kind("fetch", None, ("model", "instance"), None, None),
    _kind("join", None, ("relational",), None, None),
    _kind("exclude_keys", None, ("relational",), None, None),
    _kind("reduce", None, ("relational",), None, None),
    _kind("groups", None, ("relational",), None, None),
    _kind("union", None, ("relational",), None, None),
)


def _index():
    table = {}
    for record in _RECORDS:
        if record.name in table:
            raise ValueError("duplicate kind: " + record.name)
        table[record.name] = record
    return MappingProxyType(table)


_KINDS = _index()


def kind_records() -> Mapping[str, KindRecord]:
    """Every kind, in table order."""
    return _KINDS


def binding_adapter_for(kind, variant=''):
    """Return the frozen common adapter identity of this registered kernel."""
    record = _KINDS.get(kind)
    if (record is None or variant and variant not in record.row_local_adapters
            and variant not in record.resident_adapters):
        return None
    suffix = '.' + variant if variant else ''
    return {'adapter_id': 'demiflow.operator.' + kind + suffix, 'version': '1'}


def permits_instance_residency(kind, adapter):
    """Match the exact registered adapter variant and version for residency."""
    record = _KINDS.get(kind)
    return record is not None and any(adapter == binding_adapter_for(kind, name)
                                      for name in record.resident_adapters)


def permits_execution_adapter(kind, adapter, *, row_local):
    record = _KINDS.get(kind)
    if record is None:
        return False
    names = (record.row_local_adapters if row_local else
             ('', *record.row_local_adapters, *record.resident_adapters))
    return any(adapter == binding_adapter_for(kind, name) for name in names)


def kinds_with(role: str) -> frozenset:
    """The names of the kinds that have ``role``."""
    if role not in ROLES:
        raise ValueError("unknown kind role: " + role)
    return frozenset(record.name for record in _RECORDS if role in record.roles)


def record_call_kinds() -> frozenset:
    """Kinds whose kernel makes one call per input record: unary transforms and unary model calls.

    The kernel routes these through its per-record call path, and the planner
    sizes the in-flight input credit of their concurrent calls. Both read it here.
    """
    return kinds_with("unary") | (kinds_with("model") - kinds_with("batch_instance"))


def operator_rows() -> tuple:
    """(kind, compiler symbol, kernel symbol, input ports) of every registered operator, in order."""
    return tuple((record.name, *record.operator) for record in _RECORDS if record.operator is not None)


def traits_of(entry: str) -> Mapping[str, tuple]:
    """kind -> (state, effect, resource role, mergeable) for the operators declared through ``entry``."""
    return MappingProxyType({record.name: record.traits for record in _RECORDS if record.entry == entry})


TASK_KINDS = kinds_with('task')


MANAGED_HTTP_DEVICES_FIELD = 'managed_http_devices'

NATIVE_BATCH_LEGACY_SCHEMA = 'demiflow.native_batch_membership.v1'
NATIVE_BATCH_SCHEMA = 'demiflow.native_batch_membership.v2'
NATIVE_WORK_SCOPE_SCHEMA = 'demiflow.native_work_scope.v1'
NATIVE_BATCH_KINDS = kinds_with("batch_membership")


def validate_native_batch_membership(value, *, bounds, max_members=None, allow_legacy=False):
    """Freeze original ordered members; v1 is explicit read-only history only."""
    from .local_boundary import _Budget, _freeze
    from .dataflow import _sha256, _ident, _int, CONTROL_INT_MAX
    from .dataflow_errors import DataflowError
    if type(allow_legacy) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Native membership legacy mode must be explicit')
    value = _Budget(bounds, durable=False).copy(value)
    if type(value) is not dict:
        raise DataflowError('INVALID_CONTRACT', 'Native membership requires a closed object')
    legacy = value.get('schema') == NATIVE_BATCH_LEGACY_SCHEMA
    if legacy and not allow_legacy:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Old native batch has no original stable work proof')
    expected = {'schema', 'partition', 'ordinal', 'members'} | (set() if legacy else {'work_id'})
    if value.keys() != expected or value['schema'] not in (NATIVE_BATCH_SCHEMA, NATIVE_BATCH_LEGACY_SCHEMA):
        raise DataflowError('INVALID_CONTRACT', 'Unknown native membership version or fields')
    if not legacy:
        _sha256(value['work_id'], 'Native batch work')
    _ident(value['partition'], 'Native batch partition')
    _int(value['ordinal'], 'Native batch ordinal', maximum=CONTROL_INT_MAX)
    limit = bounds.max_nodes if max_members is None else max_members
    _int(limit, 'Native batch member bound', minimum=1, maximum=bounds.max_nodes)
    members = value['members']
    if members is not None:
        if type(members) is not list or not 1 <= len(members) <= limit:
            raise DataflowError('INVALID_CONTRACT', 'Native batch exceeds its original member bound')
        for member in members:
            if type(member) is not list or len(member) != 2:
                raise DataflowError('INVALID_CONTRACT', 'Native batch member requires record and payload digests')
            for digest in member:
                _sha256(digest, 'Native batch member')
    return _freeze(value)


def native_batch_key(*, action_id, node_id, work_id, partition, ordinal):
    """Stable original work key shared by read/bind, independent of attempts."""
    from .dataflow import _ident, _sha256, _int, CONTROL_INT_MAX
    from .recovery_contract import identity
    _ident(action_id, 'Native batch action')
    _sha256(node_id, 'Native batch occurrence')
    _sha256(work_id, 'Native batch work')
    _ident(partition, 'Native batch partition')
    _int(ordinal, 'Native batch ordinal', maximum=CONTROL_INT_MAX)
    return identity([NATIVE_BATCH_SCHEMA, action_id, node_id, work_id, partition, ordinal])


def native_batch_operation_id(*, action_id, node_id, work_id, partition, ordinal, operation):
    """Identify read versus bind for the same stable original business batch."""
    from .recovery_contract import identity
    from .dataflow_errors import DataflowError
    native_batch_key(action_id=action_id, node_id=node_id, work_id=work_id, partition=partition, ordinal=ordinal)
    if type(operation) is not str or operation not in ('read', 'bind'):
        raise DataflowError('INVALID_CONTRACT', 'Unknown native batch operation')
    return identity([NATIVE_BATCH_SCHEMA, action_id, node_id, work_id, partition, ordinal, operation])


def native_work_scope(occurrence, partition_id, stable_work_id, *, slot=None):
    """Original dataflow-call-v3 scope; epoch never creates a new paid call."""
    from .dataflow import _sha256, _ident, _int, CONTROL_INT_MAX
    _sha256(occurrence, 'Native scope occurrence')
    _ident(partition_id, 'Native scope partition')
    _sha256(stable_work_id, 'Native scope work')
    result = (occurrence, partition_id, stable_work_id)
    if slot is not None:
        _int(slot, 'Native scope slot', maximum=CONTROL_INT_MAX)
        result += (slot,)
    return result


def validate_native_call_schema(value):
    """Accept the explicit sealed work-identity version, or historical absence."""
    from .dataflow_errors import DataflowError
    if value is not None and (type(value) is not str or value != NATIVE_WORK_SCOPE_SCHEMA):
        raise DataflowError('INVALID_CONTRACT', 'Unknown sealed native call identity version')
    return value


def require_native_work_identity(physical, *, assignment=None):
    """Require a sealed original work-scope version before native execution/resume.

    The marker is part of PhysicalDataflow's original digest. 06/03 must verify
    that original plan before calling this gate; adding it to an old paid run
    changes its identity and is not a migration. Missing kernel images cannot
    prove an old run safe. Optional assignment must carry the same plan/version.
    This read-only gate neither rewrites history nor creates a new paid key.
    """
    from .dataflow import PhysicalDataflow, WorkerAssignment
    from .dataflow_errors import DataflowError
    if type(physical) is not PhysicalDataflow:
        raise DataflowError('INVALID_CONTRACT', 'Native identity gate requires its original sealed physical plan')
    if physical.native_call_schema != NATIVE_WORK_SCOPE_SCHEMA:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Original run lacks sealed work-scoped native calls; start a new run')
    if assignment is not None and (type(assignment) is not WorkerAssignment
            or (assignment.plan_id, assignment.plan_revision, assignment.native_call_schema) !=
               (physical.plan_id, physical.plan_revision, physical.native_call_schema)):
        raise DataflowError('FENCED', 'Native assignment differs from its original sealed call identity')
    return NATIVE_WORK_SCOPE_SCHEMA
