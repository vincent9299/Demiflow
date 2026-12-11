"""The keys of ``KernelSpec.configuration``: who writes each one, where, and in what shape.

``KernelSpec.configuration`` is the one part of a compiled plan that has no
schema of its own: a mapping the compiler fills in several stages and the
runtime reads by key. This module is that schema.

A key reaches a node from exactly one of these writers, in the order they run:

``declaration``  a field of the typed operation, copied by the generic lowering.
                 The allowed keys are the operation's own dataclass fields, so
                 they are derived here, never listed a second time.
``source``       the structural facts of a source or relational node.
``model``        the declaration frozen by a model lowering (prompt, embedding,
                 agent, and the two kinds only direct callers of the model
                 factory produce: fetch and document).
``lowering``     what the generic lowering adds: the shuffle order version,
                 stream options, the keys of a recognised service declaration.
``capture``      what the capture adds once a node has a place in the graph:
                 identities, executor defaults, task grouping, relational links.
``budget``       memory contracts decided by ``dataflow_budget``.
``graph``        marks of the routed-graph adapter.
``shared``       same-instance actor ownership.

``configuration_findings`` and ``report_configuration`` remain report-only
diagnostic APIs. New compilation also rejects the explicitly qualified rules
below, through the same scan. Static schema compilation enforces these same
structural rules. Other findings still warn. The two historical declaration
rechecks only report; sealed graphs are not checked
retroactively. Purpose is an internal call-site token, never a DTO/config field.

The key names owned by other modules (``publication_workspace``,
``reducer_memory_v1``, ``shuffle_order_version``, ``declared_arrow_schema``,
``managed_http_devices``) are spelled out here so that importing this module
initialises nothing; a test holds them equal to the constants they mirror.
"""
from __future__ import annotations

import hashlib
import logging
import os
from dataclasses import dataclass, fields, is_dataclass
from functools import lru_cache
from typing import Any, Callable, Mapping

from ..execution.contracts.dataflow_kinds import kinds_with

_LOG = logging.getLogger('demiflow.planning.configuration')
_MAX_REPORTED = 20          # findings logged per stage; the rest are counted
STAGES = ('capture', 'graph', 'budget', 'final')

# Qualified by fixed compiler corpus and seven read-only real pipeline entry
# captures. These are specific rules, not a default rejection of every present
# or future 'invariant' category. The shape predicates remain in COMPILER_KEYS.
_REJECT_BINDINGS = frozenset({'occurrence_binding', 'program_binding', 'terminal_kind',
                              'external_content_binding', 'publication_range'})
_REJECT_SHAPES = frozenset({'process_lifecycle', 'browser_network', 'actor_binding_version', 'occurrence_id', 'program',
    'fixed_dataset_source', 'local_read_roots', 'external_content_stores', 'publication_workspace',
    'publication_min_bytes', 'driver_workspace_bytes', 'row_result', 'task_batch_rows', 'task_group', 'task_origin', 'terminal_memory'})
_NEW = object()
_HISTORY_REVALIDATION = object()
_SCHEMA_ONLY = object()


def _check_purpose(purpose):
    if not any(purpose is allowed for allowed in (_NEW, _HISTORY_REVALIDATION, _SCHEMA_ONLY)):
        from ..execution.contracts.dataflow_errors import DataflowError
        raise DataflowError('INVALID_CONTRACT', 'Unknown internal configuration inspection purpose')

# Operation fields the generic lowering does not copy into the configuration.
NOT_COPIED = frozenset({'runtime_contract', 'label', 'node_id', 'source_dataset',
                        'callable', 'native_options', 'stream_options', 'cache', '_execution_token'})
TASK_KINDS = kinds_with('task')
# Column projections never start a task group; they stay in the one they follow.
TASK_FOLLOWERS = frozenset({'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'RandomSampleOp'})
TASK_KEYS = ('task_batch_rows', 'task_group', 'task_origin')


def task_scope_eligible(kind, configuration):
    """Serial logical input batches and overlapping stage calls are distinct.

    Explicit concurrency uses the original stage-owned ConcurrentCalls path.
    It cannot join a serial task group or rotate an owner with live calls.
    Capture and its configuration check use this same eligibility rule.
    """
    concurrency = configuration.get('concurrency', 1)
    return (kind in TASK_KINDS and not configuration.get('streaming_map')
            and type(concurrency) is int and concurrency == 1)


PUBLICATION_SCHEMAS = frozenset({'demiflow.native_publication_workspace.v1',
                                 'demiflow.native_publication_workspace.v2'})


def _mapping(value) -> bool:
    return isinstance(value, Mapping)


def _process_lifecycle(value):
    # 10 owns the inventory and its Bounds-aware query; 04 checks the sealed
    # field's closed shape without constructing a child/controller.
    return value is None or (isinstance(value, (tuple, list)) and all(
        isinstance(item, Mapping) and set(item) == {'count', 'ipc_limit', 'inherited_files'}
        and all(type(v) is int and 0 <= v < 2**63 for v in item.values())
        and item['count'] > 0 and item['ipc_limit'] > 0 for item in value))


def _sequence(value) -> bool:
    return isinstance(value, (list, tuple))


def _text(value) -> bool:
    return type(value) is str and bool(value)


def _count(value) -> bool:
    return type(value) is int and value >= 1


def _flag(value) -> bool:
    return type(value) is bool


def _true(value) -> bool:
    return value is True


def fixed_dataset_source(value) -> bool:
    """The closed passive reference shape admitted by source capture."""
    return (isinstance(value, Mapping) and len(value) == 2
            and set(value) == {'schema', 'reference_kind'}
            and type(value['schema']) is str and type(value['reference_kind']) is str
            and value['schema'] == 'demiflow.fixed_dataset_source.v1'
            and value['reference_kind'] == 'lance')


def _terminal_memory(value) -> bool:
    if not _mapping(value):
        return False
    keys = set(value)
    if keys == {'schema', 'resident_bytes'}:                 # bounded terminal workspace
        return _text(value['schema']) and _count(value['resident_bytes'])
    if keys in ({'payload_bytes', 'metadata_bytes'}, {'payload_bytes', 'metadata_bytes', 'carrier'}):
        return (type(value['payload_bytes']) is int and _count(value['metadata_bytes'])
                and ('carrier' not in value or _text(value['carrier'])))
    return False


def _publication(value) -> bool:
    from demiflow.execution.scheduler.dataflow_publication_budget import workspace_bytes
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    try:
        workspace_bytes({'publication_workspace': value})
    except DataflowError:
        return False
    return True


def _shared_actor(value) -> bool:
    return (_mapping(value) and set(value) == {'owner', 'members', 'state_owner'} and _sequence(value['members'])
            and value['owner'] in value['members'] and value['state_owner'] in value['members'])


@dataclass(frozen=True)
class ConfigurationKey:
    name: str
    stage: str
    shape: Callable[[Any], bool]
    meaning: str


def _key(name, stage, shape, meaning):
    return ConfigurationKey(name, stage, shape, meaning)


# Keys the compiler itself writes. Operation fields, source facts and model
# declarations are admitted by ``_admitted`` below and carry no shape here:
# their values are whatever the declaration said.
PREDICTION_KEYS = {key.name: key for key in (
    _key('predict_step', 'lowering', _count, 'the manifest step selected for this model branch'),
    _key('predict_inputs', 'lowering', _mapping, 'prompt argument names mapped to holdout columns'),
    _key('predict_parameters', 'lowering', _mapping, 'the responder parameters of this model branch'),
    _key('predict_model_format', 'lowering', _text, 'model format accepted by the responder'),
)}

def _policy_refs(value):
    from demiflow.execution.contracts.request_shares import request_policy_ref_set
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    try:
        return type(value) in (list, tuple) and bool(request_policy_ref_set(value))
    except DataflowError:
        return False


def _local_read_roots(value):
    from demiflow.execution.contracts.filesystem_access import local_read_roots
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    try:
        return bool(local_read_roots(value))
    except DataflowError:
        return False


def _explicit_request_resources(value):
    return (_mapping(value) and value.keys() == {'policy_refs', 'count'}
            and _policy_refs(value['policy_refs']) and type(value['count']) is int
            and len(value['policy_refs']) <= value['count'] <= 32)


def _external_content_stores(value):
    # The first actual native adapter owns exactly one closed local store.
    # Its provider validates identity; paths alone confer no material authority.
    from demiflow.objects import validate_external_content_declaration
    if type(value) not in (list, tuple) or len(value) != 1:
        return False
    try:
        validate_external_content_declaration(value[0])
    except (TypeError, ValueError):
        return False
    return True


def _write_native_options(value):
    """Check the original closed resource declaration projected by WriteOp."""
    if value is None:
        return True
    from ..data.native_options import NativeOptions, resource_only_options
    if not _mapping(value) or set(value) != {field.name for field in fields(NativeOptions)}:
        return False
    try:
        resource_only_options(NativeOptions(**value), family='sink')
    except (TypeError, ValueError):
        return False
    return True


COMPILER_KEYS: Mapping[str, ConfigurationKey] = {key.name: key for key in (
    _key('fixed_dataset_source', 'capture', fixed_dataset_source,
         'passive complete source reference capability; snapshot/version proof is separate'),
    _key('control_declaration_id', 'shared', _text, 'canonical shared execution declaration bound after graph adaptation'),
    _key('node_concurrency', 'capture', lambda value: value is None or _count(value), 'run-wide node call limit'),
    _key('concurrency_group', 'capture', lambda value: value is None or _text(value), 'reference to the frozen run execution group'),
    *PREDICTION_KEYS.values(),
    _key('process_lifecycle', 'lowering', _process_lifecycle, 'original operator child/IPC/FD inventory; None is unknown'),
    _key('resource_budget', 'lowering', _mapping, 'sealed cumulative sender admission'),
    _key('request_policy_ref', 'lowering', _text, 'declared request policy of the authenticated sender occurrence'),
    _key('request_policy_refs', 'lowering', _policy_refs, 'canonical bounded policies of one authenticated sender occurrence'),
    _key('explicit_request_resources', 'lowering', _explicit_request_resources,
         'passive original callable HTTP resource declarations, copied and bound per instance'),
    _key('material_output', 'lowering', _true, 'trusted adapter emits the common material sidecar'),
    _key('external_content_stores', 'lowering', _external_content_stores,
         'original native reader store declarations; live domain and retention proof is separate'),
    _key('occurrence_id', 'capture', _text, 'the occurrence this kernel was captured as; equals the node identity'),
    _key('execution_contract', 'lowering', _mapping, 'sealed operator execution capabilities'),
    _key('ordered_output', 'lowering', _flag, 'original output ordering commitment'),
    _key('ordered', 'capture', _flag, 'declared union input concatenation order'),
    _key('binding_adapter', 'lowering', _mapping, 'trusted operator adapter identity and version'),
    _key('program', 'capture', _text, 'the occurrence whose sealed program this transform runs; equals the node identity'),
    _key('reducer_program', 'capture', _text, 'the occurrence whose sealed reducer a reduce node folds with'),
    _key('bulk_key_hydration', 'capture', _true, 'hydrate ordered surviving Lance row IDs in bounded batches'),
    _key('lance_key_source', 'capture', _text, 'the key-only source occurrence an exclude_keys node reads its left side from'),
    _key('payload_columns', 'capture', _sequence, 'the columns the excluded side originally selected'),
    _key('default_batch_size', 'capture', _count, 'map_batches batch size taken from the executor when none is declared; rows'),
    _key('batch_size', 'capture', _count, 'fixed write batch size taken from the executor; rows'),
    _key('browser_network', 'lowering', lambda value: value == 'isolated_http_v1', 'original isolated HTTP browser capability required before process startup'),
    _key('local_read_roots', 'lowering', _local_read_roots, 'sealed local filesystem reads requiring actual deployment access proof'),
    _key('request_budgets', 'lowering', _sequence, 'sealed passive model quota alternatives; no request bodies or runtime clients'),
    _key('driver_workspace_bytes', 'lowering', lambda value: type(value) is int and 0 <= value < 2**63, 'serial driver operation peak reserved beside workers and publication'),
    _key('instance_resident_bytes', 'lowering', lambda value: type(value) is int and value >= 0, 'proven fixed instance bytes within the original worker memory grant'),
    _key('shared_instance_resident_bytes', 'lowering', lambda value: type(value) is int and value >= 0, 'the part of instance_resident_bytes held once by a genuinely shared actor instance'),
    _key('task_load_bytes', 'seal', _count, 'peak input buffer bytes for private task program loading'),
    _key('task_batch_rows', 'capture', _count, 'rows per task of a task-scoped kernel; from the executor, else 8192'),
    _key('task_group', 'capture', _text, 'the task group a kernel runs in; a kernel either starts one or joins its producer'),
    _key('task_origin', 'capture', _flag, 'whether this kernel started its task group'),
    _key('shuffle_order_version', 'lowering', _text, 'shuffle formula of a newly compiled random_shuffle; absent in older sealed plans'),
    _key('streaming_map', 'lowering', _true, 'the map declared stream options and runs as a streaming actor'),
    _key('row_result', 'lowering', lambda value: value == 'mapping', 'a standard map returns a single row mapping'),
    _key('callable_scope', 'lowering', _text, 'stream option: one callable per stage or per worker'),
    _key('fixed_worker_min_bytes', 'budget', _count, 'mandatory task working set within its declared worker grant; bytes'),
    _key('codec_min_bytes', 'budget', _count, 'smallest supported kernel workspace; bytes'),
    _key('call_input_min_bytes', 'budget', _count, 'in-flight input the kernel minimum reserves for concurrent per-record calls; bytes'),
    _key('call_output_min_bytes', 'budget', _count, 'output each admitted concurrent per-record call reserves in its byte window; bytes'),
    _key('publication_min_bytes', 'budget', _count, 'smallest supported native publication workspace; bytes'),
    _key('native_input_min_bytes', 'budget', _count, 'kernel floor admitted only when every input is a sealed same_host_shared native view; bytes'),
    _key('aggregate_names', 'lowering', _sequence, 'output column names of the sealed aggregate declaration'),
    _key('integer_aggregate_blocks', 'budget', _flag, 'allow the sealed builtin reducer to combine exact integer rows'),
    _key('aggregate_batch_rows', 'capture', _count, 'largest integer fold block permitted by the captured input batch ceilings'),
    _key('terminal_memory', 'budget', _terminal_memory, 'terminal index and payload windows, or one bounded workspace; bytes'),
    _key('completion_barrier', 'lowering', lambda value: value in ('authenticated_finite_input', 'ordered_fixed_write'),
         'the effect requires an authenticated complete finite input'),
    _key('target_kind', 'lowering', _text, 'the passive native target carrier'),
    _key('commit_scope', 'lowering', lambda value: value in ('whole', 'batch'),
         'publication scope supplied by the original target capability'),
    _key('native_options', 'lowering', _write_native_options,
         'closed native resource declaration explicitly projected for WriteOp'),
    _key('fixed_input_batch_rows', 'lowering', _count, 'approved target membership; run batching cannot regroup it'),
    _key('reference_kind', 'lowering', lambda value: value in (None, 'material', 'lance'),
         'approved confirmed reference shape, or None when the target has no output reference'),
    _key('write_selection', 'lowering', _flag, 'the sealed write predicate uses its ordinary semantic state owner'),
    _key('publication_workspace', 'budget', _publication, 'resident window of a native publication; bytes'),
    _key('input_carrier', 'budget', _text, 'the terminal consumes stored row references from its producer'),
    _key('wide_body_refs', 'capture', _true, 'sort may retain wide record bodies once across merge passes'),
    _key('small_right_index', 'capture', _true, 'finite join may probe a complete bounded right index'),
    _key('output_carrier', 'budget', _text, 'the join publishes stored row references to its terminal'),
    _key('reducer_memory_v1', 'budget', _mapping, 'declared memory contract of a reducer'),
    _key('graph_route', 'graph', _mapping, 'routing declaration of a routed graph, on its router'),
    _key('graph_reader', 'graph', _text, 'the reader a branch belongs to, on the first node of the branch'),
    _key('graph_observe', 'graph', _true, 'completion of this node is reported in the graph result'),
    _key('graph_private_tag', 'graph', _mapping, 'the platform tag closing a branch and the producer it follows'),
    _key('graph_literal_prefix', 'graph', _sequence, 'the literal source and plain maps that may share one worker'),
    _key('graph_result', 'graph', _mapping, 'ancestor, router and target occurrences, on the terminal'),
    _key('actor_binding_version', 'shared', _count, 'this node runs an actor instance whose ownership is declared'),
    _key('actor_recovery_rows', 'shared', _true, 'the actor declares recovery rows'),
    _key('shared_auxiliary_state', 'shared', _true, 'independent adapter state is retained alongside the semantic owner'),
    _key('shared_actor', 'shared', _shared_actor, 'owner, members and state owner of one shared actor instance'),
)}

# Stream options are copied onto a map that declares them; on the operations that
# declare the same names as fields they are ordinary declaration keys.
STREAM_KEYS = frozenset({'streaming_map', 'concurrency', 'callable_scope', 'execution', 'queue_depth', 'catch',
                         'row_result', 'hard_timeout', 'node_concurrency', 'concurrency_group'})
CONTROL_KEYS = frozenset({'concurrency', 'node_concurrency', 'concurrency_group', 'control_declaration_id'})
VARIANT_KEYS = frozenset({'process_lifecycle', 'resource_budget', 'request_policy_ref', 'request_policy_refs', 'explicit_request_resources'})
GRAPH_MARKS = frozenset({'graph_route', 'graph_reader', 'graph_observe', 'graph_private_tag', 'graph_literal_prefix'})
SHARED_KEYS = frozenset({'actor_binding_version', 'actor_recovery_rows', 'shared_actor', 'shared_auxiliary_state'})

_KEYED = frozenset({'kind', 'op', 'on', 'right_on', 'how', 'suffix', 'chunk_bytes', 'max_rows', 'output'})
SOURCE_KEYS: Mapping[str, frozenset] = {
    'items': frozenset({'kind', 'rows', 'items'}),
    'range': frozenset({'kind', 'count'}),
    'file': frozenset({'kind', 'format', 'paths', 'options'}),
    'sql': frozenset({'kind', 'sql', 'options', 'connection_factory'}),
    'lance': frozenset({'kind', 'query', 'key_only'}),
    'materialized': frozenset({'kind', 'row_count', 'reference', 'record_material_refs_max'}),
    'iterable': frozenset({'kind', 'factory'}),
    'datasource': frozenset({'kind', 'datasource'}),
    'literal_empty': frozenset({'kind'}),
    'join': _KEYED | {'output_carrier', 'small_right_index'},
    'exclude_keys': _KEYED | {'lance_key_source', 'payload_columns', 'bulk_key_hydration'},
    'reduce': _KEYED | {'reducer_program', 'reducer_memory_v1'},
    'groups': _KEYED,
    'union': frozenset({'kind', 'inputs', 'ordered'}),
}
_JOURNAL = frozenset({'private_journal', 'collect_journal_totals'})
MODEL_KEYS: Mapping[str, frozenset] = {
    'prompt': frozenset({'prompt_name', 'inputs', 'output', 'outputs', 'options', 'max_requests', 'response_format',
                         'model', 'content_hash', 'node_id', 'concurrency', 'catch', 'managed_http_service_digest',
                         'managed_http_devices', 'route', 'routes', 'route_limits', 'isolate_route_failures'}) | _JOURNAL,
    'embedding': frozenset({'inputs', 'output', 'max_batch', 'flush_interval', 'concurrency', 'model_contract',
                            'managed_http_devices', 'max_requests', 'node_id', 'options'}) | _JOURNAL,
    'agent': frozenset({'concurrency', 'queue_depth', 'label', 'runtime', 'resources', 'node_id', 'catch', 'options'}),
    'fetch': frozenset({'output', 'concurrency', 'requests', 'checkpoint', 'checkpoint_operator', 'query',
                        'search_spec', 'node_id'}),
    'document': frozenset({'request', 'output', 'node_id'}),
}
TERMINAL_KEYS = frozenset({'integer_aggregate_blocks', 'kind', 'arguments', 'terminal_memory', 'publication_workspace', 'input_carrier',
                           'graph_result'})
SCHEMA_KEY = 'declared_arrow_schema'

# Written after compilation, when a plan is sealed for thread programs. A newly
# compiled graph does not carry it yet.
SEAL_KEYS = frozenset({'thread_attempt'})
# Keys a kernel reads that no compile stage writes. They are two different things.
#
# The earlier sealed form of a reduce node. A reduce is sealed today as one
# reducer program that carries its initial accumulator and keyword arguments.
# Before that, the node carried them inline. The reduce kernel still reads the
# inline form so that an unfinished run sealed in it is validated against its
# original grant (kernels/relational.py, "Legacy sealed plans keep their original
# identity and grant"; pinned by the reducer memory tests).
HISTORICAL_KEYS: Mapping[str, str] = {
    'initial': 'inline initial accumulator of a reduce sealed in the earlier form',
    'initial_program': 'program holding the initial accumulator of a reduce sealed in the earlier form',
    'reducer_kwargs': 'inline reducer keyword arguments of a reduce sealed in the earlier form',
}
# The retired kernel-level aggregate has no execution reader. AggregateOp's
# callable tuple belongs to its sealed program, never an inline configuration.
UNPRODUCED_KEYS: Mapping[str, str] = {}
# A newly compiled graph that carried one of either group would be reported.
READ_WITHOUT_WRITER: Mapping[str, str] = {**HISTORICAL_KEYS, **UNPRODUCED_KEYS}


@lru_cache(maxsize=None)
def declared_fields(kind: str):
    """The configuration keys a typed operation declares, or ``None`` when ``kind`` is not one."""
    from ..data import plan
    operation = getattr(plan, kind, None)
    if not (isinstance(operation, type) and is_dataclass(operation)):
        return None
    keys = frozenset(field.name for field in fields(operation)) - NOT_COPIED
    # The callable tuple is sealed as a program. Only aggregate_names is
    # emitted by the lowering; an inline callable tuple is never admitted.
    return keys - {'aggregates'} if kind == 'AggregateOp' else keys


@lru_cache(maxsize=None)
def _has_field(kind: str, name: str) -> bool:
    from ..data import plan
    operation = getattr(plan, kind, None)
    return isinstance(operation, type) and is_dataclass(operation) and any(f.name == name for f in fields(operation))


def _admitted(node) -> frozenset | None:
    """Every key this node may carry, or ``None`` when its kind is not known to the schema."""
    kind = node.kernel.kind
    if node.kind == 'terminal':
        return TERMINAL_KEYS | {'occurrence_id', 'codec_min_bytes', 'publication_min_bytes'} | ({'sink_id'} if kind == 'fixed_dataset' else set())
    contract = {'execution_contract', 'ordered_output', 'binding_adapter', 'instance_resident_bytes', 'shared_instance_resident_bytes', 'local_read_roots', 'request_budgets', 'driver_workspace_bytes', 'browser_network', 'process_lifecycle'}
    if node.kind in ('source', 'relational'):
        keys = SOURCE_KEYS.get(kind)
        return None if keys is None else (keys | {'occurrence_id', SCHEMA_KEY, 'graph_observe', 'codec_min_bytes'}
                                         | ({'fixed_dataset_source'} if node.kind == 'source' else set())
                                         | (contract if node.kind == 'relational' else set()))
    common = {'occurrence_id', 'program', 'codec_min_bytes', 'call_input_min_bytes', 'call_output_min_bytes',
              'native_input_min_bytes'} | GRAPH_MARKS | SHARED_KEYS
    common |= contract
    if kind in MODEL_KEYS:
        # Only a prompt answered by a fitted model selection carries the model facts of its branch.
        prediction = set(PREDICTION_KEYS) if kind == 'prompt' else set()
        # An image prompt hands its answers to the common material sidecar, like a material MapOp.
        material = ({'material_output'} if kind == 'prompt'
                    and node.kernel.configuration.get('response_format') == 'image' else set())
        return (MODEL_KEYS[kind] | common | CONTROL_KEYS | {'request_policy_ref', 'request_policy_refs'}
                | prediction | material)
    declared = declared_fields(kind)
    if declared is None:
        return None
    keys = declared | common
    if _has_field(kind, 'stream_options'):
        keys |= STREAM_KEYS
    if _has_field(kind, 'callable'):
        keys |= VARIANT_KEYS
    if _has_field(kind, '_execution_token'):
        keys |= CONTROL_KEYS
    if kind == 'MapOp' and node.kernel.configuration.get('material_output') is True:
        keys |= {'resource_budget', 'material_output', 'request_policy_ref', 'external_content_stores'}
    if kind == 'MapBatchesOp':
        keys |= {'default_batch_size'}
    if kind == 'SortOp':
        keys |= {'wide_body_refs'}
    if kind == 'AggregateOp':
        keys |= {'aggregate_names', 'integer_aggregate_blocks', 'aggregate_batch_rows'}
    if kind == 'WriteOp':
        # The same bounded Arrow codec carries the producer's passive input
        # structure here. It is not the write's output_ref-enriched schema.
        keys |= {SCHEMA_KEY, 'completion_barrier', 'target_kind', 'publication_workspace', 'publication_min_bytes', 'batch_size', 'write_selection', 'fixed_input_batch_rows', 'reference_kind', 'input_carrier', 'output_carrier', 'commit_scope', 'native_options'}
    if kind == 'RandomShuffleOp':
        keys |= {'shuffle_order_version'}
    if kind in TASK_KINDS:
        keys |= {*TASK_KEYS, 'task_load_bytes', 'fixed_worker_min_bytes'}
    if kind in TASK_FOLLOWERS:
        keys |= {'task_group'}
    return frozenset(keys)


@dataclass(frozen=True)
class _Finding:
    """Process-local diagnostics, never part of a compiled or sealed plan."""
    code: str
    category: str
    stage: str
    node_kind: str
    kernel_kind: str
    occurrence_id: str
    key: str | None
    message: str

    def text(self):
        return self.kernel_kind + ' ' + self.occurrence_id[:12] + ': ' + self.message


def _identity(value):
    # Identity fields come from DTOs. Unexpected user-controlled text is hashed,
    # not logged, including an exception's message or an unknown key/kind.
    if type(value) is str and len(value) <= 64 and all(c in '0123456789abcdef' for c in value):
        return value
    return _opaque(value)


def _opaque(value):
    raw = value if type(value) is str else type(value).__name__
    return hashlib.sha256(raw.encode('utf-8', errors='replace')).hexdigest()[:16]


def _key_label(name, admitted):
    known = name in COMPILER_KEYS or name in admitted or name in TERMINAL_KEYS
    known = known or any(name in keys for keys in (*SOURCE_KEYS.values(), *MODEL_KEYS.values()))
    return name if known else 'unknown#' + _opaque(name)


def _finding(node, code, message, *, stage, key=None, category='invariant'):
    kind = node.kernel.kind
    known = kind in SOURCE_KEYS or kind in MODEL_KEYS or declared_fields(kind) is not None
    # Terminal names are validated by the compiler, but a diagnostic must not
    # reflect arbitrary text supplied by a standalone caller.
    if node.kind == 'terminal':
        from .dataflow_registry import terminal_registry
        known = kind in terminal_registry()
    return _Finding(code, category, stage, node.kind if node.kind in (
        'source', 'relational', 'transform', 'terminal') else 'unknown',
        kind if known else 'unknown#' + _opaque(kind), _identity(node.occurrence_id), key, message)


def _check_error(stage):
    return _Finding('check_error', 'check_error', stage, '', '', '', None,
                    'configuration schema check failed; inspection is incomplete')


def _node_findings(node, by_occurrence, *, stage='final'):
    configuration, kind = node.kernel.configuration, node.kernel.kind
    admitted = _admitted(node)
    def finding(code, message, *, key=None, category='invariant'):
        return _finding(node, code, message, stage=stage, key=key, category=category)
    if admitted is None:
        yield finding('unknown_kind', 'kind is not described by the configuration schema', category='observation')
        return
    for name in configuration:
        if name not in admitted:
            label = _key_label(name, admitted)
            yield finding('unknown_key', 'key ' + label + ' is not admitted on this node',
                          key=label, category='observation')
    declared = (declared_fields(kind) or frozenset()) if node.kind == 'transform' else frozenset()
    invalid = set()
    for name, value in configuration.items():
        described = COMPILER_KEYS.get(name)
        if described is None or name not in admitted or name in declared:
            continue
        if not described.shape(value):
            invalid.add(name)
            yield finding('compiler_key_shape', 'key ' + name + ' does not have the shape its writer gives it', key=name)
    if ('publication_workspace' in configuration or 'publication_min_bytes' in configuration) and not (
            {'publication_workspace', 'publication_min_bytes'} & invalid):
        from demiflow.execution.scheduler.dataflow_publication_budget import workspace_bytes
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        try:
            workspace_bytes(configuration)
        except DataflowError:
            yield finding('publication_range', 'publication minimum and target must share the original owner contract',
                          key='publication_workspace')
    if 'occurrence_id' not in invalid and configuration.get('occurrence_id') != node.occurrence_id:
        yield finding('occurrence_binding', 'occurrence_id does not name this node', key='occurrence_id')
    for name, code in (('program', 'program_binding'), ('reducer_program', 'reducer_binding')):
        if name in configuration and name not in invalid and configuration[name] != node.occurrence_id:
            yield finding(code, name + ' does not name this node', key=name)
    if node.kind == 'terminal' and configuration.get('kind') != kind:
        yield finding('terminal_kind', 'terminal kind differs from its kernel kind', key='kind')
    if 'external_content_stores' in configuration:
        from ..execution.contracts.dataflow_kinds import binding_adapter_for
        if (node.kind != 'transform' or kind != 'MapOp'
                or configuration.get('material_output') is not True
                or configuration.get('binding_adapter') != binding_adapter_for('MapOp', 'material_output')):
            yield finding('external_content_binding', 'external stores require the original material reader binding',
                          key='external_content_stores')
    if node.kind != 'transform':
        reference = configuration.get('lance_key_source')
        # Hashability is insufficient: [] freezes to a hashable tuple, [{}] to
        # an unhashable tuple. Neither is an occurrence reference.
        if _text(reference):
            source = by_occurrence.get(reference)
            if source is None or source.kind != 'source':
                yield finding('source_reference', 'lance_key_source does not name a source of this graph',
                              key='lance_key_source')
        return
    present = [name for name in TASK_KEYS if name in configuration]
    if 'streaming_map' not in invalid:
        if task_scope_eligible(kind, configuration):
            if len(present) != len(TASK_KEYS):
                yield finding('task_complete', 'a task-scoped kernel needs task_batch_rows, task_group and task_origin together')
        elif kind in TASK_FOLLOWERS:
            if present not in ([], ['task_group']):
                yield finding('task_follower', 'a projection may only join a task group')
        elif present:
            yield finding('task_outside_scope', 'task keys on a kernel that is not task-scoped')
    if ('default_batch_size' in configuration and 'default_batch_size' not in invalid
            and configuration.get('batch_size')):
        yield finding('batch_default_conflict', 'default_batch_size beside a declared batch_size', key='default_batch_size')
    shared = configuration.get('shared_actor')
    if ('shared_actor' not in invalid and _mapping(shared) and _sequence(shared.get('members'))
            and node.occurrence_id not in shared['members']):
        yield finding('shared_membership', 'shared_actor does not list this node', key='shared_actor')


def _findings(nodes, connections, *, stage):
    """One rule source for whole graphs and mature capture stages.

    ``connections`` yields occurrence pairs; no public graph DTO is fabricated
    for intermediate stages. A checker defect preserves earlier findings and
    does not prevent inspection of other nodes. No exception text is exposed.
    """
    by_occurrence = {node.occurrence_id: node for node in nodes}
    for node in nodes:
        try:
            yield from _node_findings(node, by_occurrence, stage=stage)
        except Exception:
            yield _check_error(stage)
    consumers = {}
    for producer, consumer in connections:
        consumers.setdefault(producer, []).append(by_occurrence.get(consumer))
    for node in nodes:
        carrier = node.kernel.configuration.get('output_carrier')
        if not _text(carrier):
            continue                 # already a shape finding, or no carrier
        try:
            targets = consumers.get(node.occurrence_id, ())
            # All outgoing consumers must understand this representation. A
            # consumer's bad input shape has its own finding; do not guess it.
            mismatch = not targets or any(target is None or (
                target.kernel.configuration.get('input_carrier') is None or (
                    _text(target.kernel.configuration.get('input_carrier')) and
                    target.kernel.configuration.get('input_carrier') != carrier)) for target in targets)
            if mismatch:
                yield _finding(node, 'carrier_pair', 'output_carrier has no matching consumer',
                               stage=stage, key='output_carrier', category='observation')
        except Exception:
            yield _check_error(stage)


def _scan(nodes, connections, *, stage):
    try:
        yield from _findings(nodes, connections, stage=stage)
    except Exception:
        yield _check_error(stage)    # retain partial results even if indexing fails


def _graph_findings(graph, *, stage='final'):
    try:
        yield from _scan(graph.nodes, ((edge.producer, edge.consumer) for edge in graph.edges), stage=stage)
    except Exception:
        yield _check_error(stage)


def configuration_findings(graph) -> tuple[str, ...]:
    """All diagnostics, including a checker failure; an empty tuple means a complete clean scan."""
    return tuple(finding.text() for finding in _graph_findings(graph))


def _report(findings, *, action_id, stage, node_count, edge_count, collect_all, _reject=False):
    samples, all_text = [], [] if collect_all else None
    rejected, rejected_count = [], 0
    counts = {}
    categories = {}
    total = 0
    for finding in findings:
        total += 1
        counts[finding.code] = counts.get(finding.code, 0) + 1
        categories[finding.category] = categories.get(finding.category, 0) + 1
        if len(samples) < _MAX_REPORTED:
            samples.append(finding)
        if all_text is not None:
            all_text.append(finding.text())
        if _reject and (finding.code in _REJECT_BINDINGS or (
                finding.code == 'compiler_key_shape' and finding.key in _REJECT_SHAPES)):
            rejected_count += 1
            if len(rejected) < 4:
                rejected.append(finding)
    action = _identity(action_id)
    for finding in samples:
        _LOG.warning('configuration schema: action %s: %s', action, finding.text())
    if total > len(samples):
        _LOG.warning('configuration schema: action %s: and %d more findings', action, total - len(samples))
    summary = {'version': 1, 'pid': os.getpid(), 'action': action, 'stage': stage,
               'nodes': node_count, 'edges': edge_count, 'findings': total,
               'codes': counts, 'categories': categories, 'check_completed': 'check_error' not in counts}
    _LOG.debug('configuration schema: action %s: %d nodes checked, %d findings',
               action, node_count, total, extra={'configuration_schema': summary})
    if rejected_count:
        from ..execution.contracts.dataflow_errors import DataflowError
        locations = [f.code + ('/' + f.key if f.key else '') + ' at ' +
                     f.node_kind + ' ' + f.occurrence_id[:12] for f in rejected]
        message = 'Compiled configuration invariant at ' + stage + ': ' + '; '.join(locations)
        raise DataflowError('INVALID_CONTRACT', message[:1024], retryable=False,
            context={'stage': stage, 'finding_count': rejected_count,
                     'inspection_completed': summary['check_completed'], 'locations': locations})
    return tuple(all_text) if all_text is not None else None


def report_configuration(graph) -> tuple[str, ...]:
    """Warn, never reject; retain partial diagnostics on an incomplete inspection.

    This compatibility API returns every diagnostic. The compiler uses the
    bounded stage reporter instead; it does not retain a full finding list.
    """
    return _report(_graph_findings(graph), action_id=getattr(graph, 'action_id', None), stage='final',
                   node_count=len(getattr(graph, 'nodes', ())), edge_count=len(getattr(graph, 'edges', ())),
                   collect_all=True)


def report_configuration_stage(nodes, connections, *, action_id, stage, edge_count,
                               _purpose=_NEW):
    """Check one mature boundary; reject only qualified new-compile violations.

    Connections are occurrence pairs, including at stages with private integer
    edge indices. No intermediate public graph, digest or configuration copy is
    needed. Only historical declaration rechecks retain warning semantics.
    """
    _check_purpose(_purpose)
    _report(_scan(nodes, connections, stage=stage), action_id=action_id, stage=stage,
            node_count=len(nodes), edge_count=edge_count, collect_all=False,
            _reject=_purpose is _NEW or _purpose is _SCHEMA_ONLY)
