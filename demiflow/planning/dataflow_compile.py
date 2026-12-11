"""Pure structural capture and semantic compilation of a v3 dataflow action.

The compiler traverses real SourcePlan/PlanInput/LogicalPlan objects and registers
a complete multi-port DAG. It never executes a source, UDF, actor constructor,
network call or model. Shared prefixes are aliased by construction reference
within a single traversal; two independent calls are never merged because they
share a function. Identity formulas follow IDENTITY.md and the canonical encoder
is reused from recovery_contract; dag_id is computed once by C004.
"""
from __future__ import annotations

from dataclasses import fields, is_dataclass, replace
from types import MappingProxyType
from typing import Any, Mapping

from ..data import plan as ops
from ..data.dataflow_operation import NativeOperation
from ..data.plan import CallableSpec, LogicalOp, LogicalPlan
from ..data.sources import (
    ItemsSource,
    KeyedSource,
    SourcePlan,
    UnionSource,
)
from ..execution.contracts.dataflow import (
    ActionProgram,
    ActionRequest,
    ArtifactRef,
    Bounds,
    CompiledDataflow,
    DataflowGraph,
    FitJobNode,
    GraphEdge,
    GraphNode,
    InputPort,
    KernelSpec,
    PlanInputBinding,
    ProgramDeclaration,
)
from ..execution.contracts.dataflow_codec import compute_graph_digest
from ..execution.contracts.dataflow_errors import DataflowError
from ..execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
from ..execution.contracts.dataflow_kinds import NATIVE, TYPED, kinds_with, traits_of
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.seal.program_identity import describe
from .dataflow_budget import (
    CodecWindow, codec_window, default_profile, declare_codec_windows, relational_profile, terminal_budget,
)
from .dataflow_registry import operator_registry, source_registry, terminal_registry
from .dataflow_configuration import _NEW, _SCHEMA_ONLY, _check_purpose

_SCHEMA = "demiflow.dataflow_graph.v3"
_NON_SEMANTIC_FIELDS = frozenset({"runtime_contract", "label", "node_id", "source_dataset", "_execution_token"})
# The compiler symbol of a kind lowered by compile_kernel_spec itself. Any other
# registered compiler symbol names the kind's own lowering function:
#     lower(operation, *, program_ref, bounds) -> KernelSpec
_GENERIC_LOWERING = "demiflow.planning.dataflow_compile:compile_kernel_spec"

# kind -> (state, effect, resource_role, mergeable). Traits are declarations; the
# physical planner refines resources. Unknown UDF state is never claimed pure.
# Typed operations and native declarations are looked up separately, as before:
# a NativeOperation that names a typed operation finds no traits and is refused.
_TRAITS: Mapping[str, tuple[str, str, str, bool]] = traits_of(TYPED)
_NATIVE_TRAITS: Mapping[str, tuple[str, str, str, bool]] = traits_of(NATIVE)
# Service declarations whose state hooks and original commit scopes own recovery
# replace the traits of the operation that carries them. The names are the ones
# execution.dataflow_native.native_variant reports. A stream write that carries a
# user predicate has unproven state and is deliberately absent: it is not upgraded.
_VARIANT_TRAITS: Mapping[str, tuple[str, str, str, bool]] = MappingProxyType({
    "resource_effect": ("none", "journaled", "io", False),
    "resource_material_output": ("none", "journaled", "io", False),
    "verified_read": ("adapter", "journaled", "io", False),
})
_ORDERING_KINDS = kinds_with("global_ordering")
_FINITE_COMPLETE_KINDS = kinds_with("finite_complete")


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    return value


def _plain(value: Any) -> Any:
    """Deep-convert frozen declarations back to plain Json for identity hashing."""
    if isinstance(value, Mapping):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def _error(code: str, message: str, **context: Any) -> DataflowError:
    return DataflowError(code, message, context=context)


def _hash(value: Any) -> str:
    try:
        return identity(value)
    except Exception as exc:  # canonical encoder budget/strict-Json failure
        raise _error("BUDGET_EXCEEDED", "identity projection exceeds budget: " + str(exc)) from exc


def _callable_code_identity(spec: CallableSpec) -> Mapping[str, Any]:
    return {
        "target": describe(spec.target),
        "constructor_args": describe(spec.constructor_args),
        "constructor_kwargs": describe(dict(spec.constructor_kwargs)),
        "call_args": describe(spec.call_args),
        "call_kwargs": describe(dict(spec.call_kwargs)),
    }


def _operation_semantic_facts(operation: LogicalOp) -> Mapping[str, Any]:
    if type(operation) is ops.AggregateOp:
        from demiflow.execution.seal.program_identity import operation_identity
        return operation_identity(operation)
    if isinstance(operation, NativeOperation):
        return {
            "native_kind": operation.kind,
            "configuration": _plain(operation.configuration),
            "bindings": _plain(operation.bindings),
            "factory": _callable_code_identity(operation.factory),
        }
    if is_dataclass(operation):
        from demiflow.execution.seal.plan_facts import operation_facts
        from demiflow.execution.seal.program_identity import operation_identity
        try:
            fact = operation_facts(operation)
        except (RuntimeError, ValueError, TypeError):
            fact = {}
        if fact.get('native') is not None:
            return operation_identity(operation)
        return {
            "type": type(operation).__module__ + "." + type(operation).__qualname__,
            "fields": {
                f.name: describe(getattr(operation, f.name))
                for f in fields(operation) if f.name not in _NON_SEMANTIC_FIELDS
            },
        }
    raise _error("INVALID_CONTRACT", "operation is not a declared logical op")


def _source_semantic_facts(source: SourcePlan) -> Mapping[str, Any]:
    """Compose graph-source identity from the original passive source facts."""
    if isinstance(source, KeyedSource):
        return {"kind": "keyed", "op": source.kind,
                "on": list(source.on), "right_on": list(source.right_on),
                "how": source.how, "suffix": source.suffix,
                "chunk_bytes": source.chunk_bytes, "max_rows": source.max_rows,
                "output": source.output}
    if isinstance(source, UnionSource):
        return {"kind": "union", "inputs": len(source.inputs), "ordered": source.ordered}
    if type(source) is _LiteralEmptySource:
        return {"kind": "literal_empty"}
    from demiflow.execution.sources.declarations import describe_source_semantics
    return describe_source_semantics(source, describe=describe)


def _source_kind(source: SourcePlan) -> str:
    if isinstance(source, KeyedSource):
        return source.kind
    if isinstance(source, UnionSource):
        return "union"
    if type(source) is _LiteralEmptySource:
        return "literal_empty"
    from demiflow.execution.sources.declarations import source_declaration_kind
    return source_declaration_kind(source)


def _lowering(symbol: str):
    """Resolve a registered lowering function from its ``module:name`` symbol, on use."""
    module_name, separator, name = symbol.partition(":")
    if not separator or not module_name.startswith("demiflow."):
        raise _error("INVALID_CONTRACT", "lowering symbol is outside the engine: " + symbol)
    import importlib
    function = getattr(importlib.import_module(module_name), name, None)
    if not callable(function):
        raise _error("INVALID_CONTRACT", "unknown lowering symbol: " + symbol)
    return function


def _input_port(name: str, kind: str) -> InputPort:
    finite = kind in _FINITE_COMPLETE_KINDS or name in {"left", "right"}
    ordering = "global" if kind in _ORDERING_KINDS else "none"
    return InputPort(
        name=name,
        requirement="finite_complete" if finite else "incremental",
        ordering=ordering,
        schema_ref=None,
    )


def compile_aggregate(operation, *, program_ref, bounds):
    from ..data.aggregate import Count, Sum

    profile = default_profile(operation, bounds=bounds, state="auto_json")
    control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
    memory = min(profile.requests["memory_bytes"], bounds.max_resident_bytes - control)
    profile = replace(profile, requests={**profile.requests, "memory_bytes": memory})
    return KernelSpec(
        kind="AggregateOp", implementation_ref=program_ref,
        configuration={"aggregate_names": list(operation.names),
                       "integer_aggregate_blocks": all(type(a) in (Count, Sum) for a in operation.aggregates)},
        inputs=(_input_port("main", "AggregateOp"),),
        state="none", effect="pure", resource_role="cpu", profile=profile,
        output_bound_bytes=bounds.max_row_bytes, mergeable=False,
    )


def compile_write(operation, *, program_ref, bounds):
    from demiflow.execution.compiler_support.dataflow_native import graph_write_configuration
    from demiflow.execution.scheduler.dataflow_publication_budget import FIELD, PHASE_SCHEMA, SCHEMA
    from .dataflow_budget import payload_workspace

    config = graph_write_configuration(operation)
    from demiflow.execution.compiler_support.dataflow_native import graph_write_state
    state = graph_write_state(operation)
    batch = config['commit_scope'] == 'batch'
    config['completion_barrier'] = 'ordered_fixed_write' if batch else 'authenticated_finite_input'
    if batch:
        config['batch_size'] = config.get('fixed_input_batch_rows', 256)
    from demiflow.execution.compiler_support.dataflow_native import write_publication_workspace
    fixed = write_publication_workspace(operation, input_bytes=bounds.max_row_bytes)
    resident = payload_workspace(bounds) + bounds.max_batch_bytes + fixed
    # Publication decodes, converts and feeds the native writer through the
    # original measured workspace. Its preferred codec room is elastic just
    # like a worker's, but one input batch, one row and target-owned fixed
    # costs must still fit. The runtime checks every actual co-resident copy
    # before conversion; this does not promise that every maximum-sized row
    # fits a smaller physical allocation.
    minimum = bounds.max_batch_bytes + bounds.max_row_bytes + fixed
    if config['target_kind'] == 'lance_schema_merge':
        from demiflow.lance.schema_merge import SCHEMA_MERGE_RSS
        resident += SCHEMA_MERGE_RSS
        minimum = resident  # Keep the specialized whole native working set.
        control = max(1, min(bounds.max_control_bytes, bounds.max_resident_bytes // 8))
        if resident + control >= bounds.max_resident_bytes:
            raise _error('RESOURCE_INFEASIBLE', 'Lance schema merge leaves no owned write worker memory',
                         resource='memory_bytes', required=resident + control + 1, available=bounds.max_resident_bytes)
    # A custom target's start/prepare/commit/inspect/notification methods share
    # one instance for the action. Its grant therefore coexists with the first
    # worker too; runtime cannot reclaim a phased grant after placement used it.
    config[FIELD] = {'schema': SCHEMA if config['target_kind'] == 'datasink' else PHASE_SCHEMA,
                     'resident_bytes': resident}
    if minimum < resident:
        config['publication_min_bytes'] = minimum
    # A selected batch durably retains its post-predicate state before the
    # target effect. This business-side copy can coexist with the background
    # local-head saver: account it separately, inside the original run budget.
    from demiflow.execution.compiler_support.dataflow_native import write_selection_workspace
    selection_workspace = (write_selection_workspace(bounds=bounds)
                           if batch and state == 'adapter' else 0)
    return KernelSpec(kind='WriteOp', implementation_ref=program_ref, configuration=config,
                      inputs=(InputPort(name='main', requirement='incremental', ordering='global', schema_ref=None)
                              if batch else _input_port('main', 'WriteOp'),), state=state, effect='journaled',
                      resource_role='cpu', profile=default_profile(operation, bounds=bounds, state=state,
                          additional_instance_bytes=selection_workspace),
                      output_bound_bytes=bounds.max_row_bytes, mergeable=False)


def _with_operator_facts(kernel, *, operation=None, facts=None, bounds=None):
    from demiflow.execution.compiler_support.dataflow_native import operator_execution_fields

    fields, effect = operator_execution_fields(kernel, operation=operation, facts=facts)
    configuration = {**_plain(kernel.configuration), **fields}
    if 'request_policy_refs' in fields:
        configuration.pop('request_policy_ref', None)
    if operation is not None and hasattr(operation, '_execution_token'):
        options = getattr(operation, 'stream_options', None) or operation
        from demiflow.execution.contracts.dataflow import ExecutionLimits
        limits = ExecutionLimits(getattr(options, 'concurrency', 1),
                                 getattr(options, 'node_concurrency', None),
                                 getattr(options, 'concurrency_group', None))
        if limits.node is not None or limits.group is not None:
            configuration.update(concurrency=limits.replica, node_concurrency=limits.node,
                                 concurrency_group=limits.group)
        elif 'concurrency' in configuration:
            configuration['concurrency'] = limits.replica
    profile = kernel.profile
    if fields.get('browser_network') is not None:
        profile = replace(profile, requirements={**_plain(profile.requirements or {}),
            'browser_network': fields['browser_network']})
    additional = (facts or {}).get('additional_instance_bytes', 0)
    if type(additional) is not int or additional < 0:
        raise _error('INVALID_CONTRACT', 'Additional instance bytes must be a finite nonnegative fact')
    if additional:
        resources = getattr(getattr(operation, 'native_options', None), 'worker_resources', None) or {}
        # Fixed resources must fit the original run even without an explicit
        # worker request. The same check also keeps them inside that request.
        default_profile(operation, bounds=bounds, state=kernel.state,
            concurrency=kernel.configuration.get('concurrency', 1),
            additional_instance_bytes=additional)
        if 'memory_bytes' not in resources:
            profile = replace(profile, requests={**profile.requests,
                              'memory_bytes': profile.requests['memory_bytes'] + additional})
    return replace(kernel, configuration=configuration, effect=effect, profile=profile)


def compile_kernel_spec(
    operation: LogicalOp, *, program_ref: ArtifactRef | None, bounds: Bounds
) -> KernelSpec:
    """Translate a real operation into a KernelSpec without instantiating it."""
    registry = operator_registry()
    if type(operation) is NativeOperation:
        kind = operation.kind
    else:
        kind = type(operation).__name__
    definition = registry.get(kind)
    if definition is None:
        raise _error("UNSUPPORTED_CAPABILITY", "operator kind is not registered: " + kind)
    if type(operation) is NativeOperation:
        # A native declaration is the name a public entry preflights against. It has no
        # callable and no typed fields to lower; the entry that declares it appends a typed
        # operation, and that is what gets lowered. Refuse it here, by name, instead of
        # failing further down on whichever part of the declaration does not fit a kernel.
        raise _error("UNSUPPORTED_CAPABILITY",
                     "native declaration cannot be lowered directly: " + kind
                     + "; declare it through its Dataset entry, which lowers to a typed operation")
    # Synchronous and streaming plans share one resource/host policy. Retired
    # Ray Data pool controls must not be silently discarded by this compiler.
    from ..data.native_options import validate_stream_native_options
    validate_stream_native_options(getattr(operation, 'native_options', None))
    from demiflow.execution.compiler_support.dataflow_native import declaration_lowering, describe_operator

    facts = describe_operator(operation, bounds=bounds)
    request_options = getattr(operation, 'stream_options', None) or operation
    request_policy = getattr(request_options, 'request_policy', None)
    if type(operation) in (ops.MapOp, ops.BoundMapOp, ops.MapBatchesOp, ops.FlatMapOp, ops.FilterOp) and request_policy is not None:
        resources = facts.get('explicit_request_resources')
        if (type(request_policy) is not str or not 0 < len(request_policy) <= 256
                or request_policy != request_policy.strip()):
            raise _error('INVALID_CONTRACT', 'request_policy must be a nonblank policy name')
        if resources is None or request_policy not in resources['policy_refs']:
            raise _error('UNSUPPORTED_CAPABILITY',
                         'Ordinary request_policy requires its explicit controlled RequestClient resource')
    # A recognised model declaration is lowered by the function registered for it,
    # and a kind that registers its own lowering is lowered by that function. Both
    # are resolved from their registered symbols; neither module is named here.
    declared = declaration_lowering(facts['model'])
    if declared is not None:
        selected = _lowering(declared)(operation, facts['declaration'], program_ref=program_ref, bounds=bounds)
        return _with_operator_facts(selected, operation=operation, facts=facts, bounds=bounds)
    if definition.compiler_symbol != _GENERIC_LOWERING:
        selected = _lowering(definition.compiler_symbol)(operation, program_ref=program_ref, bounds=bounds)
        return _with_operator_facts(selected, operation=operation, facts=facts, bounds=bounds)
    traits = (_NATIVE_TRAITS if isinstance(operation, NativeOperation) else _TRAITS).get(kind)
    if traits is None:
        raise _error("UNSUPPORTED_CAPABILITY", "operator traits are not registered: " + kind)
    state, effect, role, mergeable = traits
    if facts['state'] is not None:
        state = facts['state']
        if state != "none":
            mergeable = False
    # Semantic descriptions are for identity, not executable parameters. The
    # kernel consumes the declared field values (e.g. columns, seed, limit).
    configuration = {
        field.name: ([c.__module__ + "." + c.__qualname__ for c in operation.catch]
                     if field.name == "catch" else _plain(getattr(operation, field.name)))
        for field in fields(operation)
        if field.name not in _NON_SEMANTIC_FIELDS | {"callable", "native_options", "stream_options", "cache"}
    }
    if kind in {'FlatMapOp', 'FilterOp'} and configuration.get('request_policy') is None:
        configuration.pop('request_policy', None)
    if kind == 'SortOp':
        configuration['wide_body_refs'] = True
    if kind == 'RandomShuffleOp':
        # New plans opt in. A sealed graph without this field keeps the exact
        # original occurrence/record-id shuffle formula when loaded or resumed.
        from ..execution.contracts.dataflow_kinds import SHUFFLE_ORDER_FIELD, SHUFFLE_ORDER_VERSION
        configuration[SHUFFLE_ORDER_FIELD] = SHUFFLE_ORDER_VERSION
    # Ordinary CPU kernels do not use native services. Importing every native
    # adapter here initializes Lance/Arrow and model modules even for a map.
    variant = facts['variant']
    if variant is not None:
        configuration.update(variant.configuration)
        if variant.name in _VARIANT_TRAITS:
            state, effect, role, mergeable = _VARIANT_TRAITS[variant.name]
        if variant.state is not None:
            state = variant.state
    stream_options = getattr(operation, 'stream_options', None)
    if stream_options is not None:
        configuration.update(streaming_map=True, concurrency=stream_options.concurrency,
            callable_scope=stream_options.callable_scope, execution=stream_options.execution,
            queue_depth=stream_options.queue_depth,
            catch=[c.__module__ + '.' + c.__qualname__ for c in stream_options.catch])
        if stream_options.row_result is not None:
            configuration['row_result'] = stream_options.row_result
        if stream_options.hard_timeout is not None:
            configuration['hard_timeout'] = stream_options.hard_timeout
    inputs = tuple(_input_port(name, kind) for name in definition.inputs)
    profile = default_profile(operation, bounds=bounds, state=state)
    if profile.requests.get("accelerators"):
        role, mergeable = "gpu", False
    kernel = KernelSpec(
        kind=kind,
        implementation_ref=program_ref,
        configuration=configuration,
        inputs=inputs,
        state=state,
        effect=effect,
        resource_role=role,
        profile=profile,
        output_bound_bytes=bounds.max_row_bytes,
        mergeable=mergeable,
    )
    kernel = _with_operator_facts(kernel, operation=operation, facts=facts, bounds=bounds)
    from .dataflow_budget import bind_finite_algorithm_floor
    return bind_finite_algorithm_floor(kernel, bounds=bounds)


def expand_relational_inputs(
    source: SourcePlan, *, path: tuple[str, ...], bounds: Bounds
) -> tuple[PlanInputBinding, ...]:
    """Expand KeyedSource left/right and UnionSource ordinal ports."""
    if len(path) > bounds.max_depth:
        raise _error("BUDGET_EXCEEDED", "relational input path exceeds depth budget")
    if isinstance(source, KeyedSource):
        if source.kind in ("join", "exclude_keys"):
            if source.right is None:
                raise _error("INVALID_CONTRACT", "join requires a right input")
            bindings = (
                PlanInputBinding("left", source.left.source, source.left.plan, path + ("left",)),
                PlanInputBinding("right", source.right.source, source.right.plan, path + ("right",)),
            )
        elif source.kind in {"reduce", "groups"}:
            if source.right is not None:
                raise _error("INVALID_CONTRACT", source.kind + " takes a single input")
            bindings = (
                PlanInputBinding("left", source.left.source, source.left.plan, path + ("left",)),
            )
        else:
            raise _error("INVALID_CONTRACT", "unknown keyed source kind: " + source.kind)
        return bindings
    if isinstance(source, UnionSource):
        if len(source.inputs) > bounds.max_partitions:
            raise _error("BUDGET_EXCEEDED", "union input count exceeds partition budget")
        return tuple(
            PlanInputBinding(str(i), item.source, item.plan, path + (str(i),))
            for i, item in enumerate(source.inputs)
        )
    return ()


def bind_occurrences(
    nodes: tuple[GraphNode, ...], edges: tuple[GraphEdge, ...], *, action_id: str
) -> tuple[GraphNode, ...]:
    """Assign stable preorder occurrence identities and decimal shared tokens."""
    positions = {node.occurrence_id for node in nodes}
    for edge in edges:
        if edge.producer not in positions or edge.consumer not in positions:
            raise _error("INVALID_CONTRACT", "edge references an unknown occurrence")
    bound = []
    for index, node in enumerate(nodes):
        occurrence_id = _hash(["dataflow-occurrence-v3", action_id, index])
        bound.append(GraphNode(
            occurrence_id=occurrence_id,
            semantic_id=node.semantic_id,
            kind=node.kind,
            kernel=node.kernel,
            program_ref=node.program_ref,
            shared_token=str(index),
        ))
    return tuple(bound)


def validate_graph(graph: DataflowGraph, *, bounds: Bounds) -> None:
    """Validate DAG structure, ports, reachability and recomputable identity."""
    if graph.schema not in {_SCHEMA, "demiflow.dataflow_graph.v4", "demiflow.dataflow_graph.v5"}:
        raise _error("INVALID_CONTRACT", "unexpected graph schema")
    if len(graph.nodes) + len(graph.jobs) > bounds.max_nodes:
        raise _error("BUDGET_EXCEEDED", "graph exceeds node budget")
    if len(graph.edges) + len(graph.value_edges) > bounds.max_edges:
        raise _error("BUDGET_EXCEEDED", "graph exceeds edge budget")
    if not graph.sources:
        raise _error("INVALID_CONTRACT", "graph has no source")
    if not graph.terminals:
        raise _error("INVALID_CONTRACT", "graph has no terminal")
    by_id: dict[str, GraphNode] = {}
    for node in graph.nodes:
        if node.occurrence_id in by_id:
            raise _error("INVALID_CONTRACT", "duplicate occurrence: " + node.occurrence_id)
        by_id[node.occurrence_id] = node
    if set(graph.sources) - by_id.keys() or set(graph.terminals) - by_id.keys():
        raise _error("INVALID_CONTRACT", "source/terminal references an unknown node")
    for node in graph.nodes:
        if node.kind == "source" and node.occurrence_id not in graph.sources:
            raise _error("INVALID_CONTRACT", "source node not declared as a source")
        if 'fixed_dataset_source' in node.kernel.configuration:
            from .dataflow_configuration import fixed_dataset_source
            if node.kind != 'source' or not fixed_dataset_source(node.kernel.configuration['fixed_dataset_source']):
                raise _error('INVALID_CONTRACT', 'Invalid fixed dataset source configuration')
    incoming: dict[str, list[GraphEdge]] = {nid: [] for nid in by_id}
    outgoing: dict[str, list[GraphEdge]] = {nid: [] for nid in by_id}
    seen_edges: set[tuple[str, str, str, str]] = set()
    for edge in graph.edges:
        if edge.producer not in by_id or edge.consumer not in by_id:
            raise _error("INVALID_CONTRACT", "dangling edge endpoint")
        key = (edge.producer, edge.output_port, edge.consumer, edge.input_port)
        if key in seen_edges:
            raise _error("INVALID_CONTRACT", "duplicate edge")
        seen_edges.add(key)
        expected = _hash(["dataflow-edge-v3", edge.producer, edge.output_port,
                          edge.consumer, edge.input_port])
        if edge.edge_id != expected:
            raise _error("INVALID_CONTRACT", "edge identity is not recomputable")
        incoming[edge.consumer].append(edge)
        outgoing[edge.producer].append(edge)
    for node in graph.nodes:
        ports = {port.name for port in node.kernel.inputs}
        used = [edge.input_port for edge in incoming[node.occurrence_id]]
        if len(used) != len(set(used)):
            raise _error("INVALID_CONTRACT", "input port connected more than once")
        if set(used) - ports:
            raise _error("INVALID_CONTRACT", "edge targets an undeclared input port")
        if node.kind != "source" and len(used) != len(ports):
            raise _error("INVALID_CONTRACT", "node has an unconnected input port")
    if graph.jobs:
        from .dataflow_training import validate_values
        validate_values(graph, by_id)
        for job in graph.jobs:
            incoming[job.occurrence_id] = []
            outgoing[job.occurrence_id] = []
        for edge in graph.value_edges:
            incoming[edge.consumer].append(edge)
            outgoing[edge.producer].append(edge)
    # Acyclicity and depth via Kahn topological order, checked at the frontier.
    indegree = {nid: len(edges) for nid, edges in incoming.items()}
    ready = [nid for nid, degree in indegree.items() if degree == 0]
    depth = {nid: 0 for nid in incoming}
    visited = 0
    while ready:
        nid = ready.pop()
        visited += 1
        if depth[nid] > bounds.max_depth:
            raise _error("BUDGET_EXCEEDED", "graph exceeds depth budget")
        for edge in outgoing[nid]:
            child = edge.consumer
            depth[child] = max(depth[child], depth[nid] + 1)
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    if visited != len(incoming):
        raise _error("INVALID_CONTRACT", "graph contains a cycle")
    for terminal in graph.terminals:
        if not _reachable(terminal, graph.sources, incoming):
            raise _error("INVALID_CONTRACT", "terminal is not reachable from a source")
    if graph.jobs:
        reachable = set(graph.terminals)
        frontier = list(reachable)
        while frontier:
            for edge in incoming[frontier.pop()]:
                if edge.producer not in reachable:
                    reachable.add(edge.producer)
                    frontier.append(edge.producer)
        if reachable != incoming.keys():
            raise _error("INVALID_CONTRACT", "training graph contains work outside the requested action")
    if compute_graph_digest(graph) != graph.dag_id:
        raise _error("INVALID_CONTRACT", "graph digest is not recomputable")


def _reachable(terminal: str, sources: tuple[str, ...], incoming: Mapping[str, list[GraphEdge]]) -> bool:
    source_set = set(sources)
    seen: set[str] = set()
    pending = [terminal]
    while pending:
        nid = pending.pop()
        if nid in seen:
            continue
        seen.add(nid)
        if nid in source_set:
            return True
        pending.extend(edge.producer for edge in incoming[nid])
    return False


class _LiteralEmptySource(SourcePlan):
    """Explicit zero-read source for take(0); never reads the real source."""

    def __repr__(self) -> str:
        return "_LiteralEmptySource()"


class _Capture:
    """One bounded preorder traversal building node/edge drafts and declarations."""

    def __init__(self, request: ActionRequest | CompileAction | None, bounds: Bounds, inputs) -> None:
        self.request = request
        self.action_id = (request.action_id if type(request) is CompileAction else
                          request.action.action_id if request is not None else "schema")
        self.bounds = bounds
        # Everything else the capture needs was resolved before it started:
        # executor defaults and the report bindings (execution.dataflow_compile_inputs).
        self.defaults = inputs.defaults
        self.aggregate_batch_rows = inputs.aggregate_batch_rows
        self.report = inputs.report
        self.source_schema = inputs.source_schema
        self.source_fixed_dataset = inputs.source_fixed_dataset
        if not callable(self.source_fixed_dataset):
            raise _error('INVALID_CONTRACT', 'source_fixed_dataset must be a passive capability callback')
        self.explicit_limits = inputs.explicit_limits
        self.control_declarations = inputs.control_declarations
        self.control_replay = inputs.control_replay
        self.node_groups = inputs.node_groups
        self.control_tokens = {}
        self.jobs = []
        self.value_edges = []
        self.fit_ids = {}
        self.active_fits = set()
        self.fixed_inputs = {}
        self.nodes: list[GraphNode] = []
        self.edges: list[tuple[int, str, int, str]] = []
        self.declarations: list[tuple[int, ProgramDeclaration]] = []
        self.alias_source: dict[int, int] = {}
        self.alias_op: dict[tuple[int, int], int] = {}
        self.visiting: set[int] = set()
        # (node index, report node, report occurrence, mode). Kept by position:
        # the identities are read from the finished graph, see capture_graph.
        self.report_bindings = []
        # A source the compiler builds in place of a declared one stands for it in the report.
        self.declared_as: dict[int, tuple[SourcePlan, SourcePlan]] = {}
        self.observation_labels = {}
        # Optional codec targets are not independent hard per-node minima.
        # Keep their provenance private until all simultaneous inputs are known.
        self.codec_windows: dict[int, CodecWindow] = {}
        self.publication_windows: dict[int, tuple[int, int]] = {}

    def _remember_codec_window(self, index, operation=None):
        node = self.nodes[index]
        native = getattr(operation, 'native_options', None)
        resources = getattr(native, 'worker_resources', None) or {}
        if 'memory_bytes' in resources and 'task_batch_rows' in node.kernel.configuration:
            # A sealed task may later need a private program-loading buffer.
            # Preserve both the operator's fixed working set and the exact
            # worker grant so preparation can fit the real bytes within it.
            logical = replace(operation, native_options=None)
            floor = default_profile(logical, bounds=self.bounds, state=node.kernel.state,
                                    codec_workspace=False).requests['memory_bytes']
            config = {**_plain(node.kernel.configuration), 'fixed_worker_min_bytes': floor}
            self.nodes[index] = replace(node, kernel=replace(node.kernel, configuration=config))
        window = codec_window(self.nodes[index].kernel, operation, self.bounds,
                              explicit_limits=self.explicit_limits)
        if window is not None:
            self.codec_windows[index] = window

    def _bind_report(self, index, key):
        if key is None or self.report is None:
            return
        self.report_bindings.append((index, key[1], key[2], "execute"))

    def _check_node_budget(self) -> None:
        if len(self.nodes) + len(self.jobs) >= self.bounds.max_nodes:
            raise _error("BUDGET_EXCEEDED", "capture exceeds node budget")

    def _check_edge_budget(self) -> None:
        if len(self.edges) + len(self.value_edges) >= self.bounds.max_edges:
            raise _error("BUDGET_EXCEEDED", "capture exceeds edge budget")

    def _add_node(self, kind: str, kernel: KernelSpec, semantic: Mapping[str, Any],
                  arguments: Mapping[str, Any], code_identity: Mapping[str, Any],
                  program_ref: ArtifactRef | None) -> int:
        self._check_node_budget()
        if kind in {'transform', 'relational'} and 'execution_contract' not in kernel.configuration:
            raise _error('INVALID_CONTRACT', 'Captured operator lacks its original passive execution facts')
        index = len(self.nodes)
        occurrence = _hash(["dataflow-occurrence-v3", self.action_id, index])
        configuration = _plain(kernel.configuration)
        configuration["occurrence_id"] = occurrence
        if code_identity and kind == "transform":
            configuration["program"] = occurrence
        kernel = replace(kernel, configuration=configuration)
        self.nodes.append(GraphNode(
            occurrence_id=occurrence,
            semantic_id=_hash(["dataflow-semantic-v3", semantic, arguments, code_identity]),
            kind=kind,
            kernel=kernel,
            program_ref=program_ref,
            shared_token=str(index),
        ))
        return index

    def _add_edge(self, producer: int, output_port: str, consumer: int, input_port: str) -> None:
        self._check_edge_budget()
        self.edges.append((producer, output_port, consumer, input_port))

    def capture_source(self, source: SourcePlan, path: tuple[str, ...]) -> int:
        if len(path) > self.bounds.max_depth:
            raise _error("BUDGET_EXCEEDED", "source path exceeds depth budget")
        key = id(source)
        if key in self.alias_source:
            return self.alias_source[key]
        if key in self.visiting:
            raise _error("INVALID_CONTRACT", "cyclic source reference detected before reading")
        self.visiting.add(key)
        try:
            if isinstance(source, (KeyedSource, UnionSource)):
                index = self._capture_relational(source, path)
            else:
                index = self._capture_leaf(source, path)
            if self.report is not None:
                declared = self.declared_as.get(id(source))
                self._bind_report(index, self.report.source(source if declared is None else declared[1]))
            self.alias_source[key] = index
            return index
        finally:
            self.visiting.discard(key)

    def _capture_leaf(self, source: SourcePlan, path: tuple[str, ...]) -> int:
        from demiflow.execution.compiler_support.capabilities import validate_source_request_policy
        validate_source_request_policy(getattr(source, 'request_policy', None))
        kind = _source_kind(source)
        if source_registry().get(kind) is None and kind != "literal_empty":
            raise _error("UNSUPPORTED_CAPABILITY", "source kind is not registered: " + kind)
        semantic = _source_semantic_facts(source)
        from demiflow.execution.contracts.record_schema import encode, KEY
        schema = self.source_schema(source, bounds=self.bounds)
        if schema is not None:
            semantic = {**semantic, KEY: encode(schema, bounds=self.bounds)}
        fixed_dataset = self.source_fixed_dataset(source, bounds=self.bounds)
        if fixed_dataset is not None:
            from .dataflow_configuration import fixed_dataset_source
            if not fixed_dataset_source(fixed_dataset):
                raise _error('INVALID_CONTRACT', 'Invalid fixed dataset source descriptor')
            semantic = {**semantic, 'fixed_dataset_source': _plain(fixed_dataset)}
        kernel = KernelSpec(
            kind=kind, implementation_ref=None, configuration=_plain(semantic), inputs=(),
            state="none", effect="pure", resource_role="io",
            profile=default_profile(None, bounds=self.bounds), output_bound_bytes=self.bounds.max_row_bytes,
            mergeable=False,
        )
        index = self._add_node("source", kernel, semantic, {}, {"source_kind": kind}, None)
        self._remember_codec_window(index)
        self.declarations.append((index, ProgramDeclaration(
            occurrence_id=self.nodes[index].occurrence_id, callable_spec=None, source_spec=source,
            action_program=None, code_identity={"source_kind": kind},
        )))
        return index

    def _capture_relational(self, source: SourcePlan, path: tuple[str, ...]) -> int:
        bindings = expand_relational_inputs(source, path=path, bounds=self.bounds)
        kind = _source_kind(source)
        fixed_exclusion = None
        if kind == 'exclude_keys':
            from demiflow.execution.compiler_support.dataflow_native import key_exclusion_input
            if not source.left.plan.operations:
                fixed_exclusion = key_exclusion_input(source.left.source, source.on)
            if fixed_exclusion is None:
                kind = 'join'
        child_indices = []
        for binding in bindings:
            if fixed_exclusion is not None and binding.port == "left":
                narrowed = fixed_exclusion[0]
                # Reading only the keys is still reading the declared source: the node keeps
                # that source's report binding, so the report covers every node of the plan.
                self.declared_as[id(narrowed)] = (narrowed, binding.source)
                child = self.capture_chain(narrowed, binding.plan, binding.path)
            else:
                child = self.capture_chain(binding.source, binding.plan, binding.path)
            child_indices.append((child, binding.port))
        semantic = _source_semantic_facts(source)
        reducer = None
        if isinstance(source, KeyedSource) and source.kind == 'reduce':
            # One code-pinned declaration owns the reducer and its fixed data.
            # call_args carries the initial accumulator; the fold kernel copies
            # it once per key and calls fn(state, row, **call_kwargs).
            reducer = CallableSpec.create(source.reducer, fn_args=(source.initial,),
                                          fn_kwargs=source.reducer_kwargs)
            from demiflow.operators.reducer_types import declared_reducer_contract
            contract = source.reducer_contract or declared_reducer_contract(
                source.reducer, max_row_bytes=self.bounds.max_row_bytes)
            reducer = replace(reducer, runtime_contract=contract)
        code_identity = _callable_code_identity(reducer) if reducer is not None else {}
        inputs = tuple(_input_port(port, kind) for _, port in child_indices)
        profile, reducer_memory = relational_profile(kind, source, self.bounds)
        kernel = KernelSpec(
            kind=kind, implementation_ref=None, configuration=_plain(semantic), inputs=inputs,
            state="none", effect="pure", resource_role="cpu",
            profile=profile, output_bound_bytes=self.bounds.max_row_bytes,
            mergeable=False,
        )
        if kind == 'join':
            kernel = replace(kernel, configuration={**_plain(kernel.configuration), 'small_right_index': True})
        if reducer_memory is not None:
            field, declared = reducer_memory
            kernel = replace(kernel, configuration={**_plain(kernel.configuration), field: declared})
        if fixed_exclusion is not None:
            configuration = _plain(kernel.configuration)
            configuration.update(bulk_key_hydration=True, lance_key_source=self.nodes[child_indices[0][0]].occurrence_id,
                                 payload_columns=list(fixed_exclusion[1]))
            kernel = replace(kernel, configuration=configuration)
        # Relational sources bypass compile_kernel_spec but still need the
        # same owner facts. In particular their native adapter has a lifecycle;
        # an empty compiler-made contract cannot stand in for that projection.
        from demiflow.execution.compiler_support.dataflow_native import describe_operator
        facts = describe_operator(source, bounds=self.bounds)
        kernel = _with_operator_facts(kernel, operation=source, facts=facts, bounds=self.bounds)
        index = self._add_node("relational", kernel, semantic, {}, code_identity, None)
        self._remember_codec_window(index)
        if reducer is not None:
            node = self.nodes[index]
            configuration = _plain(node.kernel.configuration)
            configuration['reducer_program'] = node.occurrence_id
            self.nodes[index] = replace(node, kernel=replace(node.kernel, configuration=configuration))
            self.declarations.append((index, ProgramDeclaration(
                occurrence_id=node.occurrence_id, callable_spec=reducer,
                source_spec=None, action_program=None, code_identity=_plain(code_identity))))
        for child, port in child_indices:
            self._add_edge(child, "main", index, port)
        return index

    def capture_chain(self, source: SourcePlan, plan: LogicalPlan, path: tuple[str, ...]) -> int:
        if len(path) > self.bounds.max_depth:
            raise _error("BUDGET_EXCEEDED", "plan path exceeds depth budget")
        index = self.capture_source(source, path)
        for operation in plan.operations:
            # A declaration is shared only on the same captured prefix. The
            # same immutable operation can also be applied again downstream.
            op_key = (index, id(operation))
            if op_key in self.alias_op:
                index = self.alias_op[op_key]
                continue
            from ..data.training import prompt_model_selection
            selection = prompt_model_selection(operation)
            if selection is not None:
                # A prompt answered by a fitted model: its fit job and one branch per selected step.
                from .dataflow_training import capture_model_prompt
                index = capture_model_prompt(self, operation, selection, index, path)
                if self.report is not None:
                    self._bind_report(index, self.report.operation(operation))
                self.alias_op[op_key] = index
                continue
            new_index = self.capture_operation(operation, index)
            self.alias_op[op_key] = new_index
            index = new_index
        return index

    def capture_operation(self, operation, index: int, *, lowering_facts=None, report=True) -> int:
        """Capture one row operation after ``index`` and return its node.

        ``lowering_facts`` are compiler-written configuration keys of this
        occurrence (a model branch's selected step); they enter the kernel
        before its node identity is computed.
        """
        kernel = compile_kernel_spec(operation, program_ref=None, bounds=self.bounds)
        if lowering_facts:
            kernel = replace(kernel, configuration={**_plain(kernel.configuration), **lowering_facts})
        semantic = _operation_semantic_facts(operation)
        if kernel.kind == 'AggregateOp':
            if self.aggregate_batch_rows is not None:
                batch_rows = self.aggregate_batch_rows
            elif type(self.request) is CompileAction:
                from .dataflow_policy import DEFAULT_LIMITS
                batch_rows = min(DEFAULT_LIMITS['batch_rows'],
                                 self.defaults.block_size or DEFAULT_LIMITS['batch_rows'],
                                 self.defaults.batch_rows or DEFAULT_LIMITS['batch_rows'])
            elif self.request is None:
                batch_rows = self.defaults.task_batch_rows
            else:
                execution = self.request.execution
                from .dataflow_policy import DEFAULT_LIMITS
                # Execution inputs freeze the admitted limit at the entry.
                # A standalone declaration uses versioned defaults, never
                # the mutable RunContext behind its action reference.
                limits = execution.limits if execution.limits is not None else DEFAULT_LIMITS
                batch_rows = limits['batch_rows']
                batch_rows = min(batch_rows, execution.block_size or batch_rows,
                                 execution.batch_rows or batch_rows)
            kernel = replace(kernel, configuration={**_plain(kernel.configuration),
                             'aggregate_batch_rows': batch_rows})
        if kernel.kind == 'MapBatchesOp' and not kernel.configuration.get('batch_size'):
            default_batch = self.defaults.map_batch_size
            if default_batch is not None:
                kernel = replace(kernel, configuration={**_plain(kernel.configuration),
                    'default_batch_size': int(default_batch)})
        if (kernel.configuration.get('completion_barrier') == 'ordered_fixed_write'
                and 'fixed_input_batch_rows' not in kernel.configuration):
            kernel = replace(kernel, configuration={**_plain(kernel.configuration),
                'batch_size': int(self.defaults.map_batch_size or kernel.configuration['batch_size'])})
        if kernel.kind == 'RandomShuffleOp' and kernel.configuration.get('num_blocks') is None:
            partitions = self.defaults.partitions
            if partitions is not None:
                kernel = replace(kernel, configuration={**_plain(kernel.configuration),
                    'num_blocks': int(partitions)})
        if kernel.kind == 'RepartitionOp':
            config = kernel.configuration
            if (config.get('keys') or config.get('sort')) and not config.get('shuffle'):
                raise _error('INVALID_CONTRACT', 'repartition keys/sort require shuffle=True')
            if config.get('sort') and not config.get('keys'):
                raise _error('INVALID_CONTRACT', 'sorted repartition requires keys')
        if kernel.kind in ('RepartitionOp', 'RandomShuffleOp'):
            count = kernel.configuration.get('num_blocks')
            if count is not None and count > self.bounds.max_partitions:
                raise _error('BUDGET_EXCEEDED', 'logical block count exceeds max_partitions')
        callable_spec = getattr(operation, "callable", None)
        if type(operation) is ops.StreamGroupBatchesOp:
            # pack_group describes the public row shape; the registered
            # builtin owns grouping, materials and timers. It never calls
            # that inherited MapBatches function in an executing Worker.
            callable_spec = None
        if type(operation) is ops.WriteOp:
            from demiflow.execution.compiler_support.dataflow_native import graph_write_declaration
            callable_spec = graph_write_declaration(operation, target_kind=kernel.configuration['target_kind'])
        from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
        native_declaration = native_model_declaration(operation)
        if native_declaration is not None:
            callable_spec = replace(native_declaration,
                runtime_contract=(None if getattr(operation, 'cache', None) is not None
                                  else getattr(callable_spec, 'runtime_contract', None)))
        if isinstance(operation, NativeOperation):
            callable_spec = operation.factory
        from .dataflow_configuration import task_scope_eligible
        if task_scope_eligible(kernel.kind, kernel.configuration):
            task_rows = self.defaults.task_batch_rows
            state = kernel.state
            group = self.nodes[index].kernel.configuration.get('task_group')
            origin = group is None
            if origin:
                group = _hash(['dataflow-task-group-v3', self.action_id, len(self.nodes)])
            kernel = replace(kernel, configuration={**_plain(kernel.configuration),
                'task_batch_rows': int(task_rows), 'task_group': group, 'task_origin': origin}, state=state,
                mergeable=kernel.mergeable and state == 'none')
        elif kernel.kind in {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp', 'RandomSampleOp'}:
            group = self.nodes[index].kernel.configuration.get('task_group')
            if group is not None:
                kernel = replace(kernel, configuration={**_plain(kernel.configuration), 'task_group': group})
        code_identity = (
            _callable_code_identity(callable_spec)
            if isinstance(callable_spec, CallableSpec) else {}
        )
        new_index = self._add_node("transform", kernel, semantic, {}, code_identity, None)
        control_token = getattr(operation, '_execution_token', None)
        if control_token is not None:
            self.control_tokens[new_index] = control_token
        # The provenance check in codec_window compares the actual profile
        # and retains specialized/fixed demands. A passive native factory
        # can still use the generic kernel workspace (e.g. save_lance).
        self._remember_codec_window(new_index, operation)
        options = getattr(operation, 'stream_options', None)
        base = (getattr(options, 'label', None) or getattr(operation, 'label', None)
                or getattr(callable_spec, 'name', None) or kernel.kind)
        label, suffix = base, 1
        used = set(self.observation_labels.values())
        while label in used:
            suffix += 1
            label = base + '#' + str(suffix)
        self.observation_labels[self.nodes[new_index].occurrence_id] = label
        if report and self.report is not None:
            self._bind_report(new_index, self.report.operation(operation))
        self._add_edge(index, "main", new_index, "main")
        if isinstance(callable_spec, CallableSpec):
            self.declarations.append((new_index, ProgramDeclaration(
                occurrence_id=self.nodes[new_index].occurrence_id, callable_spec=callable_spec,
                source_spec=None, action_program=None,
                code_identity=_plain(_callable_code_identity(callable_spec)),
            )))
        elif type(operation) is ops.WriteOp and kernel.configuration['target_kind'] == 'datasink':
            self.declarations.append((new_index, ProgramDeclaration(
                occurrence_id=self.nodes[new_index].occurrence_id,
                callable_spec=None, source_spec=None,
                action_program=ActionProgram(name='write_target', kind='sink', value=operation.target),
                code_identity={'program_kind': 'sink', 'name': 'write_target'},
            )))
        elif type(operation) is ops.AggregateOp:
            self.declarations.append((new_index, ProgramDeclaration(
                occurrence_id=self.nodes[new_index].occurrence_id,
                callable_spec=None, source_spec=None,
                action_program=ActionProgram(name="aggregates", kind="aggregate", value=operation.aggregates),
                code_identity={"program_kind": "aggregate", "name": "aggregates"},
            )))
        return new_index

    def capture_terminal(self, producer: int) -> int:
        request = self.request
        if request.sink is not None or any(program.kind == 'sink' for program in request.programs):
            raise _error('INVALID_CONTRACT', 'Consumption terminals cannot own a sink; declare a WriteOp')
        definition = terminal_registry().get(request.kind)
        if definition is None:
            raise _error("UNSUPPORTED_CAPABILITY", "terminal kind is not registered: " + request.kind)
        semantic = {"kind": request.kind, "arguments": _plain(request.arguments)}
        from .dataflow_budget import bind_write_carriers
        bind_write_carriers(request, self.nodes, self.edges, producer, bounds=self.bounds)
        budget = terminal_budget(request, self.nodes, producer, bounds=self.bounds, semantic=semantic)
        configuration = budget.configuration
        kernel = KernelSpec(
            kind=request.kind, implementation_ref=None, configuration=configuration,
            inputs=(replace(_input_port("main", request.kind), requirement='finite_complete')
                    if budget.phased_publication else _input_port("main", request.kind),),
            state="none", effect="pure", resource_role="cpu",
            profile=budget.profile, output_bound_bytes=self.bounds.max_row_bytes,
            mergeable=False,
        )
        index = self._add_node("terminal", kernel, semantic, _plain(request.arguments), {}, None)
        if budget.publication_window is not None:
            self.publication_windows[index] = budget.publication_window
        if budget.codec_window is not None:
            self.codec_windows[index] = budget.codec_window
        if self.report is not None:
            self._bind_report(index, self.report.action(self.action_id))
        self._add_edge(producer, "main", index, "main")
        for program in request.programs:
            self.declarations.append((index, ProgramDeclaration(
                occurrence_id=self.nodes[index].occurrence_id, callable_spec=None, source_spec=None,
                action_program=program,
                code_identity={"program_kind": program.kind, "name": program.name},
            )))
        return index


def _whole_write(operation):
    if type(operation) is not ops.WriteOp:
        return False
    from demiflow.execution.outputs.sinks import describe_target
    return describe_target(operation.target, mode=operation.mode)['commit_scope'] == 'whole'


def has_required_completion(source, plan):
    """Find SDK effects even when hidden behind a source-side branch."""
    from demiflow.data.sources import KeyedSource, UnionSource

    pending = [(source, plan)]
    seen = set()
    while pending:
        source, plan = pending.pop()
        key = (id(source), id(plan))
        if key in seen:
            continue
        seen.add(key)
        if any(_whole_write(op) for op in plan.operations):
            return True
        if type(source) is UnionSource:
            pending.extend((part.source, part.plan) for part in source.inputs)
        elif type(source) is KeyedSource:
            pending.append((source.left.source, source.left.plan))
            if source.right is not None:
                pending.append((source.right.source, source.right.plan))
    return False


def _lower_request(request: ActionRequest | CompileAction) -> ActionRequest | CompileAction:
    """Zero-row take terminals become an explicit literal_empty zero-read plan."""
    if request.kind == "take" and request.arguments.get("limit") == 0:
        writes = [index for index, op in enumerate(request.plan.operations) if _whole_write(op)]
        if writes:
            last = writes[-1]
            return replace(request, plan=LogicalPlan(request.plan.operations[:last + 1]))
        if not has_required_completion(request.source, request.plan):
            return replace(request, source=ItemsSource(()), plan=LogicalPlan())
    return request


def _bind_execution_controls(capture, nodes, *, schema_only):
    """Bind retained declarations once, after graph adaptation, without writing run state."""
    from demiflow.execution.contracts.dataflow import ExecutionLimits
    from demiflow.execution.contracts.recovery_contract import identity, document

    bounds = capture.bounds
    if len(capture.control_tokens) > bounds.max_nodes:
        raise _error('BUDGET_EXCEEDED', 'execution declarations exceed the original graph bound')
    if any(index >= len(nodes) for index in capture.control_tokens):
        raise _error('INVALID_CONTRACT', 'graph adaptation removed a controlled declaration')
    limits_by_index = {}
    for index in capture.control_tokens:
        config = nodes[index].kernel.configuration
        limits = ExecutionLimits(config['concurrency'], config.get('node_concurrency'),
                                 config.get('concurrency_group'))
        if limits.group is not None and limits.group not in capture.node_groups:
            raise _error('INVALID_CONTRACT', 'execution group is absent from the frozen run table')
        limits_by_index[index] = limits
    referenced_groups = {limits.group: capture.node_groups[limits.group]
                         for limits in limits_by_index.values() if limits.group is not None}
    document(referenced_groups, bounds.max_control_bytes)
    if schema_only:
        return nodes, {}

    replay = capture.control_replay
    replay_by_index = {} if replay is None else {index: (decl, limits) for index, decl, limits in replay}
    if replay is not None and set(replay_by_index) != set(capture.control_tokens):
        raise _error('INCOMPATIBLE_HISTORY', 'controlled declaration topology differs from the original action')
    bindings, declared_limits = dict(capture.control_declarations), {}
    reverse = {}
    for token, declaration in bindings.items():
        if declaration in reverse and reverse[declaration] != token:
            raise _error('INVALID_CONTRACT', 'different current build tokens share a canonical declaration')
        reverse[declaration] = token
    result = list(nodes)
    for index in sorted(capture.control_tokens):
        token = capture.control_tokens[index]
        limits = limits_by_index[index]
        declaration = bindings.get(token)
        if replay is not None:
            original, original_limits = replay_by_index[index]
            if limits != original_limits or declaration not in (None, original):
                raise _error('INCOMPATIBLE_HISTORY', 'execution limits or declaration sharing differ')
            declaration = original
        if declaration is None:
            declaration = identity(['execution-node-v1', capture.action_id, index])
        if declaration in reverse and reverse[declaration] != token:
            raise _error('INCOMPATIBLE_HISTORY' if replay is not None else 'INVALID_CONTRACT',
                         'execution declaration sharing cannot be merged or split')
        if declaration in declared_limits and declared_limits[declaration] != limits:
            raise _error('INVALID_CONTRACT', 'one execution declaration has conflicting limits')
        bindings[token], reverse[declaration], declared_limits[declaration] = declaration, token, limits
        node = nodes[index]
        result[index] = replace(node, kernel=replace(node.kernel, configuration={
            **_plain(node.kernel.configuration), 'control_declaration_id': declaration}))
    delta = {token: declaration for token, declaration in bindings.items()
             if token not in capture.control_declarations}
    # CompileInputs already freezes the run tables under their structural
    # protocol ceiling; 01 checks the merged total against the original run.
    # This action only owns its increment and referenced groups.
    document(delta, bounds.max_control_bytes)
    return tuple(result), delta


def capture_graph(request: ActionRequest | CompileAction | None, *, bounds: Bounds, inputs=None, on_compiled=None,
                  source=None, plan=None,
                  _configuration_purpose=_NEW, _explain=False) -> CompiledDataflow:
    """Capture the real source/plan/PlanInput topology into a v3 graph.

    ``inputs`` carries explicit executor defaults and report bindings. A passive
    CompileAction always supplies it; only a runtime ActionRequest may resolve
    it once at entry from its frozen execution settings and report context.
    """
    _check_purpose(_configuration_purpose)
    from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
    from .dataflow_configuration import _HISTORY_REVALIDATION
    if request is not None and type(request) not in (ActionRequest, CompileAction):
        raise _error("INVALID_CONTRACT", "Compilation requires an ActionRequest or CompileAction")
    if type(request) is CompileAction and inputs is None:
        raise _error("INVALID_CONTRACT", "CompileAction requires explicit CompileInputs")
    if inputs is not None and type(inputs) is not CompileInputs:
        raise _error("INVALID_CONTRACT", "Compilation requires CompileInputs")
    if _configuration_purpose is _HISTORY_REVALIDATION and (
            type(request) is not ActionRequest or inputs is None or inputs.control_replay is None):
        raise _error("INVALID_CONTRACT", "History compilation requires original control replay inputs")
    structure_only = request is None
    if structure_only:
        if _configuration_purpose is not _SCHEMA_ONLY or source is None or plan is None or inputs is None:
            raise _error("INVALID_CONTRACT", "Static capture requires explicit source, plan and compile inputs")
        if inputs.report is not None:
            raise _error("INVALID_CONTRACT", "Static capture cannot bind a running report")
        if on_compiled is not None or _explain:
            raise _error("INVALID_CONTRACT", "Static capture cannot run a compilation callback or explain action")
        if not isinstance(source, SourcePlan) or type(plan) is not LogicalPlan:
            raise _error("INVALID_CONTRACT", "Static capture requires a SourcePlan and LogicalPlan")
    elif source is not None or plan is not None:
        raise _error("INVALID_CONTRACT", "An execution request already owns its source and plan")
    elif _configuration_purpose is _SCHEMA_ONLY:
        raise _error("INVALID_CONTRACT", "Static schema must not create an execution action")
    if not _explain and not structure_only:
        if terminal_registry().get(request.kind) is None:
            raise _error("UNSUPPORTED_CAPABILITY", "terminal kind is not registered: " + request.kind)
        request = _lower_request(request)
    if inputs is None:
        inputs = compile_inputs(request)
    capture = _Capture(request, bounds, inputs)
    if request is not None:
        source, plan = request.source, request.plan
    producer = capture.capture_chain(source, plan, ())
    barriers = tuple(node for node in capture.nodes if 'completion_barrier' in node.kernel.configuration)
    if barriers and not any(type(op) is ops.WriteOp for op in plan.operations):
        raise _error('UNSUPPORTED_CAPABILITY', 'Graph write requires a target on the consumed Dataset path')
    captured_terminal = producer if _explain or structure_only else capture.capture_terminal(producer)
    from .dataflow_configuration import report_configuration_stage
    def report_stage(stage):
        report_configuration_stage(capture.nodes,
            ((capture.nodes[p].occurrence_id, capture.nodes[c].occurrence_id)
             for p, _, c, _ in capture.edges), action_id=capture.action_id,
            stage=stage, edge_count=len(capture.edges), _purpose=_configuration_purpose)
    report_stage('capture')
    from .dataflow_graph_adapter import decorate_graph_capture
    terminal = captured_terminal if _explain or structure_only else decorate_graph_capture(capture, request, terminal=captured_terminal)
    report_stage('graph')
    declare_codec_windows(capture.nodes, capture.codec_windows, capture.publication_windows, bounds=capture.bounds)
    report_stage('budget')
    # DTO constructors validate identities. Keep integer graph indices private;
    # never construct invalid public DTOs merely to replace their IDs later.
    bound_nodes = tuple(capture.nodes)
    edges = tuple(
        GraphEdge(
            edge_id=_hash(["dataflow-edge-v3", bound_nodes[p].occurrence_id, op,
                           bound_nodes[c].occurrence_id, ip]),
            producer=bound_nodes[p].occurrence_id, output_port=op,
            consumer=bound_nodes[c].occurrence_id, input_port=ip,
        )
        for p, op, c, ip in capture.edges
    )
    declarations = tuple(decl for _, decl in capture.declarations)
    from .dataflow_shared import bind_shared_actors
    bound_nodes = bind_shared_actors(bound_nodes, edges, declarations)
    bound_nodes, control_bindings = _bind_execution_controls(capture, bound_nodes,
        schema_only=_explain or _configuration_purpose is _SCHEMA_ONLY)
    sources = tuple(node.occurrence_id for node in bound_nodes if node.kind == "source")
    terminals = (bound_nodes[terminal].occurrence_id,)
    graph = DataflowGraph(
        schema="demiflow.dataflow_graph.v4" if capture.jobs else _SCHEMA,
        jobs=tuple(capture.jobs), value_edges=tuple(capture.value_edges),
        action_id=capture.action_id, dag_id="0" * 64,
        nodes=bound_nodes, edges=edges, terminals=terminals, sources=sources,
    )
    from demiflow.execution.compiler_support.dataflow_native import bind_graph_write_schemas
    graph = bind_graph_write_schemas(graph, bounds=bounds)
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    validate_graph(graph, bounds=bounds)
    if graph.jobs:
        from .dataflow_training import validate_training_inputs
        validate_training_inputs(graph, None, bounds=bounds)
    schema_result_occurrence = graph.terminals[0] if structure_only else None
    if structure_only:
        # Validation above checked the actual queried branch. Removing execution
        # terminals makes the resulting structure unusable as a physical plan.
        graph = replace(graph, terminals=())
        graph = replace(graph, dag_id=compute_graph_digest(graph))
    # History/probes only report; new compilation enforces the qualified rules.
    report_configuration_stage(graph.nodes, ((edge.producer, edge.consumer) for edge in graph.edges),
        action_id=graph.action_id, stage='final', edge_count=len(graph.edges), _purpose=_configuration_purpose)
    # Report bindings name nodes of the graph that is returned. Graph adaptation can
    # fold the terminal into another node and re-derive semantic identities, so the
    # identities are read here, from the finished nodes, not when a node was captured.
    report_bindings = []
    for member, report_node_id, report_occurrence, mode in capture.report_bindings:
        node = member if isinstance(member, FitJobNode) else bound_nodes[terminal if member == captured_terminal else member]
        report_bindings.append({"report_node_id": report_node_id, "report_occurrence": report_occurrence,
                                "occurrence_id": node.occurrence_id, "logical_node_id": node.semantic_id,
                                "mode": mode})
    compiled = CompiledDataflow(graph=graph, declarations=declarations,
                                report_bindings=tuple(report_bindings),
                                observation_labels=capture.observation_labels,
                                control_bindings=control_bindings,
                                schema_result_occurrence=schema_result_occurrence)
    if on_compiled is not None:
        # Final occurrence identities only: graph decoration/shared actors and
        # validation have finished. No provenance allocation on execution paths.
        from .dataflow_provenance import compiled_provenance
        on_compiled(compiled_provenance(graph, sources=capture.alias_source, operations=capture.alias_op))
    return compiled




def lower_action(request: ActionRequest | CompileAction | None, *, bounds: Bounds, inputs=None, on_compiled=None,
                 source=None, plan=None, _configuration_purpose=_NEW) -> CompiledDataflow:
    """Compile terminal collect/statistics/write semantics into the graph.

    The compiler's whole input is ``request``, ``bounds`` and ``inputs``
    (``execution.dataflow_compile_inputs.CompileInputs``). It reads nothing else
    from its surroundings; when ``inputs`` is omitted it is resolved once at entry.
    ``on_compiled`` optionally observes bounded provenance after final validation;
    it is not a semantic input and its result never enters the compiled contract.
    """
    _check_purpose(_configuration_purpose)
    if request is None:
        return capture_graph(None, source=source, plan=plan, bounds=bounds, inputs=inputs,
            on_compiled=on_compiled, _configuration_purpose=_configuration_purpose)
    if type(request) not in (ActionRequest, CompileAction):
        raise _error("INVALID_CONTRACT", "Compilation requires an ActionRequest or CompileAction")
    if source is not None or plan is not None or _configuration_purpose is _SCHEMA_ONLY:
        raise _error("INVALID_CONTRACT", "Static schema must not create an execution action")
    definition = terminal_registry().get(request.kind)
    if definition is None:
        raise _error("UNSUPPORTED_CAPABILITY", "terminal kind is not registered: " + request.kind)
    return capture_graph(request, bounds=bounds, inputs=inputs, on_compiled=on_compiled,
                         _configuration_purpose=_configuration_purpose)


def revalidate_action(request: ActionRequest, *, bounds: Bounds, inputs: CompileInputs) -> CompiledDataflow:
    """Rebuild declarations for the two existing historical replay checks.

    This internal engine entry retains diagnostic configuration semantics;
    execution cannot choose the purpose from a request or persisted field.
    ``inputs`` must carry the original control replay, including an explicit
    empty tuple when the action had no controlled declarations.
    """
    from .dataflow_configuration import _HISTORY_REVALIDATION
    return lower_action(request, bounds=bounds, inputs=inputs, _configuration_purpose=_HISTORY_REVALIDATION)


def explain_action(request, *, inputs, bounds, policy):
    """Compile the supplied declaration and report unresolved recovery domains."""
    from demiflow.planning.dataflow_place import infer_recovery
    compiled = capture_graph(request, bounds=bounds, inputs=inputs, _explain=True)
    return infer_recovery(compiled.graph, (), policy=policy)


def validate_run_plan(plan, *, source=None):
    """Validate all declared inputs through the same v3 compiler, without I/O.

    Traverse the compiler's actual input ports, including shared relational
    inputs. Ordinary sources, synchronous maps and lazy writes use the same
    declarations. No source reader or callable instance is constructed here.
    """
    from demiflow.data import plan as ops
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.data.native_options import validate_stream_native_options

    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    for operation in iter_declared_operations(source, plan, bounds=bounds):
        validate_stream_native_options(getattr(operation, 'native_options', None))
        if isinstance(operation, (ops.MapOp, ops.BoundMapOp)) and operation.stream_options is not None:
            operation.stream_options.validate_callable(operation.callable)
        from ..data.training import prompt_model_selection
        selection = prompt_model_selection(operation)
        if selection is not None:
            # Use the same passive checks as capture, including the training dependency chain.
            from .dataflow_training import validate_model_selection
            validate_model_selection(selection, bounds=bounds)
        compile_kernel_spec(operation, program_ref=None, bounds=bounds)


def iter_declared_operations(source, plan, *, bounds):
    """Walk row and training declarations once under the graph's hard bounds.

    Identity sharing is local to this traversal. A live ancestor is a cycle;
    a completed shared input is reused, but its longest depth still contributes
    to every consumer. Training inputs and parent model selections are passive
    declarations: traversal never constructs a trainer, predictor or reader.
    """
    from demiflow.data.training import ModelSelection

    def plan_entry(source, plan, path):
        return ('plan', (id(source), id(plan)), (source, plan), path)

    def fit_entry(declaration, path):
        return ('fit', id(declaration), declaration, path)

    pending = [(plan_entry(source, plan, ()), None)]
    visiting, depths = set(), {}
    count = edges = 0
    while pending:
        entry, children = pending.pop()
        kind, reference, value, path = entry
        key = (kind, reference)
        if children is not None:
            weight = 1 + len(value[1].operations) if kind == 'plan' else 1
            depth = weight + max((depths[(child[0], child[1])] for child in children), default=0)
            if depth > bounds.max_depth:
                raise _error('BUDGET_EXCEEDED', 'Declaration traversal exceeds depth budget')
            depths[key] = depth
            visiting.remove(key)
            continue
        if key in depths:
            continue
        if key in visiting:
            raise _error('INVALID_CONTRACT', 'Declaration contains a row or training dependency cycle')
        if len(visiting) >= bounds.max_depth:
            raise _error('BUDGET_EXCEEDED', 'Declaration traversal exceeds depth budget')
        if kind == 'plan':
            current_source, current_plan = value
            if type(current_plan) is not LogicalPlan:
                raise _error('INVALID_CONTRACT', 'Declaration requires a LogicalPlan')
            operations = current_plan.operations
            children = [plan_entry(binding.source, binding.plan, binding.path) for binding in
                        expand_relational_inputs(current_source, path=path, bounds=bounds)]
            from ..data.training import prompt_model_selection
            children.extend(fit_entry(selection.declaration, path + ('fit',))
                            for selection in map(prompt_model_selection, operations) if selection is not None)
            count += 1 + len(operations)
            edges += len(operations) + len(children)
        else:
            if type(value) is not ops.FitDeclaration:
                raise _error('INVALID_CONTRACT', 'Prediction requires a FitDeclaration')
            children = [plan_entry(child_source, child_plan, path + (role,))
                        for role, child_source, child_plan in value.inputs]
            if isinstance(value.parent, ModelSelection):
                children.append(fit_entry(value.parent.declaration, path + ('parent',)))
            operations = ()
            count += 1
            edges += len(children)
        if count > bounds.max_nodes:
            raise _error('BUDGET_EXCEEDED', 'Declaration traversal exceeds node budget')
        if edges > bounds.max_edges:
            raise _error('BUDGET_EXCEEDED', 'Declaration traversal exceeds edge budget')
        visiting.add(key)
        yield from operations
        pending.append((entry, children))
        pending.extend((child, None) for child in reversed(children))
