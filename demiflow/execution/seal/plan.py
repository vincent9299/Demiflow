"""Program sealing, cut-free recovery loading and run constants for runtime v3 (D).

Sealing forms the in-memory declaration first (``CompiledDataflow``), then stages
real program artifacts and only then writes the single immutable journal seal fact.
A program ref is content-addressed from code/config semantics, so it never changes
the fixed logical identity. Recovery reads the original constants/source/code by
journal pointer and fully verifies every artifact; it never re-runs seed=None or
head-version resolution, and never accepts a file merely because it exists.

The historical code-pin (``chain.plan_code_pin``) and identity-bridge
(``identity_bridge.build_identity_bridge``) algorithms are reused unchanged.
"""
from __future__ import annotations

from demiflow.execution.contracts.record_schema import KEY, decode

from demiflow.execution.contracts.dataflow_kinds import MANAGED_HTTP_DEVICES_FIELD

from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS, DELIVERY_LIMIT

import json
from demiflow.execution.contracts.dataflow import WorkerAssignment
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.reading import read_sealed_chunks

import secrets
from dataclasses import replace
from pathlib import Path
from collections.abc import Mapping
from time import time_ns

from ...data.plan import CallableSpec, LogicalPlan, MapOp
from .business_sources import EAGER_IMPORTS, LOADED_IMPORTS, MODULE_IMPORTS, PROJECT_IMPORTS, stable_code_identity, plan_code_pin
from ..contracts.dataflow import (
    ArtifactRef, Bounds, CompiledDataflow, DataflowGraph, LoadedProgram,
    PhysicalDataflow, ProgramDeclaration, SealedExecution, thaw_json,
)
from ..contracts.dataflow_codec import (
    artifact_reference_fields, artifact_reference_from_fields,
    compute_graph_digest, compute_physical_digest, decode_wire, encode_wire,
)
from ..contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.identity_bridge import build_identity_bridge
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identifier, identity
from demiflow.execution.seal.program_identity import describe
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.execution.journal.run_journal import RunJournal

SEAL_SCHEMA = "demiflow.dataflow_seal.v3"
TRAINING_SEAL_SCHEMA = "demiflow.dataflow_seal.v4"
LEGACY_PROGRAM_SCHEMA = "demiflow.dataflow_program.v3"
PROGRAM_SCHEMA = "demiflow.dataflow_program.v4"
CODE_PIN_SCHEMA = "demiflow.dataflow_code_pin.v3"
CONSTANTS_SCHEMA = "demiflow.dataflow_constants.v3"
GRAPH_MEDIA = "application/x-demiflow-graph-v3"
PHYSICAL_MEDIA = "application/x-demiflow-physical-v3"
LEGACY_PROGRAM_MEDIA = "application/x-demiflow-program-v3"
PROGRAM_MEDIA = "application/x-demiflow-program-v4"
from .loading import program_loading_bound
PAYLOAD_MEDIA = "application/x-demiflow-program-payload-v3"
CODE_PIN_MEDIA = "application/x-demiflow-code-pin-v3"
BRIDGE_MEDIA = "application/x-demiflow-bridge-v3"
CONSTANTS_MEDIA = "application/x-demiflow-constants-v3"
_SEAL_KEY = "-dataflow-sealed"
_CONSTANTS_KEY = "-dataflow-constants"
_SEED_KEYS = ("seed", "shuffle_seed", "sample_seed", "block_order_seed")

_SEAL_FACT_KEYS = frozenset({"schema", "run_id", "action_id", "dag_id", "plan_id",
                            "logical_ref", "physical_ref", "programs", "code_pin_ref",
                            "identity_bridge_ref", "source_refs", "constants_ref",
                            "plan_revision", "graph_digest", "physical_digest"})


def _validate_seal_marker(marker):
    """Validate the original marker and its optional producer metadata."""
    if type(marker) is not dict:
        raise DataflowError("INCOMPATIBLE_HISTORY", "v3 seal marker is not a JSON object")
    if marker.get("schema") not in {SEAL_SCHEMA, TRAINING_SEAL_SCHEMA}:
        raise DataflowError("INCOMPATIBLE_HISTORY", "unsupported v3 seal schema: " + repr(marker.get("schema")))
    required = _SEAL_FACT_KEYS
    if marker["schema"] == TRAINING_SEAL_SCHEMA:
        required = required | {"fit_occurrences"}
        occurrences = marker.get("fit_occurrences")
        if (type(occurrences) is not list or not occurrences or any(type(i) is not str or
                len(i) != 64 or any(c not in "0123456789abcdef" for c in i) for i in occurrences)
                or len(set(occurrences)) != len(occurrences)):
            raise DataflowError("INVALID_CONTRACT", "training seal requires original unique fit occurrences")
    if not required <= set(marker) <= required | {"sealed_at", "observation_labels"}:
        raise DataflowError("INVALID_CONTRACT", "v3 seal marker key set is unsupported")
    from demiflow.execution.contracts.dataflow import _ident, _sha256, _int
    for name in ("run_id", "action_id"):
        _ident(marker[name], "seal " + name)
    for name in ("dag_id", "plan_id", "graph_digest", "physical_digest"):
        _sha256(marker[name], "seal " + name)
    _int(marker["plan_revision"], "seal plan_revision", maximum=2**63 - 1)
    for name in ("logical_ref", "physical_ref", "code_pin_ref", "identity_bridge_ref", "constants_ref"):
        artifact_reference_from_fields(marker[name])
    for name in ("programs", "source_refs"):
        if type(marker[name]) is not list:
            raise DataflowError("INVALID_CONTRACT", "Seal artifact membership must be a list")
        for ref in marker[name]:
            artifact_reference_from_fields(ref)
    if "sealed_at" in marker:
        value = marker["sealed_at"]
        if type(value) is not int or not 0 <= value <= 2**63 - 1:
            raise DataflowError("INVALID_CONTRACT", "v3 sealed_at must be nonnegative int64 epoch milliseconds")


def _builtin_node(node):
    """Only a registered implementation with no declared program is builtin."""
    from ...planning.dataflow_registry import operator_registry, source_registry, terminal_registry
    from ..contracts.dataflow_kinds import FAMILIES, kind_records
    config = node.kernel.configuration
    if node.kind == 'source' or any(key in config for key in ('program', 'reducer_program', 'predict_step')):
        return False
    record = kind_records().get(node.kernel.kind)
    if record is not None:
        if node.kind == 'transform' and not record.roles.intersection(FAMILIES):
            return False  # Declaration-only names are not executable builtins.
        if record.roles & {'instance', 'aggregate'}:
            return False
        if 'write' in record.roles and (config.get('target_kind') == 'datasink'
                                        or config.get('write_selection') is True):
            return False
    if node.kind == "terminal" and node.kernel.kind == "fixed_dataset":
        return True
    table = terminal_registry() if node.kind == "terminal" else (
        source_registry() if node.kind == "relational" else operator_registry())
    return node.kernel.kind in table


def _read_bytes(store, ref: ArtifactRef, *, max_bytes: int, media_type: str) -> bytes:
    return b"".join(read_sealed_chunks(store, ref, media_type=media_type, max_bytes=max_bytes))


def _read_json(store, ref: ArtifactRef, *, max_bytes: int, media_type: str):
    import json
    if media_type == PROGRAM_MEDIA and ref.media_type == LEGACY_PROGRAM_MEDIA:
        media_type = LEGACY_PROGRAM_MEDIA
    raw = _read_bytes(store, ref, max_bytes=max_bytes, media_type=media_type)
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed artifact is not valid JSON") from exc


# -- program code identity (single authority shared by D015 seal / D016 verify) --
def _program_kind(declaration: ProgramDeclaration) -> str:
    if declaration.callable_spec is not None:
        return "callable"
    if declaration.source_spec is not None:
        return "source"
    if declaration.action_program is not None:
        return declaration.action_program.kind
    raise DataflowError("INVALID_CONTRACT", "ProgramDeclaration has no program body")


def _program_value(declaration: ProgramDeclaration):
    if declaration.callable_spec is not None:
        return declaration.callable_spec
    if declaration.source_spec is not None:
        return declaration.source_spec
    if declaration.action_program is not None:
        return declaration.action_program.value
    raise DataflowError("INVALID_CONTRACT", "ProgramDeclaration has no program body")


def _node_program_kind(node):
    """The same occurrence kind governs cold declarations and sealed metadata."""
    kernel = getattr(node, 'kernel', None)
    if kernel is None:
        kind = 'callable'  # Training declarations carry the same CallableSpec.
    elif node.kind == 'source':
        kind = 'source'
    elif kernel.kind in {'AggregateOp', 'aggregate'}:
        kind = 'aggregate'
    elif kernel.kind == 'WriteOp':
        kind = 'callable' if kernel.configuration.get('write_selection') is True else 'sink'
    elif node.kind == 'terminal':
        kind = 'sink'
    else:
        kind = 'callable'
    return kind


def _verify_node_program_manifest(node, manifest, *, expected_pin=None):
    """Check one graph occurrence's program metadata without loading its code."""
    if type(manifest) is not dict or manifest.get('schema') not in (PROGRAM_SCHEMA, LEGACY_PROGRAM_SCHEMA):
        raise DataflowError('CORRUPT_ARTIFACT', 'Unsupported node program manifest')
    if manifest.get('occurrence_id') != node.occurrence_id:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program manifest belongs to another occurrence')
    kernel = getattr(node, 'kernel', None)
    kind = _node_program_kind(node)
    if manifest.get('kind') != kind or type(manifest.get('code_identity')) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program kind differs from its sealed occurrence')
    if getattr(node, 'kind', None) in {'transform', 'relational'} and _builtin_node(node):
        raise DataflowError('CORRUPT_ARTIFACT', 'Builtin occurrence has an unexpected program artifact')
    if kernel is not None and kernel.kind == 'WriteOp' and kind == 'callable':
        # A selected write seals the original predicate adapter, while its target
        # remains cold constructor data. This does not admit arbitrary callables
        # as sinks. Module 12 also checks the actually loaded exact target.
        from demiflow.execution.operator_bindings.write_selection import WriteSelection
        operations = manifest['code_identity'].get('operations')
        operation = operations[0] if type(operations) is list and len(operations) == 1 else None
        fields = operation.get('fields') if type(operation) is dict else None
        declaration = fields.get('callable') if type(fields) is dict else None
        arguments = declaration.get('fields') if type(declaration) is dict else None
        if (type(operation) is not dict or operation.get('type') != 'demiflow.data.plan.MapOp'
                or type(declaration) is not dict or declaration.get('type') != 'demiflow.data.plan.CallableSpec'
                or type(arguments) is not dict
                or arguments.get('target') != stable_code_identity(describe(WriteSelection))
                or arguments.get('constructor_args') != []
                or type(arguments.get('constructor_kwargs')) is not dict
                or set(arguments['constructor_kwargs']) != {'when', 'target'}
                or arguments.get('call_args') != [] or arguments.get('call_kwargs') != {}):
            raise DataflowError('CORRUPT_ARTIFACT', 'Write selection program differs from its sealed adapter')
    if expected_pin is not None and identity(manifest['code_identity']) != identity(expected_pin):
        raise DataflowError('CODE_MISMATCH', 'Program manifest differs from its sealed code pin')


def _base_code_identity_from_value(kind: str, value, *, discovery=PROJECT_IMPORTS, sources=None):
    """Describe a program using the caller's capture when one is available."""
    try:
        if kind == "callable":
            return plan_code_pin(LogicalPlan((MapOp(callable=value),)), discovery=discovery, sources=sources)
        if kind == "source":
            return plan_code_pin(LogicalPlan(()), source=value, discovery=discovery, sources=sources)
        if kind == "aggregate":
            from ...data.aggregate import AggregateFnV2
            aggregates = value if isinstance(value, tuple) else (value,)
            if not aggregates or any(not isinstance(a, AggregateFnV2) for a in aggregates):
                raise DataflowError("INVALID_CONTRACT", "aggregate program must declare AggregateFnV2")
            return {"aggregates": [
                {"configuration": describe(vars(a)), "methods": [plan_code_pin(LogicalPlan((MapOp(
                    callable=CallableSpec.create(getattr(type(a), method))),)), discovery=discovery, sources=sources)
                    for method in ("aggregate_partial", "aggregate_block", "merge_states", "combine", "finalize_state", "finalize")]}
                for a in aggregates]}
        if kind == "sink":
            from demiflow.execution.outputs.sinks import describe_sink_program
            return describe_sink_program(value,
                describe_code=lambda cls: stable_code_identity(describe(cls)))
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT", "Program code-pin refused: " + str(exc)) from exc
    raise DataflowError("INVALID_CONTRACT", "Unknown program kind: " + str(kind))


def _code_identity_from_value(kind, value, *, sources=None, discovery=PROJECT_IMPORTS):
    from .business_sources import business_sources, source_identity
    if sources is None:
        sources = business_sources(kind, value, discovery=discovery)
    policy = {'import_policy': discovery} if discovery in (MODULE_IMPORTS, PROJECT_IMPORTS) else {}
    from .program_identity import _captured_source_identity
    with _captured_source_identity(sources):
        base = _base_code_identity_from_value(kind, value, discovery=discovery, sources=sources)
    return {**policy, **base, 'imports': source_identity(sources)}


def _matches_original_program(kind, value, expected, *, sources=None):
    """Recompute exactly the discovery policy bound by the original pin."""
    if 'import_policy' in expected:
        policy = expected['import_policy']
        return (policy in (MODULE_IMPORTS, PROJECT_IMPORTS)
                and identity(_code_identity_from_value(kind, value, discovery=policy, sources=sources)) == identity(expected))
    if any(identity(_code_identity_from_value(kind, value, discovery=policy, sources=sources)) == identity(expected)
           for policy in (EAGER_IMPORTS, LOADED_IMPORTS)):
        return True
    # An older writer could pin a helper already loaded in its driver. A
    # cold reader can authenticate precisely that same complete set by path.
    cold = _code_identity_from_value(kind, value, sources=sources)
    cold.pop('import_policy')
    return identity(cold) == identity(expected)


def _stage_one_program(declaration: ProgramDeclaration, *, store, bounds: Bounds,
                       live_binding=None, force_live=False, shared_payload=None, sources=None) -> ArtifactRef:
    from demiflow.execution.seal.program_pickle import stage_payload
    kind = _program_kind(declaration)
    value = _program_value(declaration)
    if kind == 'source':
        from demiflow.execution.sources.declarations import passive_source_declaration
        value = passive_source_declaration(value)
        from demiflow.execution.sources.literal_source import literal_reference
        literal = literal_reference(value, bounds)
        if literal is not None:
            value = literal
    from .business_sources import business_sources, stage_sources
    if sources is None:
        sources = business_sources(kind, value)
    code_identity = _code_identity_from_value(kind, value, sources=sources)
    manifest = {"schema": PROGRAM_SCHEMA, "occurrence_id": declaration.occurrence_id,
                "kind": kind, "code_identity": code_identity}
    proof = {}
    live_recipe_digest = None
    if shared_payload is not None:
        payload_ref, binding, shared_sources, imports, proof = shared_payload
        manifest['shared_actor'] = binding
        manifest['shared_sources'] = {'refs': shared_sources, 'imports': imports}
    else:
        payload_ref = None if force_live else stage_payload(
            value, store=store, media_type=PAYLOAD_MEDIA, bounds=bounds,
            allow_live=live_binding is not None, proof=proof, identities={declaration.occurrence_id: code_identity})
    if payload_ref is None:
        from demiflow.execution.seal.thread_programs import marker
        manifest['thread_attempt'] = marker(declaration.occurrence_id, code_identity)
    else:
        manifest['payload_ref'] = artifact_reference_fields(payload_ref)
    manifest['business_sources'] = stage_sources(sources, store=store)
    if payload_ref is None:
        from .program_codec import encode, LIVE_PROFILE
        try:
            _raw, retained, peak = encode(value, maximum=bounds.max_resident_bytes, allow_live=True, identities={declaration.occurrence_id: code_identity})
            from hashlib import sha256
            live_recipe_digest = sha256(_raw).hexdigest()
            proof = dict(decoder_profile=LIVE_PROFILE, retained_bytes=retained, decode_peak_bytes=peak)
        except DataflowError as exc:
            if exc.code != 'UNSUPPORTED_CAPABILITY':
                raise
    from .loading import manifest_loading
    manifest['loading'] = manifest_loading(manifest, proof)
    raw = document(manifest, bounds.max_control_bytes)
    ref = store.put(iter([raw]), max_bytes=bounds.max_control_bytes, media_type=PROGRAM_MEDIA)
    if 'thread_attempt' in manifest:
        from demiflow.execution.seal.thread_programs import register
        register(value, binding=live_binding, occurrence_id=declaration.occurrence_id,
                 max_entries=bounds.max_nodes, program_marker=manifest['thread_attempt'], recipe_digest=live_recipe_digest)
    return ref


# -- D015 -----------------------------------------------------------------
def stage_dataflow_programs(compiled: CompiledDataflow, *, action: RunAction,
                            store, bounds: Bounds, worker_mode=None) -> DataflowGraph:
    if not isinstance(compiled, CompiledDataflow):
        raise DataflowError("INVALID_CONTRACT", "stage_dataflow_programs requires a CompiledDataflow")
    if not isinstance(action, RunAction):
        raise DataflowError("INVALID_CONTRACT", "Program staging requires a driver RunAction")
    graph = compiled.graph
    if graph.action_id != action.action_id:
        raise DataflowError('INVALID_CONTRACT', 'Program graph action differs from the staging action')
    from demiflow.execution.contracts.operator_execution import require_execution_contract
    require_execution_contract(graph, historical=False)
    declarations = {}
    for declaration in compiled.declarations:
        if declaration.occurrence_id in declarations:
            raise DataflowError("INVALID_CONTRACT", "Duplicate program declaration occurrence")
        declarations[declaration.occurrence_id] = declaration
    members = {node.occurrence_id: node for node in (*graph.nodes, *graph.jobs)}
    if declarations.keys() - members.keys():
        raise DataflowError('INVALID_CONTRACT', 'Program declaration names a foreign occurrence')
    # Close the whole declaration set before serializing any shared or private
    # payload. Registry membership is never evidence that a user program exists.
    for node in members.values():
        declaration = declarations.get(node.occurrence_id)
        if (declaration is not None and getattr(node, 'kind', None) in {'transform', 'relational'}
                and _builtin_node(node)):
            raise DataflowError('INVALID_CONTRACT', 'Builtin occurrence has an unexpected program declaration')
        if declaration is not None and _program_kind(declaration) != _node_program_kind(node):
            raise DataflowError('INVALID_CONTRACT', 'Program declaration kind differs from its occurrence')
        if node.program_ref is not None:
            if not store.inspect(node.program_ref):
                raise DataflowError('CORRUPT_ARTIFACT', 'Declared program artifact is absent')
            manifest = _read_json(store, node.program_ref, max_bytes=bounds.max_control_bytes,
                                  media_type=PROGRAM_MEDIA)
            sealed_material_refs(manifest, media_type=(PROGRAM_MEDIA if manifest.get('schema') == PROGRAM_SCHEMA else LEGACY_PROGRAM_MEDIA), bounds=bounds)
            _verify_node_program_manifest(node, manifest)
            if declaration is not None:
                value, kind = _program_value(declaration), _program_kind(declaration)
                if kind == 'source':
                    from demiflow.execution.sources.literal_source import literal_reference
                    literal = literal_reference(value, bounds)
                    value = literal if literal is not None else value
                if not _matches_original_program(kind, value, manifest['code_identity']):
                    raise DataflowError('CODE_MISMATCH', 'Program declaration differs from its original artifact')
        elif declaration is None and (node in graph.jobs or not _builtin_node(node)):
            raise DataflowError('INVALID_CONTRACT',
                                'Executable node has no program declaration: ' + node.occurrence_id)
    from demiflow.execution.contracts.dataflow import shared_binding
    for node in graph.nodes:
        binding = shared_binding(node.kernel.configuration, node.occurrence_id)
        if binding is not None and node.program_ref is None:
            if any(occ not in declarations or members[occ].program_ref is not None
                   for occ in binding['members']):
                raise DataflowError('INVALID_CONTRACT', 'Shared program declarations require one complete unstaged group')
    shared_payloads = {}
    captured_members = {}
    for node in graph.nodes:
        binding = shared_binding(node.kernel.configuration, node.occurrence_id)
        if node.program_ref is not None or binding is None or binding['owner'] in shared_payloads:
            continue
        from demiflow.execution.seal.program_pickle import stage_payload
        from .business_sources import business_sources, source_identity, stage_sources, MAX_SOURCES
        from .business_sources import _source_capture
        sources = {}
        with _source_capture():
            for occ in binding['members']:
                member = declarations[occ]
                captured = business_sources(_program_kind(member), _program_value(member))
                captured_members[occ] = captured
                for name, source in captured.items():
                    if name in sources and (sources[name].digest, sources[name].size) != (source.digest, source.size):
                        raise DataflowError('CODE_MISMATCH', 'Shared actor bindings name different business source bytes')
                    sources[name] = source
                if len(sources) > MAX_SOURCES:
                    raise DataflowError('BUDGET_EXCEEDED', 'Shared actor business imports exceed original source budget')
        members = tuple(_program_value(declarations[o]) for o in binding['members'])
        proof = {}
        identities = {occ: _code_identity_from_value(_program_kind(declarations[occ]),
            _program_value(declarations[occ]), sources=captured_members[occ]) for occ in binding['members']}
        payload_ref = stage_payload(members, store=store, media_type=PAYLOAD_MEDIA, bounds=bounds, proof=proof, identities=identities,
            serialization_error='Shared actor requires a serializable recoverable declaration')
        shared_payloads[binding['owner']] = (payload_ref, binding,
            stage_sources(sources, store=store), source_identity(sources), proof)
    nodes = []
    shared_stream = worker_mode == 'thread' and any(n.kernel.configuration.get('streaming_map')
        and n.kernel.configuration.get('execution') == 'thread' for n in graph.nodes)
    for node in graph.nodes:
        if node.program_ref is not None:
            nodes.append(node)
            continue
        declaration = declarations.get(node.occurrence_id)
        if declaration is None:
            if _builtin_node(node):
                nodes.append(node)
                continue
            raise DataflowError("INVALID_CONTRACT",
                                "Executable node has no program declaration: " + node.occurrence_id)
        config = node.kernel.configuration
        # An explicit thread stream also owns its lazy iterator in the same
        # attempt. Preserve shared locks/counters rather than serializing a
        # disconnected source closure; its source snapshot remains attempt_only
        # and the planner keeps blocking next() in an independent worker.
        live_iterator = (shared_stream and node.kind == 'source'
                         and node.kernel.kind == 'iterable')
        # A class without shared captures is a declaration, not a borrowed actor.
        # Serialize that declaration and keep its per-owner checkpoint state.
        # Unserializable constructors still use the existing attempt-only path;
        # ordinary shared functions/instances must retain their live identity.
        thread_stream = bool(config.get('streaming_map') and config.get('execution') == 'thread')
        from demiflow.execution.compiler_support.operator_policy import owned_factory_declaration
        from demiflow.execution.operator_bindings.dataflow_model_factory import owned_operator_factory
        owned_factory = (worker_mode == 'thread' and config.get('streaming_map')
                         and (thread_stream or shared_stream)
                         and (owned_operator_factory(declaration.callable_spec)
                              or owned_factory_declaration(declaration.callable_spec)))
        force_live = bool(worker_mode == 'thread' and (live_iterator or not owned_factory
                          and (thread_stream or shared_stream and config.get('streaming_map')
                               and not config.get('task_batch_rows'))))
        eligible = worker_mode == 'thread' and not config.get('task_batch_rows') and (
            config.get('streaming_map') or force_live)
        from demiflow.execution.seal.thread_programs import owner
        ref = _stage_one_program(declaration, store=store, bounds=bounds,
            live_binding=owner(action) if eligible else None, force_live=force_live,
            shared_payload=shared_payloads.get(config.get("shared_actor", {}).get("owner")),
            sources=captured_members.get(node.occurrence_id))
        manifest = _read_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=PROGRAM_MEDIA)
        _verify_node_program_manifest(node, manifest)
        if 'thread_attempt' in manifest:
            configuration = {**thaw_json(config), 'thread_attempt': True}
            capabilities = configuration.get('execution_contract')
            if capabilities is not None:
                # A borrowed live callback has no durable invocation image,
                # even if its original cold declaration had one. Keep the
                # actual shared identity and remove only the invalid proof.
                capabilities.pop('pending_image', None)
                capabilities.update(row_local=False, state_ownership='semantic_owner',
                    instance_scope='shared_owner', snapshot_mode='unsupported', replay_equivalence='unproven')
            node = replace(node, kernel=replace(node.kernel, state='nonrecoverable',
                configuration=configuration))
        elif config.get('task_batch_rows') and not config.get('shared_actor'):
            from demiflow.execution.compiler_support.operator_policy import task_uses_function_slots
            if not task_uses_function_slots(_program_value(declaration)):
                node = replace(node, kernel=replace(node.kernel, configuration={
                    **thaw_json(config), 'task_load_bytes': manifest['payload_ref']['size_bytes']}))
        nodes.append(replace(node, program_ref=ref))
    jobs = []
    for job in graph.jobs:
        if job.program_ref is not None:
            jobs.append(job)
            continue
        declaration = declarations.get(job.occurrence_id)
        if declaration is None or declaration.callable_spec is None:
            raise DataflowError("INVALID_CONTRACT", "fit requires an original trainer declaration")
        ref = _stage_one_program(declaration, store=store, bounds=bounds)
        jobs.append(replace(job, program_ref=ref, configuration=thaw_json(job.configuration)))
    from .loading import facts_from_manifest
    loads = {}
    for node in (*nodes, *jobs):
        if node.program_ref is not None:
            manifest = _read_json(store, node.program_ref, max_bytes=bounds.max_control_bytes,
                                  media_type=PROGRAM_MEDIA)
            loads[node.occurrence_id] = facts_from_manifest(node.program_ref, manifest, bounds=bounds)
    staged = replace(graph, schema='demiflow.dataflow_graph.v5', nodes=tuple(nodes), jobs=tuple(jobs),
                     program_loads=loads)
    for node in (*staged.nodes, *staged.jobs):
        if node.program_ref is not None and not store.inspect(node.program_ref):
            raise DataflowError("CORRUPT_ARTIFACT", "Staged program artifact is absent")
    return staged


# -- D016 -----------------------------------------------------------------
def _verified_program_manifest(ref, *, expected_pin, store, bounds):
    """Read and pin the original manifest without loading its business payload."""
    manifest = _read_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=PROGRAM_MEDIA)
    if type(manifest) is not dict or manifest.get("schema") not in (PROGRAM_SCHEMA, LEGACY_PROGRAM_SCHEMA):
        raise DataflowError("INVALID_CONTRACT", "Unsupported program artifact schema")
    from demiflow.execution.contracts.dataflow import _sha256
    if manifest.get("kind") not in ("callable", "source", "aggregate", "sink"):
        raise DataflowError("INVALID_CONTRACT", "Unsupported sealed program kind")
    _sha256(manifest.get("occurrence_id"), "program occurrence")
    code_identity = manifest.get("code_identity")
    if type(code_identity) is not dict:
        raise DataflowError("INVALID_CONTRACT", "Program code identity must be a declaration")
    if identity(code_identity) != identity(expected_pin):
        raise DataflowError("INVALID_CONTRACT", "Program code pin differs from the sealed expectation")
    sealed_material_refs(manifest, media_type=(PROGRAM_MEDIA if manifest.get('schema') == PROGRAM_SCHEMA else LEGACY_PROGRAM_MEDIA), bounds=bounds)
    return manifest


def _program_material_refs(manifest):
    """Validate the original program fields without loading any business code."""
    from demiflow.execution.contracts.dataflow import _sha256
    from .business_sources import MAX_SOURCES, source_media
    required = {'schema', 'occurrence_id', 'kind', 'code_identity'}
    optional = {'payload_ref', 'thread_attempt', 'business_sources', 'shared_actor', 'shared_sources'}
    if manifest.get('schema') == PROGRAM_SCHEMA:
        required.add('loading')
    if (type(manifest) is not dict or not required <= set(manifest) <= required | optional
            or manifest['schema'] not in (PROGRAM_SCHEMA, LEGACY_PROGRAM_SCHEMA)
            or manifest['kind'] not in ('callable', 'source', 'aggregate', 'sink')
            or type(manifest['code_identity']) is not dict):
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid sealed program fields')
    _sha256(manifest['occurrence_id'], 'program occurrence')
    shared_sources = manifest.get('shared_sources')
    if (('shared_actor' in manifest) != ('shared_sources' in manifest)
            or 'shared_actor' in manifest and (type(shared_sources) is not dict
                or set(shared_sources) != {'refs', 'imports'})):
        raise DataflowError('CORRUPT_ARTIFACT', 'Shared actor program has no complete source bundle')
    if shared_sources is not None:
        from demiflow.execution.contracts.dataflow import shared_binding
        shared_binding({'shared_actor': manifest['shared_actor']}, manifest['occurrence_id'])
    refs = {}

    def add(raw, media):
        ref = artifact_reference_from_fields(raw)
        if ref.media_type != media:
            raise DataflowError('CORRUPT_ARTIFACT', 'Program material media differs from its declared field')
        key = ref.store_id, ref.key
        if key in refs and refs[key] != ref:
            raise DataflowError('CORRUPT_ARTIFACT', 'Program material identities conflict')
        refs[key] = ref
        return ref

    if 'thread_attempt' in manifest:
        if 'payload_ref' in manifest:
            raise DataflowError('CORRUPT_ARTIFACT', 'live program cannot also claim a pickle payload')
        from .thread_programs import marker
        if manifest['thread_attempt'] != marker(manifest['occurrence_id'], manifest['code_identity']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Live program marker differs from its original identity')
    else:
        if 'payload_ref' not in manifest:
            raise DataflowError('CORRUPT_ARTIFACT', 'Program has no original payload reference')
        payload = add(manifest['payload_ref'], PAYLOAD_MEDIA)
        if payload.size_bytes <= 0:
            raise DataflowError('CORRUPT_ARTIFACT', 'Program payload lacks its original finite extent')

    def sources(values, expected):
        if (type(values) is not dict or type(expected) is not dict
                or set(values) != set(expected) or len(values) > MAX_SOURCES):
            raise DataflowError('CORRUPT_ARTIFACT', 'Business import membership differs')
        for name, raw in values.items():
            fact = expected[name]
            if (type(name) is not str or not name or type(fact) is not dict
                    or set(fact) != {'sha256', 'bytes', 'package'}
                    or type(fact['package']) is not bool or type(fact['bytes']) is not int
                    or fact['bytes'] < 0):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original business source identity')
            ref = add(raw, source_media(name))
            if ref.digest != fact['sha256'] or ref.size_bytes != fact['bytes']:
                raise DataflowError('CODE_MISMATCH', 'Business source differs from the program pin')

    sources(manifest.get('business_sources', {}), manifest['code_identity'].get('imports', {}))
    if shared_sources is not None:
        sources(shared_sources['refs'], shared_sources['imports'])
    if manifest['schema'] == PROGRAM_SCHEMA:
        from .loading import source_refs
        from demiflow.execution.contracts.dataflow import _ident
        loading = manifest.get('loading')
        fields = {'schema', 'mode', 'payload_ref', 'source_refs', 'shared_owner',
                  'decoder_profile', 'retained_bytes', 'decode_peak_bytes'}
        if type(loading) is not dict or set(loading) != fields:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid loading projection fields')
        expected_sources = {name: artifact_reference_fields(ref) for name, ref in source_refs(manifest).items()}
        if (loading['schema'] != 'demiflow.program_load_facts.v1'
                or loading['mode'] != ('thread_live' if 'thread_attempt' in manifest else 'pickle')
                or loading['payload_ref'] != manifest.get('payload_ref')
                or loading['source_refs'] != expected_sources
                or loading['shared_owner'] != manifest.get('shared_actor', {}).get('owner')):
            raise DataflowError('INVALID_CONTRACT', 'Loading projection changes original program materials')
        if loading['decoder_profile'] is None:
            if loading['retained_bytes'] is not None or loading['decode_peak_bytes'] is not None:
                raise DataflowError('CORRUPT_ARTIFACT', 'Unknown loading profile cannot claim a byte bound')
        else:
            _ident(loading['decoder_profile'], 'program decoder profile')
            if (any(type(loading[k]) is not int or not 0 <= loading[k] < 2**63
                    for k in ('retained_bytes', 'decode_peak_bytes'))
                    or loading['decode_peak_bytes'] < loading['retained_bytes']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid loading projection byte bound')
    return tuple(refs[key] for key in sorted(refs))


def sealed_material_refs(value, *, media_type, bounds):
    """Project declared dependencies from one bounded original sealed carrier.

    Program payload and source fields carry material references. Code identities,
    bridge observations and runtime constants are ordinary values even when they
    contain reference-shaped JSON. This passive projection grants no execution,
    storage ownership or reclamation authority and performs no artifact I/O.
    """
    from demiflow.execution.contracts.dataflow import _ident, _sha256
    from demiflow.execution.contracts.dataflow_codec import _check_bounds, _measure_document
    _check_bounds(bounds)
    if media_type in (PROGRAM_MEDIA, LEGACY_PROGRAM_MEDIA):
        # Preserve the original recovery document's structural contract, not
        # the distinct graph/wire carrier depth. Resident/byte admission stays
        # in the caller's original SealReadBudget.
        document(value, bounds.max_control_bytes)
    else:
        _measure_document(value, bounds)
    if type(value) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Sealed material carrier must be an object')
    if media_type in (PROGRAM_MEDIA, LEGACY_PROGRAM_MEDIA):
        expected = PROGRAM_SCHEMA if media_type == PROGRAM_MEDIA else LEGACY_PROGRAM_SCHEMA
        if value.get('schema') != expected:
            raise DataflowError('CORRUPT_ARTIFACT', 'Program media and schema differ')
        return _program_material_refs(value)
    if media_type == CONSTANTS_MEDIA:
        _validate_execution_constants(value)
        return ()
    if media_type == CODE_PIN_MEDIA:
        if (set(value) != {'schema', 'action_id', 'platform_revision', 'programs'}
                or value['schema'] != CODE_PIN_SCHEMA or type(value['programs']) is not dict
                or type(value['platform_revision']) is not str):
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid sealed code-pin fields')
        _ident(value['action_id'], 'code-pin action')
        for occurrence, pin in value['programs'].items():
            _sha256(occurrence, 'code-pin occurrence')
            if type(pin) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original program code identity')
        return ()
    if media_type == BRIDGE_MEDIA:
        _ident(value.get('action_id'), 'bridge action')
        _sha256(value.get('dag_id'), 'bridge graph')
        if value.get('schema') == 'demiflow.identity_bridge_unavailable.v3':
            if (set(value) != {'schema', 'action_id', 'dag_id', 'plan_id', 'available', 'reason'}
                    or value['available'] is not False
                    or value['reason'] != 'checked_report_binding_missing'):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original unavailable bridge')
            _sha256(value['plan_id'], 'bridge plan')
        else:
            if (set(value) != {'schema', 'action_id', 'dag_id', 'report_digest', 'entries'}
                    or value['schema'] != 'demiflow.identity_bridge.v1'
                    or type(value['entries']) is not list):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original identity bridge')
            for entry in value['entries']:
                if (type(entry) is not dict or set(entry) != {'report_node_id', 'report_occurrence',
                        'logical_node_id', 'occurrence_id', 'mode'}):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original bridge entry')
            dag = {'dag_id': value['dag_id'], 'nodes': value['entries']}
            try:
                build_identity_bridge(dag, action_id=value['action_id'],
                                      report_digest=value['report_digest'], bindings=value['entries'])
            except (RecoveryContractError, KeyError, TypeError) as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original identity bridge') from exc
        return ()
    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unknown sealed material carrier')


def program_load_scratch_bytes(ref: ArtifactRef, *, expected_pin, store, bounds: Bounds) -> int:
    """Return the exact pinned payload extent needed by the ordinary loader.

    This is a passive requirement, not an allocation. It reads only bounded
    manifest metadata; no source mounting, business imports or unpickling occur.
    """
    manifest = _verified_program_manifest(ref, expected_pin=expected_pin, store=store, bounds=bounds)
    if 'thread_attempt' in manifest:
        if 'payload_ref' in manifest:
            raise DataflowError('CORRUPT_ARTIFACT', 'live program cannot also claim a pickle payload')
        return 0
    payload = artifact_reference_from_fields(manifest['payload_ref'])
    if payload.media_type != PAYLOAD_MEDIA or payload.size_bytes <= 0:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program payload lacks its original finite extent')
    return payload.size_bytes


def verify_dataflow_program(ref: ArtifactRef, *, expected_pin, store, bounds: Bounds, loading_bytes, deadline, cache=None, live_binding=None, shared_cache=None) -> LoadedProgram:
    """Authenticate and reconstruct one program in an already-held window.

    loading_bytes is the caller's remaining original loading capacity. deadline
    is its absolute monotonic cutoff, including subsequent private loads. No
    constructor, execution permission or new allocation is created here.
    """
    from .program_codec import check_window, PROFILE, LIVE_PROFILE, encode
    from .loading import facts_from_manifest, identity_workspace
    check_window(loading_bytes, deadline)
    from .read_budget import SealReadBudget
    read_budget = SealReadBudget(replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, loading_bytes)), deadline=deadline)
    manifest = read_budget.read_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=PROGRAM_MEDIA)
    if identity(manifest.get('code_identity')) != identity(expected_pin):
        raise DataflowError('INVALID_CONTRACT', 'Program code pin differs from the sealed expectation')
    sealed_material_refs(manifest, media_type=PROGRAM_MEDIA, bounds=bounds)
    facts = facts_from_manifest(ref, manifest, bounds=bounds)
    if facts.decoder_profile != (LIVE_PROFILE if facts.mode == 'thread_live' else PROFILE):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Program has no supported bounded decoder profile')
    from .loading import manifest_workspace
    manifest_bytes = manifest_workspace(ref, manifest)
    read_budget.check(manifest_bytes + facts.decode_peak_bytes)
    proof = dict(manifest['loading'])
    proof['decode_peak_bytes'] -= identity_workspace(manifest['code_identity'], facts.source_refs)
    check_window(loading_bytes, deadline, required=manifest_bytes + facts.decode_peak_bytes + (0 if facts.payload_ref is None else 3 * facts.payload_ref.size_bytes))
    kind, code_identity = manifest['kind'], manifest['code_identity']
    shared_sources = manifest.get('shared_sources')
    mounted = {}
    if cache is not None:
        from .business_sources import mount_sources
        if shared_sources is not None:
            mounted.update(mount_sources(shared_sources['refs'], shared_sources['imports'],
                                          store=store, cache=cache, deadline=deadline))
        mounted.update(mount_sources(manifest.get('business_sources', {}), code_identity.get('imports', {}),
                                     store=store, cache=cache, deadline=deadline))
    # Authenticate the declared source closure, rather than rediscovering a
    # different closure from reconstructed, deliberately minimal globals.
    import sys
    from .business_sources import SourceFile
    authenticated_sources = {}
    for name, source_ref in facts.source_refs.items():
        check_window(loading_bytes, deadline)
        chunks = read_sealed_chunks(store, source_ref, media_type=source_ref.media_type)
        try:
            for _chunk in chunks:
                check_window(loading_bytes, deadline)
        finally:
            chunks.close()
        module = sys.modules.get(name)
        path = vars(module).get('__file__') if module is not None else None
        path = path or mounted.get(name)
        if path is None:
            from .business_sources import _file_import_chain, _relative_member
            def roots():
                for entry in sys.path:
                    if type(entry) is not str:
                        continue
                    check_window(loading_bytes, deadline)
                    if 512 * (len(entry) + len(name)) + 4096 > 1024**2:
                        raise DataflowError('RESOURCE_INFEASIBLE', 'Source lookup path exceeds original workspace')
                    yield Path(entry).absolute()
            package, separator, member = name.partition(':')
            path = next((file for candidate, file in _file_import_chain(package, roots(), require_origin=True, workspace_bytes=1024**2, deadline=deadline)
                         if candidate == package), None)
            if path is not None and separator:
                path = path.parent / _relative_member(member)
        if path is None:
            raise DataflowError('CODE_MISMATCH', 'Original source has no authenticated mounted location')
        source = SourceFile.capture(path, deadline=deadline)
        if (source.digest, source.size) != (source_ref.digest, source_ref.size_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Loaded program identity differs from the sealed pin; equivalence is unproven. Start a new run')
        authenticated_sources[name] = source
    source_paths = {name: source.path for name, source in authenticated_sources.items()}
    load_private = None
    pending_shared = None
    if 'thread_attempt' in manifest:
        if 'payload_ref' in manifest:
            raise DataflowError('CORRUPT_ARTIFACT', 'live program cannot also claim a pickle payload')
        from demiflow.execution.seal.thread_programs import lookup
        value = lookup(manifest['thread_attempt'], binding=live_binding,
                       occurrence_id=manifest['occurrence_id'])
        _raw, retained, peak = encode(value, maximum=loading_bytes, allow_live=True,
            identities={manifest['occurrence_id']: code_identity})
        if (retained, peak) != (proof['retained_bytes'], proof['decode_peak_bytes']):
            raise DataflowError('CODE_MISMATCH', 'Live declaration inventory changed within its original attempt')
        from hashlib import sha256
        from .thread_programs import verify_recipe
        verify_recipe(manifest['thread_attempt'], binding=live_binding,
                      occurrence_id=manifest['occurrence_id'], digest=sha256(_raw).hexdigest())
        del _raw
    else:
        payload_ref = artifact_reference_from_fields(manifest["payload_ref"])
        from demiflow.execution.contracts.dataflow import shared_binding
        binding = shared_binding(manifest, manifest['occurrence_id'])
        cached = shared_cache.get(binding['owner']) if binding and shared_cache is not None else None
        if cached is not None and (cached[0] != payload_ref or cached[1] != binding):
            raise DataflowError('CORRUPT_ARTIFACT', 'Shared actor program bundle differs between members')
        from ..contracts.dataflow_errors import MAX_MESSAGE_CHARS
        from demiflow.execution.seal.program_pickle import load_payload, load_private_payload
        occurrence = manifest['occurrence_id']
        loaded_identities = {}
        shared_members = None if binding is None else binding['members']

        def load(*, private=False):
            if private and payload_ref.size_bytes > bounds.max_resident_bytes:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Private task program exceeds resident memory',
                                    context={'occurrence_id': occurrence, 'required_bytes': payload_ref.size_bytes,
                                             'available_bytes': bounds.max_resident_bytes})
            try:
                if private:
                    # The original program and manifest still have owners
                    # while its private copy is being reconstructed.
                    remaining = loading_bytes - manifest_bytes - facts.retained_bytes
                    check_window(loading_bytes, deadline, required=manifest_bytes + facts.retained_bytes
                                 + 3 * payload_ref.size_bytes + proof['decode_peak_bytes'])
                    return load_private_payload(store, payload_ref, loading_bytes=remaining, deadline=deadline, proof=proof, source_paths=source_paths,
                        expected_pin=code_identity, occurrence_id=occurrence, shared_members=shared_members, identities_out=loaded_identities)
                return load_payload(read_sealed_chunks(store, payload_ref, media_type=PAYLOAD_MEDIA),
                                    store=store, payload_ref=payload_ref, bounds=bounds, loading_bytes=loading_bytes, deadline=deadline, proof=proof, source_paths=source_paths,
                        expected_pin=code_identity, occurrence_id=occurrence, shared_members=shared_members, identities_out=loaded_identities)
            except DataflowError as exc:
                if exc.code not in {'CORRUPT_ARTIFACT', 'INVALID_CONTRACT', 'UNKNOWN_EFFECT'}:
                    raise
                detail = f'Program {payload_ref.digest} at {occurrence}: {exc}'
                raise DataflowError(exc.code, detail[:MAX_MESSAGE_CHARS], retryable=exc.retryable,
                                    context={'occurrence_id': occurrence, 'payload_digest': payload_ref.digest}) from exc

        if cached is not None and cached[3].get(occurrence) != code_identity:
            raise DataflowError('CODE_MISMATCH', 'Shared payload differs from its original member code pin')
        value = cached[2] if cached is not None else load()
        if kind == 'callable' and not binding:
            from functools import partial
            load_private = partial(load, private=True)
        if binding:
            if type(value) is not tuple or len(value) != len(binding['members']):
                raise DataflowError('CORRUPT_ARTIFACT', 'Invalid shared actor program membership')
            if shared_cache is not None:
                pending_shared = (binding['owner'], (payload_ref, binding, value, cached[3] if cached is not None else loaded_identities))
            value = value[binding['members'].index(manifest['occurrence_id'])]
    check_window(loading_bytes, deadline)
    check_window(loading_bytes, deadline)
    if pending_shared is not None:
        shared_cache[pending_shared[0]] = pending_shared[1]
    return LoadedProgram(kind=kind, value=value, digest=identity(code_identity), load_private=load_private)


def verify_completed_live_program(ref, *, expected_pin, declaration, store, bounds):
    """Check code/source bytes without loading a retired attempt-local value.

    This grants no executable program. The caller must independently recover an
    original final ACKed cut or independently final units before using it to
    finish/read original output. This check cannot authorize more computation.
    Current declarations are inspected, never instantiated or invoked.
    """
    from .business_sources import MAX_SOURCES, source_media
    from demiflow.execution.seal.thread_programs import marker
    manifest = _read_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=PROGRAM_MEDIA)
    if type(manifest) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'completed live program manifest must be an object')
    sealed_material_refs(manifest, media_type=(PROGRAM_MEDIA if manifest.get('schema') == PROGRAM_SCHEMA else LEGACY_PROGRAM_MEDIA), bounds=bounds)
    code = manifest.get('code_identity')
    if (manifest.get('schema') not in (PROGRAM_SCHEMA, LEGACY_PROGRAM_SCHEMA) or 'payload_ref' in manifest
            or declaration is None or manifest.get('occurrence_id') != declaration.occurrence_id
            or manifest.get('thread_attempt') != marker(declaration.occurrence_id, code)
            or identity(code) != identity(expected_pin)):
        raise DataflowError('CORRUPT_ARTIFACT', 'completed live program differs from its sealed code pin')
    kind = _program_kind(declaration)
    if kind != manifest.get('kind') or not _matches_original_program(kind, _program_value(declaration), code):
        raise DataflowError('CODE_MISMATCH', 'completed live program code differs from the sealed pin')
    sources, imports = manifest.get('business_sources', {}), code.get('imports', {})
    if type(sources) is not dict or set(sources) != set(imports) or len(sources) > MAX_SOURCES:
        raise DataflowError('CORRUPT_ARTIFACT', 'completed live program source membership differs')
    for name, fact in imports.items():
        source = artifact_reference_from_fields(sources[name])
        if source.digest != fact['sha256'] or source.size_bytes != fact['bytes']:
            raise DataflowError('CODE_MISMATCH', 'completed live source differs from the sealed pin')
        for _ in read_sealed_chunks(store, source, media_type=source_media(name)):
            pass


# -- D014 -----------------------------------------------------------------
def build_dataflow_identity_bridge(graph: DataflowGraph, *, report_digest: str, bindings):
    if not isinstance(graph, DataflowGraph):
        raise DataflowError("INVALID_CONTRACT", "Identity bridge requires a DataflowGraph")
    if type(report_digest) is not str or not report_digest:
        raise DataflowError("INVALID_CONTRACT", "Identity bridge requires a report digest")
    if type(bindings) is not dict:
        raise DataflowError("INVALID_CONTRACT", "Identity bridge bindings must be a mapping")
    members = (*graph.nodes, *graph.jobs)
    occ_by_id = {n.occurrence_id: n for n in members}
    logical_dag = {"dag_id": graph.dag_id,
                   "nodes": [{"occurrence_id": n.occurrence_id, "logical_node_id": n.semantic_id}
                             for n in members]}
    items, covered = [], set()
    for report_node_id, binding in bindings.items():
        if type(binding) is not dict:
            raise DataflowError("INVALID_CONTRACT", "Identity bridge binding must be a mapping")
        occ = binding.get("occurrence_id")
        if occ not in occ_by_id:
            raise DataflowError("INVALID_CONTRACT",
                                "Identity bridge occurrence is not in the graph; no guessing")
        items.append({"report_node_id": report_node_id,
                      "report_occurrence": binding.get("report_occurrence", report_node_id),
                      "logical_node_id": occ_by_id[occ].semantic_id,
                      "occurrence_id": occ, "mode": binding.get("mode", "execute")})
        covered.add(occ)
    missing = set(occ_by_id) - covered
    if missing:
        raise DataflowError("INVALID_CONTRACT",
                            "Identity bridge must cover every occurrence; unbound: " + ",".join(sorted(missing)))
    try:
        return build_identity_bridge(logical_dag, action_id=graph.action_id,
                                     report_digest=report_digest, bindings=items)
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT", str(exc)) from exc


# -- D017 -----------------------------------------------------------------
def _generate_constants(graph: DataflowGraph) -> dict:
    constants = {}
    for node in graph.nodes:
        config = node.kernel.configuration
        if not isinstance(config, Mapping):
            continue
        generated = {key: secrets.randbelow(2**31) for key in _SEED_KEYS
                     if key in config and config[key] is None}
        if generated:
            constants[node.occurrence_id] = generated
    return constants


def resolve_execution_constants(graph: DataflowGraph, *, action: RunAction, store, bounds: Bounds, policy=None,
                                column_bindings=None) -> ArtifactRef:
    if not isinstance(graph, DataflowGraph):
        raise DataflowError("INVALID_CONTRACT", "resolve_execution_constants requires a DataflowGraph")
    if not isinstance(action, RunAction):
        raise DataflowError("INVALID_CONTRACT", "Run constants require a driver RunAction")
    if graph.action_id != action.action_id:
        raise DataflowError("INVALID_CONTRACT", "Constants graph belongs to a different action")
    journal = action.context.journal
    key = action.action_id + _CONSTANTS_KEY
    existing = journal.source_binding(key)
    if existing is not None:
        # Recovery reads the original constants; never re-generate seed=None.
        ref = artifact_reference_from_fields(existing)
        _verify_constants_graph(read_execution_constants(ref, store=store, bounds=bounds), graph)
        return ref
    constants = _generate_constants(graph)
    nodes = {node.occurrence_id: node for node in (*graph.nodes, *graph.jobs)}
    for bindings in (column_bindings if column_bindings is not None else {},
                     service_constants(graph, policy=policy)):
        if not isinstance(bindings, Mapping):
            raise DataflowError("INVALID_CONTRACT", "Constant bindings must map original graph occurrences")
        for occurrence, binding in bindings.items():
            if occurrence not in nodes or not isinstance(binding, Mapping):
                raise DataflowError("INVALID_CONTRACT", "Constant binding is absent from the original graph")
            values = constants.setdefault(occurrence, {})
            for name, value in binding.items():
                if type(name) is not str or name in _SEED_KEYS or name in values:
                    raise DataflowError("INVALID_CONTRACT", "Constant binding conflicts with an original field")
                values[name] = value
    maximum = min(bounds.max_control_bytes, bounds.max_state_bytes, action.context.limits["max_state_bytes"])
    raw = document({"schema": CONSTANTS_SCHEMA, "action_id": action.action_id,
                    "dag_id": graph.dag_id, "constants": constants},
                   maximum)
    ref = store.put(iter([raw]), max_bytes=maximum,
                    media_type=CONSTANTS_MEDIA)
    journal.bind_source(action.context.fence, key, artifact_reference_fields(ref))
    return ref


# -- D012 -----------------------------------------------------------------
def seal_dataflow(action: RunAction, graph: DataflowGraph, physical: PhysicalDataflow,
                  *, store, identity_bridge=None, observation_labels=None) -> SealedExecution:
    if not isinstance(action, RunAction):
        raise DataflowError("INVALID_CONTRACT", "seal_dataflow requires a driver RunAction")
    if not isinstance(graph, DataflowGraph) or not isinstance(physical, PhysicalDataflow):
        raise DataflowError("INVALID_CONTRACT", "seal_dataflow requires a graph and physical plan")
    if graph.action_id != action.action_id:
        raise DataflowError("INVALID_CONTRACT", "Graph action differs from the sealing action")
    if graph.dag_id != physical.dag_id:
        raise DataflowError("INVALID_CONTRACT", "Graph and physical dag id differ")
    bounds = physical.bounds
    context = action.context
    existing = context.journal.source_binding(action.action_id + _SEAL_KEY)
    if existing is not None:
        _validate_seal_marker(existing)
    programs, code_pin = [], {}
    for node in (*graph.nodes, *graph.jobs):
        if node.program_ref is None:
            if node in graph.jobs or not _builtin_node(node):
                raise DataflowError("INVALID_CONTRACT",
                                    "Executable node lacks a real program artifact: " + node.occurrence_id)
            continue
        if not store.inspect(node.program_ref):
            raise DataflowError("CORRUPT_ARTIFACT", "Sealed program artifact is absent")
        manifest = _read_json(store, node.program_ref, max_bytes=bounds.max_control_bytes,
                              media_type=PROGRAM_MEDIA)
        sealed_material_refs(manifest, media_type=(PROGRAM_MEDIA if manifest.get('schema') == PROGRAM_SCHEMA else LEGACY_PROGRAM_MEDIA), bounds=bounds)
        _verify_node_program_manifest(node, manifest)
        programs.append(node.program_ref)
        code_pin[node.occurrence_id] = manifest["code_identity"]
    graph_raw = encode_wire(graph, type_name="DataflowGraph", bounds=bounds)
    physical_raw = encode_wire(physical, type_name="PhysicalDataflow", bounds=bounds)
    logical_ref = store.put(iter([graph_raw]), max_bytes=bounds.max_control_bytes, media_type=GRAPH_MEDIA)
    physical_ref = store.put(iter([physical_raw]), max_bytes=bounds.max_control_bytes, media_type=PHYSICAL_MEDIA)
    code_pin_raw = document({"schema": CODE_PIN_SCHEMA, "action_id": action.action_id,
                             "platform_revision": context.journal.recovery_identity()["platform_revision"],
                             "programs": code_pin}, bounds.max_control_bytes)
    code_pin_ref = store.put(iter([code_pin_raw]), max_bytes=bounds.max_control_bytes, media_type=CODE_PIN_MEDIA)
    bridge = identity_bridge
    if bridge is None:
        bridge = {"schema": "demiflow.identity_bridge_unavailable.v3",
                  "action_id": action.action_id, "dag_id": graph.dag_id, "plan_id": physical.plan_id,
                  "available": False, "reason": "checked_report_binding_missing"}
    else:
        if (type(bridge) is not dict or bridge.get("action_id") != action.action_id
                or bridge.get("dag_id") != graph.dag_id):
            raise DataflowError("INVALID_CONTRACT", "report bridge differs from executed graph")
        # Check the original graph membership before publishing the immutable
        # report sidecar too; a bad bridge must not poison a later valid seal.
        sealed_material_refs(bridge, media_type=BRIDGE_MEDIA, bounds=bounds)
        _verify_history_bridge(bridge, graph, {'plan_id': physical.plan_id})
        from demiflow.execution.seal.identity_bridge import seal_identity_bridge
        seal_identity_bridge(context, action, bridge)
    bridge_raw = document(bridge, bounds.max_control_bytes)
    identity_bridge_ref = store.put(iter([bridge_raw]), max_bytes=bounds.max_control_bytes, media_type=BRIDGE_MEDIA)
    source_refs = tuple(s.manifest_ref for s in physical.sources if s.manifest_ref is not None)
    constants_ref = physical.constants_ref
    facts = {"schema": SEAL_SCHEMA, "run_id": context.ref.run_id, "action_id": action.action_id,
             "dag_id": graph.dag_id, "plan_id": physical.plan_id,
             "plan_revision": physical.plan_revision,
             "logical_ref": artifact_reference_fields(logical_ref), "physical_ref": artifact_reference_fields(physical_ref),
             "programs": [artifact_reference_fields(r) for r in programs],
             "code_pin_ref": artifact_reference_fields(code_pin_ref),
             "identity_bridge_ref": artifact_reference_fields(identity_bridge_ref),
             "source_refs": [artifact_reference_fields(r) for r in source_refs],
             "constants_ref": artifact_reference_fields(constants_ref),
             "graph_digest": compute_graph_digest(graph),
             "physical_digest": compute_physical_digest(physical)}
    if graph.jobs:
        facts["schema"] = TRAINING_SEAL_SCHEMA
        facts["fit_occurrences"] = [job.occurrence_id for job in graph.jobs]
    original = existing
    if observation_labels is not None:
        labels = dict(observation_labels)
        if (not set(labels) <= {n.occurrence_id for n in graph.nodes}
                or any(type(v) is not str or not v for v in labels.values())
                or len(set(labels.values())) != len(labels)):
            raise DataflowError('INVALID_CONTRACT', 'observation labels must uniquely name graph occurrences')
        document(labels, bounds.max_control_bytes)
        facts['observation_labels'] = labels
    elif original is not None and 'observation_labels' in original:
        facts['observation_labels'] = original['observation_labels']
    if original is None:
        # Match the existing artifact/workbench epoch-millisecond contract.
        # This is journal metadata, never part of graph/plan/artifact identity.
        facts["sealed_at"] = time_ns() // 1_000_000
    elif type(original) is dict and "sealed_at" in original:
        facts["sealed_at"] = original["sealed_at"]
    # Older v3 seals omitted the timestamp. Re-sealing must preserve that exact
    # fact rather than inventing a time or rewriting immutable history.
    _validate_seal_marker(facts)
    sealed = SealedExecution(logical_ref=logical_ref, physical_ref=physical_ref,
        programs=tuple(programs), code_pin_ref=code_pin_ref,
        identity_bridge_ref=identity_bridge_ref, source_refs=source_refs,
        constants_ref=constants_ref)
    _verify_sealed_membership(sealed, action.action_id, graph, physical, store, bounds)
    # The immutable journal fact is written last: a failed seal never starts a worker,
    # and a differing re-seal of the same action is refused by the native binding.
    try:
        context.journal.bind_source(context.fence, action.action_id + _SEAL_KEY, facts)
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT", "Action already sealed with a different plan: " + str(exc)) from exc
    return sealed


# -- D013 -----------------------------------------------------------------
def _validate_load_purpose(purpose):
    if type(purpose) is not str or purpose not in ('execute', 'confirmed_results'):
        raise DataflowError('INVALID_CONTRACT', 'Plan load purpose must be execute or confirmed_results')


def load_dataflow(directory: Path, action_id: str, *, store, bounds: Bounds, _reader=None,
                  _max_carrier_bytes=None, _deadline=None, _read_budget=None, purpose='execute'):
    """Authenticate the original plan and validate it for the declared purpose.

    confirmed_results keeps all seal/member/read-budget checks but asks the
    compiler only for structural authentication. It never loads business code
    or supplies missing historical resource/version facts. Starting work always
    requires the separate strict execute checks and original runtime authority.
    """
    _validate_load_purpose(purpose)
    identifier(action_id)
    if _max_carrier_bytes is not None and (type(_max_carrier_bytes) is not int or _max_carrier_bytes <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Invalid carrier read budget')
    def check_read():
        import time
        import math
        if _deadline is not None and (type(_deadline) not in (int, float) or not math.isfinite(_deadline) or time.monotonic() >= _deadline):
            raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded or invalid')
        check = getattr(_reader, 'check_read', None)
        if check is not None:
            check()
    check_read()
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    journal = _ReadonlyJournal(directory, deadline=_deadline) if _reader is None else _reader
    _reader = journal
    original_store = store

    def read_fact(method, *args):
        check_read()
        if _read_budget is None:
            result = method(*args)
        else:
            result = method(*args, bounds=_read_budget.remaining_bounds())
            _read_budget.retain(result)
        check_read()
        return result

    class CheckedStore:
        # Carry the one caller's read scope through constants, pins and every
        # membership check, including reads initiated by nested helpers.
        def read(self, ref, *, max_bytes):
            check_read()
            if _max_carrier_bytes is not None:
                max_bytes = min(max_bytes, _max_carrier_bytes)
            chunks = iter(original_store.read(ref, max_bytes=max_bytes))
            try:
                while True:
                    check_read()
                    try:
                        chunk = next(chunks)
                    except StopIteration:
                        check_read()
                        return
                    check_read()
                    yield chunk
                    del chunk
            finally:
                close = getattr(chunks, 'close', None)
                if close is not None:
                    close()

        def inspect(self, ref, *, deadline=None):
            check_read()
            if deadline is not None and _deadline is not None and deadline != _deadline:
                raise DataflowError("INVALID_CONTRACT", "Nested seal inspection changed the original deadline")
            if _max_carrier_bytes is not None and ref.size_bytes > _max_carrier_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Sealed carrier exceeds read budget')
            cutoff = _deadline if _deadline is not None else deadline
            result = (original_store.inspect(ref) if cutoff is None else
                      original_store.inspect(ref, deadline=cutoff))
            check_read()
            return result

    store = CheckedStore()
    if not journal.path.is_file():
        raise DataflowError("INCOMPATIBLE_HISTORY", "Run journal is absent")
    facts = read_fact(journal.source_binding, action_id + _SEAL_KEY)
    if facts is None:
        native = read_fact(journal.source_binding, action_id + "-sealed-plan")
        if native is None:
            raise DataflowError("INCOMPATIBLE_HISTORY",
                               "action has no sealed plan facts (pre-seal run); cannot bind a historical execution")
        # This entry returns the typed dataflow bundle. Earlier sealed-plan
        # schemas keep their original read-only projection entry; neither
        # reader grants execution authority or upgrades historical records.
        schema = native.get('schema') if type(native) is dict else None
        raise DataflowError("INCOMPATIBLE_HISTORY",
                            "Historical action schema " + str(schema)
                            + " is not a v3 sealed dataflow")
    if _read_budget is None:
        _validate_seal_marker(facts)
    else:
        _read_budget.validate(_validate_seal_marker, facts)
    run_identity = read_fact(journal.recovery_identity)
    if type(run_identity) is not dict or facts['run_id'] != run_identity.get('run_id'):
        raise DataflowError('CORRUPT_ARTIFACT', 'Sealed run differs from its original journal')
    if _max_carrier_bytes is not None:
        references = [facts[key] for key in ('logical_ref','physical_ref','code_pin_ref','identity_bridge_ref','constants_ref')]
        references.extend(facts['programs']); references.extend(facts['source_refs'])
        for raw_ref in references:
            check_read()
            if artifact_reference_from_fields(raw_ref).size_bytes > _max_carrier_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Historical carrier exceeds read budget')
    if facts.get("action_id") != action_id:
        raise DataflowError("INVALID_CONTRACT", "Sealed action differs from the requested action")
    logical_ref = artifact_reference_from_fields(facts["logical_ref"])
    physical_ref = artifact_reference_from_fields(facts["physical_ref"])
    if _read_budget is None:
        graph = decode_wire(_read_bytes(store, logical_ref, max_bytes=bounds.max_control_bytes,
                                        media_type=GRAPH_MEDIA),
                            type_name="DataflowGraph", bounds=bounds)
        check_read()
        physical = decode_wire(_read_bytes(store, physical_ref, max_bytes=bounds.max_control_bytes,
                                           media_type=PHYSICAL_MEDIA),
                               type_name="PhysicalDataflow", bounds=bounds)
    else:
        graph = _read_budget.read_wire(store, logical_ref, media_type=GRAPH_MEDIA,
                                       type_name='DataflowGraph')
        _read_budget.retain(graph)
        physical = _read_budget.read_wire(store, physical_ref, media_type=PHYSICAL_MEDIA,
                                          type_name='PhysicalDataflow')
        _read_budget.retain(physical)
        # Digest and membership validation create transient projections while
        # both original decoded plans and journal facts are still retained.
        _read_budget.check(4 * _read_budget.measure((graph, physical)))
    verify_fit_membership(facts, graph)
    if compute_graph_digest(graph) != facts["graph_digest"]:
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed graph digest differs")
    if compute_physical_digest(physical) != facts["physical_digest"]:
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed physical digest differs")
    if graph.action_id != action_id or graph.dag_id != facts["dag_id"]:
        raise DataflowError("INVALID_CONTRACT", "Sealed graph identity differs")
    if physical.plan_id != facts["plan_id"] or physical.dag_id != facts["dag_id"]:
        raise DataflowError("INVALID_CONTRACT", "Sealed physical identity differs")
    if physical.plan_revision != facts['plan_revision']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Sealed physical revision differs from its journal')
    programs = tuple(artifact_reference_from_fields(r) for r in facts["programs"])
    code_pin_ref = artifact_reference_from_fields(facts["code_pin_ref"])
    identity_bridge_ref = artifact_reference_from_fields(facts["identity_bridge_ref"])
    source_refs = tuple(artifact_reference_from_fields(r) for r in facts["source_refs"])
    constants_ref = artifact_reference_from_fields(facts["constants_ref"])
    for ref in (*programs, code_pin_ref, identity_bridge_ref, *source_refs, constants_ref):
        check_read()
        if not store.inspect(ref):
            raise DataflowError("CORRUPT_ARTIFACT", "Sealed artifact is missing; partial seal is not loadable")
        check_read()
    sealed = SealedExecution(logical_ref=logical_ref, physical_ref=physical_ref,
                             programs=programs, code_pin_ref=code_pin_ref,
                             identity_bridge_ref=identity_bridge_ref, source_refs=source_refs,
                             constants_ref=constants_ref)
    check_read()
    if _read_budget is not None:
        _read_budget.retain(sealed)
    _verify_sealed_membership(sealed, action_id, graph, physical, store, bounds,
                              _read_budget=_read_budget)
    check_read()
    from demiflow.planning.dataflow_place import validate_physical_dataflow
    if _read_budget is None:
        validate_physical_dataflow(graph, physical, purpose=purpose)
    else:
        _read_budget.validate(validate_physical_dataflow, graph, physical, purpose=purpose)
    check_read()
    return graph, physical, sealed


def read_sealed_projection(directory: Path, action_id: str, *, store, bounds: Bounds,
                           _reader=None, _max_carrier_bytes=None, _deadline=None,
                           _read_budget=None) -> Mapping[str, object]:
    """Read authenticated historical materials without loading executable code."""
    from types import MappingProxyType
    from time import monotonic
    from math import isfinite
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    from demiflow.execution.contracts.dataflow import _freeze_json
    from demiflow.execution.contracts.dataflow_codec import (
        decode_physical_history_projection, _no_duplicate_keys, _reject_constant, _scan_depth)

    identifier(action_id)
    maximum = bounds.max_control_bytes
    if _max_carrier_bytes is not None:
        if type(_max_carrier_bytes) is not int or _max_carrier_bytes <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Invalid historical carrier budget')
        maximum = min(maximum, _max_carrier_bytes)
    read_bounds = replace(bounds, max_control_bytes=maximum)
    journal = _ReadonlyJournal(directory, deadline=_deadline) if _reader is None else _reader

    def check_read():
        if _read_budget is not None:
            _read_budget.check()
        if _deadline is not None and (type(_deadline) not in (int, float)
                or not isfinite(_deadline) or monotonic() >= _deadline):
            raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded or invalid')
        check = getattr(journal, 'check_read', None)
        if check is not None:
            check()

    def read(ref, media):
        check_read()
        if _read_budget is not None:
            return _read_budget.read_bytes(store, ref, media_type=media, max_bytes=maximum)
        # Keep the original verified reader and check the deadline between its
        # bounded chunks. Closing on failure also closes its real file lease.
        chunks = read_sealed_chunks(store, ref, max_bytes=maximum, media_type=media)
        try:
            parts = []
            for chunk in chunks:
                check_read()
                parts.append(chunk)
            check_read()
            return b''.join(parts)
        finally:
            chunks.close()

    def read_json(ref, media):
        if _read_budget is not None:
            return _read_budget.read_json(store, ref, media_type=media, max_bytes=maximum)
        raw = read(ref, media)
        try:
            return json.loads(raw, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
        except (ValueError, UnicodeError) as exc:
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid sealed history JSON') from exc

    def read_fact(method, *args):
        check_read()
        result = (method(*args) if _read_budget is None else
                  method(*args, bounds=_read_budget.remaining_bounds()))
        check_read()
        return result

    facts = read_fact(journal.source_binding, action_id + _SEAL_KEY)
    _validate_seal_marker(facts)
    original_identity = read_fact(journal.recovery_identity)
    if _read_budget is not None:
        _read_budget.retain((facts, original_identity))
    if (not isinstance(original_identity, Mapping) or facts['run_id'] != original_identity.get('run_id')
            or facts['action_id'] != action_id):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical seal run/action identity differs')
    refs = {}
    for name in ('logical_ref', 'physical_ref', 'code_pin_ref', 'identity_bridge_ref', 'constants_ref'):
        refs[name] = artifact_reference_from_fields(facts[name])
    for name in ('programs', 'source_refs'):
        if type(facts[name]) is not list or len(facts[name]) > bounds.max_nodes:
            raise DataflowError('CORRUPT_ARTIFACT', 'Historical reference members exceed their bound')
        refs[name] = tuple(artifact_reference_from_fields(item) for item in facts[name])
    sealed = SealedExecution(**refs)
    if _read_budget is not None:
        _read_budget.retain((sealed, refs))
    for ref in (refs['logical_ref'], refs['physical_ref'], refs['code_pin_ref'],
                refs['identity_bridge_ref'], refs['constants_ref'], *refs['programs'], *refs['source_refs']):
        if ref.size_bytes > maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Historical carrier exceeds read budget')
    graph = (decode_wire(read(sealed.logical_ref, GRAPH_MEDIA), type_name='DataflowGraph', bounds=read_bounds)
        if _read_budget is None else _read_budget.read_wire(store, sealed.logical_ref,
            media_type=GRAPH_MEDIA, type_name='DataflowGraph'))
    if _read_budget is not None:
        _read_budget.retain(graph)
    raw = read(sealed.physical_ref, PHYSICAL_MEDIA)
    # Inspect only the closed outer version. Each branch validates all fields.
    _scan_depth(raw, read_bounds.max_depth)
    if _read_budget is not None:
        from demiflow.execution.contracts.record_codec import raw_workspace
        hooks = 72 * raw.count(b':') + 64 * raw.count(b'{')
        _read_budget.check(len(raw) + raw_workspace(raw, typed=False) + hooks)
    try:
        frame = json.loads(raw, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
        wire_schema = frame.get('schema') if type(frame) is dict else None
    except (ValueError, UnicodeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid physical carrier') from exc
    del frame
    physical_bounds = read_bounds if _read_budget is None else _read_budget.remaining_bounds()
    if wire_schema in ('demiflow.runtime_wire.v3', 'demiflow.runtime_wire.v4'):
        physical = decode_physical_history_projection(raw, bounds=physical_bounds)
    else:
        value = decode_wire(raw, type_name='PhysicalDataflow', bounds=physical_bounds)
        if _read_budget is not None:
            _read_budget.check(len(raw) + 4 * _read_budget.measure(value))
        physical = MappingProxyType(dict(schema=value.schema, dag_id=value.dag_id, plan_id=value.plan_id,
            plan_revision=value.plan_revision, bounds=value.bounds, constants_ref=value.constants_ref,
            source_refs=tuple(s.manifest_ref for s in value.sources if s.manifest_ref is not None),
            physical_digest=compute_physical_digest(value)))
        if _read_budget is not None:
            _read_budget.check(len(raw) + _read_budget.measure(value) + _read_budget.measure(physical))
        del value
    del raw
    if _read_budget is not None:
        _read_budget.retain(physical)
        _read_budget.check(4 * _read_budget.measure((graph, physical)))
    verify_fit_membership(facts, graph)
    if (compute_graph_digest(graph) != graph.dag_id or graph.dag_id != facts['graph_digest']
            or graph.dag_id != facts['dag_id'] or graph.action_id != action_id
            or physical['dag_id'] != graph.dag_id or physical['plan_id'] != facts['plan_id']
            or physical['physical_digest'] != physical['plan_id']
            or physical['physical_digest'] != facts['physical_digest']
            or type(facts['plan_revision']) is not int or physical['plan_revision'] != facts['plan_revision']):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical seal differs from its original graph/physical identity')
    members = tuple(n.program_ref for n in (*graph.nodes, *graph.jobs) if n.program_ref is not None)
    if (members != sealed.programs or physical['source_refs'] != sealed.source_refs
            or physical['constants_ref'] != sealed.constants_ref
            or any(job.program_ref is None for job in graph.jobs)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical seal artifact membership differs')
    pin = read_json(sealed.code_pin_ref, CODE_PIN_MEDIA)
    if _read_budget is not None:
        _read_budget.retain(pin)
    expected = {n.occurrence_id for n in (*graph.nodes, *graph.jobs) if n.program_ref is not None}
    if (type(pin) is not dict or set(pin) != {'schema', 'action_id', 'platform_revision', 'programs'}
            or pin['schema'] != CODE_PIN_SCHEMA or pin['action_id'] != action_id
            or type(pin['programs']) is not dict or set(pin['programs']) != expected):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical code-pin membership differs')
    bridge = read_json(sealed.identity_bridge_ref, BRIDGE_MEDIA)
    if _read_budget is not None:
        _read_budget.retain(bridge)
    _verify_history_bridge(bridge, graph, physical)
    for ref in (*sealed.programs, *sealed.source_refs, sealed.constants_ref):
        check_read()
        if not store.inspect(ref, deadline=_deadline):
            raise DataflowError('CORRUPT_ARTIFACT', 'Historical sealed material is absent')
    if (read_fact(journal.source_binding, action_id + _SEAL_KEY) != facts
            or read_fact(journal.recovery_identity) != original_identity):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical identity changed during read')
    check_read()
    return MappingProxyType(dict(facts=_freeze_json(facts, 'Historical seal'), graph=graph, physical=physical, sealed=sealed))


def _verify_history_bridge(bridge, graph, physical):
    if (type(bridge) is not dict or bridge.get('action_id') != graph.action_id
            or bridge.get('dag_id') != graph.dag_id):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical bridge identity differs')
    if bridge.get('schema') == 'demiflow.identity_bridge_unavailable.v3':
        if (set(bridge) != {'schema', 'action_id', 'dag_id', 'plan_id', 'available', 'reason'}
                or bridge['plan_id'] != physical['plan_id'] or bridge['available'] is not False
                or bridge['reason'] != 'checked_report_binding_missing'):
            raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original unavailable bridge')
        return
    if (bridge.get('schema') != 'demiflow.identity_bridge.v1'
            or set(bridge) != {'schema', 'action_id', 'dag_id', 'report_digest', 'entries'}
            or type(bridge['entries']) is not list):
        raise DataflowError('CORRUPT_ARTIFACT', 'Invalid original identity bridge')
    dag = dict(dag_id=graph.dag_id, nodes=[dict(occurrence_id=node.occurrence_id,
               logical_node_id=node.semantic_id) for node in (*graph.nodes, *graph.jobs)])
    try:
        build_identity_bridge(dag, action_id=graph.action_id, report_digest=bridge['report_digest'],
                              bindings=bridge['entries'])
    except (RecoveryContractError, KeyError, TypeError) as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical bridge membership differs') from exc


def load_sealed_dataflow(sealed: SealedExecution, *, action_id: str, store, bounds: Bounds, deadline=None):
    """Read the driver's sealed refs without opening its journal on a worker.

    The assignment is the authenticated root. Content hashes, semantic IDs,
    program membership and the code-pin manifest must all agree before loading
    any user pickle. Files merely present in a worker cache confer no authority.
    """
    identifier(action_id)
    if not isinstance(sealed, SealedExecution):
        raise DataflowError("INVALID_CONTRACT", "Expected a sealed execution")
    from .read_budget import SealReadBudget
    budget = SealReadBudget(bounds, deadline=deadline)
    graph = budget.read_wire(store, sealed.logical_ref, media_type=GRAPH_MEDIA, type_name='DataflowGraph')
    with budget.holding(graph):
        physical = budget.read_wire(store, sealed.physical_ref, media_type=PHYSICAL_MEDIA, type_name='PhysicalDataflow')
        with budget.holding(physical):
            pin = _verify_sealed_membership(sealed, action_id, graph, physical, store, bounds, _read_budget=budget)
    budget.check()
    return graph, physical, pin


def verify_fit_membership(marker, graph):
    if marker["schema"] == SEAL_SCHEMA:
        if getattr(graph, "jobs", ()):
            raise DataflowError("CORRUPT_ARTIFACT", "training graph cannot be bound by a row-only seal")
        return
    if marker.get("fit_occurrences") != [job.occurrence_id for job in graph.jobs]:
        raise DataflowError("CORRUPT_ARTIFACT", "seal marker differs from original fit occurrences")


def _verify_sealed_membership(sealed, action_id, graph, physical, store, bounds, *, _read_budget=None):
    if graph.action_id != action_id:
        raise DataflowError("CODE_MISMATCH", "Sealed action differs from assignment")
    if graph.dag_id != compute_graph_digest(graph):
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed graph identity differs")
    if physical.dag_id != graph.dag_id or physical.plan_id != compute_physical_digest(physical):
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed physical identity differs")
    if any(node.program_ref is None and (node in graph.jobs or not _builtin_node(node))
           for node in (*graph.nodes, *graph.jobs)):
        raise DataflowError('CODE_MISMATCH', 'Executable occurrence lacks its sealed program')
    programs = tuple(node.program_ref for node in (*graph.nodes, *graph.jobs) if node.program_ref is not None)
    if programs != sealed.programs or physical.constants_ref != sealed.constants_ref:
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed program/constants membership differs")
    from contextlib import nullcontext

    def read_json(ref, media, *, max_bytes=None):
        if media == PROGRAM_MEDIA and ref.media_type == LEGACY_PROGRAM_MEDIA:
            media = LEGACY_PROGRAM_MEDIA
        maximum = bounds.max_control_bytes if max_bytes is None else min(bounds.max_control_bytes, max_bytes)
        if _read_budget is None:
            return _read_json(store, ref, max_bytes=maximum, media_type=media)
        return _read_budget.read_json(store, ref, max_bytes=maximum, media_type=media)

    def holding(value):
        return nullcontext() if _read_budget is None else _read_budget.holding(value)

    def validate(callback, *args, **kwargs):
        if _read_budget is None:
            return callback(*args, **kwargs)
        return _read_budget.validate(callback, *args, **kwargs)

    constants = read_json(sealed.constants_ref, CONSTANTS_MEDIA, max_bytes=bounds.max_state_bytes)
    with holding(constants):
        validate(_validate_execution_constants, constants)
        validate(_verify_constants_graph, constants, graph)
    del constants
    if tuple(s.manifest_ref for s in physical.sources if s.manifest_ref is not None) != sealed.source_refs:
        raise DataflowError("CORRUPT_ARTIFACT", "Sealed source membership differs")
    pin = read_json(sealed.code_pin_ref, CODE_PIN_MEDIA)
    with holding(pin):
        validate(sealed_material_refs, pin, media_type=CODE_PIN_MEDIA, bounds=bounds)
        expected = {node.occurrence_id for node in (*graph.nodes, *graph.jobs) if node.program_ref is not None}
        with holding(expected):
            if (pin.get("schema") != CODE_PIN_SCHEMA or pin.get("action_id") != action_id
                    or type(pin.get("programs")) is not dict or set(pin["programs"]) != expected):
                raise DataflowError("CODE_MISMATCH", "Code-pin manifest membership differs")
        del expected
        for node in (*graph.nodes, *graph.jobs):
            if node.program_ref is None:
                continue
            manifest = read_json(node.program_ref, PROGRAM_MEDIA)
            with holding(manifest):
                validate(sealed_material_refs, manifest, media_type=node.program_ref.media_type, bounds=bounds)
                validate(_verify_node_program_manifest, node, manifest,
                         expected_pin=pin['programs'][node.occurrence_id])
                if graph.program_loads is not None:
                    from .loading import facts_from_manifest
                    actual = facts_from_manifest(node.program_ref, manifest, bounds=bounds)
                    if actual != graph.program_loads[node.occurrence_id]:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Graph and manifest loading proof differ')
            del manifest
        bridge = read_json(sealed.identity_bridge_ref, BRIDGE_MEDIA)
        with holding(bridge):
            validate(sealed_material_refs, bridge, media_type=BRIDGE_MEDIA, bounds=bounds)
            validate(_verify_history_bridge, bridge, graph, {'plan_id': physical.plan_id})
        del bridge
        for ref in (*programs, *sealed.source_refs, sealed.constants_ref):
            if _read_budget is not None:
                _read_budget.check()
            if not store.inspect(ref, **({} if _read_budget is None else {"deadline": _read_budget.deadline})):
                raise DataflowError("CORRUPT_ARTIFACT", "Sealed artifact is absent")
    return pin


def verify_action_programs(action, graph, physical, sealed, *, store, bounds, loading_bytes, deadline):
    """Verify programs from the journal-authenticated plan. Defer attempt-only code to final ACK proof."""
    from .program_codec import check_window
    from .read_budget import SealReadBudget
    check_window(loading_bytes, deadline)
    read_budget = SealReadBudget(replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, loading_bytes)), deadline=deadline)
    pin = _verify_sealed_membership(sealed, action.action_id, graph, physical, store, bounds, _read_budget=read_budget)
    if action.record['result'] is None:
        from demiflow.execution.contracts.operator_execution import require_execution_contract
        require_execution_contract(graph)
    pending = []
    missing_import = None
    for node in (*graph.nodes, *graph.jobs):
        if node.program_ref is None:
            continue
        expected = pin["programs"][node.occurrence_id]
        live_binding = None
        if node not in graph.jobs and node.kernel.configuration.get("thread_attempt"):
            if action.replaying:
                pending.append((node, expected))
                continue
            from demiflow.execution.seal.thread_programs import owner
            live_binding = owner(action)
        if node not in graph.jobs:
            from demiflow.execution.operator_bindings.deployment import prepare_program_declarations
            prepare_program_declarations(node.kernel)
        program = verify_dataflow_program(node.program_ref, expected_pin=expected, store=store,
                                          bounds=bounds, loading_bytes=loading_bytes, deadline=deadline, live_binding=live_binding)
        if missing_import is None and expected.get('import_policy') != PROJECT_IMPORTS:
            from .business_sources import HISTORY_IMPORTS, business_sources
            # The historical pin above still authenticates the original record.
            # Only continuing computation requires proof for its local imports.
            try:
                sources = business_sources(program.kind, program.value, discovery=HISTORY_IMPORTS)
                missing_import = next((name for name in sources if name not in expected.get('imports', {})), None)
            except (RecoveryContractError, DataflowError, OSError) as exc:
                missing_import = str(exc)
        del program
        check_window(loading_bytes, deadline)
    return pending, missing_import


def validate_graph_replay(action, declaration, credit):
    """Verify original routing and admitted credit before creating any graph workers."""
    if action.context.journal.source_binding(action.action_id + _SEAL_KEY) is None:
        return
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    bundle = load_execution_plan(action.context.directory, action.action_id)
    graph, physical = bundle['graph'], bundle['physical']
    originals = [node.kernel.configuration['arguments'].get('graph') for node in graph.nodes if node.occurrence_id in graph.terminals]
    if [thaw_json(value) for value in originals] != [declaration]:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'graph declaration differs from the sealed routing')
    routers = [node.occurrence_id for node in graph.nodes if 'graph_route' in node.kernel.configuration]
    if len(routers) != 1:
        raise DataflowError('INVALID_CONTRACT', 'Sealed graph requires one routing occurrence')
    router = routers[0]
    selected = {edge.edge_id for edge in graph.edges if edge.producer == router or edge.consumer == router}
    if not selected or not selected <= {exchange.edge_id for exchange in physical.exchanges}:
        raise DataflowError('INVALID_CONTRACT', 'Sealed graph routing membership is incomplete')
    for exchange in physical.exchanges:
        if exchange.edge_id in selected and (exchange.credit_rows > credit['rows'] or exchange.credit_bytes > credit['bytes']):
            raise DataflowError('BUDGET_EXCEEDED', 'sealed graph credit exceeds the current admitted grant')


def load_native_execution(run, action_id, *, execution_id):
    """Read one published v2 placement, using only its immutable F1 and bindings."""
    from demiflow.execution.contracts.errors import PlanContractError
    from demiflow.execution.seal.plan_interpreter import interpret_physical_plan
    from demiflow.execution.seal.sealed_plans import load_execution_bindings, load_sealed_plan

    sealed = load_sealed_plan(run.directory, action_id, version='v2')
    bindings = load_execution_bindings(run.directory, action_id, sealed_plan=sealed)
    layout = interpret_physical_plan(sealed["logical_dag"], sealed["physical_plan"],
                                     bindings=bindings,
                                     manifest_ref=sealed["facts"]["artifact_manifest_ref"])
    matches = [entry for entry in layout.executions if entry.execution_id == execution_id]
    if len(matches) != 1:
        raise PlanContractError("invalid_contract", "execution_id is absent or ambiguous in the sealed layout")
    return layout, matches[0]


def read_execution_constants(ref: "ArtifactRef", *, store: RunArtifactStore, bounds: Bounds, loading_bytes=None, deadline=None) -> dict:
    from .read_budget import SealReadBudget
    if loading_bytes is not None:
        from .program_codec import check_window
        check_window(loading_bytes, deadline)
        bounds = replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, loading_bytes))
    budget = SealReadBudget(bounds, deadline=deadline)
    value = budget.read_json(store, ref, max_bytes=min(bounds.max_control_bytes, bounds.max_state_bytes),
                            media_type=CONSTANTS_MEDIA)
    with budget.holding(value):
        budget.validate(_validate_execution_constants, value)
    budget.check()
    return value


def _validate_execution_constants(value):
    """The original constants parser, shared by loading and material traversal."""
    if (type(value) is not dict or set(value) != {"schema", "action_id", "dag_id", "constants"}
            or value["schema"] != CONSTANTS_SCHEMA or type(value["constants"]) is not dict
            or any(type(fields) is not dict for fields in value["constants"].values())):
        raise DataflowError("INVALID_CONTRACT", "Invalid sealed runtime constants")
    from demiflow.execution.contracts.dataflow import _ident, _sha256
    _ident(value["action_id"], "constants action")
    _sha256(value["dag_id"], "constants graph")
    for occurrence in value["constants"]:
        _sha256(occurrence, "constants occurrence")


def _verify_constants_graph(value, graph):
    if (value["action_id"] != graph.action_id or value["dag_id"] != graph.dag_id
            or not set(value["constants"]) <= {node.occurrence_id for node in (*graph.nodes, *graph.jobs)}):
        raise DataflowError("CORRUPT_ARTIFACT", "Constants differ from their original graph identity or membership")

class _VerifiedPrograms(dict):
    """Programs and policy returned from the same authenticated sealed plan."""
    native_limits = None

def load_worker_programs(assignment: WorkerAssignment, *, store: RunArtifactStore, bounds: Bounds, loading_bytes, deadline, cache=None) -> dict[str, LoadedProgram]:
    """Load only sealed assignment members within the original fixed window.

    The caller first authenticates the physical binding/grant and retains
    loading_bytes until the programs and private copies have really exited.
    The same absolute deadline applies to all reads and reconstruction.
    """
    from .program_codec import check_window
    check_window(loading_bytes, deadline)
    # The codec owner authenticates the current assignment version and its
    # typed domain fields. Do not freeze a second version allow-list here:
    # future closed formats must still prove the same sealed domain equality.
    from demiflow.execution.contracts.dataflow_codec import validate_dataflow_record
    validate_dataflow_record(assignment, type_name='WorkerAssignment', bounds=bounds)
    graph, physical, pin = load_sealed_dataflow(assignment.sealed,
        action_id=assignment.action_id, store=store, bounds=bounds, deadline=deadline)
    if physical.native_call_schema is not None or assignment.native_call_schema is not None:
        from demiflow.execution.contracts.dataflow_kinds import require_native_work_identity
        require_native_work_identity(physical, assignment=assignment)
    if physical.chunk_policies and dict(assignment.chunk_policies or {}) != dict(physical.chunk_policies):
        raise DataflowError('FENCED', 'Chunk programs lack the original sealed assignment domain')
    from demiflow.execution.contracts.operator_execution import require_execution_contract
    require_execution_contract(graph)
    if physical.plan_id != assignment.plan_id:
        raise DataflowError("CODE_MISMATCH", "loaded plan_id differs from the assignment")
    if physical.plan_revision != assignment.plan_revision:
        raise DataflowError("FENCED", "loaded plan_revision differs from the assignment")
    sealed_stages = {stage.stage_id: stage for stage in physical.stages}
    if any(sealed_stages.get(stage.stage_id) != stage for stage in assignment.stages):
        raise DataflowError('CODE_MISMATCH', 'Program assignment stage differs from its sealed physical plan')
    proof = program_loading_bound(graph, assignment.stages, constants_ref=assignment.sealed.constants_ref, bounds=bounds)
    if proof is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Worker programs have no complete loading proof')
    check_window(loading_bytes, deadline, required=proof['loading_bytes'])
    if physical.policy.worker_mode == "thread":
        cache = None  # Never mutate sys.path/module namespaces in the hosting process.
    programs = _VerifiedPrograms()
    programs.prediction_bindings = {}
    programs.request_policy_refs = {}
    programs.native_limits = physical.policy.native_limits
    shared_cache = {}
    retained_program_bytes = 0
    retained_owners = set()
    owned = {occurrence for stage in assignment.stages for occurrence in stage.occurrences}
    if assignment.diagnostics:
        windows = {occ: (stage.kernel_memory_bytes or {}).get(occ)
                   for stage in assignment.stages for occ in stage.occurrences}
        programs.diagnostic_plan = (tuple(node.occurrence_id for node in graph.nodes),
            tuple((node.occurrence_id, node.kernel, windows[node.occurrence_id]
                   if windows[node.occurrence_id] is not None else node.kernel.profile.requests['memory_bytes'])
                  for node in graph.nodes if node.occurrence_id in owned))
    for node in graph.nodes:
        if node.occurrence_id not in owned:
            continue
        from demiflow.execution.contracts.request_shares import sealed_request_policy_set
        if refs := sealed_request_policy_set(node):
            programs.request_policy_refs[node.occurrence_id] = refs
        if node.program_ref is None:
            continue
        from demiflow.execution.operator_bindings.deployment import prepare_program_declarations
        prepare_program_declarations(node.kernel)
        programs[node.occurrence_id] = verify_dataflow_program(
            node.program_ref, expected_pin=pin["programs"][node.occurrence_id],
            store=store, bounds=bounds, loading_bytes=loading_bytes - retained_program_bytes, deadline=deadline, cache=cache, shared_cache=shared_cache,
            live_binding={"run_id": assignment.run_id, "action_id": assignment.action_id,
                          "attempt": assignment.attempt, "fence": assignment.fence})
        fact = graph.program_loads[node.occurrence_id]
        owner = fact.shared_owner or node.occurrence_id
        if owner not in retained_owners:
            from .loading import program_retained_bound
            retained_program_bytes += program_retained_bound(fact)
            retained_owners.add(owner)
        check_window(loading_bytes, deadline, required=retained_program_bytes)
    if graph.jobs:
        from demiflow.execution.contracts.dataflow import thaw_record_value
        from demiflow.data.plan import CallableSpec
        predictors = {n.occurrence_id: n.kernel.configuration for n in graph.nodes
                      if n.occurrence_id in owned and 'predict_step' in n.kernel.configuration}
        bindings = assignment.model_bindings
        if bindings is None or bindings.keys() != predictors.keys():
            raise DataflowError('INVALID_CONTRACT', 'Prediction assignment model membership differs from seal')
        for occurrence, config in predictors.items():
            model = thaw_record_value(bindings[occurrence])
            program = programs[occurrence]
            if (model['step'] != config['predict_step'] or model['snapshot']['step'] != model['step']
                    or model['predictor_digest'] != program.digest
                    or model['snapshot']['model_format'] != config['predict_model_format']
                    or not isinstance(program.value, CallableSpec) or not program.value.is_class):
                raise DataflowError('CODE_MISMATCH', 'Prediction assignment differs from sealed actor or selector')
            programs.prediction_bindings[occurrence] = (bindings[occurrence], config)
    return programs


def validate_execution_binding(request, graph):
    """An existing action may borrow its original sealed native adapter only.

    Older callers declared the source/plan before choosing a native placement.
    Their added ceilings/schema belong to this same graph seal, not a nested
    action or a mutable side ledger. Refuse drift before loading/starting work.
    """
    from demiflow.execution.contracts.record_schema import KEY
    keys = (EXECUTION_LIMITS, KEY, DELIVERY_LIMIT)
    expected = {key: request.arguments.get(key) for key in keys}
    for node in graph.nodes:
        if node.kind != 'terminal':
            continue
        actual = {key: node.kernel.configuration.get('arguments', {}).get(key) for key in keys}
        if actual != expected:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                                'native execution limits or schema differ from the sealed binding')


def service_constants(graph, *, policy):
    result = {}
    for node in graph.nodes:
        declaration = node.kernel.configuration.get(MANAGED_HTTP_DEVICES_FIELD)
        if not declaration:
            continue
        if policy is None or policy.provider != 'local' or policy.worker_mode == 'thread':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Legacy managed service GPU slots require a Local process host')
        rss = (policy.native_limits or {}).get('max_rss_bytes')
        if type(rss) is not int or rss <= 0:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service requires explicit native_resources.max_rss_bytes')
        from demiflow.execution.hosts.managed_devices import service_device_facts
        facts = service_device_facts(declaration)
        result[node.occurrence_id] = {MANAGED_HTTP_DEVICES_FIELD: dict(facts, max_rss_bytes=rss)}
    return result

def sealed_service_placements(graph, physical, *, store):
    from demiflow.execution.hosts.managed_devices import deployment_inventory, device_binding
    occurrences = {n.occurrence_id: n for n in graph.nodes if n.kernel.configuration.get(MANAGED_HTTP_DEVICES_FIELD)}
    if not occurrences:
        return None
    constants = read_execution_constants(physical.constants_ref, store=store, bounds=physical.bounds)
    _verify_constants_graph(constants, graph)
    if physical.dag_id != graph.dag_id:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed service placement differs from the sealed graph')
    inventory_digest = identity(deployment_inventory())
    placements = {}
    for stage in physical.stages:
        selected = set(stage.occurrences) & occurrences.keys()
        if not selected:
            continue
        if len(selected) != 1 or len(stage.occurrences) != 1:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU service requires its original exclusive worker stage')
        occurrence = next(iter(selected)); binding = device_binding(constants, occurrence)
        if binding['inventory_digest'] != inventory_digest:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed GPU deployment inventory changed since sealing')
        if stage.profile.requests['memory_bytes'] < binding['max_rss_bytes']:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed service worker profile lacks its sealed RSS grant')
        placements[stage.stage_id] = {'required': {'device_ids': list(binding['device_ids'])}}
    if len(placements) != len(occurrences):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Managed service placement does not cover every original occurrence')
    return placements


def validate_literal_schema_replay(request, graph, *, bounds: Bounds, compiled: CompiledDataflow) -> None:
    """Compare only explicit new-seal type facts, without rewriting old identity.

    Historical literal action identities intentionally retain their old bytes.
    New schema facts close the empty-literal ambiguity at the original seal gate.
    Old graphs lacking these facts continue through the existing history checks.
    """
    if not isinstance(compiled, CompiledDataflow):
        raise DataflowError('INVALID_CONTRACT', 'Literal replay requires the action revalidation result')
    expected = {node.occurrence_id: node.kernel.configuration[KEY]
        for node in graph.nodes if node.kind == 'source' and KEY in node.kernel.configuration}
    if not expected:
        return
    current = compiled.graph
    actual = {node.occurrence_id: node.kernel.configuration.get(KEY)
        for node in current.nodes if node.kind == 'source'}
    for occurrence, value in expected.items():
        current_value = actual.get(occurrence)
        if current_value is None or not decode(value, bounds=bounds).equals(
                decode(current_value, bounds=bounds), check_metadata=True):
            raise DataflowError('SOURCE_CHANGED', 'Literal source schema differs from its original sealed plan')
