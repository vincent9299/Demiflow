"""Compiler-owned assembly of passive source, operator and output facts.

Domain recognition, native capacities and operator identity come from the
module 10 public projections. The compiler combines those facts with neutral
ports/resources and constructs the sole KernelSpec; it never starts services.
"""
from __future__ import annotations

from dataclasses import replace
from types import MappingProxyType
from typing import Mapping

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for, kind_records

# The model factories the compiler lowers through a model path.
ROUTED_PROMPT = 'routed_prompt'
PROMPT = 'prompt'
CACHE = 'cache'

# The lowering function of a recognised model declaration, as a symbol the plan
# compiler resolves on use:
#     lower(operation, declaration, *, program_ref, bounds) -> KernelSpec
# A cache declaration has none: its operation is lowered generically and only its
# state is tightened.
DECLARATION_LOWERINGS: Mapping[str, str] = MappingProxyType({
    ROUTED_PROMPT: 'demiflow.planning.dataflow_models:compile_routed_prompt',
    PROMPT: 'demiflow.planning.dataflow_models:lower_prompt_declaration',
})


def declaration_lowering(variant) -> str | None:
    """The compiler-owned lowering for a domain owner's passive category."""
    return DECLARATION_LOWERINGS.get(variant)


def datasource_kind(datasource) -> str:
    """Ordinary datasource declarations use the common task reader."""
    return 'datasource'


def is_key_only(source) -> bool:
    """Whether a Lance source was narrowed to its key columns."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return isinstance(source, LanceKeySource)


def narrow_to_keys(source, columns):
    """The key-only reading of a Lance source, for the excluded side of exclude_keys."""
    from demiflow.execution.sources.lance_key_source import LanceKeySource
    return LanceKeySource(replace(source.query, columns=tuple(columns)), request_policy=source.request_policy)


def key_exclusion_input(source, columns):
    """Describe the existing key-position capability without opening the source.

    Return its narrowed declaration and payload projection, or None when the
    ordinary anti join must retain the original full left input.
    """
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    if (type(source) is not LanceSource or type(source.query) is not LanceScanSpec
            or source.query.projection or source.native_options is not None):
        return None
    return narrow_to_keys(source, columns), tuple(source.query.columns)


def fixed_row_fits(schema, *, bounds):
    """Prove the unpruned scan, renamed row or joined row fits both original limits."""
    from ..contracts.record_codec import fixed_row_upper

    size = fixed_row_upper(schema)
    return size is not None and size <= min(bounds.max_row_bytes, bounds.max_batch_bytes)


def fixed_scan_schema(snapshot, *, bounds):
    """Return the complete original schema only for a provably safe pinned scan."""
    from ..contracts.record_schema import KEY, decode

    fixed = snapshot.immutable_identity
    # 05 supplies this proof only for a plain scan without filter, limit,
    # expressions or source columns. An unpinned head can change before seal.
    if (snapshot.kind != 'lance' or not fixed.get('fixed_dataset_source') or KEY not in fixed
            or fixed.get('position_schema') != 'lance-scan-v1'
            or fixed['query']['version'] != fixed['version']):
        return None
    schema = decode(fixed[KEY], bounds=bounds)
    names = schema.names
    if len(set(names)) != len(names) or not all(name.isidentifier() for name in names):
        return None
    # A dropped column must not hide a row-codec failure.
    if not fixed_row_fits(schema, bounds=bounds):
        return None
    # Keep headroom for 05's original one-row native layout (array, two
    # spans, element and mapping per flat field) and 06's constants envelope.
    # Never use a narrower read to bypass a tight descriptor budget.
    if (bounds.max_depth < 6 or len(schema) * 64 > min(bounds.max_nodes, 65536)
            or 2048 * (len(schema) + 1) + len(fixed[KEY]) > min(bounds.max_control_bytes, 1 << 20)
            or 512 + len(fixed[KEY]) > bounds.max_state_bytes):
        return None
    return schema


def fixed_scan_projection(snapshot, columns, *, bounds):
    """Prove a strict subset of an original, explicitly versioned full scan."""
    schema = fixed_scan_schema(snapshot, bounds=bounds)
    if schema is None:
        return None
    names, wanted = schema.names, set(columns)
    if not wanted or len(wanted) != len(columns) or not wanted < set(names):
        return None
    # The original SelectColumnsOp still owns the requested output order.
    return [name for name in names if name in wanted]


def publishes_natively(sink) -> bool:
    """A datasink publishes through the common native output path."""
    return True




def declaration_facts(operation, *, bounds, concurrency):
    """Consume the domain owner's facts without inspecting its live classes."""
    from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts
    return operator_declaration_facts(operation, bounds=bounds, concurrency=concurrency)


def collect_fixed_residency(operation, *, bounds, concurrency):
    """Known native bytes inside the declared profile, not a proof of UDF RSS."""
    if operation is None:
        return 0
    facts = declaration_facts(operation, bounds=bounds, concurrency=concurrency)
    resident = facts['resident_bytes']
    if resident is None:
        # The caller retains its original payload/state/explicit worker grant.
        # Unknown domain bytes do not authorize sharing or recovery.
        return 0
    return resident - facts['additional_instance_bytes']


def declared_output_growth(operation, *, bounds, concurrency):
    return declaration_facts(operation, bounds=bounds, concurrency=concurrency)['output_growth_bytes']


def graph_write_configuration(operation):
    """Read a sealed write capability without opening any target."""
    from demiflow.data.datasink import Datasink, FileWriteTarget
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.outputs.sinks import check_write_declaration, describe_target
    from demiflow.errors import InvalidLanceRequest
    from demiflow.lance.model import LanceWriteSpec

    target = operation.target
    check_write_declaration(target, mode=operation.mode, on=operation.on,
                            when_not_matched=operation.when_not_matched)
    capabilities = describe_target(target, mode=operation.mode)
    scope = capabilities['commit_scope']
    from dataclasses import fields
    from demiflow.data.native_options import validate_stream_native_options
    from demiflow.planning.dataflow_compile import _plain
    validate_stream_native_options(operation.native_options)
    native = (None if operation.native_options is None else {
        field.name: _plain(getattr(operation.native_options, field.name))
        for field in fields(operation.native_options)})
    options = {'mode': operation.mode, 'commit_scope': scope, 'on': list(operation.on),
               'when_not_matched': operation.when_not_matched, 'native_options': native,
               'request_policy': operation.request_policy}
    if operation.when is not None and not capabilities['selection']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot select input rows')
    if operation.output_ref is not None and not capabilities['output_ref']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot provide a confirmed output reference')
    if operation.request_policy is not None and not capabilities['controlled_attempts']:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Write target cannot control its actual request attempts')
    if type(target) is FileWriteTarget:
        declaration, kind = target.declaration(), 'file'
    elif type(target) is LanceWriteSpec:
        from demiflow.execution.seal.program_identity import describe
        # Target-specific version/schema facts stay with the target. The
        # universal options are the same fixed values the target resolver uses.
        target = replace(target, mode=operation.mode, on=tuple(operation.on),
                         when_not_matched=operation.when_not_matched if operation.mode == 'merge' else None)
        if scope == 'batch':
            if (target.mode not in {'create', 'append', 'overwrite'} or target.schema is None
                    or target.storage_options or not target.uri.startswith('/')
                    or target.mode != 'create' and target.expected_version is None):
                raise DataflowError('UNSUPPORTED_CAPABILITY',
                    'Batch Lance write requires a local explicit schema and a fixed existing version or create')
            declaration, kind = describe(target), 'lance_batch'
        elif (target.mode == 'merge' and target.schema is not None
              and target.expected_version is not None and target.when_not_matched in {'error', 'ignore'}):
            from demiflow.lance.schema_merge import validate_schema_merge_declaration
            try:
                validate_schema_merge_declaration(target)
            except InvalidLanceRequest as exc:
                raise DataflowError('UNSUPPORTED_CAPABILITY', str(exc)) from exc
            declaration, kind = describe(target), 'lance_schema_merge'
        else:
            declaration, kind = describe(target), 'lance_whole'
    elif capabilities.get('reference_kind') == 'material':
        declaration, kind = target.recovery_identity(), 'material_batch'
    elif isinstance(target, Datasink):
        declaration, kind = target.recovery_identity(), 'datasink'
    else:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write requires a supported passive target declaration')
    document(declaration)
    facts = {key: capabilities[key] for key in ('fixed_input_batch_rows', 'reference_kind') if key in capabilities}
    return {'target_kind': kind, 'target': declaration, **options, **facts,
            'write_selection': operation.when is not None, 'output_ref': operation.output_ref}


def bind_graph_write_schemas(graph, *, bounds):
    """Seal each write's known input schema, before its output_ref projection.

    Reuse the passive graph interpreter and original bounded schema codec.
    Unknown inputs stay absent; neither sources nor business callables run.
    Recovery consumes this original configuration, not a newly inferred schema.
    """
    from dataclasses import replace
    from demiflow.execution.compiler_support.dataflow_schema import node_schemas
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.record_schema import KEY, encode

    writes = {node.occurrence_id for node in graph.nodes if node.kernel.kind == 'WriteOp'}
    if not writes:
        return graph
    schemas = node_schemas(graph, bounds=bounds)
    inputs = {key: [] for key in writes}
    for edge in graph.edges:
        if edge.consumer in writes:
            inputs[edge.consumer].append(edge.producer)
    nodes, metadata_bytes = [], 0
    for node in graph.nodes:
        if node.occurrence_id in writes:
            parents = inputs[node.occurrence_id]
            if len(parents) != 1:
                raise DataflowError('INVALID_CONTRACT', 'Write schema requires its one original input')
            schema = schemas[parents[0]]
            if schema is not None:
                value = encode(schema, bounds=bounds)
                metadata_bytes += len(value)
                if metadata_bytes > bounds.max_control_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Write schema metadata exceeds control budget')
                node = replace(node, kernel=replace(node.kernel,
                    configuration={**thaw_json(node.kernel.configuration), KEY: value}))
        nodes.append(node)
    return replace(graph, nodes=tuple(nodes))


def describe_operator(operation, *, bounds=None, projection='execution', describe_value=None):
    """Keep the seal/compiler facade while consuming the owner's public ports."""
    if projection not in {'execution', 'capability', 'operation_identity', 'value_identity'}:
        raise ValueError('Unknown operator description projection')
    if projection != 'execution':
        if bounds is not None:
            raise TypeError('Identity/capability projection does not accept runtime bounds')
        from demiflow.execution.operator_bindings.passive_facts import operator_identity_facts
        return operator_identity_facts(operation, projection=projection, describe_value=describe_value)
    if bounds is None:
        raise TypeError('Execution projection requires bounds')
    if describe_value is not None:
        raise TypeError('Execution projection does not accept identity recursion')
    concurrency = getattr(getattr(operation, 'stream_options', None) or operation, 'concurrency', 1)
    return declaration_facts(operation, bounds=bounds, concurrency=concurrency)


def _effect(spec, operation, ordinary_fetch, verified_read=False):
    if verified_read:
        return 'replayable_external'
    if spec.configuration.get('resource_budget') is not None:
        return 'replayable_external'
    if spec.effect != 'journaled':
        return spec.effect
    original_kind = type(operation).__name__
    if spec.kind == 'WriteOp' or original_kind in {
            'DeduplicateOp'}:
        return 'committing'
    if spec.kind in {'prompt', 'embedding'} or original_kind in {
            'SearchWebOp', 'VectorSearchOp'}:
        return 'replayable_external'
    return 'unknown_replay_forbidden'


def _distribution(spec):
    from demiflow.execution.contracts.distribution import HASH_FUNCTION

    config = spec.configuration
    output = {}
    for port in spec.inputs:
        kind, keys = 'unknown', ()
        if spec.kind in {'join', 'exclude_keys', 'reduce', 'groups'}:
            keys = (config.get('right_on') if spec.kind == 'join' and port.name == 'right' else None
                    ) or config.get('on') or config.get('keys') or ()
            kind = 'hash' if keys else 'unknown'
        elif port.ordering == 'global':
            kind = 'single'
        output[port.name] = dict(kind=kind, keys=list(keys),
            key_encoding_version='relational-key-v1' if keys else None,
            partition_function=HASH_FUNCTION if keys else None)
    return output


def _field_lineage(spec):
    config = spec.configuration
    if spec.kind == 'SelectColumnsOp':
        return {column: column for column in config['columns']}
    if spec.kind == 'RenameColumnsOp':
        names = config['names']
        if isinstance(names, Mapping) and len(set(names.values())) == len(names):
            return {new: old for old, new in names.items()}
    return None


def _cardinality(spec, ordinary_fetch):
    # Field binding projects the callable result into one mapping too.
    # Its ordinary catch policy can discard that row, but cannot expand it.
    if spec.kind in {'MapOp', 'BoundMapOp'} and spec.configuration.get('streaming_map'):
        return 'at_most_one'
    if ordinary_fetch or spec.kind in {'MapOp', 'BoundMapOp', 'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp',
                                      'WriteOp', 'union', 'SearchWebOp', 'DeduplicateOp'}:
        return 'one'
    if spec.kind in {'FilterOp', 'RandomSampleOp', 'LimitOp', 'exclude_keys'}:
        return 'at_most_one'
    if spec.kind == 'FlatMapOp':
        return 'bounded_many'
    return 'unknown'


def operator_execution_fields(spec, *, operation=None, facts=None):
    """Project the actually selected kernel and its original passive proofs."""
    facts = facts or {}
    kind = spec.kind
    variant = facts.get('variant')
    fetch = variant is not None and variant.name == 'resource_material_output'
    native_material = (kind == 'MapOp' and variant is not None
                       and variant.configuration.get('material_output') is True)
    external_stores = facts.get('external_content_stores', ())
    if external_stores and kind != 'MapOp':
        raise DataflowError('UNSUPPORTED_CAPABILITY',
                           'External reader requires the registered MapOp material adapter')
    from demiflow.execution.contracts.dataflow_kinds import PROMPT_WORK_ADAPTER, FIXED_LOOKUP_ADAPTER

    resident_prompt = (kind == 'prompt' and spec.state == 'none' and facts.get('prompt_residency')
                       and not spec.configuration.get('catch'))
    effect = _effect(spec, operation, fetch, bool(external_stores)
                     or variant is not None and variant.name == 'verified_read')
    if facts.get('explicit_request_resources'):
        effect = 'unknown_replay_forbidden'
    resident_embedding = (kind == 'embedding' and spec.state == 'none'
                          and facts.get('embedding_residency') is True
                          and effect in ('pure', 'replayable_external')
                          and not spec.configuration.get('catch'))
    fixed_lookup = (kind == 'MapOp' and facts.get('fixed_lookup') and spec.state == 'none'
                    and effect == 'pure' and not spec.configuration.get('catch')
                    and not native_material and not external_stores)
    if fixed_lookup:
        adapter_variant = FIXED_LOOKUP_ADAPTER
    elif resident_embedding:
        from demiflow.execution.contracts.dataflow_kinds import EMBEDDING_WORK_ADAPTER
        adapter_variant = EMBEDDING_WORK_ADAPTER
    else:
        adapter_variant = (PROMPT_WORK_ADAPTER if resident_prompt else
                           'material_output' if native_material or external_stores else '')
    adapter = binding_adapter_for(kind, adapter_variant)
    if adapter is None:
        raise DataflowError('INVALID_CONTRACT', 'No trusted adapter for kernel ' + kind)
    roles = kind_records()[kind].roles
    fixed = ('batch_instance' in roles or 'batch_membership' in roles
             or kind == 'WriteOp' and spec.configuration.get('commit_scope') == 'batch')
    field_only = kind in {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp'}
    state_owner = 'none'
    if spec.state != 'none':
        state_owner = 'partition' if facts.get('ownership') == 'partitionable' else 'semantic_owner'
    elif kind == 'reduce':
        state_owner = 'key'
    snapshot = ('none' if state_owner == 'none' else
                'unsupported' if spec.state == 'nonrecoverable' else 'quiescent')
    exact = field_only or bool(fixed_lookup)
    contract = dict(row_local=(fetch or exact or resident_prompt) and state_owner == 'none' and not fixed,
        batch_membership='fixed' if fixed else 'row',
        state_ownership=state_owner,
        instance_scope=('instance' if resident_prompt or resident_embedding else
                        'shared_owner' if state_owner == 'semantic_owner' else 'work'),
        input_distribution=_distribution(spec), field_lineage=_field_lineage(spec),
        output_cardinality='one' if resident_prompt or resident_embedding or fixed_lookup else _cardinality(spec, fetch),
        snapshot_mode=snapshot, replay_equivalence='exact' if exact else 'unproven')
    if 'lifecycle' in facts:
        contract['lifecycle'] = facts['lifecycle']
    if 'native_input_view' in roles:
        contract['native_input'] = 'preserve_backing'
    from demiflow.execution.operator_bindings.checkpoint import pending_image_declaration, business_wait_declaration
    declaration = facts.get('declaration')
    if declaration is None:
        declaration = getattr(operation, 'callable', None)
    pending = pending_image_declaration(declaration, spec)
    if pending is not None:
        contract['pending_image'] = pending
    business_wait = business_wait_declaration(declaration, spec)
    if business_wait is not None:
        contract['business_wait'] = business_wait
    ordered = kind in {'SortOp', 'WriteOp'} or kind == 'union' and spec.configuration.get('ordered', False)
    fields = dict(execution_contract=contract, ordered_output=ordered, binding_adapter=adapter)
    if 'process_lifecycle' in facts:
        fields['process_lifecycle'] = facts['process_lifecycle']
    network = facts.get('browser_network')
    if network is not None:
        if network != 'isolated_http_v1':
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Operator browser network declaration is not supported')
        fields['browser_network'] = network
    if external_stores:
        from demiflow.execution.contracts.dataflow import thaw_json
        fields.update(external_content_stores=thaw_json(external_stores), material_output=True)
    resources = facts.get('explicit_request_resources')
    if resources is not None:
        from demiflow.execution.contracts.request_shares import request_policy_ref_set
        prior = spec.configuration.get('request_policy_refs', ())
        single = spec.configuration.get('request_policy_ref')
        refs = request_policy_ref_set(tuple(sorted(set(resources['policy_refs']) | set(prior)
                                                  | ({single} if single is not None else set()))))
        fields['explicit_request_resources'] = resources
        fields['request_policy_refs'] = list(refs)
    if kind == 'prompt' and spec.configuration.get('response_format') == 'image':
        fields['material_output'] = True
    if facts.get('driver_workspace_bytes'):
        fields['driver_workspace_bytes'] = facts['driver_workspace_bytes']
    if facts.get('request_budgets') is not None:
        fields['request_budgets'] = facts['request_budgets']
    if facts.get('driver_model_configuration') is not None:
        fields.update(facts['driver_model_configuration'])
    record_bytes, record_options = facts.get('response_record_facts', (0, None))
    if record_options is not None:
        from demiflow.execution.contracts.dataflow_codec import _json_config
        fields['options'] = {**_json_config(spec.configuration.get('options', {})),
                             'response_records': record_options}
    shared_bytes = facts.get('instance_share_bytes') or 0
    instance_bytes = shared_bytes + record_bytes + facts.get('request_resource_bytes', 0)
    if instance_bytes:
        fields['instance_resident_bytes'] = instance_bytes
        # Only the exact original actor-owned cache is common to shared views.
        # Record/request auxiliaries remain separately bound to each occurrence.
        fields['shared_instance_resident_bytes'] = shared_bytes
    if variant is not None and variant.name in {'resource_material_output', 'verified_read'} and 'local_read_roots' not in facts:
        raise DataflowError('INVALID_CONTRACT', 'Operator declaration lacks its original local read roots fact')
    if facts.get('local_read_roots'):
        fields['local_read_roots'] = list(facts['local_read_roots'])

    return fields, effect


def native_input_workspace_bound(spec, layout_bound, *, bounds):
    """Bound conversion by the original sealed non-materializing adapter.

    Transport owns the input layout, shell and pin. The unary implementation
    returns the exact Record without reading its payload, so this fact grants
    no body allocation and removes no transport or output ownership. Other
    adapters (including column projection and arbitrary UDFs) still materialize
    their business inputs and provide no such proof.
    """
    from demiflow.execution.contracts.buffer_layout import FrozenRowLayoutBound
    from demiflow.execution.contracts.operator_execution import validate_execution_contract

    validate_execution_contract(spec)
    contract = spec.configuration.get('execution_contract', {})
    if contract.get('native_input') != 'preserve_backing':
        return None
    if (type(layout_bound) is not FrozenRowLayoutBound
            or any(type(value) is not int or not 0 <= value <= 2**63 - 1
                   for value in (layout_bound.encoded_bytes, layout_bound.metadata_bytes,
                                 layout_bound.backing_bytes))):
        raise DataflowError('INVALID_CONTRACT', 'Native input requires its original finite layout bound')
    return 0


def graph_write_declaration(operation, *, target_kind):
    """Return the cold ordinary write predicate factory without instantiating it."""
    from demiflow.execution.operator_bindings.write_selection import write_declaration
    return write_declaration(operation, custom_target=target_kind == 'datasink')


def graph_write_state(operation):
    """Query the ordinary write predicate's passive semantic state policy."""
    from demiflow.execution.operator_bindings.write_selection import write_state
    return write_state(operation)


def write_publication_workspace(operation, *, input_bytes):
    """Return approved target-owned publication bytes without constructing a sink."""
    from demiflow.collect.document_library_target import DocumentLibraryTarget, document_publication_workspace
    if type(operation.target) is DocumentLibraryTarget:
        return document_publication_workspace(operation.target, input_bytes=input_bytes)
    return 0


def write_selection_workspace(*, bounds):
    """Return12's bounded original fixed-batch decision copy workspace."""
    from demiflow.execution.outputs.write_selection_replay import selection_workspace
    return selection_workspace(bounds)
