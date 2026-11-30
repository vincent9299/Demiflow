"""Read passive operator capabilities for the compiler's one KernelSpec."""
import functools
import types
from collections.abc import Mapping

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_kinds import binding_adapter_for, kind_records


def native_operator_declaration(operation):
    from demiflow.execution.operator_bindings.dataflow_model_factory import native_model_declaration
    return native_model_declaration(operation)


def describe_operator(operation, *, bounds):
    """Return only declaration facts, without loading any business callable."""
    from .dataflow_native import cache_runtime_state, model_variant, native_variant
    from .operator_policy import classify_operator_state, function_residency_kind

    declaration = native_operator_declaration(operation)
    model = model_variant(declaration)
    variant = native_variant(operation, declaration, bounds=bounds)
    callable_spec = getattr(operation, 'callable', None)
    state = None
    ownership = 'none'
    if isinstance(callable_spec, CallableSpec):
        target = callable_spec.target
        if (type(target) is types.MethodWrapperType and target.__name__ == '__call__'
                and type(target.__self__) is functools.partial):
            target = target.__self__
        while isinstance(target, functools.partial):
            target = target.func
        policy = classify_operator_state(target, phase='declaration')
        ownership = policy.ownership
        state = {'function': 'none', 'factory': 'auto_json', 'auto_json': 'auto_json',
                 'hooks': 'adapter', 'unsupported': 'nonrecoverable'}[policy.mode]
        if policy.mode == 'function':
            state = function_residency_kind(callable_spec.target, call_args=callable_spec.call_args,
                                            call_kwargs=callable_spec.call_kwargs)
        elif model == 'cache' and cache_runtime_state(callable_spec) is not None:
            state = 'nonrecoverable'
    return dict(declaration=declaration, model=model, variant=variant, state=state, ownership=ownership)


def _effect(spec, operation, ordinary_fetch):
    native_operation = spec.configuration.get('native_operation')
    if ordinary_fetch or native_operation == 'search':
        return 'replayable_external'
    if native_operation in ('acquire', 'producer', 'finalize'):
        return 'committing'
    if spec.effect != 'journaled':
        return spec.effect
    original_kind = type(operation).__name__
    if spec.kind == 'WriteOp' or original_kind in {
            'DeduplicateOp', 'SaveLanceOp', 'RegisterDocumentsOp', 'RegisterDocumentsBatchOp'}:
        return 'committing'
    if spec.kind in {'prompt', 'embedding'} or original_kind in {
            'SearchWebOp', 'VectorSearchOp', 'ReadDocumentsOp'}:
        return 'replayable_external'
    return 'unknown_replay_forbidden'


def _distribution(spec):
    from demiflow.execution.contracts.record_codec import RECORD_ENCODING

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
            key_encoding_version=RECORD_ENCODING if keys else None,
            partition_function='demiflow.exchange.sha256-modulo.v3' if keys else None)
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
    if spec.kind == 'MapOp' and spec.configuration.get('streaming_map'):
        return 'at_most_one'
    if ordinary_fetch or spec.kind in {'MapOp', 'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp',
                                      'AddColumnOp', 'WriteOp'}:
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
    adapter = binding_adapter_for(kind, 'material_output' if fetch else '')
    if adapter is None:
        raise DataflowError('INVALID_CONTRACT', 'No trusted adapter for kernel ' + kind)
    roles = kind_records()[kind].roles
    fixed = ('batch_instance' in roles or 'batch_membership' in roles
             or kind == 'WriteOp' and spec.configuration.get('commit_scope') == 'batch')
    field_only = kind in {'SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp'}
    effect = _effect(spec, operation, fetch)
    state_owner = 'none'
    if spec.state != 'none':
        state_owner = 'partition' if facts.get('ownership') == 'partitionable' else 'semantic_owner'
    elif kind == 'reduce':
        state_owner = 'key'
    snapshot = ('none' if state_owner == 'none' else
                'unsupported' if spec.state == 'nonrecoverable' else 'quiescent')
    contract = dict(row_local=(fetch or field_only) and state_owner == 'none' and not fixed,
        batch_membership='fixed' if fixed else 'row',
        state_ownership=state_owner,
        instance_scope='shared_owner' if state_owner == 'semantic_owner' else 'work',
        input_distribution=_distribution(spec), field_lineage=_field_lineage(spec),
        output_cardinality=_cardinality(spec, fetch), snapshot_mode=snapshot,
        replay_equivalence='exact' if field_only else 'unproven')
    ordered = (kind in {'SortOp', 'WriteOp'}
               or kind == 'union' and spec.configuration.get('ordered') is True)
    return dict(execution_contract=contract, ordered_output=ordered, binding_adapter=adapter), effect
