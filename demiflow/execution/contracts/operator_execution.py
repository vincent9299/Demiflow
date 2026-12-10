"""The closed, passive execution facts of a sealed KernelSpec."""
from collections.abc import Mapping

from .dataflow_errors import DataflowError
from .dataflow_kinds import permits_execution_adapter, permits_instance_residency


EXECUTION_EFFECTS = frozenset({'pure', 'replayable_external', 'committing', 'unknown_replay_forbidden'})
HISTORICAL_KERNEL_EFFECTS = EXECUTION_EFFECTS | {'journaled'}
_FIELDS = frozenset({'row_local', 'batch_membership', 'state_ownership', 'instance_scope',
    'input_distribution', 'field_lineage', 'output_cardinality', 'snapshot_mode', 'replay_equivalence'})
_OPTIONAL_FIELDS = frozenset({'pending_image', 'business_wait', 'native_input', 'lifecycle'})
_KEYS = ('execution_contract', 'ordered_output', 'binding_adapter')
_INPUT_FIELDS = frozenset({'kind', 'keys', 'key_encoding_version', 'partition_function'})
_DISTRIBUTIONS = ('unknown', 'single', 'hash', 'range', 'round_robin')


def _text(value):
    return type(value) is str and 0 < len(value) <= 256


def _invalid(detail):
    return DataflowError('INVALID_CONTRACT', 'Invalid sealed operator execution contract: ' + detail)


def validate_execution_contract(spec):
    """Validate the new facts if present, keeping old DTOs decodable for history."""
    config = spec.configuration
    if not any(key in config for key in _KEYS):
        if spec.effect not in {'committing', 'replayable_external'}:
            return
        raise _invalid('new external effect lacks its original execution proof')
    if not all(key in config for key in _KEYS) or spec.effect not in EXECUTION_EFFECTS:
        raise _invalid('incomplete capability tuple or historical effect')
    contract = config['execution_contract']
    adapter = config['binding_adapter']
    if (not isinstance(contract, Mapping) or not _FIELDS <= set(contract) <= _FIELDS | _OPTIONAL_FIELDS
            or type(config['ordered_output']) is not bool
            or not isinstance(adapter, Mapping) or set(adapter) != {'adapter_id', 'version'}):
        raise _invalid('capability fields, ordered output or binding adapter')
    if 'lifecycle' in contract:
        validate_operator_lifecycle(contract['lifecycle'])
    if 'native_input' in contract:
        from .dataflow_kinds import kinds_with
        if (contract['native_input'] != 'preserve_backing'
                or spec.kind not in kinds_with('native_input_view')
                or spec.state != 'none' or spec.effect != 'pure'
                or len(spec.inputs) != 1 or spec.inputs[0].requirement != 'incremental'
                or contract['batch_membership'] != 'row'):
            raise _invalid('native input requires the original non-materializing implementation')
    if 'business_wait' in contract:
        mode = contract['business_wait']
        if type(mode) is not str or mode not in ('finite_finish', 'work_retirement'):
            raise _invalid('business wait mode')
        requirement = 'finite_complete' if mode == 'finite_finish' else 'incremental'
        if (not spec.inputs or any(port.requirement != requirement for port in spec.inputs)
                or mode == 'work_retirement' and spec.effect not in
                    {'replayable_external', 'committing', 'unknown_replay_forbidden'}):
            raise _invalid('business wait lacks its finite input or external invocation boundary')
    pending = contract.get('pending_image')
    if pending is not None:
        # Agent's existing unknown-effect policy still governs original tool
        # and model retries. This declaration only bounds a drained row image;
        # it never authorizes capture of live calls or unknown-effect replay.
        drained_agent = (isinstance(pending, Mapping) and spec.kind == 'agent'
            and spec.state == 'none' and spec.effect == 'unknown_replay_forbidden'
            and contract['state_ownership'] == 'none' and contract['instance_scope'] != 'shared_owner'
            and pending.get('snapshot_pending') is False
            and pending.get('input_rows') == pending.get('output_rows') == 1)
        if (not isinstance(pending, Mapping)
                or set(pending) != {'input_rows', 'output_rows', 'concurrent_calls', 'material_refs', 'snapshot_pending'}
                or any(type(pending[name]) is not int or not 1 <= pending[name] <= 65536
                       for name in ('input_rows', 'output_rows', 'concurrent_calls'))
                or type(pending['material_refs']) is not int or not 0 <= pending['material_refs'] <= 64
                or pending['concurrent_calls'] != spec.configuration.get('concurrency', 1)
                or contract['batch_membership'] == 'row' and pending['input_rows'] != 1
                or contract['batch_membership'] == 'fixed' and pending['input_rows'] != spec.configuration.get('max_batch')
                or pending['output_rows'] != pending['input_rows']
                or type(pending['snapshot_pending']) is not bool
                or spec.state == 'nonrecoverable'
                or spec.effect not in {'pure', 'replayable_external'} and not drained_agent
                or pending['snapshot_pending'] and (spec.state != 'none'
                    or contract['state_ownership'] != 'none' or contract['instance_scope'] == 'shared_owner')
                or len(spec.inputs) != 1 or spec.inputs[0].requirement != 'incremental'):
            raise _invalid('pending invocation image lacks bounded independent inputs and output '
                f'(kind={spec.kind}, state={spec.state}, effect={spec.effect})')
    row_local = contract['row_local']
    membership = contract['batch_membership']
    owner = contract['state_ownership']
    lifetime = contract['instance_scope']
    replay = contract['replay_equivalence']
    snapshot = contract['snapshot_mode']
    if (type(row_local) is not bool or membership not in ('row', 'fixed')
            or owner not in ('none', 'partition', 'key', 'semantic_owner')
            or lifetime not in ('work', 'instance', 'shared_owner')
            or contract['output_cardinality'] not in ('one', 'at_most_one', 'bounded_many', 'unknown')
            or snapshot not in ('none', 'quiescent', 'versioned', 'unsupported')
            or replay not in ('exact', 'unproven')):
        raise _invalid('unknown ownership, cardinality, snapshot or replay value')
    if row_local and (membership != 'row' or owner != 'none' or spec.state != 'none'
                      or len(spec.inputs) != 1 or spec.effect not in {'pure', 'replayable_external'}):
        raise _invalid('row-local work requires a single independent row input')
    if not permits_execution_adapter(spec.kind, adapter, row_local=row_local):
        raise _invalid('the sealed adapter has no corresponding registered capability')
    if ((owner == 'none') != (snapshot == 'none')
            or owner == 'none' and spec.state != 'none'
            or spec.state == 'nonrecoverable' and snapshot != 'unsupported'
            or lifetime == 'shared_owner' and owner != 'semantic_owner'):
        raise _invalid('state, ownership, lifetime and snapshot facts disagree')
    resident = permits_instance_residency(spec.kind, adapter)
    if lifetime == 'instance' and (not resident or owner != 'none'
                                   or spec.effect not in {'pure', 'replayable_external'}):
        raise _invalid('binding does not prove a detachable instance lifetime')
    if snapshot == 'versioned':
        raise _invalid('no registered binding proves versioned snapshots')
    if replay == 'exact' and (spec.effect != 'pure' or owner != 'none'):
        raise _invalid('effect or semantic state does not establish exact replay')

    lineage = contract['field_lineage']
    if lineage is not None and (not isinstance(lineage, Mapping) or
            any(not _text(key) or not _text(value) for key, value in lineage.items())):
        raise _invalid('field lineage is not an original column map')
    distribution = contract['input_distribution']
    if not isinstance(distribution, Mapping) or set(distribution) != {port.name for port in spec.inputs}:
        raise _invalid('distribution must name exactly the declared input ports')
    for requirement in distribution.values():
        if not isinstance(requirement, Mapping) or set(requirement) != _INPUT_FIELDS:
            raise _invalid('distribution fields')
        kind = requirement['kind']
        keys = requirement['keys']
        keyed = kind in ('hash', 'range')
        versions = (requirement['key_encoding_version'], requirement['partition_function'])
        if (kind not in _DISTRIBUTIONS or not isinstance(keys, (list, tuple))
                or any(not _text(key) for key in keys) or len(set(keys)) != len(keys)
                or bool(keys) != keyed
                or (not all(_text(value) for value in versions) if keyed else versions != (None, None))):
            raise _invalid('distribution kind, keys or encoding')


def require_execution_contract(graph, *, historical=True):
    """Reject active computation from a sealed graph without original facts."""
    for node in graph.nodes:
        if node.kind in {'transform', 'relational'} and 'execution_contract' not in node.kernel.configuration:
            code = 'INCOMPATIBLE_HISTORY' if historical else 'INVALID_CONTRACT'
            raise DataflowError(code, 'Original graph lacks sealed operator execution capabilities')
        if (not historical and node.kind in {'transform', 'relational'}
                and 'lifecycle' not in node.kernel.configuration['execution_contract']):
            raise _invalid('new execution requires explicit lifecycle facts')


def validate_operator_lifecycle(value):
    """Check sealed lifecycle.v1 facts without constructing or inspecting an owner.

    Missing historical facts are handled by the original historical adapter.
    Static hooks are booleans; after_construct may retain unknown hooks as None.
    """
    if (not isinstance(value, Mapping) or set(value) != {'schema', 'resolution', 'hooks'}
            or value['schema'] != 'demiflow.operator_lifecycle.v1'
            or value['resolution'] not in ('static', 'after_construct')
            or not isinstance(value['hooks'], Mapping)
            or set(value['hooks']) != {'start', 'astart', 'astop', 'close', 'aclose'}
            or any(type(flag) is not bool and not (
                value['resolution'] == 'after_construct' and flag is None)
                for flag in value['hooks'].values())):
        raise _invalid('closed lifecycle.v1 facts required')


def business_wait_mode(spec):
    """Read a sealed adapter fact; absence grants no business-time exemption.

    The KernelSpec validator checks its closed values and neutral consistency.
    This query neither discovers an implementation nor authorizes live waiting.
    """
    contract = spec.configuration.get('execution_contract', {})
    return contract.get('business_wait') if isinstance(contract, Mapping) else None
