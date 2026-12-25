"""Derive layouts from the selected graph and routes without reading data."""
from dataclasses import replace
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow import Distribution, REF_CARRIER
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.distribution import SCHEMA, HASH_FUNCTION


def _plain(partitions, *, order='none'):
    return Distribution(SCHEMA, 'single' if len(partitions) == 1 else 'unknown',
                        tuple(partitions), order=order)


def _join_distribution(config, inputs, partitions):
    """A native equijoin keeps its left key, including unmatched NULLs.

    A match requires every key on both sides. The merge keeps the left
    values or rejects a column collision. Unmatched, semi and anti outputs
    carry the original left row. Do not infer a sort order from a join.
    """
    keys = tuple(config.get('on') or ())
    if (len(partitions) > 1 and set(inputs) == {'left', 'right'}
            and config.get('how', 'inner') in ('inner', 'left', 'semi', 'anti')
            and config.get('graph_route') is None and config.get('graph_reader') is None
            and keys and tuple(config.get('right_on') or keys) == keys
            and all(layout.kind == 'hash' and layout.keys == keys
                    and layout.key_encoding_version == 'relational-key-v1'
                    and layout.partition_function == HASH_FUNCTION and layout.partitions == partitions
                    for layout in inputs.values())):
        return replace(inputs['left'], order='none')
    return _plain(partitions)


def infer_output_distribution(node, input_distributions, *, output_partitions):
    """Transfer only proven key lineage and order to the final stage buckets."""
    spec = node.kernel
    if set(input_distributions) != {port.name for port in spec.inputs}:
        raise DataflowError('INVALID_CONTRACT', 'Distribution inference requires all original input ports')
    if any(value.kind == 'range' for value in input_distributions.values()):
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Range partition execution is not implemented')
    output_partitions = tuple(output_partitions)
    if node.kind == 'source':
        return _plain(output_partitions, order='source_partition')
    if spec.kind == 'join':
        return _join_distribution(spec.configuration, input_distributions, output_partitions)
    ordered = spec.configuration.get('ordered_output', False)
    if len(input_distributions) != 1:
        return _plain(output_partitions)
    incoming, = input_distributions.values()
    if len(incoming.partitions) != len(output_partitions):
        return _plain(output_partitions)
    order = incoming.order if ordered else 'none'
    if len(output_partitions) == 1:
        return _plain(output_partitions, order=order)
    kind = spec.kind
    keep = kind in {'FilterOp', 'RandomSampleOp', 'LimitOp', 'WriteOp', 'repartition', 'repartition_hash'} or node.kind == 'terminal'
    keys = incoming.keys
    facts = spec.configuration.get('execution_contract', {})
    lineage = facts.get('field_lineage')
    if kind == 'DropColumnsOp':
        keep = not set(keys).intersection(spec.configuration['columns'])
    elif kind == 'RenameColumnsOp':
        names = spec.configuration['names']
        if not isinstance(names, Mapping):
            return _plain(output_partitions)
        # An absent key hashes as NULL. Renaming it to an existing field
        # (or another field to it) can silently change the key on sparse rows.
        keep = all(old == new or (old not in keys and new not in keys) for old, new in names.items())
    elif lineage is not None:
        reverse = {}
        for output, original in lineage.items():
            reverse.setdefault(original, []).append(output)
        keep = all(len(reverse.get(key, ())) == 1 for key in keys)
        if keep:
            keys = tuple(reverse[key][0] for key in keys)
    if not keep:
        return _plain(output_partitions)
    # Position-preserving operations do not establish new order, but preserve
    # the actual prior row order even when they do not request ordered workers.
    return replace(incoming, partitions=output_partitions, keys=keys, order=incoming.order)


def routed_distribution(producer, spec, requirement):
    """Describe the actual selected edge, not an anticipated optimized route."""
    partitions = spec.consumer_partitions
    if spec.routing == 'hash':
        encoding = (requirement.get('key_encoding_version')
                    if requirement.get('kind') == 'hash' else 'typed-record-v3')
        if encoding not in {'typed-record-v3', 'relational-key-v1'}:
            raise DataflowError('INVALID_CONTRACT', 'Hash route lacks a supported original key encoding')
        return Distribution(SCHEMA, 'hash', partitions, spec.keys, encoding, HASH_FUNCTION)
    if spec.routing == 'forward' and len(producer.partitions) == len(partitions):
        return replace(producer, partitions=partitions)
    if spec.routing in ('broadcast', 'adaptive'):
        return Distribution(SCHEMA, 'unknown', partitions)
    if len(partitions) == 1:
        return _plain(partitions)
    if spec.routing == 'rebalance':
        return Distribution(SCHEMA, 'round_robin', partitions)
    return _plain(partitions)


def _validate_input_distribution(requirement, layout, partitions):
    """A derived route fact must also meet the original consumer requirement.

    One owner can receive every key without a hash exchange. Multiple owners
    need the exact keys, encoding and bucket ordinals, including on override
    and final-validation paths; an unknown layout cannot stand in for them.
    """
    kind = requirement.get('kind', 'unknown')
    if kind == 'unknown':
        return
    valid = layout.partitions == tuple(partitions)
    if len(partitions) > 1:
        valid = valid and layout.kind == kind
    if kind == 'hash' and layout.kind == 'hash':
        valid = valid and (layout.keys == tuple(requirement['keys'])
            and layout.key_encoding_version == requirement['key_encoding_version']
            and layout.partition_function == requirement['partition_function'])
    if not valid:
        raise DataflowError('INVALID_CONTRACT', 'Selected route does not satisfy the sealed input distribution')


def infer_layouts(graph, stages, exchanges, *, optimize=False, _legacy_joins=False):
    """Recompute every occurrence and channel after the final route selection."""
    from .dataflow_place import _topo_order
    owners = {occ: stage for stage in stages for occ in stage.occurrences}
    nodes = {node.occurrence_id: node for node in graph.nodes}
    channels = {edge.edge_id: edge for edge in exchanges}
    incoming = {occ: [] for occ in owners}
    for edge in graph.edges:
        if edge.consumer in owners:
            incoming[edge.consumer].append(edge)
    outputs, routed = {}, {}
    for occ in _topo_order(graph):
        if occ not in owners:
            continue  # Version-only source/job ports have no row execution.
        node = nodes[occ]
        requirements = node.kernel.configuration.get('execution_contract', {}).get('input_distribution', {})
        inputs = {}
        for edge in incoming[occ]:
            if edge.edge_id not in channels or edge.producer not in outputs or edge.input_port in inputs:
                raise DataflowError('INVALID_CONTRACT', 'Distribution graph lacks one original routed input')
            original = channels[edge.edge_id]
            producer_partitions = owners[edge.producer].partitions
            route = nodes[edge.producer].kernel.configuration.get('graph_route')
            reader = node.kernel.configuration.get('graph_reader')
            # The explicit graph adapter gives each reader exactly its named
            # router bucket. All ordinary edges still cover the entire stage.
            projected = (route is not None and reader in route['reader_ids']
                and producer_partitions == tuple(route['reader_ids'])
                and original.producer_partitions == (reader,)
                and original.routing == 'forward' and not original.keys)
            if ((original.producer_partitions != producer_partitions and not projected)
                    or original.consumer_partitions != owners[occ].partitions):
                raise DataflowError('INVALID_CONTRACT',
                    'Selected route does not cover the original producer and consumer partitions in order')
            producer = outputs[edge.producer]
            if projected:
                producer = replace(producer, partitions=original.producer_partitions)
            requirement = requirements.get(edge.input_port, {})
            if requirement.get('kind') == 'range':
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Range partition execution is not implemented')
            if (optimize and original.routing == 'hash' and producer.kind == 'hash'
                    and route is None and reader is None and node.kernel.configuration.get('graph_route') is None
                    and requirement.get('kind') == 'hash' and tuple(requirement['keys']) == original.keys
                    and producer.partitions == original.producer_partitions
                    and len(producer.partitions) == len(original.consumer_partitions)
                    and producer.keys == original.keys
                    and producer.key_encoding_version == requirement.get('key_encoding_version')
                    and producer.partition_function == requirement.get('partition_function')):
                original = replace(original, routing='forward', keys=(),
                    reason=original.reason.replace('/hash:', '/forward:reuse_hash,', 1),
                    distribution=replace(producer, partitions=original.consumer_partitions))
                channels[edge.edge_id] = original
            layout = routed_distribution(producer, original, requirement)
            _validate_input_distribution(requirement, layout, owners[occ].partitions)
            inputs[edge.input_port] = routed[edge.edge_id] = layout
        if _legacy_joins and node.kernel.kind == 'join':
            outputs[occ] = _plain(owners[occ].partitions)
        else:
            outputs[occ] = infer_output_distribution(node, inputs, output_partitions=owners[occ].partitions)
    return outputs, routed, tuple(channels[edge.edge_id] for edge in exchanges)


def instance_bytes(config, occurrence):
    """(total, shared part, shared owner or None) of one occurrence's fixed instance bytes.

    ``shared_instance_resident_bytes`` is the part held once by a genuinely
    shared actor instance; per-occurrence resources (e.g. explicit request
    clients) stay in the remainder. Without a shared binding all is private.
    """
    from demiflow.execution.contracts.dataflow import shared_binding
    total = config.get('instance_resident_bytes', 0)
    shared = config.get('shared_instance_resident_bytes', 0)
    if type(total) is not int or total < 0 or type(shared) is not int or not 0 <= shared <= total:
        raise DataflowError('INVALID_CONTRACT', 'Instance residency must be nonnegative bytes with shared <= total')
    binding = shared_binding(config, occurrence)
    return (total, 0, None) if binding is None else (total, shared, binding['owner'])


def instance_residency(graph, stage):
    """Each occurrence's private instance bytes plus each proved shared owner's part once."""
    nodes = {node.occurrence_id: node for node in graph.nodes}
    private, owners = 0, {}
    for occurrence in stage.occurrences:
        total, shared, owner = instance_bytes(nodes[occurrence].kernel.configuration, occurrence)
        private += total - shared
        if owner is not None:
            if owners.setdefault(owner, shared) != shared:
                raise DataflowError('INVALID_CONTRACT', 'Shared instance residency facts disagree')
    return private + sum(owners.values())


def bind_layouts(graph, stages, exchanges, *, optimize=False, seal_windows=True):
    """Bind the sole derived distribution and split the already granted memory."""
    outputs, routed, selected = infer_layouts(graph, stages, exchanges, optimize=optimize)
    bound = []
    for stage in stages:
        resident = max(stage.resident_bytes, stage.profile.requests['memory_bytes'])
        fixed = instance_residency(graph, stage)
        if fixed >= resident:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Fixed instance residency leaves no work buffer')
        bound.append(replace(stage, resident_bytes=resident,
            instance_resident_bytes=fixed, work_buffer_bytes=resident - fixed,
            output_distributions={occ: outputs[occ] for occ in stage.occurrences}))
    owners = {occ: stage for stage in bound for occ in stage.occurrences}
    edges = {edge.edge_id: edge for edge in graph.edges}
    nodes = {node.occurrence_id: node for node in graph.nodes}
    if not seal_windows:
        # Placement first solves the minimum working sets, then assigns the
        # remaining original grant. Preserve declared channel ceilings until
        # those endpoint windows are final; a temporary floor is not a limit.
        return tuple(bound), tuple(replace(edge, distribution=routed[edge.edge_id])
                                   for edge in selected)
    # Inline payloads occupy each endpoint's work grant. A compiler-sealed
    # reference-only edge carries a bounded document instead: its logical
    # payload credit must retain the original channel ceiling. Actual document
    # encoding and PeerBuffers still use the endpoint's unchanged work grant.
    channels = []
    for edge in selected:
        logical = edges[edge.edge_id]
        references = (edge.routing in {'forward', 'rebalance', 'broadcast', 'adaptive'}
            and nodes[logical.producer].kernel.configuration.get('output_carrier') == REF_CARRIER
            and nodes[logical.consumer].kernel.configuration.get('input_carrier') == REF_CARRIER)
        window = edge.credit_bytes if references else min(
            edge.credit_bytes, owners[logical.producer].work_buffer_bytes,
            owners[logical.consumer].work_buffer_bytes)
        channels.append(replace(edge, distribution=routed[edge.edge_id], credit_bytes=window))
    return tuple(bound), tuple(channels)


def validate_layouts(graph, physical):
    """Check the sealed claims against original operations and actual routes."""
    outputs, routed, _ = infer_layouts(graph, physical.stages, physical.exchanges)
    nodes = {node.occurrence_id: node for node in graph.nodes}
    # Older v8/v9 plans declared every multi-input Join output unknown.
    # Re-derive that entire graph, never combine old and new claims per edge.
    # Both paths validate original requirements, partitions and actual routes.
    if any(nodes[occ].kernel.kind == 'join' and outputs[occ].kind == 'hash'
           and stage.output_distributions.get(occ) == _plain(stage.partitions)
           for stage in physical.stages for occ in stage.occurrences):
        outputs, routed, _ = infer_layouts(graph, physical.stages, physical.exchanges, _legacy_joins=True)
    channels = {edge.edge_id: edge for edge in physical.exchanges}
    for edge in graph.edges:
        selected = channels[edge.edge_id]
        incoming = nodes[edge.consumer].kernel.configuration.get('graph_route')
        outgoing = nodes[edge.producer].kernel.configuration.get('graph_route')
        if incoming is not None:
            expected = incoming['routing']
            keys = (('graph_reader',) if expected == 'target' else
                    tuple(incoming['key_fields']) if expected == 'hash' else ())
            if selected.routing != expected or selected.keys != keys:
                raise DataflowError('INVALID_CONTRACT', 'Selected edge differs from declared graph routing')
        if outgoing is not None:
            reader = nodes[edge.consumer].kernel.configuration.get('graph_reader')
            if (reader not in outgoing['reader_ids'] or selected.producer_partitions != (reader,)
                    or selected.routing != 'forward' or selected.keys):
                raise DataflowError('INVALID_CONTRACT', 'Selected edge differs from declared graph routing')
    for stage in physical.stages:
        expected = {occ: outputs[occ] for occ in stage.occurrences}
        if (stage.output_distributions != expected
                or stage.instance_resident_bytes != instance_residency(graph, stage)
                or stage.resident_bytes < stage.profile.requests['memory_bytes']):
            raise DataflowError('INVALID_CONTRACT', 'Stage layout or fixed memory differs from original facts')
    for edge in physical.exchanges:
        if edge.distribution != routed[edge.edge_id]:
            raise DataflowError('INVALID_CONTRACT', 'Exchange distribution differs from its actual route')
