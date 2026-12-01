"""Derive layouts from the selected graph and routes without reading data."""
from dataclasses import replace
from collections.abc import Mapping

from demiflow.execution.contracts.dataflow import Distribution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.distribution import SCHEMA, HASH_FUNCTION


def _plain(partitions, *, order='none'):
    return Distribution(SCHEMA, 'single' if len(partitions) == 1 else 'unknown',
                        tuple(partitions), order=order)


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
    keep = kind in {'FilterOp', 'RandomSampleOp', 'LimitOp', 'WriteOp'} or node.kind == 'terminal'
    keys = incoming.keys
    facts = spec.configuration.get('execution_contract', {})
    lineage = facts.get('field_lineage')
    if kind == 'DropColumnsOp':
        keep = not set(keys).intersection(spec.configuration['columns'])
    elif kind == 'AddColumnOp':
        keep = spec.configuration['column'] not in keys
    elif kind == 'RenameColumnsOp':
        names = spec.configuration['names']
        if not isinstance(names, Mapping):
            return _plain(output_partitions)
        keys = tuple(names.get(key, key) for key in keys)
        keep = len(keys) == len(set(keys))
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
    if spec.routing == 'broadcast':
        return Distribution(SCHEMA, 'unknown', partitions)
    if len(partitions) == 1:
        return _plain(partitions)
    if spec.routing == 'rebalance':
        return Distribution(SCHEMA, 'round_robin', partitions)
    return _plain(partitions)


def infer_layouts(graph, stages, exchanges):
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
            layout = routed_distribution(outputs[edge.producer], channels[edge.edge_id],
                                         requirements.get(edge.input_port, {}))
            inputs[edge.input_port] = routed[edge.edge_id] = layout
        outputs[occ] = infer_output_distribution(node, inputs, output_partitions=owners[occ].partitions)
    return outputs, routed
