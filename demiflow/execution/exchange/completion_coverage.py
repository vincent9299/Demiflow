"""Exact bounded exchange ranges carried by natural work completion.

These values augment the original channel evidence. They are not live delivery
state, a second completion authority, or a new recovery carrier.
"""
from collections.abc import Mapping

from ..contracts import local_boundary as contract
from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document


def decode_completion_coverage(value, *, bounds):
    """Normalize the two closed lists using the original stream/range codecs."""
    if not isinstance(value, Mapping) or set(value) != {'inputs', 'outputs'}:
        raise DataflowError('INVALID_CONTRACT', 'Completion requires closed exact input/output coverage')
    result, blocks = {}, set()
    for direction in ('inputs', 'outputs'):
        values = value[direction]
        if not isinstance(values, (tuple, list)) or len(values) > bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion stream coverage exceeds its original window')
        entries, seen = [], set()
        for item in values:
            if not isinstance(item, Mapping) or set(item) != {'stream', 'coverage'}:
                raise DataflowError('INVALID_CONTRACT', 'Completion stream coverage is not closed')
            stream = contract.decode_checkpoint_stream(item['stream'], bounds=bounds)
            coverage = contract.decode_checkpoint_coverage(item['coverage'], bounds=bounds)
            if stream['kind'] != 'edge' or coverage['kind'] != 'edge':
                raise DataflowError('INVALID_CONTRACT', 'Channel completion requires original edge ranges')
            key = contract.checkpoint_stream_id(stream)
            if key in seen:
                raise DataflowError('INVALID_CONTRACT', 'Completion repeats one original stream')
            seen.add(key)
            blocks.update(block['delivery_id'] for block in coverage['blocks'])
            if len(blocks) > bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Completion exact blocks exceed their joint window')
            entries.append(dict(stream=thaw_json(stream), coverage=thaw_json(coverage)))
        result[direction] = sorted(entries, key=lambda item: contract.checkpoint_stream_id(item['stream']))
    document(result, min(bounds.max_control_bytes, bounds.max_state_bytes))
    return result


def project_completion_coverage(value, *, specs, bounds):
    """Split one original work's bounded ranges into its existing channels."""
    value = decode_completion_coverage(value, bounds=bounds)
    by_edge = {spec.edge_id: spec for spec in specs}
    result = {spec.channel_id: dict(inputs=[], outputs=[]) for spec in specs}
    for direction, entries in value.items():
        for item in entries:
            spec = by_edge.get(item['stream']['edge_id'])
            if spec is None:
                raise DataflowError('FENCED', 'Completion coverage names an unowned channel')
            result[spec.channel_id][direction].append(item)
    return result


def validate_completion_coverage(value, *, spec, partition, bounds):
    """Check every sealed stream, including empty streams, in the real direction."""
    value = decode_completion_coverage(value, bounds=bounds)
    for direction in ('inputs', 'outputs'):
        expected = set()
        if direction == 'inputs' and partition in spec.consumer_partitions:
            expected = {(producer, partition) for producer in spec.producer_partitions}
        if direction == 'outputs' and partition in spec.producer_partitions:
            targets = spec.consumer_partitions
            if spec.routing == 'forward':
                targets = (spec.consumer_partitions[spec.producer_partitions.index(partition)],)
            expected = {(partition, target) for target in targets}
        observed = set()
        for item in value[direction]:
            stream = item['stream']
            if (stream['edge_id'], stream['route_epoch']) != (spec.edge_id, spec.route_epoch):
                raise DataflowError('FENCED', 'Completion exact range changes its original channel or route')
            observed.add((stream['producer_partition'], stream['target_partition']))
        if observed != expected:
            raise DataflowError('FENCED', 'Completion exact ranges omit or add a sealed stream')
    return value
