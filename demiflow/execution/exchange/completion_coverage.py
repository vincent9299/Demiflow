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
    if not isinstance(value, Mapping) or set(value) not in ({'inputs', 'outputs', 'prefix'}, {'inputs', 'outputs', 'prefix', 'unused_inputs'}):
        raise DataflowError('INVALID_CONTRACT', 'Completion requires closed exact input/output coverage')
    prefix = contract.decode_checkpoint_prefix(value['prefix'], bounds=bounds)
    result, blocks = {'prefix': thaw_json(prefix)}, set()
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
            if stream['kind'] != 'edge' or coverage['kind'] not in ('edge', 'finite'):
                raise DataflowError('INVALID_CONTRACT', 'Channel completion requires original edge ranges')
            key = contract.checkpoint_stream_id(stream)
            if key in seen:
                raise DataflowError('INVALID_CONTRACT', 'Completion repeats one original stream')
            seen.add(key)
            blocks.update(block['delivery_id'] for block in coverage.get('blocks', ()))
            if len(blocks) > bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Completion exact blocks exceed their joint window')
            entries.append(dict(stream=thaw_json(stream), coverage=thaw_json(coverage)))
        result[direction] = sorted(entries, key=lambda item: contract.checkpoint_stream_id(item['stream']))
    if 'unused_inputs' in value:
        from .finite_unused import decode_unused_inputs
        result['unused_inputs'] = decode_unused_inputs(value['unused_inputs'], inputs=result['inputs'], bounds=bounds)
    document(result, min(bounds.max_control_bytes, bounds.max_state_bytes))
    return result


def project_completion_coverage(value, *, specs, bounds):
    """Split one original work's bounded ranges into its existing channels."""
    value = decode_completion_coverage(value, bounds=bounds)
    by_edge = {spec.edge_id: spec for spec in specs}
    result = {spec.channel_id: dict(inputs=[], outputs=[]) for spec in specs}
    for direction in ('inputs', 'outputs'):
        for item in value[direction]:
            spec = by_edge.get(item['stream']['edge_id'])
            if spec is None:
                raise DataflowError('FENCED', 'Completion coverage names an unowned channel')
            result[spec.channel_id][direction].append(item)
    if 'unused_inputs' in value:
        for spec in specs:
            result[spec.channel_id]['unused_inputs'] = [item for item in value['unused_inputs']
                if item['stream']['edge_id'] == spec.edge_id]
    for spec in specs:
        result[spec.channel_id]['prefix'] = {
            name: [item for item in value['prefix'][name] if item['stream']['edge_id'] == spec.edge_id]
            for name in ('inputs', 'outputs')}
        result[spec.channel_id]['prefix']['output_positions'] = []
    return result


def validate_completion_coverage(value, *, spec, partition, bounds):
    """Check every sealed stream, including empty streams, in the real direction."""
    value = decode_completion_coverage(value, bounds=bounds)
    from .streams import exchange_stream_producers, exchange_stream_targets
    for direction in ('inputs', 'outputs'):
        prefixes = {contract.checkpoint_stream_id(item['stream']): item for item in value['prefix'][direction]}
        actual = {contract.checkpoint_stream_id(item['stream']): item for item in value[direction]}
        if not prefixes.keys() <= actual.keys():
            raise DataflowError('FENCED', 'Completion prefix has no original exact stream')
        for key, item in actual.items():
            if (item['coverage']['kind'] == 'finite') != (spec.mode == 'finite_sealed'):
                raise DataflowError('FENCED', 'Completion coverage uses another channel coordinate space')
            if item['coverage']['kind'] == 'finite':
                if key in prefixes:
                    raise DataflowError('FENCED', 'Finite manifest ranges cannot acquire route prefixes')
                continue
            if item['coverage']['through_route'] != prefixes.get(key, {}).get('through_route', 0):
                raise DataflowError('FENCED', 'Completion range differs from its explicit prefix certificate')
        expected = set()
        if direction == 'inputs' and partition in spec.consumer_partitions:
            expected = {(producer, partition) for producer in exchange_stream_producers(spec, partition)}
        if direction == 'outputs' and partition in spec.producer_partitions:
            targets = exchange_stream_targets(spec, partition)
            expected = {(partition, target) for target in targets}
        observed = set()
        for item in value[direction]:
            stream = item['stream']
            if (stream['edge_id'], stream['route_epoch']) != (spec.edge_id, spec.route_epoch):
                raise DataflowError('FENCED', 'Completion exact range changes its original channel or route')
            observed.add((stream['producer_partition'], stream['target_partition']))
        if observed != expected:
            raise DataflowError('FENCED', 'Completion exact ranges omit or add a sealed stream')
    if value['prefix']['output_positions']:
        raise DataflowError('INVALID_CONTRACT', 'Channel projection cannot add logical port positions')
    return value
