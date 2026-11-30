"""Roll an ACK-proved finite range certificate without retaining old bodies."""
from ..contracts import local_boundary as contract
from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError


def empty_prefix():
    """Return an explicit empty certificate for an original first boundary."""
    return dict(inputs=[], outputs=[], output_positions=[])


def has_prefix(value):
    """Whether this decoded certificate claims any earlier confirmed progress."""
    return (any(item['rows'] for name in ('inputs', 'outputs') for item in value[name])
            or any(item['end_output'] for item in value['output_positions']))


def prefix_maps(value):
    """Index decoded certificates by their original stream identity."""
    return {name: {contract.checkpoint_stream_id(item['stream']): item for item in value[name]}
            for name in ('inputs', 'outputs')}


def covered_by_prefix(block, prefix):
    """Whether the complete block lies below an already authenticated prefix."""
    return prefix is not None and block['last_route_sequence'] < prefix['through_route']


def prove_stream_ranges(produced, consumed, producer_prefixes, consumer_prefixes):
    """Compare exact new members and original certified counts in both directions."""
    def fail(message):
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary proof: ' + message)
    def count(block):
        return sum(end - start for start, end in block['rows'])
    def exact(actual, expected):
        return (actual is not None and contract.checkpoint_block_matches(actual, expected)
                and contract.checkpoint_ranges_contain(actual['rows'], expected['rows']))
    streams = set(produced) | set(consumed) | set(producer_prefixes) | set(consumer_prefixes)
    for stream in streams:
        original, accounted = produced.get(stream, {}), consumed.get(stream, {})
        pp, cp = producer_prefixes.get(stream), consumer_prefixes.get(stream)
        for block in original.values():
            if not covered_by_prefix(block, cp) and not exact(accounted.get(block['delivery_id']), block):
                fail('producer has a missing downstream processed/pending/gap range')
        for block in accounted.values():
            if not covered_by_prefix(block, pp) and not exact(original.get(block['delivery_id']), block):
                fail('consumer boundary is ahead of its original producer frontier')
        ptotal = (pp['rows'] if pp else 0) + sum(map(count, original.values()))
        ctotal = (cp['rows'] if cp else 0) + sum(map(count, accounted.values()))
        if ptotal != ctotal:
            fail('confirmed prefix and explicit members do not conserve routed rows')
        pmax = max([pp['through_route'] if pp else 0] + [v['last_route_sequence'] + 1 for v in original.values()])
        cmax = max([cp['through_route'] if cp else 0] + [v['last_route_sequence'] + 1 for v in accounted.values()])
        if pmax != cmax:
            fail('confirmed prefix exceeds the actual original stream extent')


def next_boundary_prefix(boundary, *, bounds):
    """Project only fully proved blocks after aggregate proof has succeeded.

    Pending/gap/partial members block input advancement. Output counts come
    from exact issued block members, never route-coordinate subtraction.
    """
    old = thaw_json(boundary.get('prefix', empty_prefix()))
    values = prefix_maps(old)
    result = dict(inputs=[], outputs=[], output_positions=[])
    blockers = {}
    for item in (*boundary['pending_inputs'], *boundary['gaps']):
        if item['stream']['kind'] != 'edge' or item['coverage']['kind'] == 'finite':
            continue
        stream = contract.checkpoint_stream_id(item['stream'])
        first = min((block['first_route_sequence'] for block in item['coverage']['blocks']), default=2**63-1)
        blockers[stream] = min(blockers.get(stream, first), first)
    for item in boundary['inputs']:
        if item['stream']['kind'] != 'edge' or item['coverage']['kind'] == 'finite':
            continue
        key = contract.checkpoint_stream_id(item['stream'])
        value = dict(values['inputs'].get(key, dict(stream=thaw_json(item['stream']), through_route=0, rows=0)))
        for block in item['coverage']['blocks']:
            if (block['first_route_sequence'] >= blockers.get(key, 2**63-1)
                    or list(map(list, block['rows'])) != [[0, block['row_count']]]):
                break
            value['through_route'] = block['last_route_sequence'] + 1
            value['rows'] += block['row_count']
        if value['rows']:
            result['inputs'].append(value)
    outputs, positions = dict(values['outputs']), {}
    for output in boundary['outputs']:
        key = tuple(output[name] for name in ('occurrence_id', 'partition_id', 'output_port'))
        positions[key] = max(positions.get(key, 0), output['end_output'])
        for item in output['blocks']:
            key = contract.checkpoint_stream_id(item['stream'])
            if list(map(list, item['block']['rows'])) != [[0, item['block']['row_count']]]:
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Output prefix requires whole original emitted blocks')
            value = dict(outputs.get(key, dict(stream=thaw_json(item['stream']), through_route=0, rows=0)))
            value['through_route'] = max(value['through_route'], item['block']['last_route_sequence'] + 1)
            value['rows'] += item['block']['row_count']
            outputs[key] = value
    result['outputs'] = [item for item in outputs.values() if item['rows']]
    result['output_positions'] = [dict(occurrence_id=key[0], partition_id=key[1], output_port=key[2], end_output=end)
                                  for key, end in sorted(positions.items()) if end]
    for name in ('inputs', 'outputs'):
        result[name].sort(key=lambda item: contract.checkpoint_stream_id(item['stream']))
    return contract.decode_checkpoint_prefix(result, bounds=bounds)
