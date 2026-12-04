"""Closed worker frontiers and explicit durable reference roles.

This validates shape only. Worker and checkpoint owners still prove membership,
processing/EOI and original delivery identity against the sealed graph.
"""
from .dataflow import ArtifactRef
from .dataflow_errors import DataflowError
from .recovery_contract import document, identifier
from .transport import validate_transfer_payload

WORKER_FRONTIER_V5 = 'demiflow.worker-frontier.v5'
WORKER_FRONTIER_V3 = 'demiflow.worker-frontier.v3'
WORKER_FRONTIER_V6 = 'demiflow.worker-frontier.v6'
WORKER_FRONTIER_V7 = 'demiflow.worker-frontier.v7'
_FIELDS = frozenset({'schema', 'nodes', 'splits', 'inputs', 'finished_ports',
    'closed_inputs', 'closed_outputs', 'durable_deliveries', 'emitted_eoi',
    'metrics', 'event_sequence', 'consumed_deliveries', 'memory_frontiers',
    'transport_tails', 'finite_reads'})


def _bad(message):
    raise DataflowError('INVALID_CONTRACT', 'Worker frontier: ' + message)


def _integer(value):
    if type(value) is not int or not 0 <= value < 2**63:
        _bad('counter must be a nonnegative int63')


def _ids(values):
    if type(values) is not list:
        _bad('identity list must be an array')
    for value in values:
        identifier(value)
    if values != sorted(set(values)):
        _bad('identity list must be sorted and unique')


def _mapping(value):
    if type(value) is not dict:
        _bad('expected a closed metadata map')
    for key in value:
        identifier(key)


def _counters(value):
    _mapping(value)
    for row in value.values():
        _mapping(row)
        for entry in row.values():
            _integer(entry)


def worker_frontier_roots(value, *, bounds):
    """Validate v5/v6/v7 and return only declared block and finite-input ArtifactRefs.

    Unknown fields, live peers and reference-shaped business dictionaries do
    not create material ownership. Every nested item shares the original
    state-byte and structural bounds; no store or user callback is accessed.
    """
    from .dataflow_codec import _walk_budget
    document(value, bounds.max_state_bytes)
    _walk_budget(value, bounds.max_depth)
    if type(value) is dict and value.get('schema') == WORKER_FRONTIER_V3:
        return _legacy_v3_roots(value, bounds=bounds)
    current = type(value) is dict and value.get('schema') == WORKER_FRONTIER_V7
    fields = _FIELDS | {'source_window_usage'} if current else _FIELDS
    if (type(value) is not dict or value.get('schema') not in (WORKER_FRONTIER_V5, WORKER_FRONTIER_V6, WORKER_FRONTIER_V7)
            or set(value) not in (fields, fields | {'fixed_key_batches'})):
        _bad('unknown fields or schema')
    if current:
        from .execution_shares import _validate_source_window_usage
        usage = value['source_window_usage']
        if type(usage) is not list or len(usage) > bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Source usage exceeds original pending-event bound')
        _validate_source_window_usage(usage)
    if 'fixed_key_batches' in value and value['fixed_key_batches'] is not True:
        _bad('fixed-key marker must be explicit true')
    for name in ('nodes', 'splits', 'finished_ports', 'closed_inputs', 'closed_outputs', 'emitted_eoi'):
        _ids(value[name])
    inputs = value['inputs']
    if type(inputs) is not list or any(type(pair) is not list or len(pair) != 2 for pair in inputs):
        _bad('input pairs must be an array of pairs')
    for pair in inputs:
        for entry in pair:
            identifier(entry)
    if inputs != [list(pair) for pair in sorted(set(tuple(pair) for pair in inputs))]:
        _bad('input pairs must be sorted and unique')
    _integer(value['event_sequence'])
    _counters(value['metrics'])
    fields = {'rows_input', 'rows_output'} if value['schema'] == WORKER_FRONTIER_V5 else {'rows_output'}
    if any(set(row) != fields for row in value['metrics'].values()):
        _bad('metric fields differ from the explicit frontier schema')
    for name in ('memory_frontiers', 'transport_tails'):
        _counters(value[name])
    _mapping(value['consumed_deliveries'])
    for channel in value['consumed_deliveries'].values():
        identifier(channel)
    refs = {}
    _mapping(value['durable_deliveries'])
    for delivery, payload in value['durable_deliveries'].items():
        block = validate_transfer_payload(payload)
        if payload['delivery_id'] != delivery or block.artifact is None or block.peer is not None:
            _bad('durable delivery requires its original reliable artifact')
        refs[block.artifact] = None
    _mapping(value['finite_reads'])
    for state in value['finite_reads'].values():
        if type(state) is not dict or set(state) != {'seal_ref', 'positions'}:
            _bad('finite input frontier fields changed')
        if type(state['seal_ref']) is not dict or set(state['seal_ref']) != {
                'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
            _bad('finite input must retain its original typed seal reference')
        refs[ArtifactRef(**state['seal_ref'])] = None
        _mapping(state['positions'])
        for position in state['positions'].values():
            _integer(position)
    return tuple(refs)


def _legacy_v3_roots(value, *, bounds):
    """Read the six actual v3 writer families without inventing resume facts."""
    from .dataflow import _sha256
    base = {'schema', 'nodes', 'splits', 'inputs', 'closed_inputs', 'closed_outputs'}
    durable = base | {'durable_deliveries', 'emitted_eoi', 'metrics', 'event_sequence', 'consumed_deliveries'}
    ports = durable | {'finished_ports'}
    memory = ports | {'memory_frontiers'}
    finite = memory | {'finite_reads'}
    if set(value) not in (base, durable, ports, memory, finite, finite | {'fixed_key_batches'}):
        _bad('unknown original v3 writer field family')
    if 'fixed_key_batches' in value and value['fixed_key_batches'] is not True:
        _bad('original fixed-key marker must be true')
    for name in ('nodes', 'splits', 'closed_inputs', 'closed_outputs', 'finished_ports', 'emitted_eoi'):
        if name in value:
            _ids(value[name])
    inputs = value['inputs']
    if type(inputs) is not list or any(type(pair) is not list or len(pair) != 2 for pair in inputs):
        _bad('original v3 inputs must be pairs')
    for pair in inputs:
        for item in pair:
            identifier(item)
    if inputs != [list(pair) for pair in sorted(set(tuple(pair) for pair in inputs))]:
        _bad('original v3 input pairs must be sorted and unique')
    if set(value) == base:
        return ()
    _integer(value['event_sequence'])
    _counters(value['metrics'])
    if any(set(row) != {'rows_input', 'rows_output'} for row in value['metrics'].values()):
        _bad('original v3 metrics require input and output row counters')
    consumed = value['consumed_deliveries']
    if type(consumed) is list:
        _ids(consumed)
        for delivery in consumed:
            _sha256(delivery, 'Original consumed delivery')
    elif 'finite_reads' in value:
        _mapping(consumed)
        for delivery, channel in consumed.items():
            _sha256(delivery, 'Original consumed delivery')
            identifier(channel)
    else:
        _bad('original v3 consumed deliveries require their writer representation')
    if 'memory_frontiers' in value:
        _counters(value['memory_frontiers'])
    refs = {}
    deliveries = value['durable_deliveries']
    _mapping(deliveries)
    if len(deliveries) > bounds.max_pending_events:
        _bad('original durable deliveries exceed pending bound')
    fields = {'delivery_id', 'producer_partition', 'target_partition', 'edge_id', 'record_id',
              'sequence', 'route_epoch', 'route_sequence', 'ref'}
    for delivery, payload in deliveries.items():
        if type(payload) is not dict or payload.keys() != fields or payload['delivery_id'] != delivery:
            _bad('original durable delivery requires exactly its nine fields')
        for name in ('delivery_id', 'edge_id', 'record_id'):
            _sha256(payload[name], 'Original durable ' + name)
        for name in ('producer_partition', 'target_partition'):
            identifier(payload[name])
        for name in ('sequence', 'route_epoch', 'route_sequence'):
            _integer(payload[name])
        ref = _legacy_ref(payload['ref'])
        if ref.media_type != 'application/x-demiflow-record-v3':
            _bad('original durable delivery requires its bare record-v3 artifact')
        refs[ref] = None
    reads = value.get('finite_reads', {})
    _mapping(reads)
    if len(reads) > bounds.max_edges:
        _bad('original finite reads exceed edge bound')
    for state in reads.values():
        if type(state) is not dict or state.keys() != {'seal_ref', 'positions'}:
            _bad('original finite read requires seal and producer positions')
        refs[_legacy_ref(state['seal_ref'])] = None
        _mapping(state['positions'])
        for position in state['positions'].values():
            _integer(position)
    return tuple(refs)


def _legacy_ref(value):
    if type(value) is not dict or value.keys() != {'store_id', 'key', 'digest', 'size_bytes', 'media_type'}:
        _bad('original material requires its exact ArtifactRef fields')
    return ArtifactRef(**value)


def worker_frontier_source_window_usage(value, *, bounds):
    """Read explicit source facts after the original full frontier validation.

    The checkpoint owner still authenticates this frontier's state member,
    original work/source cursors and actual ACK. Older absence is unknown.
    """
    worker_frontier_roots(value, bounds=bounds)
    if value['schema'] != WORKER_FRONTIER_V7:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Original frontier has no source window usage proof')
    from .execution_shares import decode_source_window_usage
    return decode_source_window_usage(value['source_window_usage'], bounds=bounds)
