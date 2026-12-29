"""Closed transport descriptions; no allocation, connection or grant authority.

Endpoints describe observed processes. A peer locator is valid only inside its
attempt; an ArtifactRef remains the existing durable representation. Live
buffers and their owners deliberately have no wire representation here.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
import re
from typing import TYPE_CHECKING

from .dataflow_errors import DataflowError

if TYPE_CHECKING:
    from .dataflow import ArtifactRef


SINGLE_ROUTE_BINDING = 'demiflow.transport_binding.v5'
CARRIERS = frozenset({'local_ref', 'local_channel', 'shm', 'tcp'})
FORMATS = frozenset({'records', 'record_frames', 'buffer_views'})
TERMINAL_ROUTE_EPOCH = 0  # Explicitly no ExchangeSpec edge, never plan_revision.
_PEER_FIELDS = frozenset({'schema', 'producer', 'key', 'format', 'bytes',
    'body_bytes', 'sha256', 'layout', 'offers', 'tcp', 'local', 'max_batch_records'})
_ENDPOINT_FIELDS = frozenset({'allocation_id', 'controller_id', 'boot_id',
    'host_id', 'process_key', 'sharing_domain', 'carriers', 'formats'})


def _fail(message):
    raise DataflowError('INVALID_CONTRACT', message)


def _integer(value, label, *, minimum=0, maximum=2**63 - 1):
    if type(value) is not int or not minimum <= value <= maximum:
        _fail(label + ' must be a bounded integer')


def _text(value, label, *, maximum=256):
    if type(value) is not str or not 0 < len(value) <= maximum or '\x00' in value:
        _fail(label + ' must be bounded nonempty text')


def _choices(value, label, choices):
    if (type(value) is not tuple or not value or len(value) > len(choices)
            or any(type(item) is not str or item not in choices for item in value)
            or len(set(value)) != len(value)):
        _fail(label + ' must be a nonempty unique capability tuple')


def _validate_endpoint_fields(value):
    if (value['allocation_id'] is None) == (value['controller_id'] is None):
        _fail('transport endpoint requires exactly one worker/controller identity')
    for name in ('allocation_id', 'controller_id', 'sharing_domain'):
        if value[name] is not None:
            _text(value[name], 'TransportEndpoint.' + name)
    for name in ('boot_id', 'host_id', 'process_key'):
        _text(value[name], 'TransportEndpoint.' + name)
    for name, choices in (('carriers', CARRIERS), ('formats', FORMATS)):
        members = value[name]
        if type(members) not in (tuple, list) or len(members) > len(choices):
            _fail('transport capability must be a bounded array')
        _choices(tuple(members), 'TransportEndpoint.' + name, choices)
    if 'shm' in value['carriers'] and value['sharing_domain'] is None:
        _fail('shared transport requires an observed sharing domain')
    if tuple(value['formats']) == ('records',) and not set(value['carriers']) <= {'local_ref', 'local_channel'}:
        _fail('records-only endpoints cannot advertise network/shared buffers')


@dataclass(frozen=True)
class EndpointBindingSnapshot:
    """Passive original host facts; no grant, installation or started inference."""
    worker_identity: tuple[str, str]
    installed_transport: TransportEndpoint | None
    work: tuple[str, int, str] | None
    work_started: bool

    def __post_init__(self):
        if type(self.worker_identity) is not tuple or len(self.worker_identity) != 2:
            _fail('Endpoint worker identity requires allocation and boot')
        for value in self.worker_identity:
            _text(value, 'Endpoint worker identity')
        endpoint = self.installed_transport
        if endpoint is not None and (type(endpoint) is not TransportEndpoint
                or (endpoint.allocation_id, endpoint.boot_id) != self.worker_identity):
            _fail('Installed transport differs from original worker identity')
        if self.work is not None:
            if type(self.work) is not tuple or len(self.work) != 3:
                _fail('Endpoint work requires work, epoch and partition')
            _text(self.work[0], 'Endpoint work id')
            _integer(self.work[1], 'Endpoint work epoch')
            _text(self.work[2], 'Endpoint partition')
        if type(self.work_started) is not bool or self.work_started and self.work is None:
            _fail('Started requires the exact original work')


@dataclass(frozen=True)
class TransportEndpoint:
    """Observed physical identity; capability offers do not authorize a reader."""

    allocation_id: str | None
    controller_id: str | None
    boot_id: str
    host_id: str
    process_key: str
    sharing_domain: str | None
    carriers: tuple[str, ...]
    formats: tuple[str, ...]

    def __post_init__(self):
        if type(self.carriers) is not tuple or type(self.formats) is not tuple:
            _fail('TransportEndpoint capabilities must be immutable tuples')
        _validate_endpoint_fields(vars(self))

    @property
    def identity(self):
        """Project the one physical reader key without creating authorization."""
        kind = 'worker' if self.allocation_id is not None else 'controller'
        return kind, self.allocation_id or self.controller_id, self.boot_id, self.process_key


def same_process(left, right):
    """Two observed endpoints share a process only on the same host."""
    return left.host_id == right.host_id and left.process_key == right.process_key


def valid_peer_ipv4(value):
    from ipaddress import IPv4Address
    try:
        address = IPv4Address(value)
    except ValueError:
        return False
    return (str(address) == value and not (address.is_unspecified or address.is_loopback
            or address.is_multicast or address.is_reserved or address.is_link_local))


@dataclass(frozen=True)
class PeerControlHost:
    """Attempt-local observation matched to a trusted deployment, never a grant."""

    host_id: str
    domain: str
    ipv4: str
    host_birth: str
    runtime_revision: str

    def __post_init__(self):
        for key, value in vars(self).items():
            _text(value, key)
        if not valid_peer_ipv4(self.ipv4):
            _fail('Peer control requires a specific remote IPv4 address')


def endpoint_document(endpoint):
    """Return the closed JSON projection used by locators and control bindings."""
    if type(endpoint) is not TransportEndpoint:
        _fail('transport endpoint must be an exact validated endpoint')
    return {name: list(value) if type(value) is tuple else value
            for name in _ENDPOINT_FIELDS for value in (getattr(endpoint, name),)}


def endpoint_from_document(value):
    """Validate the same closed endpoint projection in nested descriptions."""
    if not isinstance(value, Mapping) or set(value) != _ENDPOINT_FIELDS:
        _fail('transport endpoint has unexpected fields')
    fields = dict(value)
    for name in ('carriers', 'formats'):
        if type(fields[name]) not in (list, tuple):
            _fail('transport capability must be an array')
        fields[name] = tuple(fields[name])
    return TransportEndpoint(**fields)


def validate_peer_locator(value, *, row_count=None):
    """Return the observed producer after validating its original locator."""
    producer = _validate_peer_locator_document(value, row_count=row_count)
    return endpoint_from_document(producer)


def _validate_peer_locator_document(value, *, row_count=None):
    """Check a peer v2 description without trusting its address or opening it."""
    if not isinstance(value, Mapping) or set(value) != _PEER_FIELDS:
        _fail('peer locator must use the complete v2 closed fields')
    if value['schema'] != 'demiflow.peer.v2':
        _fail('unsupported peer locator schema')
    producer = value['producer']
    if not isinstance(producer, Mapping) or set(producer) != _ENDPOINT_FIELDS:
        _fail('transport endpoint has unexpected fields')
    _validate_endpoint_fields(producer)
    if type(value['key']) is not str or re.fullmatch('[0-9a-f]{32}', value['key']) is None:
        _fail('peer locator requires an opaque 128-bit key')
    if type(value['format']) is not str or value['format'] not in FORMATS:
        _fail('unsupported peer format')
    offers = value['offers']
    if type(offers) not in (list, tuple):
        _fail('peer offers must be an array')
    _choices(tuple(offers), 'peer.offers', CARRIERS)
    if not set(offers) <= set(producer['carriers']) or value['format'] not in producer['formats']:
        _fail('peer representation exceeds producer capabilities')
    for field in ('bytes', 'body_bytes'):
        _integer(value[field], 'peer.' + field)
    _integer(value['max_batch_records'], 'peer.max_batch_records', minimum=1, maximum=32)
    if value['format'] == 'records':
        if (value['layout'] is not None or value['sha256'] is not None
                or not set(offers) <= {'local_ref', 'local_channel'}):
            _fail('record references cannot carry encoded/network representations')
    else:
        if type(value['sha256']) is not str or re.fullmatch('[0-9a-f]{64}', value['sha256']) is None:
            _fail('encoded peer body requires its original checksum')
        if value['format'] == 'record_frames':
            if value['layout'] is not None or value['bytes'] != value['body_bytes']:
                _fail('record frame size/layout is inconsistent')
        else:
            from .buffer_layout import validate_buffer_layout, _layout_budget
            validate_buffer_layout(value['layout'], row_count=row_count)
            body_size = sum(item['length'] for item in value['layout']['buffers'])
            if (body_size != value['body_bytes']
                    or _layout_budget(value['layout'], None) + body_size != value['bytes']):
                _fail('native peer byte sizes differ from its layout')
    for name, keys in (('tcp', {'host', 'port', 'token'}), ('local', {'path', 'token'})):
        address = value[name]
        if address is None:
            if ('tcp' if name == 'tcp' else 'shm') in offers:
                _fail('offered carrier has no address')
            continue
        if not isinstance(address, Mapping) or set(address) != keys:
            _fail('peer address has unexpected fields')
        _text(address['token'], 'peer token', maximum=256)
        if name == 'tcp':
            _text(address['host'], 'peer host')
            _integer(address['port'], 'peer port', minimum=1, maximum=65535)
        else:
            _text(address['path'], 'peer Unix path', maximum=107)
    return producer


def reject_runtime_transport(value):
    """Reject live transport descriptions from an already bounded recovery tree."""
    from .buffer_layout import BufferBlock, BufferRowRef
    pending, count = [value], 0
    while pending:
        item = pending.pop()
        count += 1
        if count > 65536:
            raise DataflowError('BUDGET_EXCEEDED', 'recovery transport check exceeds structural bound')
        if type(item) in (TransportEndpoint, BufferBlock, BufferRowRef):
            _fail('live transport cannot enter a recovery image')
        if type(item) is TransferBlock:
            if item.peer is not None:
                _fail('live peer cannot enter a recovery image')
        elif isinstance(item, Mapping):
            if (item.get('schema') in ('demiflow.peer.v2', 'demiflow.transport_binding.v4', SINGLE_ROUTE_BINDING)
                    or 'peer_grant' in item or 'peer_address' in item
                    or item.get('schema') == 'demiflow.transfer_block.v1' and item.get('peer') is not None):
                _fail('live peer cannot enter a recovery image')
            pending.extend(item.values())
        elif type(item) in (list, tuple):
            pending.extend(item)


@dataclass(frozen=True)
class TransferBlock:
    """A bounded transport unit; never a business batch or a new work identity."""

    schema: str
    block_id: str
    row_count: int
    encoded_bytes: int
    artifact: ArtifactRef | None
    peer: Mapping | None

    def __post_init__(self):
        from .dataflow import ArtifactRef, _json_map, _sha256, thaw_json
        if self.schema != 'demiflow.transfer_block.v1':
            _fail('unsupported transfer block schema')
        _sha256(self.block_id, 'TransferBlock.block_id')
        _integer(self.row_count, 'TransferBlock.row_count')
        _integer(self.encoded_bytes, 'TransferBlock.encoded_bytes')
        if (self.row_count == 0) != (self.encoded_bytes == 0):
            _fail('transfer logical row/byte counts are inconsistent')
        if (self.artifact is None) == (self.peer is None):
            _fail('transfer requires exactly one artifact or peer')
        if self.artifact is not None and type(self.artifact) is not ArtifactRef:
            _fail('transfer artifact must be an original ArtifactRef')
        if self.peer is not None:
            validate_peer_locator(self.peer, row_count=self.row_count)
            object.__setattr__(self, 'peer', _json_map(thaw_json(self.peer), 'TransferBlock.peer'))


def transfer_document(block, *, bounds):
    """Project the one registered transfer DTO for a business control payload."""
    from .dataflow_codec import _project_payload
    if type(block) is not TransferBlock:
        _fail('block must be an exact TransferBlock')
    return _project_payload(block, 'TransferBlock', bounds=bounds)


def transfer_from_document(value):
    """Decode a nested transfer using the same closed wire field registry."""
    from .dataflow import thaw_json
    from .dataflow_codec import _validate_payload, _construct_payload
    document = thaw_json(value)
    _validate_payload(document, 'TransferBlock')
    return _construct_payload(document, 'TransferBlock')


def validate_control_limits(value):
    """Validate actual driver capacity facts; no lane or work is granted here."""
    if not isinstance(value, Mapping) or set(value) != {
            'control_bytes', 'ingress_bytes', 'raw_window_bytes', 'carrier'}:
        _fail('transport control limits have unexpected fields')
    for field in ('control_bytes', 'ingress_bytes', 'raw_window_bytes'):
        _integer(value[field], 'transport control.' + field)
    if type(value['carrier']) is not str or value['carrier'] not in {'thread', 'socket', 'wire'}:
        _fail('transport control carrier is not registered')
    if value['carrier'] == 'thread' and value['raw_window_bytes'] != 0:
        _fail('thread control has no encoded raw window')


def _control_address(value):
    from ipaddress import IPv4Address
    if not isinstance(value, Mapping) or set(value) != {'host', 'port'}:
        _fail('invalid peer control endpoint')
    try:
        if str(IPv4Address(value['host'])) != value['host']:
            _fail('invalid peer control host')
    except ValueError:
        _fail('invalid peer control host')
    _integer(value['port'], 'peer control port', minimum=1)
    if value['port'] > 65535:
        _fail('invalid peer control port')


def decode_transport_binding(command):
    """Validate an authenticated bind command; it does not grant that binding."""
    from .dataflow import _ident, _sha256, _json_map, thaw_json
    fields = {'kind', 'operation_id', 'producer', 'receiver', 'shared_allowed', 'routes'}
    versioned = isinstance(command, Mapping) and 'schema' in command
    if versioned:
        fields.add('schema')
        if command['schema'] not in ('demiflow.transport_binding.v2', 'demiflow.transport_binding.v3',
                                     'demiflow.transport_binding.v4', SINGLE_ROUTE_BINDING):
            _fail('unsupported transport binding schema')
        if command['schema'] in ('demiflow.transport_binding.v4', SINGLE_ROUTE_BINDING):
            fields.update(('peer_address', 'peer_grant'))
            _sha256(command.get('peer_grant'), 'peer control grant')
            if command.get('peer_address') is not None:
                _control_address(command['peer_address'])
            if not command.get('routes'):
                _fail('peer control requires actual work routes')
        if command['schema'] != 'demiflow.transport_binding.v2':
            fields.add('control_limits')
            validate_control_limits(command.get('control_limits'))
    if not isinstance(command, Mapping) or set(command) != fields or command['kind'] != 'bind_transport':
        _fail('bind_transport command has unexpected fields')
    _sha256(command['operation_id'], 'transport binding operation')
    producer = endpoint_from_document(command['producer'])
    receiver = None if command['receiver'] is None else endpoint_from_document(command['receiver'])
    if type(command['shared_allowed']) is not bool or type(command['routes']) not in (list, tuple):
        _fail('transport binding has invalid shared flag/routes')
    if receiver is None and (command['shared_allowed'] or command['routes']):
        _fail('endpoint initialization cannot grant a peer or route')
    if 'peer_grant' in command and (
            receiver is None or producer.controller_id is not None or receiver.controller_id is not None
            or (command['peer_address'] is None) != same_process(producer, receiver)
            or (producer.host_id != receiver.host_id and command['shared_allowed'])):
        _fail('Peer control transport differs from observed Worker locality')
    if command.get('schema') == SINGLE_ROUTE_BINDING and (
            len(command['routes']) != 1 or command['peer_address'] is None
            or command['control_limits']['carrier'] != 'socket'
            or producer.host_id != receiver.host_id or producer.process_key == receiver.process_key):
        _fail('single-route encoding requires a local inter-process socket')
    if len(command['routes']) > 65536:
        raise DataflowError('BUDGET_EXCEEDED', 'transport route metadata exceeds structural bound')
    routes, seen = [], set()
    route_fields = {'edge_id', 'route_epoch', 'target_partition', 'producer_work_id',
        'producer_assignment_epoch', 'receiver_work_id', 'receiver_assignment_epoch'}
    partitioned = versioned and command['schema'] != 'demiflow.transport_binding.v3'
    if partitioned:
        route_fields.add('producer_partition')
    for route in command['routes']:
        allowed = (route_fields, route_fields | {'producer_partition'}) if versioned and command['schema'] == 'demiflow.transport_binding.v3' else (route_fields,)
        if not isinstance(route, Mapping) or set(route) not in allowed:
            _fail('transport route has unexpected fields')
        for field in ('edge_id', 'producer_work_id', 'receiver_work_id'):
            _sha256(route[field], 'transport route.' + field)
        for field in ('producer_assignment_epoch', 'receiver_assignment_epoch'):
            _integer(route[field], 'transport route.' + field, minimum=1)
        _integer(route['route_epoch'], 'transport route epoch')
        _ident(route['target_partition'], 'transport target partition')
        if 'producer_partition' in route:
            _ident(route['producer_partition'], 'transport producer partition')
        key = tuple(route[field] for field in ('producer_work_id', 'producer_assignment_epoch',
                    'edge_id', 'target_partition', 'route_epoch'))
        if key in seen:
            _fail('transport binding repeats a logical route')
        seen.add(key)
        if receiver.controller_id is not None:
            _fail('controller reader cannot receive worker business routes')
        routes.append(_json_map(thaw_json(route), 'transport route'))
    return command['operation_id'], producer, receiver, command['shared_allowed'], tuple(routes)


def validate_transfer_payload(payload, *, terminal=False):
    """Check a normal block envelope; owners and monotone ranges stay in 11."""
    from .dataflow import _sha256, _ident
    fields = {'delivery_id', 'producer_partition', 'target_partition', 'edge_id',
              'route_epoch', 'block', 'first_route_sequence', 'last_route_sequence'}
    if not isinstance(payload, Mapping) or set(payload) != fields:
        _fail('transfer payload has unexpected fields')
    _sha256(payload['delivery_id'], 'delivery identity')
    _ident(payload['producer_partition'], 'producer partition')
    if terminal:
        if payload['edge_id'] is not None or payload['target_partition'] is not None:
            _fail('terminal block cannot claim a routed edge')
        if type(payload['route_epoch']) is not int or payload['route_epoch'] != TERMINAL_ROUTE_EPOCH:
            _fail('terminal block requires the no-edge route epoch')
    else:
        _sha256(payload['edge_id'], 'delivery edge')
        _ident(payload['target_partition'], 'target partition')
    _integer(payload['route_epoch'], 'delivery route epoch')
    block = payload['block'] if type(payload['block']) is TransferBlock else transfer_from_document(payload['block'])
    first, last = payload['first_route_sequence'], payload['last_route_sequence']
    if block.row_count:
        _integer(first, 'first route sequence')
        _integer(last, 'last route sequence')
        if last < first or block.row_count > last - first + 1:
            _fail('transfer row count exceeds its original routing interval')
        if terminal and block.row_count != last - first + 1:
            _fail('terminal row interval must be contiguous')
    elif first is not None or last is not None:
        _fail('empty transfer cannot invent a routing interval')
    return block


def validate_terminal_payload(payload):
    """Normal TransferBlock or the original finite Arrow artifact branch."""
    if isinstance(payload, Mapping) and 'block' in payload:
        return validate_transfer_payload(payload, terminal=True)
    from .dataflow import ArtifactRef, _sha256
    from .record_codec import _validate_artifact_ref
    fields = {'delivery_id', 'producer_partition', 'result_batch', 'rows', 'sequence', 'schema_ref'}
    if not isinstance(payload, Mapping) or set(payload) != fields:
        _fail('terminal has neither the common block nor original Arrow artifact fields')
    _sha256(payload['delivery_id'], 'terminal delivery')
    _text(payload['producer_partition'], 'terminal producer partition')
    _integer(payload['rows'], 'Arrow terminal rows', minimum=1)
    _integer(payload['sequence'], 'Arrow terminal first sequence')
    for name in ('result_batch', 'schema_ref'):
        value = payload[name]
        if not isinstance(value, Mapping) or set(value) != {'digest','size_bytes','store_id','key','media_type'}:
            _fail('Arrow terminal requires original typed artifact refs')
        _validate_artifact_ref(ArtifactRef(**value), 'Arrow terminal ' + name)
    return None


def validate_transport_ack(payload):
    """Check original consumer/producer ACK shapes without settling an owner."""
    from .dataflow import _sha256, _ident
    if not isinstance(payload, Mapping):
        _fail('transport acknowledgement must be a mapping')
    phase = payload.get('phase')
    if phase in ('queue_accepted', 'queue_deferred', 'receiver_capacity'):
        expected = {'schema', 'phase', 'revision'}
        if phase != 'receiver_capacity':
            expected |= {'delivery_id', 'producer_partition'}
        if set(payload) != expected or payload.get('schema') != 'demiflow.receiver_admission.v1':
            _fail('receiver admission acknowledgement has unexpected fields')
        _integer(payload['revision'], 'receiver admission revision', minimum=1)
        if phase != 'receiver_capacity':
            _sha256(payload['delivery_id'], 'receiver admission delivery')
            _ident(payload['producer_partition'], 'receiver admission producer')
        return
    expected = {'phase', 'delivery_id', 'producer_partition'}
    if phase == 'consumer':
        expected |= {'consumed_rows', 'admitted', 'released'}
    elif phase == 'producer_handed_off':
        expected |= {'park_receipt_id'}
    elif phase != 'producer_released':
        _fail('unknown transport acknowledgement phase')
    if set(payload) != expected:
        _fail('transport acknowledgement has unexpected fields')
    _sha256(payload['delivery_id'], 'acknowledgement delivery')
    _ident(payload['producer_partition'], 'acknowledgement producer partition')
    if phase == 'producer_handed_off':
        _sha256(payload['park_receipt_id'], 'independent custody receipt')
    if phase == 'consumer':
        _integer(payload['consumed_rows'], 'acknowledgement consumed rows')
        if type(payload['admitted']) is not bool or type(payload['released']) is not bool:
            _fail('acknowledgement flags must be bool')
        if payload['released'] and not payload['admitted']:
            _fail('released acknowledgement requires admission')


# Only values reconstructed from the installed unique route or the phase
# are implicit. Never compact a locator, a sequence, or a release decision.
_ADMISSION = {'schema': 'demiflow.receiver_admission.v1'}
_PEER_LAYOUTS = (
    ({}, ('producer_partition', 'target_partition', 'edge_id', 'route_epoch'),
     ('delivery_id', 'first_route_sequence', 'last_route_sequence', 'block')),
    ({'phase': 'consumer'}, ('producer_partition',), ('delivery_id', 'consumed_rows', 'admitted', 'released')),
    ({**_ADMISSION, 'phase': 'queue_accepted'}, ('producer_partition',), ('delivery_id', 'revision')),
    ({**_ADMISSION, 'phase': 'queue_deferred'}, ('producer_partition',), ('delivery_id', 'revision')),
    ({**_ADMISSION, 'phase': 'receiver_capacity'}, (), ('revision',)),
    ({'phase': 'stream_end'}, (), ('tail',)),
)
_PEER_CODES = {fixed.get('phase'): i for i, (fixed, _, _) in enumerate(_PEER_LAYOUTS)}


def encode_peer_frame(payload, *, route):
    code = _PEER_CODES.get(payload.get('phase'))
    if code is None:
        _fail('unknown single-route phase')
    fixed, implied, fields = _PEER_LAYOUTS[code]
    if (len(payload) != len(fixed) + len(implied) + len(fields)
            or any(payload.get(k) != v for k, v in fixed.items())
            or any(type(payload.get(k)) is not type(route[k]) or payload[k] != route[k] for k in implied)
            or any(k not in payload for k in fields)):
        _fail('frame differs from its installed single route')
    return json.dumps([code, *(payload[k] for k in fields)], separators=(',', ':'), allow_nan=False).encode()


def _unique_fields(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        _fail('repeated peer frame field')
    return obj


def decode_peer_frame(raw, *, route):
    # The Worker still validates the complete envelope and the live owner.
    try:
        values = json.loads(raw, object_pairs_hook=_unique_fields)
    except (ValueError, RecursionError):
        _fail('invalid single-route encoding')
    if (type(values) is not list or not values or type(values[0]) is not int
            or not 0 <= values[0] < len(_PEER_LAYOUTS)):
        _fail('invalid single-route phase')
    fixed, implied, fields = _PEER_LAYOUTS[values[0]]
    if len(values) != 1 + len(fields):
        _fail('unexpected single-route frame size')
    return {**fixed, **{k: route[k] for k in implied}, **dict(zip(fields, values[1:]))}


def validate_control_frame(payload):
    """The private lane accepts only DATA, reverse ACK or a checked EOF echo."""
    if type(payload) is not dict:
        _fail('control frame must be a plain object')
    if 'phase' not in payload:
        return validate_transfer_payload(payload)
    if payload['phase'] == 'stream_end':
        if set(payload) != {'phase', 'tail'}:
            _fail('invalid control stream end')
        validate_edge_eoi(payload['tail'])
    elif payload['phase'] in ('consumer', 'queue_accepted', 'queue_deferred', 'receiver_capacity'):
        validate_transport_ack(payload)
    else:
        _fail('unknown peer control phase')


def validate_event_transport(kind, payload, *, work_id, assignment_epoch):
    """Apply transport checks at the original WorkerEvent construction/codec."""
    from .dataflow import _sha256
    if not isinstance(payload, Mapping):
        return
    if kind == 'terminal':
        if work_id is None or assignment_epoch is None:
            _fail('terminal requires original work identity')
        validate_terminal_payload(payload)
    elif kind == 'data' and 'block' in payload:
        _sha256(work_id, 'transport event original work')
        _integer(assignment_epoch, 'transport event original assignment', minimum=1)
        validate_transfer_payload(payload, terminal=kind == 'terminal')
    elif kind == 'ack' and payload.get('phase') in ('consumer', 'producer_released', 'producer_handed_off',
            'queue_accepted', 'queue_deferred', 'receiver_capacity'):
        _sha256(work_id, 'transport acknowledgement original work')
        _integer(assignment_epoch, 'transport acknowledgement original assignment', minimum=1)
        validate_transport_ack(payload)
    elif kind == 'eoi' and payload.get('scope') == 'edge':
        _sha256(work_id, 'edge EOI original work')
        _integer(assignment_epoch, 'edge EOI original assignment', minimum=1)
        validate_edge_eoi(payload)


def validate_edge_eoi(payload):
    """Validate a real per-target edge tail; output_stopped is a separate fact."""
    from .dataflow import _sha256, _ident
    fields = {'scope', 'edge_id', 'producer_partition', 'target_partition', 'route_epoch', 'last_route_sequence'}
    if not isinstance(payload, Mapping) or set(payload) != fields or payload['scope'] != 'edge':
        _fail('edge EOI has unexpected fields')
    _sha256(payload['edge_id'], 'edge EOI edge')
    for name in ('producer_partition', 'target_partition'):
        _ident(payload[name], 'edge EOI.' + name)
    _integer(payload['route_epoch'], 'edge EOI route epoch')
    if payload['last_route_sequence'] is not None:
        _integer(payload['last_route_sequence'], 'edge EOI final route sequence')


def validate_transport_business_command(command, *, bounds):
    """Validate D11 commands on the existing business control transport.

    Instance binding/probe/retirement has no work permission. Data, producer
    ACKs and direct delivery retain explicit original work identities. Other
    command families remain with their original validators.
    """
    from .dataflow import _sha256, thaw_json
    from .dataflow_codec import _walk_budget
    if not isinstance(command, Mapping) or type(command.get('kind')) is not str:
        _fail('transport command must carry its kind')
    state = _walk_budget(thaw_json(command), bounds.max_depth)
    if state[1] > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'transport command exceeds its control bound')
    kind = command['kind']
    if kind == 'work_completion_accepted' and 'schema' in command:
        from .chunk_control import decode_chunk_completion_acceptance
        decode_chunk_completion_acceptance(command, bounds=bounds)
        return
    if kind in {'source_chunk_accepted', 'source_chunk_consumed'}:
        from .chunk_control import decode_source_chunk_command
        decode_source_chunk_command(command, bounds=bounds)
        return
    if kind == 'close_output' and 'demand' in command:
        from .work_satisfaction import freeze_demand_evidence
        freeze_demand_evidence(command['demand'], bounds=bounds)
    elif kind == 'terminal_satisfied':
        from .terminal_prefix import decode_terminal_satisfied_command
        if 'activity_generation' in command:
            _integer(command['activity_generation'], 'stop activity generation', minimum=1)
        decode_terminal_satisfied_command({key: value for key, value in command.items()
            if key != 'activity_generation'}, bounds=bounds)
    elif kind == 'activate_routes':
        if set(command) != {'kind', 'work_id', 'assignment_epoch'}:
            _fail('invalid original transport activation')
        _sha256(command['work_id'], 'activation work')
        _integer(command['assignment_epoch'], 'activation epoch', minimum=1)
    elif kind == 'bind_transport':
        decode_transport_binding(command)
    elif kind in {'prepare_peer_control', 'prepare_transport_probe', 'check_transport_probe', 'finish_transport_probe', 'retire_transport_peer'}:
        decode_transport_instance_command(command)
    elif kind == 'data' and 'block' in command:
        _sha256(command.get('work_id'), 'data receiver original work')
        _integer(command.get('assignment_epoch'), 'data receiver original assignment', minimum=1)
        if 'activity_generation' in command:
            _integer(command['activity_generation'], 'data activity generation', minimum=1)
        validate_transfer_payload({key: value for key, value in command.items()
            if key not in {'kind', 'work_id', 'assignment_epoch', 'activity_generation'}})
    elif kind == 'ack' and command.get('phase') in ('input_admitted', 'release_body'):
        if set(command) != {'kind', 'phase', 'delivery_id', 'work_id', 'assignment_epoch'}:
            _fail('producer transport acknowledgement has unexpected fields')
        _sha256(command['delivery_id'], 'producer acknowledgement delivery')
        _sha256(command['work_id'], 'producer acknowledgement original work')
        _integer(command['assignment_epoch'], 'producer acknowledgement original assignment', minimum=1)
    elif kind == 'deliver_local':
        fields = {'kind', 'delivery_id', 'producer_work_id', 'producer_assignment_epoch',
                  'receiver', 'receiver_work_id', 'receiver_assignment_epoch', 'payload'}
        if set(command) != fields:
            _fail('direct delivery command has unexpected fields')
        _sha256(command['delivery_id'], 'direct delivery identity')
        for name in ('producer_work_id', 'receiver_work_id'):
            _sha256(command[name], 'direct delivery original work')
        for name in ('producer_assignment_epoch', 'receiver_assignment_epoch'):
            _integer(command[name], 'direct delivery original assignment', minimum=1)
        if endpoint_from_document(command['receiver']).allocation_id is None:
            _fail('direct delivery cannot execute a controller reader')
        validate_transfer_payload(command['payload'])
        if command['payload']['delivery_id'] != command['delivery_id']:
            _fail('direct delivery changed the original delivery identity')


def validate_probe_descriptor(value):
    """Check one temporary, candidate-authorized FD probe description."""
    from .dataflow import _sha256
    fields = {'schema', 'operation_id', 'producer', 'reader', 'key', 'local', 'bytes', 'sha256'}
    if not isinstance(value, Mapping) or set(value) != fields or value['schema'] != 'demiflow.transport_probe.v1':
        _fail('transport probe has unexpected fields')
    _sha256(value['operation_id'], 'probe operation')
    _sha256(value['sha256'], 'probe checksum')
    producer, reader = endpoint_from_document(value['producer']), endpoint_from_document(value['reader'])
    if type(value['key']) is not str or re.fullmatch('[0-9a-f]{32}', value['key']) is None:
        _fail('transport probe key is invalid')
    if type(value['bytes']) is not int or value['bytes'] != 32:
        _fail('transport probe must be the bounded original 32-byte nonce')
    if not isinstance(value['local'], Mapping) or set(value['local']) != {'path', 'token'}:
        _fail('transport probe address has unexpected fields')
    _text(value['local']['path'], 'probe Unix path', maximum=107)
    _text(value['local']['token'], 'probe token')
    return producer, reader


def validate_transport_result(kind, value):
    """Validate the original instance command's closed, data-only result.

    This describes replies, never execution or shared-reader permission.
    The host checks before serializing and its caller checks after decoding.
    """
    if kind in {'bind_transport', 'finish_transport_probe'}:
        if value is not None:
            _fail('transport installation/finish must return no payload')
    elif kind in {'check_transport_probe', 'retire_transport_peer'}:
        if type(value) is not bool:
            _fail('transport probe/retirement must return an actual boolean')
    elif kind == 'prepare_peer_control':
        _control_address(value)
    elif kind == 'prepare_transport_probe':
        validate_probe_descriptor(value)
    else:
        _fail('unsupported transport result kind')
    return value


def validate_transport_birth_result(value):
    """Check only the closed physical-birth representation, without observation."""
    if type(value) is not dict or set(value) != {'allocation_id', 'boot_id', 'facts'}:
        _fail('transport birth has unexpected fields')
    facts = value['facts']
    if type(facts) is not dict or set(facts) != {'process_key', 'sharing_domain', 'carriers', 'formats'}:
        _fail('transport birth facts have unexpected fields')
    for name in ('carriers', 'formats'):
        if type(facts[name]) not in (tuple, list):
            _fail('transport birth capabilities must be arrays')
    TransportEndpoint(value['allocation_id'], None, value['boot_id'], 'observed',
        facts['process_key'], facts['sharing_domain'], tuple(facts['carriers']), tuple(facts['formats']))
    return value


def decode_transport_instance_command(command):
    """Decode the instance-only transport operations for 09/08."""
    from .dataflow import _sha256
    fields = {'prepare_peer_control': {'deadline_ms'},
              'prepare_transport_probe': {'reader', 'deadline_ms'},
              'check_transport_probe': {'producer', 'descriptor', 'deadline_ms'},
              'finish_transport_probe': {'probe_operation_id', 'deadline_ms'},
              'retire_transport_peer': {'peer'}}
    if (not isinstance(command, Mapping) or type(command.get('kind')) is not str
            or command['kind'] not in fields):
        _fail('unknown transport instance command')
    kind = command['kind']
    if set(command) != {'kind', 'operation_id'} | fields[kind]:
        _fail('transport instance command has unexpected fields')
    operation = _sha256(command['operation_id'], 'transport instance operation')
    if 'deadline_ms' in command:
        _integer(command['deadline_ms'], 'transport instance deadline', minimum=1)
    if kind == 'prepare_peer_control':
        return operation, 'prepare_peer_control', {}
    if kind == 'prepare_transport_probe':
        return operation, 'prepare_shared_probe', dict(reader=endpoint_from_document(command['reader']),
            operation_id=operation, deadline_ms=command['deadline_ms'])
    if kind == 'check_transport_probe':
        producer = endpoint_from_document(command['producer'])
        declared, _ = validate_probe_descriptor(command['descriptor'])
        if declared != producer:
            _fail('transport probe producer differs from its command')
        return operation, 'check_shared_probe', dict(producer=producer,
            descriptor=command['descriptor'], deadline_ms=command['deadline_ms'])
    if kind == 'finish_transport_probe':
        _sha256(command['probe_operation_id'], 'original transport probe operation')
        return operation, 'finish_shared_probe', dict(operation_id=command['probe_operation_id'],
                                                     deadline_ms=command['deadline_ms'])
    return operation, 'retire_peer', dict(identity=endpoint_from_document(command['peer']).identity)
