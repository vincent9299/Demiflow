"""Closed transport descriptions; no allocation, connection or grant authority.

Endpoints describe observed processes. A peer locator is valid only inside its
attempt; an ArtifactRef remains the existing durable representation. Live
buffers and their owners deliberately have no wire representation here.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import re
from typing import TYPE_CHECKING

from .dataflow_errors import DataflowError

if TYPE_CHECKING:
    from .dataflow import ArtifactRef


CARRIERS = frozenset({'local_ref', 'local_channel', 'shm', 'tcp'})
FORMATS = frozenset({'records', 'record_frames', 'buffer_views'})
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
        if (self.allocation_id is None) == (self.controller_id is None):
            _fail('transport endpoint requires exactly one worker/controller identity')
        for name in ('allocation_id', 'controller_id', 'sharing_domain'):
            value = getattr(self, name)
            if value is not None:
                _text(value, 'TransportEndpoint.' + name)
        for name in ('boot_id', 'host_id', 'process_key'):
            _text(getattr(self, name), 'TransportEndpoint.' + name)
        _choices(self.carriers, 'TransportEndpoint.carriers', CARRIERS)
        _choices(self.formats, 'TransportEndpoint.formats', FORMATS)
        if 'shm' in self.carriers and self.sharing_domain is None:
            _fail('shared transport requires an observed sharing domain')
        if self.formats == ('records',) and not set(self.carriers) <= {'local_ref', 'local_channel'}:
            _fail('records-only endpoints cannot advertise network/shared buffers')

    @property
    def identity(self):
        """Project the one physical reader key without creating authorization."""
        kind = 'worker' if self.allocation_id is not None else 'controller'
        return kind, self.allocation_id or self.controller_id, self.boot_id, self.process_key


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
    """Check a peer v2 description without trusting its address or opening it."""
    if not isinstance(value, Mapping) or set(value) != _PEER_FIELDS:
        _fail('peer locator must use the complete v2 closed fields')
    if value['schema'] != 'demiflow.peer.v2':
        _fail('unsupported peer locator schema')
    producer = endpoint_from_document(value['producer'])
    if type(value['key']) is not str or re.fullmatch('[0-9a-f]{32}', value['key']) is None:
        _fail('peer locator requires an opaque 128-bit key')
    if type(value['format']) is not str or value['format'] not in FORMATS:
        _fail('unsupported peer format')
    offers = value['offers']
    if type(offers) not in (list, tuple):
        _fail('peer offers must be an array')
    _choices(tuple(offers), 'peer.offers', CARRIERS)
    if not set(offers) <= set(producer.carriers) or value['format'] not in producer.formats:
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
            from .buffer_layout import validate_buffer_layout, layout_bytes
            validate_buffer_layout(value['layout'], row_count=row_count)
            body_size = sum(item['length'] for item in value['layout']['buffers'])
            if (body_size != value['body_bytes']
                    or len(layout_bytes(value['layout'])) + body_size != value['bytes']):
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
            if (item.get('schema') == 'demiflow.peer.v2'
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
