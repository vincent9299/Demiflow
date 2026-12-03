"""Versioned chunk facts on the original Worker control channel.

These codecs prove closed shapes and identities only. Scheduling, original
custody receipts, actual peer release and checkpoint confirmation retain their
existing owners.
"""
from demiflow.resources.contracts import _plain_mapping

from .dataflow_errors import DataflowError

CHUNK_EVENT_SCHEMA = 'demiflow.dataflow_event.v5'
CHUNK_EVENT_KINDS = frozenset({'chunk_ready', 'work_finished', 'work_released'})
CHUNK_COMMANDS = frozenset({'source_chunk_accepted', 'source_chunk_consumed'})


def _bad(message):
    raise DataflowError('INVALID_CONTRACT', message)


def _fields(value, expected):
    if _plain_mapping(value) is None or set(value) != set(expected):
        _bad('Chunk control fields are not closed')


def _reference(value, media, *, construct=True):
    from .dataflow import ArtifactRef
    from .dataflow_codec import _validate_payload
    fields = ('digest', 'size_bytes', 'store_id', 'key', 'media_type')
    if type(value) is ArtifactRef:
        payload = {name: getattr(value, name) for name in fields}
    else:
        _fields(value, fields)
        payload = dict(value)
    _validate_payload(payload, 'ArtifactRef')
    if payload['media_type'] != media:
        _bad('Chunk control reference has another material type')
    if construct:
        return value if type(value) is ArtifactRef else ArtifactRef(**payload)


def _inline(value, name):
    from .dataflow import thaw_json
    from .dataflow_codec import _validate_payload, _frame_schema
    _fields(value, {'schema', 'type', 'payload'})
    if (value['type'] != name or type(value['schema']) is not str
            or value['schema'] not in ('demiflow.runtime_wire.v6', 'demiflow.runtime_wire.v9')):
        _bad('Chunk inline material requires its original wire schema and type')
    payload = thaw_json(value['payload'])
    _validate_payload(payload, name, wire_schema=value['schema'])
    if value['schema'] != _frame_schema(name, payload):
        _bad('Chunk inline material requires its exact original wire schema')
    if name == 'WorkCompletion' and payload.get('chunk') is None:
        _bad('Chunk completion event cannot carry whole work')
    return payload


def validate_chunk_event_shape(schema, kind, payload, payload_ref, *, identity=None):
    """Validate new events without extending historical event vocabularies."""
    from .dataflow import WORK_CHUNK_MEDIA, WORK_COMPLETION_MEDIA, _sha256
    if schema != CHUNK_EVENT_SCHEMA:
        if kind == 'chunk_ready':
            _bad('chunk_ready requires the explicit chunk event schema')
        return
    if kind not in CHUNK_EVENT_KINDS:
        _bad('Chunk event schema cannot change ordinary Worker events')
    if kind == 'work_released':
        if payload_ref is not None:
            _bad('Chunk release must carry its original completion identity')
        _fields(payload, {'completion_ref', 'completion_digest'})
        if (payload['completion_ref'] is None) == (payload['completion_digest'] is None):
            _bad('Chunk release requires exactly one original completion identity')
        if payload['completion_ref'] is not None:
            _reference(payload['completion_ref'], WORK_COMPLETION_MEDIA, construct=False)
        else:
            _sha256(payload['completion_digest'], 'Chunk completion digest')
        return
    if payload_ref is not None:
        if payload is not None:
            _bad('Chunk event cannot repeat material carriers')
        _reference(payload_ref, WORK_CHUNK_MEDIA if kind == 'chunk_ready' else WORK_COMPLETION_MEDIA,
                   construct=False)
        return
    name, field = ('WorkChunk', 'chunk_wire') if kind == 'chunk_ready' else ('WorkCompletion', 'completion_wire')
    _fields(payload, {field})
    value = _inline(payload[field], name)
    if name == 'WorkCompletion' and identity is not None:
        for key in ('run_id', 'attempt', 'fence', 'allocation_id', 'boot_id',
                    'plan_revision', 'work_id', 'assignment_epoch'):
            if value[key] != identity[key]:
                _bad('Inline completion differs from the original Worker event identity')


def decode_chunk_event(event, *, bounds):
    """Return a bounded original ArtifactRef or explicit inline chunk DTO."""
    from .dataflow import thaw_json
    from .dataflow_codec import decode_wire_document
    if event.schema != CHUNK_EVENT_SCHEMA or event.kind not in {'chunk_ready', 'work_finished'}:
        _bad('Expected an original chunk material event')
    # The actual ingress normally already owns the encoded frame. This pure
    # check bounds nested material without accepting guessed reference trees.
    from .record_codec import _json_shape
    if event.payload_ref is not None:
        if event.payload_ref.size_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Chunk descriptor exceeds original control bounds')
        return event.payload_ref
    name, field = ('WorkChunk', 'chunk_wire') if event.kind == 'chunk_ready' else ('WorkCompletion', 'completion_wire')
    _json_shape(event.payload, bounds.max_control_bytes)
    return decode_wire_document(thaw_json(event.payload[field]), type_name=name, bounds=bounds)


def decode_source_chunk_command(value, *, bounds, handoff_mode=None):
    """Decode source custody/release notices; the runner authenticates its epoch."""
    from .dataflow import _sha256, _chunk_int, thaw_json, WORK_CHUNK_MEDIA
    from .record_codec import _json_shape
    from .dataflow_codec import decode_wire_document
    if _plain_mapping(value) is None or value.get('kind') not in CHUNK_COMMANDS:
        _bad('Unknown source chunk command')
    kind = value['kind']
    common = {'schema', 'kind', 'work_id', 'assignment_epoch'}
    extra = ({'chunk_ref', 'chunk_wire', 'transfer_operation_id'} if kind == 'source_chunk_accepted'
             else {'domain_id', 'split_ordinal', 'through_chunk_ordinal'})
    _fields(value, common | extra)
    if value['schema'] != 'demiflow.' + kind + '.v1':
        _bad('Source chunk command requires its explicit v1 schema')
    _sha256(value['work_id'], 'Source chunk original work')
    _chunk_int(value['assignment_epoch'], 'Source chunk assignment epoch', 1)
    _json_shape(value, bounds.max_control_bytes)
    if kind == 'source_chunk_consumed':
        _sha256(value['domain_id'], 'Source chunk domain')
        _chunk_int(value['split_ordinal'], 'Source split ordinal')
        _chunk_int(value['through_chunk_ordinal'], 'Source released ordinal')
        return None
    if (value['chunk_ref'] is None) == (value['chunk_wire'] is None):
        _bad('Source acceptance requires exactly one original chunk description')
    receipt = value['transfer_operation_id']
    if receipt is not None:
        _sha256(receipt, 'Source receiving closure receipt')
    if handoff_mode is not None:
        if handoff_mode not in {'memory_incremental', 'durable_incremental'}:
            _bad('Source acceptance needs the sealed handoff mode')
        if (handoff_mode == 'durable_incremental') != (receipt is not None):
            _bad('Source acceptance receipt differs from its original handoff mode')
        if handoff_mode == 'durable_incremental' and value['chunk_ref'] is None:
            _bad('Durable source acceptance requires its original typed artifact')
    if value['chunk_ref'] is not None:
        ref = _reference(value['chunk_ref'], WORK_CHUNK_MEDIA)
        if ref.size_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Source chunk descriptor exceeds its original bound')
        return ref
    _inline(value['chunk_wire'], 'WorkChunk')
    return decode_wire_document(thaw_json(value['chunk_wire']), type_name='WorkChunk', bounds=bounds)


def decode_chunk_completion_acceptance(value, *, bounds):
    """Decode exact completed custody; a receipt never proves physical release.

    Memory names the digest of the producer's first actual completion bytes.
    Durable names its original artifact and the completed receiving closure
    operation. Actual work/epoch, pending value and mode remain Worker checks.
    """
    from .dataflow import _sha256, _chunk_int, WORK_COMPLETION_MEDIA
    from .record_codec import _json_shape
    _fields(value, {'schema', 'kind', 'work_id', 'assignment_epoch',
                    'completion_ref', 'transfer_operation_id'})
    if (value['schema'] != 'demiflow.work_completion_accepted.v1'
            or value['kind'] != 'work_completion_accepted'):
        _bad('Chunk acceptance requires its explicit original command schema')
    _sha256(value['work_id'], 'Accepted original work')
    _chunk_int(value['assignment_epoch'], 'Accepted original epoch', 1)
    _json_shape(value, bounds.max_control_bytes)
    ref, receipt = value['completion_ref'], value['transfer_operation_id']
    if type(ref) is str:
        _sha256(ref, 'Accepted original completion digest')
        if receipt is not None:
            _bad('Memory completion cannot claim durable scope takeover')
    else:
        ref = _reference(ref, WORK_COMPLETION_MEDIA)
        if ref.size_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Accepted completion exceeds its original bound')
        _sha256(receipt, 'Completed receiving closure operation')
    return ref, receipt
