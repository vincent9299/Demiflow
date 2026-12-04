"""Original frozen-input, installation and gap adoption facts; no save authority."""
from .dataflow_errors import DataflowError
from .local_boundary import (_Budget, _freeze, _digest, _uint, _id,
    _stream, _coverage, _intersects, _gap, checkpoint_stream_id)

INPUT_BOUNDARY_SCHEMA = 'demiflow.checkpoint_input_boundary.v1'
CAPTURED_EVENT_SCHEMA = 'demiflow.dataflow_event.v8'
GAP_CONTROL_EVENTS = frozenset({'checkpoint_capture_installed', 'checkpoint_gap_adopted'})


def _fields(value, names):
    from demiflow.resources.contracts import _plain_mapping
    if _plain_mapping(value) is None or set(value) != set(names):
        raise DataflowError('INVALID_CONTRACT', 'Capture lifecycle fields are not closed')


def decode_checkpoint_input_boundary(value, *, bounds):
    """Freeze exact processed/pending edge ranges from one original safe point."""
    budget = _Budget(bounds, durable=False)
    value = budget.copy(value)
    _input_boundary(value, budget, max_edges=bounds.max_edges)
    return _freeze(value)


class _ShapeBudget:
    def __init__(self):
        self.entries = 0

    def items(self, value):
        if type(value) is not list:
            raise DataflowError('INVALID_CONTRACT', 'Frozen boundary members require arrays')
        self.entries += len(value)
        if self.entries > 65536:
            raise DataflowError('BUDGET_EXCEEDED', 'Frozen boundary exceeds the control node bound')
        return value


def validate_checkpoint_input_boundary_shape(value):
    """Check the complete range grammar without DTO construction or authority."""
    return _input_boundary(value, _ShapeBudget(), max_edges=65536)


def _input_boundary(value, budget, *, max_edges):
    _fields(value, {'schema', 'cut_id', 'capture_id', 'work_id', 'assignment_epoch', 'boundary_digest', 'streams'})
    if value['schema'] != INPUT_BOUNDARY_SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Unknown frozen input boundary version')
    for name in ('cut_id', 'capture_id', 'work_id', 'boundary_digest'):
        _digest(value[name])
    _uint(value['assignment_epoch'], positive=True)
    keys = []
    for item in budget.items(value['streams']):
        _fields(item, {'stream', 'processed', 'pending'})
        stream = _stream(item['stream'])
        processed, pending = _coverage(item['processed'], budget), _coverage(item['pending'], budget)
        if (stream['kind'] != 'edge' or processed['kind'] != 'edge' or pending['kind'] != 'edge'
                or processed != item['processed'] or pending != item['pending']
                or _intersects(processed, pending)):
            raise DataflowError('INVALID_CONTRACT', 'Frozen input ranges overlap or change the original edge stream')
        keys.append(checkpoint_stream_id(stream))
    if keys != sorted(set(keys)) or len(keys) > max_edges:
        raise DataflowError('INVALID_CONTRACT', 'Frozen edge streams must be bounded, sorted and unique')
    return value


def checkpoint_capture_binding_digest(command, *, bounds):
    """Digest the immutable registered purpose, excluding remaining deadline."""
    from .checkpoint_control import CheckpointCaptureCommand
    from .dataflow_codec import wire_digest
    from .dataflow import thaw_json
    from .recovery_contract import identity
    if type(command) is not CheckpointCaptureCommand:
        raise DataflowError('INVALID_CONTRACT', 'Capture binding digest requires a decoded command')
    if command.role == 'material_only':
        return identity(thaw_json(command.native_binding))
    return wire_digest(command.cut, 'CutRequest', bounds)


def checkpoint_capture_installed(command, *, allocation_id, boot_id, bounds):
    """Build an ACK only after the caller actually installed its original holds."""
    digest = checkpoint_capture_binding_digest(command, bounds=bounds)
    result = dict(schema='demiflow.checkpoint_capture_installed.v1', cut_id=command.cut_id,
        capture_id=command.capture_id, binding_digest=digest,
        work_id=command.work_id, assignment_epoch=command.assignment_epoch,
        allocation_id=allocation_id, boot_id=boot_id)
    validate_checkpoint_gap_event('checkpoint_capture_installed', result,
        work_id=command.work_id, assignment_epoch=command.assignment_epoch,
        allocation_id=allocation_id, boot_id=boot_id)
    from .recovery_contract import document
    document(result, maximum=bounds.max_control_bytes)
    return result


def validate_checkpoint_gap_event(kind, payload, *, work_id, assignment_epoch,
                                  allocation_id=None, boot_id=None):
    """Pure shape/identity checks; receipt presence alone proves no installation."""
    from demiflow.resources.contracts import _plain_mapping
    if _plain_mapping(payload) is None:
        raise DataflowError('INVALID_CONTRACT', 'Capture lifecycle requires an inline closed payload')
    if kind == 'checkpoint_capture_installed':
        _fields(payload, {'schema', 'cut_id', 'capture_id', 'binding_digest', 'work_id',
                          'assignment_epoch', 'allocation_id', 'boot_id'})
        if payload['schema'] != 'demiflow.checkpoint_capture_installed.v1':
            raise DataflowError('INVALID_CONTRACT', 'Unknown capture installation proof version')
        for name in ('cut_id', 'capture_id', 'binding_digest', 'work_id'):
            _digest(payload[name])
        for name in ('allocation_id', 'boot_id'):
            _id(payload[name])
        if allocation_id is not None and (payload['allocation_id'], payload['boot_id']) != (allocation_id, boot_id):
            raise DataflowError('FENCED', 'Capture installation belongs to another physical birth')
    elif kind == 'checkpoint_gap_adopted':
        _validate_adoption(payload, command=False)
    else:
        raise DataflowError('INVALID_CONTRACT', 'Unknown gap lifecycle event')
    _uint(payload['assignment_epoch'], positive=True)
    if (payload['work_id'], payload['assignment_epoch']) != (work_id, assignment_epoch):
        raise DataflowError('FENCED', 'Capture lifecycle event belongs to another original work')


def decode_checkpoint_capture_installed(event, *, command, bounds):
    """Check the actual ACK against the same immutable requested purpose."""
    from .dataflow import WorkerEvent
    if type(event) is not WorkerEvent or event.kind != 'checkpoint_capture_installed' or event.schema != 'demiflow.dataflow_event.v4':
        raise DataflowError('INVALID_CONTRACT', 'Expected original capture installation event')
    payload = _Budget(bounds, durable=False).copy(event.payload)
    validate_checkpoint_gap_event(event.kind, payload, work_id=event.work_id, assignment_epoch=event.assignment_epoch,
                                  allocation_id=event.allocation_id, boot_id=event.boot_id)
    if (payload['cut_id'], payload['capture_id'], payload['binding_digest'], payload['work_id'], payload['assignment_epoch']) != (
            command.cut_id, command.capture_id, checkpoint_capture_binding_digest(command, bounds=bounds), command.work_id, command.assignment_epoch):
        raise DataflowError('FENCED', 'Capture installation ACK differs from the original command')
    return _freeze(payload)


_ADOPTION = {'schema', 'cut_id', 'capture_id', 'work_id', 'assignment_epoch', 'boundary_digest',
             'material_capture_id', 'binding_digest', 'gap_digest'}


def _validate_adoption(value, *, command):
    _fields(value, _ADOPTION | ({'kind', 'gap'} if command else set()))
    if value['schema'] != ('demiflow.checkpoint_gap_adopt.v1' if command else 'demiflow.checkpoint_gap_adopted.v1'):
        raise DataflowError('INVALID_CONTRACT', 'Unknown same-cut gap adoption version')
    if command and value['kind'] != 'checkpoint_gap_adopt':
        raise DataflowError('INVALID_CONTRACT', 'Unknown gap adoption command')
    for name in _ADOPTION - {'schema', 'assignment_epoch'}:
        _digest(value[name])
    _uint(value['assignment_epoch'], positive=True)
    if value['capture_id'] == value['material_capture_id']:
        raise DataflowError('INVALID_CONTRACT', 'Material fragment cannot masquerade as its business capture')


def decode_checkpoint_gap_adopt(value, *, bounds):
    """Read the 13-authenticated reliable fragment for its original business handle."""
    from .recovery_contract import identity
    budget = _Budget(bounds, durable=False)
    value = budget.copy(value)
    _validate_adoption(value, command=True)
    gap = _gap(value['gap'], budget)
    if (gap != value['gap'] or gap['recovery']['kind'] != 'material'
            or gap['downstream_boundary'] != value['boundary_digest'] or identity(gap) != value['gap_digest']):
        raise DataflowError('FENCED', 'Gap adoption differs from its original boundary or reliable fragment')
    return _freeze(value)


def checkpoint_gap_adopt(*, cut_id, capture_id, work_id, assignment_epoch,
                         boundary_digest, material_capture_id, binding_digest,
                         gap, bounds):
    """Encode the authenticated fragment without inventing a second capture."""
    from .dataflow import thaw_json
    from .recovery_contract import identity
    # Budget the caller's frozen/plain input before copying or digesting it.
    original = _Budget(bounds, durable=False).copy(gap)
    value = dict(schema='demiflow.checkpoint_gap_adopt.v1', kind='checkpoint_gap_adopt',
        cut_id=cut_id, capture_id=capture_id, work_id=work_id, assignment_epoch=assignment_epoch,
        boundary_digest=boundary_digest, material_capture_id=material_capture_id,
        binding_digest=binding_digest, gap_digest=identity(original), gap=original)
    return thaw_json(decode_checkpoint_gap_adopt(value, bounds=bounds))


def checkpoint_gap_adopted(command, *, bounds):
    """Make a response after actual same-handle adoption, without re-saving it."""
    from .dataflow import thaw_json
    result = thaw_json(decode_checkpoint_gap_adopt(command, bounds=bounds))
    del result['kind'], result['gap']
    result['schema'] = 'demiflow.checkpoint_gap_adopted.v1'
    return result


def decode_checkpoint_gap_adopted(event, *, command, bounds):
    """Match the original fragment ACK; late unrelated captures cannot satisfy it."""
    from .dataflow import WorkerEvent
    if type(event) is not WorkerEvent or event.schema != 'demiflow.dataflow_event.v4' or event.kind != 'checkpoint_gap_adopted':
        raise DataflowError('INVALID_CONTRACT', 'Expected original fragment adoption event')
    actual = _Budget(bounds, durable=False).copy(event.payload)
    validate_checkpoint_gap_event(event.kind, actual, work_id=event.work_id, assignment_epoch=event.assignment_epoch)
    if actual != checkpoint_gap_adopted(command, bounds=bounds):
        raise DataflowError('FENCED', 'Fragment adoption ACK differs from its original request')
    return _freeze(actual)


def decode_checkpoint_saver_set(value, *, bounds):
    """Freeze a closed per-stream material saver set; no omission or late append."""
    budget = _Budget(bounds, durable=False)
    value = budget.copy(value)
    _fields(value, {'schema', 'stream', 'boundary_digest', 'members', 'closed'})
    if value['schema'] != 'demiflow.checkpoint_saver_set.v1' or value['closed'] is not True:
        raise DataflowError('INVALID_CONTRACT', 'Saver set requires its explicit original closure')
    if _stream(value['stream'])['kind'] != 'edge':
        raise DataflowError('INVALID_CONTRACT', 'Material saver set must name the original edge stream')
    _digest(value['boundary_digest'])
    keys = []
    for item in budget.items(value['members']):
        _fields(item, {'capture_id', 'binding_digest', 'gap_digest'})
        for digest in item.values():
            _digest(digest)
        keys.append(item['capture_id'])
    if keys != sorted(set(keys)) or len(keys) > bounds.max_pending_events:
        raise DataflowError('INVALID_CONTRACT', 'Saver set exceeds its original canonical member bound')
    return _freeze(value)


def freeze_gap_coverage(value, *, bounds):
    """11's passive material/registration query, using original range grammar.

    available is not saved or adopted. 13 independently authenticates required,
    saver results and actual adopted WorkerEvents before confirming its cut.
    """
    from .bounded_values import copied
    from .local_boundary import _fields,_digest,_stream,_coverage,_Budget,_freeze
    from .dataflow_errors import DataflowError
    value=copied(value,bounds=bounds)
    _fields(value,{'capture_id','stream','required','available','registered','uncovered','deliveries'})
    _digest(value['capture_id']);stream=_stream(value['stream']);budget=_Budget(bounds)
    def coverage(v):
        actual=_coverage(v,budget)
        if actual!=v or not (v['kind']==stream['kind'] or stream['kind']=='edge' and v['kind']=='finite'):
            raise DataflowError('FENCED','Gap query changed its canonical original stream ranges')
    for key in ('required','available','registered','uncovered'):coverage(value[key])
    from .local_boundary import _contains, _intersects, _union_coverages
    required,available,registered,uncovered=(value[k] for k in
        ('required','available','registered','uncovered'))
    if (not _contains(required,available) or not _contains(available,registered)
            or _intersects(available,uncovered)
            or _union_coverages([available,uncovered],required['kind'])!=required):
        raise DataflowError('FENCED','Gap query changed required minus available or registered coverage')
    seen=set()
    for item in budget.items(value['deliveries']):
        _fields(item,{'delivery_id','coverage'});_digest(item['delivery_id']);coverage(item['coverage'])
        if (item['delivery_id'] in seen or not _contains(available,item['coverage'])
                or item['coverage']['kind']=='edge' and any(
                    block['delivery_id']!=item['delivery_id'] for block in item['coverage']['blocks'])):
            raise DataflowError('FENCED','Gap query changed its original delivery coverage')
        seen.add(item['delivery_id'])
    return _freeze(value)
