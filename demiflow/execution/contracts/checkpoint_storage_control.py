"""Bounded storage-pause values on the original Worker control connection.

The codec proves neither quiescence nor reclamation eligibility. 14 observes
actual I/O/lease state; 15 authenticates the frozen owner and ACK generation.
"""
from collections.abc import Mapping

from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _digest, _fields, _freeze, _id, _uint


STORAGE_CHECKPOINT_EVENTS = frozenset({'checkpoint_storage_quiesced', 'checkpoint_storage_resumed'})


def decode_store_lease_identity(value):
    """Original v1 local inode or v2 shared-filesystem object identity."""
    if not isinstance(value, (list, tuple)):
        raise DataflowError('INVALID_CONTRACT', 'Storage lease identity requires a closed tuple')
    value = tuple(value)
    def number(item):
        return type(item) is int and 0 <= item < 2**64
    if len(value) == 2 and all(map(number, value)):
        return value
    if (len(value) == 5 and type(value[0]) is int and value[0] == 2
            and all(map(number, value[1:4])) and type(value[4]) is str
            and len(value[4]) == 32 and all(c in '0123456789abcdef' for c in value[4])):
        return value
    raise DataflowError('INVALID_CONTRACT', 'Storage lease identity has unknown version or fields')


def _facts(value):
    if not isinstance(value, Mapping) or set(value) != {'pause_id', 'store_id', 'lease_identity', 'staging'}:
        raise DataflowError('INVALID_CONTRACT', 'Storage pause observations require closed original fields')
    _digest(value['pause_id'])
    _id(value['store_id'])
    decode_store_lease_identity(value['lease_identity'])
    if not isinstance(value['staging'], (list, tuple)):
        raise DataflowError('INVALID_CONTRACT', 'Storage pause requires original staging inode facts')
    previous = None
    for item in value['staging']:
        if not isinstance(item, Mapping) or set(item) != {'reservation_id', 'device', 'inode'}:
            raise DataflowError('INVALID_CONTRACT', 'Storage staging observation has unknown fields')
        key = _digest(item['reservation_id'])
        if previous is not None and key <= previous:
            raise DataflowError('INVALID_CONTRACT', 'Storage staging facts must be unique in original identity order')
        previous = key
        for name in ('device', 'inode'):
            if type(item[name]) is not int or not 0 <= item[name] < 2**64:
                raise DataflowError('INVALID_CONTRACT', 'Storage staging inode requires bounded integer coordinates')


def decode_checkpoint_storage_facts(value, *, bounds):
    """Decode 14's actual pause/resume observation; no paths or synthetic flags."""
    value = _Budget(bounds, durable=False).copy(value)
    _facts(value)
    if len(value['staging']) > bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED', 'Storage pause facts exceed original control window')
    return _freeze(value)


def validate_checkpoint_storage_event_shape(kind, payload):
    if kind not in STORAGE_CHECKPOINT_EVENTS:
        return
    if not isinstance(payload, Mapping):
        raise DataflowError('INVALID_CONTRACT', 'Storage pause observations require inline original facts')
    _facts(payload)


def decode_checkpoint_storage_event(event, *, bounds):
    from .dataflow import WorkerEvent
    if type(event) is not WorkerEvent or event.kind not in STORAGE_CHECKPOINT_EVENTS or event.payload_ref is not None:
        raise DataflowError('INVALID_CONTRACT', 'Storage pause requires an original Worker observation')
    return decode_checkpoint_storage_facts(event.payload, bounds=bounds)


def decode_checkpoint_storage_command(value, *, bounds):
    """One original physical participant, immutable pause identity and deadline.

    Paired null work/epoch targets an already idle instance. It does not
    authorize changing the work binding frozen by the driver and journal.
    """
    value = _Budget(bounds, durable=False).copy(value)
    _fields(value, {'kind', 'pause_id', 'work_id', 'assignment_epoch',
                    'expected_revision', 'confirmed_commit_id', 'deadline_ms'})
    if value['kind'] not in {'checkpoint_storage_pause', 'checkpoint_storage_resume'}:
        raise DataflowError('INVALID_CONTRACT', 'Unknown storage pause command')
    _digest(value['pause_id'])
    _digest(value['confirmed_commit_id'])
    _uint(value['expected_revision'], positive=True)
    _uint(value['deadline_ms'], positive=True)
    if value['work_id'] is None:
        if value['assignment_epoch'] is not None:
            raise DataflowError('INVALID_CONTRACT', 'Idle storage participant cannot carry a work epoch')
    else:
        _digest(value['work_id'])
        _uint(value['assignment_epoch'], positive=True)
    return _freeze(value)
