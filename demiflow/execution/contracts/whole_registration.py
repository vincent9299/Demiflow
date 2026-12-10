"""Pending whole input registration in 11's original delivery ledger."""
import hashlib
from dataclasses import dataclass, fields, InitVar
from .bounded_values import copied, encoded, decoded, limits
from .local_boundary import _fields, _id, _digest, _uint, _freeze
from .dataflow_errors import DataflowError

SCHEMA='demiflow.whole_input_registration.v1'
_FIELDS={'schema','registration_id','run_id','action_id','plan_id','plan_revision',
         'allocation_id','boot_id','work_id','assignment_epoch','entries'}


@dataclass(frozen=True)
class WholeInputRegistration:
    """Frozen pending mapping; only an authenticated work_started makes it active."""
    schema: str
    registration_id: str
    run_id: str
    action_id: str
    plan_id: str
    plan_revision: int
    allocation_id: str
    boot_id: str
    work_id: str
    assignment_epoch: int
    entries: tuple
    bounds: InitVar[object] = None

    def __post_init__(self,bounds):
        value=freeze_whole_input_registration({f.name:getattr(self,f.name) for f in fields(self)},bounds=limits(bounds))
        object.__setattr__(self,'entries',value['entries'])


def whole_input_registration_id(value, *, bounds):
    value=copied(value,bounds=bounds)
    value.pop('registration_id',None)
    _fields(value,_FIELDS-{'registration_id'})
    return hashlib.sha256(encoded(value,bounds=bounds)).hexdigest()


def freeze_whole_input_registration(value, *, bounds):
    """No work_started prerequisite: registration precedes dispatch, not authority."""
    from .dataflow_codec import _validate_payload
    if type(value) is WholeInputRegistration:
        value={f.name:getattr(value,f.name) for f in fields(value)}
    value=copied(value,bounds=bounds); _fields(value,_FIELDS)
    if value['schema']!=SCHEMA: raise DataflowError('INVALID_CONTRACT','Unknown whole registration')
    for k in ('run_id','action_id','allocation_id','boot_id'): _id(value[k])
    for k in ('registration_id','plan_id','work_id'): _digest(value[k])
    _uint(value['plan_revision']); _uint(value['assignment_epoch'],positive=True)
    entries=value['entries']
    if type(entries) is not list or len(entries)>bounds.max_pending_events:
        raise DataflowError('BUDGET_EXCEEDED','Whole registrations exceed the original input window')
    deliveries,refs=set(),{}
    previous=None
    for entry in entries:
        _fields(entry,{'edge_id','channel_id','delivery_id','input_ref'})
        _id(entry['channel_id'])
        for k in ('edge_id','delivery_id'):_digest(entry[k])
        _validate_payload(entry['input_ref'],'ArtifactRef')
        ref=entry['input_ref']; key=(ref['store_id'],ref['key'])
        binding=(entry['edge_id'],entry['channel_id'],ref)
        if (entry['delivery_id'] in deliveries or key in refs and
                (previous!=key or refs[key]!=binding)):
            raise DataflowError('FENCED','Whole registration changes an input group or repeats a delivery')
        # A parked carrier contains several original deliveries. Keep them
        # contiguous under that same ref, in the original work input order.
        deliveries.add(entry['delivery_id']);refs[key]=binding;previous=key
    if whole_input_registration_id(value,bounds=bounds)!=value['registration_id']:
        raise DataflowError('FENCED','Whole registration changed original content')
    return _freeze(value)


def make_whole_input_registration(value, *, bounds):
    value=copied(value,bounds=bounds)
    value['registration_id']=whole_input_registration_id(value,bounds=bounds)
    return freeze_whole_input_registration(value,bounds=bounds)


def validate_whole_input_registration(value, *, assignment, work, assignment_epoch, bounds):
    """Bind actual deliveries in fixed-ref order and the real physical birth.

    A verified empty carrier has no delivery entry. 11 and 09 still read every
    original work reference and verify the full actual member list; this DTO
    neither invents an empty delivery nor replaces those material checks.
    """
    from dataclasses import asdict
    value=freeze_whole_input_registration(value,bounds=bounds)
    expected={k:getattr(assignment,k) for k in ('run_id','action_id','plan_id','plan_revision')}
    expected.update(allocation_id=assignment.lease.allocation_id,boot_id=assignment.lease.boot_id,
                    work_id=work.work_id,assignment_epoch=assignment_epoch)
    if work.chunk is not None or any(value[k]!=v for k,v in expected.items()):
        raise DataflowError('FENCED','Whole registration changed its original pending owner')
    input_refs=[]
    for entry in value['entries']:
        if not input_refs or input_refs[-1]!=entry['input_ref']:
            input_refs.append(entry['input_ref'])
    expected_refs = tuple(asdict(r) for r in work.input_refs)
    if tuple(input_refs)!=tuple(ref for ref in expected_refs if ref in input_refs):
        raise DataflowError('FENCED','Whole registration changed the original fixed input order')
    specs={s.edge_id:s for s in assignment.inputs if work.partition_id in s.consumer_partitions}
    if any(e['edge_id'] not in specs or e['channel_id']!=specs[e['edge_id']].channel_id for e in value['entries']):
        raise DataflowError('FENCED','Whole registration changed its original directed channel')
    return value


def validate_whole_inputs_started(value, *, started_event, bounds):
    """Check a real already-authenticated original event, never manufacture ACK."""
    from .dataflow import WorkerEvent
    value=freeze_whole_input_registration(value,bounds=bounds)
    if type(started_event) is not WorkerEvent or started_event.kind!='work_started' or any(
        getattr(started_event,k)!=value[k] for k in ('run_id','allocation_id','boot_id','work_id','assignment_epoch','plan_revision')):
        raise DataflowError('FENCED','Whole activation requires its original work_started event')
    return value


def encode_whole_input_registration(value, *, bounds):
    return encoded(freeze_whole_input_registration(value,bounds=bounds),bounds=bounds)


def decode_whole_input_registration(raw, *, bounds):
    return freeze_whole_input_registration(decoded(raw,bounds=bounds),bounds=bounds)


def whole_input_reference_limit(*, finite_channels, durable_producers, max_pending_events):
    """Maximum typed carriers for one whole work under an authenticated ACK.

    A finite channel contributes one complete seal. A durable channel carries
    at most one saved channel image for each original producer partition in
    that ACK; each image can contain many deliveries. Replay retains the same
    fixed carriers. Counts are sealed topology facts, not observed queues.
    The original pending-event ceiling still applies to the complete tuple.
    This pure limit grants no read, work, delivery or recovery authority.
    """
    if any(type(value) is not int or not 0 <= value < 2**63
           for value in (finite_channels, durable_producers, max_pending_events)) or not max_pending_events:
        raise DataflowError('INVALID_CONTRACT', 'Whole input reference counts must be finite original ceilings')
    return min(max_pending_events, finite_channels + durable_producers)
