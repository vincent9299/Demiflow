"""A quiet original work may hand off independently confirmed local heads.

This is a physical scheduling handoff, not a capture request, global cut,
natural completion, consumer acknowledgement or new execution permission.
13 authenticates the original idle observation and 15's exact head identities
before 07 may use the receipt to retire the occupied physical allocation.
"""
from dataclasses import dataclass
from collections.abc import Mapping

from .dataflow import thaw_json
from .dataflow_errors import DataflowError
from .local_boundary import _Budget, _fields, _freeze, _id, _digest, _uint
from .operator_checkpoint import decode_operator_origin
from .recovery_contract import identity


SCHEMA = 'demiflow.operator_work_park.v1'


def operator_work_park_bound(*, units):
    """Bound the closed receipt and head map without constructing a sample."""
    from .completion_bounds import control_value_format_bound
    if type(units) is not int or not 0 < units <= 16384:
        raise DataflowError('INVALID_CONTRACT', 'Independent parking needs a bounded original unit count')
    # The fixed work/plan/origin fields use bounded identifiers and int63s;
    # each map entry adds two hexadecimal digests and JSON separators.
    return control_value_format_bound(encoded_bytes=4096 + 138 * units, nodes=64 + 2 * units)


def validate_operator_idle(payload, *, work_id, assignment_epoch):
    """Check the closed work-bound observation without claiming durable custody.

    ``done`` hints that local computation and closed-input drain have ended;
    it prevents parking over the original completion/release exchange. It is
    not EOI, a completion certificate, or permission to skip physical release.
    """
    fields = {'done', 'source_done', 'activity_generation', 'operator_heads'}
    if not isinstance(payload, Mapping) or set(payload) not in (fields, fields | {'source_can_advance'}):
        raise DataflowError('INVALID_CONTRACT', 'Independent idle requires its closed local head observation')
    _digest(work_id); _uint(assignment_epoch, positive=True)
    _uint(payload['activity_generation'])
    if type(payload['done']) is not bool or type(payload['source_done']) is not bool:
        raise DataflowError('INVALID_CONTRACT', 'Independent idle completion hints must be boolean')
    if ('source_can_advance' in payload and (type(payload['source_can_advance']) is not bool
            or payload['source_can_advance'] and (payload['done'] or payload['source_done']))):
        raise DataflowError('INVALID_CONTRACT', 'Only unfinished source work may report output room')
    heads = payload['operator_heads']
    if not isinstance(heads, Mapping) or not heads:
        raise DataflowError('INVALID_CONTRACT', 'Independent idle requires its exact nonempty unit set')
    for unit_id, candidate_id in heads.items():
        _digest(unit_id)
        if candidate_id is not None:
            _digest(candidate_id)


def decode_operator_quiet_heads(value, *, bounds):
    """Detach the bounded local head IDs of an actually quiet original work.

    None means this declared unit still has its initial state. It cannot stand
    for a missing confirmed head. Absence of an active save is checked by 09
    before reporting and independently by 15 before issuing the handoff.
    """
    value = _Budget(bounds).copy(value)
    if type(value) is not dict or not 0 < len(value) <= min(bounds.max_nodes, bounds.max_pending_events):
        raise DataflowError('BUDGET_EXCEEDED', 'Quiet work head membership exceeds its original bound')
    for unit_id, candidate_id in value.items():
        _digest(unit_id)
        if candidate_id is not None:
            _digest(candidate_id)
    return _freeze(value)


@dataclass(frozen=True)
class OperatorWorkPark:
    """13's immutable handoff receipt for one occupied work and activity epoch.

    ``value`` carries the original plan, physical origin and independently
    confirmed head IDs. ``receipt_id`` binds that exact document; it is not a
    common checkpoint sequence. Callers must use ``decode_operator_work_park``
    to validate bounds and ``validate_operator_park_binding`` before retirement.
    Creating this passive value does not prove that a Worker has exited.
    """
    value: Mapping
    receipt_id: str


@dataclass(frozen=True)
class OperatorDeliveryCustody:
    """13's authorization to discard one unconsumed physical transport copy.

    Original records remain in the independently confirmed output segments.
    The command names the quiet work receipt and exact original descriptor;
    it grants no consumer progress, source credit or physical Worker exit.
    """
    park: OperatorWorkPark
    command: Mapping


def validate_operator_custody_command(value):
    """Check a closed custody command; actual saved coverage is owner-verified."""
    if not isinstance(value, Mapping) or set(value) != {
            'kind', 'work_id', 'assignment_epoch', 'delivery_id', 'payload_digest', 'park_receipt_id'}:
        raise DataflowError('INVALID_CONTRACT', 'Independent custody requires its closed original command')
    if value['kind'] != 'operator_delivery_custody':
        raise DataflowError('INVALID_CONTRACT', 'Unknown independent delivery custody command')
    for key in ('work_id', 'delivery_id', 'payload_digest', 'park_receipt_id'):
        _digest(value[key])
    _uint(value['assignment_epoch'], positive=True)


def operator_delivery_selection(payload, *, physical, graph, run_id, action_id, bounds):
    """Map one original durable forward descriptor to its exact output range."""
    from .transport import validate_transfer_payload
    from .operator_routes import input_stream
    block = validate_transfer_payload(payload)
    spec = next((spec for spec in physical.exchanges if spec.edge_id == payload['edge_id']), None)
    edge = next((edge for edge in graph.edges if edge.edge_id == payload['edge_id']), None)
    if (spec is None or edge is None or spec.mode != 'durable_incremental'
            or block.artifact is None or block.peer is not None
            or payload['producer_partition'] not in spec.producer_partitions
            or payload['route_epoch'] != spec.route_epoch):
        raise DataflowError('FENCED', 'Independent custody changed its original durable forward route')
    stream = input_stream(physical, edge, spec, run_id=run_id, action_id=action_id,
                          partition=payload['target_partition'], bounds=bounds,
                          producer_partition=payload['producer_partition'])
    first, last = payload['first_route_sequence'], payload['last_route_sequence']
    if (type(first) is not int or type(last) is not int or first < 0
            or last >= 2**63-1 or last-first+1 != block.row_count):
        raise DataflowError('FENCED', 'Independent custody lacks contiguous original output positions')
    return stream, ((first, last+1),)


def decode_operator_work_park(value, *, bounds):
    """Validate and freeze a work handoff without reading or granting custody."""
    value = _Budget(bounds).copy(value)
    _fields(value, ('schema', 'run_id', 'action_id', 'plan_id', 'plan_revision',
                    'work_digest', 'origin', 'activity_generation', 'heads'))
    if value['schema'] != SCHEMA:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Unknown independent work handoff')
    for key in ('run_id', 'action_id'):
        _id(value[key])
    for key in ('plan_id', 'work_digest'):
        _digest(value[key])
    _uint(value['plan_revision']); _uint(value['activity_generation'])
    value['origin'] = thaw_json(decode_operator_origin(value['origin'], bounds=bounds))
    value['heads'] = thaw_json(decode_operator_quiet_heads(value['heads'], bounds=bounds))
    receipt_id = identity(value)
    return OperatorWorkPark(_freeze(value), receipt_id)


def describe_operator_work_park(*, physical, work, run_id, action_id, origin, activity_generation, heads, bounds):
    """Build the same passive description at the original Worker and verifier."""
    from .dataflow_codec import wire_digest
    return decode_operator_work_park(dict(schema=SCHEMA, run_id=run_id, action_id=action_id,
        plan_id=physical.plan_id, plan_revision=physical.plan_revision,
        work_digest=wire_digest(work, 'PartitionWork', bounds), origin=thaw_json(origin),
        activity_generation=activity_generation, heads=thaw_json(heads)), bounds=bounds)


def validate_operator_park_binding(receipt, *, physical, work, lease, assignment_epoch,
                                   run_id, action_id, attempt, fence, bounds):
    """Match a validated 13 receipt to 07's still occupied original assignment."""
    from .dataflow_codec import wire_digest
    from .operator_restore import work_units
    if type(receipt) is not OperatorWorkPark:
        raise DataflowError('FENCED', 'Independent parking requires its typed original receipt')
    checked = decode_operator_work_park(receipt.value, bounds=bounds)
    units = work_units(physical, work, run_id=run_id, action_id=action_id, bounds=bounds)
    expected_origin = dict(attempt=attempt, fence=fence, work_id=work.work_id,
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=assignment_epoch)
    value = checked.value
    if (receipt.receipt_id != checked.receipt_id or value['origin'] != expected_origin
            or (value['run_id'], value['action_id'], value['plan_id'], value['plan_revision'], value['work_digest'])
            != (run_id, action_id, physical.plan_id, physical.plan_revision, wire_digest(work, 'PartitionWork', bounds))
            or set(value['heads']) != set(units)):
        raise DataflowError('FENCED', 'Independent parking changed its original work, head set or physical owner')
    return checked
