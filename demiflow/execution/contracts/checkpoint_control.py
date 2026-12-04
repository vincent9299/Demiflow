"""Closed local-capture commands on the original authenticated Worker channel.

These values identify a registered purpose; they neither grant storage nor
prove that capture or saving has finished. The original journal checks the
purpose again for every write.
"""
from dataclasses import dataclass
from collections.abc import Mapping

from demiflow.resources.contracts import _plain_mapping

from .dataflow import CutRequest, Bounds
from .dataflow_codec import decode_wire, encode_wire
from .dataflow_errors import DataflowError
from .local_boundary import (
    _Budget, _coverage, _digest, _fields, _freeze, _id, _uint,
    checkpoint_capture_key, checkpoint_gap_capture_key, checkpoint_storage_key,
)

from .checkpoint_kinds import CHECKPOINT_EVENTS

MEMORY_COMPLETED_EVENT_SCHEMA = 'demiflow.dataflow_event.v6'
SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA = 'demiflow.dataflow_event.v7'
from .checkpoint_gap_control import CAPTURED_EVENT_SCHEMA, GAP_CONTROL_EVENTS


def validate_checkpoint_event_shape(kind, payload, *, work_id, assignment_epoch, event_schema=None):
    """Cheap closed-shape validation shared by the DTO and its wire codec.

    Full nested validation additionally needs the original runtime bounds.
    """
    if event_schema == MEMORY_COMPLETED_EVENT_SCHEMA and kind != 'checkpoint_completed':
        raise DataflowError('INVALID_CONTRACT', 'Memory completion schema only carries its completion outcome')
    if event_schema in (SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA, CAPTURED_EVENT_SCHEMA) and kind != 'checkpoint_captured':
        raise DataflowError('INVALID_CONTRACT', 'Source capture schema only carries its original stopped usage')
    if kind in GAP_CONTROL_EVENTS:
        from .checkpoint_gap_control import validate_checkpoint_gap_event
        validate_checkpoint_gap_event(kind, payload, work_id=work_id, assignment_epoch=assignment_epoch)
        return
    if kind == 'checkpoint_pressure':
        _digest(work_id)
        _uint(assignment_epoch, positive=True)
        if _plain_mapping(payload) is None or set(payload) != {'partition_id', 'sequence'}:
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint pressure requires its original partition and sequence')
        _id(payload['partition_id'])
        _uint(payload['sequence'], positive=True)
        return
    if kind not in CHECKPOINT_EVENTS:
        return
    _digest(work_id)
    _uint(assignment_epoch, positive=True)
    if kind == 'checkpoint_completed':
        if event_schema == MEMORY_COMPLETED_EVENT_SCHEMA:
            if _plain_mapping(payload) is None or set(payload) != {'cut_id', 'capture_id', 'completion_digest'}:
                raise DataflowError('INVALID_CONTRACT', 'Memory completed capture requires its original completion digest')
            for name in ('cut_id', 'capture_id', 'completion_digest'):
                _digest(payload[name])
            return
        if _plain_mapping(payload) is None or set(payload) != {'cut_id', 'capture_id', 'completion_ref'}:
            raise DataflowError('INVALID_CONTRACT', 'Completed capture requires its original completion reference')
        _digest(payload['cut_id'])
        _digest(payload['capture_id'])
        if _plain_mapping(payload['completion_ref']) is None:
            raise DataflowError('INVALID_CONTRACT', 'Completed capture requires a typed original material reference')
        from .dataflow_codec import _validate_payload
        from .dataflow import WORK_COMPLETION_MEDIA
        ref = dict(payload['completion_ref'])
        _validate_payload(ref, 'ArtifactRef')
        if ref['media_type'] != WORK_COMPLETION_MEDIA:
            raise DataflowError('INVALID_CONTRACT', 'Completed capture must name original WorkCompletion material')
        return
    if kind == 'checkpoint_released':
        if _plain_mapping(payload) is None or set(payload) != {'cut_id', 'capture_id'}:
            raise DataflowError('INVALID_CONTRACT', 'Capture release requires its original cut and capture')
        _digest(payload['cut_id'])
        _digest(payload['capture_id'])
        return
    detail = {'checkpoint_captured': 'output_frontier', 'checkpoint_saved': 'contribution_wire',
              'checkpoint_gap_saved': 'gap'}[kind]
    extra = {'source_window_usage'} if event_schema in (SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA, CAPTURED_EVENT_SCHEMA) else set()
    if event_schema == CAPTURED_EVENT_SCHEMA:
        extra.add('input_boundary')
    if _plain_mapping(payload) is None or set(payload) != {'cut_id', 'capture_id', 'boundary_digest', detail} | extra:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint event has unexpected or missing fields')
    if extra:
        from .execution_shares import _validate_source_window_usage
        _validate_source_window_usage(payload['source_window_usage'], frozen=True)
    _digest(payload['cut_id'])
    _digest(payload['capture_id'])
    _digest(payload['boundary_digest'])
    if 'input_boundary' in extra:
        value = payload['input_boundary']
        from .checkpoint_gap_control import validate_checkpoint_input_boundary_shape
        if type(value) is dict:
            validate_checkpoint_input_boundary_shape(value)
        if (_plain_mapping(value) is None or set(value) != {'schema', 'cut_id', 'capture_id', 'work_id',
                'assignment_epoch', 'boundary_digest', 'streams'}
                or value['schema'] != 'demiflow.checkpoint_input_boundary.v1'
                or any(value[key] != payload[key] for key in ('cut_id', 'capture_id', 'boundary_digest'))
                or (value['work_id'], value['assignment_epoch']) != (work_id, assignment_epoch)):
            raise DataflowError('FENCED', 'Frozen input projection differs from its original captured boundary')
    if kind == 'checkpoint_captured':
        if (_plain_mapping(payload['output_frontier']) is None
                or (set(payload['output_frontier']) != {'work_id', 'outputs'}
                    and (set(payload['output_frontier']) != {'schema', 'work_id', 'outputs', 'prefix'}
                         or payload['output_frontier']['schema'] != 'demiflow.logical_output_frontier.v2'))):
            raise DataflowError('INVALID_CONTRACT', 'Captured output frontier has an unknown shape')
        if payload['output_frontier']['work_id'] != work_id:
            raise DataflowError('FENCED', 'Captured frontier belongs to another work')
    elif kind == 'checkpoint_saved' and type(payload['contribution_wire']) is not str:
        raise DataflowError('INVALID_CONTRACT', 'Saved capture requires its original contribution wire')


def decode_checkpoint_captured(event, *, bounds):
    """Decode the original captured event; this does not prove durable saving.

    03 must authenticate the original physical event before supplying it to 11.
    11 then compares the logical output frontier with the actual local boundary.
    """
    from .dataflow import WorkerEvent
    from .local_boundary import decode_logical_output_frontier
    if (type(event) is not WorkerEvent or event.schema not in ('demiflow.dataflow_event.v4', SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA, CAPTURED_EVENT_SCHEMA)
            or event.kind != 'checkpoint_captured' or event.payload_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Capture proof requires the original inline work event')
    value = _Budget(bounds, durable=False).copy(event.payload)
    validate_checkpoint_event_shape(event.kind, value, work_id=event.work_id,
                                    assignment_epoch=event.assignment_epoch, event_schema=event.schema)
    value['output_frontier'] = decode_logical_output_frontier(value['output_frontier'], bounds=bounds)
    if event.schema in (SOURCE_WINDOW_CAPTURED_EVENT_SCHEMA, CAPTURED_EVENT_SCHEMA):
        from .execution_shares import decode_source_window_usage
        value['source_window_usage'] = decode_source_window_usage(value['source_window_usage'], bounds=bounds)
    if event.schema == CAPTURED_EVENT_SCHEMA:
        from .checkpoint_gap_control import decode_checkpoint_input_boundary
        value['input_boundary'] = decode_checkpoint_input_boundary(value['input_boundary'], bounds=bounds)
    return _freeze(value)


def _saved_payload(event, kind, bounds):
    from .dataflow import WorkerEvent
    allowed = (('demiflow.dataflow_event.v4', MEMORY_COMPLETED_EVENT_SCHEMA)
               if kind == 'checkpoint_completed' else ('demiflow.dataflow_event.v4',))
    if (type(event) is not WorkerEvent or event.schema not in allowed
            or event.kind != kind or event.payload_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Saved capture requires its original inline work event')
    value = _Budget(bounds, durable=False).copy(event.payload)
    validate_checkpoint_event_shape(event.kind, value, work_id=event.work_id,
                                    assignment_epoch=event.assignment_epoch, event_schema=event.schema)
    return value


def decode_checkpoint_saved(event, *, bounds):
    """Decode one original business contribution after actual saver completion.

    Event authentication, registered capture identity and actual completion are
    checked by 03/13; this codec cannot manufacture those lifecycle facts.
    """
    value = _saved_payload(event, 'checkpoint_saved', bounds)
    contribution = decode_wire(value['contribution_wire'].encode(), type_name='CutContribution', bounds=bounds)
    if (contribution.schema not in ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5', 'demiflow.dataflow_cut_contribution.v6')
            or contribution.cut_id != value['cut_id'] or contribution.work_id != event.work_id
            or contribution.allocation_id != event.allocation_id or contribution.boot_id != event.boot_id
            or contribution.assignment_epoch != event.assignment_epoch):
        raise DataflowError('FENCED', 'Saved contribution differs from the original event owner')
    return contribution


def decode_checkpoint_gap_saved(event, *, bounds):
    """Validate a material-only gap without constructing a business contribution."""
    from .local_boundary import _gap
    value = _saved_payload(event, 'checkpoint_gap_saved', bounds)
    value['gap'] = _gap(value['gap'], _Budget(bounds))
    return _freeze(value)


def decode_checkpoint_released(event, *, bounds):
    """Decode actual handle retirement; sending a receipt is not retirement."""
    return _freeze(_saved_payload(event, 'checkpoint_released', bounds))


def decode_checkpoint_completed(event, *, bounds):
    """Natural completion won admission; no local capture or saver was created.

    This is not a synthetic saved/released fact. 13 still reads and authenticates
    the original WorkCompletion, and 03 separately adopts work_finished.
    """
    from .dataflow_codec import artifact_reference_from_fields
    value = _saved_payload(event, 'checkpoint_completed', bounds)
    if event.schema == MEMORY_COMPLETED_EVENT_SCHEMA:
        return value['completion_digest']
    ref = artifact_reference_from_fields(value['completion_ref'])
    if ref.size_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Completed capture reference exceeds original material bound')
    return ref


def decode_restored_output_holds(value, *, bounds):
    """Bounded old-material occupancy, never a new output or resource grant."""
    value = _Budget(bounds, durable=False).copy(value)
    _fields(value, {'restore_cut_id', 'sequence', 'outputs'})
    _digest(value['restore_cut_id'])
    _uint(value['sequence'])
    if not isinstance(value['outputs'], Mapping) or len(value['outputs']) > bounds.max_edges:
        raise DataflowError('INVALID_CONTRACT', 'Restored output occupancy exceeds its sealed edge set')
    for edge, counts in value['outputs'].items():
        _digest(edge)
        _fields(counts, {'rows', 'deliveries'})
        _uint(counts['rows'])
        _uint(counts['deliveries'])
        if counts['rows'] < counts['deliveries']:
            raise DataflowError('INVALID_CONTRACT', 'Saved output occupancy cannot omit delivery rows')
    from .recovery_contract import document
    document(value, bounds.max_control_bytes)
    return _freeze(value)


def decode_checkpoint_receipt(value, *, bounds):
    """Closed original ACK command with the exact proved next prefix.

    This codec authenticates no publication. 13 supplies the prefix only after
    the original ACK; 09 still checks the command's current capture and owner.
    """
    from .local_boundary import decode_checkpoint_prefix
    _fields(value, {'kind', 'cut_id', 'capture_id', 'work_id', 'assignment_epoch',
                    'commit_id', 'next_prefix'} | ({'restored_output_holds'} if 'restored_output_holds' in value else set()))
    if 'restored_output_holds' in value:
        decode_restored_output_holds(value['restored_output_holds'], bounds=bounds)
    if value['kind'] != 'receipt':
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint ACK requires the original receipt command')
    for name in ('cut_id', 'capture_id', 'work_id', 'commit_id'):
        _digest(value[name])
    _uint(value['assignment_epoch'], positive=True)
    prefix = decode_checkpoint_prefix(value['next_prefix'], bounds=bounds)
    from .recovery_contract import document
    document(value, bounds.max_control_bytes)
    return _freeze({**value, 'next_prefix': prefix})


def decode_checkpoint_frontier_command(value, *, bounds):
    """Route a producer frontier to an already registered receiver capture.

    Outer work/epoch identify the receiver's original handle. The inner work
    belongs to the original producer; no inference equates these two owners.
    """
    from .local_boundary import decode_logical_output_frontier
    value = _Budget(bounds, durable=False).copy(value)
    common = {'kind', 'cut_id', 'capture_id', 'work_id', 'assignment_epoch'}
    if value.get('schema') == 'demiflow.checkpoint_frontier_control.v2':
        from .checkpoint_gap_control import decode_checkpoint_saver_set
        from .local_boundary import checkpoint_stream_id
        common |= {'schema', 'saver_sets'}
        sets = value['saver_sets']
        if type(sets) is not list or len(sets) > bounds.max_edges:
            raise DataflowError('BUDGET_EXCEEDED', 'Closed saver sets exceed the original edge bound')
        keys = []
        for item in sets:
            decoded = decode_checkpoint_saver_set(item, bounds=bounds)
            keys.append(checkpoint_stream_id(decoded['stream']))
        if keys != sorted(set(keys)) or sum(len(item['members']) for item in sets) > bounds.max_pending_events:
            raise DataflowError('INVALID_CONTRACT', 'Closed saver sets must be canonical within one original bound')
    if set(value) not in (common | {'output_frontier'}, common | {'completion_ref'}):
        raise DataflowError('INVALID_CONTRACT', 'Frontier requires exactly one captured or original completed source')
    if value['kind'] != 'checkpoint_frontier':
        raise DataflowError('INVALID_CONTRACT', 'Unknown checkpoint frontier command')
    for name in ('cut_id', 'capture_id', 'work_id'):
        _digest(value[name])
    _uint(value['assignment_epoch'], positive=True)
    if 'output_frontier' in value:
        value['output_frontier'] = decode_logical_output_frontier(value['output_frontier'], bounds=bounds)
    else:
        from .dataflow import WORK_COMPLETION_MEDIA
        from .dataflow_codec import artifact_reference_from_fields
        ref = artifact_reference_from_fields(value['completion_ref'])
        if ref.media_type != WORK_COMPLETION_MEDIA:
            raise DataflowError('INVALID_CONTRACT', 'Completed frontier requires original WorkCompletion material')
        if ref.size_bytes > min(bounds.max_control_bytes, bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Completed frontier exceeds original material bound')
    return _freeze(value)


@dataclass(frozen=True)
class CheckpointCaptureCommand:
    """One decoded request, with its immutable work, purpose and finite deadline.

    ``cut`` is the original CutRequest. ``gap_binding`` only selects the
    registered material-only stream; a business capture has no gap binding.
    ``deadline_ms`` is remaining time, not permission to extend a repeated
    request's first accepted deadline.
    """

    cut: CutRequest | None
    capture_id: str
    role: str
    work_id: str
    assignment_epoch: int
    deadline_ms: int
    gap_binding: Mapping | None
    native_binding: Mapping | None = None

    @property
    def cut_id(self):
        """Original cut identity without fabricating business membership."""
        return self.cut.cut_id if self.cut is not None else self.native_binding['cut_id']


def decode_checkpoint_capture_command(value, *, bounds: Bounds) -> CheckpointCaptureCommand:
    """Validate the closed envelope and return detached immutable capture facts.

    The receiver must separately check its physical assignment and the original
    registered capture. No field permits arbitrary old work to execute again.
    """
    budget = _Budget(bounds, durable=False)
    command = budget.copy(value)
    versioned = command.get('schema') == 'demiflow.checkpoint_capture_control.v2'
    material = command.get('role') == 'material_only'
    common = {'kind', 'work_id', 'assignment_epoch', 'capture_id', 'role', 'deadline_ms'}
    _fields(command, common | ({'schema'} if versioned else set())
            | ({'native_binding'} if material and versioned else {'cut_wire', 'gap_binding'}))
    if command['kind'] != 'checkpoint_capture' or command['role'] not in ('business', 'material_only'):
        raise DataflowError('INVALID_CONTRACT', 'Unknown checkpoint capture kind or role')
    work_id, capture_id = _digest(command['work_id']), _digest(command['capture_id'])
    epoch, deadline = _uint(command['assignment_epoch'], positive=True), _uint(command['deadline_ms'], positive=True)
    if material:
        if not versioned:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Material-only capture requires its original native registration')
        from .local_boundary import decode_checkpoint_capture_binding
        binding = decode_checkpoint_capture_binding(command['native_binding'], bounds=bounds)
        if binding['role'] != 'material_only' or len(binding['works']) != 1 or binding['completed']:
            raise DataflowError('INVALID_CONTRACT', 'Material capture requires one original receiver registration')
        member, = binding['works']
        gap = binding['gap']
        if (binding['role'] != 'material_only' or member['work_id'] != work_id
                or member['assignment_epoch'] != epoch or gap['start_range']['through_route']
                or not gap['start_range']['blocks']):
            raise DataflowError('FENCED', 'Material-only command differs from its exact registered receiver or selection')
        return CheckpointCaptureCommand(None, capture_id, 'material_only', work_id, epoch, deadline, gap, binding)
    if type(command['cut_wire']) is not str:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint capture requires the original CutRequest wire')
    cut = decode_wire(command['cut_wire'].encode('utf-8'), type_name='CutRequest', bounds=bounds)
    if (cut.work_specs is None or work_id not in cut.work_specs
            or cut.work_assignments[work_id][2] != epoch):
        raise DataflowError('FENCED', 'Checkpoint capture differs from its original work assignment')
    gap = command['gap_binding']
    if gap is not None:
        raise DataflowError('INVALID_CONTRACT', 'Business capture cannot carry material-only authority')
    return CheckpointCaptureCommand(cut, capture_id, command['role'], work_id,
                                    epoch, deadline, _freeze(gap))


def checkpoint_capture_command(cut, *, capture_id, role, work_id, assignment_epoch,
                               deadline_ms, gap_binding, bounds: Bounds, native_binding=None) -> dict:
    """Encode the registered capture through the same decoder used by 08/09."""
    from .dataflow import thaw_json
    value = dict(schema='demiflow.checkpoint_capture_control.v2', kind='checkpoint_capture', work_id=work_id,
        assignment_epoch=assignment_epoch, capture_id=capture_id, role=role, deadline_ms=deadline_ms)
    if role == 'material_only':
        native_binding = _Budget(bounds, durable=False).copy(native_binding)
        gap_binding = None if gap_binding is None else _Budget(bounds, durable=False).copy(gap_binding)
        if cut is not None or native_binding is None or (gap_binding is not None
                and (type(native_binding) is not dict or gap_binding != native_binding.get('gap'))):
            raise DataflowError('INVALID_CONTRACT', 'Material-only control uses only its original native binding')
        value['native_binding'] = thaw_json(native_binding)
    else:
        if native_binding is not None:
            raise DataflowError('INVALID_CONTRACT', 'Business capture cannot replace its CutRequest')
        value.update(cut_wire=encode_wire(cut, type_name='CutRequest', bounds=bounds).decode(),
                     gap_binding=None if gap_binding is None else _Budget(bounds, durable=False).copy(gap_binding))
    decode_checkpoint_capture_command(value, bounds=bounds)
    return value


def validate_checkpoint_capture_owner(command, *, assignment, work, assignment_epoch) -> None:
    """Match a decoded request to the actual physical and logical Worker owner.

    Capture identity is derived from the original action/cut and unit, including
    the exact receiver birth for material-only work. Journal authorization and
    the physical runtime's first deadline remain the responsibility of callers.
    """
    if type(command) is not CheckpointCaptureCommand:
        raise DataflowError('INVALID_CONTRACT', 'Capture owner check requires a decoded command')
    cut, lease = command.cut, assignment.lease
    if command.role == 'material_only':
        from .dataflow_codec import wire_digest
        from .local_boundary import checkpoint_logical_unit_id
        binding = command.native_binding
        member, = binding['works']
        coordinates = dict(plan_revision=assignment.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
        root = checkpoint_storage_key(assignment.action_id, binding['cut_id'])
        gap = command.gap_binding
        if (command.work_id != work.work_id or command.assignment_epoch != assignment_epoch
                or (member['allocation_id'], member['boot_id'], member['assignment_epoch'])
                    != (lease.allocation_id, lease.boot_id, assignment_epoch)
                or member['work_digest'] != wire_digest(work, 'PartitionWork', assignment.bounds)
                or binding['plan_revision'] != assignment.plan_revision or binding['cut_key'] != root
                or binding['unit_id'] != checkpoint_logical_unit_id(**coordinates)
                or work.stage_id != lease.stage_id or work.partition_id not in lease.partition_ids
                or gap['target_partition'] != work.partition_id
                or not any(spec.edge_id == gap['edge_id'] and spec.route_epoch == gap['route_epoch']
                    and gap['producer_partition'] in spec.producer_partitions
                    and gap['target_partition'] in spec.consumer_partitions for spec in assignment.inputs)):
            raise DataflowError('FENCED', 'Material capture differs from original native work and edge binding')
        expected = checkpoint_gap_capture_key(root, **coordinates,
            **{name: gap[name] for name in ('edge_id', 'producer_partition', 'target_partition', 'route_epoch', 'downstream_boundary')},
            work_id=work.work_id, allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=assignment_epoch,
            start_range=gap['start_range'] if binding['schema'] == 'demiflow.checkpoint_capture.v2' else None)
        if expected != command.capture_id:
            raise DataflowError('FENCED', 'Material capture differs from its registered original identity')
        return
    if (command.work_id != work.work_id or command.assignment_epoch != assignment_epoch
            or cut.work_specs[work.work_id] != work or cut.plan_revision != assignment.plan_revision
            or cut.work_assignments[work.work_id] != (lease.allocation_id, lease.boot_id, assignment_epoch)
            or work.stage_id != lease.stage_id or work.partition_id not in lease.partition_ids):
        raise DataflowError('FENCED', 'Capture differs from its original physical or logical Worker')
    root = checkpoint_storage_key(assignment.action_id, cut.cut_id)
    unit = dict(plan_revision=cut.plan_revision, stage_id=work.stage_id, partition_id=work.partition_id)
    from .chunk_checkpoint import CUT_SCHEMA
    if cut.schema == CUT_SCHEMA:
        if assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10') or not assignment.chunk_policies:
            raise DataflowError('FENCED', 'Chunk capture has no original sealed assignment')
        if work.chunk is not None:
            from .chunk_work import validate_chunk_work
            validate_chunk_work(work, action_id=assignment.action_id, plan_revision=assignment.plan_revision,
                stages=assignment.stages, splits=assignment.source_splits, policies=assignment.chunk_policies,
                bounds=assignment.bounds)
        elif (not work.source_split_ids or not set(work.source_split_ids) <=
              {split.split_id for split in assignment.source_splits}
              or not any(set(work.source_split_ids) <= set(policy.source_split_ids)
                         for policy in assignment.chunk_policies.values())):
            raise DataflowError('FENCED', 'Chunk source capture changed its original assigned splits')
    elif work.partition_id not in assignment.capture_cohort:
        raise DataflowError('FENCED', 'Business capture has no original deployed cohort')
    expected = checkpoint_capture_key(root, **unit)
    if command.capture_id != expected:
        raise DataflowError('FENCED', 'Capture identity differs from the registered original purpose')


def checkpoint_bundle_members(command, *, bounds):
    """One original active Worker route; completed cut members stay with 13.

    This is the host's observation/real-release wait set, not the candidate's
    durable capture membership or the Driver's completed-work save authority.
    """
    if type(command) is not CheckpointCaptureCommand or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Capture route requires its original decoded command and Bounds')
    if command.role == 'material_only':
        if command.cut is not None or command.native_binding is None:
            raise DataflowError('INVALID_CONTRACT', 'Material capture route requires its native registration')
        member, = command.native_binding['works']
        if (member['work_id'], member['assignment_epoch']) != (command.work_id, command.assignment_epoch):
            raise DataflowError('FENCED', 'Material route differs from its original registration')
        if bounds.max_pending_events < 1:
            raise DataflowError('BUDGET_EXCEEDED', 'Capture route exceeds its original membership bound')
        return {command.work_id: command.assignment_epoch}
    if type(command.cut) is not CutRequest:
        raise DataflowError('INVALID_CONTRACT', 'Business capture route requires its original CutRequest')
    cut = command.cut
    if (cut.work_specs is None or command.work_id not in cut.work_specs
            or cut.work_assignments[command.work_id][2] != command.assignment_epoch):
        raise DataflowError('FENCED', 'Capture route differs from its original work assignment')
    if command.work_id in cut.handoff_completions:
        raise DataflowError('FENCED', 'Completed capture belongs to the original Driver saver')
    if bounds.max_pending_events < 1:
        raise DataflowError('BUDGET_EXCEEDED', 'Capture route exceeds its original membership bound')
    return {command.work_id: command.assignment_epoch}
