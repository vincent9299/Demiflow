"""Original ACKed, still-needed handoffs; no new work or physical authority."""
from demiflow.execution.contracts.dataflow import ArtifactRef, WorkCompletion, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import decode_wire, compute_chunk_work_id, compute_participant_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA


def _fail(message):
    raise DataflowError('FENCED', 'Inherited chunk handoff: ' + message)


def read(coordinator, key, ref, *, maximum, retained):
    bounds, physical = coordinator._physical.bounds, coordinator._physical
    if type(ref) is not ArtifactRef or ref.media_type != WORK_COMPLETION_MEDIA or ref.size_bytes > maximum:
        _fail('material exceeds the original bounded completion carrier')
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import _admit
    held = owned_control_memory((coordinator._last_image, retained), maximum=bounds.max_resident_bytes)
    # Existing store fragments and their joined immutable carrier coexist.
    _admit(held + 2 * ref.size_bytes + 256, bounds.max_resident_bytes, retained=held)
    raw = b''.join(coordinator._store.read(ref, max_bytes=maximum))
    value = decode_wire(raw, type_name='WorkCompletion', bounds=bounds,
                        resident_bytes=bounds.max_resident_bytes, retained=held)
    del raw
    chunk = value.chunk
    context = coordinator._action.context
    if chunk is None:
        _fail('whole completion cannot become a chunk handoff')
    policy = physical.chunk_policies.get(chunk.domain_id)
    stage = next((stage for stage in physical.stages if stage.stage_id == value.stage_id), None)
    if (policy is None or stage is None or value.partition_id not in stage.partitions
            or not set(stage.occurrences) <= set(policy.occurrences)
            or chunk.split_ordinal >= len(policy.source_split_ids)
            or policy.source_split_ids[chunk.split_ordinal] != chunk.start_cursor.split_id
            or (value.run_id, value.action_id, value.plan_id, value.plan_revision)
                != (context.ref.run_id, coordinator._action.action_id, physical.plan_id, physical.plan_revision)
            or value.attempt > context.attempt or value.work_id != key
            or key != compute_chunk_work_id(value.action_id, value.plan_revision, value.stage_id,
                value.partition_id, chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal)
            or value.participant_id != compute_participant_id(value.stage_id, value.partition_id, work_id=key)
            or value.operator_states or value.effects or type(chunk.input_ref) is not ArtifactRef
            or any(type(channel['root_ref']) is not ArtifactRef for channel in value.channels.values())):
        _fail('completion changed its original sealed coordinates or reliable material')
    return value


def select(coordinator, works, frontiers):
    """Select exact previous ACK facts that still have a role in current W."""
    previous = coordinator._last_image
    if previous is None or previous.schema != IMAGE_SCHEMA:
        return {}
    roles = {key: value for frontier in frontiers.values()
             for values in (frontier.completed, frontier.retained_deliveries) for key, value in values.items()
             if key not in works}
    wanted = [work for work in works.values() if work.chunk is not None]
    wanted += [work for frontier in frontiers.values() for work in frontier.ready_work]
    selected, remaining, value = {}, coordinator._physical.bounds.max_control_bytes, None
    for key, ref in previous.cut.handoff_completions.items():
        if key in works or key in previous.completed_work:
            # Whole source EOF is inherited by chunk_sources together with its
            # exact saved W, never as a compute output handoff.
            continue
        value = read(coordinator, key, ref, maximum=remaining, retained=(works, frontiers, selected, value))
        remaining -= ref.size_bytes
        chunk = value.chunk
        frontier = frontiers.get(chunk.domain_id)
        if frontier is None:
            continue
        position = chunk.split_ordinal, chunk.chunk_ordinal
        needed = key in roles or any(work.chunk.domain_id == chunk.domain_id
            and (work.chunk.split_ordinal, work.chunk.chunk_ordinal) == position
            and any(output['root_ref'] in work.input_refs for output in value.channels.values()) for work in wanted)
        if not needed:
            continue
        if position < frontier.released_position:
            _fail('retired original work cannot re-enter the current window')
        if key in roles and roles[key] not in (ref, value):
            _fail('current role differs from the entire original ACKed completion')
        selected[key] = ref
    if not set(roles) <= set(selected):
        _fail('current completed role lacks its exact original ACK reference')
    return selected


def candidate(coordinator, cut):
    selected = select(coordinator, cut.work_specs, cut.chunk_frontiers)
    actual = {key: value for key, value in cut.handoff_completions.items() if key not in cut.work_specs}
    if actual != selected:
        _fail('candidate changed its original bounded ACK handoff set')
    remaining = coordinator._physical.bounds.max_control_bytes
    result = {}
    for key, ref in selected.items():
        result[key] = read(coordinator, key, ref, maximum=remaining, retained=(cut, result))
        remaining -= ref.size_bytes
    return result


def validate_roles(cut, completions):
    """Read-side membership mirrors the candidate's bounded original roles."""
    works = [work for work in cut.work_specs.values() if work.chunk is not None]
    works += [work for frontier in cut.chunk_frontiers.values() for work in frontier.ready_work]
    for key, value in completions.items():
        if key in cut.work_specs:
            continue
        chunk = value.chunk
        frontier = cut.chunk_frontiers.get(chunk.domain_id)
        position = chunk.split_ordinal, chunk.chunk_ordinal
        role = (frontier is not None and key in {*frontier.completed, *frontier.retained_deliveries})
        adjacent = any(work.chunk.domain_id == chunk.domain_id
            and (work.chunk.split_ordinal, work.chunk.chunk_ordinal) == position
            and any(output['root_ref'] in work.input_refs for output in value.channels.values()) for work in works)
        if frontier is None or position < frontier.released_position or not (role or adjacent):
            _fail('original completion has no unretired role in this confirmed window')


def identity_work(value):
    """A passive identity projection for outputs; never an input assignment."""
    from demiflow.execution.contracts.dataflow import PartitionWork
    return PartitionWork('demiflow.partition_work.v1', value.work_id, value.stage_id,
                         value.partition_id, (), (), value.chunk)
