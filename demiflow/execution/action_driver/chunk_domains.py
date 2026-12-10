"""Bounded domain state inside the original driver, scheduler and cut authority.

No source, callback, transport body, resource grant or journal writer lives here.
Every transition consumes an original authenticated observation or owner reply.
"""
from dataclasses import asdict
from hashlib import sha256
import json
import time

from demiflow.execution.contracts.dataflow import ArtifactRef, WorkChunk, WorkCompletion, PartitionWork, SourceCursor
from demiflow.execution.contracts.dataflow_codec import (
    compute_chunk_work_id, compute_chunk_allocation_scope_id, encode_wire, decode_wire, _project_payload,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity


def initialize(ex):
    """Bind only sealed independent domain metadata; never open a source."""
    for policy in ex._physical.chunk_policies.values():
        stages = tuple(sorted((stage for stage in ex._physical.stages
            if set(stage.occurrences).intersection(policy.occurrences)),
            key=lambda stage: policy.occurrences.index(stage.occurrences[0])))
        source = policy.occurrences[0]
        if not stages or source not in ex._graph.sources or stages[0].occurrences != (source,):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk launch needs its proved independent source work')
        available = {split.split_id: split for split in ex._physical.splits if split.source_id == source}
        if not policy.source_split_ids or any(key not in available for key in policy.source_split_ids):
            raise DataflowError('FENCED', 'Chunk domain lost its original source split membership')
        cursors = {key: SourceCursor(key, available[key].start_cursor, 0, False, None, ())
                   for key in policy.source_split_ids}
        ex._chunk_domains[policy.domain_id] = dict(stages=tuple(s.stage_id for s in stages),
            next_source=(0, 0), source_cursors=cursors,
            next_delivery=(0, 0), released_position=(0, 0), ready={}, active={}, completed={},
            retained={}, source_closed=False, head_output_rows=0, finished=False, last_ready=None)
    image = ex._restore_image
    if image is not None and image.schema == 'demiflow.dataflow_recovery_image.v6':
        _restore_domains(ex, image)


def _restore_domains(ex, image):
    """Restore bounded positions from 13's exact ACK, without old physical owners."""
    completed = ex._checkpoint.confirmed_chunk_completions(image)
    members = ex._checkpoint.recovery_members(image, bounds=ex._bounds,
        deadline=time.monotonic() + ex._bounds.timeout_ms / 1000)
    _hold(ex, members, copies=2)
    for domain, frontier in image.chunk_frontiers.items():
        state = ex._chunk_domains[domain]
        state.update(source_cursors={cursor.split_id: cursor for cursor in frontier.source_cursors},
            next_delivery=(frontier.next_split_ordinal, frontier.next_chunk_ordinal),
            released_position=frontier.released_position, head_output_rows=frontier.head_output_rows,
            source_closed=all(cursor.end_of_input for cursor in frontier.source_cursors), finished=frontier.finished)
        works = [work for work in image.cut.work_specs.values() if work.chunk is not None and work.chunk.domain_id == domain]
        works.extend(work for work in frontier.ready_work if work.chunk.domain_id == domain)
        for member in members:
            original = member['work']
            if original.chunk is None or original.chunk.domain_id != domain:
                continue
            same = [work for work in works if work.work_id == original.work_id]
            if any(work != original for work in same):
                raise DataflowError('FENCED', 'Chunk recovery changed its authenticated original member')
            if not same:
                works.append(original)
        from demiflow.execution.checkpoint.chunk_inheritance import identity_work
        works.extend(identity_work(completed[key]) for key in (*frontier.completed, *frontier.retained_deliveries)
                     if key not in image.cut.work_specs)
        positions = {}
        for work in works:
            position = work.chunk.split_ordinal, work.chunk.chunk_ordinal
            if position < frontier.released_position:
                raise DataflowError('FENCED', 'Released chunk appeared in the confirmed live window')
            old = positions.get(position)
            if old is None or state['stages'].index(work.stage_id) > state['stages'].index(old.stage_id):
                positions[position] = work
        for position, work in sorted(positions.items()):
            chunk = work.chunk
            entry = dict(position=position, chunk=chunk, work=work, source_ref=None, source_hold=None,
                source_transfer=None, source_owner=None, source_accepted=True, producer=None, handoff=None)
            value = completed.get(work.work_id)
            if value is not None:
                entry['handoff'] = image.cut.handoff_completions[work.work_id]
                if work.stage_id == state['stages'][-1]:
                    entry['completion'] = value
                    role = 'retained' if work.work_id in frontier.retained_deliveries else 'completed'
                    entry['restored_consumed'] = role == 'retained'
                    state[role][position] = entry
                else:
                    channel, = value.channels.values()
                    entry['work'] = _work(ex, chunk, previous_stage=work.stage_id,
                        producer_partition=work.partition_id, root=channel['root_ref'])
                    state['ready'][position] = entry
            else:
                # Original active work resumes its saved cursor; never-started
                # ready work opens its reliable root at zero through the same slot.
                state['ready'][position] = entry
            _hold(ex, entry, copies=2)
        ranges = [work.chunk for work in positions.values()]
        if frontier.building_chunks:
            last = frontier.building_chunks[-1]
            state['next_source'] = (last.split_ordinal, last.chunk_ordinal)
            state['restored_building'] = last
        elif ranges:
            last = max(ranges, key=lambda chunk: (chunk.split_ordinal, chunk.chunk_ordinal))
            state['next_source'] = ((last.split_ordinal + 1, 0) if last.last_in_split else
                                    (last.split_ordinal, last.chunk_ordinal + 1))
        else:
            state['next_source'] = frontier.released_position
        _retire_confirmed_durable(ex, domain)


def _hold(ex, value, *, copies=1):
    residency = ex._control_residency
    if residency is not None:
        residency.reserve_retained(value, copies=copies)


def _scope_store(ex, chunk):
    policy = ex._physical.chunk_policies[chunk.domain_id]
    if policy.handoff_mode == 'memory_incremental':
        return ex._store
    scope = compute_chunk_allocation_scope_id(ex._run_id(), ex._action.action_id,
        chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal)
    return ex._store.scoped(scope, bounds=ex._bounds)


def _decode(ex, event, *, name, completion_work=None):
    from demiflow.execution.contracts.chunk_control import decode_chunk_event
    value = decode_chunk_event(event, bounds=ex._bounds)
    if type(value) is ArtifactRef:
        if completion_work is not None:
            ex._control_residency.check_completion(completion_work,
                owner=(event.allocation_id, event.boot_id, event.assignment_epoch), encoded_bytes=value.size_bytes)
            raw = b''.join(ex._store.read(value, max_bytes=ex._bounds.max_control_bytes))
            return decode_wire(raw, type_name=name, bounds=ex._bounds), value
        port = ex._control_residency.event_port(event) if ex._control_residency is not None else None
        if port is not None:
            port.reserve_raw(value.size_bytes)
        raw = b''.join(ex._store.read(value, max_bytes=ex._bounds.max_control_bytes))
        return (decode_wire if port is None else port.decode_wire)(raw, type_name=name, bounds=ex._bounds), value
    raw = encode_wire(value, type_name=name, bounds=ex._bounds)
    if completion_work is not None:
        ex._control_residency.check_completion(completion_work,
            owner=(event.allocation_id, event.boot_id, event.assignment_epoch), encoded_bytes=len(raw))
    return value, sha256(raw).hexdigest()


def _work(ex, chunk, *, previous_stage, producer_partition, root):
    state = ex._chunk_domains[chunk.domain_id]
    stage_id = state['stages'][state['stages'].index(previous_stage) + 1]
    stage = next(stage for stage in ex._physical.stages if stage.stage_id == stage_id)
    previous = next(stage for stage in ex._physical.stages if stage.stage_id == previous_stage)
    edge, = (edge for edge in ex._physical.exchanges if edge.chunk_domain_id == chunk.domain_id
             and producer_partition in edge.producer_partitions
             and set(edge.consumer_partitions).intersection(stage.partitions)
             and set(edge.producer_partitions).intersection(previous.partitions))
    partition = (edge.consumer_partitions[edge.producer_partitions.index(producer_partition)]
                 if edge.routing == 'forward' else edge.consumer_partitions[0])
    work = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(ex._action.action_id,
        ex._physical.plan_revision, stage_id, partition, chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal),
        stage_id, partition, (), (root,), chunk)
    from demiflow.execution.contracts.chunk_work import validate_chunk_work
    validate_chunk_work(work, action_id=ex._action.action_id, plan_revision=ex._physical.plan_revision,
        stages=ex._physical.stages, splits=ex._physical.splits, policies=ex._physical.chunk_policies,
        bounds=ex._physical.bounds)
    return work


def _source_accept(ex, entry):
    if ex._cut is not None or ex._checkpoint_requested:
        return  # The source retains newly read descriptors until its fixed capture.
    chunk, ref = entry['chunk'], entry['source_ref']
    work_id, (allocation, boot, epoch) = entry['source_owner']
    endpoint = ex._endpoints[allocation]
    if endpoint.worker_identity[1] != boot:
        raise DataflowError('FENCED', 'Source custody changed its original physical birth')
    command = dict(schema='demiflow.source_chunk_accepted.v1', kind='source_chunk_accepted',
        work_id=work_id, assignment_epoch=epoch,
        chunk_ref=asdict(ref) if type(ref) is ArtifactRef else None,
        chunk_wire=(None if type(ref) is ArtifactRef else dict(schema='demiflow.runtime_wire.v6',
                    type='WorkChunk', payload=_project_payload(chunk, 'WorkChunk', bounds=ex._bounds))),
        transfer_operation_id=entry['source_transfer'])
    endpoint.send_business(command)
    endpoint.flush_business()
    entry['source_accepted'] = True


def accept_ready(ex, event):
    """Adopt an exact original source range inside W, then acknowledge custody."""
    chunk, ref = _decode(ex, event, name='WorkChunk')
    source = ex._works.get(event.work_id)
    owner = (event.allocation_id, event.boot_id, event.assignment_epoch)
    policy = ex._physical.chunk_policies.get(chunk.domain_id) if type(chunk) is WorkChunk else None
    if (source is None or source.chunk is not None or policy is None
            or ex._phase_work_assignments.get(event.work_id) != owner
            or chunk.start_cursor.split_id not in source.source_split_ids
            or chunk.split_ordinal >= len(policy.source_split_ids)
            or chunk.start_cursor.split_id != policy.source_split_ids[chunk.split_ordinal]
            or chunk.row_count > policy.max_rows or chunk.encoded_bytes > policy.max_input_bytes
            or (type(ref) is ArtifactRef) != (policy.handoff_mode == 'durable_incremental')):
        raise DataflowError('FENCED', 'Source ready differs from its original sealed work and range')
    state, position = ex._chunk_domains[chunk.domain_id], (chunk.split_ordinal, chunk.chunk_ordinal)
    prior = state['ready'].get(position)
    if prior is None and state['last_ready'] is not None and state['last_ready']['position'] == position:
        prior = state['last_ready']
    if prior is not None:
        if (prior['chunk'], prior['source_ref'], prior['source_owner']) != (chunk, ref, (event.work_id, owner)):
            raise DataflowError('FENCED', 'Repeated source ready changed its original material')
        _source_accept(ex, prior)
        return prior['work']
    building = state.get('restored_building')
    expected_start = (building.start_cursor if building is not None and
        (building.split_ordinal, building.chunk_ordinal) == position else state['source_cursors'][chunk.start_cursor.split_id])
    if (state['next_source'] != position or expected_start != chunk.start_cursor
            or building is not None and chunk.end_cursor.next_sequence < building.end_cursor.next_sequence
            or state['source_closed']):
        raise DataflowError('FENCED', 'Source ready crossed its original continuous cursor')
    occupied = set(state['ready']) | set(state['active']) | set(state['completed']) | set(state['retained'])
    if len(occupied) >= policy.max_pending_chunks:
        raise DataflowError('CAPACITY_PENDING', 'Original domain W still owns the oldest source positions', retryable=True)
    if type(ref) is ArtifactRef:
        from demiflow.execution.storage.segments import block_totals
        actual = block_totals(ex._store, chunk.input_ref, ex._bounds)
        if actual != (chunk.row_count, chunk.encoded_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Source ready counts differ from its actual material')
    else:
        from demiflow.execution.contracts.transport import endpoint_from_document
        block = chunk.input_ref
        if (getattr(block, 'peer', None) is None
                or endpoint_from_document(block.peer['producer']) != ex._endpoints[event.allocation_id].binding_snapshot().installed_transport
                or (block.row_count, block.encoded_bytes) != (chunk.row_count, chunk.encoded_bytes)):
            raise DataflowError('FENCED', 'Source ready differs from its actual physical outbox')
    work = _work(ex, chunk, previous_stage=source.stage_id, producer_partition=source.partition_id, root=chunk.input_ref)
    hold = identity(['driver-source-chunk-v1', ex._run_id(), ex._action.action_id,
                     event.work_id, event.assignment_epoch, chunk.domain_id, *position])
    entry = dict(position=position, chunk=chunk, work=work, source_ref=ref, source_hold=hold,
        source_transfer=None, source_owner=(event.work_id, owner),
        producer=(event.allocation_id, event.boot_id, event.work_id, event.assignment_epoch, source.partition_id),
        handoff=None, source_accepted=False)
    _hold(ex, entry, copies=2)
    if type(ref) is ArtifactRef:
        reply = _scope_store(ex, chunk).retain_closure(ref, owner=hold)
        if reply.present is not True or reply.charged_bytes:
            raise DataflowError('UNKNOWN_EFFECT', 'Source receiving closure is incomplete')
        entry['source_transfer'] = reply.operation_id
    state['ready'][position] = entry
    state['last_ready'] = entry
    state.pop('restored_building', None)
    state['source_cursors'][chunk.start_cursor.split_id] = chunk.end_cursor
    state['next_source'] = ((chunk.split_ordinal + 1, 0) if chunk.last_in_split
                            else (chunk.split_ordinal, chunk.chunk_ordinal + 1))
    _source_accept(ex, entry)
    return work


def register_input(ex, work, lease, epoch):
    """07/15 reserved identity enters 11 before the original 08 assign command."""
    from demiflow.execution.contracts.transport import transfer_document
    policy = ex._physical.chunk_policies[work.chunk.domain_id]
    if policy.handoff_mode != 'memory_incremental' or all(type(ref) is ArtifactRef for ref in work.input_refs):
        return
    position = work.chunk.split_ordinal, work.chunk.chunk_ordinal
    entry = ex._chunk_domains[work.chunk.domain_id]['ready'][position]
    if entry['work'] != work:
        raise DataflowError('FENCED', 'Chunk input lost its original ready work')
    allocation, boot, producer_work, producer_epoch, partition = entry['producer']
    producer, receiver = ex._endpoints[allocation], ex._endpoints[lease.allocation_id]
    if producer.worker_identity[1] != boot:
        raise DataflowError('FENCED', 'Chunk producer differs from original body owner')
    block, = work.input_refs
    spec, = (spec for spec in receiver.execution_view().assignment.inputs if spec.chunk_domain_id == work.chunk.domain_id)
    payload = dict(delivery_id=block.block_id, producer_partition=partition, target_partition=work.partition_id,
        edge_id=spec.edge_id, route_epoch=spec.route_epoch, block=transfer_document(block, bounds=ex._bounds),
        first_route_sequence=0 if block.row_count else None, last_route_sequence=block.row_count - 1 if block.row_count else None)
    ex._exchange.route(payload, spec, producer, {work.partition_id: receiver}, parking=False,
        bounds=ex._bounds, dispatch=False, producer_work=(producer_work, producer_epoch),
        receiver_work=(work.work_id, epoch), chunk_position=(work.chunk.domain_id, *position))


def bind_input(ex, work, lease, epoch):
    """Bind the started, still-paused work to its original retained body."""
    from demiflow.execution.contracts.transport import endpoint_from_document
    from demiflow.execution.contracts.transport_requirements import validate_transport_pair
    state = ex._chunk_domains[work.chunk.domain_id]
    position = (work.chunk.split_ordinal, work.chunk.chunk_ordinal)
    entry = state['active'][position]
    if entry['work'] != work:
        raise DataflowError('FENCED', 'Chunk input lost its original ready work')
    if (ex._physical.chunk_policies[work.chunk.domain_id].handoff_mode != 'memory_incremental'
            or all(type(ref) is ArtifactRef for ref in work.input_refs)):
        return
    allocation, boot, producer_work, producer_epoch, partition = entry['producer']
    producer, receiver = ex._endpoints[allocation], ex._endpoints[lease.allocation_id]
    block, = work.input_refs
    if producer.worker_identity[1] != boot or endpoint_from_document(block.peer['producer']) != producer.binding_snapshot().installed_transport:
        raise DataflowError('FENCED', 'Ready input lost its actual original physical producer')
    spec, = (spec for spec in receiver.execution_view().assignment.inputs if spec.chunk_domain_id == work.chunk.domain_id)
    deadline = ex._policy.control_timeout_ms
    source, destination = producer.transport_endpoint(deadline_ms=deadline), receiver.transport_endpoint(deadline_ms=deadline)
    shared = producer.bind_transport_reader(destination, reader_endpoint=receiver, deadline_ms=deadline)
    validate_transport_pair(spec.transport_requirement, source, destination, shared_allowed=shared)
    route = dict(edge_id=spec.edge_id, route_epoch=spec.route_epoch,
        producer_partition=partition, target_partition=work.partition_id,
        producer_work_id=producer_work, producer_assignment_epoch=producer_epoch,
        receiver_work_id=work.work_id, receiver_assignment_epoch=epoch)
    receiver.bind_transport(source, destination, shared_allowed=shared, routes=(route,), deadline_ms=deadline,
                            binding_schema='demiflow.transport_binding.v2')
    # This body is read through the original peer, never sent as a new
    # business delivery by a possibly already released producer work. Its
    # bounded physical outbox retains the exact original owner until ACK.
    producer.bind_transport(source, destination, shared_allowed=shared, deadline_ms=deadline)


def observe_completion(ex, item):
    """Replace one active position with its actual next input or terminal hole."""
    value = item['completion']
    chunk = value.chunk
    state = ex._chunk_domains[chunk.domain_id]
    position = (chunk.split_ordinal, chunk.chunk_ordinal)
    prior = state['active'].get(position)
    if prior is None or prior['work'].work_id != value.work_id:
        raise DataflowError('FENCED', 'Chunk completion is outside its original active position')
    entry = dict(prior, producer=(value.allocation_id, value.boot_id, value.work_id,
                                 value.assignment_epoch, value.partition_id), handoff=item['ref'])
    if value.stage_id == state['stages'][-1]:
        if value.channels or len(value.sinks) != 1:
            raise DataflowError('FENCED', 'Chunk terminal lacks its actual final material')
        entry['completion'] = value
        _hold(ex, entry)
        state['completed'][position] = entry
    else:
        if len(value.channels) != 1 or value.sinks:
            raise DataflowError('FENCED', 'Chunk stage lacks its exact next output')
        channel, output = next(iter(value.channels.items()))
        spec = next((spec for spec in ex._physical.exchanges if spec.channel_id == channel), None)
        if (spec is None or spec.chunk_domain_id != chunk.domain_id
                or value.partition_id not in spec.producer_partitions or output['kind'] != 'chunk_output'):
            raise DataflowError('FENCED', 'Chunk output is outside its original sealed boundary')
        entry['work'] = _work(ex, chunk, previous_stage=value.stage_id,
                             producer_partition=value.partition_id, root=output['root_ref'])
        _hold(ex, entry)
        state['ready'][position] = entry
    del state['active'][position]


def _publication_owner(ex, work_id):
    matches = [(state, entry) for state in ex._chunk_domains.values()
               for entry in state['completed'].values()
               if entry['completion'].work_id == work_id]
    if len(matches) != 1:
        raise DataflowError('FENCED', 'Terminal consumption lacks one original domain work')
    return matches[0]


def dispatch_ready(ex, ready, *, frontiers, startup_deadline):
    """Dispatch the original chunk chosen by the shared scheduler queue."""
    work = ready.work
    if work is None or work.chunk is None:
        raise DataflowError('FENCED', 'Chunk dispatch requires its exact logical work')
    selected_state = ex._chunk_domains[work.chunk.domain_id]
    position = work.chunk.split_ordinal, work.chunk.chunk_ordinal
    entry = selected_state['ready'].get(position)
    if entry is None or entry['work'] != work:
        raise DataflowError('FENCED', 'Chosen chunk differs from its original ready owner')
    stage = next(stage for stage in ex._physical.stages if stage.stage_id == work.stage_id)
    from demiflow.execution.hosts.endpoints import _startup_remaining
    try:
        host = ex._scheduler.place_hosts([(stage, ready)])[ready.operation_id]
        lease = ex._scheduler.place(ready, prepare=ex._prepare_launch, host_id=host,
                                    deadline_ms=_startup_remaining(startup_deadline))
    except DataflowError as error:
        if not error.retryable:
            raise
        ex._scheduler.enqueue(ready)
        # The original phase election may retire an idle incompatible stage.
        # An occupied instance is never rebound to another stage here.
        return False
    ex._activate(lease, stage, deadline_ms=_startup_remaining(startup_deadline))
    endpoint = ex._endpoints[lease.allocation_id]
    if ex._dispatch_work(lease, stage, work, chunk_frontiers=frontiers, startup_deadline=startup_deadline) is False:
        ex._scheduler.enqueue(ready)
        return False
    selected_state['active'][position] = entry
    del selected_state['ready'][position]
    ex._await_work_starts((work.work_id,), deadline=startup_deadline)
    epoch = ex._phase_work_assignments[work.work_id][2]
    bind_input(ex, work, lease, epoch)
    endpoint.send_business(dict(kind='resume', publishing=False, observation_rows=0,
                               source_credit=None))
    endpoint.flush_business()
    return True


def advance(ex, domain_id):
    """Advance only original vacant slots and the true terminal consumed prefix."""
    state = ex._chunk_domains[domain_id]
    if ex._cut is not None or ex._checkpoint_requested or ex._stopping:
        return
    _retire_confirmed_memory(ex, domain_id)
    _retire_confirmed_durable(ex, domain_id)
    progress = ex._terminal.publication_progress()
    if progress is not None:
        publication_state, _ = _publication_owner(ex, progress[0])
        publication_state['head_output_rows'] = progress[1]
    drained = ex._terminal.poll_drained_work()
    if drained is not None:
        publication_state, entry = _publication_owner(ex, drained)
        position = publication_state['next_delivery']
        if publication_state['completed'].get(position) is not entry:
            raise DataflowError('FENCED', 'Terminal consumption crossed an original source hole')
        entry['terminal_rows'] = publication_state['head_output_rows']
        publication_state['retained'][position] = publication_state['completed'].pop(position)
        chunk = entry['chunk']
        publication_state['next_delivery'] = ((chunk.split_ordinal + 1, 0) if chunk.last_in_split
                                  else (chunk.split_ordinal, chunk.chunk_ordinal + 1))
        publication_state['head_output_rows'] = 0
        _retire_confirmed_memory(ex, chunk.domain_id)
    if (ex._terminal.publication_progress() is None or ex._terminal.continuation_pending()) and not ex._terminal.replay_pending:
        entry = state['completed'].get(state['next_delivery'])
        if entry is not None:
            value = entry['completion']
            (sink_id, ref), = value.sinks.items()
            port = ex._control_residency.retained_port() if ex._control_residency is not None else None
            if port is not None:
                port.reserve_raw(ref.size_bytes)
            raw = b''.join(ex._store.read(ref, max_bytes=ex._bounds.max_control_bytes))
            manifest = json.loads(raw) if port is None else port.decode(raw)
            ex._terminal.append_publication(dict(work_id=value.work_id,
                chunk=_project_payload(value.chunk, 'WorkChunk', bounds=ex._bounds), manifest=manifest),
                work=entry['work'], action_id=ex._action.action_id, sink_id=sink_id,
                start_row=state['head_output_rows'])
    state['finished'] = (state['source_closed'] and state['next_delivery'][0] == len(
        ex._physical.chunk_policies[domain_id].source_split_ids)
        and not state['ready'] and not state['active'] and not state['completed'])
    # Durable W awaits a real ACK; memory W instead awaits actual peer/work
    # release and can circulate without one. Its separate original custody
    # window requests a cut only when real metadata/source capacity fills.
    # A full durable W cannot wait for a row/timer trigger larger than W.
    # Request only genuinely new consumed progress; an ACKed prefix waiting
    # for its last physical holder must not start another capture/release loop.
    policy = ex._physical.chunk_policies[domain_id]
    latest = None if ex._restore_image is None else ex._restore_image.chunk_frontiers.get(domain_id)
    confirmed = (0, 0) if latest is None else (latest.next_split_ordinal, latest.next_chunk_ordinal)
    # Let already-admitted work finish while it can still free its execution
    # slot. Pressure means the entire W is now consumed but awaiting this ACK,
    # not merely that a producer has filled W ahead of its live consumers.
    if (policy.handoff_mode == 'durable_incremental'
            and len(state['retained']) >= policy.max_pending_chunks
            and not any(state[role] for role in ('ready', 'active', 'completed'))
            and state['next_delivery'] > confirmed):
        ex.request_checkpoint()
    selected = next_phase(ex)
    if (selected is not None and ex._durable_residency is not None
            and selected != ex._durable_residency.active_index):
        if (not ex._phase_work_assignments and ex._restore_image is not None
                and not any(state[name] for name in ('ready', 'active', 'completed', 'retained'))
                and state['stages'][0] in ex._phases[selected]):
            # The exact consumed ACK and 15's settlement already authorize
            # this empty original phase to leave. Capturing it again would
            # invent a participant and spend another P for no new progress.
            ex._retire_phase(ex._restore_image, chunk_next=selected)
            return
        ex.request_checkpoint()
    # Retained output remains in W until the original ACK and actual body exit.


def dispatch_pending(ex):
    """Authorize ready chunks only after this turn's checkpoint decision."""
    if (ex._cut is not None or ex._checkpoint_requested or ex._stopping
            or ex._cancelled or ex._publication_future is not None):
        return
    from demiflow.execution.contracts.dataflow import ReadyWork
    # Feed the one bounded scheduler queue across domains. A blocked domain
    # cannot hide another domain's head, and no local ready-min becomes a head.
    for candidate_state in ex._chunk_domains.values():
        for position, entry in sorted(candidate_state['ready'].items()):
            if not entry['source_accepted']:
                _source_accept(ex, entry)
            work = entry['work']
            stage = next(stage for stage in ex._physical.stages if stage.stage_id == work.stage_id)
            try:
                ex._scheduler.enqueue(ReadyWork(work=work, resident_bytes=max(
                    stage.resident_bytes, stage.profile.requests['memory_bytes'])))
            except DataflowError as error:
                if error.code != 'CAPACITY_PENDING':
                    raise
                break
    # Bound one control turn even when newly arrived completions make more work.
    for _ in range(ex._bounds.max_pending_events):
        if ex._cut is not None or ex._checkpoint_requested or ex._stopping:
            break
        frontiers = capture_frontiers(ex)
        choice = ex._scheduler.choose(now_ms=ex._services.clock_ms(), chunk_frontiers=frontiers)
        if choice.work is None:
            break
        ready, work = choice.work, choice.work.work
        if work is None or work.chunk is None:
            # Whole/source admission owns its complete memory cohort. Preserve
            # the selected demand for that same pump path, never reinterpret it.
            ex._scheduler.enqueue(ready)
            break
        from demiflow.execution.hosts.endpoints import _startup_deadline
        if not dispatch_ready(ex, ready, frontiers=frontiers,
                startup_deadline=_startup_deadline(ex._policy.control_timeout_ms)):
            break

def next_phase(ex):
    """Select an existing sealed group with actual ready input; grant nothing."""
    residency = ex._durable_residency
    if residency is None or any(state['active'] for state in ex._chunk_domains.values()):
        return None
    for domain in ex._physical.chunk_policies:
        state = ex._chunk_domains[domain]
        if not state['ready']:
            if state['retained']:
                # A cold consumed window may still await actual object GC.
                # Its parked source must not reopen that full/obsolete input.
                return next(index for index, members in enumerate(residency.partition_groups)
                    if any(stage.stage_id == state['stages'][-1] and set(stage.partitions) & set(members)
                           for stage in ex._physical.stages))
            if not state['source_closed'] and not state['completed']:
                return next(index for index, members in enumerate(residency.partition_groups)
                    if any(stage.stage_id == state['stages'][0] and set(stage.partitions) & set(members)
                           for stage in ex._physical.stages))
            continue
        _, entry = min(state['ready'].items())
        work = entry['work']
        # If this same group can consume it, no stop or checkpoint is needed.
        target = next(index for index, members in enumerate(residency.partition_groups)
                      if work.partition_id in members)
        if target == residency.active_index:
            return target
        source_live = any(endpoint.logical_worker_identity[1] is not None
            and endpoint.execution_view().assignment.lease.stage_id == state['stages'][0]
            for endpoint in ex._endpoints.values())
        count = sum(len(state[role]) for role in ('ready', 'active', 'completed', 'retained'))
        if source_live and count < ex._physical.chunk_policies[domain].max_pending_chunks and not state['source_closed']:
            return None  # Finish filling the original bounded source admission.
        return target
    return None


def restored_source_frontier(ex, domain):
    """Project the same ACK with only its original durably settled prefix."""
    from dataclasses import replace
    frontier = ex._restore_image.chunk_frontiers[domain]
    state = ex._chunk_domains[domain]
    if state['released_position'] == frontier.released_position:
        return frontier
    if (state['released_position'] < frontier.released_position
            or state['released_position'] > (frontier.next_split_ordinal, frontier.next_chunk_ordinal)):
        raise DataflowError('FENCED', 'Source settlement crosses its original ACKed consumed prefix')
    completed = ex._checkpoint.confirmed_chunk_completions(ex._restore_image)
    retained = {key: ref for key, ref in frontier.retained_deliveries.items()
        if (completed[key].chunk.split_ordinal, completed[key].chunk.chunk_ordinal) >= state['released_position']}
    return replace(frontier, released_position=state['released_position'], retained_deliveries=retained)


def _retire_confirmed_durable(ex, domain_id):
    """Drop temporary holds after ACK; only 15's actual settled facts return W."""
    policy, image = ex._physical.chunk_policies[domain_id], ex._restore_image
    if (policy.handoff_mode != 'durable_incremental' or image is None
            or image.schema != 'demiflow.dataflow_recovery_image.v6'
            or not any(output.domain_id == domain_id for output in image.drained_outputs)
            or not image.evidence_refs):
        return
    state, frontier = ex._chunk_domains[domain_id], image.chunk_frontiers[domain_id]
    through = frontier.next_split_ordinal, frontier.next_chunk_ordinal
    if through > state['next_delivery']:
        raise DataflowError('FENCED', 'Durable settlement exceeds actual consumed delivery')
    wanted = {}
    for position, entry in sorted(state['retained'].items()):
        if not frontier.released_position <= position < through:
            continue
        if entry['completion'].work_id not in frontier.retained_deliveries:
            raise DataflowError('FENCED', 'Durable settlement lost its original ACKed terminal member')
        ex._exchange.release_chunk_material(domain_id=domain_id, position=position)
        if not ex._exchange.can_cut(domain_id=domain_id, position=position):
            return
        members = [key for key, work in ex._works.items() if work.chunk is not None
            and (work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal) == (domain_id, *position)]
        for key in members:
            item = ex._pending_completions.get(key)
            if item is None:
                continue  # Original cold ACK has no current producer custody.
            if not item['released']:
                return
            proof = image.cut.handoff_completions.get(key)
            if (proof is not None and proof != item['ref']
                    or item['completion'].chunk != entry['chunk']):
                raise DataflowError('FENCED', 'Consumed domain changed its original completed stage')
            # An earlier stage may already have left the current handoff
            # projection. The exact ACKed terminal completion consumes this
            # same source range; it does not need to keep every obsolete stage
            # body alive just to relinquish the driver's temporary hold.
            item['committed'] = True
            ex._release_completed_hold(item)
        ref, owner = entry['source_ref'], entry['source_hold']
        if type(ref) is ArtifactRef and not entry.get('source_hold_released', False):
            reply = _scope_store(ex, entry['chunk']).release_closure(ref, owner=owner)
            if reply.present is not None or reply.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Original durable source hold release is incomplete')
            entry['source_hold_released'] = True
        scope = compute_chunk_allocation_scope_id(ex._run_id(), ex._action.action_id, domain_id, *position)
        wanted[scope] = (position, members)
    if not wanted:
        return
    from demiflow.execution.storage.gc import collect_retired_chunks
    try:
        result = collect_retired_chunks(ex._action, bounds=ex._bounds, cursor=ex._chunk_gc_cursor)
    except BaseException as error:
        try:
            ex._action.context.request_material_gc(ex._bounds)
        except BaseException as cleanup:
            from .dataflow import _retain_cleanup_error
            _retain_cleanup_error(error, cleanup)
        raise
    ex._chunk_gc_cursor = result['next_cursor']
    if result['blocked'] is not None:
        ex._action.context.request_material_gc(ex._bounds)
    settled = state.setdefault('settled_scopes', set())
    settled.intersection_update(wanted)
    settled.update(scope for scope in result['settled_scopes'] if scope in wanted)
    while state['released_position'] < through:
        position = state['released_position']
        scope = compute_chunk_allocation_scope_id(ex._run_id(), ex._action.action_id, domain_id, *position)
        if scope not in settled:
            return
        entry = state['retained'][position]
        _, members = wanted[scope]
        released = tuple(key for key in members if key in ex._scheduler.released_work_ids)
        ex._scheduler.complete_phase(commit_id=image.commit_id, completed_work_ids=released)
        for key in members:
            work = ex._works.pop(key)
            ex._pending_completions.pop(key, None)
            if ex._control_residency is not None:
                ex._control_residency.retire_completion(key)
            ex._phase_work_assignments.pop(key, None)
            ex._work_restore_refs.pop(key, None)
            ex._started_works.discard(key)
            from demiflow.execution.contracts.chunk_checkpoint import participant
            ex._contributions.pop(participant(work), None)
        state['retained'].pop(position)
        settled.remove(scope)
        if state['last_ready'] is not None and state['last_ready']['position'] == position:
            state['last_ready'] = None
        chunk = entry['chunk']
        state['released_position'] = ((chunk.split_ordinal + 1, 0) if chunk.last_in_split
                                      else (chunk.split_ordinal, chunk.chunk_ordinal + 1))
        for endpoint in ex._endpoints.values():
            binding = endpoint.logical_worker_identity[1]
            if binding is None or endpoint.execution_view().assignment.lease.stage_id != state['stages'][0]:
                continue
            work_id, epoch = binding
            source = ex._works[work_id]
            if chunk.start_cursor.split_id not in source.source_split_ids:
                raise DataflowError('FENCED', 'Settled source notice changed its original split')
            endpoint.send_business(dict(schema='demiflow.source_chunk_consumed.v1', kind='source_chunk_consumed',
                work_id=work_id, assignment_epoch=epoch, domain_id=domain_id,
                split_ordinal=chunk.split_ordinal, through_chunk_ordinal=chunk.chunk_ordinal))
            endpoint.flush_business()


def memory_retirement_facts(ex):
    """Borrow the original unconfirmed custody window for the same next cut."""
    for state in ex._chunk_domains.values():
        _hold(ex, state.get('memory_retirements', {}), copies=2)
    values = tuple(slot['fact'] for state in ex._chunk_domains.values()
                   for slot in state.get('memory_retirements', {}).values())
    return values


def _retire_confirmed_memory(ex, domain_id):
    """Return execution W on actual release while retaining unACKed custody."""
    policy = ex._physical.chunk_policies[domain_id]
    if policy.handoff_mode != 'memory_incremental':
        return
    # Cold restored/previously ACKed ranges keep their original retirement
    # path. A new unconfirmed range below never manufactures that ACK.
    _retire_acked_memory(ex, domain_id)
    state = ex._chunk_domains[domain_id]
    slots = state.setdefault('memory_retirements', {})
    while state['released_position'] < state['next_delivery']:
        position = state['released_position']
        entry = state['retained'].get(position)
        if entry is None:
            raise DataflowError('FENCED', 'Memory W lost its original consumed head')
        members = tuple(key for key, work in ex._works.items() if work.chunk is not None
            and (work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal) == (domain_id, *position))
        if not members or any(key not in ex._pending_completions or not ex._pending_completions[key]['released']
                              for key in members):
            return  # Actual work release, not terminal satisfaction, frees W.
        slot = slots.get(position)
        if slot is None:
            from ..contracts.memory_retirement import retirement_window
            count_limit, byte_limit = retirement_window(bounds=ex._bounds, policies=ex._physical.chunk_policies)
            count = sum(len(s.get('memory_retirements', {})) for s in ex._chunk_domains.values())
            if count >= count_limit:
                ex.request_checkpoint()
                return  # Original custody metadata remains bounded.
            custody = ex._terminal.output_custody(entry['completion'].work_id)
            if custody is None or not custody['complete']:
                return
            ex._exchange.release_chunk_material(domain_id=domain_id, position=position)
            if not ex._exchange.can_cut(domain_id=domain_id, position=position):
                return
            original = entry['source_owner']
            if original is None or entry['source_hold'] is None:
                raise DataflowError('FENCED', 'Unconfirmed memory retirement lacks original source custody')
            source_id, owner = original
            source = ex._works.get(source_id)
            if (source is None or ex._phase_work_assignments.get(source_id) != owner
                    or entry['chunk'].start_cursor.split_id not in source.source_split_ids):
                raise DataflowError('FENCED', 'Memory retirement changed its original source work')
            try:
                terminal = entry['completion']
                terminal_work = ex._works[terminal.work_id]
                terminal_owner = ex._phase_work_assignments[terminal.work_id]
                if ex._pending_completions[terminal.work_id]['completion'] != terminal:
                    raise DataflowError('FENCED', 'Retirement changed its actual terminal completion')
                terminal_binding = dict(zip(('allocation_id', 'boot_id', 'assignment_epoch'), terminal_owner))
                # Admit the complete next holder before copying a fact or
                # retiring scheduler/source custody. Leave room for the same
                # cut's validation and immutable metadata coexistence.
                from ..contracts.control_memory import owned_control_memory
                existing = tuple(s.get('memory_retirements', {}) for s in ex._chunk_domains.values())
                proposed = (custody, entry['chunk'], original, members, terminal_work, terminal,
                    terminal_binding, entry['source_ref'], entry['source_hold'],
                    tuple(ex._pending_completions[key] for key in members))
                if 8192 + owned_control_memory((existing, proposed), maximum=ex._bounds.max_resident_bytes) * 2 > byte_limit:
                    ex.request_checkpoint()
                    return
                _hold(ex, (custody, entry['chunk'], original, members, terminal_work, terminal,
                           terminal_binding), copies=8)
                from ..contracts.memory_retirement import MemoryRetirementFact, SCHEMA
                fact = MemoryRetirementFact(SCHEMA, ex._action.action_id, ex._physical.plan_id,
                    ex._physical.plan_revision, domain_id, entry['chunk'], entry['completion'].work_id,
                    source_id, *owner, entry['source_hold'],
                    entry['source_ref'] if type(entry['source_ref']) is ArtifactRef else None, custody,
                    terminal_work=terminal_work, terminal_completion=terminal,
                    terminal_binding=terminal_binding, bounds=ex._bounds)
                # These are original holders transferred from the retiring work
                # maps, not new completion or source authority. No root is dropped.
                slot = dict(fact=fact, chunk=entry['chunk'], work=entry['work'], completion=entry['completion'],
                    source_ref=entry['source_ref'],
                    source_hold=entry['source_hold'], completions=tuple(ex._pending_completions[key] for key in members),
                    members=members, scheduler_retired=False, source_hold_released=False)
                if owned_control_memory((existing, slot), maximum=ex._bounds.max_resident_bytes) > byte_limit:
                    ex.request_checkpoint()
                    return
                _hold(ex, slot)
            except DataflowError as error:
                if error.code not in ('BUDGET_EXCEEDED', 'CAPACITY_PENDING'):
                    raise
                ex.request_checkpoint()
                return  # Retain this original W/custody; an actual cut can free metadata.
            slots[position] = slot
        if slot['members'] != members:
            raise DataflowError('FENCED', 'Memory retirement retry changed its original work set')
        if not slot['scheduler_retired']:
            ex._scheduler.retire_memory_releases(work_ids=members)
            slot['scheduler_retired'] = True
        fact = slot['fact']
        endpoint = ex._endpoints.get(fact.allocation_id)
        if (endpoint is not None and endpoint.worker_identity == (fact.allocation_id, fact.boot_id)
                and endpoint.logical_worker_identity[1] == (fact.source_work_id, fact.assignment_epoch)):
            endpoint.send_business(dict(schema='demiflow.source_chunk_consumed.v1', kind='source_chunk_consumed',
                work_id=fact.source_work_id, assignment_epoch=fact.assignment_epoch, domain_id=domain_id,
                split_ordinal=fact.chunk.split_ordinal, through_chunk_ordinal=fact.chunk.chunk_ordinal))
            endpoint.flush_business()
        elif not state['source_closed']:
            raise DataflowError('FENCED', 'Memory source W notice lost its original live work')
        for key in members:
            work = ex._works.pop(key)
            ex._pending_completions.pop(key)
            if ex._control_residency is not None:
                ex._control_residency.retire_completion(key)
            ex._phase_work_assignments.pop(key)
            ex._work_restore_refs.pop(key, None)
            ex._started_works.discard(key)
            from ..contracts.chunk_checkpoint import participant
            ex._contributions.pop(participant(work), None)
        state['retained'].pop(position)
        if state['last_ready'] is not None and state['last_ready']['position'] == position:
            state['last_ready'] = None
        chunk = fact.chunk
        state['released_position'] = ((chunk.split_ordinal + 1, 0) if chunk.last_in_split
                                      else (chunk.split_ordinal, chunk.chunk_ordinal + 1))


def acknowledge_memory_retirements(ex, image):
    """Only a real same-cut durable output can retire the transferred holders."""
    for domain, state in ex._chunk_domains.items():
        slots = state.get('memory_retirements', {})
        frontier = image.chunk_frontiers.get(domain)
        if frontier is None:
            continue
        for position, slot in tuple(slots.items()):
            fact = slot['fact']
            if position >= frontier.released_position:
                continue
            outputs = [out for out in image.drained_outputs if out.domain_id == domain
                       and out.sink_id == fact.output_custody['sink_id']]
            split = fact.chunk.start_cursor.split_id
            if not any(split in out.start_cursors and split in out.end_cursors
                    and out.start_cursors[split].next_sequence <= fact.chunk.start_cursor.next_sequence
                    and out.end_cursors[split].next_sequence >= fact.chunk.end_cursor.next_sequence for out in outputs):
                raise DataflowError('FENCED', 'ACK omits the original retired memory output range')
            for item in slot['completions']:
                if not item['hold_released']:
                    ex._release_completion_custody(item)
            if type(slot['source_ref']) is ArtifactRef and not slot['source_hold_released']:
                reply = _scope_store(ex, fact.chunk).release_closure(slot['source_ref'], owner=slot['source_hold'])
                if reply.present is not None or reply.charged_bytes:
                    raise DataflowError('UNKNOWN_EFFECT', 'ACKed memory source custody remains owned')
                slot['source_hold_released'] = True
            for key in slot['members']:
                if ex._control_residency is not None:
                    ex._control_residency.retire_completion(key)
            del slots[position]


def _retire_acked_memory(ex, domain_id):
    """Return W only after original ACK custody and real published-body exit."""
    policy = ex._physical.chunk_policies[domain_id]
    image = ex._restore_image
    if (policy.handoff_mode != 'memory_incremental' or image is None
            or image.schema != 'demiflow.dataflow_recovery_image.v6'):
        return
    frontier = image.chunk_frontiers.get(domain_id)
    if frontier is None:
        return
    state = ex._chunk_domains[domain_id]
    through = frontier.next_split_ordinal, frontier.next_chunk_ordinal
    if through > state['next_delivery']:
        raise DataflowError('FENCED', 'Confirmed chunk consumption exceeds its actual live delivery')
    while state['released_position'] < through:
        position = state['released_position']
        entry = state['retained'].get(position)
        if entry is None or entry['completion'].work_id not in frontier.retained_deliveries:
            raise DataflowError('FENCED', 'Chunk retirement lacks the exact ACKed consumed member')
        # Release intent changes no body/credit. The original producer later
        # sends its real release confirmation after every borrowed view exits.
        ex._exchange.release_chunk_material(domain_id=domain_id, position=position)
        if not ex._exchange.can_cut(domain_id=domain_id, position=position):
            return
        members = [key for key, work in ex._works.items() if work.chunk is not None
            and (work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal) == (domain_id, *position)]
        for key in members:
            item = ex._pending_completions.get(key)
            if (item is None or not item['released'] or key not in image.cut.handoff_completions):
                raise DataflowError('FENCED', 'Chunk retirement precedes original work release or ACK custody')
            item['committed'] = True
            ex._release_completed_hold(item)
        ex._scheduler.complete_phase(commit_id=image.commit_id, completed_work_ids=members)
        # Reliable source roots continue under the ACKed recovery generation;
        # relinquish only the driver's temporary original source owner.
        ref, owner = entry['source_ref'], entry['source_hold']
        if type(ref) is ArtifactRef:
            reply = ex._store.release_closure(ref, owner=owner)
            if reply.present is not None or reply.charged_bytes:
                raise DataflowError('UNKNOWN_EFFECT', 'Original source custody release is incomplete')
        chunk = entry['chunk']
        sources = [work for work in ex._works.values() if chunk.start_cursor.split_id in work.source_split_ids]
        if len(sources) != 1:
            raise DataflowError('FENCED', 'Released source range lost its original source work')
        source, = sources
        allocation, boot, epoch = ex._phase_work_assignments[source.work_id]
        endpoint = ex._endpoints[allocation]
        if endpoint.worker_identity[1] != boot:
            raise DataflowError('FENCED', 'Source consumed notice crossed its original physical birth')
        if endpoint.logical_worker_identity[1] == (source.work_id, epoch):
            endpoint.send_business(dict(schema='demiflow.source_chunk_consumed.v1', kind='source_chunk_consumed',
                work_id=source.work_id, assignment_epoch=epoch, domain_id=domain_id,
                split_ordinal=chunk.split_ordinal, through_chunk_ordinal=chunk.chunk_ordinal))
            endpoint.flush_business()
        elif not state['source_closed']:
            raise DataflowError('FENCED', 'Unfinished source cannot lose its original consumed notice')
        for key in members:
            ex._works.pop(key)
            ex._pending_completions.pop(key)
            if ex._control_residency is not None:
                ex._control_residency.retire_completion(key)
            ex._phase_work_assignments.pop(key)
            ex._work_restore_refs.pop(key, None)
            ex._started_works.discard(key)
            from demiflow.execution.contracts.chunk_checkpoint import participant
            ex._contributions.pop(participant(image.cut.work_specs[key]), None)
        state['retained'].pop(position)
        if state['last_ready'] is not None and state['last_ready']['position'] == position:
            state['last_ready'] = None
        state['released_position'] = ((chunk.split_ordinal + 1, 0) if chunk.last_in_split else
                                      (chunk.split_ordinal, chunk.chunk_ordinal + 1))
        if not entry.get('restored_consumed', False) and not entry.get('output_acknowledged', False):
            ex._terminal.acknowledge_publication_range(entry['completion'].work_id,
                                                      end_row=entry['terminal_rows'])


def release_source_custody(ex):
    """After real physical exit/unconfirmed cut cleanup, drop driver roots only."""
    from .dataflow import _retain_cleanup_error
    seen = set()
    failure = None
    for state in ex._chunk_domains.values():
        entries = [entry for name in ('ready', 'active', 'completed', 'retained')
                   for entry in state[name].values()]
        entries.extend(state.get('memory_retirements', {}).values())
        if state['last_ready'] is not None:
            entries.append(state['last_ready'])
        for entry in entries:
            for item in entry.get('completions', ()):
                if not item['hold_released']:
                    try:
                        ex._release_completion_custody(item)
                    except BaseException as exc:
                        failure = _retain_cleanup_error(failure, exc, 'Memory completion custody cleanup also failed: ')
            ref, owner = entry['source_ref'], entry['source_hold']
            if (type(ref) is not ArtifactRef or (ref, owner) in seen
                    or entry.get('source_hold_released', False)):
                continue
            seen.add((ref, owner))
            try:
                reply = _scope_store(ex, entry['chunk']).release_closure(ref, owner=owner)
                if reply.present is not None or reply.charged_bytes:
                    raise DataflowError('UNKNOWN_EFFECT', 'Driver source root cleanup is not confirmed')
                entry['source_hold_released'] = True
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc, 'Source root cleanup also failed: ')
    if failure is not None:
        raise failure


def accept_completion(ex, event):
    """Adopt the same original completion and material before logical release."""
    work = ex._works.get(event.work_id)
    owner = (event.allocation_id, event.boot_id, event.assignment_epoch)
    if (work is None or ex._phase_work_assignments.get(event.work_id) != owner
            or event.work_id not in ex._started_works):
        raise DataflowError('FENCED', 'Chunk completion lacks its actual original dispatched finish')
    if work.chunk is not None:
        value, ref = _decode(ex, event, name='WorkCompletion', completion_work=work)
        domain = work.chunk.domain_id
    else:
        domain, = (domain for domain, state in ex._chunk_domains.items() if work.stage_id == state['stages'][0])
        ref = event.payload_ref
        if type(ref) is not ArtifactRef:
            raise DataflowError('FENCED', 'Source work completion requires its original reliable evidence')
        if ex._control_residency is None:
            raise DataflowError('FENCED', 'Source completion lost its original whole reservation')
        ex._control_residency.check_completion(work, owner=owner, encoded_bytes=ref.size_bytes)
        raw = b''.join(ex._store.read(ref, max_bytes=ex._bounds.max_control_bytes))
        value = decode_wire(raw, type_name='WorkCompletion', bounds=ex._bounds)
        from ..worker.checkpoint_budget import work_completion_member_limits
        from ..contracts.control_memory import validate_work_completion_limits
        stage = next(stage for stage in ex._physical.stages if stage.stage_id == work.stage_id)
        validate_work_completion_limits(value, work_completion_member_limits(
            ex._graph, ex._physical, stage=stage, work=work), bounds=ex._bounds)
    if (type(value) is not WorkCompletion or
            (value.run_id, value.action_id, value.attempt, value.fence, value.plan_id, value.plan_revision,
             value.work_id, value.stage_id, value.partition_id, value.chunk, value.allocation_id,
             value.boot_id, value.assignment_epoch) != (ex._run_id(), ex._action.action_id, ex._attempt(),
             ex._fence(), ex._physical.plan_id, ex._physical.plan_revision, work.work_id, work.stage_id,
             work.partition_id, work.chunk, *owner) or value.operator_states or value.effects or value.buffers):
        raise DataflowError('FENCED', 'Chunk completion differs from its original independent work')
    from .work_satisfaction import validate_completion
    validate_completion(ex, value)
    policy, state = ex._physical.chunk_policies[domain], ex._chunk_domains[domain]
    if work.chunk is None:
        split_ordinals = {policy.source_split_ids.index(key) for key in work.source_split_ids
                          if key in policy.source_split_ids}
        if (value.completion_reason != 'source_exhausted' or value.channels or value.sinks
                or {c.split_id for c in value.sources} != set(work.source_split_ids)
                or len(work.source_split_ids) != 1 or len(split_ordinals) != 1
                or state['next_source'] < (next(iter(split_ordinals)) + 1, 0)):
            raise DataflowError('FENCED', 'Source completion lacks its exact accepted end of input')
        for cursor in value.sources:
            end = state['source_cursors'][cursor.split_id]
            if not cursor.end_of_input or (cursor.offset, cursor.next_sequence) != (end.offset, end.next_sequence):
                raise DataflowError('FENCED', 'Source completion crossed its actual ready frontier')
    elif (value.sources or value.completion_reason != 'chunk_exhausted'
            or (type(ref) is str) != (policy.handoff_mode == 'memory_incremental')):
        raise DataflowError('FENCED', 'Chunk completion lacks its original local input EOF')
    prior = ex._pending_completions.get(work.work_id)
    if prior is not None:
        if prior['ref'] != ref or prior['completion'] != value:
            raise DataflowError('FENCED', 'Repeated completion changed its original content')
        ex._send_completion_accepted(work.work_id)
        return
    if len(ex._pending_completions) >= ex._bounds.max_pending_events:
        raise DataflowError('CAPACITY_PENDING', 'Chunk completion awaits its original checkpoint metadata window', retryable=True)
    hold = identity(['driver-work-completion-v1', value.run_id, value.action_id,
                     value.allocation_id, value.boot_id, value.work_id, value.assignment_epoch])
    item = dict(ref=ref, completion=value, owner=hold, durable_deliveries={},
        accepted=False, released=False, committed=False, hold_released=False,
        transfer_operation_id=None, domain_id=domain, domain_advanced=False)
    _hold(ex, item)
    store = ex._store if work.chunk is None else _scope_store(ex, work.chunk)
    for root in ((ref,) if type(ref) is ArtifactRef else tuple(value.sinks.values())):
        reply = store.retain_closure(root, owner=hold)
        if reply.present is not True or reply.charged_bytes:
            raise DataflowError('UNKNOWN_EFFECT', 'Driver completion custody is incomplete')
        if work.chunk is not None and type(ref) is ArtifactRef:
            item['transfer_operation_id'] = reply.operation_id
    ex._pending_completions[work.work_id] = item
    ex._control_residency.adopt_completion(work.work_id)
    if work.chunk is None:
        state['source_closed'] = all(cursor.end_of_input for cursor in state['source_cursors'].values())
        ex._checkpoint.observe_source_eoi(value.sources)
    elif ex._cut is None:
        observe_completion(ex, item)
        item['domain_advanced'] = True
    ex._done.add(event.allocation_id)
    ex._idle.add(event.allocation_id)
    ex._send_completion_accepted(work.work_id)


def capture_frontiers(ex):
    """Freeze original domain roles, without claiming material or consumption."""
    from demiflow.execution.contracts.dataflow import ChunkFrontier
    result = {}
    for domain, state in ex._chunk_domains.items():
        result[domain] = ChunkFrontier('demiflow.chunk_frontier.v1', domain,
            *state['next_delivery'], tuple(state['source_cursors'].values()),
            tuple(entry['work'] for _, entry in sorted(state['ready'].items())),
            {entry['completion'].work_id: entry['completion'] for entry in state['completed'].values()},
            state['finished'], (), state['head_output_rows'], state['released_position'],
            {entry['completion'].work_id: entry['completion'] for entry in state['retained'].values()})
    return result


def start_capture(ex):
    """Use the one original coordinator and per-unit saver for a nonempty cut."""
    if (not (ex._checkpoint_requested or ex._stopping)
            or ex._cancelled or ex._publication_stopping):
        return
    if any(not item['released'] for key, item in ex._pending_completions.items()
           if key in ex._phase_work_assignments):
        return  # Complete-only capture requires the original released birth.
    if not ex._ensure_checkpoint_capacity():
        return
    owners = dict(ex._phase_work_assignments)
    works = {key: ex._works[key] for key in owners}
    completed = {key: (item['ref'] if type(item['ref']) is ArtifactRef else item['completion'])
                 for key, item in ex._pending_completions.items() if key in owners}
    if not owners:
        raise DataflowError('FENCED', 'Chunk capture has no original source or compute ownership')
    from .checkpoint_capture import CaptureRound
    ex._capture_round = CaptureRound(ex, works, owners, completed=completed,
                                    chunk_frontiers=capture_frontiers(ex))
    ex._cut = ex._capture_round.cut
    ex._capture_round.advance()


def terminal_satisfaction(ex):
    """Freeze only actual accepted take ranges in the original retained window.

    A finished work, source EOI, cancellation or local Limit is not this fact.
    The current partial reader and accepted predecessors come from 12; a fully
    ACKed but physically retained predecessor comes from that exact ACK.
    """
    from ..contracts.terminal_prefix import freeze_terminal_prefix, SATISFACTION_SCHEMA
    declaration = ex._action.declaration
    if (declaration.get('kind') != 'take' or ex._limit is None
            or declaration.get('arguments', {}).get('limit') != ex._limit
            or ex._terminal_seen != ex._limit):
        raise DataflowError('FENCED', 'Terminal satisfaction lacks its original actual take count')
    terminals = [(node, policy) for node in ex._graph.nodes if node.occurrence_id in ex._graph.terminals
                 for policy in ex._physical.chunk_policies.values() if node.occurrence_id in policy.occurrences]
    if len(terminals) != 1:
        raise DataflowError('FENCED', 'Terminal satisfaction requires its unique original output domain')
    node, policy = terminals[0]
    sink_id = node.kernel.configuration.get('sink_id', node.kernel.kind)
    state = ex._chunk_domains[policy.domain_id]
    image = ex._restore_image
    previous = None if image is None else image.chunk_frontiers.get(policy.domain_id)
    retired = state.get('memory_retirements', {})
    _hold(ex, (retired, state['retained'], state['completed']), copies=3)
    entries = {**retired, **state['retained'], **state['completed']}
    ranges = []
    for position, entry in sorted(entries.items()):
        if position < state['released_position'] and position not in retired:
            raise DataflowError('FENCED', 'Terminal retained window precedes its actual release position')
        work, completion = entry['work'], entry['completion']
        ref = completion.sinks.get(sink_id)
        if ref is None:
            raise DataflowError('FENCED', 'Terminal work lacks its original output carrier')
        custody = ex._terminal.output_custody(work.work_id)
        if custody is None:
            if previous is None or work.work_id not in previous.retained_deliveries:
                # Later ready/completed output that the terminal never accepted
                # contributes no range and cannot authorize any stop.
                if position >= state['next_delivery']:
                    break
                raise DataflowError('FENCED', 'Terminal prefix lost original unconfirmed custody')
            # Already accepted by the exact prior ACK, but still in this
            # original physical window. Read only its authenticated manifest.
            from ..storage.reading import read_sink_json
            from ..outputs.manifests import MANIFEST_MEDIA, validate_work_manifest
            port = ex._control_residency.retained_port()
            port.reserve_raw(ref.size_bytes)
            manifest = read_sink_json(ex._store, ref, max_bytes=ex._bounds.max_control_bytes,
                                      media_type=MANIFEST_MEDIA)
            validate_work_manifest(manifest, action_id=ex._action.action_id, sink_id=sink_id,
                                   expected_work=work, bounds=ex._bounds)
            start = end = total = manifest['total_rows']
        else:
            if (custody['work_id'] != work.work_id or custody['domain_id'] != policy.domain_id
                    or custody['sink_id'] != sink_id
                    or (custody['chunk']['split_ordinal'], custody['chunk']['chunk_ordinal']) != position):
                raise DataflowError('FENCED', 'Terminal custody differs from the original work and output')
            start, end = custody['consumed_range']
            total = custody['total_rows']
        ranges.append(dict(work_id=work.work_id, split_ordinal=work.chunk.split_ordinal,
            chunk_ordinal=work.chunk.chunk_ordinal, last_in_split=work.chunk.last_in_split,
            start=start, end=end, total_rows=total, data_ref=asdict(ref)))
        if end < total:
            break
    value = dict(schema=SATISFACTION_SCHEMA, action_id=ex._action.action_id,
        plan_id=ex._physical.plan_id, plan_revision=ex._physical.plan_revision,
        domain_id=policy.domain_id, sink_id=sink_id, terminal_id=node.occurrence_id,
        action_kind='take', limit=ex._limit, accepted_rows=ex._terminal_seen, satisfied=True, ranges=ranges)
    if (sum(item['end'] - item['start'] for item in ranges) != ex._terminal_seen - ex._confirmed_rows
            or ranges and (ranges[0]['split_ordinal'], ranges[0]['chunk_ordinal']) !=
                (min(retired) if retired else state['released_position'])):
        raise DataflowError('FENCED', 'Terminal prefix omits actual consumption or its original retained head')
    _hold(ex, value, copies=3)
    return freeze_terminal_prefix(value, bounds=ex._bounds)
