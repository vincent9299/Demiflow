"""Authenticate saved local boundaries against their original kernel bytes."""
import hashlib

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import decode_local_boundary, local_boundary_digest
from demiflow.execution.storage.streams import read_kernel_image
from demiflow.execution.storage.reading import read_sealed_chunks


def persist_completion_boundary(*, work, inputs, outputs, pending_inputs, gaps,
                                prefix, state_ids, store, bounds):
    """Save the producer's original drained whole-work facts before cleanup.

    The caller supplies one frozen processing boundary. This helper neither
    samples a runner nor creates a cut, state snapshot, completion or ACK.
    Storage admission and ownership remain with the original store view.
    """
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_BOUNDARY_SCHEMA, COMPLETED_BOUNDARY_MEDIA, decode_completed_boundary)
    from demiflow.execution.contracts.recovery_contract import document
    from .dataflow_channels import _put_verified
    if type(work) is not PartitionWork or work.chunk is not None:
        raise DataflowError('INVALID_CONTRACT', 'Natural boundary requires its original whole work')
    value = dict(schema=COMPLETED_BOUNDARY_SCHEMA, work_id=work.work_id,
        inputs=inputs, outputs=outputs, pending_inputs=pending_inputs, gaps=gaps,
        prefix=prefix, state_ids=state_ids)
    # The neutral decoder admits the original graph before copying it, rejects
    # pending/gaps, and enforces the original IDs and canonical range order.
    value = decode_completed_boundary(value, bounds=bounds)
    raw = document(thaw_json(value), min(bounds.max_state_bytes, bounds.max_control_bytes))
    return _put_verified(store, raw, media_type=COMPLETED_BOUNDARY_MEDIA)


def _completed_boundary_facts(completion, *, work, graph, physical, store, bounds):
    """Authenticate original natural facts locally; cross-work proof stays 13/11."""
    from demiflow.execution.contracts.dataflow import (
        WorkCompletion, WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3)
    from demiflow.execution.contracts.local_boundary import (
        COMPLETED_BOUNDARY_MEDIA, decode_completed_boundary, checkpoint_source_version,
        checkpoint_stream_id, checkpoint_block_matches)
    from demiflow.execution.contracts.checkpoint import cursor_json
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from .dataflow_channels import read_completion_frontiers, completion_has_exact_coverage, _completion_specs
    from .streams import exchange_stream_targets
    if (type(completion) is not WorkCompletion
            or completion.schema not in (WORK_COMPLETION_SCHEMA_V2, WORK_COMPLETION_SCHEMA_V3)
            or work.chunk is not None or completion.chunk is not None
            or (completion.work_id, completion.stage_id, completion.partition_id)
               != (work.work_id, work.stage_id, work.partition_id)
            or completion.action_id != graph.action_id or graph.dag_id != physical.dag_id
            or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or work.work_id != compute_whole_work_id(graph.action_id, physical.plan_revision,
                                                     work.stage_id, work.partition_id)):
        raise DataflowError('FENCED', 'Natural boundary differs from its original whole work and plan')
    # The original completion guard allows only intersected, smaller recovery
    # ceilings. Run it before reading even the first natural boundary byte.
    boundary_specs = _completion_specs(completion, physical, bounds)
    ref = completion.boundary_ref
    limit = min(bounds.max_state_bytes, bounds.max_control_bytes)
    if ref.size_bytes > limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Natural boundary exceeds its original metadata window')
    value = decode_completed_boundary(b''.join(read_sealed_chunks(store, ref,
        media_type=COMPLETED_BOUNDARY_MEDIA, max_bytes=limit)), bounds=bounds)
    stage = next((s for s in physical.stages if s.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions or value['work_id'] != work.work_id:
        raise DataflowError('FENCED', 'Natural boundary names another original stage or work')
    state_owners = {node.occurrence_id for node in graph.nodes
                    if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')}
    if set(value['state_ids']) != set(completion.operator_states) or not set(value['state_ids']) <= state_owners:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its actual frozen state owners')
    sources = {item.split_id: cursor_json(item) for item in completion.sources}
    actual_sources = {item['stream']['split_id']: thaw_json(item['cursor']) for item in value['inputs']
                      if item['stream']['kind'] == 'source'}
    if (actual_sources != sources or set(sources) != set(work.source_split_ids)
            or sum(item['stream']['kind'] == 'source' for item in value['inputs']) != len(sources)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its original source cursors')
    snapshots = {item.source_id: item for item in physical.sources}
    splits = {item.split_id: item for item in physical.splits}
    specs = {item.edge_id: item for item in boundary_specs.values()}
    edges = {item.edge_id: item for item in graph.edges}
    def stream_identity(stream, *, output, occurrence, port):
        spec, edge = specs.get(stream['edge_id']), edges.get(stream['edge_id'])
        if (spec is None or edge is None or stream['route_epoch'] != spec.route_epoch
                or stream['producer_partition'] not in spec.producer_partitions
                or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])
                or (work.partition_id, occurrence, port) !=
                   ((stream['producer_partition'], edge.producer, edge.output_port) if output else
                    (stream['target_partition'], edge.consumer, edge.input_port))):
            raise DataflowError('FENCED', 'Natural boundary changes its original stream, partition or port')
        return spec
    actual_inputs, actual_outputs = {}, {}
    for item in value['inputs']:
        stream, port = item['stream'], item['port']
        if stream['kind'] == 'source':
            snapshot, split = snapshots.get(stream['source_id']), splits.get(stream['split_id'])
            if (snapshot is None or split is None or split.source_id != snapshot.source_id
                    or port['occurrence_id'] != snapshot.source_id or port['input_port'] is not None
                    or snapshot.source_id not in stage.occurrences
                    or stream['source_version'] != checkpoint_source_version(snapshot)):
                raise DataflowError('FENCED', 'Natural input changes its original sealed source')
            continue
        spec = stream_identity(stream, output=False, occurrence=port['occurrence_id'], port=port['input_port'])
        if (item['coverage']['kind'] == 'finite') != (spec.mode == 'finite_sealed'):
            raise DataflowError('FENCED', 'Natural input changes its original coordinate space')
        key = checkpoint_stream_id(stream)
        if key in actual_inputs:
            raise DataflowError('CORRUPT_ARTIFACT', 'Natural input repeats one original stream')
        actual_inputs[key] = thaw_json(item['coverage'])
    expected_ports = {(edge.producer, edge.output_port) for edge in graph.edges
                      if edge.edge_id in specs and edge.producer in stage.occurrences}
    expected_ports.update((node, 'main') for node in graph.terminals if node in stage.occurrences)
    if {(item['occurrence_id'], item['output_port']) for item in value['outputs']} != expected_ports:
        raise DataflowError('FENCED', 'Natural boundary omits or adds an original logical output port')
    for output in value['outputs']:
        if output['partition_id'] != work.partition_id or output['occurrence_id'] not in stage.occurrences:
            raise DataflowError('FENCED', 'Natural output changes its original occurrence or partition')
        if output['occurrence_id'] in graph.terminals and output['rows']:
            from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
            if (output['data_ref'] is None or artifact_reference_from_fields(dict(output['data_ref']))
                    not in completion.sinks.values()):
                raise DataflowError('CORRUPT_ARTIFACT', 'Natural terminal output lacks its original completed sink material')
        for item in output['blocks']:
            spec = stream_identity(item['stream'], output=True, occurrence=output['occurrence_id'], port=output['output_port'])
            if spec.mode == 'finite_sealed':
                raise DataflowError('FENCED', 'Finite natural output cannot acquire route block coordinates')
            key = checkpoint_stream_id(item['stream'])
            actual_outputs.setdefault(key, []).append(thaw_json(item['block']))
    docs = read_completion_frontiers(completion, physical=physical, store=store, bounds=bounds)
    expected_inputs, expected_outputs = {}, {}
    for doc in docs.values():
        if not completion_has_exact_coverage(doc):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Natural boundary requires original exact channel coverage')
        exact = doc['exact_coverage']
        for direction, table in (('inputs', expected_inputs), ('outputs', expected_outputs)):
            for item in exact[direction]:
                table[checkpoint_stream_id(item['stream'])] = item['coverage']
        for direction in ('inputs', 'outputs'):
            selected = [thaw_json(item) for item in value['prefix'][direction]
                        if item['stream']['edge_id'] == doc['channel_state']['edge_id']]
            if selected != thaw_json(exact['prefix'][direction]):
                raise DataflowError('CORRUPT_ARTIFACT', 'Natural boundary changes its original channel prefix')
    if actual_inputs != expected_inputs:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural input differs from its exact completed channel ranges')
    for key, coverage in expected_outputs.items():
        if coverage['kind'] == 'finite':
            continue  # Its actual manifest/target counts are checked by aggregate finite proof.
        actual = sorted(actual_outputs.pop(key, []), key=lambda block: block['first_route_sequence'])
        expected = coverage['blocks']
        if (len(actual) != len(expected) or any(not checkpoint_block_matches(left, right)
                or left['rows'] != right['rows'] for left, right in zip(actual, expected))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Natural output differs from its exact completed channel ranges')
    if actual_outputs:
        raise DataflowError('CORRUPT_ARTIFACT', 'Natural output adds an unrecorded original stream')
    digests = {}
    for occurrence in value['state_ids']:
        raw = read_kernel_image(store, completion.operator_states[occurrence], bounds,
                                occurrence=occurrence, partition=work.partition_id)
        digests[occurrence] = hashlib.sha256(raw).hexdigest()
    return value, digests


def bind_completed_boundary(completion, *, cut, work, graph, physical, store, bounds):
    """Bind original natural whole facts to one real cut without rerunning work.

    The returned local v4 and digest preserve all input/output positions and
    actual state refs, and bind the exact original WorkCompletion wire digest.
    13 remains responsible for candidate-wide proof and original adoption.
    """
    from demiflow.execution.contracts.dataflow import CutRequest
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_SCHEMA_V4, LOCAL_BOUNDARY_MEDIA_V4, encode_local_boundary
    from .dataflow_channels import _put_verified
    if (type(cut) is not CutRequest or cut.work_specs.get(work.work_id) != work
            or cut.work_assignments.get(work.work_id) !=
               (completion.allocation_id, completion.boot_id, completion.assignment_epoch)
            or completion.participant_id not in cut.participants or cut.plan_revision != physical.plan_revision):
        raise DataflowError('FENCED', 'Natural completion is not an original frozen cut member')
    value, digests = _completed_boundary_facts(completion, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    local = {**thaw_json(value), 'schema': LOCAL_BOUNDARY_SCHEMA_V4,
             'cut_id': cut.cut_id, 'plan_revision': cut.plan_revision,
             'completed_digest': wire_digest(completion, 'WorkCompletion', bounds)}
    digest = local_boundary_digest(cut_id=cut.cut_id, work_id=work.work_id,
        plan_revision=cut.plan_revision, inputs=local['inputs'], outputs=local['outputs'],
        pending_inputs=local['pending_inputs'], state_digests=digests, bounds=bounds,
        prefix=local['prefix'], completed_digest=local['completed_digest'])
    raw = encode_local_boundary(local, bounds=bounds)
    ref = _put_verified(store, raw, media_type=LOCAL_BOUNDARY_MEDIA_V4)
    return ref, decode_local_boundary(raw, bounds=bounds), digest


def persist_completed_chunk_boundary(completion, *, cut, work, physical, store, bounds,
                                     transport, deadline_ms, frame_call, maximum_frame_bytes):
    """Save the registered original memory output in its existing candidate P.

    13 authenticates capture registration and owns the borrowed store view.
    03 owns the single saver and its frame allowance until actual thread exit.
    Only this extra transport reader is ours; saving never ACKs business work
    or changes the original inline completion whose digest identifies the cut.
    """
    from dataclasses import asdict
    from .dataflow_transport import _deadline, _remaining, read_peer, PeerBuffers
    from .gap_capture import borrowed_records
    from .dataflow_channels import _put_verified
    from demiflow.execution.contracts.dataflow import CutRequest, PartitionWork, TransferBlock, WorkCompletion
    from demiflow.execution.contracts.chunk_work import validate_chunk_work
    from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity, saved_progress
    from demiflow.execution.contracts.local_boundary import (
        checkpoint_storage_key, encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3)
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    from demiflow.execution.contracts.transport import endpoint_from_document

    deadline = _deadline(deadline_ms)
    check_stop = lambda: _remaining(deadline)
    if (type(cut) is not CutRequest or type(work) is not PartitionWork
            or type(completion) is not WorkCompletion or type(transport) is not PeerBuffers
            or not callable(frame_call) or type(maximum_frame_bytes) is not int
            or maximum_frame_bytes < 0):
        raise DataflowError('INVALID_CONTRACT', 'Completed save requires its original typed inputs and frame bound')
    owner = completion.allocation_id, completion.boot_id, completion.assignment_epoch
    if (cut.work_specs.get(work.work_id) != work
            or cut.work_assignments.get(work.work_id) != owner
            or cut.handoff_completions.get(work.work_id) != completion
            or (completion.plan_id, completion.plan_revision) != (physical.plan_id, physical.plan_revision)
            or cut.plan_revision != physical.plan_revision or physical.bounds != bounds
            or completion.buffers or transport.endpoint.controller_id is None):
        raise DataflowError('FENCED', 'Completed save differs from its original cut, work or physical owner')
    policy = validate_chunk_work(work, action_id=completion.action_id, plan_revision=physical.plan_revision,
        stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=physical.bounds)
    digest = completed_identity(work, completion, bounds=bounds)
    context = store.checkpoint_context()
    if (context['driver_cut_key'] != checkpoint_storage_key(completion.action_id, cut.cut_id)
            or context['action_id'] != completion.action_id or context['bounds'] != bounds
            or store.store_id != physical.policy.store_id):
        raise DataflowError('FENCED', 'Completed save requires the original candidate storage purpose')
    specs = tuple(spec for spec in physical.exchanges if work.partition_id in spec.producer_partitions)
    if (policy.handoff_mode != 'memory_incremental' or len(specs) > 1
            or set(completion.channels) != {spec.channel_id for spec in specs}
            or any(spec.chunk_domain_id != work.chunk.domain_id or spec.mode != 'memory_incremental'
                   for spec in specs)):
        raise DataflowError('FENCED', 'Completed save differs from its sealed memory output channels')
    output = next(iter(completion.channels.values()), None)
    hold = None
    try:
        saved_output = None
        if output is not None:
            root = output['root_ref']
            if (type(root) is not TransferBlock or root.peer is None or output['kind'] != 'chunk_output'
                    or (output['domain_id'], output['split_ordinal'], output['chunk_ordinal']) !=
                       (work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
                    or (root.row_count, root.encoded_bytes) != (output['rows'], output['encoded_bytes'])):
                raise DataflowError('FENCED', 'Completed output changed its original memory range')
            publisher = endpoint_from_document(root.peer['producer'])
            if (publisher.allocation_id, publisher.boot_id) != owner[:2]:
                raise DataflowError('FENCED', 'Completed output belongs to another physical publisher')
            if output['rows'] > bounds.max_pending_events:
                raise DataflowError('BUDGET_EXCEEDED', 'Completed output exceeds its original row window')
            hold = read_peer(root.peer, bounds=bounds, receiver=transport.endpoint, transport=transport,
                deadline_ms=max(1, int(check_stop() * 1000)), on_released=None, frame_call=frame_call)
            saved_root, rows, size = _save_completed_records(
                borrowed_records(hold, row_count=output['rows'], bounds=bounds, frame_call=frame_call),
                rows=output['rows'], logical_bytes=output['encoded_bytes'], store=store, bounds=bounds,
                partition=work.partition_id, check_stop=check_stop, frame_call=frame_call,
                maximum_frame_bytes=maximum_frame_bytes)
            saved_output = dict(root_ref=asdict(saved_root), rows=rows, encoded_bytes=size)
        state = dict(completed_digest=digest, work_identity=work_identity(work), input_cursor=None,
            input_origins=[], processed_input=None, output=saved_output,
            building_chunks=[], ready_chunks=[], retained_chunks=[])
        prefix = dict(inputs=[], outputs=[], output_positions=[])
        local = dict(schema='demiflow.local_boundary.v3', cut_id=cut.cut_id, work_id=work.work_id,
            plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[], gaps=[],
            state_ids=[], prefix=prefix, chunk_state=state)
        check_stop()
        frame_call(admit_workspace, 4 * metadata_bytes(local), bounds)
        boundary_digest = local_boundary_digest(cut_id=cut.cut_id, work_id=work.work_id,
            plan_revision=cut.plan_revision, inputs=[], outputs=[], pending_inputs=[],
            state_digests={}, bounds=bounds, prefix=prefix, chunk_progress=saved_progress(state, bounds=bounds))
        raw = encode_local_boundary(local, bounds=bounds)
        if len(raw) > min(bounds.max_state_bytes, bounds.max_control_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Completed boundary exceeds its original metadata allowance')
        check_stop()
        ref = _put_verified(store, raw, media_type=LOCAL_BOUNDARY_MEDIA_V3)
        check_stop()
        return ref, decode_local_boundary(raw, bounds=bounds), boundary_digest
    except BaseException as failure:
        # A Future retains its exception after the saver thread exits. Inactive
        # codec/callback frames must not retain borrowed native rows through
        # that traceback. Preserve error chains and source locations while
        # clearing their finished frame locals; actual cleanup still runs below.
        import traceback
        pending, seen = [failure], set()
        while pending:
            error = pending.pop()
            if id(error) in seen:
                continue
            seen.add(id(error))
            traceback.clear_frames(error.__traceback__)
            pending.extend(value for value in (error.__cause__, error.__context__) if value is not None)
        raise
    finally:
        if hold is not None:
            hold.close()


def _save_completed_records(records, *, rows, logical_bytes, store, bounds, partition,
                            check_stop, frame_call, maximum_frame_bytes):
    """Stream the full original body; reconcile the actual writer on all exits."""
    from demiflow.execution.contracts.record_codec import frame_parts
    from demiflow.execution.storage.segments import RecordBlocks
    blocks = RecordBlocks(store, bounds, partition, check_stop=check_stop, partitioned=False,
                          frame_call=frame_call, metadata_accounted=False, reconcile_tail=True)
    count = logical = encoded = 0
    iterator = iter(records)
    try:
        for record in iterator:
            check_stop()
            count += 1
            logical += record.encoded_bytes
            if count > rows or logical > logical_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'Completed body exceeds its original rows or logical bytes')
            size, parts = frame_call(frame_parts, record, bounds, retained=blocks.retained_bytes)
            try:
                if encoded + size > maximum_frame_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Completed body exceeds its original reliable frame bound')
                blocks.append_parts(record, parts, size=size)
                encoded += size
            finally:
                parts.close()
        record = None
        if (count, logical) != (rows, logical_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed body omits original rows or logical bytes')
        check_stop()
        keys = blocks.prepare_blocks()
        if len(keys) != 1:
            raise DataflowError('FENCED', 'Completed body changed its original independent layout')
        tag, ref, actual_rows, actual_bytes = blocks.seal_block(keys[0])
        if tag is not None or (actual_rows, actual_bytes) != (count, encoded):
            raise DataflowError('CORRUPT_ARTIFACT', 'Completed material differs from its actual sealed forest')
        check_stop()
        return ref, actual_rows, actual_bytes
    finally:
        record = None
        try:
            close = getattr(iterator, 'close', None)
            if close is not None:
                close()
        finally:
            iterator = records = None
            blocks.close()


def _read_boundary_material(contribution, *, work, graph, physical, store, bounds):
    """Read the exact saved input/output/state triple, without live Worker state.

    The digest uses each original kernel member's bytes, never its aggregate
    pack reference. The caller compares this value with authenticated capture
    facts during publication, or with the original ACK authority on recovery.
    """
    ref = contribution.local_boundary_ref
    if contribution.schema not in ('demiflow.dataflow_cut_contribution.v5', 'demiflow.dataflow_cut_contribution.v6',
                                    'demiflow.dataflow_cut_contribution.v7') or ref is None:
        raise DataflowError('INVALID_CONTRACT', 'Local validation requires an explicit saved boundary')
    if ref.size_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Local boundary exceeds its original metadata bound')
    boundary = decode_local_boundary(b''.join(read_sealed_chunks(store, ref, media_type=ref.media_type,
        max_bytes=bounds.max_control_bytes)), bounds=bounds)
    from demiflow.execution.contracts.local_boundary import (LOCAL_BOUNDARY_SCHEMA, LOCAL_BOUNDARY_MEDIA,
        LOCAL_BOUNDARY_SCHEMA_V2, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_SCHEMA_V3, LOCAL_BOUNDARY_MEDIA_V3,
        LOCAL_BOUNDARY_SCHEMA_V4, LOCAL_BOUNDARY_MEDIA_V4)
    media = {LOCAL_BOUNDARY_SCHEMA: LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_SCHEMA_V2: LOCAL_BOUNDARY_MEDIA_V2,
             LOCAL_BOUNDARY_SCHEMA_V3: LOCAL_BOUNDARY_MEDIA_V3, LOCAL_BOUNDARY_SCHEMA_V4: LOCAL_BOUNDARY_MEDIA_V4}
    if media[boundary['schema']] != ref.media_type:
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary schema differs from its original material type')
    if (boundary['cut_id'] != contribution.cut_id or boundary['work_id'] != work.work_id
            or boundary['plan_revision'] != physical.plan_revision):
        raise DataflowError('FENCED', 'Saved boundary differs from its original logical work')
    stage = next((item for item in physical.stages if item.stage_id == work.stage_id), None)
    if stage is None or work.partition_id not in stage.partitions:
        raise DataflowError('FENCED', 'Saved work has no original sealed stage')
    completed = (boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V3
                 and boundary['chunk_state']['completed_digest'] is not None)
    owners = {node.occurrence_id for node in graph.nodes
              if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')}
    completed_whole = boundary['schema'] == LOCAL_BOUNDARY_SCHEMA_V4
    if completed_whole and (contribution.schema != 'demiflow.dataflow_cut_contribution.v7'
                            or contribution.completion_ref is None or work.chunk is not None):
        raise DataflowError('FENCED', 'Completed whole boundary lacks its original versioned contribution')
    expected = set(contribution.operator_states) if completed_whole else set() if completed else owners
    if (set(boundary['state_ids']) != expected or not expected <= owners
            or not expected <= set(contribution.operator_states)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary omits or adds an original kernel state owner')
    state_digests = {}
    for occurrence in boundary['state_ids']:
        raw = read_kernel_image(store, contribution.operator_states[occurrence], bounds,
                                occurrence=occurrence, partition=work.partition_id)
        state_digests[occurrence] = hashlib.sha256(raw).hexdigest()
        del raw
    from demiflow.execution.contracts.checkpoint import cursor_json
    sources = {item.split_id: cursor_json(item) for item in contribution.sources}
    saved_sources = {}
    for value in boundary['inputs']:
        if value['stream']['kind'] == 'source':
            split = value['stream']['split_id']
            if split in saved_sources:
                raise DataflowError('CORRUPT_ARTIFACT', 'Local boundary repeats a source split')
            saved_sources[split] = thaw_json(value['cursor'])
    if saved_sources != sources:
        raise DataflowError('CORRUPT_ARTIFACT', 'Saved source cursors differ from the fixed local boundary')
    return boundary, state_digests


def _digest(contribution, boundary, state_digests, *, physical, bounds):
    from demiflow.execution.contracts.chunk_boundary import saved_progress
    progress = (saved_progress(boundary['chunk_state'], bounds=bounds)
                if boundary['schema'] == 'demiflow.local_boundary.v3' else None)
    return local_boundary_digest(cut_id=contribution.cut_id, work_id=contribution.work_id,
        plan_revision=physical.plan_revision, inputs=boundary['inputs'], outputs=boundary['outputs'],
        pending_inputs=boundary['pending_inputs'], state_digests=state_digests, bounds=bounds,
        prefix=boundary.get('prefix'), chunk_progress=progress,
        completed_digest=boundary.get('completed_digest'))


def read_saved_boundary(contribution, *, work, graph, physical, store, bounds, completion=None):
    """Strict candidate validation against the actual original live identity."""
    boundary, state_digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    if boundary['schema'] == 'demiflow.local_boundary.v4':
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        original, original_digests = _completed_boundary_facts(completion, work=work, graph=graph,
            physical=physical, store=store, bounds=bounds)
        if (boundary['completed_digest'] != wire_digest(completion, 'WorkCompletion', bounds)
                or {key: value for key, value in boundary.items() if key not in
                    ('schema', 'cut_id', 'plan_revision', 'completed_digest')}
                   != {key: value for key, value in original.items() if key != 'schema'}
                or original_digests != state_digests
                or contribution.operator_states != completion.operator_states):
            raise DataflowError('FENCED', 'Completed whole material changed its original completion facts')
    elif boundary['schema'] == 'demiflow.local_boundary.v3':
        from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity
        from demiflow.execution.contracts.dataflow_codec import wire_digest
        state = thaw_json(boundary['chunk_state'])
        completed = state['completed_digest'] is not None
        if completed:
            if state['completed_digest'] != completed_identity(work, completion, bounds=bounds):
                raise DataflowError('FENCED', 'Completed material changed its registered completion digest')
        elif completion is not None:
            raise DataflowError('FENCED', 'Completed material cannot masquerade as active progress')
        if state['work_identity'] != work_identity(work) or state['input_origins'] != [
                wire_digest(ref, type(ref).__name__, bounds) for ref in (() if completed else work.input_refs)]:
            raise DataflowError('FENCED', 'Chunk boundary changed its original work or input membership')
    elif completion is not None:
        raise DataflowError('FENCED', 'Completed material requires its explicit original chunk boundary')
    return boundary, _digest(contribution, boundary, state_digests, physical=physical, bounds=bounds)


def read_confirmed_chunk_boundary(contribution, *, image, graph, physical, store, bounds, completion=None):
    """Read material from 13's independently authenticated exact ACK image.

    This entry grants no recovery authority. The original coordinator first
    reads its journal ACK and compares the entire original prepared image.
    Candidate/contribute_saved never calls this material-projection reader.
    """
    from dataclasses import asdict
    from demiflow.execution.contracts.chunk_checkpoint import IMAGE_SCHEMA
    from demiflow.execution.contracts.chunk_boundary import work_identity, completed_identity
    from demiflow.execution.contracts.dataflow import ArtifactRef, RecoveryImage
    work = image.cut.work_specs.get(contribution.work_id) if type(image) is RecoveryImage else None
    if (type(image) is not RecoveryImage or image.schema != IMAGE_SCHEMA or work is None
            or contribution not in image.contributions or contribution.cut_id != image.cut.cut_id
            or contribution.local_boundary_ref not in image.material_roots
            or contribution.chunk != work.chunk):
        raise DataflowError('FENCED', 'Confirmed chunk boundary differs from the original image membership')
    boundary, state_digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    if boundary['schema'] != 'demiflow.local_boundary.v3':
        raise DataflowError('FENCED', 'Confirmed chunk needs its original v3 boundary')
    state = thaw_json(boundary['chunk_state'])
    if state['work_identity'] != work_identity(work):
        raise DataflowError('FENCED', 'Confirmed material changed original work or source range')
    if state['completed_digest'] is not None:
        if contribution.completion_ref is None or contribution.work_id in image.resume_work_ids:
            raise DataflowError('FENCED', 'Completed material cannot resume computation')
        completed_identity(work, completion, bounds=bounds)  # Original closed logical coordinates.
        output = next(iter(completion.channels.values()), None)
        saved = state['output']
        if (len(completion.channels) > 1 or (output is None) != (saved is None)
                or output is not None and (type(output['root_ref']) is not ArtifactRef
                    or (asdict(output['root_ref']), output['rows'], output['encoded_bytes']) !=
                       (saved['root_ref'], saved['rows'], saved['encoded_bytes']))):
            raise DataflowError('FENCED', 'Confirmed completion changed its saved output material or range')
    else:
        if completion is not None or contribution.completion_ref is not None:
            raise DataflowError('FENCED', 'Active boundary cannot acquire a completed projection')
        if work.chunk is not None and state['input_cursor']['input_refs'] != [asdict(ref) for ref in work.input_refs]:
            raise DataflowError('FENCED', 'Confirmed work changed its original saved input material')
    return boundary, _digest(contribution, boundary, state_digests, physical=physical, bounds=bounds)


def read_dispatched_chunk_boundary(contribution, *, work, graph, physical, store, bounds):
    """Validate one already-authorized restore reference, never an arbitrary image.

    03 selects it only from 13's exact ACK; 09 first binds the new original
    work/epoch and exact registered restore_ref. This reader grants neither.
    """
    from dataclasses import asdict
    from demiflow.execution.contracts.chunk_boundary import work_identity
    if (contribution.schema != 'demiflow.dataflow_cut_contribution.v6'
            or contribution.work_id != work.work_id or contribution.chunk != work.chunk
            or contribution.completion_ref is not None):
        raise DataflowError('FENCED', 'Dispatched chunk restore is not the original active work')
    boundary, digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    if boundary['schema'] != 'demiflow.local_boundary.v3':
        raise DataflowError('FENCED', 'Chunk restore needs its original v3 boundary')
    state = thaw_json(boundary['chunk_state'])
    if (state['completed_digest'] is not None or state['work_identity'] != work_identity(work)
            or work.chunk is not None and state['input_cursor']['input_refs'] != [asdict(ref) for ref in work.input_refs]):
        raise DataflowError('FENCED', 'Dispatched chunk changed its original saved material or identity')
    return boundary, _digest(contribution, boundary, digests, physical=physical, bounds=bounds)
