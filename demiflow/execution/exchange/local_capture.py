"""Authenticate saved local boundaries against their original kernel bytes."""
import hashlib

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import decode_local_boundary, local_boundary_digest
from demiflow.execution.storage.streams import read_kernel_image
from demiflow.execution.storage.reading import read_sealed_chunks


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
    if contribution.schema not in ('demiflow.dataflow_cut_contribution.v5', 'demiflow.dataflow_cut_contribution.v6') or ref is None:
        raise DataflowError('INVALID_CONTRACT', 'Local validation requires an explicit saved boundary')
    if ref.size_bytes > min(bounds.max_state_bytes, bounds.max_control_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Local boundary exceeds its original metadata bound')
    boundary = decode_local_boundary(b''.join(read_sealed_chunks(store, ref, media_type=ref.media_type,
        max_bytes=bounds.max_control_bytes)), bounds=bounds)
    from demiflow.execution.contracts.local_boundary import (LOCAL_BOUNDARY_SCHEMA, LOCAL_BOUNDARY_MEDIA,
        LOCAL_BOUNDARY_SCHEMA_V2, LOCAL_BOUNDARY_MEDIA_V2, LOCAL_BOUNDARY_SCHEMA_V3, LOCAL_BOUNDARY_MEDIA_V3)
    media = {LOCAL_BOUNDARY_SCHEMA: LOCAL_BOUNDARY_MEDIA, LOCAL_BOUNDARY_SCHEMA_V2: LOCAL_BOUNDARY_MEDIA_V2,
             LOCAL_BOUNDARY_SCHEMA_V3: LOCAL_BOUNDARY_MEDIA_V3}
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
    expected = (set() if completed else {node.occurrence_id for node in graph.nodes
        if node.occurrence_id in stage.occurrences and node.kind not in ('source', 'terminal')})
    if set(boundary['state_ids']) != expected or not expected <= set(contribution.operator_states):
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
        prefix=boundary.get('prefix'), chunk_progress=progress)


def read_saved_boundary(contribution, *, work, graph, physical, store, bounds, completion=None):
    """Strict candidate validation against the actual original live identity."""
    boundary, state_digests = _read_boundary_material(contribution, work=work, graph=graph,
        physical=physical, store=store, bounds=bounds)
    if boundary['schema'] == 'demiflow.local_boundary.v3':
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
