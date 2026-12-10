"""Fixed chunk material owned by the existing physical checkpoint saver.

Capturing retains only real current holders. Saving uses the same cut-scoped
store and complete frame bounds; neither operation invokes an algorithm,
advances a business cursor, acknowledges a delivery or releases the domain W.
"""
from dataclasses import dataclass, asdict, field
from contextlib import contextmanager

from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes, frame_parts


class _SaveRoots:
    """Three bounded temporary owners in the original single save call."""
    def __init__(self):
        # Parts, input iterator, forest writer. No per-record history survives.
        self.slots = [None, None, None]

    def own(self, index, value):
        if self.slots[index] is not None:
            raise DataflowError('FENCED', 'Original save slot has not closed')
        self.slots[index] = value
        return value

    def close_one(self, index):
        value = self.slots[index]
        if value is not None:
            close = getattr(value, 'close', None)
            if close is not None:
                close()
            self.slots[index] = None

    def close(self):
        failures = []
        for index in range(len(self.slots)):
            try:
                self.close_one(index)
            except BaseException as error:
                failures.append(error)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise BaseExceptionGroup('Original temporary save roots have not all closed', failures)


def close_save_roots(handle):
    roots = getattr(handle, 'save_roots', ())
    # There is only one synchronous writer at a time. A failed one remains
    # registered and prevents another temporary owner set from accumulating.
    for owner in tuple(roots):
        owner.close()
        roots.remove(owner)
    workspace = getattr(handle, 'workspace', None)
    if workspace is not None:
        workspace.release_save_roots(handle.command.capture_id)


@contextmanager
def save_owners(handle):
    if handle.save_roots:
        raise DataflowError('FENCED', 'Original temporary save cleanup is still pending')
    # Fixed owner/list/slot metadata is admitted before constructing them.
    # The same save peak stays charged if any actual resource fails to close.
    handle.frame_call(admit_workspace, 1024, handle.services.bounds)
    owner = _SaveRoots()
    handle.save_roots.append(owner)
    try:
        yield owner
    except BaseException as primary:
        try:
            owner.close()
        except BaseException as cleanup:
            primary.add_note(f'Original temporary save cleanup remains pending: {cleanup!r}')
        else:
            handle.save_roots.remove(owner)
        raise
    else:
        owner.close()
        handle.save_roots.remove(owner)


def _close_holds(capture):
    failures = []
    for hold in capture.holds:
        if hold is None or id(hold) in capture.closed_holds:
            continue
        try:
            hold.close()
        except BaseException as error:
            failures.append(error)
        else:
            capture.closed_holds.add(id(hold))
    if len(failures) == 1:
        raise failures[0]
    if failures:
        raise BaseExceptionGroup('Original chunk capture holds have not all closed', failures)


@dataclass(frozen=True)
class CapturedChunkInput:
    """Original input membership plus an independent borrow at one safe point."""
    work: object
    member: int
    read_position: int
    processed_position: int
    holds: tuple
    retained_bytes: int
    closed_holds: set = field(default_factory=set, compare=False, repr=False)

    def close(self):
        _close_holds(self)


def capture_input(reader, *, capture_roots):
    """Retain at the business boundary under the caller's original cleanup list."""
    from demiflow.execution.contracts.chunk_boundary import work_identity
    runner, work = reader.drain.runner, reader.work
    if runner._work_binding != (work, runner.services.assignment_epoch):
        raise DataflowError('FENCED', 'Chunk input capture changed its original work owner')
    member = reader.member
    scanned = reader._scanned if reader._stream is not None or reader._records is not None else reader.position
    if scanned < reader.position:
        raise DataflowError('CAPACITY_PENDING', 'Material verification has not reached the restored processed cursor')
    # The independent linear-domain proof currently supplies one input root.
    # A closed/unopened live body belongs to its producer capture; this owner
    # cannot invent a local hold or reconnect under the business step lock.
    if any(type(ref) is TransferBlock and (index != member or reader._borrowed is None)
           for index, ref in enumerate(work.input_refs)):
        raise DataflowError('CAPACITY_PENDING', 'Chunk input capture awaits its actual original borrow')
    if any(type(ref) is TransferBlock and not reader._borrowed.matches_peer(ref.peer)
           for ref in work.input_refs):
        raise DataflowError('FENCED', 'Captured borrow differs from its original input identity')
    workspace = getattr(runner.e, '_frame_workspace', None)
    if workspace is not None:
        workspace.provider_extra_bytes(runner._peer)
    retained = metadata_bytes(work_identity(work)) + 256 + (0 if workspace is not None else sum(
        reader._borrowed.held_bytes for ref in work.input_refs if type(ref) is TransferBlock))
    runner._frame_call(admit_workspace, retained, runner.bounds)
    holds = [None] * len(work.input_refs)
    capture = CapturedChunkInput(work, member, scanned, reader.position, holds, retained)
    capture_roots.append(capture)
    # During construction only the original parent cleanup can see this
    # mutable slot list. Install each real hold before the next acquisition;
    # publish immutable membership only after all acquisitions succeed.
    for index, ref in enumerate(work.input_refs):
        if type(ref) is TransferBlock:
            holds[index] = reader._borrowed.retain()
    object.__setattr__(capture, 'holds', tuple(holds))
    return capture


@dataclass(frozen=True)
class CapturedChunkOutput:
    """One actual unsealed output prefix, independent of the live collection."""
    rows: int
    logical_bytes: int
    records: tuple
    blocks: object
    maximum_frame_bytes: int
    retained_bytes: int
    holding: object = field(default=None, compare=False, repr=False)

    def close(self):
        if self.blocks is not None:
            self.blocks.close()
        object.__setattr__(self, 'records', ())
        if self.holding is not None:
            self.holding.clear()


def capture_output(output, *, capture_roots):
    """Freeze output under the original parent cleanup without sealing work."""
    from demiflow.execution.storage.block_capture import capture_record_blocks
    if output._closed or output._sealed is not None:
        raise DataflowError('CAPACITY_PENDING', 'Finished chunk belongs to its original completion capture')
    workspace = getattr(output.runner.e, '_frame_workspace', None)
    capture = CapturedChunkOutput(output.rows, output.bytes, output.records, None,
                                  output.max_frame_bytes, output._held + 256)
    capture_roots.append(capture)
    if output._blocks is not None:
        blocks = capture_record_blocks(output._blocks, bounds=output.runner.bounds)
        object.__setattr__(capture, 'blocks', blocks)
        charge = blocks.retained_bytes if workspace is None else workspace.provider_extra_bytes(blocks)
        object.__setattr__(capture, 'retained_bytes', charge + 256)
    elif workspace is not None:
        from demiflow.execution.kernels.operator import _SpoolHolding
        holding = _SpoolHolding(output.runner.bounds, workspace)
        object.__setattr__(capture, 'holding', holding)
        for record in capture.records:
            _, update = holding.prepare(record)
            holding.commit(update)
        object.__setattr__(capture, 'retained_bytes', holding.physical_size + 256 + 8 * len(capture.records))
    return capture


def save_records(records, *, rows, logical_bytes, handle, maximum_frame_bytes):
    """Save actual rows in the original forest writer and settle its real tail."""
    from demiflow.execution.storage.segments import RecordBlocks
    services, bounds = handle.services, handle.services.bounds
    workspace = getattr(handle, 'workspace', None)
    with save_owners(handle) as owner:
        blocks = owner.own(2, RecordBlocks(services.store, bounds, handle.work.partition_id,
            assignment=services.assignment, check_stop=services.check_stop, partitioned=False,
            frame_call=handle.frame_call, metadata_accounted=workspace is not None, reconcile_tail=True))
        if workspace is not None:
            from functools import partial
            blocks.bind_native_accounting(partial(workspace.account_native, bounds=bounds), bounds=bounds)
        count = logical = encoded = 0
        iterator = owner.own(1, iter(records))
        for record in iterator:
            handle.check_deadline()
            count += 1
            logical += record.encoded_bytes
            if count > rows or logical > logical_bytes:
                raise DataflowError('CORRUPT_ARTIFACT', 'Captured chunk body exceeds its original declaration')
            retained = blocks.retained_bytes if workspace is None else workspace.provider_extra_bytes(blocks)
            size, parts = handle.frame_call(frame_parts, record, bounds, retained=retained)
            owner.own(0, parts)
            if encoded + size > maximum_frame_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Captured chunk exceeds its sealed reliable frame bound')
            blocks.append_parts(record, parts, size=size)
            encoded += size
            owner.close_one(0)
        record = None
        if (count, logical) != (rows, logical_bytes):
            raise DataflowError('CORRUPT_ARTIFACT', 'Captured chunk body omits original rows or bytes')
        keys = blocks.prepare_blocks()
        if len(keys) != 1:
            raise DataflowError('FENCED', 'Captured independent chunk changed its original layout')
        _, ref, actual_rows, actual_bytes = blocks.seal_block(keys[0])
        if (actual_rows, actual_bytes) != (count, encoded):
            raise DataflowError('CORRUPT_ARTIFACT', 'Captured material differs from its actual forest')
        return ref, actual_rows, actual_bytes


def persist_input(capture, *, handle):
    """Project current input roots only; 13 separately resolves source lineage."""
    from demiflow.execution.contracts.chunk_boundary import INPUT_SCHEMA
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.exchange.gap_capture import borrowed_records
    from .checkpoint_budget import checkpoint_row_format_bound
    bounds, physical = handle.services.bounds, handle.physical
    row_format = checkpoint_row_format_bound(handle.graph, exchanges=physical.exchanges,
        sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=bounds)
    if row_format is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk input has no original reliable frame proof')
    frame = row_format[0]
    refs, origins = [], []
    for original, hold in zip(capture.work.input_refs, capture.holds):
        handle.check_deadline()
        origins.append(wire_digest(original, type(original).__name__, bounds))
        if type(original) is ArtifactRef:
            refs.append(original)
            continue
        if type(original) is not TransferBlock or hold is None:
            raise DataflowError('FENCED', 'Original input material lost its capture holder')
        records = borrowed_records(hold, row_count=original.row_count,
                                   bounds=bounds, frame_call=handle.frame_call)
        ref, _, _ = save_records(records, rows=original.row_count,
            logical_bytes=original.encoded_bytes, handle=handle,
            maximum_frame_bytes=original.row_count * frame)
        refs.append(ref)
    return dict(input_cursor=dict(schema=INPUT_SCHEMA, work_id=capture.work.work_id,
        input_refs=[asdict(ref) for ref in refs], member_index=capture.member,
        frame_position=capture.read_position), input_origins=origins,
        processed_input=dict(member_index=capture.member, frame_position=capture.processed_position))


def persist_output(capture, *, handle):
    """Save only the fixed prefix; later live results remain in the next cut."""
    if capture.blocks is None:
        ref, rows, size = save_records(capture.records, rows=capture.rows,
            logical_bytes=capture.logical_bytes, handle=handle,
            maximum_frame_bytes=capture.maximum_frame_bytes)
    else:
        from demiflow.execution.storage.block_capture import restore_record_blocks
        from demiflow.execution.storage.segments import RecordBlocks
        with save_owners(handle) as owner:
            blocks = owner.own(2, restore_record_blocks(capture.blocks, services=handle.services,
                frame_call=handle.frame_call, blocks_type=RecordBlocks))
            keys = blocks.prepare_blocks()
            if len(keys) != 1:
                raise DataflowError('FENCED', 'Partial output changed its original independent layout')
            _, ref, rows, size = blocks.seal_block(keys[0])
            if (rows, size) != (capture.rows, capture.logical_bytes):
                raise DataflowError('CORRUPT_ARTIFACT', 'Partial output changed after its fixed boundary')
    if rows != capture.rows or size > capture.maximum_frame_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Saved output exceeded its original whole-work frame proof')
    return dict(root_ref=asdict(ref), rows=rows, encoded_bytes=size)


@dataclass(frozen=True)
class CapturedSourceRetained:
    """Necessary original source roots held by this unit's published table."""
    chunks: tuple
    holds: tuple
    retained_bytes: int
    closed_holds: set = field(default_factory=set, compare=False, repr=False)

    def close(self):
        _close_holds(self)


def capture_source_retained(executor, *, work, epoch, cut, capture_roots, excluded=()):
    """Use the global cut as demand only; borrow solely this source's outputs.

    The caller has already authenticated this work's original capture binding.
    Other units' work descriptors identify required source ranges, not authority
    to read those units' input or output tables.
    """
    from demiflow.execution.contracts.dataflow import WorkCompletion
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
    from demiflow.execution.contracts.dataflow_codec import wire_digest, _project_payload
    if cut.schema != CUT_SCHEMA or cut.work_specs.get(work.work_id) != work or work.chunk is not None:
        raise DataflowError('FENCED', 'Retained source capture requires its original whole source work')
    assignment, physical = executor.assignment, executor._physical
    from .physical_composition import original_work_stage
    original_work_stage(assignment, work)
    if (cut.work_assignments.get(work.work_id) !=
            (assignment.lease.allocation_id, assignment.lease.boot_id, epoch)):
        raise DataflowError('FENCED', 'Source material demand cannot change its physical owner')
    bounds = executor._instance_services.bounds
    own_splits = set(work.source_split_ids)
    skipped = {(c.domain_id, c.split_ordinal, c.chunk_ordinal) for c in excluded}
    values = {}
    def require(chunk):
        if chunk is None or chunk.start_cursor.split_id not in own_splits:
            return
        policy = physical.chunk_policies.get(chunk.domain_id)
        if (policy is None or chunk.split_ordinal >= len(policy.source_split_ids)
                or policy.source_split_ids[chunk.split_ordinal] != chunk.start_cursor.split_id):
            raise DataflowError('FENCED', 'Source material demand differs from its sealed range')
        from demiflow.execution.contracts.chunk_work import validate_chunk_representation
        validate_chunk_representation(chunk, policy=policy, bounds=bounds)
        key = chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal
        if key in skipped:
            return
        previous = values.get(key)
        if previous is not None and previous != chunk:
            raise DataflowError('FENCED', 'One source range has conflicting original material')
        values[key] = chunk
        if len(values) > bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Source capture demand exceeds original metadata membership')
        if sum(c.domain_id == chunk.domain_id for c in values.values()) > policy.max_pending_chunks:
            raise DataflowError('BUDGET_EXCEEDED', 'Source retained material exceeds its sealed domain W')
    for value in cut.work_specs.values():
        require(value.chunk)
    for frontier in cut.chunk_frontiers.values():
        for value in frontier.ready_work:
            require(value.chunk)
        for collection in (frontier.completed, frontier.retained_deliveries):
            for value in collection.values():
                if type(value) is WorkCompletion:
                    require(value.chunk)
    for value in cut.handoff_completions.values():
        if type(value) is WorkCompletion:
            require(value.chunk)
    chunks = tuple(values[key] for key in sorted(values))
    # Serialization admits the full immutable demand under the original bound.
    # Real body retention remains subject to the peer's existing bounded table.
    retained = 256
    for chunk in chunks:
        wire_digest(chunk, 'WorkChunk', bounds)
        retained += metadata_bytes(_project_payload(chunk, 'WorkChunk', bounds=bounds)) + 256
    holds = [None] * len(chunks)
    capture = CapturedSourceRetained(chunks, holds, retained)
    capture_roots.append(capture)
    for index, chunk in enumerate(chunks):
        root = chunk.input_ref
        if type(root) is TransferBlock:
            hold = executor._transport.capture_published(root, owner=(work.work_id, epoch))
            holds[index] = hold
            workspace = getattr(executor, '_frame_workspace', None)
            if workspace is None:
                retained += hold.held_bytes
            else:
                workspace.provider_extra_bytes(executor._peer)
            object.__setattr__(capture, 'retained_bytes', retained)
    object.__setattr__(capture, 'holds', tuple(holds))
    return capture


def source_material_limit(handle):
    """A representation ceiling inside the original cut's shared P grant.

    Every member still writes through the same registered storage purpose;
    passing this ceiling to a saver never allocates or replenishes storage.
    """
    maximum = handle.physical.checkpoint_storage_bytes
    if type(maximum) is not int or not 0 < maximum < 2**63:
        raise DataflowError('FENCED', 'Source material requires the original checkpoint storage grant')
    return min(maximum, handle.services.bounds.max_spill_bytes)


def persist_source_retained(capture, *, handle):
    """Save original held source bodies without modifying source or domain W."""
    from dataclasses import replace
    from demiflow.execution.exchange.gap_capture import borrowed_records
    saved = []
    for chunk, hold in zip(capture.chunks, capture.holds):
        if type(chunk.input_ref) is ArtifactRef:
            saved.append(chunk)
            continue
        if hold is None:
            raise DataflowError('FENCED', 'Source material lost its original physical holder')
        maximum = source_material_limit(handle)
        ref, rows, size = save_records(borrowed_records(hold, row_count=chunk.row_count,
            bounds=handle.services.bounds, frame_call=handle.frame_call), rows=chunk.row_count,
            logical_bytes=chunk.encoded_bytes, handle=handle, maximum_frame_bytes=maximum)
        saved.append(replace(chunk, input_ref=ref, row_count=rows, encoded_bytes=size))
    return tuple(saved)


def captured_progress(work, *, input_capture, output_capture, source_captures, retained_capture, bounds):
    """Compute the original logical digest before any save or body projection."""
    from demiflow.execution.contracts.chunk_boundary import work_identity, source_range_identity, validate_progress
    from demiflow.execution.contracts.dataflow_codec import wire_digest
    from demiflow.execution.sources.chunk_capture import captured_chunk_progress
    ranges = [item for source in source_captures for item in captured_chunk_progress(source)[1]]
    if retained_capture is not None:
        ranges.extend(source_range_identity(chunk, role='retained') for chunk in retained_capture.chunks)
    return validate_progress(dict(completed_digest=None, work_identity=work_identity(work),
        input_origins=[wire_digest(ref, type(ref).__name__, bounds) for ref in work.input_refs],
        read_position=None if input_capture is None else dict(
            member_index=input_capture.member, frame_position=input_capture.read_position),
        processed_position=None if input_capture is None else dict(
            member_index=input_capture.member, frame_position=input_capture.processed_position),
        output_rows=None if output_capture is None else output_capture.rows, source_ranges=ranges), bounds=bounds)


def persist_chunk_state(handle):
    """Combine this owner's saved values; 13 alone resolves cross-owner lineage."""
    import json
    from demiflow.execution.contracts.chunk_boundary import work_identity, saved_progress
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    saved = handle.saved['source_states']
    def wire(value):
        return json.loads(encode_wire(value, type_name='WorkChunk', bounds=handle.services.bounds))
    state = dict(completed_digest=None, work_identity=work_identity(handle.work), input_cursor=None, input_origins=[],
        processed_input=None, output=None,
        building_chunks=[wire(value[1]) for value in saved if value[1] is not None],
        ready_chunks=[wire(chunk) for value in saved for chunk in value[2]], retained_chunks=[])
    if handle.chunk_input is not None:
        state.update(persist_input(handle.chunk_input, handle=handle))
    if handle.chunk_output is not None:
        state['output'] = persist_output(handle.chunk_output, handle=handle)
    if handle.chunk_retained is not None:
        state['retained_chunks'] = [wire(chunk) for chunk in persist_source_retained(handle.chunk_retained, handle=handle)]
    if saved_progress(state, bounds=handle.services.bounds) != thaw_json(handle.chunk_progress):
        raise DataflowError('CORRUPT_ARTIFACT', 'Saved chunk material changed its fixed logical boundary')
    return state
