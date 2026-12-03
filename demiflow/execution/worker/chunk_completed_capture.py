"""Save original completed chunk output, without reviving its business work."""
from dataclasses import dataclass, asdict, replace
from functools import partial
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock, WorkCompletion, CutContribution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace


@dataclass(frozen=True)
class CompletedMaterial:
    completion: WorkCompletion
    digest: str
    output: object
    hold: object
    maximum_frame_bytes: int
    retained_bytes: int

    def close(self):
        if self.hold is not None:
            self.hold.close()


def capture_completed(executor, command, *, deadline):
    """Retain only this original publisher's actual body; no transport reads."""
    from .snapshot import SnapshotHandle, _freeze, _check_deadline
    from .checkpoint_budget import checkpoint_work_windows, _closed_row_sizes, _row_shape_options
    from demiflow.execution.contracts.chunk_boundary import completed_identity, work_identity, validate_progress
    from demiflow.execution.contracts.checkpoint_control import validate_checkpoint_capture_owner
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.contracts.local_boundary import local_boundary_digest
    work = command.cut.work_specs.get(command.work_id)
    completion = command.cut.handoff_completions.get(command.work_id)
    assignment, physical = executor.assignment, executor._physical
    bounds = executor._instance_services.bounds
    validate_checkpoint_capture_owner(command, assignment=assignment, work=work,
                                      assignment_epoch=command.assignment_epoch)
    digest = completed_identity(work, completion, bounds=bounds)
    if tuple(getattr(completion, key) for key in ('run_id', 'action_id', 'attempt', 'fence',
            'plan_id', 'plan_revision', 'allocation_id', 'boot_id', 'assignment_epoch')) != (
            assignment.run_id, assignment.action_id, assignment.attempt, assignment.fence,
            assignment.plan_id, assignment.plan_revision, assignment.lease.allocation_id,
            assignment.lease.boot_id, command.assignment_epoch):
        raise DataflowError('FENCED', 'Completed capture differs from its original physical birth')
    policy = physical.chunk_policies[work.chunk.domain_id]
    if policy.handoff_mode != 'memory_incremental' or len(completion.channels) > 1:
        raise DataflowError('FENCED', 'Completed capture requires its original independent memory output')
    output = next(iter(completion.channels.values()), None)
    output_specs = tuple(spec for spec in physical.exchanges
                         if work.partition_id in spec.producer_partitions)
    if set(completion.channels) != {spec.channel_id for spec in output_specs}:
        raise DataflowError('FENCED', 'Completed output differs from its original sealed channels')
    windows = checkpoint_work_windows(executor._graph, physical.stages, exchanges=physical.exchanges,
        splits=physical.splits, policy=physical.policy, bounds=physical.bounds, chunk_policy=policy)
    if windows is None or work.stage_id not in windows:
        raise DataflowError('FENCED', 'Completed output lost its original complete-work bound')
    window = windows[work.stage_id]
    rows = window.admission_units * max(sum(value.rows for value in entry.outputs)
                                       for entry in window.entries.values())
    frame = _closed_row_sizes(bounds=physical.bounds, policy=physical.policy,
                             **_row_shape_options(executor._graph, physical.exchanges))[0]
    if output is not None and (output['kind'] != 'chunk_output' or output['rows'] > rows):
        raise DataflowError('FENCED', 'Completed output changed its sealed complete invocation vector')
    hold = None
    store = None
    try:
        if output is not None:
            root = output['root_ref']
            if type(root) is TransferBlock:
                hold = executor._transport.capture_published(root, owner=(work.work_id, command.assignment_epoch))
            elif type(root) is not ArtifactRef:
                raise DataflowError('FENCED', 'Completed output has no original owned root')
        retained = (metadata_bytes(_project_payload(command.cut, 'CutRequest', bounds=bounds))
                    + metadata_bytes(_project_payload(completion, 'WorkCompletion', bounds=bounds))
                    + (hold.held_bytes if hold is not None else 0) + 512)
        material = CompletedMaterial(completion, digest, output, hold, rows * frame, retained)
        progress = validate_progress(dict(completed_digest=digest, work_identity=work_identity(work),
            read_position=None, processed_position=None, input_origins=[],
            output_rows=None if output is None else output['rows'], source_ranges=[]), bounds=bounds)
        prefix = dict(inputs=[], outputs=[], output_positions=[])
        boundary = local_boundary_digest(cut_id=command.cut.cut_id, work_id=work.work_id,
            plan_revision=command.cut.plan_revision, inputs=[], outputs=[], pending_inputs=[],
            state_digests={}, bounds=bounds, prefix=prefix, chunk_progress=progress)
        journal = executor._instance_services.journal.capture_completed_work(work,
            assignment_epoch=command.assignment_epoch, checkpoint_id=command.cut.cut_id, capture_id=command.capture_id)
        unscoped = executor._instance_store.with_journal(journal)
        try:
            store = unscoped.scoped(None, bounds=bounds, checkpoint_id=command.cut.cut_id,
                                   checkpoint_capture_id=command.capture_id)
        finally:
            unscoped.close()
        services = executor._instance_services.with_work(work, assignment_epoch=command.assignment_epoch,
                                                         journal=journal, store=store)
        object.__setattr__(services, 'check_stop', partial(_check_deadline, deadline))
        return SnapshotHandle(command=command, work=work, services=services, deadline=deadline,
            boundary_digest=boundary, inputs=(), outputs=(), images=MappingProxyType({}), source_captures=(),
            channels=None, frontier=b'', terminal_blocks=None, terminal_spec=None,
            terminal_schema_ref=None, terminal_non_mapping_values=False, finite_blocks=(), effects=(),
            retained_bytes=retained, workspace=executor._frame_workspace, prefix=prefix,
            physical=physical, graph=executor._graph, chunk_progress=_freeze(progress),
            completed_material=material)
    except BaseException:
        if hold is not None:
            hold.close()
        if store is not None:
            store.close()
        raise


def attach_completed(executor, handle):
    """One physical saver owns the unit's bounded active/finished bundle."""
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    children = []
    try:
        for work_id, completion in handle.command.cut.handoff_completions.items():
            work = handle.command.cut.work_specs.get(work_id)
            if (work_id == handle.work.work_id or type(completion) is not WorkCompletion or work is None
                    or (work.stage_id, work.partition_id) != (handle.work.stage_id, handle.work.partition_id)
                    or (completion.allocation_id, completion.boot_id) !=
                       (executor.assignment.lease.allocation_id, executor.assignment.lease.boot_id)):
                continue
            children.append(capture_completed(executor, replace(handle.command,
                work_id=work_id, assignment_epoch=completion.assignment_epoch), deadline=handle.deadline))
        # The global immutable cut object is shared, but each actual own-body
        # holder and small descriptor remains counted. No alias is inferred for
        # ordinary business data.
        context_bytes = metadata_bytes(_project_payload(handle.command.cut, 'CutRequest', bounds=handle.services.bounds))
        extra = sum(child.retained_bytes - context_bytes for child in children)
        return replace(handle, completed_handles=tuple(children), retained_bytes=handle.retained_bytes + extra)
    except BaseException:
        for child in children:
            child.close_roots()
            child.services.store.close()
        raise


def persist_completed(handle):
    from .chunk_snapshot import save_records
    from .snapshot import _put
    from demiflow.execution.contracts.chunk_boundary import work_identity, saved_progress
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.local_boundary import encode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
    from demiflow.execution.contracts.chunk_checkpoint import CONTRIBUTION_SCHEMA, participant
    from demiflow.execution.exchange.gap_capture import borrowed_records
    material, bounds = handle.completed_material, handle.services.bounds
    handle.check_deadline()
    output = material.output
    saved_output = None
    if output is not None:
        root = output['root_ref']
        rows, size = output['rows'], output['encoded_bytes']
        if type(root) is TransferBlock:
            if material.hold is None:
                raise DataflowError('FENCED', 'Completed output lost its actual capture holder')
            root, rows, size = save_records(borrowed_records(material.hold, row_count=rows,
                bounds=bounds, frame_call=handle.frame_call), rows=rows, logical_bytes=size,
                handle=handle, maximum_frame_bytes=material.maximum_frame_bytes)
        saved_output = dict(root_ref=asdict(root), rows=rows, encoded_bytes=size)
    state = dict(completed_digest=material.digest, work_identity=work_identity(handle.work),
        input_cursor=None, input_origins=[], processed_input=None, output=saved_output,
        building_chunks=[], ready_chunks=[], retained_chunks=[])
    if saved_progress(state, bounds=bounds) != thaw_json(handle.chunk_progress):
        raise DataflowError('CORRUPT_ARTIFACT', 'Completed save changed its original fixed identity')
    local = dict(schema='demiflow.local_boundary.v3', cut_id=handle.command.cut.cut_id,
        work_id=handle.work.work_id, plan_revision=handle.command.cut.plan_revision,
        inputs=[], outputs=[], pending_inputs=[], gaps=[], state_ids=[], prefix=thaw_json(handle.prefix),
        chunk_state=state)
    handle.frame_call(admit_workspace, 4 * metadata_bytes(local), bounds)
    ref = _put(handle.services.store, encode_local_boundary(local, bounds=bounds), LOCAL_BOUNDARY_MEDIA_V3)
    from demiflow.execution.exchange.boundary_prefix import next_boundary_prefix
    handle.saved['next_prefix'] = next_boundary_prefix(local, bounds=bounds)
    return CutContribution(schema=CONTRIBUTION_SCHEMA, cut_id=handle.command.cut.cut_id,
        participant_id=participant(handle.work), boot_id=material.completion.boot_id,
        sources=(), operator_states={}, channels={}, buffers=(), effects=(), sinks=material.completion.sinks,
        final=handle.command.cut.final, work_id=handle.work.work_id,
        allocation_id=material.completion.allocation_id, assignment_epoch=material.completion.assignment_epoch,
        local_boundary_ref=ref, chunk=handle.work.chunk)
