"""Chunk bodies use the original peer, delivery lifetime and frame workspace."""
from demiflow.execution.contracts.dataflow import Record, TransferBlock, describe_buffer_block
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import admit_workspace, frame_parts


class ChunkOutput:
    """One original work's real output collection, beneath its sealed proof.

    The existing runner invokes algorithms; this owner only retains their
    results and hands the actual root to the normal WorkCompletion boundary.
    Empty output has a real empty root. Closing this local collection never
    releases a body already published through the instance transport table.
    """
    def __init__(self, runner):
        from .checkpoint_budget import checkpoint_work_windows, checkpoint_row_format_bound
        work, epoch = runner._work_binding
        physical = runner.e._physical
        policy = physical.chunk_policies.get(work.chunk.domain_id) if work.chunk is not None else None
        specs = runner.e._output_specs
        if (policy is None or len(specs) != 1 or specs[0].chunk_domain_id != policy.domain_id
                or specs[0].mode != policy.handoff_mode or work != runner.services.work
                or epoch != runner.services.assignment_epoch):
            raise DataflowError('FENCED', 'Chunk output lacks its original work and sealed boundary')
        windows = checkpoint_work_windows(runner.e._graph, physical.stages, exchanges=physical.exchanges,
            splits=physical.splits, sources=physical.sources, policy=physical.policy,
            bounds=physical.bounds, chunk_policies=physical.chunk_policies)
        if windows is None or work.stage_id not in windows:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk output has no complete invocation proof')
        window = windows[work.stage_id]
        counts = [sum(item.rows for item in entry.outputs if item.edge_id == specs[0].edge_id)
                  for entry in window.entries.values()]
        if not counts or not max(counts):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk output has no complete edge proof')
        self.max_rows = window.admission_units * max(counts)
        row_format = checkpoint_row_format_bound(runner.e._graph, exchanges=physical.exchanges,
            sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=physical.bounds)
        if row_format is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Chunk output has no original row format proof')
        frame, body, _, _ = row_format
        self.max_body_bytes, self.max_frame_bytes = self.max_rows * body, self.max_rows * frame
        self.runner, self.work, self.policy, self.spec = runner, work, policy, specs[0]
        self.records, self.rows, self.bytes = (), 0, 0
        self._held, self._blocks, self._sealed, self._closed = 0, None, None, False
        from ..kernels.operator import _SpoolHolding
        self._holding = _SpoolHolding(runner.bounds, runner.e._frame_workspace)
        if policy.handoff_mode == 'durable_incremental':
            from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
            from demiflow.execution.storage.segments import RecordBlocks
            assignment = runner.services.assignment
            scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
                policy.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal)
            if getattr(runner.services.store, 'allocation_scope_id', None) != scope:
                raise DataflowError('FENCED', 'Durable output must use its original admitted chunk scope')
            self._blocks = RecordBlocks(runner.services.store, runner.bounds, work.partition_id,
                assignment=assignment, check_stop=runner.services.check_stop, partitioned=False,
                frame_call=runner._frame_call, metadata_accounted=False, reconcile_tail=True)

    def bind_frame_accounting(self):
        if self.runner._chunk_output is not self:
            raise DataflowError('FENCED', 'Chunk accounting requires its installed original output owner')
        if self._blocks is not None:
            self._blocks.bind_frame_accounting(self.runner._frame_call, metadata_accounted=True)
            from functools import partial
            self._blocks.bind_native_accounting(partial(self.runner.e._frame_workspace.account_native,
                bounds=self.runner.bounds), bounds=self.runner.bounds)

    @property
    def retained_bytes(self):
        """Actual local rows/index; a published peer retains its own body charge."""
        from demiflow.execution.contracts.record_codec import metadata_bytes
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        result = self._holding.physical_size if self.records else 0
        if self._blocks is not None:
            result += self.runner.e._frame_workspace.provider_extra_bytes(self._blocks)
        if self._sealed is not None:
            root = self._sealed['root_ref']
            result += metadata_bytes(_project_payload(root, type(root).__name__, bounds=self.runner.bounds)) + 256
        return result

    def append(self, record):
        """Retain one algorithm result inside the pre-proved complete chunk."""
        if self._closed or self._sealed is not None or type(record) is not Record:
            raise DataflowError('FENCED', 'Chunk output is not accepting original Record values')
        if self.rows >= self.max_rows:
            raise DataflowError('BUDGET_EXCEEDED', 'Chunk algorithm exceeded its sealed complete output vector')
        self.runner.services.check_stop()
        if self._blocks is None:
            import sys
            from demiflow.execution.contracts.record_codec import retained_records_bytes
            proposed, update = self._holding.prepare(record)
            # The old tuple remains live while its new pointer array is made.
            # Admit that overlap and the new row before allocating the tuple.
            self.runner._frame_call(admit_workspace,
                sys.getsizeof(self.records) + 8 + self._holding.physical_growth(proposed, update),
                self.runner.bounds)
            values = (*self.records, record)
            held = retained_records_bytes(values, self.runner.bounds)
            if held > self.max_body_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Chunk output body exceeded its original proof')
            self._holding.commit(update)  # Admit the parent before this output exposes it.
            self.records = values
            self._held = held
            size = record.encoded_bytes
        else:
            size, parts = self.runner._frame_call(frame_parts, record, self.runner.bounds)
            try:
                if self.bytes + size > self.max_frame_bytes:
                    raise DataflowError('BUDGET_EXCEEDED', 'Chunk output frames exceeded their original proof')
                self._blocks.append_parts(record, parts, size=size)
            finally:
                parts.close()
        self.rows += 1
        self.bytes += size

    def restore(self, value):
        """Rebuild the exact saved partial output before admitting new input."""
        if value is None:
            return
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.storage.segments import block_totals, block_chunks
        from demiflow.execution.storage.streams import frame_stream
        from demiflow.execution.contracts.record_codec import decode_frame, decode_document, line_limit
        ref = ArtifactRef(**dict(value['root_ref']))
        actual = block_totals(self.runner.services.store, ref, self.runner.bounds,
                              frame_call=self.runner._frame_call)
        if (actual != (value['rows'], value['encoded_bytes']) or actual[0] > self.max_rows
                or actual[1] > self.max_frame_bytes or self.rows or self._sealed is not None):
            raise DataflowError('FENCED', 'Chunk output restore differs from its saved bounded prefix')
        if self._blocks is not None:
            self._blocks.restore(dict(data_ref=value['root_ref'], rows=actual[0], bytes=actual[1]))
            self.rows, self.bytes = actual
            return
        stream = frame_stream(block_chunks(self.runner.services.store, ref, self.runner.bounds,
            frame_call=self.runner._frame_call), self.runner.bounds,
            check_workspace=lambda size: self.runner._frame_call(admit_workspace, size, self.runner.bounds))
        try:
            while True:
                raw = stream.readline(line_limit(self.runner.bounds))
                if not raw:
                    break
                data, meta = self.runner._frame_call(decode_frame, raw, self.runner.bounds)
                record = self.runner._frame_call(decode_document, data, record_id=meta['record_id'],
                    sequence=meta['sequence'], bounds=self.runner.bounds)
                self.append(record)
                del raw, data, meta, record
        finally:
            stream.close()
        if self.rows != actual[0]:
            raise DataflowError('CORRUPT_ARTIFACT', 'Saved partial output omits original members')

    def seal(self):
        """Return actual data counts and its root, preserving source lineage."""
        if self._closed:
            raise DataflowError('FENCED', 'Closed chunk output cannot publish')
        if self._sealed is not None:
            return self._sealed
        chunk = self.work.chunk
        if self._blocks is None:
            from demiflow.execution.contracts.recovery_contract import identity
            peer = put_chunk_records(self.runner, tuple(self.records), format='records',
                                     row_count=self.rows, encoded_bytes=self.bytes)
            root = TransferBlock('demiflow.transfer_block.v1',
                identity(['chunk-output-v1', self.work.work_id, self.spec.edge_id]),
                self.rows, self.bytes, None, peer)
            register_chunk_body(self.runner, root)
            self.records = ()
            self._holding.clear()  # The peer/actual close has taken this original root.
            self._held = 0
        else:
            keys = self._blocks.prepare_blocks()
            if len(keys) != 1:
                raise DataflowError('FENCED', 'Independent chunk output changed its original partition')
            _, root, rows, size = self._blocks.seal_block(keys[0])
            if (rows, size) != (self.rows, self.bytes):
                raise DataflowError('CORRUPT_ARTIFACT', 'Chunk output counts differ from actual data leaves')
        self._sealed = dict(kind='chunk_output', root_ref=root, rows=self.rows, encoded_bytes=self.bytes,
            domain_id=chunk.domain_id, split_ordinal=chunk.split_ordinal, chunk_ordinal=chunk.chunk_ordinal)
        return self._sealed

    def close(self):
        """Drop only this work's local holders; never settle its published peer."""
        if not self._closed:
            if self._blocks is not None:
                self._blocks.close()
            self.records = ()
            self._holding.clear()  # The peer/actual close has taken this original root.
            self._held = 0
            self._closed = True


def put_chunk_records(runner, records, *, format, row_count, encoded_bytes, before_publish=None):
    """Publish a bounded original tuple for a receiver that may be placed later.

    Carrier offers follow the sealed edge requirement. Actual deployment and
    peer authorization remain mandatory before a future consumer can read.
    """
    if (format != 'records' or type(records) is not tuple or type(row_count) is not int
            or not 0 <= row_count <= runner.bounds.max_pending_events or len(records) != row_count
            or any(type(record) is not Record for record in records)
            or type(encoded_bytes) is not int
            or encoded_bytes != sum(record.encoded_bytes for record in records)):
        raise DataflowError('INVALID_CONTRACT', 'Chunk publication requires its original record tuple')
    if not runner.e._transport.has_capacity:
        raise DataflowError('CAPACITY_PENDING', 'Chunk body awaits original delivery-table room')
    specs = runner.e._output_specs
    if len(specs) != 1 or specs[0].chunk_domain_id is None:
        raise DataflowError('FENCED', 'Chunk body requires its original independent output boundary')
    spec, = specs
    endpoint = runner._peer.endpoint
    if endpoint is None:
        raise DataflowError('FENCED', 'Chunk publication precedes physical transport installation')
    requirement = spec.transport_requirement
    allowed = ({'local_ref', 'local_channel'} if requirement == 'same_process' else
               {'shm'} if requirement == 'same_host_shared' else {'local_channel', 'shm', 'tcp'})
    offers = tuple(carrier for carrier in endpoint.carriers if carrier in allowed)
    if not offers:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk endpoint lacks the sealed transport capability')
    # A whole tuple can use native layout; otherwise one bounded frame body.
    # Both keep original row IDs and sequences and use the existing decoder.
    block = describe_buffer_block(records, bounds=runner.bounds)
    if block is not None and 'buffer_views' in endpoint.formats:
        from demiflow.execution.contracts.buffer_layout import layout_bytes
        metadata = len(layout_bytes(block.layout))
        runner._frame_call(admit_workspace, block.resident_bytes + metadata + 4096, runner.bounds)
        body, kind = block, 'buffer_views'
    else:
        if 'record_frames' not in endpoint.formats:
            # A local-only deployment can retain the exact original tuple.
            offers = tuple(carrier for carrier in offers if carrier in {'local_ref', 'local_channel'})
            if not offers or 'records' not in endpoint.formats:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Chunk endpoint lacks its bounded record representation')
            body, kind = records, 'records'
        else:
            sizes = []
            for record in records:
                size, parts = runner._frame_call(frame_parts, record, runner.bounds)
                parts.close()
                sizes.append(size)
            size = sum(sizes)
            runner._frame_call(admit_workspace, 2 * size + 4096, runner.bounds)
            data = bytearray(size)
            at = 0
            for record, expected in zip(records, sizes):
                actual, parts = runner._frame_call(frame_parts, record, runner.bounds)
                if actual != expected:
                    parts.close()
                    raise DataflowError('INVALID_CONTRACT', 'Chunk record changed during original serialization')
                try:
                    for part in parts:
                        end = at + len(part)
                        data[at:end] = part
                        at = end
                finally:
                    parts.close()
            body, kind = bytes(data), 'record_frames'
    return runner._peer.put(body, format=kind, row_count=row_count, encoded_bytes=encoded_bytes,
                            carriers=offers, deadline_ms=runner.bounds.timeout_ms, before_publish=before_publish)


def register_chunk_body(runner, block):
    """Retain physical responsibility before its original ready/finished event."""
    if type(block) is not TransferBlock or block.peer is None:
        raise DataflowError('INVALID_CONTRACT', 'Live chunk publication requires its real peer body')
    work, epoch = runner._work_binding
    runner.e._transport.publish(block.block_id, owner=(work.work_id, epoch),
        partition=work.partition_id, key=block.peer['key'], lease=None, channels=None,
        notify=runner._chunk_input_admitted)


def capture_chunk_completion(runner, *, reason):
    """Seal actual finished chunk results without inventing whole input EOF."""
    import threading
    from demiflow.execution.contracts.dataflow import WorkCompletion, WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire
    from demiflow.execution.contracts.recovery_contract import identity
    work, epoch = runner._work_binding
    if (work.chunk is None or runner._thread is not threading.current_thread()
            or reason != runner._drained_reason or reason not in {'chunk_exhausted', 'terminal_satisfied'}):
        raise DataflowError('FENCED', 'Chunk completion differs from its original drained work')
    from .terminal_stop import terminal_stop_for_completion, validate_terminal_completion, completion_satisfactions
    terminal_stop = terminal_stop_for_completion(runner, reason)
    with runner._condition:
        if runner._pending_completion_ref is not None:
            return runner._pending_completion_ref
        if not runner._whole_drained():
            raise DataflowError('CAPACITY_PENDING', 'Chunk still owns input, callbacks or uncollected results')
        runner._inputs_sealed = True
    from demiflow.execution.contracts.record_codec import admit_workspace
    # This is the same pre-business proof consumed by03/04, not a sample of
    # the smaller completion produced by this particular invocation.
    proof = runner.e._completion_format
    runner._frame_call(admit_workspace, proof.peak_bytes, runner.bounds)
    assignment, output = runner.e.assignment, runner._chunk_output
    terminal = runner._terminal_spec is not None
    if output is None and not terminal:
        raise DataflowError('FENCED', 'Chunk completion lacks its original output owner')
    if runner.e._effect_refs:
        raise DataflowError('FENCED', 'Independent chunk gained an undeclared effect')
    policy = runner.e._physical.chunk_policies[work.chunk.domain_id]
    channels = {} if terminal else {output.spec.channel_id: output.seal()}
    sinks = runner._terminal_manifests(final=False, retained=(work.chunk,)) if terminal else {}
    lease = assignment.lease
    completion = WorkCompletion(schema='demiflow.work_completion.v5', run_id=assignment.run_id,
        action_id=assignment.action_id, attempt=assignment.attempt, fence=assignment.fence,
        plan_id=assignment.plan_id, plan_revision=assignment.plan_revision, stage_id=work.stage_id,
        partition_id=work.partition_id, work_id=work.work_id,
        participant_id=compute_participant_id(work.stage_id, work.partition_id, work_id=work.work_id),
        allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=epoch,
        sources=(), operator_states={}, channels=channels, buffers=(), effects=(),
        sinks=sinks, completion_reason=reason, chunk=work.chunk,
        source_window_usage=runner._source_window.freeze(),
        terminal_stop_digest=None if terminal_stop is None else terminal_stop['satisfaction_digest'],
        work_satisfactions=completion_satisfactions(runner))
    validate_terminal_completion(runner, completion)
    from demiflow.execution.contracts.control_memory import owned_control_memory
    from demiflow.execution.contracts.record_codec import admit_workspace
    held = owned_control_memory(completion, maximum=runner.bounds.max_resident_bytes,
                                unique=True, retained_only=True)
    runner._frame_call(admit_workspace, 4 * held, runner.bounds)
    raw = encode_wire(completion, type_name='WorkCompletion', bounds=runner.bounds)
    if len(raw) > min(policy.max_chunk_metadata_bytes, proof.encoded_bytes):
        raise DataflowError('BUDGET_EXCEEDED', 'Chunk completion exceeds its original metadata proof')
    owner = identity(['work-completion-owner-v1', assignment.run_id, assignment.action_id,
                      lease.allocation_id, lease.boot_id, work.work_id, epoch])
    result = completion
    if policy.handoff_mode == 'durable_incremental':
        store = runner.services.store
        result = store.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        if store.retain_closure(result, owner=owner).present is not True:
            raise DataflowError('UNKNOWN_EFFECT', 'Chunk completion closure was not confirmed')
    else:
        for ref in sinks.values():
            if runner.services.store.retain_closure(ref, owner=owner).present is not True:
                raise DataflowError('UNKNOWN_EFFECT', 'Final chunk output lacks its complete original custody')
    from hashlib import sha256
    # Retain the digest of these first actual bytes. Acceptance must not
    # re-encode an object whose field/dict ordering could have changed.
    runner._pending_completion_digest = sha256(raw).hexdigest()
    runner._completion_owner, runner._pending_completion_ref = owner, result
    return result
