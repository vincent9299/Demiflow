"""Source chunk controls executed by the original business runner only."""
from demiflow.execution.contracts.chunk_control import decode_source_chunk_command
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactCommand, ArtifactReply, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.source_readers import SourceChunkReader


class SourceWindowUse:
    """Actual use of the original run's grants by one business runner.

    The original step lock serializes install, accept, freeze and acknowledge.
    This owner never leases or refunds capacity. A receipt only retires its
    local copy of already frozen facts; the original run authority owns the
    refund. ``admit`` reserves metadata construction in the same worker frame.
    """

    def __init__(self, *, bounds, admit, row_payload_bytes=None):
        self.bounds, self._admit = bounds, admit
        # A sealed scalar payload proof bounds the next Record. Requiring a
        # maximum business row here exhausts an otherwise empty byte grant
        # after one small row. Acceptance still charges the actual encoding.
        self._row_bytes = row_payload_bytes or bounds.max_row_bytes
        self._uses = {}
        self._cuts = {}
        self._current = None
        self._last = 0

    def _memory(self, uses, cuts, *, current=None, last=None):
        import sys
        from demiflow.execution.contracts.control_memory import owned_control_memory
        current = self._current if current is None else current
        last = self._last if last is None else last
        # Bounds and the callback's runner are borrowed original owners. The
        # new instance/dict/bound-method shells and all retained facts are ours.
        return (sys.getsizeof(self) + sys.getsizeof(vars(self)) + sys.getsizeof(self._admit)
                + owned_control_memory((uses, cuts, current, last),
                    maximum=self.bounds.max_resident_bytes, unique=True, retained_only=True))

    @property
    def retained_bytes(self):
        """Actual closed metadata, including aliased overlapping cut facts."""
        return self._memory(self._uses, self._cuts)

    def install(self, grant):
        """Adopt a validated original grant without reopening any old use."""
        self._install_prepared(self._prepare_install(grant))

    def _prepare_install(self, grant):
        """Validate and admit the candidate without changing source permission."""
        from demiflow.execution.contracts.execution_shares import (
            SourceWindowGrant, SourceWindowUsage, encode_source_window_grant,
        )
        if grant is None:
            return  # No new permission; an existing unsealed grant is unchanged.
        if type(grant) is not SourceWindowGrant:
            raise DataflowError('INVALID_CONTRACT', 'Source admission needs its original typed grant')
        encode_source_window_grant(grant, bounds=self.bounds)
        previous = self._uses.get(grant.grant_id)
        if previous is not None:
            if previous.grant != grant:
                raise DataflowError('FENCED', 'Repeated source grant changed its original limits')
            return
        if int(grant.grant_id) <= self._last:
            raise DataflowError('FENCED', 'Source grant belongs to an already retired prefix')
        if self._current is not None:
            raise DataflowError('FENCED', 'A new source grant precedes stopping the original grant')
        # 07's original lease authority enforces one pending cut plus its
        # next reading generation, at most two unacknowledged grants/work.
        if len(self._uses) >= min(2, self.bounds.max_pending_events):
            raise DataflowError('BUDGET_EXCEEDED', 'Source grant facts exceed their original metadata bound')
        uses = dict(self._uses, **{grant.grant_id: SourceWindowUsage(grant, 0, 0)})
        self._admit(self._memory(uses, self._cuts, current=grant.grant_id, last=int(grant.grant_id)))
        return uses, grant.grant_id, int(grant.grant_id)

    def _install_prepared(self, candidate):
        # The original runner step lock excludes another install/accept/freeze
        # between prepare and adopt. This final transfer cannot call a provider.
        if candidate is not None:
            self._uses, self._current, self._last = candidate

    def available(self):
        """Return remaining original row/byte amounts; absence grants nothing."""
        use = self._uses.get(self._current)
        if use is None:
            return 0, 0
        return use.grant.rows - use.consumed_rows, use.grant.bytes - use.consumed_bytes

    def can_read(self):
        """Require one original row admission before asking a source for data."""
        use = self._uses.get(self._current)
        if use is None:
            return False
        rows, size = self.available()
        return rows > 0 and size >= min(self._row_bytes, use.grant.bytes)

    def accept(self, record):
        """Charge the actual accepted Record before output or source ACK.

        If its actual size exceeds a smaller hard window, the caller keeps
        the original pending record and fails; no output or frozen usage may
        claim that this unadmitted record was successfully processed.
        """
        from demiflow.execution.contracts.dataflow import Record
        if type(record) is not Record:
            raise DataflowError('INVALID_CONTRACT', 'Source usage requires the actual accepted Record')
        self.accept_slice(1, record.encoded_bytes)

    def accept_slice(self, rows, encoded_bytes):
        """Charge 05's exact accepted source slice, including probe negatives.

        The original PinnedKeyScan port supplies count and the exact sum of
        original Record.encoded_bytes. Native backing size and proportional
        estimates are not permitted. A replay slice supplies exactly (0, 0).
        """
        from demiflow.execution.contracts.execution_shares import SourceWindowUsage
        if (type(rows) is not int or not 0 <= rows < 2**63
                or type(encoded_bytes) is not int or not 0 <= encoded_bytes < 2**63
                or not rows and encoded_bytes):
            raise DataflowError('INVALID_CONTRACT', 'Source slice needs original finite row and byte facts')
        if not rows:
            return
        use = self._uses.get(self._current)
        if use is None:
            raise DataflowError('FENCED', 'Source acceptance has no current original grant')
        remaining_rows, size = self.available()
        if rows > remaining_rows or encoded_bytes > size:
            raise DataflowError('BUDGET_EXCEEDED', 'Actual source record exceeds its original run window')
        updated = SourceWindowUsage(use.grant, use.consumed_rows + rows,
                                    use.consumed_bytes + encoded_bytes)
        self._uses[self._current] = updated

    def snapshot(self):
        """Borrow current immutable facts while the original step lock is held."""
        from demiflow.execution.contracts.execution_shares import encode_source_window_usage
        uses = tuple(self._uses[key] for key in sorted(self._uses, key=int))
        encode_source_window_usage(uses, bounds=self.bounds)
        return uses

    def freeze(self, *, cut_id=None, expected=None):
        """Stop use and retain one immutable tuple for this actual boundary."""
        from demiflow.execution.contracts.execution_shares import encode_source_window_usage
        if cut_id is not None:
            if type(cut_id) is not str or not cut_id:
                raise DataflowError('INVALID_CONTRACT', 'Source capture needs its original cut identity')
            if cut_id in self._cuts:
                if expected is not None and self._cuts[cut_id] != expected:
                    raise DataflowError('FENCED', 'Repeated source boundary changed its stopped usage')
                return self._cuts[cut_id]
            if len(self._cuts) >= min(2, self.bounds.max_pending_events):
                raise DataflowError('BUDGET_EXCEEDED', 'Source cut facts exceed the original metadata bound')
        uses = self.snapshot()
        if expected is not None and uses != expected:
            raise DataflowError('FENCED', 'Source use changed inside its original frozen boundary')
        cuts = self._cuts if cut_id is None else dict(self._cuts, **{cut_id: uses})
        self._admit(self._memory(self._uses, cuts))
        self._cuts = cuts
        self._current = None
        return uses

    def acknowledge(self, cut_id):
        """Retire only the exact frozen local facts in an actual cut receipt."""
        uses = self._cuts.get(cut_id)
        if uses is None:
            return
        for value in uses:
            current = self._uses.get(value.grant.grant_id)
            if current is not None and (current != value or value.grant.grant_id == self._current):
                raise DataflowError('FENCED', 'Source receipt differs from its original stopped use')
        for value in uses:
            self._uses.pop(value.grant.grant_id, None)
        del self._cuts[cut_id]


def install_operator_source_credits(runner, payload):
    """Adopt exact per-source grants under each original local mutation lock.

    Validation precedes mutation. An empty command creates no permission; a
    duplicate send keeps the existing grant use instead of resetting counters.
    The original business thread calls this before reading another source.
    """
    if payload is None:
        return
    from ..contracts.operator_source import decode_operator_source_credits
    from ..contracts.execution_shares import decode_source_window_grant
    values = decode_operator_source_credits(payload, bounds=runner.bounds)['units']
    units = runner._operator_units
    for item in values:
        unit = units.get(item['occurrence_id'])
        if (unit is None or unit.source_window is None or unit.slot.unit['scope_kind'] != 'source'
                or unit.slot.unit['scope_id'] != item['split_id']):
            raise DataflowError('FENCED', 'Source credit changed its original sealed unit')
    for item in values:
        unit = units[item['occurrence_id']]
        grant = decode_source_window_grant(thaw_json(item['grant']), bounds=runner.bounds)
        with unit.slot.lock:
            unit.source_window.install(grant)


def source_chunk_options(executor, source, split):
    """Project only the exact loaded policy for one independent source work."""
    policies = tuple(policy for policy in executor._physical.chunk_policies.values()
                     if source in policy.occurrences)
    if not policies:
        return {}
    policy, = policies
    work = executor._services.work
    binding = (work, getattr(executor._services, 'assignment_epoch', None))
    stage = next(stage for stage in executor.assignment.stages if stage.stage_id == work.stage_id)
    if (executor.assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')
            or executor.assignment.chunk_policies.get(policy.domain_id) != policy
            or work.chunk is not None or stage.occurrences != (source,)
            or work.source_split_ids != (split.split_id,) or split.split_id not in policy.source_split_ids):
        raise DataflowError('FENCED', 'Chunk source needs its original independent sealed assignment')
    # Publication occurs only after the same runner is constructed and starts.
    # _setup is still opened under 05's durable scope before any read.
    def put(records, **kwargs):
        from .chunk_output import put_chunk_records
        runner = getattr(executor, '_runner', None)
        if (type(binding[1]) is not int or not 0 < binding[1] < 2**63
                or runner is None or runner._work_binding != binding
                or executor._work_binding != binding):
            raise DataflowError('FENCED', 'Source publication lacks its original active runner')
        return put_chunk_records(runner, records, **kwargs)
    options = dict(chunk_policy=policy,
                   put_peer=put if policy.handoff_mode == 'memory_incremental' else None)
    frontier = getattr(executor, '_restored_source_frontier', None)
    if frontier is not None:
        from demiflow.execution.contracts.dataflow_codec import decode_wire_document
        boundary = executor._restored_boundary
        if boundary is None or boundary['schema'] != 'demiflow.local_boundary.v3':
            raise DataflowError('FENCED', 'Restored source window lacks its original material boundary')
        state = thaw_json(boundary['chunk_state'])
        roles = {name: tuple(decode_wire_document(value, type_name='WorkChunk', bounds=executor._services.bounds)
                            for value in state[name])
                 for name in ('building_chunks', 'ready_chunks', 'retained_chunks')}
        if (frontier.domain_id != policy.domain_id or len(roles['building_chunks']) > 1
                or tuple(frontier.building_chunks) != roles['building_chunks']):
            raise DataflowError('FENCED', 'Source restore changed its original building role or domain')
        closed = tuple(sorted((*roles['ready_chunks'], *roles['retained_chunks']), key=lambda c: c.chunk_ordinal))
        building = next(iter(roles['building_chunks']), None)
        released = frontier.released_position
        ordinal = policy.source_split_ids.index(split.split_id)
        if released[0] != ordinal:
            raise DataflowError('FENCED', 'Restored source release is outside its original split')
        next_ordinal = building.chunk_ordinal if building is not None else (
            closed[-1].chunk_ordinal + 1 if closed else released[1])
        options.update(next_chunk_ordinal=next_ordinal, consumed_through=released[1] - 1,
            building=building, restored_window=closed, restore_frontier=frontier)
    return options


def receive_source_chunk(runner, command):
    """Apply original custody before discarding 05 state; release W separately.

    The current W plus one most recently consumed receipt per split bounds
    duplicate handling. Epoch and full-description conflicts always reject.
    No RPC or source operation is performed by the transport control thread.
    """
    work, epoch = runner._work_binding
    if (command.get('work_id'), command.get('assignment_epoch')) != (work.work_id, epoch):
        raise DataflowError('FENCED', 'Source chunk command belongs to another original work epoch')
    decoded = decode_source_chunk_command(command, bounds=runner.bounds)
    readers = tuple(reader for reader in runner._source_readers.values() if type(reader) is SourceChunkReader)
    if len(readers) != 1 or work.chunk is not None:
        raise DataflowError('FENCED', 'Source chunk command requires its original independent reader')
    reader, = readers
    receipts = getattr(runner, '_source_chunk_receipts', None)
    if receipts is None:
        receipts = runner._source_chunk_receipts = {}
    if command['kind'] == 'source_chunk_consumed':
        reader.advance_consumed(domain_id=command['domain_id'], split_ordinal=command['split_ordinal'],
                                through_chunk_ordinal=command['through_chunk_ordinal'])
        # Keep the most recent original receipt only after real consumed
        # proof. Future current-W receipts remain necessary and bounded.
        older = [ordinal for ordinal in receipts if ordinal <= reader.consumed_through]
        keep = max(older) if older else None
        for ordinal in older:
            if ordinal != keep:
                del receipts[ordinal]
                runner._frame_metadata_bytes = None
        return
    decoded = decode_source_chunk_command(command, bounds=runner.bounds,
                                          handoff_mode=reader.policy.handoff_mode)
    description = identity(thaw_json([command['chunk_ref'], command['chunk_wire']]))
    accepted = identity(thaw_json(command))
    for previous in receipts.values():
        if previous[0] == description:
            if previous[1] != accepted:
                raise DataflowError('FENCED', 'Repeated source acceptance changed original custody')
            return
    ordinal, chunk = reader.ready_chunk(decoded)
    if len(receipts) >= reader.policy.max_pending_chunks + 1:
        raise DataflowError('BUDGET_EXCEEDED', 'Source acceptance receipts exceed their original W')
    from demiflow.execution.contracts.record_codec import metadata_bytes, admit_workspace
    candidate = {**receipts, ordinal: (description, accepted)}
    runner._frame_call(admit_workspace, metadata_bytes(candidate), runner.bounds)
    if reader.policy.handoff_mode == 'durable_incremental':
        from demiflow.execution.contracts.dataflow_codec import compute_chunk_allocation_scope_id
        assignment = runner.services.assignment
        scope = compute_chunk_allocation_scope_id(assignment.run_id, assignment.action_id,
            chunk.domain_id, chunk.split_ordinal, chunk.chunk_ordinal)
        receipt = command['transfer_operation_id']
        owner = reader.owner_identity
        operation = identity(['source-chunk-retire-v1', scope, work.work_id, epoch, receipt])
        reply = runner.services.journal.artifact(ArtifactCommand(operation, 'retire_scope', None, owner, 0,
            allocation_scope_id=scope, transfer_operation_id=receipt))
        if (type(reply) is not ArtifactReply or reply.operation_id != operation
                or reply.present is not None or reply.charged_bytes != 0):
            raise DataflowError('UNKNOWN_EFFECT', 'Source scope retirement has no original complete reply')
    reader.accept_chunk(decoded)
    receipts[ordinal] = (description, accepted)
    runner._frame_metadata_bytes = None


def source_chunk_ready(runner, reader, chunk):
    """Emit only the already-held source description on the original event port."""
    reference = reader.ready_reference(chunk)
    if type(reference) is ArtifactRef:
        runner._send('chunk_ready', ref=reference)
    else:
        from .chunk_output import register_chunk_body
        register_chunk_body(runner, chunk.input_ref)
        from demiflow.execution.contracts.dataflow_codec import _project_payload
        runner._send('chunk_ready', {'chunk_wire': dict(schema='demiflow.runtime_wire.v6',
            type='WorkChunk', payload=_project_payload(reference, 'WorkChunk', bounds=runner.bounds))})


def advance_source_chunk(runner, source, split_id, reader, *, max_records, deadline_ms):
    """Advance under original W and run source permission, without whole EOI."""
    if type(reader) is not SourceChunkReader:
        raise DataflowError('INVALID_CONTRACT', 'Chunk source requires its original source reader')
    from demiflow.execution.pipeline.run_context import source_run_scope
    before = reader.read_sequence
    with source_run_scope(runner.e._source_run):
        status, chunk, _ = reader.next_chunk(max_records=max_records,
            deadline_ms=reader.services.clock_ms() + deadline_ms,
            before_source_read=runner._before_source_read,
            after_source_accept=runner._after_source_accept)
    count = reader.read_sequence - before
    if count:
        runner._metrics[source]['rows_output'] = runner._next_metric(source, 'rows_output', count)
        runner._dirty_metrics.add(source)
    if status == 'chunk':
        source_chunk_ready(runner, reader, chunk)
        return max(1, count)
    if status == 'eoi':
        # The source's domain frontier carries EOF. An incremental edge EOI
        # would falsely complete all future chunk works on that same edge.
        runner._finished_splits.add(split_id)
        runner._finished.add(source)
        runner._dirty_metrics.add(source)
        return 1
    return count


def capture_source_completion(runner, *, reason):
    """Record actual reader EOF without closing its domain's future work ports."""
    import threading
    work, epoch = runner._work_binding
    if (work.chunk is not None or runner._thread is not threading.current_thread()
            or reason != 'source_exhausted' or reason != runner._drained_reason
            or not runner._whole_drained()):
        raise DataflowError('FENCED', 'Chunk source completion lacks its actual original EOF')
    if runner._pending_completion_ref is not None:
        return runner._pending_completion_ref
    readers = tuple(runner._source_readers.values())
    if (len(readers) != 1 or type(readers[0]) is not SourceChunkReader
            or not readers[0].input_exhausted):
        raise DataflowError('CAPACITY_PENDING', 'Original source still owns building or unaccepted ready material')
    # This is the same natural capture/completion writer as an ordinary whole
    # work. Domain chunks carry their output custody separately; they are not
    # ordinary transport streams and cannot be given a synthetic whole EOI.
    return runner._capture_natural_completion(reason=reason, source_chunk=True)
