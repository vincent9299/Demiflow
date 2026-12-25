"""Install local checkpoint owners on the original assigned Worker work."""
from functools import partial

from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import UNIT_SCHEMA
from ..exchange.operator_progress import OperatorInputProgress
from .operator_checkpoint_channel import OperatorCheckpointChannel
from .operator_checkpoints import OperatorCheckpointSlot, OperatorCheckpoints
from .operator_output import OperatorOutputBuffer, OperatorOutputSpool
from .operator_snapshot import OperatorSnapshot
from .operator_terminal import capture_operator_terminal
from .operator_unit import OperatorUnitBinding
from .snapshot import CheckpointSaver


def _not_bound(*args, **kwargs):
    raise DataflowError('FENCED', 'Operator checkpoint has not bound its original runner')


def _save_output(frozen, *, candidate, deadline, store, capture_bytes, assignment,
                 previous=(), index_metadata_bytes=None):
    return frozen.persist_candidate(store=store, candidate=candidate, deadline=deadline,
        capture_bytes=capture_bytes, assignment=assignment,
        previous=previous, index_metadata_bytes=index_metadata_bytes)


def _source_metadata(size, *, limit):
    # The original work already holds the complete sealed source window. This
    # check may run under a local capture lock, so it cannot borrow the live
    # runner's aggregate frame callback or inspect another unit's state.
    if size > limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Source grant metadata exceeded its sealed original window')


class OperatorCheckpointWork:
    """Work-local assembly using the same mailbox, physical Saver and grant.

    Construction is passive apart from explicit holds in the original frame
    workspace. Bind each kernel before start, then bind the runner before any
    input. The original control pump alone calls poll and next_wakeup. This
    owner neither confirms versions nor schedules logical works.
    """

    def __init__(self, executor):
        self.executor = executor
        self.spec = executor._physical.operator_checkpoint
        self.work, self.epoch = executor._work_binding
        self.bounds = executor._services.bounds
        self.workspace = executor._frame_workspace
        self.store = executor._services.store
        self.assignment = executor.assignment
        self.runner = None
        self.restore = getattr(executor, '_operator_restore', None)
        self.units, self.snapshots, self.spools = {}, {}, {}
        self.output_demand = None
        self._output_demand_bytes = 0
        self.ready = self.closed = False
        self._held = 0
        if (self.spec is None or executor._checkpoint_saver is not None
                or (executor._work_restore_ref is not None) != (self.restore is not None)):
            raise DataflowError('FENCED', 'Operator work requires its original sealed protocol binding')
        self.templates = {occ: self.spec['units'][occ] for occ in executor._node_specs}
        # Reject a missing adapter before starting user code. These modes are
        # admitted only after their own original token/recovery adapters exist.
        if (self.work.chunk is not None
                or any(template['scope_kind'] == 'chunk' for template in self.templates.values())):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Operator work requires its sealed remote or chunk adapters')
        from ..contracts.operator_routes import require_operator_incremental
        for spec in (*executor._input_specs, *executor._output_specs):
            require_operator_incremental(spec)
        from ..contracts.relational_region import interpret_region
        if any(interpret_region(executor._graph, stage) is not None
               for stage in self.assignment.stages if stage.stage_id == self.work.stage_id):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Relational region requires its original local state adapter')
        self.splits = {}
        for split in executor.source_splits:
            self.splits.setdefault(split.source_id, []).append(split)
        if any(len(self.splits.get(occ, ())) != 1 for occ, node in executor._node_specs.items() if node.kind == 'source'):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Operator work requires its source split switching adapter')
        try:
            self._hold(sum(template['limits']['control_bytes'] for template in self.templates.values()))
            self.channel = OperatorCheckpointChannel(mailbox=executor._mailbox, bounds=self.bounds,
                work=self.work, deadline=None,
                on_confirmed=self._confirmed,
                work_wire_bytes=min(template['limits']['work_wire_bytes'] for template in self.templates.values()),
                make_event=lambda **kwargs: executor._event('operator_checkpoint',
                    work_binding=(self.work, self.epoch), **kwargs))
            saver = CheckpointSaver(executor._wake_checkpoint)
            self.controller = OperatorCheckpoints(saver=saver, workspace=self.workspace, bounds=self.bounds,
                deadline=None, register=self.channel.register, saved=self.channel.saved,
                wake=executor._wake_checkpoint)
            self.channel.bind(self.controller)
            executor._checkpoint_saver = saver
        except BaseException:
            if self._held:
                self.workspace.release_queue(self._held)
            self._held = 0
            raise

    def _confirmed(self, candidate):
        # Reuse the runner's original adjacency and unit/task tables. A real
        # local ACK can end a direct consumer's retry backoff without another
        # notification, dependency index or checkpoint coordination round.
        if self.runner is None:
            _not_bound()
        occurrence = candidate['unit']['occurrence_id']
        if not self.units[occurrence].slot.final:
            return
        # Let ongoing work coalesce normally. Only drain a finishing producer's
        # downstream wait; waking every intermediate ACK fragments small saves.
        for edge in self.runner._outgoing.get(occurrence, ()):
            unit = self.units.get(edge.consumer)
            if unit is not None:
                # A stale task only produces an ignored hint. Never take a
                # business mutation lock or read the consumer's live state.
                task = unit.slot.current
                if task is not None:
                    self.channel.retry_dependency(task.candidate_id)

    def _hold(self, size):
        if not self.workspace.hold_queue(size):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original operator work lacks its sealed resident window')
        self._held += size

    def _frame_call(self, function, *args, **kwargs):
        if self.runner is None:
            _not_bound()
        return self.runner._frame_call(function, *args, **kwargs)

    def bind_kernel(self, occurrence, kernel):
        """Install exact input membership before the original kernel starts."""
        if self.ready or occurrence in self.units or occurrence not in self.templates:
            raise DataflowError('FENCED', 'Operator work cannot rebind a started unit')
        template, assignment = self.templates[occurrence], self.assignment
        limits = template['limits']
        source = template['scope_kind'] == 'source'
        scope = self.splits[occurrence][0].split_id if source else self.work.partition_id
        key = dict(schema=UNIT_SCHEMA, run_id=assignment.run_id, action_id=assignment.action_id,
            plan_revision=assignment.plan_revision, occurrence_id=occurrence,
            partition_id=self.work.partition_id, scope_kind=template['scope_kind'], scope_id=scope)
        origin = dict(attempt=assignment.attempt, fence=assignment.fence, work_id=self.work.work_id,
            allocation_id=assignment.lease.allocation_id, boot_id=assignment.lease.boot_id,
            assignment_epoch=self.epoch)
        from ..contracts.operator_checkpoint import operator_unit_id
        selected = None if self.restore is None else self.restore['carrier']['units'][operator_unit_id(key, bounds=self.bounds)]
        head = None if self.restore is None else self.restore['heads'].get(occurrence)
        runtime = None if self.restore is None else self.restore['runtimes'].get(occurrence)
        # Retain progress in the existing finite windows before registration.
        # One second is a flush eligibility bound, not a coordinated cut or
        # a durability promise while a state owner/writer is still busy.
        slot = OperatorCheckpointSlot(key, bounds=self.bounds, origin=origin, capture=_not_bound,
            persist=_not_bound, close_capture=_not_bound, safe=lambda: True, capture_bytes=limits['capture_bytes'],
            flush_delay_seconds=min(1.0, self.bounds.timeout_ms / 4000),
            confirmed_version=0 if selected is None else selected['version'],
            issued_version=0 if selected is None else selected['issued_version'])
        inputs = OperatorInputProgress(key, bounds=self.bounds, max_streams=limits['input_streams'],
            max_ranges=limits['input_ranges'], max_pending=limits['pending_inputs'], admit=self._hold,
            initial=() if head is None else head['inputs'],
            progress_revision=limits.get('progress_revision', 0))
        if inputs.reserved_bytes != limits['progress_bytes']:
            raise DataflowError('FENCED', 'Operator input proof differs from its sealed original owner')
        outputs = OperatorOutputBuffer(unit_id=slot.unit_id, bounds=self.bounds, memory_bytes=limits['output_bytes'],
            max_rows=limits['output_rows'], frame_call=self._frame_call, workspace=self.workspace, limits=limits,
            next_positions=None if runtime is None else runtime['output_positions'],
            previous=() if head is None else head['outputs'])
        try:
            source_window = None
            if source:
                from .source_chunks import SourceWindowUse
                self._hold(limits['source_window_bytes'])
                source_window = SourceWindowUse(bounds=self.bounds, row_payload_bytes=limits.get('row_payload_bytes'),
                    admit=partial(_source_metadata, limit=limits['source_window_bytes']))
            from ..contracts.operator_checkpoint_spec import STATE_CAPACITY_SCHEMA, IMAGE_CAPACITY_SCHEMAS
            from ..kernels.operator_image_budget import measured_operator_state
            state_workspace = (limits['image_workspace_bytes'] if kernel is not None
                and (self.spec['schema'] in IMAGE_CAPACITY_SCHEMAS
                    or self.spec['schema'] == STATE_CAPACITY_SCHEMA
                    and measured_operator_state(self.executor._node_specs[occurrence].kernel)) else None)
            unit = OperatorUnitBinding(slot=slot, inputs=inputs, outputs=outputs, kernel=kernel,
                                       source_window=source_window, state_workspace_bytes=state_workspace)
            if head is not None:
                slot.last_confirmed = head['candidate']
                slot.final = head['completion'] is not None
                if slot.final and head['completion']['reason'] == 'demand_satisfied':
                    from ..contracts.operator_checkpoint import operator_stream_id
                    unit.stopped_inputs = tuple((operator_stream_id(item['stream']), ordinal)
                        for item in head['inputs'] for start, end in item['pending'] for ordinal in range(start, end))
        except BaseException:
            outputs.close()
            raise
        self.units[occurrence] = unit
        spool = OperatorOutputSpool(outputs, metadata_bytes=limits['spool_metadata_bytes'],
            save=partial(_save_output, store=self.store, capture_bytes=limits['capture_bytes'], assignment=assignment))
        self.spools[occurrence] = slot.output_saver = spool
        return unit

    def bind_runner(self, runner):
        """Attach complete original source/kernel/terminal owners before input."""
        if self.runner is not None or self.closed or runner._work_binding != (self.work, self.epoch):
            raise DataflowError('FENCED', 'Operator work changed its original runner')
        self.runner = runner
        for occurrence, template in self.templates.items():
            if occurrence not in self.units:
                if template['state_adapter'] == 'kernel':
                    raise DataflowError('FENCED', 'Operator kernel started without its original input binding')
                self.bind_kernel(occurrence, None)
        # One local delivery per edge, independently of the byte-bounded output
        # saving window. The original unit proof reserves exactly these slots.
        runner.bind_operator_units(self.units, rows_per_edge=1)
        for spec in self.executor._output_specs:
            if spec.mode == 'finite_sealed':
                runner._finite_buffer(spec)  # Create empty owners on the business path, before capture.
        # Keep the existing fair saver in sealed execution order. Busy or
        # unready units are still skipped independently by its original loop.
        stage = next(stage for stage in self.assignment.stages if stage.stage_id == self.work.stage_id)
        for occurrence in stage.occurrences:
            unit = self.units[occurrence]
            template, limits = self.templates[occurrence], self.templates[occurrence]['limits']
            source = (self.executor._readers[self.splits[occurrence][0].split_id]
                      if template['state_adapter'] == 'source' else None)
            terminal = (partial(capture_operator_terminal, runner, occurrence)
                        if template['state_adapter'] == 'terminal' else None)
            from ..contracts.operator_routes import operator_finite_outputs
            from .operator_finite import capture_operator_finite
            finite = (partial(capture_operator_finite, runner, occurrence) if operator_finite_outputs(
                self.executor._physical, self.executor._graph, occurrence) else None)
            self.snapshots[occurrence] = OperatorSnapshot(unit, store=self.store, workspace=self.workspace,
                runtime=partial(runner.capture_operator_runtime, occurrence),
                metadata_bytes=limits['snapshot_metadata_bytes'], image_bytes=limits['image_bytes'],
                image_workspace=limits['image_workspace_bytes'], source=source, terminal=terminal,
                source_window=unit.source_window,
                previous=() if self.restore is None or occurrence not in self.restore['heads']
                    else self.restore['heads'][occurrence]['outputs'],
                captured=self.channel.captured,
                completion=partial(self._completion, occurrence), demand=self._demand, finite=finite)
            self.controller.add(unit.slot)
        for members in self.spec.get('groups', ()):
            if set(members).intersection(self.units):
                if not set(members) <= set(self.units):
                    raise DataflowError('FENCED', 'Atomic state boundary crossed original work ownership')
                self.controller.add_group(tuple(self.units[occ].slot.unit_id for occ in members))
        self.ready = True
        for occurrence, unit in self.units.items():
            limits = self.templates[occurrence]['limits']
            if limits.get('progress_revision', 0) >= 5 and limits.get('spool_index_roots', 0):
                unit.slot.capture_ready = partial(self._capture_ready, occurrence)
        self.executor._wake_checkpoint()

    def _capture_ready(self, occurrence):
        """Keep a local expansion's consumers draining through their funded spool.

        A saved manifest occupies the unit's only candidate until its inputs
        are confirmed. Parking it behind a still-expanding local producer can
        fill the consumer's next buffer and block that producer from finishing.
        Read only immutable local receipts; 13/15 still verify every range.
        No neighboring mutation lock, RPC or coordinated capture is involved.
        """
        from ..contracts.operator_checkpoint import operator_ranges_contain
        unit = self.units[occurrence]
        group = unit.slot.group
        for stream, represented in unit.inputs.represented_streams():
            producer = next(edge.producer for edge in self.runner._incoming[occurrence]
                            if edge.edge_id == stream['edge_id'])
            snapshot = self.snapshots.get(producer)
            if snapshot is None or group is not None and snapshot.unit.slot.group is group:
                continue
            coverage = next((item['coverage'] for item in snapshot.previous
                             if item['stream'] == stream), ())
            if not operator_ranges_contain(coverage, represented, bounds=self.bounds):
                return False
        return True

    def check_idle_capacity(self):
        """Check the complete quiet report before enabling original phase work."""
        from .control_delivery import control_event_fits
        # Check the full head map before business starts, including initial
        # units whose first real candidate will later replace None. These IDs
        # remain inside the original per-unit control metadata reservation.
        event = self.executor._event('idle', work_binding=(self.work, self.epoch),
            payload=dict(done=False, source_done=False, source_can_advance=False, activity_generation=2**63-1,
                operator_heads={unit.slot.unit_id: 'f'*64 for unit in self.units.values()}))
        limits = self.executor._driver_control_limits
        if limits is None or not control_event_fits(event, bounds=self.bounds, limits=limits):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original control window cannot carry independent idle heads')

    def quiet_heads(self):
        """Observe clean saved heads without waiting for or initiating capture.

        The caller holds the runner's activity lock at an actual quiet point,
        with no pending native calls. A busy unit lock or unfinished local save
        postpones the observation; it never blocks computation or the pump.
        """
        if not self.ready or self.closed:
            return None
        if (any(unit.kernel is not None and unit.kernel.spec.state == 'nonrecoverable'
                for unit in self.units.values())
                and any(not unit.slot.final for unit in self.units.values())):
            return None  # Durable output progress is not resumable opaque state.
        from ..contracts.operator_checkpoint import operator_candidate_id
        heads = {}
        for unit in self.units.values():
            slot = unit.slot
            if not slot.lock.acquire(blocking=False):
                return None
            try:
                if slot.failed or slot.mutating or slot.dirty or slot.current is not None or not slot.safe():
                    return None
                heads[slot.unit_id] = (None if slot.last_confirmed is None else
                    operator_candidate_id(slot.last_confirmed, bounds=self.bounds))
            finally:
                slot.lock.release()
        return heads

    def authorize_delivery_custody(self, command, payload):
        """Match 13's handoff to this still-quiet work and saved original range.

        Called under the runner activity lock. Neither a different generation,
        a newer local mutation nor an unsaved output can reuse an old receipt.
        No artifact I/O or global capture is performed on this control path.
        """
        from ..contracts.operator_park import (validate_operator_custody_command,
            describe_operator_work_park, operator_delivery_selection)
        from ..contracts.operator_checkpoint import operator_ranges_contain
        from ..contracts.recovery_contract import identity
        validate_operator_custody_command(command)
        runner, assignment = self.runner, self.assignment
        # The runner froze these exact heads when it emitted this idle. Any
        # later business command invalidates _idle_sent/generation under the
        # same activity lock. A read-only control poll may temporarily own a
        # slot lock; that is not loss of the already confirmed quiet receipt.
        heads = getattr(runner, '_operator_idle_heads', None)
        if (heads is None or not runner._park_mode or not runner._idle_sent
                or payload['delivery_id'] != command['delivery_id']
                or identity(payload) != command['payload_digest']):
            raise DataflowError('FENCED', 'Independent custody lost its original quiet output')
        receipt = describe_operator_work_park(physical=self.executor._physical, work=self.work,
            run_id=assignment.run_id, action_id=assignment.action_id,
            origin=dict(attempt=assignment.attempt, fence=assignment.fence, work_id=self.work.work_id,
                allocation_id=assignment.lease.allocation_id, boot_id=assignment.lease.boot_id,
                assignment_epoch=self.epoch), activity_generation=runner._activity_generation,
            heads=heads, bounds=self.bounds)
        if receipt.receipt_id != command['park_receipt_id']:
            raise DataflowError('FENCED', 'Independent custody changed its original quiet head receipt')
        stream, coverage = operator_delivery_selection(payload, physical=self.executor._physical,
            graph=self.executor._graph, run_id=assignment.run_id, action_id=assignment.action_id, bounds=self.bounds)
        occurrence = next((occ for occ, unit in self.units.items() if unit.slot.unit_id == stream['producer_unit_id']), None)
        snapshot = self.snapshots.get(occurrence)
        output = None if snapshot is None else next((value for value in snapshot.previous if value['stream'] == stream), None)
        if output is None or not operator_ranges_contain(output['coverage'], coverage, bounds=self.bounds):
            raise DataflowError('FENCED', 'Independent custody precedes saving the original output range')

    def _completion(self, occurrence):
        unit = self.units[occurrence]
        if not unit.slot.final:
            return None
        runtime = self.runner.capture_operator_runtime(occurrence)
        if runtime['closed_inputs'] or runtime['closed_outputs']:
            return dict(reason='demand_satisfied', evidence_refs=[])
        return dict(reason='input_exhausted', evidence_refs=[])

    def _demand(self):
        from .terminal_stop import completion_satisfactions
        return dict(satisfactions=completion_satisfactions(self.runner), outputs=self.output_demand)

    def retain_output_demand(self, edge_id, evidence):
        """Keep original closure proof from the existing ordered output stop.

        Merge the flat original facts once per work. This neither authorizes
        another edge nor waits for a downstream checkpoint to be saved.
        """
        from ..exchange.demand_evidence import freeze_evidence, merge_evidence, public_evidence
        from ..exchange.demand_graph import SealedDemand
        from ..contracts.work_satisfaction import freeze_demand_evidence
        value = freeze_demand_evidence(evidence, bounds=self.bounds)
        proof = SealedDemand(value, physical=self.executor._physical, graph=self.executor._graph,
            bounds=self.bounds, run_id=self.assignment.run_id)
        edge = next((edge for edge in self.executor._graph.edges if edge.edge_id == edge_id), None)
        if edge is None or edge.producer not in self.units or not proof.output(edge_id, self.work.partition_id):
            raise DataflowError('FENCED', 'Closed output lacks its original complete consumer demand')
        values = [freeze_evidence(value, bounds=self.bounds)]
        if self.output_demand is not None:
            values.insert(0, freeze_evidence(self.output_demand, bounds=self.bounds))
        value = public_evidence(merge_evidence(values, bounds=self.bounds), bounds=self.bounds)
        if value == self.output_demand:
            return
        from ..contracts.control_memory import owned_control_memory
        size = owned_control_memory(value, maximum=self.bounds.max_control_bytes, unique=True, retained_only=True)
        # The old tree remains charged during validation/merge; replacement
        # only releases its holding after the new immutable proof is admitted.
        self._hold(size)
        if self._output_demand_bytes:
            self.workspace.release_queue(self._output_demand_bytes)
            self._held -= self._output_demand_bytes
        self.output_demand, self._output_demand_bytes = value, size

    def poll(self):
        """Advance original asynchronous control without acquiring business locks."""
        if self.ready and not self.closed:
            self.channel.poll()
            self.controller.poll()
            self.controller.schedule()

    def next_wakeup(self):
        """Wake for a local dirty tail or existing control/capture deadline."""
        if not self.ready or self.closed:
            return None
        values = (self.channel.next_wakeup(), self.controller.next_wakeup())
        return min((value for value in values if value is not None), default=None)

    def finalized(self):
        """Observe local final receipts without starting another capture round."""
        if not self.ready or self.closed:
            return False
        for unit in self.units.values():
            slot = unit.slot
            with slot.lock:
                if not slot.final or slot.dirty or slot.current is not None or slot.last_confirmed is None:
                    return False
        return True

    def close(self, *, deadline):
        """Join actual saving and close original local owners before refunding."""
        if self.closed:
            return
        self.ready = False
        self.controller.stop(deadline=deadline)
        for snapshot in self.snapshots.values():
            snapshot.close()
        for spool in self.spools.values():
            spool.close()
        for unit in self.units.values():
            unit.close()
        # Cancelled mailbox requests still carry unknown remote effects. Only
        # drain real completed/cancelled waiters; never synthesize a receipt.
        self.channel.retire_waiters()
        self.controller.saver.discard_stopped_completion()
        self.controller.slots.clear()
        self.controller._order.clear()
        if self.runner is not None:
            self.runner._operator_units.clear()
        self.units.clear()
        self.snapshots.clear()
        self.spools.clear()
        self.output_demand = None
        self._output_demand_bytes = 0
        self.runner = None
        self.channel.work_wire = ''
        if self._held:
            self.workspace.release_queue(self._held)
        self._held = 0
        self.closed = True
