"""Actual control-frame ownership inside one original driver reservation.

This is transient residency bookkeeping, never an execution/request authority
or an event log. A frame's hold follows the same received object into the
original journal service, or is folded into the driver's retained metadata.
"""
from demiflow.execution.contracts.control_memory import (
    SMALL_REPLY_BYTES, control_completion, control_frame_memory, owned_control_memory,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError


def bind_control_budget(run, *, physical, actual_execution, reservation, hosts=()):
    """Bind the original account only within its sealed carrier declaration.

    ``actual_execution`` is the original frozen RunContext configuration.
    08's passive projection must fit the same
    raw and operation ceilings that 04 used to prove completion capacity.
    Return 07's unique run account; unknown or larger carriers grant nothing.
    """
    from ..hosts.configuration import control_carrier_requirements
    from ..scheduler.driver_control import bind_run_control, control_budget_layout

    sealed = physical.control_layout
    if sealed is None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'New execution requires its sealed control layout')
    declared = dict(raw_window_bytes=sealed['raw_window_bytes'],
        operation_bytes=sealed['operation_bytes'] - reservation.operation_bytes)
    actual = control_carrier_requirements(actual_execution, bounds=physical.bounds, hosts=hosts)
    if actual is None:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Control carrier lacks its original complete declaration')
    if any(actual[key] > declared[key] for key in ('raw_window_bytes', 'operation_bytes')):
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Actual control carrier exceeds its sealed completion budget')
    # Use the sealed layout even for a smaller current carrier. Spending that
    # difference elsewhere would change 04's original completion-lane proof.
    arguments = dict(capacity_bytes=reservation.base,
        raw_window_bytes=declared['raw_window_bytes'],
        operation_bytes=reservation.operation_bytes + declared['operation_bytes'],
        completion_peak_bytes=sealed['completion_peak_bytes'],
        control_retained_bytes=sealed['control_retained_bytes'])
    actual_layout = dict(control_budget_layout(**arguments),
        schema='demiflow.control_budget_layout.v2',
        raw_window_bytes=arguments['raw_window_bytes'],
        completion_peak_bytes=arguments['completion_peak_bytes'],
        control_retained_bytes=arguments['control_retained_bytes'])
    if actual_layout != sealed:
        raise DataflowError('FENCED', 'Original run control account differs from its sealed layout')
    return bind_run_control(run, **arguments)


def verify_replay_programs(action, graph, physical, sealed, *, store, bounds, deadline, hosts=()):
    """Verify restored code under a live hold in the original run account.

    The restored DTOs remain resident beside the sequential loader. Release
    the temporary hold only after the loader drops every temporary program;
    the normal driver then binds this same account and its retained owners.
    """
    from ..scheduler.dataflow_publication_budget import PublicationReservation
    from ..seal.plan import verify_action_programs
    reservation = PublicationReservation.from_physical(graph, physical)
    budget = bind_control_budget(action.context, physical=physical,
        actual_execution=action.context.execution, reservation=reservation, hosts=hosts)
    metadata = owned_control_memory((graph, physical, sealed), maximum=bounds.max_resident_bytes)
    room = budget.available('control')
    if room <= metadata:
        raise DataflowError('RESOURCE_INFEASIBLE', 'Original replay control window cannot retain its plan and loader')
    independent = physical.operator_checkpoint is not None
    hold = budget.acquire(('replay-program-loading', action.action_id), metadata if independent else room)
    if hold is None:
        raise DataflowError('CAPACITY_PENDING', 'Original replay control window is still occupied', retryable=True)
    operation = None
    try:
        if independent:
            # Startup is serial and precedes independent recovery/dispatch.
            # Keep the plans in C and borrow the already sealed O lane for
            # authenticated program decoding, just like state verification.
            # A semantic owner must not require a larger messaging envelope.
            room = budget.available('operation')
            if room <= 0:
                raise DataflowError('CAPACITY_PENDING', 'Original replay operation window is still occupied', retryable=True)
            operation = budget.acquire(('replay-program-operation', action.action_id), room, lane='operation')
            if operation is None:
                raise DataflowError('CAPACITY_PENDING', 'Original replay operation window is still occupied', retryable=True)
        return verify_action_programs(action, graph, physical, sealed, store=store, bounds=bounds,
            loading_bytes=room if independent else room - metadata, deadline=deadline)
    finally:
        if operation is not None:
            operation.release()
        hold.release()


def driver_control_retained_bound(graph, physical, *, bounds):
    """Pure closed-shape bound for driver maps and one capture/control turn.

    Size the sealed metadata itself, then the maximum original work/ref and
    registration shapes. Counts come from logical partitions, domain windows,
    and the original pending-event ceiling, never live samples or empty queues.
    09/16 own variable completion/capture grammars. An unknown grammar remains
    unknown; querying never constructs a driver or calls the compiler.
    """
    from ..contracts.dataflow import Bounds, DataflowGraph, PhysicalDataflow, PartitionWork
    from ..contracts.dataflow_codec import compute_whole_work_id
    from ..contracts.completion_bounds import work_completion_format_bound, control_value_format_bound
    from ..worker.checkpoint_budget import work_completion_member_limits, chunk_snapshot_overhead
    if type(graph) is not DataflowGraph or type(physical) is not PhysicalDataflow or type(bounds) is not Bounds:
        raise DataflowError('INVALID_CONTRACT', 'Driver bound requires the original sealed plan types')
    if graph.dag_id != physical.dag_id:
        raise DataflowError('FENCED', 'Driver bound changed the original graph')
    maximum = 2**63 - 1
    from ..contracts.operator_checkpoint_spec import RUN_CLOSE_SCHEMAS
    independent_run = (physical.operator_checkpoint is not None
        and physical.operator_checkpoint['schema'] in RUN_CLOSE_SCHEMAS)
    independent_control_proof = (physical.operator_checkpoint is not None and not physical.chunk_policies
        and all(unit['limits'].get('progress_revision', 0) >= 3
                for unit in physical.operator_checkpoint['units'].values()))
    try:
        # Count DTO/string/container shapes rather than measuring a runtime
        # sample. Nonunique control sizing bounds all copies of shared values.
        fixed = owned_control_memory((graph, physical.stages, physical.exchanges,
            physical.splits, physical.chunk_policies), maximum=maximum)
        members, work_bytes, completion_bytes, satisfaction_bytes = 0, 0, 0, 0
        stage_satisfactions = {}
        # A domain's source head is one whole work owning the source window.
        # Only its downstream stages are instantiated once per chunk.
        chunk_stages = {s.stage_id for s in physical.stages if not set(s.occurrences) & set(graph.sources) and any(
            set(s.occurrences) <= set(cp.occurrences) for cp in physical.chunk_policies.values())}
        # ArtifactRef's original closed fields: bounded UTF32 text plus field,
        # table and int63 shells. No payload or material bodies are included.
        ref_bytes = 12 * 384 + 4 * (128 + 1024 + 64 + 256) + 32
        for stage in physical.stages:
            if stage.stage_id in chunk_stages:
                continue
            for partition in stage.partitions:
                splits = tuple(split.split_id for source in stage.occurrences if source in graph.sources
                    for index, split in enumerate(s for s in physical.splits if s.source_id == source)
                    if stage.partitions[index % len(stage.partitions)] == partition)
                work = PartitionWork('demiflow.partition_work.v1',
                    compute_whole_work_id(graph.action_id, physical.plan_revision, stage.stage_id, partition),
                    stage.stage_id, partition, splits, ())
                limits = work_completion_member_limits(graph, physical, stage=stage, work=work)
                if limits is None:
                    return None
                proof = work_completion_format_bound(limits, schema="demiflow.work_completion.v5")
                if proof is None:
                    return None
                inputs = [edge for edge in physical.exchanges if partition in edge.consumer_partitions]
                from ..contracts.whole_registration import whole_input_reference_limit
                refs = whole_input_reference_limit(
                    finite_channels=sum(e.mode == 'finite_sealed' for e in inputs),
                    # Independent _fixed_whole_work admits finite seals only.
                    # Durable replay belongs to selected operator dependencies,
                    # not old common-cut parked carriers in PartitionWork.
                    # Their existing O-lane verification stays reserved.
                    durable_producers=0 if independent_control_proof else sum(
                        len(e.producer_partitions) for e in inputs if e.mode == 'durable_incremental'),
                    max_pending_events=bounds.max_pending_events)
                # Work enters original work/owner/start/restore/registration
                # maps; one input also retains its original delivery mapping.
                work_bytes += owned_control_memory(work, maximum=maximum) + refs * (3 * ref_bytes + 8192)
                completion_bytes += proof.decoded_resident_bytes
                limit = limits['work_satisfactions']
                if limit.count:
                    satisfaction = control_value_format_bound(
                        encoded_bytes=2 + limit.count * limit.encoded_bytes,
                        nodes=1 + limit.count * limit.nodes)
                    if satisfaction is None:
                        return None
                    satisfaction_bytes += satisfaction.decoded_resident_bytes
                    stage_satisfactions[stage.stage_id] = stage_satisfactions.get(stage.stage_id, 0) + satisfaction.decoded_resident_bytes
                members += 1
        capture = 0
        if physical.chunk_policies:
            from ..worker.checkpoint_budget import chunk_completion_bound
            for stage in physical.stages:
                if stage.stage_id not in chunk_stages:
                    continue
                policies = [cp for cp in physical.chunk_policies.values()
                            if set(stage.occurrences) <= set(cp.occurrences)]
                if not policies:
                    continue
                completion = chunk_completion_bound(graph, physical, stage=stage)
                if completion is None:
                    return None
                chunk_bytes = (sum(cp.max_pending_chunks for cp in policies)
                               * len(stage.partitions) * completion.decoded_resident_bytes)
                completion_bytes += chunk_bytes
                satisfaction_bytes += chunk_bytes
            proof = chunk_snapshot_overhead(graph, physical.stages, exchanges=physical.exchanges,
                sources=physical.sources, splits=physical.splits, policy=physical.policy,
                bounds=bounds, chunk_policies=physical.chunk_policies)
            if proof is None:
                return None
            capture = proof.memory.capture_bytes + proof.memory.save_bytes
            members += sum(cp.max_pending_chunks * sum(len(s.partitions) for s in physical.stages
                if s.stage_id in chunk_stages and set(s.occurrences) <= set(cp.occurrences))
                for cp in physical.chunk_policies.values())
            # Retirement has its own byte-admitted original custody window;
            # a full queue requests this same cut before releasing more W.
            # It does not retain a new full capture per pending-event slot.
            if any(cp.handoff_mode == 'memory_incremental' for cp in physical.chunk_policies.values()):
                from ..contracts.memory_retirement import retirement_window
                _, retirement_bytes = retirement_window(bounds=bounds, policies=physical.chunk_policies)
                capture += 8 * retirement_bytes
        # 32 fixed driver maps, work/owner tuples, metric/source counters and
        # bounded observation history. Per-node/edge values are scalar/ref
        # records; capture requests can coexist once for every logical member.
        scalar = 4096 * (32 + len(graph.nodes) + len(graph.edges) + len(physical.splits))
        registration = members * (65536 + 8192 * len(graph.nodes))
        # R4 keeps bounded disjoint frontier requests and their complete flat
        # origins/edge projections, plus the actual reply and immutable send.
        # Each input can be granted once per original work. The 09/16 v5
        # member proof includes every origin and demand edge, never a sample.
        # Other completion fields (source cursors, channel/state/sink roots)
        # stay in completion_bytes; R4 does not copy those unrelated members.
        r4 = 0
        if independent_run or any(node.kernel.kind == 'LimitOp' for node in graph.nodes):
            r4 = 8 * satisfaction_bytes
            if physical.chunk_policies:
                r4 += 4 * len(graph.edges) * satisfaction_bytes
            else:
                # 11 retains one closure per actual exchange consumer. A
                # producer's full v3 proof already contains that consumer's
                # local origin, typed work and complete directed edge table.
                # Charge those original consumers, not every graph edge times
                # every unrelated work's facts. The eight original driver /
                # reply / validation copies above remain unchanged.
                owners = {occ: stage.stage_id for stage in physical.stages for occ in stage.occurrences}
                edges = {edge.edge_id: edge for edge in graph.edges}
                for spec in physical.exchanges:
                    edge = edges[spec.edge_id]
                    producer, consumer = owners[edge.producer], owners[edge.consumer]
                    if producer != consumer and stage_satisfactions.get(consumer):
                        r4 += 4 * len(spec.consumer_partitions) * stage_satisfactions.get(producer, 0)
        independent_parks = 0
        if physical.operator_checkpoint is not None and any(
                edge.mode == 'durable_incremental' for edge in physical.exchanges):
            from ..contracts.operator_park import operator_work_park_bound
            stage_parks = {}
            for stage in physical.stages:
                proof = operator_work_park_bound(units=len(stage.occurrences))
                if proof is None:
                    return None
                # The existing serial O lane owns decode/verification. Only
                # immutable receipt values survive here; keep old and new
                # values during replacement without duplicating that O peak.
                stage_parks[stage.stage_id] = (2 * min(stage.replica_target, len(stage.partitions))
                                               * proof.decoded_resident_bytes)
            # Only the current original memory cohort is occupied. All its
            # receipts retire before another durable cohort starts.
            independent_parks = max((sum(stage_parks[sid] for sid in group)
                for group in physical.residency.simultaneous_groups), default=0)
        # One fixed SHA owner and one completed work ID per sealed member;
        # Six 512-byte string/container slots include replacement, iteration,
        # and one current quiet completion generation per occupied Worker.
        independent_ids = members * 6 * 512 if physical.operator_checkpoint is not None else 0
        # The run-close format never creates a common capture request for
        # every work containing all peer works. Its fixed dispatch/restore/
        # handler owners remain, alongside the directed close proof above.
        # Earlier sealed formats retain their exact original bound.
        work_copies = 16 if independent_run else 16 + 2 * members
        if independent_control_proof:
            # Every independent WorkCompletion enters on its prepaid completion
            # hold. adopt_completion keeps that same hold until the pending DTO
            # is dropped; retained_bytes explicitly excludes the adopted DTO.
            # Its separately retained routing/satisfaction/maps remain charged
            # above. Earlier sealed proofs keep their duplicate reservation.
            completion_bytes = 0
        result = (independent_ids + independent_parks + r4 + 4 * fixed + scalar + registration + work_copies * work_bytes
                  + completion_bytes + capture + 2 * SMALL_REPLY_BYTES)
        return result if 0 <= result < 2**63 else None
    except DataflowError as error:
        if error.code in ('BUDGET_EXCEEDED', 'UNSUPPORTED_CAPABILITY', 'RESOURCE_INFEASIBLE'):
            return None
        raise


_RETAINED_FIELDS = (
    '_works', '_completed_frontier_coordinates', '_phase_work_assignments',
    '_chunk_domains', '_chunk_gc_cursor', '_chunk_metric_origins', '_restored_chunk_metric_rows',
    '_restored_window_frontiers', '_unavailable_node_metric_bases',
    '_work_satisfactions', '_restored_input_demands', '_whole_registrations', '_demand_frontier_requests', '_terminal_frontier_requests', '_restore_indexes', '_work_restore_refs', '_operator_restore_owners', '_operator_completed_work', '_started_works', '_pending_completions', '_last_released_work',
    '_lease_by_operation', '_worker_renewals', '_whole_pending', '_terminal_stop_progress', '_terminal_stop_sources', '_terminal_satisfaction',
    '_contributions', '_node_metrics', '_observation_labels', '_graph_finished',
    '_observed_workers', '_current_worker_observations', '_last_checkpoint_outputs',
    '_checkpoint_finite_wait', '_checkpoint_wait_sequence', '_checkpoint_pressure_sequences',
    '_completed_stages', '_source_done', '_idle', '_done', '_operator_parks', '_operator_finishing',
    '_publication_ack_summaries', '_publication_frontiers', '_capture_progress_frontiers', '_source_windows',
)


def _reply_workspace(kind):
    from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS
    from demiflow.execution.contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
    return SMALL_REPLY_BYTES if kind in JOURNAL_EVENT_KINDS | EXECUTION_SHARE_EVENTS else 0


class DriverControlResidency:
    def __init__(self, execution, budget):
        self.execution, self.budget = execution, budget
        self.action_id = execution._action.action_id
        self._serial = 0
        self._frames, self._events, self._raw, self._auxiliary = {}, {}, {}, {}
        self._completion_reservations = {}
        self._completion_events = {}
        from threading import RLock
        self._completion_lock = RLock()
        self._prepaid_returns = {}
        # id keys alone cannot own received values: a discarded event's id may
        # be reused before cleanup and overwrite an otherwise still live hold.
        self._received_values = {}
        self._frame_consumers, self._event_frames = {}, {}
        self._finished_frames = set()
        # The immutable sealed graph already has its original plan owner.
        # Only this execution's additional mutable control containers live here.
        self._base = 4096
        self._retained = self.acquire(self._base + self.retained_bytes(), lane='control')
        if self._retained is None:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original control reservation cannot retain its sealed graph')

    def acquire(self, size, *, lane='ingress'):
        self._serial += 1
        return self.budget.acquire(('driver', self.action_id, self._serial), size, lane=lane)

    def retained_bytes(self):
        values = tuple(
            {key: {name: value for name, value in item.items() if name != 'completion'}
             if key in self._completion_reservations and self._completion_reservations[key]['adopted']
             else item for key, item in self.execution._pending_completions.items()}
            if field == '_pending_completions' else getattr(self.execution, field)
            for field in _RETAINED_FIELDS if field != '_chunk_gc_cursor')
        completions = tuple((key, item['work'], item['owner'], item['epoch'],
                             item['encoded'], item['peak'], item.get('retained_peak'), item['adopted'])
                            for key, item in self._completion_reservations.items())
        cursor = self.execution._chunk_gc_cursor
        cursor_shell, cursor_fields = 0, None
        if cursor is not None:
            from sys import getsizeof
            from demiflow.execution.storage.gc import ChunkGCCursor
            if type(cursor) is not ChunkGCCursor:
                raise DataflowError('INVALID_CONTRACT', 'Chunk GC must return its original closed cursor')
            # This local storage DTO is not a wire DTO. Count its exact shell
            # and backing field allocation without broadening the wire walker
            # to arbitrary dataclasses or calling an unknown object's methods.
            cursor_shell = getsizeof(cursor)
            cursor_fields = object.__getattribute__(cursor, '__dict__')
        rounds = tuple(getattr(self.execution, field, None) for field in (
            '_capture_round', '_storage_pause_round', '_last_storage_pause'))
        if cursor_shell >= self.budget.capacity_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Chunk GC cursor exceeds original control room')
        return cursor_shell + owned_control_memory(
            (values, cursor_fields, completions, tuple(value.control_state() for value in rounds if value is not None)),
            maximum=self.budget.capacity_bytes - cursor_shell, unique=True)

    def _completion_proof(self, work, *, graph, physical, stage):
        if work.chunk is not None:
            from ..worker.checkpoint_budget import chunk_completion_bound
            proof = chunk_completion_bound(graph, physical, stage=stage)
        else:
            from ..compiler_support.capabilities import whole_completion_bound
            proof = whole_completion_bound(graph, physical, stage=stage, work=work)
        if proof is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Whole completion has no full original format proof')
        if proof.encoded_bytes > min(physical.bounds.max_control_bytes, physical.bounds.max_state_bytes):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Whole completion exceeds its original encoded bounds')
        return proof

    def reserve_cohort_completions(self, works, *, graph, physical, stages):
        """Reserve existing work peaks before any member can be dispatched."""
        new = []
        for work in works:
            original = self._completion_reservations.get(work.work_id)
            if original is not None:
                if original['work'] != work:
                    raise DataflowError('FENCED', 'Completion cohort changed its original work')
                continue
            proof = self._completion_proof(work, graph=graph, physical=physical, stage=stages[work.stage_id])
            new.append((work, proof))
        if not new:
            return True
        holds = self.budget.acquire_completions(tuple(
            (('whole-completion', self.action_id, work.work_id), proof.peak_bytes) for work, proof in new))
        if holds is None:
            return False
        try:
            # Include the future physical birth without binding one early.
            # 07 still selects the actual allocation and epoch at dispatch.
            self.reserve_retained(tuple((work.work_id, work, ('x' * 256, 'x' * 256),
                proof.encoded_bytes, proof.peak_bytes,
                min(proof.peak_bytes, proof.decoded_resident_bytes + 2 * SMALL_REPLY_BYTES))
                for work, proof in new), copies=2)
        except BaseException:
            for hold in holds:
                hold.release()
            raise
        for (work, proof), hold in zip(new, holds):
            self._completion_reservations[work.work_id] = dict(work=work, owner=None, epoch=None,
                encoded=proof.encoded_bytes, peak=proof.peak_bytes,
                retained_peak=min(proof.peak_bytes, proof.decoded_resident_bytes + 2 * SMALL_REPLY_BYTES),
                hold=hold, adopted=False, cohort=True)
        return True

    def reserve_completion(self, work, lease, *, graph, physical, stage):
        """Before dispatch, hold the full same-plan completion peak."""
        original = self._completion_reservations.get(work.work_id)
        birth = lease.allocation_id, lease.boot_id
        if original is not None and original.get('cohort'):
            if original['work'] != work or original['owner'] not in (None, birth):
                raise DataflowError('FENCED', 'Whole completion changed its original work or birth')
            original['owner'] = birth
            return
        proof = self._completion_proof(work, graph=graph, physical=physical, stage=stage)
        if original is not None:
            if (original['work'], original['owner'], original['encoded'], original['peak']) != (
                    work, birth, proof.encoded_bytes, proof.peak_bytes):
                raise DataflowError('FENCED', 'Whole completion reservation changed its original work or birth')
            return
        # Use the actual completion lane checked by the sealed-plan proof.
        # A large total C does not authorize borrowing another lane, O/S/H,
        # or an independent replacement budget for this original work.
        hold = self.budget.acquire(('whole-completion', self.action_id, work.work_id),
                                   proof.peak_bytes, lane='completion')
        if hold is None:
            raise DataflowError('CAPACITY_PENDING', 'Whole completion awaits original control room', retryable=True)
        try:
            self.reserve_retained((work.work_id, work, birth, proof.encoded_bytes, proof.peak_bytes,
                min(proof.peak_bytes, proof.decoded_resident_bytes + 2 * SMALL_REPLY_BYTES)), copies=2)
        except BaseException:
            hold.release()  # No work has been dispatched and no reply can exist.
            raise
        self._completion_reservations[work.work_id] = dict(work=work, owner=birth, epoch=None,
            encoded=proof.encoded_bytes, peak=proof.peak_bytes,
            retained_peak=min(proof.peak_bytes, proof.decoded_resident_bytes + 2 * SMALL_REPLY_BYTES),
            hold=hold, adopted=False)

    def defer_completion(self, work_id):
        """An unstarted retry keeps cohort room, without claiming a birth."""
        item = self._completion_reservations[work_id]
        if item['epoch'] is not None or item['adopted']:
            raise DataflowError('FENCED', 'Started completion cannot become an unbound reservation')
        if item.get('cohort'):
            item['owner'] = None
        else:
            self.retire_completion(work_id)

    def bind_completion(self, work, *, owner):
        """Bind the original dispatch epoch without replacing its reserved hold."""
        item = self._completion_reservations[work.work_id]
        if item['work'] != work or item['owner'] != owner[:2] or item['epoch'] not in (None, owner[2]):
            raise DataflowError('FENCED', 'Completion reservation belongs to another original dispatch')
        item['epoch'] = owner[2]

    def check_completion(self, work, *, owner, encoded_bytes):
        """Validate identity/encoded size before reading on the prepaid peak."""
        item = self._completion_reservations.get(work.work_id)
        if (item is None or item['owner'] is None
                or (item['work'], (*item['owner'], item['epoch'])) != (work, owner)):
            raise DataflowError('FENCED', 'Completion lacks its original dispatch reservation')
        if encoded_bytes > item['encoded']:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion exceeds its original whole format proof')

    def adopt_completion(self, work_id):
        """The same hold now covers the original pending completion DTO."""
        self._completion_reservations[work_id]['adopted'] = True

    def retire_completion(self, work_id):
        """Return its original hold only after the pending DTO has been dropped."""
        with self._completion_lock:
            if (work_id in self.execution._pending_completions or work_id in self._completion_events
                    or any(loan.item['work'].work_id == work_id for loan in self._prepaid_returns.values())):
                raise DataflowError('UNKNOWN_EFFECT', 'Pending completion still owns its original memory')
            item = self._completion_reservations.get(work_id)
            if item is not None:
                item['hold'].release()
                del self._completion_reservations[work_id]

    def retire_confirmed_whole_completion(self, work_id, *, completion_ref):
        """Drop a released, ACKed DTO when no original receive/return owns it."""
        with self._completion_lock:
            item = self.execution._pending_completions.get(work_id)
            if (item is None or item['completion'].chunk is not None
                    or item['ref'] != completion_ref
                    or not all(item[name] for name in ('committed', 'accepted', 'released', 'hold_released'))):
                return False
            if (work_id in self._completion_events
                    or any(loan.item['work'].work_id == work_id for loan in self._prepaid_returns.values())):
                return False
            # The caller has ended the original capture/publication round.
            # Drop the last pending DTO before returning its prepaid memory.
            del self.execution._pending_completions[work_id]
            del item
            self.retire_completion(work_id)
            return True

    def frame_admission(self, endpoint):
        return _FrameAdmission(self, endpoint)

    def admit_event(self, event):
        """Thread mailbox calls before transferring its immutable DTO."""
        key = id(event)
        if key in self._events:
            return True
        returned = self._borrow_return_event(event)
        if returned is not None:
            return returned
        borrowed = self._borrow_completion_event(event)
        if borrowed is not None:
            return borrowed
        # The thread carrier transfers this already frozen DTO by reference.
        # Charge its actual retained graph once, including the bounded identity
        # walk, then keep the original four independent processing-copy bounds.
        # Treating this same existing DTO as another fully expanded copy would
        # double-count aliases and reject otherwise admitted snapshots.
        retained = owned_control_memory(event, maximum=self.budget.capacity_bytes, unique=True)
        size = (retained + 4 * owned_control_memory(event, maximum=self.budget.capacity_bytes)
                + _reply_workspace(event.kind))
        lane = 'completion' if control_completion(event.kind, event.payload) else 'ingress'
        hold = self.acquire(size, lane=lane)
        if hold is None:
            return False
        self._events[key] = hold
        self._received_values[id(hold)] = event
        self._route_event(hold, event.kind, event.payload)
        return True

    def _borrow_completion_event(self, event):
        """Use one work's prepaid peak for its original completion receipt.

        Thread handoff allocates no decoded copy. Socket decoding keeps its
        separate ingress owner until finish_event. Neither path demands a
        second completion grant while the original lane is fully prepaid.
        """
        with self._completion_lock:
            return self._borrow_completion_event_locked(event)

    def _borrow_completion_event_locked(self, event):
        if event.kind != 'work_finished':
            return None
        item = self._completion_reservations.get(event.work_id)
        if item is None:
            return None
        if (item['owner'] is None
                or (event.allocation_id, event.boot_id, event.assignment_epoch) != (*item['owner'], item['epoch'])):
            raise DataflowError('FENCED', 'Completion receipt changed its prepaid original work owner')
        existing = self._completion_events.get(event.work_id)
        if existing is not None:
            return existing is event
        if any(loan.item is item for loan in self._prepaid_returns.values()):
            return False
        size = 5 * owned_control_memory(event, maximum=item['peak'])
        pending = self.execution._pending_completions.get(event.work_id)
        if pending is not None:
            size += owned_control_memory(pending['completion'], maximum=item['peak'])
        if size > item['peak']:
            raise DataflowError('BUDGET_EXCEEDED', 'Completion receipt exceeds its prepaid processing peak')
        if size > item['hold'].size and not item['hold'].grow(size - item['hold'].size):
            return False  # The original carrier retains this repeated receipt.
        self._completion_events[event.work_id] = event
        return True

    def _borrow_return_event(self, event):
        """Admit required cleanup before materializing on the original peak."""
        if not control_completion(event.kind, event.payload):
            return None
        with self._completion_lock:
            item = self._completion_reservations.get(event.work_id)
            if item is None:
                return None
            if (item['owner'] is None
                    or (event.allocation_id, event.boot_id, event.assignment_epoch) != (*item['owner'], item['epoch'])):
                raise DataflowError('FENCED', 'Return changed its prepaid original work owner')
            if id(event) in self._prepaid_returns:
                return True
            from .prepaid_return import PrepaidReturn, return_room
            size = 5 * owned_control_memory(event, maximum=item['peak']) + _reply_workspace(event.kind) + 8192
            if size > item['peak']:
                raise DataflowError('BUDGET_EXCEEDED', 'Return exceeds its original completion peak')
            if size > return_room(self, item):
                return False
            self._prepaid_returns[id(event)] = PrepaidReturn(self, event, item, size)
            return True

    def event_from_frame(self, frame, event):
        hold = self._frames.pop(id(frame), None)
        if hold is None:
            if not self.admit_event(event):
                raise DataflowError('BUDGET_EXCEEDED', 'Original event has no retained control room')
        else:
            self.accept_decoded_event(event, hold)
        return event

    def accept_decoded_event(self, event, hold):
        """Adopt the carrier's admitted decode hold after its actual DTO exists."""
        self._events[id(event)] = hold
        self._received_values[id(hold)] = event
        # Socket and native/Ray decoders share this same handoff. A one-way
        # event has no journal reply to construct; every admitted parse/DTO/
        # handler copy remains charged, without an unused reply workspace.
        if not _reply_workspace(event.kind):
            hold.shrink_to(hold.size - SMALL_REPLY_BYTES)
        self._route_event(hold, event.kind, event.payload)

    def _route_event(self, hold, kind, payload):
        if not control_completion(kind, payload):
            return False
        lane = 'completion'
        try:
            return self.budget.transfer(hold, lane=lane, size=hold.size)
        except DataflowError as error:
            if error.code != 'BUDGET_EXCEEDED':
                raise
            return False  # Original received owner stays until explicit reply/cleanup.

    def discard_event(self, event):
        """Drop only a consumed/refused receive copy, never an effect/exit fact."""
        loan = self._prepaid_returns.get(id(event))
        if loan is not None and not loan.claimed:
            loan.release()
        hold = self._events.get(id(event))
        if hold is not None:
            hold.release()
            del self._events[id(event)]
            self._received_values.pop(id(hold), None)
        if self._completion_events.get(event.work_id) is event:
            del self._completion_events[event.work_id]

    def finish_frame(self, frame):
        key = id(frame)
        if key in self._frame_consumers:
            self._finished_frames.add(key)
            self._finish_shared_frame(key)
            return
        hold = self._frames.get(id(frame))
        if hold is not None:
            hold.release()
            del self._frames[id(frame)]
            self._received_values.pop(id(hold), None)

    def prepare_frame_events(self, frame, items):
        """Retain final ACK reconstructions inside their original reply owner.

        These closed one-way receipts do not each require another RPC reply
        workspace. The received frame, frozen events, handler copies and local
        consumer indexes nevertheless coexist until their actual consumers end.
        Prove that space before constructing any of the event DTOs.
        """
        key = id(frame)
        hold = self._frames.get(key)
        if hold is None or key in self._frame_consumers:
            raise DataflowError('FENCED', 'Final acknowledgements need their original reply owner')
        maximum = self.budget.capacity_bytes
        required = (owned_control_memory(frame, maximum=maximum)
                    + 3 * owned_control_memory(items, maximum=maximum)
                    + 4096 + 1024 * len(items))
        if required > hold.size and not hold.grow(required - hold.size):
            raise DataflowError('BUDGET_EXCEEDED', 'Final acknowledgements exceed original reply workspace')
        self._frame_consumers[key] = {}

    def event_from_shared_frame(self, frame, event):
        """Borrow an admitted final-reply copy; retain its exact DTO identity."""
        key = id(frame)
        consumers = self._frame_consumers.get(key)
        if consumers is None or key in self._finished_frames or id(event) in self._event_frames:
            raise DataflowError('FENCED', 'Final acknowledgement lost its original reply consumer')
        consumers[id(event)] = event
        self._event_frames[id(event)] = key

    def _finish_shared_frame(self, key):
        if key not in self._finished_frames or self._frame_consumers[key]:
            return
        hold = self._frames[key]
        # Do not discard any ownership evidence if settlement refuses growth.
        self.budget.settle(self._retained, hold, size=self._base + self.retained_bytes())
        del self._frames[key], self._frame_consumers[key]
        self._finished_frames.remove(key)
        self._received_values.pop(id(hold), None)

    def claim_event(self, event, *, size, lane, coexisting=()):
        returned = self._borrow_return_event(event)
        if returned is False:
            return False
        if returned is True:
            loan = self._prepaid_returns[id(event)]
            if lane != 'completion' or loan.claimed:
                raise DataflowError('FENCED', 'Return changed its original processing owner')
            if size > loan.size and not loan.grow(size - loan.size):
                return False
            if size < loan.size:
                loan.shrink_to(size)
            # Journal submit transfers ownership and the driver does not call
            # finish_event afterwards. Parsing has returned; this same DTO is
            # now covered by the original completion suballocation through
            # the handler and reply. Retire only its separate receive peak.
            received = self._events.get(id(event))
            if received is not None:
                received.release()
                del self._events[id(event)]
                self._received_values.pop(id(received), None)
            loan.claimed = True
            return loan
        hold = self._events.get(id(event))
        if hold is None:
            return None
        # All carrier parsing has returned before the original service takes
        # this DTO. Its closed request/handler/reply demand replaces that
        # completed peak; neither the received DTO nor its future ACK is freed.
        if size < hold.size:
            hold.shrink_to(size)
        # A permanently oversized object is an explicit budget error. Only
        # temporary occupancy leaves the original received request deferred.
        if not self.budget.transfer(hold, lane=lane, size=size,
                                    coexisting=(self._retained, *coexisting)):
            return False
        del self._events[id(event)]
        self._received_values.pop(id(hold), None)
        return hold

    def prepare_event(self, event):
        """Admit the current FIFO handler before it can retain new metadata.

        Later ordinary frames stay with ingress. They cannot take the space
        this handler needs to transfer its already admitted input into state.
        Actual returns retain their separate completion room.
        """
        returned = self._borrow_return_event(event)
        if returned is not None:
            return returned
        borrowed = self._borrow_completion_event(event)
        if borrowed is not None:
            return borrowed
        hold = self._events.get(id(event))
        if hold is None:
            return True  # Final ACKs borrow their still-live original frame.
        lane = 'completion' if control_completion(event.kind, event.payload) else 'control'
        from demiflow.execution.contracts.control_memory import json_memory
        # The transport's JSON/frame temporaries are gone. The handler retains
        # one original event, while payload thaw/validation/encoding/state can
        # coexist. Identity fields are not cloned with each payload copy.
        # Referenced artifact/SQL decode is separately admitted by ControlDecode.
        size = (owned_control_memory(event, maximum=self.budget.capacity_bytes)
                + 4 * json_memory(event.payload, maximum=self.budget.capacity_bytes)
                + 8192 + _reply_workspace(event.kind))
        if size < hold.size:
            hold.shrink_to(size)
        return self.budget.transfer(hold, lane=lane, size=size, coexisting=(self._retained,))

    def reserve_retained(self, value, *, copies=1):
        """Before creating new dispatch/restore maps, keep their actual shape."""
        size = copies * owned_control_memory(value, maximum=self.budget.capacity_bytes)
        if not self._retained.grow(size):
            raise DataflowError('BUDGET_EXCEEDED', 'Driver metadata cannot fit its original control owner')

    def defer_event(self, event):
        """Keep the original received DTO after its handler has fully unwound.

        A retry holds no thawed payload or handler copies. Retaining that old
        peak can prevent the same socket from reading the ACK which releases
        the original data. The next prepare_event must reacquire its complete
        processing peak before any retry; this never acknowledges the input.
        """
        hold = self._events.get(id(event))
        if hold is None:
            return  # Final receipts still borrow their original shared frame.
        retained = owned_control_memory(event, maximum=self.budget.capacity_bytes, unique=True)
        if retained < hold.size:
            hold.shrink_to(retained)

    def retained_port(self):
        from demiflow.execution.journal.control_decode import ControlDecode
        return ControlDecode(self._retained)

    def event_port(self, event):
        """Current original input pays additional control-artifact materialization."""
        from demiflow.execution.journal.control_decode import ControlDecode
        loan = self._prepaid_returns.get(id(event))
        if loan is not None:
            return ControlDecode(loan)
        hold = self._events.get(id(event))
        if hold is None and self._completion_events.get(event.work_id) is event:
            # WorkCompletion decoding itself uses its prepaid peak. Original
            # channel/frontier metadata read afterward belongs to driver C;
            # retain its actual additional workspace in that same account.
            return self.retained_port()
        if hold is None:
            raise DataflowError('FENCED', 'Control artifact has no original received event owner')
        return ControlDecode(hold)

    def finish_control_step(self):
        """Keep actual metadata after all original control callbacks returned.

        Retry-only capture turns also reserve temporaries. They cannot keep
        accumulating those finished copies while waiting for the next event.
        Transport, endpoint, completion and service holds remain independent.
        """
        if self.execution is None or self._retained.released:
            return
        size = self._base + self.retained_bytes()
        if size > self._retained.size and not self._retained.grow(size - self._retained.size):
            raise DataflowError('BUDGET_EXCEEDED', 'Control step cannot retain its original metadata')
        if size < self._retained.size:
            self._retained.shrink_to(size)
        with self._completion_lock:
            for key, item in self._completion_reservations.items():
                pending = self.execution._pending_completions.get(key)
                if (item['work'].chunk is None or not item['adopted']
                        or pending is None or not pending['released']
                        or key in self._completion_events
                        or any(loan.item is item for loan in self._prepaid_returns.values())):
                    continue
                # The original work has actually exited and its completion
                # decode/return consumers have returned. Keep the declared
                # whole DTO bound plus return room on the same hold. Ended
                # parse copies must not occupy the next W member's peak.
                if item['hold'].size > item['retained_peak']:
                    item['hold'].shrink_to(item['retained_peak'])

    def finish_event(self, event):
        loan = self._prepaid_returns.get(id(event))
        if loan is not None and not loan.claimed:
            loan.release()
        frame_key = self._event_frames.get(id(event))
        if frame_key is not None:
            del self._frame_consumers[frame_key][id(event)], self._event_frames[id(event)]
            self._finish_shared_frame(frame_key)
            return
        hold = self._events.get(id(event))
        if hold is not None:
            size = self._base + self.retained_bytes()
            self.budget.settle(self._retained, hold, size=size)
            del self._events[id(event)]
            self._received_values.pop(id(hold), None)
        if self._completion_events.get(event.work_id) is event:
            # Thread receipts have no ingress hold to settle. The adopted
            # completion stays under the same original work reservation.
            size = self._base + self.retained_bytes()
            if size > self._retained.size and not self._retained.grow(size - self._retained.size):
                raise DataflowError('BUDGET_EXCEEDED', 'Completion handoff cannot retain original driver metadata')
            if size < self._retained.size:
                self._retained.shrink_to(size)
            del self._completion_events[event.work_id]

    def close(self):
        """Called after the original queues/readers are dropped, not cancellation."""
        if self.execution is None:
            return
        with self._completion_lock:
            if any(loan.claimed for loan in self._prepaid_returns.values()):
                raise DataflowError('UNKNOWN_EFFECT', 'Original return processor still owns completion memory')
            for loan in tuple(self._prepaid_returns.values()):
                loan.release()
        self.execution._polled_events.clear()
        for field in _RETAINED_FIELDS:
            if field in ('_publication_frontiers', '_capture_progress_frontiers', '_chunk_gc_cursor',
                         '_observation_labels', '_terminal_satisfaction'):
                setattr(self.execution, field, None)
            else:
                getattr(self.execution, field).clear()
        # Actual I/O and final metadata delivery were proved by the caller.
        # Drop the local orchestration copies before releasing their charge.
        for field in ('_capture_round', '_storage_pause_round', '_last_storage_pause'):
            setattr(self.execution, field, None)
        self._received_values.clear()
        self._completion_events.clear()
        self._frame_consumers.clear()
        self._event_frames.clear()
        self._finished_frames.clear()
        errors = []
        for values in (self._events, self._frames, self._raw, self._auxiliary):
            for key, hold in tuple(values.items()):
                try:
                    hold.release()
                except BaseException as exc:
                    errors.append(exc)
                else:
                    del values[key]
        for work_id in tuple(self._completion_reservations):
            try:
                self.retire_completion(work_id)
            except BaseException as exc:
                errors.append(exc)
        if not self._retained.released:
            try:
                self._retained.release()
            except BaseException as exc:
                errors.append(exc)
        if errors:
            from .dataflow import _retain_cleanup_error
            failure, *additional = errors
            for exc in additional:
                failure = _retain_cleanup_error(failure, exc, 'Control owner release also failed: ')
            raise failure
        self.execution = None


class _FrameAdmission:
    def __init__(self, owner, endpoint):
        self.owner, self.endpoint = owner, endpoint
        self._host_holds = []

    def acquire(self, raw):
        size = control_frame_memory(raw) * 3 + SMALL_REPLY_BYTES
        original = self.owner._raw.get(id(self.endpoint))
        if original is not None and original.size + size > self.owner.budget.capacities['ingress']:
            # This reader cannot drop its own raw input before decoding it.
            # Other owners may drain; these two simultaneous copies cannot.
            raise DataflowError('BUDGET_EXCEEDED', 'Control frame and original raw input exceed their resident lane')
        return self.owner.acquire(size)

    def admit_owned_reply(self, value):
        # Thread Future transfers an existing immutable platform result. It
        # performs no deserialize/allocation; reserve before any driver copies.
        previous = self.owner._frames.get(id(value))
        if previous is not None:
            if previous.released or self.owner._received_values.get(id(previous)) is not value:
                raise DataflowError('FENCED', 'Repeated control reply lost its original received owner')
            return  # Cleanup can retry the same completed Future after failure.
        size = 5 * owned_control_memory(value, maximum=self.owner.budget.capacity_bytes) + SMALL_REPLY_BYTES
        # A host reply is an incoming carrier frame, like a decoded process
        # reply. WorkCompletion peaks may all remain held during cleanup;
        # receiving its real final ACK must not need a second such peak.
        # Its ACK consumers share this original ingress hold below.
        hold = self.owner.acquire(size)
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original control reply has no receive room')
        self.accept(value, hold)

    def accept(self, value, hold):
        self.owner._frames[id(value)] = hold
        self.owner._received_values[id(hold)] = value
        if type(value) is dict and value.get('type') == 'worker_event':
            event = value.get('event')
            if type(event) is dict:
                self.owner._route_event(hold, event.get('kind'), event.get('payload'))

    def more_frames(self):
        # Hand one deferred ordinary frame back to the original driver deque
        # before decoding more. Later polls may still receive actual returns;
        # every retained frame keeps its original finite receive hold.
        return not any(hold.lane == 'ingress' for values in
                       (self.owner._frames, self.owner._events) for hold in values.values())

    def before_read(self, current, additional):
        """Reserve actual raw/read-ahead growth before recv/bytearray growth."""
        size = 4096 + 3 * (current + additional)
        key = id(self.endpoint)
        old = self.owner._raw.get(key)
        if old is None:
            hold = self.owner.acquire(size)
            if hold is None:
                return False
            self.owner._raw[key] = hold
            self.owner._received_values[id(hold)] = self.endpoint
        elif size > old.size and not old.grow(size - old.size):
            return False
        return True

    def read_room(self, current, requested):
        """Bound a reversible socket read by the original lane's actual room."""
        old = self.owner._raw.get(id(self.endpoint))
        capacity = self.owner.budget.available('ingress') + (0 if old is None else old.size)
        room = (capacity - 4096) // 3 - current
        if room <= 0 and self.owner.budget.usage()['ingress'] == (0 if old is None else old.size):
            raise DataflowError('BUDGET_EXCEEDED', 'Original raw control frame cannot fit its resident lane')
        return max(0, min(requested, room))

    def reserve_pull(self, maximum):
        """Before an irreversible Native/Ray read, retain its bounded raw result."""
        return self.before_read(0, maximum)

    def decode_host(self, raw, decode):
        hold = self.acquire(raw)
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original host reply has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        self._host_holds.append(hold)
        return decode(raw)

    def decode_frame(self, raw, decode):
        hold = self.acquire(raw)
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Original worker reply has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        value = decode(raw)
        self.accept(value, hold)
        del self.owner._auxiliary[id(hold)]
        return value

    def decode_event(self, raw, decode, *, defer=False):
        hold = self.acquire(raw)
        if hold is None:
            if defer:
                return None  # The carrier retains its original raw frame.
            raise DataflowError('BUDGET_EXCEEDED', 'Original worker event has no decode room')
        self.owner._auxiliary[id(hold)] = hold
        event = decode(raw)
        self.owner.accept_decoded_event(event, hold)
        del self.owner._auxiliary[id(hold)]
        return event

    def drained(self, retained):
        # The socket owner calls only after recv/slice temporaries are gone,
        # supplying actual bytearray allocation size (not just its length).
        # Preserve up to three raw-copy allowances. Capacity growth itself
        # fits the earlier recv/reallocation peak, but another slice/scan must
        # first re-admit three copies of the actual current allocation.
        if retained:
            hold = self.owner._raw.get(id(self.endpoint))
            if hold is not None:
                hold.shrink_to(min(hold.size, 4096 + 3 * retained))
        else:
            from .dataflow import _retain_cleanup_error
            pending, failure = [], None
            for hold in self._host_holds:
                try:
                    hold.release()
                except BaseException as exc:
                    pending.append(hold)
                    failure = _retain_cleanup_error(failure, exc)
                else:
                    self.owner._auxiliary.pop(id(hold), None)
            self._host_holds = pending
            hold = self.owner._raw.get(id(self.endpoint))
            if hold is not None:
                try:
                    hold.release()
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
                else:
                    del self.owner._raw[id(self.endpoint)]
                    self.owner._received_values.pop(id(hold), None)
            if failure is not None:
                raise failure


def diagnostic_shapes_proven(execution):
    """Consume existing owner facts before constructing an optional exporter.

    The current proven path consists of pure kernels and source grammars with
    a closed cursor shape. Domain journals, arbitrary state, managed jobs and
    opaque native cursors need their owners' additional proofs; they cannot be
    enabled by observing a temporarily empty queue or a small sample response.
    """
    graph, physical = execution._graph, execution._physical
    if graph.jobs or physical.jobs:
        return False
    if any(node.kernel.effect != 'pure' or (
            node.kind not in {'source', 'terminal'} and node.kernel.state != 'none')
            for node in graph.nodes):
        return False
    from demiflow.execution.sources.chunk_metadata import source_control_memory_bound
    sources = {source.source_id: source for source in physical.sources}
    for split in physical.splits:
        source = sources.get(split.source_id)
        if source is None or source_control_memory_bound(source, split, bounds=execution._bounds) is None:
            return False
    return bool(sources)
