"""DataflowExecution: the sole driver of one native v3 action.

Lane E (E001-E008). ``execute_action`` is the only entry for Local and Ray Core;
it wires compile -> snapshot -> admission -> seal -> resource -> runtime ->
terminal -> cleanup into one closed loop over a single RunAction/RunJournal.
The driver owns the lifecycle prepare -> start -> pump -> finish/cancel -> close;
workers never open the journal and no second physical ledger is created. All
queues, leases and resident reservations are bounded, and physical capacity is
released only on confirmed exit evidence.
"""
from __future__ import annotations

import hashlib
import time
from collections import deque
from contextlib import contextmanager
import json
from typing import TYPE_CHECKING

from ..contracts.dataflow import (
    JOURNAL_EVENT_KINDS,
    ActionHandle, ActionRequest, ArtifactRef, Bounds, ControlReply, CutContribution,
    CutRequest, DriverServices, ExecutionStatus, PartitionWork, PhysicalDataflow, ReadyWork,
    RecoveryImage, RuntimePolicy, SealedExecution, TerminalResult, WorkerAssignment,
    WorkerEvent, WorkerLease,
)
from ..contracts.dataflow_errors import DataflowError
from ..contracts.dataflow_kinds import EXECUTION_SHARE_EVENTS
from ..contracts.operator_execution import business_wait_mode
from ..scheduler.placement import DataflowScheduler
from demiflow.execution.action_driver.services import make_driver_services
from demiflow.execution.outputs.terminals import open_terminal, TerminalSubscription
from ..checkpoint.coordinator import DataflowCheckpointCoordinator
from ..seal.plan import (
    seal_dataflow, stage_dataflow_programs, resolve_execution_constants,
)
from demiflow.execution.sources.snapshots import snapshot_source, plan_source_splits
from demiflow.execution.hosts.endpoints import make_host_endpoint, _startup_deadline, _startup_remaining
from ..exchange.dataflow_channels import close_channels
from ..exchange.deliveries import DeliveryExchange
from ...planning.dataflow_compile import lower_action
from ...planning.dataflow_place import compile_physical_dataflow
from ...planning.dataflow_policy import normalize_native_options
from ...resources.contracts import (
    RESOURCE_PROTOCOL_VERSION, MutationContext, ReleaseSpec, ResourceScope,
)

if TYPE_CHECKING:
    from demiflow.execution.pipeline.run_context import RunAction
    from ...resources.manager import ResourceManager


def _retain_cleanup_error(primary, failure, label="Execution cleanup also failed: "):
    """Retain the first failure while independent owners finish cleanup."""
    if primary is None:
        return failure
    if failure is not primary:
        try:
            primary.add_note(label + str(failure))
            for note in getattr(failure, '__notes__', ()):
                primary.add_note(note)
        except BaseException:
            pass
    return primary


def _physical_slots_cover(slots, partitions):
    """Check simultaneous routes against distinct original idle physical slots.

    A composition can serve several stage templates, but one logical work at
    a time. Matching only tests readiness; 07 still owns placement and grants.
    """
    if len(partitions) > len(slots):
        return False
    assigned = {}
    for part in sorted(partitions):
        pending, parents, visited = deque((part,)), {}, {part}
        found = None
        while pending and found is None:
            candidate = pending.popleft()
            for slot, members in enumerate(slots):
                if slot in parents or candidate not in members:
                    continue
                parents[slot] = candidate
                occupant = assigned.get(slot)
                if occupant is None:
                    found = slot
                    break
                if occupant not in visited:
                    visited.add(occupant)
                    pending.append(occupant)
        if found is None:
            return False
        while True:
            candidate = parents[found]
            previous = next((slot for slot, value in assigned.items() if value == candidate), None)
            assigned[found] = candidate
            if previous is None:
                break
            found = previous
    return True


def _check_request_transport(graph, configuration):
    """Validate sealed references before source access; work authorization repeats it."""
    from ..contracts.request_shares import sealed_request_policy_set
    policies = configuration.request_bindings.policies if configuration is not None else {}
    for node in graph.nodes:
        for reference in sealed_request_policy_set(node):
            if reference not in policies:
                raise DataflowError('INVALID_CONTRACT', 'Unknown run request policy: ' + reference)
            # A declared route can have no quota. Its original policy/resource
            # closure still reaches the Worker; 10/15 authenticate the actual
            # sender and require permits only for declared limits.


def execute_action(request: ActionRequest, *, policy: RuntimePolicy, bounds: Bounds, after_prepare=None, check_declaration=None,
                   track_input_progress=False, observation_rows=0) -> ActionHandle:
    from demiflow.execution.executors.plan_capture import current_capture
    capture = current_capture()
    if capture is not None:
        capture.intercept(request, policy=policy, bounds=bounds)
    preparation_deadline = time.monotonic() + min(bounds.timeout_ms, policy.control_timeout_ms) / 1000
    from .confirmed import prepare_confirmed_execution
    confirmed = prepare_confirmed_execution(request, bounds=bounds, deadline=preparation_deadline,
        track_input_progress=track_input_progress, observation_rows=observation_rows)
    if confirmed is not None:
        try:
            if check_declaration is not None:
                check_declaration(confirmed._graph)
            if after_prepare is not None:
                after_prepare()
            confirmed.start()
            return open_terminal(request, execution=confirmed)
        except BaseException as failure:
            confirmed._failure = failure
            try:
                confirmed.close()
            except BaseException as cleanup:
                _retain_cleanup_error(failure, cleanup)
            raise
    from .services import admitted_worker_host
    host = admitted_worker_host(request)
    configuration = request.action.context.execution
    services = make_driver_services(request.action, policy=policy, bounds=bounds, deployment=host.control,
        exchange_shared_min_bytes=configuration.exchange_shared_min_bytes if configuration is not None else 1 << 20,
        deadline=preparation_deadline)
    execution = None
    try:
        execution = DataflowExecution(request, services=services,
            track_input_progress=track_input_progress, observation_rows=observation_rows)
        execution._preparation_deadline = preparation_deadline
        execution.prepare()
        if check_declaration is not None:
            check_declaration(execution._graph)
        if after_prepare is not None:
            after_prepare()
        execution.start()
        return open_terminal(request, execution=execution)
    except BaseException as failure:
        if execution is None:
            # Construction has not admitted workers or journal operations.
            # Both owners were already acquired by make_driver_services.
            for cleanup in (
                    lambda: services.journal_service.close(deadline_ms=bounds.timeout_ms),
                    services.store.close):
                try:
                    cleanup()
                except BaseException as additional:
                    _retain_cleanup_error(failure, additional)
        else:
            execution._failure = failure
            execution._state = 'failed'
            try:
                execution.close()
            except BaseException as cleanup:
                _retain_cleanup_error(failure, cleanup)
            try:
                from demiflow.data.stats import observe_execution_metadata
                from demiflow.execution.journal.run_telemetry import record_execution_metadata
                observe_execution_metadata(request.observe, record_execution_metadata(request, execution))
            except BaseException as observation:
                _retain_cleanup_error(failure, observation, 'Execution metadata also failed: ')
        raise


def run_graph_action(request, *, control_timeout_s):
    from dataclasses import replace
    from demiflow.data.stats import observe_execution_metadata
    from demiflow.execution.action_driver.services import resolve_action_runtime
    from demiflow.execution.journal.run_telemetry import record_execution_metadata
    from ...planning.dataflow_graph_adapter import graph_credit
    from ..seal.plan import validate_graph_replay
    policy, bounds = resolve_action_runtime(request)
    declaration = request.source.declaration
    if 'queue_depth' in declaration:
        depth = declaration['queue_depth']
        if type(depth) is not int or depth < 1:
            raise ValueError('graph queue_depth must be a positive integer')
        bounds = replace(bounds, max_pending_events=min(bounds.max_pending_events, depth))
    if 'cut_rows' in declaration:
        rows = declaration['cut_rows']
        if type(rows) is not int or rows < 1:
            raise ValueError('graph cut_rows must be a positive integer')
        policy = replace(policy, checkpoint_rows=min(policy.checkpoint_rows, rows))
    if type(control_timeout_s) not in (int, float) or control_timeout_s <= 0:
        raise ValueError('graph control timeout must be positive')
    policy = replace(policy, control_timeout_ms=min(policy.control_timeout_ms, int(control_timeout_s * 1000)))
    # Credit rejection precedes source snapshot/read, program construction and
    # worker provisioning. The same solver seals the actual exchange windows.
    credit = graph_credit(declaration, bounds=bounds)
    validate_graph_replay(request.action, declaration, credit)
    handle = execute_action(request, policy=policy, bounds=bounds)
    primary_failure = None
    try:
        result = handle.result()
        return handle.execution.graph_result(result)
    except BaseException as exc:
        primary_failure = exc
        raise
    finally:
        # Close drains final observations. A failure while projecting them
        # must not replace the business failure or prevent remaining cleanup.
        failure = primary_failure
        for label, cleanup in (
                ('Graph cleanup also failed: ', handle.close),
                ('Execution metadata also failed: ', lambda: observe_execution_metadata(
                    request.observe, record_execution_metadata(request, handle.execution)))):
            try:
                cleanup()
            except BaseException as exc:
                if failure is None:
                    failure = exc
                elif exc is not failure:
                    try:
                        failure.add_note(label + str(exc))
                    except BaseException:
                        pass
        if primary_failure is None and failure is not None:
            raise failure


class DataflowExecution:
    def __init__(self, request: ActionRequest, *, services: DriverServices,
                 track_input_progress=False, observation_rows=0) -> None:
        if not isinstance(request, ActionRequest):
            raise DataflowError("INVALID_CONTRACT", "execution requires an ActionRequest")
        if services is None:
            raise DataflowError("INVALID_CONTRACT", "execution requires DriverServices")
        if (type(track_input_progress) is not bool or type(observation_rows) is not int
                or observation_rows < 0 or observation_rows >= 2**63):
            raise DataflowError('INVALID_CONTRACT', 'Stream observation configuration must be finite')
        self._track_input_progress = track_input_progress
        self._observation_rows = observation_rows
        self._cleanup_registered = False
        self._chunk_gc_cursor = None
        self._request = request
        self._services = services
        self._action = request.action
        self._policy = services.policy
        self._active_worker_limit = self._policy.max_active_workers
        self._bounds = services.bounds
        from demiflow.execution.hosts.configuration import NativeBudgetGuard
        self._native_limits = self._policy.native_limits
        self._native_guard = NativeBudgetGuard(self._native_limits)
        self._began_at = time.monotonic()
        self._preparation_deadline = self._began_at + min(self._bounds.timeout_ms,
                                                        self._policy.control_timeout_ms) / 1000
        self._store = services.store
        self._state = "preparing"
        self._sealed: SealedExecution | None = None
        self._physical: PhysicalDataflow | None = None
        self._graph = None
        self._control_residency = None
        self._observation_labels = None
        self._driver_diagnostics = None
        self._control_observations_delivered = False
        self._control_physically_closed = False
        self._fit = None
        self._graph_write = None
        self._waiting_for_fit = False
        self._checkpoint_source_rows_only = False
        self._scheduler: DataflowScheduler | None = None
        self._checkpoint: DataflowCheckpointCoordinator | None = None
        self._operator_checkpoint = None
        self._operator_restore_selection = None
        self._operator_restore_hold = None
        self._endpoints: dict[str, object] = {}
        self._works = {}
        self._chunk_domains = {}
        self._chunk_metric_origins = {}
        self._restored_chunk_metric_rows = {}
        self._completed_frontier_coordinates = {}
        self._phase_work_assignments = {}
        self._phase_capture_cohort = ()
        self._work_restore_refs = {}
        self._operator_restore_owners = {}
        self._operator_completed_work = set()
        self._restore_indexes = {}
        self._work_satisfactions = {}
        self._restored_input_demands = {}
        self._restored_window_frontiers = {}
        self._started_works = set()
        self._whole_registrations = {}
        self._terminal_frontier_requests = {}
        self._demand_frontier_requests = {}
        self._pending_completions = {}
        self._last_released_work = {}
        self._awaiting_release_image = None
        self._lease_by_operation: dict[str, WorkerLease] = {}
        self._worker_renewals = {}
        self._whole_pending = {}
        self._terminal_stop_progress = {}
        self._terminal_satisfaction = None
        self._sinks = {}
        self._terminal_sink_id = None
        self._restore_image: RecoveryImage | None = None
        self._verified_completed_image: RecoveryImage | None = None
        self._confirmed_readonly = False
        self._unverified_business_import: str | None = None
        self._channels = None
        self._cut: CutRequest | None = None
        self._contributions: dict[str, CutContribution] = {}
        self._confirmed_rows = 0
        self._pending_events = 0
        self._polled_events = deque()
        self._wait_endpoint_index = 0
        self._control_poll_rotation = 0
        self._terminal_result: TerminalResult | None = None
        self._source_exhausted = False
        self._prepared = False
        self._started = False
        self._cancelled = False
        self._closed = False
        self._scope_open = False
        self._by_partition = {}
        self._exchange = None
        self._phases = ()
        self._phase_index = 0
        self._completed_stages = set()
        self._durable_residency = None
        self._durable_peers_live = False
        self._terminal_stop_sources = {}
        self._terminal = None
        self._controller_transport = None
        self._terminal_seen = 0
        self._idle = set()
        self._operator_parks = {}
        self._operator_finishing = {}
        self._done = set()
        self._stopping = False
        self._terminal_stop_deadline = None
        self._limit = request.arguments.get("limit") if request.kind == "take" else None
        self._failure = None
        self._checkpoint_requested = False
        self._capture_round = None
        self._storage_pause_round = None
        self._resume_after_storage = False
        self._last_storage_pause = None
        self._awaiting_capture_image = None
        self._checkpoint_deadline = None
        self._checkpoint_finite_wait = {}
        self._checkpoint_wait_sequence = {}
        self._checkpoint_pressure_sequences = {}
        self._checkpoint_wait_at = None
        # One driver-owned publication task uses the SAME coordinator/journal.
        # No second cut can begin until its receipt or failure has drained.
        self._publication_future = None
        self._publication_thread = None
        self._completed_save = None
        self._publication_resumed = False
        self._publication_stopping = False
        self._publication_frontiers = None
        self._capture_progress_frontiers = None
        self._publication_ack_summaries = {}
        self._source_windows = {}
        self._source_done = set()
        self._source_credit_needs_rotation = False
        self._node_metrics = {}
        self._unavailable_node_metric_bases = set()
        self._restored_metric_output_baseline = 0
        self._graph_finished = {}
        self._observed_workers = {}
        self._current_worker_observations = {}
        self._observed_worker_count = 0
        self._worker_detail_bytes = 0
        self._active_worker_allocations = set()
        self._peak_active_workers = 0
        self._last_checkpoint_rows = 0
        self._last_checkpoint_outputs: dict[str, int] = {}
        self._last_edge_acks = {}
        self._checkpoint_at = time.monotonic()

    @property
    def services(self):
        return self._services

    def execution_metadata(self):
        """Return passive identity and completion facts for this original action.

        Missing plans/results remain None. Failure type is diagnostic only;
        this projection grants no resume, cancellation or publication authority.
        """
        import asyncio
        from types import MappingProxyType
        failure = self._failure
        completion = None if self._terminal_result is None else self._terminal_result.completion
        if failure is not None:
            status = 'cancelled' if isinstance(failure, asyncio.CancelledError) else 'failed'
        elif self._state == 'succeeded':
            status = 'closed_early' if completion == 'terminal_satisfied' else 'complete'
        else:
            status = self._state
        return MappingProxyType(dict(action_id=self._action.action_id,
            dag_id=None if self._graph is None else self._graph.dag_id,
            plan_id=None if self._physical is None else self._physical.plan_id,
            state=self._state, status=status, confirmed_rows=self._confirmed_rows,
            completion=completion,
            failure_type=None if failure is None else type(failure).__module__ + '.' + type(failure).__qualname__,
            diagnostics_availability='unavailable' if self._services.diagnostics else 'disabled'))

    def flush_observations(self):
        """Wake only the already admitted diagnostic exporter, without new work."""
        if self._driver_diagnostics is not None:
            self._driver_diagnostics.request_flush()

    def _load_observation_labels(self):
        """Retain 15's sealed labels on this execution's original control hold."""
        from ..journal.dataflow_operator_observations import observation_labels
        self._observation_labels = observation_labels(self._action.context.journal,
            action_id=self._action.action_id, graph=self._graph, bounds=self._bounds,
            memory_admission=self._control_residency.retained_port())
        return self._observation_labels

    def _restore_node_metrics(self, image):
        """Install 15's projection only under the same action and retained owner."""
        from ..journal.dataflow_operator_observations import restore_node_metrics
        projection = restore_node_metrics(image, action_id=self._action.action_id,
            graph=self._graph, physical=self._physical, store=self._store, bounds=self._bounds,
            control=self._control_residency, track_input_progress=self._track_input_progress)
        if (projection['action_id'] != self._action.action_id
                or projection['control_owner'] is not self._control_residency):
            raise DataflowError('FENCED', 'Restored metrics differ from their original action/control owner')
        # The provider has already reserved these mutable copies on the SAME
        # retained hold. Construct them before installing any state; failure
        # leaves the original hold and previous state with this close owner.
        metrics = {key: dict(value) for key, value in projection['node_metrics'].items()}
        chunks = {key: dict(value) for key, value in projection['restored_chunk_metric_rows'].items()}
        unavailable = set(projection['unavailable_node_metric_bases'])
        baseline = projection['restored_metric_output_baseline']
        self._node_metrics, self._restored_chunk_metric_rows = metrics, chunks
        self._unavailable_node_metric_bases, self._restored_metric_output_baseline = unavailable, baseline

    @contextmanager
    def observation_snapshot(self, *, labels=None):
        """Borrow immutable metrics under the same original control budget.

        The synchronous driver caller supplies labels validated by 15, or None
        when unavailable. The view and its original hold expire together on
        context exit; consumers must not retain it or infer zero from missing
        counters/baselines. Sealed graph/physical values are immutable aliases.
        """
        from types import MappingProxyType
        from ..contracts.control_memory import owned_control_memory
        values = (self._node_metrics, self._unavailable_node_metric_bases, labels)
        if self._control_residency is None:
            raise DataflowError('FENCED', 'Original observation control owner has retired')
        size = 1024 + 2 * owned_control_memory(values,
            maximum=self._control_residency.budget.capacity_bytes)
        hold = self._control_residency.acquire(size, lane='control')
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Observation snapshot exceeds original control budget')
        try:
            if labels is not None and (not hasattr(labels, 'items') or any(
                    type(key) is not str or type(value) is not str for key, value in labels.items())):
                raise DataflowError('INVALID_CONTRACT', 'Observation labels require immutable string identities')
            yield MappingProxyType(dict(metadata=self.execution_metadata(), graph=self._graph,
                physical=self._physical, bounds=self._bounds,
                node_metrics=MappingProxyType({key: MappingProxyType(dict(value))
                                              for key, value in self._node_metrics.items()}),
                unavailable_node_metric_bases=frozenset(self._unavailable_node_metric_bases),
                restored_metric_output_baseline=self._restored_metric_output_baseline,
                track_input_progress=self._track_input_progress,
                labels=None if labels is None else MappingProxyType(dict(labels))))
        finally:
            hold.release()

    @property
    def request(self):
        return self._request

    def subscribe_terminal(self):
        return self._terminal

    def satisfy_terminal(self, *, completion="terminal_satisfied", consumed_rows=None):
        if self._stopping or self._state == "succeeded":
            return
        if completion not in {"terminal_satisfied", "cancelled"}:
            raise DataflowError('INVALID_CONTRACT', 'Invalid terminal stop reason')
        if (self._operator_checkpoint is not None and completion == 'terminal_satisfied'
                and self._request.kind in ('iter_rows', 'iter_batches')):
            from ..contracts.operator_checkpoint_spec import CLOSE_SCHEMAS
            restored = getattr(self, '_terminal_close_rows', None)
            if restored is None:
                if (self._physical.operator_checkpoint['schema'] not in CLOSE_SCHEMAS
                        or type(consumed_rows) is not int or consumed_rows < 0
                        or self._terminal is None or consumed_rows != self._terminal.consumed_rows()):
                    raise DataflowError('FENCED', 'Consumer close requires its original confirmed delivery position')
                self._terminal_close_rows = consumed_rows
            elif not self._action.replaying or consumed_rows is not None and consumed_rows != restored:
                raise DataflowError('FENCED', 'Consumer close changed its confirmed original position')
        if self._operator_checkpoint is not None and completion == 'cancelled':
            from ..contracts.operator_checkpoint_spec import RUN_CLOSE_SCHEMAS
            if (self._request.kind != 'run'
                    or self._physical.operator_checkpoint['schema'] not in RUN_CLOSE_SCHEMAS):
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Run close lacks its sealed demand budget')
            if getattr(self, '_terminal_close_rows', None) is None:
                self._terminal_close_rows = self._terminal_seen
        progress = self._terminal.publication_progress() if self._terminal is not None else None
        if progress is not None:
            observed = dict(work_id=progress[0], consumed_rows=progress[1])
            if self._control_residency is not None:
                self._control_residency.reserve_retained(observed)
            self._terminal_stop_progress = observed
            if self._chunk_domains:
                from .chunk_domains import _publication_owner
                state, _ = _publication_owner(self, progress[0])
                state['head_output_rows'] = progress[1]
        proof_error = None
        if (completion == 'terminal_satisfied' and self._chunk_domains
                and self._limit is not None and self._terminal_seen == self._limit):
            from .chunk_domains import terminal_satisfaction
            try:
                self._terminal_satisfaction = terminal_satisfaction(self)
            except BaseException as error:
                proof_error = error  # Still stop every independent admission owner.
        self._terminal_completion = completion
        self._stopping = True
        self._terminal_stop_deadline = (time.monotonic() +
            self._action.context.limits['cancel_grace_s'])
        self._start_checkpoint_deadline()
        workers = self._current_work_endpoints()
        self._idle = self._completed_allocations(workers)
        failure = proof_error
        from ..contracts.control_errors import (COOPERATIVE_TERMINAL_STOP_REASON,
                                                COOPERATIVE_RUN_STOP_REASON)
        reason = (COOPERATIVE_TERMINAL_STOP_REASON if completion == 'terminal_satisfied'
                  else COOPERATIVE_RUN_STOP_REASON)
        admissions = [lambda: self._services.journal_service.stop_model_admission(reason)]
        if not self._draining_operator_demand():
            admissions.insert(0, self._scheduler.cancel_ready)
        # Both checkpoint protocols must finish already admitted calls and
        # return their original permits during an authenticated successful
        # take. Revoking the holder here races those existing control messages;
        # final physical cleanup still stops this action's share authority.
        draining_take = (self._draining_operator_demand() or completion == 'terminal_satisfied'
                         and self._limit is not None and self._terminal_seen == self._limit)
        if self._services.execution_shares is not None and not draining_take:
            admissions.append(lambda: self._services.execution_shares.stop_action(self._action.action_id))
        if self._fit:
            admissions.append(self._fit.cancel)
        for stop_admission in admissions:
            try:
                stop_admission()
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc)
        for allocation_id, endpoint in workers.items():
            if allocation_id in self._idle:
                continue
            try:
                self._stop_work(endpoint)
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc)
        if failure is not None:
            raise failure

    def _draining_operator_demand(self):
        # A satisfied take still needs its original owners to save and exit.
        # Existing callbacks may return demand/permits while cleaning up, and
        # parked assignments start paused. Model admission is already stopped.
        return (self._operator_checkpoint is not None
            and self._stopping and self._terminal_completion in ('terminal_satisfied', 'cancelled')
            and (self._limit is not None and self._terminal_seen == self._limit
                 or getattr(self, '_terminal_close_rows', None) is not None))

    def _stop_work(self, endpoint):
        allocation_id = endpoint.worker_identity[0]
        lease = self._scheduler.leases[allocation_id]
        work = self._current_work(endpoint)
        # Record permission before the send: an ambiguous return can
        # still be followed by this exact owner's real stopped prefix.
        # This is neither an EOI receipt nor proof of physical release.
        permission = (
            lease.boot_id, self._attempt(), self._fence(), self._physical.plan_revision,
            work.work_id, endpoint.logical_worker_identity[1][1],
            frozenset(work.source_split_ids))
        if self._control_residency is not None:
            self._control_residency.reserve_retained((allocation_id, permission))
        self._terminal_stop_sources[allocation_id] = permission
        endpoint.send_business({"kind": "pause"})
        # A declared take or an authenticated iterator close withdraws only
        # this action's demand. Each original unit still saves independently.
        if (self._draining_operator_demand() or self._terminal_completion == 'terminal_satisfied'
                and self._limit is not None and self._terminal_seen >= self._limit):
            satisfaction = getattr(self, '_terminal_satisfaction', None)
            if satisfaction is not None:
                from ..contracts.terminal_prefix import terminal_satisfied_command
                endpoint.send_business(terminal_satisfied_command(satisfaction,
                    run_id=self._run_id(), allocation_id=lease.allocation_id, boot_id=lease.boot_id,
                    work=work, assignment_epoch=permission[5], bounds=self._bounds))
            elif not self._chunk_domains:
                from .work_satisfaction import request_terminal_frontier
                request_terminal_frontier(self, endpoint, work, permission[5])

    # -- helpers ----------------------------------------------------------
    def _fence(self) -> str:
        return self._action.context.fence

    def _attempt(self) -> int:
        return self._action.context.attempt

    def _run_id(self) -> str:
        return self._action.context.ref.run_id

    def _start_checkpoint_deadline(self):
        # One coordination allowance starts at source-pause admission. Only
        # authenticated business that cannot yet yield its live owner is excluded;
        # ordinary alignment/silence still consumes this original allowance.
        # An already-started publication task drains
        # before timeout is reported and its original receipt is never undone.
        if self._checkpoint_deadline is None:
            self._checkpoint_deadline = (time.monotonic() +
                self._action.context.limits['checkpoint_timeout_s'])

    def _check_checkpoint_deadline(self):
        self._update_checkpoint_wait_clock()
        if self._checkpoint_deadline is not None and time.monotonic() >= self._checkpoint_deadline:
            raise TimeoutError('Checkpoint coordination exceeded checkpoint_timeout_s')

    def _update_checkpoint_wait_clock(self):
        """Exclude only confirmed business drain before cut admission.

        This does not replenish the coordination allowance or the action's
        independent total deadline. A silent peer cannot hide behind another
        peer's work: every remaining participant must name its current finite
        finish or authorized work retirement, or the original clock runs.
        """
        if self._checkpoint_deadline is None:
            return
        now = time.monotonic()
        waiting_at = getattr(self, '_checkpoint_wait_at', None)
        if waiting_at is not None:
            self._checkpoint_deadline += now - waiting_at
        self._checkpoint_wait_at = None
        if (self._cut is not None or self._publication_future is not None or self._stopping
                or not self._checkpoint_requested or now >= self._checkpoint_deadline):
            return
        workers = self._current_work_endpoints()
        pending = workers.keys() - self._idle
        proofs = getattr(self, '_checkpoint_finite_wait', {})
        if pending and all(key in proofs and proofs[key] == (
                workers[key].execution_view().activity_generation, workers[key].worker_identity[1],
                workers[key].logical_worker_identity[1]) for key in pending):
            self._checkpoint_wait_at = now

    def _clear_checkpoint_wait(self):
        self._checkpoint_finite_wait = {}
        self._checkpoint_wait_sequence = {}
        self._checkpoint_wait_at = None
        self._checkpoint_finite_drain = frozenset()

    def _check_stop(self) -> None:
        self._action.context.check_stop()
        self._native_guard.check()
        if (self._terminal_stop_deadline is not None and self._terminal_result is None
                and time.monotonic() >= self._terminal_stop_deadline):
            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
            raise RecoveryContractError('Delivery exceeded cancel grace; unfinished writer is isolated while draining')
        self._check_checkpoint_deadline()
        if time.monotonic() - self._began_at >= self._bounds.timeout_ms / 1000:
            raise DataflowError('DEADLINE_EXCEEDED', 'action exceeded its admitted execution timeout')

    def _stage_order(self) -> list:
        stages = list(self._physical.stages)
        terminals = set(self._graph.terminals) if self._graph is not None else set()

        def consumer_first(stage):
            return 0 if any(occ in terminals for occ in stage.occurrences) else 1

        return sorted(stages, key=consumer_first)

    def _initial_work(self, stage, partition_id: str) -> PartitionWork:
        from ..contracts.dataflow_codec import compute_whole_work_id

        if partition_id not in stage.partitions:
            raise DataflowError('INVALID_CONTRACT', 'Whole work requires its sealed logical partition')
        source_ids = (occ for occ in stage.occurrences if occ in self._graph.sources)
        splits = tuple(split.split_id for source in source_ids
                       for index, split in enumerate(s for s in self._physical.splits if s.source_id == source)
                       if stage.partitions[index % len(stage.partitions)] == partition_id)
        if any(stage.occurrences == (policy.occurrences[0],)
               for policy in self._physical.chunk_policies.values()) and len(splits) != 1:
            raise DataflowError('FENCED', 'Chunk source work requires its original single split mapping')
        work = PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(self._action.action_id, self._physical.plan_revision,
                                  stage.stage_id, partition_id),
            stage.stage_id, partition_id, splits, ())
        return work

    def _instance_demands(self, stages, *, members=None):
        """Prepare a bounded number of shells, independently of logical work IDs."""
        from ..contracts.recovery_contract import identity
        counts, remaining = {}, {}
        for stage in stages:
            parts = tuple(p for p in stage.partitions
                          if (members is None or p in members) and not self._work_completed(stage, p))
            remaining[stage.stage_id] = parts
            counts[stage.stage_id] = min(stage.replica_target, len(parts))
        # A hash/broadcast producer can address every live target. All of those
        # readers must have slots before that producer starts. Forward routes
        # instead advance complete matching chains through reusable slots.
        for edge in self._physical.exchanges:
            if edge.mode != 'memory_incremental' or edge.routing == 'forward' or edge.chunk_domain_id is not None:
                continue
            for stage in stages:
                targets = set(remaining[stage.stage_id]).intersection(edge.consumer_partitions)
                if targets and not set(stage.partitions).intersection(edge.producer_partitions):
                    counts[stage.stage_id] = max(counts[stage.stage_id], len(targets))
        demands = []
        # Independent phase transitions can retain an idle, fully released
        # single-stage shell. It already owns its original placement budget;
        # asking for a second shell here would wait on that same allocation.
        reusable = {}
        if self._operator_checkpoint is not None:
            for allocation, endpoint in self._endpoints.items():
                view = endpoint.execution_view()
                last = self._last_released_work.get(allocation)
                if (view.activated and len(view.assignment.stages) == 1
                        and not view.assignment.capture_cohort
                        and endpoint.logical_worker_identity[1] is None and last is not None
                        and last[0] in self._operator_completed_work):
                    reusable[allocation] = view
        for stage in stages:
            count = counts[stage.stage_id]
            if count > stage.replica_max:
                raise DataflowError('RESOURCE_INFEASIBLE',
                    'Sealed memory routes require more concurrent readers than this stage allows')
            for ordinal in range(count):
                partition = remaining[stage.stage_id][ordinal]
                existing = next((allocation for allocation, view in reusable.items()
                    if view.assignment.stages[0].stage_id == stage.stage_id
                    and partition in view.lease.partition_ids), None)
                if existing is not None:
                    del reusable[existing]
                    continue  # The original scheduler still admits the logical work below.
                operation = identity(['driver-instance-preparation-v1', self._action.action_id,
                    self._physical.plan_revision, stage.stage_id, ordinal, tuple(remaining[stage.stage_id])])
                demand = ReadyWork(stage_id=stage.stage_id,
                    partition_id=remaining[stage.stage_id][ordinal], input_refs=(),
                    resident_bytes=max(1, stage.resident_bytes, stage.profile.requests['memory_bytes']),
                    operation_id=operation)
                demands.append((stage, demand))
        return demands

    def _assignment(self, lease: WorkerLease, stage, *, restore_refs=()) -> WorkerAssignment:
        composition = self._scheduler.composition_for(lease)
        if composition is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Physical launch requires its original sealed composition')
        by_id = {value.stage_id: value for value in self._physical.stages}
        if (not set(composition['stage_ids']) <= by_id.keys()
                or len(set(composition['stage_ids'])) != len(composition['stage_ids'])):
            raise DataflowError('FENCED', 'Physical composition changed its original sealed stages')
        stages = tuple(by_id[key] for key in composition['stage_ids'])
        if stage not in stages or not set(lease.partition_ids) <= {p for value in stages for p in value.partitions}:
            raise DataflowError('FENCED', 'Physical launch changed its selected composition members')
        occurrences = tuple(occ for value in stages for occ in value.occurrences)
        # A fused stage calls its internal logical edges directly. Transport
        # ports are only the stage boundary; registering an internal edge as
        # both input and output otherwise opens its channel twice.
        inputs = tuple(x for x in self._physical.exchanges
                       if any(set(value.partitions).intersection(x.consumer_partitions)
                           and not set(value.partitions).intersection(x.producer_partitions) for value in stages))
        outputs = tuple(x for x in self._physical.exchanges
                        if any(set(value.partitions).intersection(x.producer_partitions)
                            and not set(value.partitions).intersection(x.consumer_partitions) for value in stages))
        splits = tuple(split for value in stages
                       for source_id in value.occurrences if source_id in self._graph.sources
                       for index, split in enumerate(s for s in self._physical.splits
                                                     if s.source_id == source_id)
                       if value.partitions[index % len(value.partitions)] in lease.partition_ids)
        domains = getattr(self, '_source_access_domains', None)
        if domains is not None:
            host = next((host for host in self._services.hosts if host.host_id == lease.host_id), None)
            required = {domains[split.source_id] for split in splits}
            if host is None or not required <= set(host.source_domains):
                raise DataflowError('FENCED', 'Source assignment lacks its actual host access proof')
        from ..contracts.request_shares import sealed_request_policy_refs
        by_occurrence = sealed_request_policy_refs(self._graph, occurrences)
        request_bindings = self._services.journal_service.request_bindings(
            tuple(sorted({ref for refs in by_occurrence.values() for ref in refs})))
        return WorkerAssignment(
            schema="demiflow.dataflow_assignment.v10", capture_cohort=self._phase_capture_cohort,
            chunk_policies=self._physical.chunk_policies, request_bindings=request_bindings,
            track_input_progress=self._track_input_progress,
            diagnostics=self.services.diagnostics, diagnostic_buffer_bytes=self.services.diagnostic_buffer_bytes,
            model_bindings=({o: self._fit.bindings[o] for o in occurrences if o in self._fit.bindings}
                            if self._fit else None), run_id=self._run_id(),
            action_id=self._action.action_id, attempt=self._attempt(), fence=self._fence(),
            plan_id=self._physical.plan_id, plan_revision=self._physical.plan_revision,
            lease=lease, sealed=self._sealed, stages=stages, inputs=inputs, outputs=outputs,
            source_splits=splits, restore_refs=restore_refs, bounds=self._bounds,
            native_call_schema=self._physical.native_call_schema,
            restore_index=self._physical_restore_binding(),
            native_limits=self._native_limits,
            exchange_shared_min_bytes=self.services.exchange_shared_min_bytes)

    def _recovery_contribution(self, stage, partition):
        """Choose one work's snapshot using the ACK and its selected phase."""
        from demiflow.execution.checkpoint.residency import SCHEMAS, member_partitions
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id

        image = self._restore_image
        if image is None:
            return None
        durable = self._durable_residency
        phase = self._phase_index if durable is None else durable.active_index
        if (stage.stage_id not in self._phases[phase] or partition not in stage.partitions
                or durable is not None and partition not in durable.partition_groups[phase]):
            raise DataflowError('FENCED', 'Work does not belong to the selected execution phase')
        work_id = compute_whole_work_id(self._action.action_id, self._physical.plan_revision,
                                        stage.stage_id, partition)
        if work_id in image.completed_work:
            raise DataflowError('FENCED', 'The original ACK already confirms this whole work')
        contribution = next((item for item in image.contributions if item.work_id == work_id), None)
        if contribution is not None and contribution.participant_id != compute_participant_id(stage.stage_id, partition):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovery snapshot has a different sealed participant')
        if work_id in image.resume_work_ids:
            if (contribution is None or contribution.cut_id != image.cut.cut_id
                    or contribution.completion_ref is not None):
                raise DataflowError('CORRUPT_ARTIFACT', 'Current resume work lacks its original active snapshot')
            return contribution
        if work_id in image.cut.work_specs:
            raise DataflowError('CORRUPT_ARTIFACT', 'Current active work is outside the ACKed resume selection')
        residency = self._checkpoint.residency
        visited = (member_partitions(self._physical, residency, 'visited')
                   if residency is not None and residency.get('schema') in SCHEMAS else set())
        if contribution is None and partition not in visited:
            return None  # The selected phase is admitting an original, never-started work.
        if (durable is not None and partition in visited and contribution is not None
                and contribution.cut_id != image.cut.cut_id and contribution.completion_ref is None):
            return contribution
        raise DataflowError('CORRUPT_ARTIFACT', 'Parked work lacks its original phase and snapshot evidence')

    def _physical_restore_binding(self):
        from .restore_index import prepare
        return prepare(self)

    def _prepare_launch(self, lease: WorkerLease, stage, *, deadline_ms) -> WorkerLease:
        deadline = _startup_deadline(deadline_ms)
        grant_bytes = self._scheduler.grants.get(lease.allocation_id)
        if grant_bytes is not None:
            staged = self._store.put(iter((grant_bytes,)), max_bytes=self._bounds.max_control_bytes,
                                     media_type="application/json")
            from dataclasses import replace
            lease = replace(lease, grant_ref=staged)
        _startup_remaining(deadline)
        endpoint = make_host_endpoint(lease, services=self._services)
        try:
            assignment = self._assignment(lease, stage)
            occurrences = tuple(occ for value in assignment.stages for occ in value.occurrences)
            self._services.journal_service.register_worker(lease, occurrences, business_enabled=False)
            endpoint.prepare(assignment, deadline_ms=_startup_remaining(deadline))
            _startup_remaining(deadline)
        except BaseException as error:
            for discard in (endpoint.discard_prepared,
                    lambda: self._services.journal_service.discard_prepared_worker(lease)):
                try:
                    discard()
                except BaseException as cleanup:
                    _retain_cleanup_error(error, cleanup, 'Discarding the unsubmitted launch also failed: ')
            raise
        self._endpoints[lease.allocation_id] = endpoint
        return lease

    def _activate(self, lease: WorkerLease, stage, *, deadline_ms) -> None:
        deadline = _startup_deadline(deadline_ms)
        endpoint = self._endpoints[lease.allocation_id]
        view = endpoint.execution_view()
        if view.lease != lease:
            raise DataflowError('FENCED', 'Activation differs from the original endpoint lease')
        assignment = view.assignment
        occurrences = tuple(occ for value in assignment.stages for occ in value.occurrences)
        journal = self._services.journal_service
        if view.activated:
            self._scheduler.confirm_physical_binding(lease, assignment.physical_binding,
                deadline_ms=_startup_remaining(deadline))
            if assignment.restore_index is not None:
                from .restore_index import retire_loading
                if retire_loading(self, lease, assignment.restore_index):
                    journal.register_worker(lease, occurrences, business_enabled=False)
            self._active_worker_allocations.add(lease.allocation_id)
            self._peak_active_workers = max(self._peak_active_workers, len(self._active_worker_allocations))
            endpoint.transport_endpoint(deadline_ms=_startup_remaining(deadline))
            _startup_remaining(deadline)
            return
        journal.register_worker(lease, occurrences, business_enabled=False, program_loading=True)
        try:
            if assignment.restore_index is not None:
                from .restore_index import bind_loading
                bind_loading(self, lease, assignment.restore_index)
            endpoint.validate_execution_view(view)
            endpoint.activate(assignment, deadline_ms=_startup_remaining(deadline))
            actual = endpoint.execution_view()
            if not actual.activated or actual.lease != lease:
                raise DataflowError('FENCED', 'Physical activation changed its original birth or lease')
            self._scheduler.confirm_physical_binding(lease, actual.assignment.physical_binding,
                deadline_ms=_startup_remaining(deadline))
            if assignment.restore_index is not None:
                # 08 verifies the original 09 Restored digest before returning.
                from .restore_index import retire_loading
                retire_loading(self, lease, assignment.restore_index)
        except BaseException:
            # Unknown index installation keeps its narrow IO purpose and
            # material roots alive through physical cleanup.
            if assignment.restore_index is None:
                journal.register_worker(lease, occurrences, business_enabled=False)
            raise
        else:
            journal.register_worker(lease, occurrences, business_enabled=False)
        # A successful activation receipt means the original leased worker is
        # resident. EOI is not an exit; only confirmed retirement removes it.
        self._active_worker_allocations.add(lease.allocation_id)
        self._peak_active_workers = max(self._peak_active_workers,
                                        len(self._active_worker_allocations))
        endpoint.transport_endpoint(deadline_ms=_startup_remaining(deadline))
        _startup_remaining(deadline)

    def _probe_restricted_transports(self, ready, *, deadline):
        """Validate original physical pairs before any logical work can start.

        Activation loads the physical instance and its command service. Work
        dispatch constructs user instances, so a restricted placement must be
        proved before dispatch, not merely before resuming the input runner.
        The later route binding reuses these same original reader dependencies.
        """
        from ..contracts.transport_requirements import validate_transport_pair

        endpoints = tuple(self._endpoints[lease.allocation_id] for lease, _, _ in ready)
        def remaining():
            value = int((deadline - time.monotonic()) * 1000)
            if value <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Restricted transport proof exceeded startup deadline')
            return value
        installed = set()
        for spec in self._physical.exchanges:
            if spec.mode != 'memory_incremental' and spec.transport_requirement == 'any':
                continue
            producers = tuple(endpoint for endpoint in endpoints if spec in endpoint.execution_view().assignment.outputs)
            receivers = tuple(endpoint for endpoint in endpoints if spec in endpoint.execution_view().assignment.inputs)
            if not producers and not receivers:
                continue  # Internal fused edge, or a different original phase.
            if not producers or not receivers:
                # Recovery has already authenticated the original image and
                # retained material before launch. Completed works have no new
                # physical peer: their receiver restores that material through
                # its existing registered work reference instead of a live route.
                completed = {partition for stage in self._physical.stages for partition in stage.partitions
                    if self._work_completed(stage, partition)}
                if ((producers or set(spec.producer_partitions) <= completed)
                        and (receivers or set(spec.consumer_partitions) <= completed)):
                    continue
                raise DataflowError('RESOURCE_INFEASIBLE',
                    'Restricted transport lacks both original physical peers in this phase')
            for producer in producers:
                for receiver in receivers:
                    source = producer.transport_endpoint(deadline_ms=remaining())
                    destination = receiver.transport_endpoint(deadline_ms=remaining())
                    shared = producer.bind_transport_reader(destination,
                        reader_endpoint=receiver, deadline_ms=remaining())
                    validate_transport_pair(spec.transport_requirement, source, destination,
                                            shared_allowed=shared)
                    pair = source.identity, destination.identity
                    if pair not in installed:
                        # A started producer may report data while another
                        # original work is still assembling. Install physical
                        # read permission before dispatch; exact direct-work
                        # routes still wait for both work_started receipts.
                        receiver.bind_transport(source, destination, shared_allowed=shared,
                                                deadline_ms=remaining())
                        producer.bind_transport(source, destination, shared_allowed=shared,
                                                deadline_ms=remaining())
                        installed.add(pair)
        for producer in endpoints:
            if any(set(stage.occurrences).intersection(self._graph.terminals)
                   for stage in producer.execution_view().assignment.stages):
                self._bind_transport(producer.transport_endpoint(deadline_ms=remaining()),
                    self._controller_transport.endpoint, deadline_ms=remaining())

    def _prepare_peer_routes(self, works, starting, deadline):
        """Prepare an entire candidate cohort before dispatching any grant."""
        from ..contracts.transport import same_process
        exchange = self._exchange
        if not exchange.wait_routes or not starting:
            return set(), {}
        endpoints = {w.partition_id: self._by_partition[w.partition_id] for w in works}
        views = {p: endpoint.execution_view() for p, endpoint in endpoints.items()}
        hosts = {p: view.assignment.lease.host_id for p, view in views.items()}
        peers = {}
        eligible = set()
        if self._services.peer_control_hosts:
            for work in starting:
                p = work.partition_id
                fact = endpoints[p].peer_control_host(views[p])
                if fact is not None:
                    peers[p] = fact
            eligible = {(p, q) for p, q in exchange.admitted_pairs()
                        if p in peers and q in peers and peers[p].domain == peers[q].domain
                        and peers[p].runtime_revision == peers[q].runtime_revision}
        candidates = exchange.direct_candidates(self._graph, starting, hosts, eligible_pairs=eligible)
        if not candidates:
            return set(), {}
        try:
            exchange.check_direct_growth(candidates)
        except DataflowError as error:
            if error.code != 'CAPACITY_PENDING':
                raise
            return set(), {}
        addresses, unavailable = {}, set()
        # No business frames or grants until all listeners are proven. A
        # prepared but unused listener is still charged to its owning instance.
        for p, q in sorted(candidates):
            producer = endpoints[p].transport_endpoint(deadline_ms=_startup_remaining(deadline))
            receiver = endpoints[q].transport_endpoint(deadline_ms=_startup_remaining(deadline))
            if (producer.host_id, receiver.host_id) != (hosts[p], hosts[q]):
                raise DataflowError('FENCED', 'Route host differs from admitted allocation')
            if same_process(producer, receiver) or q in unavailable:
                continue
            if receiver.identity not in addresses:
                try:
                    addresses[receiver.identity] = endpoints[q].prepare_peer_control(deadline=deadline)
                except DataflowError as error:
                    if error.code != 'UNSUPPORTED_CAPABILITY':
                        raise
                    unavailable.add(q)
                    continue
            if hosts[p] != hosts[q] and addresses[receiver.identity]['host'] != peers[q].ipv4:
                raise DataflowError('FENCED', 'Control listener differs from approved receiver')
        for p in {p for pair in candidates for p in pair}:
            endpoints[p].validate_execution_view(views[p])
            if p in peers and endpoints[p].peer_control_host(views[p]) != peers[p]:
                raise DataflowError('FENCED', 'Worker changed during route preparation')
        if unavailable:
            candidates = exchange.direct_candidates(self._graph, starting, hosts,
                eligible_pairs=eligible, unavailable=unavailable)
        return candidates, addresses

    def _bind_live_transport(self, *, deadline, starting=()):
        """Install only the sealed routes of the currently assigned work."""
        if self._policy.provider == 'ray_core' and self._control_residency is not None:
            from ..contracts.recovery_contract import MAX_DOCUMENT_BYTES
            # Startup polls may still own irreversible mailbox reads. Settle
            # those original replies before the sequential binding RPCs need
            # their receive window; do not rearm empty mailbox reads here.
            room = 4096 + 3 * MAX_DOCUMENT_BYTES
            while self._control_residency.budget.available('ingress') < room:
                self._check_stop()
                _startup_remaining(deadline)
                self._poll_control(min(deadline, time.monotonic() + .01), received_only=True)
                if self._control_residency.budget.available('ingress') < room:
                    time.sleep(min(.001, max(0, deadline - time.monotonic())))
        works = tuple(self._works[endpoint.logical_worker_identity[1][0]] for endpoint in self._endpoints.values()
                      if endpoint.logical_worker_identity[1] is not None)
        physical = self._physical
        if physical.operator_checkpoint is not None:
            # These original independent owners have their own sealed output
            # windows. Do not infer transport custody from an old cut cohort.
            checkpoint_works = tuple(work.work_id for work in works)
        else:
            from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows, checkpoint_capture_cohort
            windows = checkpoint_work_windows(self._graph, physical.stages, exchanges=physical.exchanges,
                sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=physical.bounds,
                chunk_policies=physical.chunk_policies)
            cohort = checkpoint_capture_cohort(self._graph, physical, self._phase_capture_cohort)
            checkpoint_works = tuple(work.work_id for work in works
                if work.partition_id in cohort and windows is not None and work.stage_id in windows)
        self._exchange.bind_admission(physical, self._graph, works,
            checkpoint_work_ids=checkpoint_works)
        def remaining():
            value = int((deadline - time.monotonic()) * 1000)
            if value <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Transport installation exceeded original startup deadline')
            return value
        from ..exchange.streams import exchange_stream_targets
        installed = set()
        # Only choose new peer routes for an entire component starting
        # together. A later assignment can never upgrade a running stream.
        from ..contracts.transport import same_process
        candidates, addresses = self._prepare_peer_routes(works, starting, deadline)
        for spec in self._physical.exchanges:
            if spec.mode == 'finite_sealed':
                continue
            for partition in spec.producer_partitions:
                producer = self._by_partition.get(partition)
                if (producer is None or producer.logical_worker_identity[1] is None
                        or spec not in producer.execution_view().assignment.outputs):
                    continue
                for target in exchange_stream_targets(spec, partition):
                    receiver = self._by_partition.get(target)
                    if receiver is None or receiver.logical_worker_identity[1] is None:
                        continue
                    pair = producer.worker_identity[0], receiver.worker_identity[0]
                    if pair in installed:
                        continue
                    source = producer.transport_endpoint(deadline_ms=remaining())
                    dest = receiver.transport_endpoint(deadline_ms=remaining())
                    control = self._exchange.live_control((spec.edge_id, partition, target))
                    if control is None and (partition, target) in candidates:
                        import secrets
                        control = (None if same_process(source, dest) else addresses[dest.identity],
                                   secrets.token_hex(32))
                    self._bind_transport(source, dest, deadline_ms=remaining(), peer_control=control)
                    installed.add(pair)
        if self._terminal.closed:
            # An early consumer close still drains independent owners, even
            # those waiting for a physical slot. They save their stopped
            # frontier; the closed reader accepts only discard receipts and
            # must not install another live transport for those owners.
            return
        terminal_stages = {stage.stage_id for stage in self._physical.stages
                           if set(stage.occurrences).intersection(self._graph.terminals)}
        for producer in self._by_partition.values():
            logical = producer.logical_worker_identity[1]
            if logical is None or self._works[logical[0]].stage_id not in terminal_stages:
                continue
            self._bind_transport(producer.transport_endpoint(deadline_ms=remaining()),
                self._controller_transport.endpoint, deadline_ms=remaining())

    def _bind_transport(self, producer, receiver, *, deadline_ms, peer_control=None):
        """Install one authenticated physical pair and its actual work routes."""
        deadline = _startup_deadline(deadline_ms)
        sender = self._endpoints.get(producer.allocation_id)
        if sender is None or sender.transport_endpoint(deadline_ms=_startup_remaining(deadline)) != producer:
            raise DataflowError('FENCED', 'Transport producer differs from its original physical endpoint')
        if receiver.controller_id is not None:
            transport = self._terminal.transport
            if transport is None or transport.endpoint != receiver:
                raise DataflowError('FENCED', 'Transport consumer differs from the original action reader')
            shared = sender.bind_transport_reader(receiver, reader_peer=transport,
                deadline_ms=_startup_remaining(deadline))
            self._terminal.bind_transport(receiver, bounds=self._bounds,
                shared_min_bytes=self._services.exchange_shared_min_bytes,
                deadline_ms=_startup_remaining(deadline), producer=producer, shared_allowed=shared)
            sender.bind_transport(producer, receiver, shared_allowed=shared,
                deadline_ms=_startup_remaining(deadline))
            return
        consumer = self._endpoints.get(receiver.allocation_id)
        if consumer is None or consumer.transport_endpoint(deadline_ms=_startup_remaining(deadline)) != receiver:
            raise DataflowError('FENCED', 'Transport receiver differs from its original physical endpoint')
        source_view, target_view = sender.execution_view(), consumer.execution_view()
        source_binding = None if source_view.binding.work is None else source_view.binding.work[:2]
        target_binding = None if target_view.binding.work is None else target_view.binding.work[:2]
        if (source_binding is None or target_binding is None
                or not source_view.binding.work_started or not target_view.binding.work_started
                or source_binding[0] not in self._started_works or target_binding[0] not in self._started_works):
            raise DataflowError('CAPACITY_PENDING', 'Transport route awaits its original started work', retryable=True)
        source_work, target_work = self._works[source_binding[0]], self._works[target_binding[0]]
        if (source_view.binding.work[2] != source_work.partition_id
                or target_view.binding.work[2] != target_work.partition_id):
            raise DataflowError('FENCED', 'Transport route differs from the original dispatched partition')
        from ..exchange.streams import exchange_stream_targets
        specs = tuple(spec for spec in source_view.assignment.outputs
            if spec.mode != 'finite_sealed' and spec in target_view.assignment.inputs
            and source_work.partition_id in spec.producer_partitions
            and target_work.partition_id in exchange_stream_targets(spec, source_work.partition_id))
        if not specs:
            raise DataflowError('FENCED', 'Transport pair has no sealed boundary between its actual works')
        sender.validate_execution_view(source_view)
        consumer.validate_execution_view(target_view)
        shared = sender.bind_transport_reader(receiver, reader_endpoint=consumer,
            deadline_ms=_startup_remaining(deadline))
        sender.validate_execution_view(source_view)
        consumer.validate_execution_view(target_view)
        from ..contracts.transport_requirements import validate_transport_pair
        routes = []
        for spec in specs:
            validate_transport_pair(spec.transport_requirement, producer, receiver, shared_allowed=shared)
            routes.append(dict(edge_id=spec.edge_id, route_epoch=spec.route_epoch,
                target_partition=target_work.partition_id, producer_work_id=source_binding[0],
                producer_assignment_epoch=source_binding[1], receiver_work_id=target_binding[0],
                receiver_assignment_epoch=target_binding[1]))
        if peer_control is not None:
            for route in routes:
                route['producer_partition'] = source_work.partition_id
            self._exchange.check_direct_binding(producer, receiver, routes, control=peer_control)
        for endpoint in (consumer, sender):
            endpoint.bind_transport(producer, receiver, shared_allowed=shared,
                routes=tuple(routes), deadline_ms=_startup_remaining(deadline), peer_control=peer_control)
        if peer_control is not None:
            sender.validate_execution_view(source_view)
            consumer.validate_execution_view(target_view)
            self._exchange.bind_direct(producer, receiver, routes, control=peer_control)

    def _prepare_work_restore(self, work, stage, *, refresh=False, recovery_member=None, lease=None):
        if self._operator_checkpoint is not None:
            if self._durable_residency is not None or work.input_refs:
                from .operator_execution import prepare_phase_work
                return prepare_phase_work(self, work, lease=lease)
            return self._work_restore_refs.get(work.work_id)
        from ..contracts.dataflow_codec import encode_wire
        residency = self._control_residency
        if refresh or work.work_id not in self._work_restore_refs:
            image = self._restore_image
            chunk_image = image is not None and image.schema == 'demiflow.dataflow_recovery_image.v6'
            if recovery_member is not None:
                if recovery_member['work'] != work:
                    raise DataflowError('FENCED', 'Restore carrier changed its authenticated member')
                contribution = recovery_member['contribution']
                if contribution.completion_ref is not None:
                    raise DataflowError('FENCED', 'Completed recovery member cannot be dispatched')
            elif chunk_image:
                contribution = next((value for value in image.contributions if value.work_id == work.work_id), None)
                if work.work_id in image.resume_work_ids:
                    if (contribution is None or image.cut.work_specs.get(work.work_id) != work
                            or contribution.completion_ref is not None):
                        raise DataflowError('FENCED', 'Chunk restore differs from the exact ACKed resume selection')
                elif contribution is not None or work.work_id in image.cut.handoff_completions:
                    raise DataflowError('FENCED', 'Completed chunk cannot be assigned again')
            elif image is not None and work.work_id in image.resume_work_ids:
                contribution = next((v for v in image.contributions if v.work_id == work.work_id), None)
                if (image.cut.work_specs.get(work.work_id) != work or contribution is None
                        or contribution.completion_ref is not None):
                    raise DataflowError('FENCED', 'Whole restore differs from the exact verified resume member')
            else:
                contribution = self._recovery_contribution(stage, work.partition_id) if work.chunk is None else None
            restore_ref = None
            if contribution is not None and chunk_image:
                from demiflow.execution.contracts.chunk_restore import MEDIA, encode_chunk_restore
                frontier = None
                if work.source_split_ids:
                    policies = [policy for policy in self._physical.chunk_policies.values()
                                if set(work.source_split_ids) <= set(policy.source_split_ids)]
                    if len(policies) != 1:
                        raise DataflowError('FENCED', 'Source restore lacks one original domain')
                    from .chunk_domains import restored_source_frontier
                    frontier = restored_source_frontier(self, policies[0].domain_id)
                raw = encode_chunk_restore(contribution, frontier, work=work, bounds=self._bounds)
                restore_ref = self._store.put(iter((raw,)), max_bytes=self._bounds.max_control_bytes, media_type=MEDIA)
            elif contribution is not None:
                if contribution.local_boundary_ref is not None:
                    prefix = self._checkpoint.confirmed_prefix(self._restore_image, work.work_id)
                    from ..worker.checkpoint_budget import checkpoint_work_windows
                    physical = self._physical
                    windows = checkpoint_work_windows(self._graph, physical.stages,
                        exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
                        policy=physical.policy, bounds=physical.bounds)
                    if windows is not None and work.stage_id in windows:
                        if residency is not None:
                            residency.reserve_retained((work.work_id, contribution.cut_id, prefix['outputs']))
                        self._restored_window_frontiers[work.work_id] = (contribution.cut_id, prefix['outputs'])
                    # Quiescent adapters can checkpoint without a static
                    # callback window. Their authenticated boundary restores
                    # through exchange custody; only a window-enabled work
                    # receives the additional window-occupancy credit.
                raw = encode_wire(contribution, type_name='CutContribution', bounds=self._bounds)
                # The existing driver writer protects this launch carrier.
                # Its dependencies remain held by the original ACKed image.
                restore_ref = self._store.put(iter((raw,)), max_bytes=self._bounds.max_control_bytes,
                    media_type='application/x-demiflow-cut-contribution-v4')
            self._work_restore_refs[work.work_id] = restore_ref
        return self._work_restore_refs[work.work_id]

    def _dispatch_work(self, lease, stage, work, *, chunk_frontiers=None, startup_deadline=None):
        """Freeze the original recovery input, then authorize one logical work."""
        from ..contracts.dataflow_codec import encode_wire

        endpoint = self._endpoints[lease.allocation_id]
        journal = self._services.journal_service
        residency = getattr(self, '_control_residency', None)
        if residency is not None:
            # Same immutable work references enter three original driver maps.
            # Reserve before their dictionaries/identity tuples are constructed.
            residency.reserve_retained((work, lease.allocation_id, lease.boot_id, 2**63 - 1), copies=3)
        if residency is None:
            raise DataflowError('FENCED', 'Work dispatch lost its original control reservation')
        try:
            residency.reserve_completion(work, lease, graph=self._graph, physical=self._physical, stage=stage)
        except DataflowError as error:
            if error.code != 'CAPACITY_PENDING':
                raise
            # No work epoch or send exists yet. Leave the same queue member
            # pending so existing completions, cuts and stop controls can run.
            return False
        try:
            restore_ref = self._prepare_work_restore(work, stage, lease=lease)
        except DataflowError as error:
            if (error.code == 'CAPACITY_PENDING' and error.retryable
                    and error.context.get('operator_dispatch_capacity_pending')):
                # No epoch or send exists. The scheduler may choose another
                # free physical birth on retry. Drop that unused binding;
                # a cohort keeps its original indivisible room so competing
                # actions cannot each strand half of their memory routes.
                residency.defer_completion(work.work_id)
                return False  # Same ready work; no work epoch or restore selection exists yet.
            raise
        if restore_ref is not None and self._operator_checkpoint is None:
            from .restore_index import validate_work
            validate_work(self, endpoint, work, restore_ref)
        if self._services.execution_shares is not None:
            self._action.context.record_execution_control_admission()
        if chunk_frontiers is None:
            from .chunk_domains import capture_frontiers
            chunk_frontiers = capture_frontiers(self) if self._chunk_domains else {}
        if startup_deadline is not None:
            _startup_remaining(startup_deadline)
        epoch = self._scheduler.assign_work(lease, work, restore_ref=restore_ref,
                                            chunk_frontiers=chunk_frontiers)
        restoring_metrics = (work.chunk is not None and restore_ref is not None
            and self._phase_work_assignments.get(work.work_id) != (lease.allocation_id, lease.boot_id, epoch))
        if restoring_metrics:
            # The saved active work's cumulative counter is already present in
            # restored node metrics. Its first new-epoch event must not add it
            # a second time as the previous completed-work base.
            local_rows = self._restored_chunk_metric_rows[work.work_id]
            for key, rows_output in local_rows.items():
                occurrence, partition = key
                old = self._node_metrics[key]
                base = old['rows_output'] - rows_output
                if occurrence not in stage.occurrences or partition != work.partition_id or base < 0:
                    raise DataflowError('FENCED', 'Restored work counter exceeds its original occurrence total')
                self._chunk_metric_origins[key] = (work.work_id, epoch), {
                    'rows_input': None, **old, 'rows_output': base}
        residency.bind_completion(work, owner=(lease.allocation_id, lease.boot_id, epoch))
        journal.register_worker(lease, stage.occurrences, work=work, assignment_epoch=epoch)
        if self._operator_checkpoint is not None:
            from .operator_execution import declare_work
            declare_work(self, lease, stage, work, epoch)
        if restoring_metrics:
            del self._restored_chunk_metric_rows[work.work_id]
        self._works[work.work_id] = work
        self._phase_work_assignments[work.work_id] = (lease.allocation_id, lease.boot_id, epoch)
        whole_inputs = None
        if work.chunk is None:
            parked = ({} if self._restore_image is None else self._checkpoint.whole_parked_inputs(
                self._restore_image, work, bounds=self._bounds,
                deadline=startup_deadline or time.monotonic() + self._policy.control_timeout_ms / 1000))
            processed_prefix = None
            if (restore_ref is not None and self._restore_image is not None
                    and any(value.work_id == work.work_id and value.local_boundary_ref is not None
                            for value in self._restore_image.contributions)):
                processed_prefix = self._checkpoint.confirmed_prefix(self._restore_image, work.work_id)
            whole_inputs = self._exchange.bind_whole_inputs(work, receiver=endpoint,
                assignment_epoch=epoch, parked_channels=parked, processed_prefix=processed_prefix)
            residency.reserve_retained(whole_inputs, copies=3)
            self._whole_registrations[work.work_id] = whole_inputs
        if self._action.context.get_request_shares(bounds=self._bounds) is not None:
            from demiflow.execution.contracts.request_shares import sealed_request_policy_refs

            refs = sealed_request_policy_refs(self._graph, stage.occurrences)
            if refs:
                journal.bind_worker_request_scope(lease, scope_id=self._scheduler.scope_id,
                    plan_revision=self._physical.plan_revision, policy_refs=refs,
                    work_id=work.work_id, assignment_epoch=epoch)
        if work.chunk is not None:
            from .chunk_domains import register_input
            register_input(self, work, lease, epoch)
        self._done.discard(lease.allocation_id)
        self._idle.discard(lease.allocation_id)
        self._source_done.discard(lease.allocation_id)
        # Settle only the old owner's proven wait before replacing its work.
        self._update_checkpoint_wait_clock()
        self._checkpoint_wait_at = None
        self._checkpoint_finite_wait.pop(lease.allocation_id, None)
        self._checkpoint_wait_sequence.pop(lease.allocation_id, None)
        if startup_deadline is not None:
            _startup_remaining(startup_deadline)
        endpoint.assign_work(work, assignment_epoch=epoch, restore_ref=restore_ref,
            **({'wait_routes': True} if self._exchange.wait_routes else {}),
            **({'whole_inputs': whole_inputs} if whole_inputs is not None else {}))
        self._by_partition[work.partition_id] = endpoint
        return True

    def _await_work_starts(self, work_ids, *, deadline):
        """Keep every original control channel live while work construction runs."""
        expected = {work_id: self._phase_work_assignments.get(work_id) for work_id in work_ids}
        if any(owner is None for owner in expected.values()):
            raise DataflowError('FENCED', 'Work startup has no original reservation')
        while not expected.keys() <= self._started_works:
            self._check_stop()
            self._renew_workers()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Work startup exceeded the original admission deadline')
            self._poll_control(min(deadline, time.monotonic() + .05))
        workers = self._current_work_endpoints()
        for work_id, owner in expected.items():
            if (self._phase_work_assignments.get(work_id) != owner
                    or not self._owns_current_work(workers, work_id, owner)):
                raise DataflowError('FENCED', 'Work startup no longer owns its original reservation')


    # -- E003 prepare -----------------------------------------------------
    def _compile_execution_controls(self, original=None):
        """Compile against one frozen run map, then atomically accept its delta.

        A concurrent action winning the same build token causes pure lowering
        to repeat. No source is opened and no program is constructed here.
        Replay rebuilds canonical identities from the sealed topology, including
        for a completed action whose output will only be read.
        """
        from demiflow.execution.compiler_support.dataflow_compile_inputs import compile_inputs
        from demiflow.execution.contracts.execution_shares import ExecutionLimits
        from demiflow.planning.dataflow_compile import revalidate_action

        context = self._action.context
        replay = None if original is None else tuple(
            (index, node.kernel.configuration['control_declaration_id'],
             ExecutionLimits(node.kernel.configuration['concurrency'],
                 node.kernel.configuration.get('node_concurrency'),
                 node.kernel.configuration.get('concurrency_group')))
            for index, node in enumerate(original.nodes)
            if 'control_declaration_id' in node.kernel.configuration)
        execution = getattr(context, 'execution', None)
        groups = execution.node_groups if execution is not None else {}
        for _ in range(self._bounds.max_nodes + 1):
            _startup_remaining(self._preparation_deadline)
            inputs = compile_inputs(self._request, report_bindings=self._compilation.report_bindings,
                control_declarations=getattr(context, 'control_declarations', {}),
                control_replay=replay, node_groups=groups)
            lower = lower_action if original is None else revalidate_action
            compiled = lower(self._request, bounds=self._bounds, inputs=inputs)
            if not compiled.control_bindings or context.commit_control_bindings(
                    compiled.control_bindings, bounds=self._bounds):
                return compiled
        raise DataflowError('CAPACITY_PENDING', 'Concurrent execution declaration binding is busy', retryable=True)

    def _bind_source_access(self, snapshots, *, historical_splits=None):
        """Refresh actual deployment access without rewriting source history."""
        from dataclasses import replace
        from demiflow.execution.hosts.configuration import source_access_domains
        from demiflow.execution.hosts.capacity import source_access_bindings
        from demiflow.execution.contracts.dataflow import thaw_json
        from demiflow.execution.contracts.recovery_contract import identity
        declared = source_access_bindings()
        key = identity(['source-access-deployment-v1', self._action.action_id])
        original = self._action.context.journal.source_binding(key)
        if original is not None and original != (None if declared is None else thaw_json(declared)):
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original source deployment access binding changed')
        hosts, domains = source_access_domains(self._services.hosts, snapshots,
            store=self._store, bounds=self._bounds,
            deadline_ms=_startup_remaining(self._preparation_deadline),
            provider=self._services.resources.provider,
            access_bindings=declared)
        if historical_splits is not None:
            for split in historical_splits:
                # Old plans used the literal local placeholder for every
                # source. Keep those sealed bytes, while actual placement
                # now consumes the freshly proved source-specific facts.
                if split.required_domain not in ('local', domains.get(split.source_id)):
                    raise DataflowError('SOURCE_CHANGED', 'Original source access domain changed')
        _startup_remaining(self._preparation_deadline)
        self._source_access_domains = domains
        if declared is not None:
            self._action.context.journal.bind_source(self._action.context.fence, key, thaw_json(declared))
        self._services = replace(self._services, hosts=hosts)

    def prepare(self) -> SealedExecution:
        if self._prepared:
            return self._sealed
        if self._closed or self._cancelled:
            raise DataflowError("CANCELLED", "execution is closed")
        _startup_remaining(self._preparation_deadline)
        self._check_stop()
        self._compilation = self._action.compilation_context()
        normalize_native_options(self._request.arguments.get("native_options"),
                                 operation_kind=self._request.kind)
        execution_config = getattr(self._action.context, 'execution', None)
        self._source_access_domains = None
        existing = self._action.context.journal.source_binding(self._action.action_id + "-dataflow-sealed")
        completed_live_nodes = []
        # A native caller may seal a fully validated plan before starting the
        # first attempt. That original journal binding is already authoritative:
        # load it exactly as on resume instead of compiling a second plan.
        # start() still requires original cut proof for an actual replay.
        if existing is not None:
            from ..seal.plan import load_dataflow
            from .control_residency import verify_replay_programs
            graph, physical, sealed = load_dataflow(self._action.context.directory,
                self._action.action_id, store=self._store, bounds=self._bounds)
            _startup_remaining(self._preparation_deadline)
            self._bind_source_access(physical.sources, historical_splits=physical.splits)
            replay_compiled = self._compile_execution_controls(graph)
            if self._action.record['result'] is None:
                from ..hosts.configuration import validate_local_read_access
                validate_local_read_access(graph, self._services.hosts)
                _check_request_transport(graph, execution_config)
            from demiflow.execution.seal.program_identity import validate_shared_actor_binding
            validate_shared_actor_binding(self._request, graph, bounds=physical.bounds)
            from demiflow.execution.seal.plan import validate_literal_schema_replay
            validate_literal_schema_replay(self._request, graph, bounds=self._bounds,
                                          compiled=replay_compiled)
            from demiflow.execution.seal.plan import validate_execution_binding
            validate_execution_binding(self._request, graph)
            completed_live_nodes, self._unverified_business_import = verify_replay_programs(
                self._action, graph, physical, sealed, store=self._store, bounds=self._bounds,
                deadline=self._preparation_deadline, hosts=self._services.hosts)
        else:
            compiled = self._compile_execution_controls()
            from ..hosts.configuration import validate_local_read_access
            validate_local_read_access(compiled.graph, self._services.hosts)
            _check_request_transport(compiled.graph, execution_config)
            if self._compilation.admit_compiled is not None:
                compiled = self._compilation.admit_compiled(self._request, compiled, bounds=self._bounds)
            graph = stage_dataflow_programs(compiled, action=self._action, store=self._store,
                                            bounds=self._bounds, worker_mode=self._policy.worker_mode)
            # 06 owns the authenticated program_loads projection. Preserve
            # this exact staged graph for both physical compile passes/seal.
            snapshots, splits, source_declarations = [], [], []
            for declaration in compiled.declarations:
                if declaration.source_spec is None:
                    continue
                _startup_remaining(self._preparation_deadline)
                snapshot = snapshot_source(declaration.source_spec, action=self._action,
                                           store=self._store, bounds=self._bounds,
                                           source_id=declaration.occurrence_id, policy=self._policy)
                snapshots.append(snapshot)
                source_declarations.append(declaration)
                _startup_remaining(self._preparation_deadline)
            self._bind_source_access(tuple(snapshots))
            for snapshot, declaration in zip(snapshots, source_declarations):
                _startup_remaining(self._preparation_deadline)
                source_splits = plan_source_splits(snapshot, declaration.source_spec,
                    target_partitions=self._policy.default_partitions, bounds=self._bounds,
                    required_domain=self._source_access_domains[snapshot.source_id])
                splits.extend(source_splits)
            from ...planning.dataflow_relational_regions import source_read_bindings
            constants_ref = resolve_execution_constants(
                graph, action=self._action, store=self._store, bounds=self._bounds, policy=self._policy,
                column_bindings=source_read_bindings(graph, snapshots, bounds=self._bounds))
            _startup_remaining(self._preparation_deadline)
            from ..storage.segments import finite_spool_storage_bound
            def check_compilation_deadline():
                if time.monotonic() >= self._preparation_deadline:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Physical plan search exceeded the startup deadline')

            physical = compile_physical_dataflow(
                graph, tuple(snapshots), tuple(splits), policy=self._policy, hosts=self._services.hosts,
                bounds=self._bounds, constants_ref=constants_ref,
                finite_spool_bound=finite_spool_storage_bound, check_deadline=check_compilation_deadline,
                source_domains=self._source_access_domains,
                execution=execution_config,
                node_groups=execution_config.node_groups if execution_config is not None else {})
            from ..contracts.relational_region import JOIN_PROBE_SUFFIX, KEY_BATCH_ARROW_SUFFIX
            context = self._action.context
            if (physical.operator_checkpoint is None
                    and any(s.stage_id.endswith((KEY_BATCH_ARROW_SUFFIX, JOIN_PROBE_SUFFIX)) for s in physical.stages)
                    and 'checkpoint_rows' not in context.explicit_limits
                    and self._policy.checkpoint_rows == context.limits['checkpoint_rows']
                    and self._policy.checkpoint_rows < context.limits['checkpoint_unconfirmed_rows']):
                # Co-located deterministic scans can use the already authorized
                # source window. Explicit cuts and unconfirmed limits remain binding.
                from dataclasses import replace
                self._policy = replace(self._policy, checkpoint_rows=context.limits['checkpoint_unconfirmed_rows'])
                physical = compile_physical_dataflow(graph, tuple(snapshots), tuple(splits), policy=self._policy,
                    hosts=self._services.hosts, bounds=self._bounds, constants_ref=constants_ref,
                    finite_spool_bound=finite_spool_storage_bound, check_deadline=check_compilation_deadline,
                    source_domains=self._source_access_domains,
                    execution=execution_config,
                    node_groups=execution_config.node_groups if execution_config is not None else {})
            from demiflow.execution.seal.plan import build_dataflow_identity_bridge
            from ..contracts.dataflow import thaw_record_value
            bridge = None
            if self._compilation.report_digest:
                bindings = {binding['report_node_id']: thaw_record_value(binding)
                            for binding in compiled.report_bindings}
                if len(bindings) != len(compiled.report_bindings):
                    raise DataflowError('INVALID_CONTRACT', 'Report identity bindings contain duplicate node IDs')
                bridge = build_dataflow_identity_bridge(graph,
                    report_digest=self._compilation.report_digest, bindings=bindings)
            _startup_remaining(self._preparation_deadline)
            sealed = seal_dataflow(self._action, graph, physical, store=self._store, identity_bridge=bridge,
                                   observation_labels=compiled.observation_labels)
        # Preserve the sealed plan; current execution budgets only intersect
        # its original ceilings. The same store/journal/allocator retain ownership.
        from dataclasses import replace
        from demiflow.execution.hosts.configuration import NativeBudgetGuard
        from demiflow.execution.scheduler.native_limits import intersect_bounds, intersect_native_limits
        self._bounds = intersect_bounds(physical.bounds, self._bounds)
        # No delivery exists before prepare/start. Install the intersected live
        # ceiling, including the remaining timeout on a resumed host attempt.
        self._exchange = DeliveryExchange(bounds=self._bounds, physical=physical, store=self._store)
        self._exchange.prepare_routes(graph, remote_ready=bool(self._services.peer_control_hosts))
        self._native_limits = intersect_native_limits(physical.policy.native_limits, self._native_limits)
        self._native_guard = NativeBudgetGuard(self._native_limits)
        limits = [v for v in (self._active_worker_limit, physical.policy.max_active_workers) if v is not None]
        self._active_worker_limit = min(limits) if limits else None
        live_policy = replace(physical.policy, native_limits=self._native_limits,
                              max_active_workers=self._active_worker_limit)
        self._services = replace(self._services, bounds=self._bounds, policy=live_policy)
        if graph.sources or any('control_declaration_id' in node.kernel.configuration for node in graph.nodes):
            execution_shares = self._action.context.get_execution_shares(bounds=self._bounds)
            execution_shares.register_action(self._action.action_id, graph, physical)
            self._services = replace(self._services, execution_shares=execution_shares)
        self._store.bind_driver_bounds(self._bounds)
        self._services.journal_service.bind_bounds(self._bounds)
        self._check_stop()
        from demiflow.execution.scheduler.dataflow_publication_budget import PublicationReservation
        publication_reservation = PublicationReservation.from_physical(graph, physical)
        if any(node.kernel.configuration.get('target_kind') == 'datasink'
               and 'completion_barrier' in node.kernel.configuration for node in graph.nodes):
            # The original target instance spans start, publication and ACK.
            # Its publication grant therefore coexists with every worker phase.
            publication_reservation.scoped = False
        self._prepare_sinks(graph)
        self._graph = graph
        # The legacy graph declaration measures cut_rows in source ordinals.
        # Its broadcast/router/tag rows are transport copies of those inputs,
        # not additional units of that policy. Derive this only from the
        # authenticated sealed graph, including on recovery; do not recompile
        # history or introduce a second checkpoint counter.
        self._checkpoint_source_rows_only = any(
            node.kind == 'terminal' and 'graph_result' in node.kernel.configuration
            for node in graph.nodes)
        self._physical = physical
        self._policy = live_policy
        from .control_residency import DriverControlResidency, bind_control_budget
        control_budget = bind_control_budget(self._action.context, physical=physical,
            actual_execution=self._action.context.execution, reservation=publication_reservation,
            hosts=self._services.hosts)
        self._control_residency = DriverControlResidency(self, control_budget)
        self._services.journal_service.bind_control_budget(control_budget)
        self._services.journal_service.bind_control_ingress(self._control_residency)
        self._services.journal_service.bind_recovery_policy(physical.policy)
        self._sealed = sealed
        from demiflow.execution.seal.plan import sealed_service_placements
        placements = sealed_service_placements(graph, physical, store=self._store)
        from ..contracts.dataflow_codec import runtime_scope_id
        self._scheduler = DataflowScheduler(physical, resources=self._services.resources, sealed=sealed,
            placements=placements, publication_reservation=publication_reservation,
            hosts=self._services.hosts, bounds=self._bounds, policy=live_policy,
            source_domains=self._source_access_domains,
            scope_id=runtime_scope_id(physical.plan_id, self._attempt()), action_id=self._action.action_id,
            execution_shares=self._services.execution_shares)
        budget_projections = {node.occurrence_id: node.kernel.configuration['resource_budget']
                              for node in graph.nodes if 'resource_budget' in node.kernel.configuration}
        if budget_projections:
            from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration

            self._services.journal_service.bind_resource_budget_declarations(
                {occurrence: ResourceBudgetDeclaration(**projection)
                 for occurrence, projection in budget_projections.items()},
                scope_id=self._scheduler.scope_id, plan_revision=physical.plan_revision)
        from functools import partial
        from types import MappingProxyType
        from demiflow.execution.operator_bindings.work import bind_driver_services
        from demiflow.execution.journal.driver_operator_ports import (
            operator_ports, bind_operator_bindings, reserve_received_storage,
        )
        from demiflow.execution.outputs.object_sink import bind_object_outputs, object_reference_name
        from demiflow.execution.storage.temporary_bytes import owned_temporary_bytes
        from demiflow.execution.contracts.dataflow_codec import image_request_budget
        authority = self._services.journal_service
        bind_driver_services(graph.nodes, action_id=self._action.action_id,
            limits=MappingProxyType({'max_requests': self._action.context.limits['max_requests']}),
            bind_request_budgets=partial(authority.bind_request_budget_declarations,
                scope_id=self._scheduler.scope_id, plan_revision=physical.plan_revision),
            request_workspace=authority.request_declaration_workspace,
            bounds=self._bounds, ports=operator_ports(authority),
            bind_operator_bindings=partial(bind_operator_bindings, authority),
            action_kind=self._action.declaration.get('kind'), replaying=self._action.replaying,
            managed=self._compilation.managed,
            object_reference_name=partial(object_reference_name, self._action),
            read_artifact=self._store.read,
            temporary_bytes=partial(owned_temporary_bytes, self._action.context),
            persist_received=self._action.context.persist_admitted_effect,
            bind_object_outputs=partial(bind_object_outputs, self._action, self._sinks,
                                        store=self._store, bounds=self._bounds),
            reserve_storage=partial(reserve_received_storage, self._action),
            effect_watermark=partial(self._action.context.journal.budget_consumed,
                                     image_request_budget(self._action.action_id)),
            driver_operation_workspace=authority.driver_operation_workspace)
        from demiflow.execution.journal.dataflow_authority import bind_batch_contracts
        bind_batch_contracts(authority, graph, physical)
        if self._action.record['result'] is None:
            from demiflow.execution.storage.owned_content import prepare_external_bindings
            _startup_remaining(self._preparation_deadline)
            prepare_external_bindings(self._action, graph=graph, hosts=self._services.hosts,
                store=self._store, bounds=self._bounds, deadline=self._preparation_deadline,
                provider=self._services.resources.provider)
            _startup_remaining(self._preparation_deadline)
        if physical.operator_checkpoint is None:
            self._checkpoint = DataflowCheckpointCoordinator(self._action, physical, store=self._store,
                driver_service=self._services.journal_service)
        else:
            from .operator_execution import activate
            activate(self)
        if (physical.operator_checkpoint is None and physical.checkpoint_storage_bytes is not None
                and self._action.record['result'] is None):
            self._action.context.journal.reserve_checkpoint_plan(self._fence(), self._action.action_id,
                physical_digest=physical.plan_id)
        barriers = tuple(node for node in graph.nodes if 'completion_barrier' in node.kernel.configuration)
        self._graph_write = None
        if barriers:
            from demiflow.execution.outputs.write_operator import GraphWriteService
            self._graph_write = GraphWriteService(self, barriers, publication_bytes=publication_reservation.bytes)
            self._services.journal_service.bind_graph_write(self._graph_write)
            # Original write scopes must settle before parent recovery can
            # retire their candidate material, including completed-live replay.
            # An unresolved write also prevents any fresh target startup hook.
            self._graph_write.preflight_recovery()
            self._graph_write.start()
        if graph.jobs:
            from .fit import FitDependencies
            from ..checkpoint.fit_inputs import publish_independent_training_input
            self._fit = FitDependencies(action=self._action, services=self._services, graph=graph,
                    physical=physical, sealed=sealed, scheduler=self._scheduler, check_stop=self._check_stop,
                    deadline=self._began_at + self._bounds.timeout_ms / 1000,
                    independent_input=(partial(publish_independent_training_input, self)
                        if self._operator_checkpoint is not None else None))
            if self._graph_write is not None:
                self._graph_write.retain_output = self._fit.retain_graph_output
                self._graph_write.confirm_output = self._fit.confirm_graph_output

        if completed_live_nodes:
            # A final result belongs to the original journal, not the released
            # live registry. Authenticate finality through its original native
            # protocol before admitting a code-only check. No non-final
            # live program is resumed and no replacement actor is constructed.
            image = None
            if self._operator_checkpoint is not None:
                from .operator_execution import require_final_live_result
                require_final_live_result(self)
            else:
                image = self._checkpoint.recover(sinks=self._sinks)
                if image is None or not image.cut.final:
                    raise DataflowError('INCOMPATIBLE_HISTORY',
                                        'attempt-only live program has no final ACKed result')
            from ..seal.plan import verify_completed_live_program
            current_declarations = replay_compiled.declarations
            declarations = {d.occurrence_id: d for d in current_declarations}
            for node, expected_pin in completed_live_nodes:
                verify_completed_live_program(node.program_ref,
                    expected_pin=expected_pin,
                    declaration=declarations.get(node.occurrence_id), store=self._store, bounds=self._bounds)
            self._verified_completed_image = image
        _startup_remaining(self._preparation_deadline)
        self._prepared = True
        return sealed

    def _prepare_sinks(self, graph):
        """Use each original sealed sink identity, including the action result."""
        from demiflow.execution.outputs.sinks import make_sink_adapter
        specs, terminals = {}, []
        for node in graph.nodes:
            if node.kind != 'terminal':
                continue
            spec = node.kernel
            sink_id = spec.configuration.get('sink_id', spec.kind)
            if type(sink_id) is not str or not sink_id or sink_id in specs:
                raise DataflowError('INVALID_CONTRACT', 'Sealed terminal sinks need unique original identities')
            specs[sink_id] = spec
            if spec.kind == self._request.kind:
                terminals.append(sink_id)
        if len(terminals) != 1:
            raise DataflowError('INVALID_CONTRACT', 'Action result requires its unique sealed terminal')
        self._terminal_sink_id, = terminals
        for sink_id, spec in specs.items():
            self._sinks[sink_id] = make_sink_adapter(spec, services=self._services)

    def _verify_initial_replay(self):
        """Compose existing domain proofs without replacing a missing row cut."""
        writes = self._graph_write.verify_recovery(None) if self._graph_write is not None else False
        if self._fit is None:
            return writes
        from demiflow.execution.journal.dataflow_stage_facts import iter_graph_write_facts
        occurrences = {node.occurrence_id: node.kernel.configuration['commit_scope']
                       for node in self._graph.nodes if 'completion_barrier' in node.kernel.configuration}
        facts = iter_graph_write_facts(self._action.context.journal, self._action.action_id,
                                      occurrences, bounds=self._bounds)
        try:
            for fact in facts:
                # A fit receipt never authorizes a prior whole write or bypasses
                # an unresolved child write. Batch replay still needs 12's proof.
                if occurrences[fact['occurrence_id']] == 'whole' or fact['status'] != 'acked' or not writes:
                    raise DataflowError('INCOMPATIBLE_HISTORY',
                                        'Initial fit recovery cannot bypass an original write scope')
        finally:
            facts.close()
        return self._fit.verify_initial_replay()

    # -- E004 start -------------------------------------------------------
    def start(self) -> None:
        if self._started:
            return
        if not self._prepared:
            raise DataflowError("INVALID_CONTRACT", "start requires prepare")
        if self._closed or self._cancelled:
            raise DataflowError("CANCELLED", "execution is closed")
        self._check_stop()
        if self._confirmed_readonly:
            from .confirmed import start_confirmed_execution
            start_confirmed_execution(self)
            return
        # Both selections use the same already fixed mandatory control lanes.
        # Unknown owner shapes are unavailable from the outset, never a flag
        # set after an exporter is already holding memory.
        if self._services.diagnostics and self._action.record['result'] is None:
            from .control_residency import diagnostic_shapes_proven
            if diagnostic_shapes_proven(self):
                from ..journal.driver_diagnostics import start_driver_diagnostics
                config = self._action.context.execution
                self._driver_diagnostics = start_driver_diagnostics(self._action.context,
                    action_id=self._action.action_id, occurrences=tuple(node.occurrence_id for node in self._graph.nodes),
                    budget=self._control_residency.budget, capacity_bytes=self._services.diagnostic_buffer_bytes,
                    probabilities=self._services.diagnostics,
                    target=config.diagnostics_root or self._action.context.directory)
        from functools import partial
        from demiflow.execution.hosts.endpoints import batch_business_commands
        self._terminal = TerminalSubscription(self._bounds, self._exchange,
            batch_commands=partial(batch_business_commands, self._endpoints.values()), store=self._store)
        from ..hosts.transport_identity import control_transport_endpoint
        controller = control_transport_endpoint(self._action.context, action_id=self._action.action_id,
            bounds=self._bounds, deadline_ms=self._bounds.timeout_ms)
        self._terminal.bind_transport(controller, bounds=self._bounds,
            shared_min_bytes=self._services.exchange_shared_min_bytes, deadline_ms=self._bounds.timeout_ms)
        self._controller_transport = self._terminal.transport
        budget = {"cpu_millis": max(1, int(sum(h.logical_resources.get('cpu_millis', 0)
                                             for h in self._services.hosts))),
                  "memory_bytes": self._bounds.max_resident_bytes,
                  "max_workers": self._active_worker_limit or sum(stage.replica_max for stage in self._physical.stages)}
        from demiflow.execution.contracts.dataflow import sealed_execution_ceilings
        ceilings = sealed_execution_ceilings(self._graph)
        if 'cpu_millis' in ceilings:
            budget['cpu_millis'] = min(budget['cpu_millis'], ceilings['cpu_millis'])
            largest = max(stage.profile.requests['cpu_millis'] for stage in self._physical.stages)
            if largest > budget['cpu_millis']:
                raise DataflowError('RESOURCE_INFEASIBLE', 'native worker profile exceeds sealed CPU ceiling')
        gpu_budget = int(sum(host.logical_resources.get('gpu', 0) for host in self._services.hosts))
        if gpu_budget:
            budget['accelerator_gpu'] = gpu_budget
        if self._fit:
            self._scheduler.bind_job_capacity(budget, self._services.job_gpu)
        from demiflow.execution.hosts.configuration import resource_scope_binding
        self._services.resources.state.operation_scope = self._scheduler.scope_id
        self._services.resources.state.open_scope(self._fence(), ResourceScope(
            self._scheduler.scope_id, self._run_id(),
            resource_scope_binding(self._services.resources, self._policy, attempt=self._attempt()),
            self._fence(), budget))
        self._scope_open = True
        self._restore_image = self._verified_completed_image or (self._checkpoint.recover(sinks=self._sinks,
                initial_replay=self._verify_initial_replay)
            if self._action.replaying and self._checkpoint is not None else None)
        if self._operator_checkpoint is not None and self._action.replaying:
            from .operator_execution import prepare_recovery
            if prepare_recovery(self):
                self._started = True
                return
        if self._restore_image is not None:
            pub = (self._publication(self._restore_image)
                   if self._terminal_sink_id in self._restore_image.confirmed_sinks else None)
            if pub is not None:
                self._terminal_seen = pub["manifest"]["total_rows"]
                self._terminal.restore(pub, store=self._store,
                    work_outputs=self._checkpoint.confirmed_terminal_work(self._restore_image, self._terminal_sink_id))
            elif self._restore_image.cut.final:
                raise DataflowError('CORRUPT_ARTIFACT', 'Final recovery lacks the actual terminal publication')
            if (self._restore_image.cut.final or
                    pub is not None and self._limit is not None and self._limit > 0
                    and pub["manifest"]["total_rows"] >= self._limit):
                self._started = True
                self._set_result(self._restore_image)
                return
            from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA
            if self._restore_image.schema not in (RECOVERY_IMAGE_SCHEMA,
                    'demiflow.dataflow_recovery_image.v6', 'demiflow.dataflow_recovery_image.v7'):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Continuing this action needs original logical work recovery evidence. Start a new run.')
            self._restore_node_metrics(self._restore_image)
            self._last_checkpoint_rows, self._last_checkpoint_outputs = self._checkpoint_frontiers()
            self._verify_restored_actor_images()
        # Only the authenticated final-result branch above may bypass this
        # gate. An old run without kernel images still has no proof that its
        # paid calls used stable work identities; never infer that version
        # from an empty recovery image or from the current worker code.
        from ..contracts.dataflow_kinds import kinds_with, require_native_work_identity
        if any(node.kernel.kind in kinds_with('instance') for node in self._graph.nodes):
            require_native_work_identity(self._physical)
        if self._graph_write is not None:
            self._graph_write.verify_recovery(self._restore_image)
        # A journal-authenticated completed result above needs no original
        # carrier. Continuing execution does: prepare retained the sealed
        # policy, while services/hosts were assembled for the current request.
        # Never start those hosts under another provider's physical contract.
        from ..contracts.relational_region import KEY_SQL_SUFFIX, SQL_PREFIX, TYPED_JOIN_SQL_SUFFIX
        if any(stage.stage_id.startswith(SQL_PREFIX) or stage.stage_id.endswith((KEY_SQL_SUFFIX, TYPED_JOIN_SQL_SUFFIX))
               for stage in self._physical.stages):
            raise DataflowError('INCOMPATIBLE_HISTORY',
                                'This action requires retired SQL matching. Start a new run to compute more rows.')
        if self._unverified_business_import is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                                'Original seal cannot verify a project import. Start a new run to compute more rows.',
                                context={'import': self._unverified_business_import})
        providers = {host.provider for host in self._services.hosts}
        if providers != {self._physical.policy.provider}:
            raise DataflowError("INCOMPATIBLE_HISTORY",
                                "continuing sealed execution requires its original provider",
                                context={"sealed_provider": self._physical.policy.provider,
                                         "host_providers": sorted(providers)})
        # This runner keeps its participants alive through the same cut. Never
        # promise phased residency then leave an unstarted participant forever
        # pending. Check before any business activation.
        self._configure_phases()
        # Restore original parked custody before 01 verifies disposal of old
        # direct pins. This creates no worker or source grant; the first
        # business activation remains below the run-wide recovery gate.
        if self._graph.sources:
            self._assert_source_window_recovery()
        if self._durable_residency is None:
            self._restore_completed_channels()
        # Recovery verification and channel restoration returned; their decode
        # buffers are gone. Keep actual restored maps and all independent
        # owners before admitting K1's original physical binding workspace.
        if self._control_residency is not None:
            self._control_residency.finish_control_step()
        self._launch_phase()
        self._started = True
        self._state = "running"
        self._checkpoint_at = time.monotonic()

    def _verify_restored_actor_images(self):
        """Validate original images in a temporary scope before K1 admission."""
        # Validate all actor images before ANY participant executes again.
        # A completed final result is safe to read without recreating actors.
        from demiflow.execution.contracts import state_codec
        from demiflow.execution.storage.streams import read_kernel_image
        from ..contracts.dataflow_codec import compute_participant_id
        from demiflow.execution.contracts.recovery_contract import identity
        partitions = {compute_participant_id(stage.stage_id, partition): partition
                      for stage in self._physical.stages for partition in stage.partitions}
        if self._restore_image.schema == 'demiflow.dataflow_recovery_image.v6':
            partitions = {item.participant_id: self._restore_image.cut.work_specs[item.work_id].partition_id
                          for item in self._restore_image.contributions}
        transforms = {n.occurrence_id for n in self._graph.nodes if n.kind == "transform"}
        terminal_inputs = {edge.edge_id for edge in self._graph.edges
                           if edge.consumer in self._graph.terminals}
        from demiflow.execution.checkpoint.residency import participants_for
        residency = self._checkpoint.residency or {}
        retired = set(residency.get('completed_stages', ()))
        if residency.get('phase_complete'):
            retired.update(residency['active_stages'])
        retired_ids = set(participants_for(self._physical, retired))
        if residency.get('schema') in ('demiflow.durable_residency.v2', 'demiflow.durable_residency.v3'):
            from demiflow.execution.checkpoint.residency import member_partitions, participant_ids
            parts = member_partitions(self._physical, residency, 'completed')
            if residency['phase_complete']:
                parts |= member_partitions(self._physical, residency, 'active')
            retired_ids = set(participant_ids(self._physical, parts))
        for contribution in self._restore_image.contributions:
            if (contribution.completion_ref is not None
                    and self._restore_image.completed_work.get(contribution.work_id)
                        == contribution.completion_ref):
                # A v7 natural completion can retain actual operator state
                # as evidence. Its work is already complete, so this state
                # is never hydrated or required to resume an actor.
                continue
            # Older iterator-close cuts can mark the terminal's input
            # closed while a finite kernel still has an unproduced suffix.
            # This is not evidence of satisfying the declared action: the
            # completed/limit-satisfied branch above already handled that.
            # Refuse before any participant starts, rather than replaying
            # these closures as proof of a new final publication.
            frontier_ref = contribution.operator_states.get(identity(
                ['worker-frontier', partitions[contribution.participant_id]]))
            if frontier_ref is not None:
                frontier = json.loads(b''.join(self._store.read(
                    frontier_ref, max_bytes=self._bounds.max_state_bytes)))
                if terminal_inputs.intersection(frontier.get('closed_inputs', ())):
                    raise DataflowError('INCOMPATIBLE_HISTORY',
                        'incomplete action closed its terminal input without satisfying its declared demand')
            if contribution.participant_id in retired_ids:
                continue  # Its original ACKed output is restored, not its actor.
            for occ, ref in contribution.operator_states.items():
                if occ not in transforms or ref is None:
                    continue
                image = state_codec.loads(read_kernel_image(self._store, ref, self._bounds,
                    occurrence=occ, partition=partitions[contribution.participant_id]),
                    max_bytes=self._bounds.max_state_bytes)
                for state in [image.get('state'), *(image.get('worker_states') or [])]:
                    if state and state.get("mode") == "nonrecoverable":
                        raise DataflowError("INCOMPATIBLE_HISTORY", "actor state cannot resume: " + state["reason"],
                                            context={"occurrence_id": occ})

    def _assert_source_window_recovery(self):
        """Authenticate selected progress and run custody before any source lease.

        13 owns original material evidence; 01 owns the entry snapshot and the
        same run's 07 gate. Confirmed result reads returned earlier in start.
        """
        image = self._restore_image
        if image is not None:
            self._checkpoint.assert_source_window_recovery(image)
        self._action.context.confirm_source_window_recovery()
        if image is None and self._checkpoint is not None:
            self._checkpoint.assert_source_window_recovery(None)

    def _configure_phases(self):
        from demiflow.execution.scheduler.residency import pack_finite_phases
        stages = self._stage_order()
        if self._physical.chunk_policies:
            from .chunk_domains import initialize
            initialize(self)
        if all(self._work_completed(stage, partition) for stage in stages for partition in stage.partitions):
            # A crash after a non-final ACK may leave only final publication.
            # No original business owner is needed to confirm those same facts.
            self._phases = (tuple(stage.stage_id for stage in stages),)
            return
        def phase_fits(phase):
            group = [s for s in stages if s.stage_id in phase]
            try:
                self._scheduler.place_hosts(self._instance_demands(group))
            except DataflowError as exc:
                if exc.code == 'CAPACITY_PENDING' and exc.retryable:
                    return True  # Static layout is legal; launch waits on actual capacity.
                if exc.code != 'RESOURCE_INFEASIBLE':
                    raise
                return False
            return True
        fits = phase_fits(tuple(stage.stage_id for stage in stages))
        prior = None if self._checkpoint is None else self._checkpoint.residency
        durable = any(edge.mode == 'durable_incremental' for edge in self._physical.exchanges)
        # An ordered union cannot consume its live input until its finite
        # prefix reaches EOI. Borrowed finite owners require the same ordering.
        finite_consumers = {edge.consumer for edge in self._graph.edges
            if any(spec.edge_id == edge.edge_id and spec.mode == 'finite_sealed'
                   for spec in self._physical.exchanges)}
        needs_prefix = any(n.kernel.kind == 'union' and n.kernel.configuration.get('ordered')
               and n.occurrence_id in finite_consumers
            or n.kernel.configuration.get('completion_barrier') == 'authenticated_finite_input'
            for n in self._graph.nodes)
        independent_phases = self._operator_checkpoint is not None and (not fits or needs_prefix)
        if (not durable and prior is not None and prior.get('schema') in (
                'demiflow.durable_residency.v1', 'demiflow.durable_residency.v2', 'demiflow.durable_residency.v3')):
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Original parked partition history has no sealed durable handoff; start a new run')
        if independent_phases or durable and (not fits or prior is not None and
                prior.get('schema') in ('demiflow.durable_residency.v1', 'demiflow.durable_residency.v2', 'demiflow.durable_residency.v3')):
            # Pure finite phases also retire through independent local heads;
            # they cannot wait for the legacy common cut to move the cohort.
            from demiflow.execution.action_driver.durable_residency import DurableResidency
            # Pure finite phases start a live memory cohort only after its
            # finite predecessors complete. That does not restore the live
            # iterator. Durable incremental handoffs can park such an owner
            # and still require an actual replayable source.
            if durable and any(source.replay == 'attempt_only' for source in self._physical.sources):
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'attempt-only source cannot park and restore within an action')
            if prior is not None:
                self._exchange.restore_finite(prior['finite_seals'])
            self._durable_residency = DurableResidency(self._physical, self._graph, self._exchange,
                bounds=self._bounds, prior=prior, image=self._restore_image,
                assert_recovered_custody=(None if self._checkpoint is None else self._checkpoint.assert_recovered_parked_custody),
                restore_outputs=None if self._chunk_domains or self._operator_checkpoint is not None else self._restore_completed_channels)
            self._phases = self._durable_residency.groups
            if self._operator_checkpoint is not None:
                from .operator_residency import select_initial_phase
                select_initial_phase(self)
            if self._chunk_domains:
                from .chunk_domains import next_phase
                selected = next_phase(self)
                if selected is not None:
                    self._durable_residency.active_index = selected
        else:
            self._phases = ((tuple(s.stage_id for s in stages),) if fits and prior is None and not needs_prefix and self._fit is None
                            else pack_finite_phases(self._physical, fits=phase_fits, prior=prior))
        # Preflight EVERY phase before business side effects.
        self._durable_peers_live = (durable and self._durable_residency is None
            and len(self._phases) == 1
            and set(self._phases[0]) == {s.stage_id for s in stages})
        for index, phase in enumerate(self._phases):
            group = [s for s in stages if s.stage_id in phase]
            members = (set(self._durable_residency.partition_groups[index])
                       if self._durable_residency is not None else {p for s in group for p in s.partitions})
            try:
                self._scheduler.place_hosts(self._instance_demands(group, members=members))
            except DataflowError as exc:
                if exc.code != 'CAPACITY_PENDING' or not exc.retryable:
                    raise
        if prior is not None and self._durable_residency is None:
            self._completed_stages = set(prior['completed_stages'])
            if prior['phase_complete']:
                self._completed_stages.update(prior['active_stages'])
            self._completed_stages.update(stage.stage_id for stage in stages
                if all(self._work_completed(stage, partition) for partition in stage.partitions))
            self._exchange.restore_finite(prior['finite_seals'])
            self._phase_index = next((i for i, group in enumerate(self._phases)
                if not set(group) <= self._completed_stages), len(self._phases))
            if self._phase_index == len(self._phases):
                raise DataflowError('CORRUPT_ARTIFACT', 'completed residency lacks final publication')

    def _launch_phase(self):
        if (self._stopping and not self._draining_operator_demand()) or self._cancelled:
            return
        phase_index = (self._durable_residency.active_index if self._durable_residency is not None else self._phase_index)
        # A durable handoff starts only after the original cut was ACKed and
        # every old owner was retired. K1/K2 admission performs no new business;
        # charging that idle boot time to the next checkpoint makes slow hosts
        # checkpoint one row and retire again on every launch.
        handoff_image = self._restore_image
        can_start_clock = (self._started and self._durable_residency is not None
            and handoff_image is not None and self._checkpoint.is_latest_image(handoff_image)
            and not handoff_image.cut.final
            and all(endpoint.logical_worker_identity[1] is None for endpoint in self._endpoints.values())
            and not self._by_partition
            and not self._lease_by_operation and self._checkpoint_progress() == 0)
        phase = self._phases[phase_index]
        if self._fit:
            self._waiting_for_fit = not self._fit.ready(phase,
                completed=self._confirmed_stage_ids(), image=self._restore_image)
            if self._waiting_for_fit:
                return
            self._checkpoint_at = time.monotonic()
        stages = [s for s in self._stage_order() if s.stage_id in phase]
        members = (set(self._durable_residency.partition_groups[phase_index])
                   if self._durable_residency is not None else {p for s in stages for p in s.partitions})
        pending = self._instance_demands(stages, members=members)
        chunk_compute = {sid for state in self._chunk_domains.values() for sid in state['stages'][1:]}
        whole = {partition: stage.stage_id for stage in stages for partition in stage.partitions
                 if partition in members and not self._work_completed(stage, partition)
                 and stage.stage_id not in chunk_compute}
        if self._control_residency is not None:
            self._control_residency.reserve_retained(whole)
        self._whole_pending = whole
        from demiflow.execution.scheduler.native_limits import admission_timeout_ms
        started = time.monotonic()
        deadline = started + admission_timeout_ms(self._policy) / 1000
        hosts = self._place_hosts_before_deadline(pending, deadline=deadline)
        from ..worker.checkpoint_budget import checkpoint_capture_cohort
        # Placement is still the original scheduler's decision. This bounded
        # descriptor cannot turn a planned-but-absent peer into a live owner;
        # capture starts only after _await_work_starts confirms this phase.
        self._phase_capture_cohort = (() if self._operator_checkpoint is not None else
            checkpoint_capture_cohort(self._graph, self._physical, members))
        ready = []
        waiting = DataflowError('CAPACITY_PENDING', 'Original worker resources are pending', retryable=True)
        while pending:
            self._check_stop()
            for stage, work in pending:
                try:
                    self._scheduler.enqueue(work)
                except DataflowError as exc:
                    if exc.code != 'CAPACITY_PENDING':
                        raise
                    break  # The original bounded queue drains before more descriptors enter.
            from .chunk_domains import capture_frontiers
            frontiers = capture_frontiers(self) if self._chunk_domains else {}
            choice = self._scheduler.choose(now_ms=self._services.clock_ms(), chunk_frontiers=frontiers)
            if choice.work is not None:
                work = choice.work
                stage = next(stage for stage, item in pending if item == work)
                try:
                    remaining_ms = _startup_remaining(deadline)
                    lease = self._scheduler.place(work, prepare=self._prepare_launch,
                        host_id=hosts[work.operation_id], deadline_ms=remaining_ms,
                        excluded_allocations=tuple(item[0].allocation_id for item in ready))
                except DataflowError as exc:
                    if not exc.retryable:
                        raise
                    waiting = exc
                else:
                    ready.append((lease, stage, work))
                    pending.remove((stage, work))
                    continue
            now = time.monotonic()
            if now >= deadline:
                conditions = [str(item) for item in waiting.context.get('conditions') or ()]
                raise DataflowError('CAPACITY_PENDING', ('Worker admission deadline exceeded before business activation'
                    + (': ' + ', '.join(conditions) if conditions else ''))[:1024], retryable=True,
                    context={'conditions': conditions}) from waiting
            if choice.reason != 'deficit_wait':
                time.sleep(min(.01 if now - started < 1 else .05, max(0, deadline - now)))
        if (can_start_clock and ready and self._restore_image is handoff_image
                and self._checkpoint.is_latest_image(handoff_image)
                and all(endpoint.logical_worker_identity[1] is None for endpoint in self._endpoints.values())
                and not self._by_partition
                and not self._lease_by_operation and self._checkpoint_progress() == 0
                and set(self._endpoints) == {lease.allocation_id for lease, _, _ in ready}):
            # Set this once, before the FIRST activation. Actor construction,
            # every activation and all later business still count against the
            # unchanged interval. Never move it past partly activated work.
            self._checkpoint_at = time.monotonic()
        # No logical work (including actor construction) may run before all
        # restricted physical pairs in this original cohort are confirmed.
        for lease, stage, demand in ready:
            self._activate(lease, stage, deadline_ms=_startup_remaining(deadline))
        self._probe_restricted_transports(ready, deadline=deadline)
        for lease, _, demand in ready:
            self._lease_by_operation[demand.operation_id] = lease
        self._dispatch_pending_whole(startup_deadline=deadline)
        if self._chunk_domains:
            return  # Chunk inputs have their original work/ref, not parked deliveries.
        if self._durable_residency is not None:
            for target in self._durable_residency.launched(self._endpoints, self._by_partition,
                    active_work_assignments=self._active_work_assignments()):
                self._idle.discard(target.worker_identity[0])
        else:
            # These are original ACKed producer tails, not a restarted producer.
            # The consumer's restored channel ledger makes repeat EOI idempotent.
            for target, command in self._exchange.replay_edge_eoi(self._by_partition, self._physical.exchanges):
                target.send_business(command)
            for target, command in self._exchange.replay_stopped_outputs(self._by_partition, self._physical.exchanges):
                target.send_business(command)
        for spec in self._physical.exchanges:
            seal = self._exchange.finite_seals.get(spec.channel_id)
            if seal is not None:
                self._deliver_finite(spec, seal)

    def _place_hosts_before_deadline(self, pending, *, deadline):
        while True:
            self._check_stop()
            _startup_remaining(deadline)
            try:
                result = self._scheduler.place_hosts(pending)
            except DataflowError as exc:
                if exc.code != 'CAPACITY_PENDING' or not exc.retryable:
                    raise
                if time.monotonic() >= deadline:
                    raise
                self._poll_control(min(deadline, time.monotonic() + .01))
                time.sleep(min(.01, max(0, deadline - time.monotonic())))
            else:
                _startup_remaining(deadline)
                return result

    def _whole_runnable_cohort(self):
        """Select logical work only when its live memory routes can progress."""
        from ..exchange.streams import exchange_stream_targets
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        owners = {part: stage.stage_id for stage in stages.values() for part in stage.partitions}
        free = []
        active = set()
        for endpoint in self._endpoints.values():
            view = endpoint.execution_view()
            if not view.activated:
                continue
            if endpoint.logical_worker_identity[1] is None:
                free.append(frozenset(view.lease.partition_ids))
            else:
                active.add(self._works[endpoint.logical_worker_identity[1][0]].partition_id)
        selected = set()
        for candidate in self._whole_pending:
            pending, group = [candidate], set()
            runnable = True
            while pending and runnable:
                part = pending.pop()
                if part in active or part in selected or part in group:
                    continue
                if part not in self._whole_pending:
                    runnable = self._work_completed(stages[owners[part]], part)
                    continue
                group.add(part)
                source_domain = next((domain for domain, state in self._chunk_domains.items()
                                      if owners[part] == state['stages'][0]), None)
                if source_domain is not None:
                    work = self._initial_work(stages[owners[part]], part)
                    state = self._chunk_domains[source_domain]
                    split = self._physical.chunk_policies[source_domain].source_split_ids.index(work.source_split_ids[0])
                    if (split != state['next_source'][0] or state['next_delivery'] < (split, 0)
                            or any(owners[member] == owners[part] for member in active)):
                        runnable = False
                        break
                for edge in self._physical.exchanges:
                    if (edge.chunk_domain_id is not None
                            or set(edge.producer_partitions).intersection(edge.consumer_partitions)):
                        continue
                    if (part in edge.consumer_partitions and edge.mode == 'finite_sealed'
                            and edge.channel_id not in self._exchange.finite_seals):
                        runnable = False
                        break
                    if edge.mode != 'memory_incremental':
                        continue
                    if part in edge.producer_partitions:
                        pending.extend(exchange_stream_targets(edge, part))
                    if part in edge.consumer_partitions and edge.routing == 'forward':
                        pending.extend(producer for producer in edge.producer_partitions
                            if part in exchange_stream_targets(edge, producer))
            if runnable and _physical_slots_cover(free, selected | group):
                selected.update(group)
        return tuple(self._fixed_whole_work(stages[self._whole_pending[part]], part)
                     for part in self._whole_pending if part in selected)

    def _fixed_whole_work(self, stage, partition):
        """Freeze reliable input refs before the original scheduler sees work.

        A resumed member keeps its exact authenticated work and input order.
        New finite seals come from 11; a parked input without 13's original
        typed carrier remains pending rather than becoming an empty input.
        """
        from dataclasses import replace
        work = self._initial_work(stage, partition)
        image = self._restore_image
        original = None
        if image is not None:
            from .restore_index import member_work
            original = member_work(self, work)
        if original is not None:
            return self._checkpoint.validate_whole_work_inputs(original, image=image)
        parked = ({} if image is None else self._checkpoint.whole_parked_inputs(image, work,
            bounds=self._bounds, deadline=time.monotonic() + self._policy.control_timeout_ms / 1000))
        refs = self._exchange.whole_input_refs(work, parked_channels=parked)
        if self._control_residency is not None:
            self._control_residency.reserve_retained((work, refs), copies=3)
        if self._operator_checkpoint is not None:
            finite = {self._exchange.finite_seals[spec.channel_id] for spec in self._physical.exchanges
                if spec.mode == 'finite_sealed' and partition in spec.consumer_partitions
                and spec.channel_id in self._exchange.finite_seals}
            if any(ref not in finite for ref in refs):
                raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent work requires its original remote input adapter')
            return replace(work, input_refs=refs)
        return self._checkpoint.validate_whole_work_inputs(replace(work, input_refs=refs))

    def _dispatch_pending_whole(self, *, startup_deadline=None):
        """Reuse released physical slots; unscheduled partitions remain pending."""
        if (not self._whole_pending or self._cut is not None or self._checkpoint_requested
                or (self._stopping and not self._draining_operator_demand())
                or self._cancelled or self._publication_future is not None):
            return
        pending = {work.work_id: work for work in self._whole_runnable_cohort()}
        if not pending:
            return
        if (self._operator_checkpoint is None and any(work.source_split_ids for work in pending.values())
                and any(item['completion'].sources and not item['committed']
                        for item in self._pending_completions.values())):
            # Whole completion retains the consumed source prefix but does not
            # return its unconfirmed byte allowance. Until the original cut
            # acknowledges that prefix, a new runner cannot receive that same
            # allowance as if the previous source had consumed nothing.
            self.request_checkpoint()
            return
        stages = {stage.stage_id: stage for stage in self._physical.stages}
        if (len(pending) > 1 and not self._chunk_domains
                and not self._control_residency.reserve_cohort_completions(
                    tuple(pending.values()), graph=self._graph, physical=self._physical, stages=stages)):
            return
        deadline = (startup_deadline if startup_deadline is not None
                    else _startup_deadline(self._policy.control_timeout_ms))
        started = []
        enqueued = set()
        from .chunk_domains import capture_frontiers
        frontiers = capture_frontiers(self) if self._chunk_domains else {}
        while pending:
            self._check_stop()
            _startup_remaining(deadline)
            for work in pending.values():
                if work.work_id in enqueued:
                    continue
                stage = stages[work.stage_id]
                try:
                    self._scheduler.enqueue(ReadyWork(work=work,
                        resident_bytes=max(1, stage.resident_bytes, stage.profile.requests['memory_bytes'])))
                except DataflowError as exc:
                    if exc.code != 'CAPACITY_PENDING':
                        raise
                    break
                enqueued.add(work.work_id)
            choice = self._scheduler.choose(now_ms=self._services.clock_ms(), chunk_frontiers=frontiers)
            if choice.work is None:
                if choice.reason == 'deficit_wait':
                    # DRR advances its finite original byte deficit on each
                    # choose. No event or external resource can advance it;
                    # finish admitting the ready memory cohort before polling
                    # producer data with an as-yet-unbound consumer.
                    continue
                # Pending dispatch can depend on completion/capture/account
                # retirement performed by the outer control turn. Polling
                # events here cannot perform those transitions and can wait
                # for itself forever. Preserve the queued original demands.
                break
            ready, work = choice.work, choice.work.work
            if work is not None and work.chunk is not None:
                from .chunk_domains import dispatch_ready
                if not dispatch_ready(self, ready, frontiers=frontiers, startup_deadline=deadline):
                    break
                continue
            if work is None or pending.get(work.work_id) != work:
                raise DataflowError('FENCED', 'Whole dispatch received a different original scheduling demand')
            stage = stages[work.stage_id]
            host = self._place_hosts_before_deadline([(stage, ready)], deadline=deadline)[ready.operation_id]
            lease = self._scheduler.place(ready, prepare=self._prepare_launch,
                host_id=host, deadline_ms=_startup_remaining(deadline))
            # Every necessary physical shell was prepared and probed together.
            # A logical queue turn cannot silently grow that admitted cohort.
            if not self._endpoints[lease.allocation_id].execution_view().activated:
                raise DataflowError('FENCED', 'Whole dispatch lost its original prepared instance')
            if self._dispatch_work(lease, stage, work, chunk_frontiers=frontiers, startup_deadline=deadline) is False:
                self._scheduler.enqueue(ready)
                break
            del pending[work.work_id]
            del self._whole_pending[work.partition_id]
            started.append(work.work_id)
        if not started:
            return
        self._await_work_starts(started, deadline=deadline)
        self._bind_live_transport(deadline=deadline, starting=tuple(self._works[k] for k in started))
        if self._exchange.wait_routes:
            for work_id in started:
                allocation, _, epoch = self._phase_work_assignments[work_id]
                self._endpoints[allocation].send_business(dict(kind='activate_routes',
                    work_id=work_id, assignment_epoch=epoch))
        if self._durable_residency is not None and not self._chunk_domains:
            for work_id in started:
                allocation, _, _ = self._phase_work_assignments[work_id]
                self._exchange.bind_parked_consumer(self._endpoints[allocation],
                    (self._works[work_id].partition_id,))
        for spec in self._physical.exchanges:
            seal = self._exchange.finite_seals.get(spec.channel_id)
            if seal is not None:
                self._deliver_finite(spec, seal)
        if self._draining_operator_demand():
            # A recovered terminal can already be final. Its replacement will
            # never start to send the original close to these new producers.
            if self._restored_input_demands:
                producers = {self._works[w].partition_id: self._endpoints[self._phase_work_assignments[w][0]]
                             for w in started}
                for spec in self._physical.exchanges:
                    for target, command in self._exchange.close_satisfied_outputs(spec, producers):
                        target.send_business(command)
                        self._idle.discard(target.worker_identity[0])
            for work_id in started:
                allocation, _, _ = self._phase_work_assignments[work_id]
                self._stop_work(self._endpoints[allocation])
        else:
            self._resume_workers()

    def _deliver_finite(self, spec, seal):
        # Whole fixed inputs travel once in the original pending registration.
        # Only chunk routes still use the separate incremental notification.
        targets = {part: endpoint for part, endpoint in self._by_partition.items()
            if endpoint.logical_worker_identity[1] is not None
            and self._works[endpoint.logical_worker_identity[1][0]].chunk is not None}
        for target in self._exchange.deliver_finite(spec, seal, targets):
            self._idle.discard(target.worker_identity[0])

    def _retire_phase(self, image, *, chunk_next=None):
        if not self._checkpoint.is_latest_image(image):
            raise DataflowError('FENCED', 'Phase retirement requires the current original ACK')
        phase_index = (self._durable_residency.active_index if self._durable_residency is not None else self._phase_index)
        # ACK is durable before any live participant disappears. The original
        # contribution keeps its original cut/boot in every subsequent carrier.
        if any(endpoint.logical_worker_identity[1] is not None and endpoint.logical_worker_identity[1][0] in image.completed_work
               for endpoint in self._endpoints.values()):
            raise DataflowError('INVALID_CONTRACT', 'Phase retirement precedes original completed work release')
        released = tuple(work_id for work_id in self._scheduler.released_work_ids if work_id in image.completed_work)
        self._scheduler.complete_phase(commit_id=image.commit_id, completed_work_ids=released)
        if chunk_next is not None:
            if (not self._chunk_domains or self._durable_residency is None
                    or not self._checkpoint.is_latest_image(image)):
                raise DataflowError('FENCED', 'Chunk phase transfer requires the original current ACK')
            self._durable_residency.visited.update(self._durable_residency.partition_groups[phase_index])
            self._durable_residency.active_index = chunk_next
            next_index = chunk_next
            next_members = set(self._durable_residency.partition_groups[next_index])
        elif self._durable_residency is not None:
            self._durable_residency.committed(image, self._checkpoint.residency['phase_complete'],
                residency=self._checkpoint.residency, active_work_assignments=self._active_work_assignments())
            next_index = self._durable_residency.active_index
            next_members = set(self._durable_residency.partition_groups[next_index])
        else:
            self._completed_stages.update(self._phases[phase_index])
            self._phase_index += 1
            next_index = self._phase_index
            next_members = {p for stage in self._physical.stages
                            if stage.stage_id in self._phases[next_index] for p in stage.partitions}
        needed = {stage.stage_id: sum(p in next_members and not self._work_completed(stage, p)
                                     for p in stage.partitions)
                  for stage in self._physical.stages if stage.stage_id in self._phases[next_index]}
        from ..worker.checkpoint_budget import checkpoint_capture_cohort
        next_cohort = checkpoint_capture_cohort(self._graph, self._physical, next_members)
        required_restore = self._physical_restore_binding()
        keep = set()
        for allocation_id, endpoint in self._endpoints.items():
            view = endpoint.execution_view()
            stage_id = next((stage.stage_id for stage in view.assignment.stages
                if needed.get(stage.stage_id, 0) > 0
                and set(stage.partitions).intersection(next_members, view.lease.partition_ids)), None)
            last = self._last_released_work.get(allocation_id)
            binding = view.assignment.restore_index
            same_generation = required_restore is None or binding == required_restore
            if (same_generation and view.assignment.capture_cohort == next_cohort
                    and needed.get(stage_id, 0) > 0 and endpoint.logical_worker_identity[1] is None and last is not None
                    and image.completed_work.get(last[0]) == last[2]):
                keep.add(allocation_id)
                needed[stage_id] -= 1
        self._retire_phase_workers(keep, parked_images={key: image for key in self._endpoints})
        from .restore_index import release_unused
        release_unused(self)
        from ..storage.staging import recover_staging
        recover_staging(self._request.action, bounds=self._bounds)
        self._active_worker_allocations.intersection_update(keep)
        self._current_worker_observations = {key: value for key, value in self._current_worker_observations.items()
                                              if key in keep}
        self._endpoints = {key: value for key, value in self._endpoints.items() if key in keep}
        for work_id in self._phase_work_assignments:
            item = self._pending_completions.get(work_id)
            if item is not None and item['hold_released']:
                del self._pending_completions[work_id]
                self._control_residency.retire_completion(work_id)
        self._phase_work_assignments.clear()
        self._work_restore_refs.clear()
        self._restored_window_frontiers.clear()
        self._started_works.clear()
        self._last_released_work = {key: value for key, value in self._last_released_work.items() if key in keep}
        self._by_partition.clear()
        self._whole_pending.clear()
        self._lease_by_operation.clear()
        self._idle.clear()
        self._done.clear()
        self._source_done.clear()
        self._cut = None
        self._contributions.clear()
        self._checkpoint_requested = False
        self._clear_checkpoint_wait()
        self._launch_phase()

    def _retire_phase_workers(self, keep, *, parked_images):
        """Use the original Drain/07 exit/receive-owner chain for either protocol."""
        if not self._retire_worker_readers(self._endpoints.keys() - keep, phase=True):
            raise DataflowError('CAPACITY_PENDING', 'Retiring phase still has actual transport readers')
        for allocation_id, endpoint in tuple(self._endpoints.items()):
            if allocation_id not in keep:
                self._retire_worker(allocation_id, endpoint,
                    parked_image=parked_images.get(allocation_id) if endpoint.logical_worker_identity[1] else None)

    def _retire_worker_readers(self, retiring, *, phase=False):
        for allocation_id, endpoint in self._endpoints.items():
            readers = {relation.reader.identity for relation in endpoint.reader_relations()
                if allocation_id in retiring or relation.reader.allocation_id in retiring
                or phase and relation.reader.allocation_id is None}
            if readers and not endpoint.retire_transport_readers(readers=readers,
                    deadline_ms=self._policy.control_timeout_ms):
                return False
        return True

    def _retire_released_worker(self):
        """Try one unused shell on a quiet pump turn, after compatible work had first choice."""
        if (not self._last_released_work or self._operator_checkpoint is None
                or self._state != 'running' or self._stopping or self._cancelled
                or self._durable_residency is not None or len(self._phases) != 1
                or self._fit is not None or self._chunk_domains or self._publication_future is not None
                or self._polled_events or self._worker_renewals or not self._current_work_endpoints()):
            return
        for allocation_id, released in self._last_released_work.items():
            if (released[0] not in self._operator_completed_work
                    or not self._scheduler.can_retire_released_worker(allocation_id,
                        released=released, pending_partitions=self._whole_pending)):
                continue
            endpoint = self._endpoints[allocation_id]
            assignment = endpoint.execution_view().assignment
            if (endpoint.logical_worker_identity[1] is not None or assignment.capture_cohort
                    or len(assignment.stages) != 1 or assignment.restore_index is not None
                    or not self._exchange.worker_deliveries_drained(endpoint)):
                continue
            members = assignment.stages[0].occurrences
            if any(node.kernel.kind == 'WriteOp' or node.kernel.configuration.get('shared_actor')
                   or node.kernel.configuration.get('execution_contract', {}).get('instance_scope') == 'shared_owner'
                   for node in self._graph.nodes if node.occurrence_id in members):
                continue
            if self._policy.provider == 'ray_core' and self._control_residency is not None:
                from ..contracts.control_memory import SMALL_REPLY_BYTES
                from ..contracts.recovery_contract import MAX_DOCUMENT_BYTES
                # Reader close uses one reply at a time. Drain then needs both
                # its own reply and a mailbox pull. Leave the pair intact while
                # sibling polls own that room and retry on a later quiet turn.
                room = 2 * (4096 + 3 * MAX_DOCUMENT_BYTES + SMALL_REPLY_BYTES)
                if self._control_residency.budget.available('ingress') < room:
                    return
            if self._retire_worker_readers({allocation_id}):
                self._retire_worker(allocation_id, endpoint, early=True)
                del self._last_released_work[allocation_id]
            return

    def _progress_retirement(self, current, deadline):
        # K3 owns the stopping socket. Unlike final cleanup, ordinary business
        # data, requests and receipts from every other worker must still run.
        room = self._bounds.max_pending_events - len(self._polled_events)
        self._polled_events.extend(current.take_received_events(max_events=max(0, room)))
        self._poll_control(min(deadline, time.monotonic() + .01), retiring=current)

    def _retire_worker(self, allocation_id, endpoint, *, parked_image=None, early=False):
        try:
            endpoint.drain(deadline_ms=self._policy.control_timeout_ms,
                           progress=self._progress_retirement if early else self._progress_cleanup_controls)
        except BaseException as error:
            try:
                self._drain_worker_observations(endpoint)
            except BaseException as observation_error:
                _retain_cleanup_error(error, observation_error, 'Final observations also failed: ')
            raise
        else:
            self._drain_worker_observations(endpoint)
        # Drain settles callbacks. Keep receive ownership and physical capacity
        # until the scheduler has joined and confirmed the original boot.
        self._scheduler.retire_worker(self._scheduler.leases[allocation_id],
            deadline_ms=self._policy.control_timeout_ms, parked_image=parked_image)
        endpoint.retire_receive_buffers(deadline_ms=self._policy.control_timeout_ms)
        if not early:
            # A parked writer can leave interrupted staging. Never run this
            # phase-wide recovery while siblings are still writing.
            from ..storage.staging import recover_staging
            recover_staging(self._action, bounds=self._bounds,
                deadline=time.monotonic() + self._policy.control_timeout_ms / 1000)
        self._services.journal_service.retire_worker(endpoint.execution_view().assignment.lease)
        if not early:
            # A parked work never emitted a natural completion. Its future
            # completion reservation ends only after the original owner exits.
            for work_id, owner in self._phase_work_assignments.items():
                if owner[0] == allocation_id and work_id not in self._pending_completions:
                    self._control_residency.retire_completion(work_id)
        del self._endpoints[allocation_id]
        self._worker_renewals.pop(allocation_id, None)
        self._active_worker_allocations.discard(allocation_id)
        self._current_worker_observations.pop(allocation_id, None)

    # -- E005 pump --------------------------------------------------------
    def _validate_event(self, event: WorkerEvent) -> None:
        if event.attempt != self._attempt() or event.fence != self._fence():
            raise DataflowError("FENCED", "late event from a stale attempt",
                                context={"operation_id": event.operation_id})
        if event.plan_revision != self._physical.plan_revision:
            raise DataflowError("FENCED", "event plan_revision differs",
                                context={"operation_id": event.operation_id})
        lease = self._scheduler.leases.get(event.allocation_id)
        if (lease is None or event.run_id != self._run_id()
                or event.scope_id != self._scheduler.scope_id or event.controller_epoch != self._attempt()):
            raise DataflowError("FENCED", "event is outside the active run/scope/allocation")
        if event.boot_id != lease.boot_id:
            raise DataflowError("FENCED", "event boot_id differs from lease",
                                context={"allocation_id": event.allocation_id})
        endpoint = self._endpoints.get(event.allocation_id)
        if endpoint is not None:
            endpoint.validate_event_identity(event)

    def pump(self, *, deadline_ms: int) -> ExecutionStatus:
        try:
            status = self._pump_once(deadline_ms=deadline_ms)
            from demiflow.observability import current_action_observer
            observer = current_action_observer()
            if observer is not None:
                observer._report_execution_progress(status.state, status.confirmed_rows)
            return status
        except BaseException as failure:
            self._failure = failure
            if self._publication_future is not None or self._completed_save is not None:
                try:
                    self._drain_publication()
                except BaseException as cleanup:
                    _retain_cleanup_error(failure, cleanup, 'Checkpoint publication also failed: ')
            raise

    def _pump_once(self, *, deadline_ms: int) -> ExecutionStatus:
        if self._closed:
            raise DataflowError("CANCELLED", "execution is closed")
        if not self._started:
            raise DataflowError("INVALID_CONTRACT", "pump requires start")
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError("INVALID_CONTRACT", "pump deadline_ms must be a positive int")
        if self._terminal is not None:
            self._terminal.drain_releases()
        self._poll_completed_save()
        if self._cancelled:
            return ExecutionStatus(state='cancelled', pending_events=0, confirmed_rows=self._confirmed_rows)
        self._check_stop()
        if self._confirmed_readonly:
            # A final ACK retains its sealed physical plan for authenticating
            # output, but grants no scheduler, workers or new checkpoint work.
            if (self._state != 'succeeded' or self._terminal_result is None
                    or self._scheduler is not None or self._scope_open):
                raise DataflowError('FENCED', 'Read-only pump lost its original final-result boundary')
            return ExecutionStatus(state=self._state, pending_events=0, confirmed_rows=self._confirmed_rows)
        if self._state == "succeeded" and self._physical is None:
            return ExecutionStatus(state=self._state, pending_events=0, confirmed_rows=self._confirmed_rows)
        if self._waiting_for_fit and not self._stopping:
            self._launch_phase()
            if self._waiting_for_fit:
                time.sleep(min(.05, deadline_ms / 1000))
                return ExecutionStatus(state=self._state, pending_events=0, confirmed_rows=self._confirmed_rows)
        self._renew_workers()
        deadline = time.monotonic() + deadline_ms / 1000.0
        events, replies = self._poll_control(deadline)
        self._retry_source_windows()
        for domain in self._chunk_domains:
            self._advance_chunk_frontier(domain)
        # A finite input may already be completely committed while its join or
        # sort still emits many rows. Actual output/ACK progress must also drive
        # the original checkpoint policy; source-only progress stalls that cut.
        if self._checkpoint is not None and self._checkpoint.should_checkpoint(progress_rows=self._checkpoint_progress(),
                pending_work_count=self._checkpoint_pending_work_count(),
                elapsed_ms=max(0, int((time.monotonic() - self._checkpoint_at) * 1000)),
                policy=self._physical.policy):
            self.request_checkpoint()
        if self._operator_checkpoint is not None:
            from .operator_execution import advance
            advance(self)
        else:
            self._retire_confirmed_whole_completions()
            self._advance_cut()
        # Resolve current progress and checkpoint pressure before authorizing
        # any new work. Both dispatchers retain the original cut/stop gates.
        self._dispatch_pending_whole()
        if self._chunk_domains:
            from .chunk_domains import dispatch_pending
            dispatch_pending(self)
        if self._control_residency is not None:
            # Dispatch/capture callbacks have returned, including retry-only
            # turns with no received event to settle their ended temporaries.
            self._control_residency.finish_control_step()
        if not events and not replies:
            self._retire_released_worker()
            # Capture savers and the same-process publisher need CPU for their
            # bounded material proofs. Real mailbox arrivals wake this wait;
            # do not repeatedly walk unchanged metadata while they perform IO.
            quantum = (.05 if self._operator_checkpoint is not None or self._cut is not None
                       or self._publication_future is not None else .002)
            pause = max(0, min(quantum, deadline - time.monotonic()))
            next_share_wakeup = getattr(self._services.journal_service, 'next_request_share_wakeup', None)
            wake = next_share_wakeup() if next_share_wakeup is not None else None
            if wake is not None:
                pause = min(pause, max(0, wake - time.monotonic()))
            self._wait_for_control(pause)
        return ExecutionStatus(state=self._state, pending_events=self._pending_events,
                               confirmed_rows=self._confirmed_rows)

    def _wait_for_control(self, pause):
        """Wait on original public owners; readiness never reads or admits work."""
        if pause <= 0:
            return
        reply_waitable = getattr(self._services.journal_service, 'reply_waitable', None)
        notifier = reply_waitable() if reply_waitable is not None else None
        if notifier is not None:
            import select
            if select.select([notifier], [], [], 0)[0]:
                return
            pending = getattr(self._services.journal_service, 'has_pending_replies', None)
            if pending is not None and pending():
                # An admitted RPC completes on this service, not on a worker
                # mailbox. Waiting on the latter loses the original wakeup
                # until the full idle quantum expires. This hint grants no
                # work and the next control poll still owns reply delivery.
                select.select([notifier], [], [], pause)
                return
        future = getattr(self, '_publication_future', None)
        saving = getattr(self, '_completed_save', None)
        if future is None and saving is not None:
            future = saving['future']
        if future is not None:
            # This original local owner completes without a worker mailbox
            # event. Wait on its existing completion, leaving result/error
            # admission and physical retirement to the next control turn.
            from concurrent.futures import CancelledError
            try:
                future.exception(timeout=pause)
            except (TimeoutError, CancelledError):
                pass
            return
        endpoints = tuple(self._endpoints.values())
        if endpoints:
            index = self._wait_endpoint_index % len(endpoints)
            self._wait_endpoint_index = (index + 1) % len(endpoints)
            endpoints[index].wait_control(deadline_ms=max(1, int(pause * 1000)))
        elif notifier is not None:
            select.select([notifier], [], [], pause)
        else:
            time.sleep(pause)

    def _poll_control(self, deadline, *, draining=False, received_only=False, retiring=None):
        max_events = self._bounds.max_pending_events
        control = self._services.journal_service
        replies = control.poll_replies(max_replies=max_events)
        delivered = []
        for completed in replies:
            endpoint = self._endpoints.get(completed.allocation_id)
            if endpoint is not None and endpoint.worker_identity[1] == completed.boot_id:
                try:
                    endpoint.deliver_reply(completed.reply)
                    control.acknowledge_reply(completed)
                except Exception:
                    if not draining:
                        raise
                else:
                    delivered.append(completed)
        if not draining:
            self._deliver_request_share_notices(max_events)
            self._deliver_execution_share_notices(max_events)
        # Destructive reads transfer ownership to this original deque. Process
        # each admitted receive before asking another endpoint to decode: the
        # raw, decode and handler peaks must not all accumulate across workers.
        events = self._polled_events
        from demiflow.execution.contracts.dataflow_kinds import REQUEST_SHARE_EVENTS
        from demiflow.execution.hosts.endpoints import batch_business_commands
        from contextlib import nullcontext
        received = len(events)
        processed = 0
        blocked = set()
        ordered = {'data', 'terminal', 'eoi', 'idle', 'chunk_ready', 'work_finished', 'work_released',
                   'cut', 'checkpoint_captured', 'checkpoint_completed',
                   'checkpoint_storage_quiesced', 'checkpoint_storage_resumed'}
        # Save receipts name an already installed immutable capture. Later
        # business data may be backpressured by that very cut; it must not
        # prevent the original saver exit from reaching its coordinator.
        # They still pass ordinary event admission and capture authentication.

        def dispatch_received(new_events=()):
            nonlocal processed
            unsettled = list(new_events)
            for _ in range(len(events)):
                event = events.popleft()
                owner = event.allocation_id, getattr(event, 'work_id', None), getattr(event, 'assignment_epoch', None)
                if owner in blocked and event.kind in ordered:
                    events.append(event)
                    continue
                try:
                    unsettled.append(event)
                    self._validate_event(event)
                    if (self._control_residency is not None and event.kind not in JOURNAL_EVENT_KINDS
                            and not self._control_residency.prepare_event(event)):
                        events.append(event)
                        if event.kind in ordered:
                            blocked.add(owner)
                        continue
                    if event.kind in EXECUTION_SHARE_EVENTS:
                        self._handle_execution_control(event)
                    elif event.kind in JOURNAL_EVENT_KINDS:
                        if not self._services.journal_service.submit(event):
                            events.append(event)
                            continue
                    else:
                        self._handle_event(event)
                    if (self._control_residency is not None
                        and (event.kind in EXECUTION_SHARE_EVENTS or event.kind not in JOURNAL_EVENT_KINDS)):
                        self._control_residency.finish_event(event)
                    processed += 1
                except DataflowError as exc:
                    if event.kind in {'data', 'terminal', 'eoi', 'idle', 'chunk_ready', 'work_finished', 'work_released'} and exc.code == 'CAPACITY_PENDING' and exc.retryable:
                        events.append(event)
                        # The same original idle proof cannot borrow the serial
                        # checkpoint workspace again for each endpoint in this
                        # poll. Preserve ordered events and keep pumping ACKs.
                        if event.kind in {'data', 'terminal', 'eoi', 'idle', 'chunk_ready', 'work_finished'}:
                            blocked.add(owner)
                    elif not draining:
                        raise
                    elif self._control_residency is not None:
                        self._control_residency.discard_event(event)
                except BaseException:
                    if not draining:
                        raise
                    if self._control_residency is not None:
                        self._control_residency.discard_event(event)
            if self._control_residency is not None:
                # Every handler/exception frame above has exited. Only the
                # original immutable DTO remains in this bounded receive deque;
                # release its ended conversion peak before reading actual ACKs.
                for pending in unsettled:
                    self._control_residency.defer_event(pending)

        self._update_checkpoint_wait_clock()
        commands = nullcontext() if draining else batch_business_commands(self._endpoints.values())
        endpoints = (tuple(self._endpoints.items()) if retiring is None else
                     tuple((key, value) for key, value in self._endpoints.items() if value is not retiring))
        if endpoints:
            offset = self._control_poll_rotation % len(endpoints)
            endpoints = endpoints[offset:] + endpoints[:offset]
            self._control_poll_rotation = (offset + 1) % len(endpoints)
        with commands:
            dispatch_received()
            first = True
            progress = True
            while first or (progress and time.monotonic() < deadline):
                receive = first and not received_only
                first, progress = False, False
                for allocation_id, endpoint in endpoints:
                    room = max_events - received
                    if room <= 0:
                        continue
                    remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
                    batch = ()
                    try:
                        spoofed = False
                        poll = endpoint.poll if receive else getattr(endpoint, 'poll_received', None)
                        if poll is None:
                            continue
                        batch = poll(max_events=room, deadline_ms=remaining_ms)
                        for event in batch:
                            if event.kind in REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS and event.allocation_id != allocation_id:
                                spoofed = True
                            else:
                                events.append(event)
                        received += len(batch)
                        progress = progress or bool(batch)
                        if spoofed:
                            raise DataflowError('FENCED', 'Worker request shares came from a different allocation connection')
                    except Exception:
                        if not draining:
                            raise
                    self._pending_events = len(events)
                    dispatch_received(batch)
                    if time.monotonic() >= deadline:
                        break
        self._update_checkpoint_wait_clock()
        self._pending_events = len(events)
        return processed, tuple(delivered)

    def _require_eoi_receivers_started(self, payload):
        """Keep an original tail event before ledger mutation during startup."""
        scope = payload.get('scope')
        if scope not in {'edge', 'finite', 'input_satisfied', 'output_stopped'}:
            return
        spec = next((edge for edge in self._physical.exchanges
                     if edge.edge_id == payload.get('edge_id')), None)
        if spec is None:
            return  # The original handler validates internal/unknown edges.
        partitions = ((payload.get('target_partition'),) if scope == 'edge' else
                      spec.producer_partitions if scope == 'input_satisfied' else spec.consumer_partitions)
        for partition in partitions:
            target = self._by_partition.get(partition)
            if target is not None and target.logical_worker_identity[1] is not None and not target.binding_snapshot().work_started:
                raise DataflowError('CAPACITY_PENDING',
                    'Original input tail awaits its assigned receiver startup', retryable=True)

    def _handle_execution_control(self, event):
        """Route authenticated control to 07 without a second journal authority."""
        state = self._services.execution_shares
        if state is None:
            raise DataflowError('FENCED', 'This action has no shared execution declaration')
        reply = self._services.journal_service.dispatch_execution_control(
            event, dispatch=state.dispatch_authenticated)
        self._endpoints[event.allocation_id].deliver_reply(reply)

    def _deliver_execution_share_notices(self, max_events):
        state = self._services.execution_shares
        if state is None:
            return
        from demiflow.execution.contracts.execution_shares import encode_worker_execution_share_notice

        for binding, occurrence, notice in state.take_notices(
                action_id=self._action.action_id, max_notices=max_events):
            endpoint = self._endpoints.get(binding.allocation_id)
            lease = self._scheduler.leases.get(binding.allocation_id)
            if endpoint is None or lease is None or lease.boot_id != binding.boot_id:
                # Losing an endpoint is not an exit receipt. Capacity remains
                # charged until 08 and 07 finish the original physical cleanup.
                raise DataflowError('FENCED', 'Execution notice has no original live physical endpoint')
            endpoint.send_business(encode_worker_execution_share_notice(
                binding, occurrence, notice, bounds=self._bounds))

    def _deliver_request_share_notices(self, max_events):
        control = self._services.journal_service
        poll = getattr(control, 'poll_request_share_notices', None)
        if poll is None:
            return
        notifications = poll(max_replies=max_events)
        if not notifications:
            return
        from demiflow.execution.contracts.request_shares import (
            RequestShareWakeup, encode_worker_request_share_reclaim, encode_worker_request_share_wakeup,
        )

        failure = None
        for binding, notice in notifications:
            allocation, boot = binding.holder
            endpoint = self._endpoints.get(allocation)
            lease = self._scheduler.leases.get(allocation)
            if endpoint is None or lease is None or lease.boot_id != boot:
                control.fence_request_share_sender(binding)
                continue
            try:
                encode = (encode_worker_request_share_wakeup if type(notice) is RequestShareWakeup
                          else encode_worker_request_share_reclaim)
                endpoint.send_business(encode(binding, notice, bounds=self._bounds))
            except Exception as exc:
                control.fence_request_share_sender(binding)
                failure = failure or exc
        if failure is not None:
            raise failure

    def _settle_polled_controls(self):
        # Model admission has closed. Return each outstanding journal RPC to
        # its original waiter and retain final counters, without delivering rows.
        first_error = None
        for _ in range(len(self._polled_events)):
            event = self._polled_events.popleft()
            try:
                self._validate_event(event)
                if (self._control_residency is not None and event.kind not in JOURNAL_EVENT_KINDS
                        and not self._control_residency.prepare_event(event)):
                    self._polled_events.append(event)
                    continue
                if event.kind in EXECUTION_SHARE_EVENTS:
                    self._handle_execution_control(event)
                elif event.kind in JOURNAL_EVENT_KINDS:
                    control = self._services.journal_service
                    if control.control_account_bound():
                        if not control.submit(event):
                            self._polled_events.append(event)
                    else:
                        reply = control.dispatch_reply(event)
                        self._endpoints[event.allocation_id].deliver_reply(reply)
                        control.acknowledge_inline_reply(event)
                elif (event.kind in {'progress', 'work_finished', 'work_released',
                                     'checkpoint_storage_quiesced', 'checkpoint_storage_resumed'}
                      or event.kind == 'ack' and event.payload.get('phase') in ('consumer', 'producer_released',
                          'queue_accepted', 'queue_deferred', 'receiver_capacity')
                      or (event.kind == 'eoi' and event.payload.get('scope') == 'worker')):
                    self._handle_event(event)
                if (self._control_residency is not None
                        and (event.kind in EXECUTION_SHARE_EVENTS or event.kind not in JOURNAL_EVENT_KINDS)):
                    self._control_residency.finish_event(event)
            except BaseException as error:
                if (event.kind == 'work_released' and isinstance(error, DataflowError)
                        and error.code == 'CAPACITY_PENDING' and error.retryable):
                    self._polled_events.append(event)
                else:
                    first_error = _retain_cleanup_error(first_error, error)
        return first_error

    def _checkpoint_pending_work_count(self):
        """Count original unconfirmed work, including released completion owners."""
        count = sum(1 for key in self._phase_work_assignments
                    if key not in self._pending_completions
                    or not self._pending_completions[key]['committed'])
        count += sum(1 for key, item in self._pending_completions.items()
                     if key not in self._phase_work_assignments and not item['committed'])
        # Ready inputs are bounded by the original domain window. Their source
        # ownership and materials still join the same coordinator's frontier.
        count += sum(len(state['ready']) for state in self._chunk_domains.values())
        return count

    def _freeze_capture_progress(self):
        """Keep the pre-capture scheduling baseline while business continues.

        This observation only triggers another cut. Original saved source use
        and the real ACK remain the sole authority for releasing source credit.
        """
        self._control_residency.reserve_retained(self._node_metrics)
        self._capture_progress_frontiers = self._checkpoint_frontiers()

    def _checkpoint_frontiers(self):
        """Aggregate partitions of each original logical occurrence, not depth."""
        sources = set(self._graph.sources)
        source_rows, outputs = 0, {}
        # Observations are checked against the sealed assignments before entry.
        # Thus this map has at most bounds.max_nodes entries, independent of the
        # number of records, cuts, boots or physical partitions.
        for (occurrence, _), metrics in self._node_metrics.items():
            if occurrence in sources:
                source_rows += metrics['rows_output']
            else:
                outputs[occurrence] = outputs.get(occurrence, 0) + metrics['rows_output']
        return source_rows, outputs

    def _checkpoint_progress(self):
        source_rows, outputs = self._checkpoint_frontiers()
        if self._checkpoint_source_rows_only:
            # Timer, source-credit rotation, budget/idle cuts and final EOI
            # still use the original coordinator. Ordinary Dataset graphs
            # retain the downstream progress trigger (e.g. a finite join
            # producing rows after all its sources have already finished).
            return (source_rows - self._last_checkpoint_rows
                    if source_rows >= self._last_checkpoint_rows
                    else self._policy.checkpoint_rows)
        progress = max(source_rows - self._last_checkpoint_rows,
                       self._exchange.edge_progress(self._last_edge_acks),
                       max((rows - self._last_checkpoint_outputs.get(occurrence, 0)
                            for occurrence, rows in outputs.items()), default=0))
        # A newly active stage must be compared with its own ACKed frontier:
        # taking a global maximum before subtraction hides it behind old stages.
        # Normal observations already reject backwards counters. If an internal
        # restoration/reset nevertheless regresses a frontier, request a cut
        # conservatively instead of waiting for it to catch up to the old value.
        if (source_rows < self._last_checkpoint_rows or any(
                outputs.get(occurrence, 0) < rows
                for occurrence, rows in self._last_checkpoint_outputs.items())):
            progress = max(progress, self._policy.checkpoint_rows)
        return progress

    def _renew_workers(self):
        """Extend only a live grant belonging to this still-fenced driver.

        Renewal travels on the existing authenticated control channel. A driver
        that stops pumping cannot extend authorization, and an expired lease is
        never resurrected. No business operation is retried by renewal.
        """
        from dataclasses import replace
        from ..scheduler.placement import lease_ttl_ms
        if self._cancelled:
            return
        ttl = lease_ttl_ms(self._policy)
        for allocation_id, lease in tuple(self._scheduler.leases.items()):
            now = self._services.clock_ms()
            if lease.expires_at_ms - now > ttl // 2:
                continue
            try:
                if lease.expires_at_ms <= now:
                    raise DataflowError('FENCED', 'Worker authorization expired before driver renewal')
                pending = self._worker_renewals.get(allocation_id)
                if pending is None:
                    until = min(self._began_at + self._bounds.timeout_ms / 1000,
                        time.monotonic() + min(self._policy.control_timeout_ms,
                            lease.expires_at_ms - now) / 1000)
                    renewed = replace(lease, expires_at_ms=now + ttl)
                    self._worker_renewals[allocation_id] = renewed, until
                else:
                    renewed, until = pending
                deadline_ms = int((until - time.monotonic()) * 1000)
                if deadline_ms <= 0:
                    raise DataflowError('DEADLINE_EXCEEDED', 'No original time remains for worker renewal')
                endpoint = self._endpoints[allocation_id]
                try:
                    endpoint.renew_lease(renewed, deadline_ms=deadline_ms)
                except DataflowError as pending_error:
                    if pending_error.code != 'CAPACITY_PENDING' or not pending_error.retryable:
                        raise
                    #08 retains the same operation/future. Return to the
                    #original event loop so queued ACKs/results can release
                    #receive memory; no lease, target or deadline advances.
                    continue
                # Only the original worker's applied reply permits local
                # authority to advance. A partial local update is still owned
                # by this boot, even when the remote success is already known.
                self._services.journal_service.renew_worker(renewed)
                endpoint.update_lease(renewed)
                self._scheduler.leases[allocation_id] = renewed
                self._worker_renewals.pop(allocation_id)
            except BaseException as error:
                self._failure = error
                from ..contracts.control_errors import COOPERATIVE_FAILURE_STOP_REASON
                for stop in (self._scheduler.cancel_ready,
                             lambda: self.cancel(COOPERATIVE_FAILURE_STOP_REASON)):
                    try:
                        stop()
                    except BaseException as cleanup:
                        _retain_cleanup_error(error, cleanup)
                self._state = 'failed'
                raise

    def _handle_event(self, event):
        # WorkerEvent carries finite Json, whose immutable arrays are tuples.
        # Business-record thawing intentionally preserves tuples and is wrong
        # here (e.g. bounded dead-batch diagnostics are Json arrays).
        from ..contracts.dataflow import thaw_json
        endpoint = self._endpoints[event.allocation_id]
        lease = self._scheduler.leases[event.allocation_id]
        from ..contracts.checkpoint_kinds import CHECKPOINT_EVENTS
        from ..contracts.checkpoint_storage_control import STORAGE_CHECKPOINT_EVENTS
        if event.kind in STORAGE_CHECKPOINT_EVENTS:
            pause = self._storage_pause_round or self._last_storage_pause
            if pause is None:
                raise DataflowError('FENCED', 'Storage observation has no original driver pause')
            pause.observe(event)
            return
        if event.kind == 'checkpoint_gap_saved':
            if self._capture_round is None or not self._capture_round.gaps.observe(event):
                raise DataflowError('FENCED', 'Gap save has no original driver material route')
            return
        if event.kind in CHECKPOINT_EVENTS:
            if self._capture_round is None:
                raise DataflowError('FENCED', 'Worker capture event has no original driver round')
            self._capture_round.observe(event)
            return
        if event.kind == 'work_finished':
            self._accept_work_completion(event)
            return
        if event.kind == 'chunk_ready':
            self._accept_chunk_ready(event)
            return
        if event.kind == 'work_released':
            self._accept_work_released(event)
            return
        payload = thaw_json(event.payload) if event.payload is not None else {}
        if event.kind in ('ready', 'work_started'):
            if set(payload) != {'worker_process_id', 'runner_thread_id'} or any(
                    type(value) is not int or not 0 < value < 2**63 for value in payload.values()):
                raise DataflowError('INVALID_CONTRACT', 'worker identity observation must contain positive PID/TID')
            identity = {**payload, 'allocation_id': event.allocation_id,
                        'boot_id': event.boot_id, 'stage_id': lease.stage_id,
                        'partition_ids': list(lease.partition_ids)}
            if event.kind == 'work_started':
                if self._phase_work_assignments.get(event.work_id) != (
                        event.allocation_id, event.boot_id, event.assignment_epoch):
                    raise DataflowError('FENCED', 'Worker started outside its exact work reservation')
                identity.update(work_id=event.work_id, assignment_epoch=event.assignment_epoch)
                registration = self._whole_registrations.get(event.work_id)
                if registration is not None:
                    self._exchange.activate_whole_inputs(registration, started_event=event)
                self._started_works.add(event.work_id)
                from .work_satisfaction import advance_terminal_frontiers
                advance_terminal_frontiers(self)
            previous = self._current_worker_observations.get(event.allocation_id)
            if previous is not None:
                physical = ('worker_process_id', 'allocation_id', 'boot_id', 'stage_id', 'partition_ids')
                same_work = (previous.get('work_id'), previous.get('assignment_epoch')) == (
                    identity.get('work_id'), identity.get('assignment_epoch'))
                if (any(previous[key] != identity[key] for key in physical)
                        or same_work and previous['runner_thread_id'] != identity['runner_thread_id']):
                    raise DataflowError('FENCED', 'worker identity changed within the same allocation')
                if event.kind == 'work_started':
                    self._current_worker_observations[event.allocation_id] = identity
                return
            self._current_worker_observations[event.allocation_id] = identity
            self._observed_worker_count += 1
            # Durable phase rotation can create arbitrarily many boots. Keep an
            # exact count, but retain identity details within the control budget.
            import json
            detail_bytes = len(json.dumps(identity, separators=(',', ':')).encode('utf-8'))
            if (len(self._observed_workers) < self._bounds.max_partitions and
                    self._worker_detail_bytes + detail_bytes <= self._bounds.max_control_bytes):
                self._observed_workers[event.allocation_id] = identity
                self._worker_detail_bytes += detail_bytes
            return
        if event.kind == "failure":
            from demiflow.execution.contracts.dataflow_failures import restore_failure
            from demiflow.execution.contracts.control_errors import COOPERATIVE_FAILURE_STOP_REASON
            self._failure = restore_failure(payload)
            self._state = "failed"
            # An already-started publisher can still pump controls on unwind.
            try:
                self._services.journal_service.stop_model_admission(COOPERATIVE_FAILURE_STOP_REASON)
            except BaseException as cleanup:
                _retain_cleanup_error(self._failure, cleanup, 'Model admission stop also failed: ')
            raise self._failure
        if event.kind == 'closed':
            return  # Closure is a physical observation, never logical completion.
        if event.kind == 'ack' and payload.get('phase') in ('queue_accepted', 'queue_deferred', 'receiver_capacity'):
            ready = self._exchange.receive_admission(payload, endpoint,
                work_id=event.work_id, assignment_epoch=event.assignment_epoch)
            for target, command in ready:
                target.send_business(command)
                self._idle.discard(target.worker_identity[0])
            return
        if event.kind == 'ack' and payload.get('phase') in ('consumer', 'producer_released', 'producer_handed_off'):
            from ..contracts.transport import validate_transport_ack
            validate_transport_ack(payload)
            owner = {'work_id': event.work_id, 'assignment_epoch': event.assignment_epoch,
                     'producer_partition': payload['producer_partition']}
            if payload['phase'] in ('producer_released', 'producer_handed_off'):
                if payload['phase'] == 'producer_handed_off':
                    released = self._exchange.confirm_operator_custody(payload['delivery_id'], endpoint,
                        park_receipt_id=payload['park_receipt_id'], **owner)
                else:
                    released = self._exchange.confirm_release(payload['delivery_id'], endpoint, **owner)
                if self._operator_checkpoint is not None and released is not None:
                    from ..contracts.transport import validate_transfer_payload
                    block = validate_transfer_payload(released)
                    self._operator_checkpoint.retire_transport_material(block.artifact,
                        delivery_id=payload['delivery_id'],
                        origin=(event.allocation_id, event.boot_id, event.work_id, event.assignment_epoch),
                        released=released)
            else:
                dispatch = not (self._cancelled or self._closed)
                self._exchange.acknowledge(payload['delivery_id'], endpoint, **owner,
                    consumed_rows=payload['consumed_rows'], admitted=payload['admitted'],
                    released=payload['released'], dispatch=dispatch)
                if dispatch:
                    self._advance_parked_inputs()
            return
        work = self._works.get(event.work_id)
        if work is None or self._phase_work_assignments.get(event.work_id) != (
                event.allocation_id, event.boot_id, event.assignment_epoch):
            raise DataflowError('FENCED', 'Business observation lacks its current logical work')
        active_partitions = (work.partition_id,)
        if event.kind == 'work_frontier':
            from .work_satisfaction import accept_terminal_frontier
            accept_terminal_frontier(self, event, endpoint)
            return
        if event.kind == 'work_satisfaction':
            from .work_satisfaction import accept_limit
            accept_limit(self, event, endpoint, work)
            return
        if event.kind == 'checkpoint_pressure':
            self._accept_checkpoint_pressure(event, work)
            return
        if event.kind == "progress":
            occ, partition = payload['occurrence_id'], payload['partition_id']
            assigned = {n for stage in endpoint.execution_view().assignment.stages for n in stage.occurrences}
            if occ not in assigned or partition not in active_partitions:
                raise DataflowError("FENCED", "node observation is outside assigned stage")
            from demiflow.execution.journal.dataflow_operator_observations import validated_node_counters
            metrics = validated_node_counters(payload['metrics'],
                track_input_progress=endpoint.execution_view().assignment.track_input_progress)
            # Only the sealed deployment controls the wire shape. Internal
            # display/attempt counters may represent unavailable input as None;
            # this normalized view is never sent back as worker authority.
            metrics = {'rows_input': None, **metrics}
            old = {'rows_input': None, **self._node_metrics.get((occ, partition), {'rows_output': 0})}
            if work.chunk is not None:
                counter_key = occ, partition
                owner = work.work_id, event.assignment_epoch
                origin = self._chunk_metric_origins.get(counter_key)
                if origin is None or origin[0] != owner:
                    origin = self._chunk_metric_origins[counter_key] = owner, dict(old)
                metrics = {key: None if value is None else value + (origin[1][key] or 0)
                           for key, value in metrics.items()}
                if any(value is not None and value >= 2**63 for value in metrics.values()):
                    raise DataflowError('INVALID_CONTRACT', 'Cumulative node counters exceed int63')
            if any(metrics[k] < old[k] for k in metrics if metrics[k] is not None and old[k] is not None):
                raise DataflowError("FENCED", "node counters moved backwards within a worker boot")
            self._node_metrics[(occ, partition)] = metrics
            from ..journal.run_telemetry import observe_graph_progress
            observe_graph_progress(self._graph_finished, self._graph, self._bounds, payload)
            if self._driver_diagnostics is not None:
                self._driver_diagnostics.submit(event, occurrences=assigned)
            observer = getattr(self, '_observe_progress', None)
            if observer is not None:
                observer()
            return
        if event.kind in ("data", "terminal"):
            if payload["producer_partition"] not in active_partitions:
                raise DataflowError("FENCED", "data producer differs from allocation")
            if event.kind == "terminal":
                if not any(n in self._graph.terminals for st in self._physical.stages
                           if st.stage_id == work.stage_id for n in st.occurrences):
                    raise DataflowError("FENCED", "non-terminal allocation emitted a terminal record")
                count = 1
                if 'result_batch' in payload:
                    from ..contracts.relational_region import KEY_BATCH_ARROW_SUFFIX
                    count = payload.get('rows')
                    if (self._request.kind != 'iter_rows' or not work.stage_id.endswith(KEY_BATCH_ARROW_SUFFIX)
                            or type(count) is not int or not 0 < count <= self._bounds.max_output_rows - self._terminal_seen
                            or type(payload.get('sequence')) is not int or payload['sequence'] != self._terminal_seen):
                        raise DataflowError('FENCED', 'terminal Arrow batch differs from its declared delivery range')
                if 'block' in payload:
                    from ..contracts.transport import validate_transfer_payload
                    count = validate_transfer_payload(payload, terminal=True).row_count
                self._terminal.receive(payload, endpoint, work_id=event.work_id,
                                       assignment_epoch=event.assignment_epoch)
                self._terminal_seen += count
                if self._limit is not None and self._terminal_seen >= self._limit:
                    self.satisfy_terminal()
            else:
                spec = next((x for x in self._physical.exchanges if x.edge_id == payload["edge_id"]), None)
                if self._operator_checkpoint is not None:
                    from ..checkpoint.operator_publication import write_delivery_ready
                    if not write_delivery_ready(self._operator_checkpoint, payload):
                        raise DataflowError('CAPACITY_PENDING',
                            'Original write input awaits its producer confirmation', retryable=True)
                receiver = self._by_partition.get(payload['target_partition'])
                if receiver is not None and not receiver.binding_snapshot().work_started:
                    # 11 must not mark a one-way offer as sent before 08 can
                    # accept it. Keep this exact original event for retry.
                    raise DataflowError('CAPACITY_PENDING',
                        'Original delivery awaits its assigned receiver startup', retryable=True)
                peer = payload.get('block', {}).get('peer')
                # A source can block on its next pull until its previous
                # output is consumed. Never queue that delivery back onto
                # the source business thread. The receiver can borrow the
                # same local block independently through local_channel.
                direct = (peer is not None and receiver is not None and 'local_ref' in peer['offers']
                    and not work.source_split_ids
                    and (relation := endpoint.reader_relation(receiver.binding_snapshot().installed_transport)) is not None
                    and relation.shared_allowed is True)
                target = self._exchange.route(payload, spec, endpoint, self._by_partition,
                    parking=self._durable_residency is not None, bounds=self._bounds, dispatch=not direct)
                if direct and self._exchange.prepare_local_delivery(payload['delivery_id']):
                    from ..contracts.transport import endpoint_document
                    receiver_work, receiver_epoch = target.logical_worker_identity[1]
                    endpoint.send_business({'kind': 'deliver_local', 'delivery_id': payload['delivery_id'],
                        'producer_work_id': event.work_id, 'producer_assignment_epoch': event.assignment_epoch,
                        'receiver': endpoint_document(target.binding_snapshot().installed_transport), 'receiver_work_id': receiver_work,
                        'receiver_assignment_epoch': receiver_epoch, 'payload': payload})
                if target is not None:
                    self._idle.discard(target.worker_identity[0])
            self._idle.discard(event.allocation_id)
        elif event.kind == "ack":
            if 'phase' not in payload:
                self._exchange.acknowledge(payload['delivery_id'], endpoint,
                    work_id=event.work_id, assignment_epoch=event.assignment_epoch)
            else:
                raise DataflowError('INVALID_CONTRACT', 'unknown Worker acknowledgement phase')
        elif event.kind == "eoi":
            self._require_eoi_receivers_started(payload)
            if payload["scope"] == "input_satisfied":
                edge = next((edge for edge in self._graph.edges if edge.edge_id == payload['edge_id']), None)
                if (edge is not None and edge.consumer in self._graph.terminals
                        and (self._limit is None or self._terminal_seen < self._limit)
                        and getattr(self, '_terminal_close_rows', None) is None):
                    # Only the declared take or original consumer-close
                    # authority permits this directed stop. Unread input
                    # remains unused rather than completed or exhausted.
                    raise DataflowError('INVALID_CONTRACT',
                        'Terminal input closed without satisfying its declared demand')
                spec = next((x for x in self._physical.exchanges if x.edge_id == payload["edge_id"]), None)
                consumer = payload["consumer_partition"]
                if spec is None:
                    # Internal edges have the same completion fact as transport
                    # edges, with both ends owned by this one sealed assignment.
                    stage = next((s for s in endpoint.execution_view().assignment.stages if edge is not None
                                  and {edge.producer, edge.consumer} <= set(s.occurrences)), None)
                    if stage is None or consumer not in active_partitions or consumer not in stage.partitions:
                        raise DataflowError('FENCED', 'internal input completion differs from sealed membership')
                    self._exchange.record_input_satisfied(edge.edge_id, consumer)
                    return
                if consumer not in active_partitions or consumer not in spec.consumer_partitions:
                    raise DataflowError("FENCED", "input completion differs from physical consumer membership")
                self._exchange.record_input_satisfied(spec.edge_id, consumer)
                for target, command in self._exchange.close_satisfied_outputs(spec, self._by_partition):
                    self._idle.discard(target.worker_identity[0])
                    target.send_business(command)
                from .work_satisfaction import advance_terminal_frontiers
                advance_terminal_frontiers(self)
            elif payload['scope'] == 'output_stopped':
                spec = next((e for e in self._physical.exchanges if e.edge_id == payload.get('edge_id')), None)
                producer = payload.get('producer_partition')
                if (set(payload) != {'scope', 'edge_id', 'producer_partition'} or spec is None
                        or producer not in active_partitions or producer not in spec.producer_partitions):
                    raise DataflowError('FENCED', 'Stopped output differs from the original producer')
                for target, command in self._exchange.relay_output_stopped(spec, producer, self._by_partition):
                    self._idle.discard(target.worker_identity[0])
                    target.send_business(command)
            elif payload["scope"] == "finite":
                from ..contracts.dataflow import ProducerCompletion
                spec = next(x for x in self._physical.exchanges if x.edge_id == payload["edge_id"])
                producer = payload["producer_partition"]
                if (spec.mode != "finite_sealed" or producer not in active_partitions
                        or producer not in spec.producer_partitions):
                    raise DataflowError("FENCED", "finite completion differs from physical membership")
                completion = ProducerCompletion(partition_id=producer, generation=spec.route_epoch,
                    status="succeeded", manifest_ref=ArtifactRef(**payload["manifest_ref"]),
                    last_sequence=payload["last_sequence"])
                seal = self._exchange.record_finite_completion(spec, completion, store=self._store)
                if seal is not None:
                    self._deliver_finite(spec, seal)
            elif payload["scope"] == "edge":
                spec = next(x for x in self._physical.exchanges if x.edge_id == payload["edge_id"])
                if payload["producer_partition"] not in active_partitions:
                    raise DataflowError("FENCED", "EOI producer differs from allocation")
                if self._operator_checkpoint is not None:
                    from ..checkpoint.operator_publication import write_delivery_ready
                    if not write_delivery_ready(self._operator_checkpoint, payload, finished=True):
                        raise DataflowError('CAPACITY_PENDING',
                            'Original write finish awaits its producer confirmation', retryable=True)
                if self._graph_write is not None:
                    self._graph_write.observe_eoi(spec, payload['producer_partition'])
                for target, command in self._exchange.relay_edge_eoi(payload, spec, self._by_partition,
                        parking=self._durable_residency is not None):
                    self._idle.discard(target.worker_identity[0])
                    target.send_business(command)
            else:
                from demiflow.execution.contracts.checkpoint import cursor_from_json as _cursor_from_json
                assignment = endpoint.execution_view().assignment
                allowed = set(work.source_split_ids)
                cursors = tuple(_cursor_from_json(c) for c in payload["cursors"])
                if {c.split_id for c in cursors} != allowed:
                    raise DataflowError("FENCED", "EOI cursors differ from source assignment")
                pruned = set(payload.get("pruned_splits", ()))
                if not pruned <= allowed:
                    raise DataflowError("FENCED", "pruned input differs from source assignment")
                completed = set()
                for split in assignment.source_splits:
                    if split.split_id not in pruned:
                        continue
                    if self._terminal_stop_authorized(event, split.split_id):
                        continue  # Driver demand permits a prefix, never an EOI fact.
                    if not self._source_demand_satisfied(split.source_id):
                        raise DataflowError("FENCED", "source stop lacks downstream completion proof")
                    completed.add(split.split_id)
                if self._checkpoint is not None:
                    self._checkpoint.observe_input_satisfied(completed)
                    self._checkpoint.observe_source_eoi(cursors)
                self._done.add(event.allocation_id)
        elif event.kind == 'checkpoint_wait':
            if set(payload) != {'activity_generation', 'sequence', 'partition_id', 'occurrence_id'}:
                raise DataflowError('INVALID_CONTRACT', 'finite checkpoint wait has invalid fields')
            generation, sequence = payload['activity_generation'], payload['sequence']
            expected = endpoint.execution_view().activity_generation
            if (type(generation) is not int or not 0 < generation <= expected
                    or type(sequence) is not int or not 0 < sequence < 2**63):
                raise DataflowError('FENCED', 'finite checkpoint wait has invalid live generation')
            if payload['partition_id'] not in active_partitions:
                raise DataflowError('FENCED', 'finite checkpoint wait differs from worker partition')
            occurrence = payload['occurrence_id']
            if occurrence is not None and type(occurrence) is not str:
                raise DataflowError('INVALID_CONTRACT', 'finite checkpoint wait occurrence must be an identifier')
            if occurrence is not None:
                assigned = {n for stage in endpoint.execution_view().assignment.stages for n in stage.occurrences}
                node = next((n for n in self._graph.nodes if n.occurrence_id == occurrence), None)
                mode = business_wait_mode(node.kernel) if node is not None else None
                finite_finish = (mode == 'finite_finish'
                    and node.kernel.inputs
                    and all(p.requirement == 'finite_complete' for p in node.kernel.inputs))
                work_retirement = (mode == 'work_retirement'
                    and node.kernel.inputs
                    and all(p.requirement == 'incremental' for p in node.kernel.inputs)
                    and self._durable_residency is not None)
                # The adapter proves its business boundary. Live work identity
                # and the driver's actual retirement requirement authorize it.
                if occurrence not in assigned or not (finite_finish or work_retirement):
                    raise DataflowError('FENCED', 'checkpoint wait lacks a sealed business drain boundary')
            sequences = self._checkpoint_wait_sequence
            if generation != expected or sequence <= sequences.get(event.allocation_id, 0):
                return  # Delayed control evidence never changes the current frontier.
            sequences[event.allocation_id] = sequence
            if occurrence is None:
                self._checkpoint_finite_wait.pop(event.allocation_id, None)
            else:
                self._idle.discard(event.allocation_id)
                self._checkpoint_finite_wait[event.allocation_id] = (
                    generation, event.boot_id, (event.work_id, event.assignment_epoch))
        elif event.kind == "idle":
            generation = payload.get('activity_generation', 0)
            expected = endpoint.execution_view().activity_generation
            if type(generation) is not int or not 0 <= generation <= expected:
                raise DataflowError('FENCED', 'idle activity generation differs from its live worker')
            # Activation may have queued idle while restored credit was still
            # held. A later resume/input invalidates it even if the old event
            # reaches the driver first; only the current quiet frontier cuts.
            if generation == expected:
                if self._operator_checkpoint is not None and 'operator_heads' in payload:
                    from .operator_execution import observe_quiet_work
                    observe_quiet_work(self, endpoint=endpoint, event=event, work=work)
                self._idle.add(event.allocation_id)
                getattr(self, '_checkpoint_finite_wait', {}).pop(event.allocation_id, None)
                if payload.get('source_done') is True and work.source_split_ids:
                    # Flow-credit availability only. Finality still requires the
                    # original authenticated cursor in an actual contribution.
                    self._source_done.add(event.allocation_id)
                    binding = self._source_window_binding(endpoint)
                    current = self._source_windows.get(binding)
                    if current is not None and current['grant'] is not None and any(
                            key[1] not in self._source_done and value['grant'] is None
                            for key, value in self._source_windows.items()):
                        self._source_credit_needs_rotation = True
                if self._operator_checkpoint is not None and 'operator_heads' in payload:
                    from .operator_sources import resume_quiet_source
                    resume_quiet_source(self, endpoint, payload=payload, work=work)
        elif event.kind == "cut":
            raise DataflowError('INVALID_CONTRACT', 'Synchronous cut contributions are retired; use registered capture')

    def _current_work_endpoints(self):
        """Select business owners while the original pump still services every physical shell."""
        return {allocation: endpoint for allocation, endpoint in self._endpoints.items()
                if endpoint.logical_worker_identity[1] is not None}

    def _active_work_assignments(self):
        """Current computation excludes undispatched and completed WAIT_RELEASE work."""
        result = {}
        for key, owner in self._phase_work_assignments.items():
            if key not in self._started_works or key in self._pending_completions:
                continue
            allocation, boot, epoch = owner
            endpoint = self._endpoints.get(allocation)
            if (endpoint is None or not endpoint.binding_snapshot().work_started or endpoint.worker_identity[1] != boot
                    or endpoint.logical_worker_identity[1] != (key, epoch)):
                raise DataflowError('FENCED', 'Active work lost its original started physical owner')
            result[key] = self._works[key], owner
        return result

    def _completed_allocations(self, workers):
        return {allocation for allocation, endpoint in workers.items()
                if endpoint.logical_worker_identity[1][0] in self._pending_completions}

    @staticmethod
    def _owns_current_work(workers, work_id, owner):
        allocation, boot, epoch = owner
        endpoint = workers.get(allocation)
        return endpoint is not None and (endpoint.worker_identity[1], endpoint.logical_worker_identity[1]) == (boot, (work_id, epoch))

    def _phase_drained(self, workers):
        # A released Work can still be a completed participant. An idle shell
        # has no bearing on whether a planned Work has drained.
        if self._whole_pending and not self._stopping:
            return False
        # Source EOI is an input fact. In a parked wave, it may precede a
        # necessary absent producer's stopped tail and natural completion.
        # Treating EOI as completed work recuts the same wave indefinitely.
        return all(work_id in self._pending_completions for work_id in self._phase_work_assignments)

    def _current_work(self, endpoint):
        binding = endpoint.logical_worker_identity[1]
        return self._works[binding[0]] if binding is not None else None

    def _has_source_work(self, endpoint):
        work = self._current_work(endpoint)
        return work is not None and bool(work.source_split_ids)

    def _work_completed(self, stage, partition):
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        image = self._restore_image
        key = compute_whole_work_id(self._action.action_id, self._physical.plan_revision, stage.stage_id, partition)
        if self._operator_checkpoint is not None:
            return key in self._operator_completed_work or bool(self._pending_completions.get(key, {}).get('released'))
        return image is not None and key in image.completed_work

    def _confirmed_stage_ids(self):
        """Whole value dependencies need an entire original acknowledged input."""
        if self._operator_checkpoint is not None:
            return frozenset(stage.stage_id for stage in self._physical.stages
                if all(self._work_completed(stage, partition) for partition in stage.partitions))
        image = self._restore_image
        if image is None:
            return frozenset()
        if not self._checkpoint.is_latest_image(image):
            raise DataflowError('FENCED', 'Value dependencies require the original current recovery ACK')
        complete_domains = set()
        for domain, policy in self._physical.chunk_policies.items():
            frontier = image.chunk_frontiers.get(domain)
            if (frontier is None or not frontier.finished
                    or frontier.next_split_ordinal != len(policy.source_split_ids)
                    or frontier.next_chunk_ordinal != 0 or frontier.head_output_rows != 0
                    or frontier.building_chunks or frontier.ready_work or frontier.completed
                    or {cursor.split_id for cursor in frontier.source_cursors} != set(policy.source_split_ids)
                    or not all(cursor.end_of_input for cursor in frontier.source_cursors)):
                continue
            # Still-retained output remains readable under this ACK's custody;
            # physical release is not another requirement to consume its value.
            complete_domains.add(domain)
        completed = set()
        for stage in self._physical.stages:
            domains = {domain for domain, policy in self._physical.chunk_policies.items()
                       if set(stage.occurrences).intersection(policy.occurrences[1:])}
            if domains:
                if len(domains) != 1 or not set(stage.occurrences) <= set(
                        self._physical.chunk_policies[next(iter(domains))].occurrences):
                    raise DataflowError('FENCED', 'Value input stage crossed its sealed chunk domain')
                if domains <= complete_domains:
                    completed.add(stage.stage_id)
            elif all(self._work_completed(stage, partition) for partition in stage.partitions):
                completed.add(stage.stage_id)
        return frozenset(completed)

    def _restore_completed_channels(self):
        """Restore acknowledged output facts without constructing completed kernels."""
        from demiflow.execution.checkpoint.residency import frontier as read_worker_frontier
        from demiflow.execution.contracts.dataflow import RECOVERY_IMAGE_SCHEMA
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, decode_wire
        from demiflow.execution.exchange.dataflow_channels import (
            channel_producer_completions, read_completion_frontiers, read_cut_finite_outputs,
            read_cut_output_stops,
        )
        image = self._restore_image
        if image is None or image.schema not in (RECOVERY_IMAGE_SCHEMA, 'demiflow.dataflow_recovery_image.v7'):
            return
        from .downstream_satisfaction import restore_demands
        restore_demands(self)
        remaining = self._bounds.max_state_bytes
        specs = {item.channel_id: item for item in self._physical.exchanges}
        edges = {item.edge_id: item for item in specs.values()}
        def restore_tail(spec, producer, frontier):
            if 'transport_tails' not in frontier:
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Original output lacks per-target tail evidence; start a new run')
            tails = frontier['transport_tails'].get(spec.edge_id, {})
            self._exchange.restore_target_eoi({'scope': 'edge', 'edge_id': spec.edge_id,
                'producer_partition': producer, 'target_partition': target,
                'route_epoch': spec.route_epoch, 'last_route_sequence': tails.get(target)}
                for target in spec.consumer_partitions)
            self._exchange.edge_eoi.add((spec.edge_id, producer))
        stopped = set()
        for ref in image.completed_work.values():
            remaining -= ref.size_bytes
            if remaining < 0:
                raise DataflowError('BUDGET_EXCEEDED', 'Completed work recovery exceeds the control envelope')
            residency = getattr(self, '_control_residency', None)
            port = residency.retained_port() if residency is not None else None
            if port is not None:
                port.reserve_raw(ref.size_bytes)
            completed = (decode_wire if port is None else port.decode_wire)(b''.join(self._store.read(ref,
                max_bytes=self._bounds.max_control_bytes)), type_name='WorkCompletion', bounds=self._bounds)
            channels = read_completion_frontiers(completed, physical=self._physical,
                store=self._store, bounds=self._bounds, frame_call=None if port is None else port.frame_call)
            if image.completed_work.get(completed.work_id) != ref:
                raise DataflowError('FENCED', 'Completed frontier differs from its original acknowledged work')
            self._completed_frontier_coordinates[completed.work_id] = (
                ref, completed.stage_id, completed.partition_id)
            for channel_id, frontier in channels.items():
                spec = specs[channel_id]
                if frontier['closed_inputs']:
                    self._exchange.record_input_satisfied(spec.edge_id, completed.partition_id)
                if frontier['emitted_eoi'] and spec.mode != 'finite_sealed':
                    restore_tail(spec, completed.partition_id, frontier)
                    if self._graph_write is not None:
                        self._graph_write.observe_eoi(spec, completed.partition_id)
                seal = frontier['channel_state']['seal_ref']
                if seal is not None:
                    existing = self._exchange.finite_seals.get(channel_id)
                    restored = ArtifactRef(**seal)
                    if existing is not None and existing != restored:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Completed finite seal differs from the recovery image')
                    self._exchange.finite_seals[channel_id] = restored
                for producer in channel_producer_completions(frontier['channel_state']):
                    self._exchange.record_finite_completion(spec, producer, store=self._store)
                if frontier['channel_state'].get('stopped'):
                    stopped.add((channel_id, completed.partition_id))
        owners = {compute_participant_id(stage.stage_id, p): p for stage in self._physical.stages
                  for p in stage.partitions}
        roots = set(image.material_roots)
        for contribution in image.contributions:
            if contribution.completion_ref is not None:
                continue
            partition = owners[contribution.participant_id]
            frontier = read_worker_frontier(contribution, partition, self._store,
                self._bounds, image=image, physical=self._physical)
            self._exchange.observe_finished_ports(partition, frontier)
            # An active cut can save the producer's real EOI before its
            # finite-completion event reaches this driver. The restored runner
            # correctly does not emit that EOI twice. Rebuild readiness from
            # 11's authenticated successful manifests in the ACKed cut; an
            # unfinished saved spool never authorizes a downstream consumer.
            work = (image.cut.work_specs or {}).get(contribution.work_id)
            if work is not None:
                sealed, _ = read_cut_finite_outputs(contribution, work=work,
                    physical=self._physical, store=self._store, bounds=self._bounds)
                for spec, producer in sealed:
                    self._exchange.record_finite_completion(spec, producer, store=self._store)
            for edge_id, tails in frontier.get('transport_tails', {}).items():
                spec = edges.get(edge_id)
                if spec is None or spec.mode == 'finite_sealed':
                    raise DataflowError('CORRUPT_ARTIFACT', 'Recovered output progress lacks its original exchange')
                self._exchange.restore_target_progress(spec, partition, tails)
            for edge_id in frontier.get('emitted_eoi', ()):
                spec = edges.get(edge_id)
                if spec is not None and spec.mode != 'finite_sealed' and partition in spec.producer_partitions:
                    restore_tail(spec, partition, frontier)
            for edge_id in frontier.get('closed_inputs', ()):
                spec = edges.get(edge_id)
                if spec is not None and partition in spec.consumer_partitions:
                    self._exchange.record_input_satisfied(edge_id, partition)
            for channel_id in read_cut_output_stops(contribution, partition=partition, physical=self._physical,
                    store=self._store, bounds=self._bounds, material_roots=roots):
                stopped.add((channel_id, partition))
        for channel_id, partition in sorted(stopped):
            self._exchange.record_output_stopped(specs[channel_id], partition)

    def _accept_work_completion(self, event):
        work = self._works.get(event.work_id)
        if work is not None and (work.chunk is not None or any(
                work.stage_id == state['stages'][0] for state in self._chunk_domains.values())):
            from .chunk_domains import accept_completion
            return accept_completion(self, event)
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        from demiflow.execution.exchange.dataflow_channels import read_completion_frontiers
        from demiflow.execution.contracts.recovery_contract import identity
        ref = event.payload_ref
        owner = self._phase_work_assignments.get(event.work_id)
        work = self._works.get(event.work_id)
        if (work is None or owner != (event.allocation_id, event.boot_id, event.assignment_epoch)
                or ref is None or event.allocation_id not in self._done):
            raise DataflowError('FENCED', 'Work completion lacks its original dispatch and actual completion observation')
        prior = self._pending_completions.get(work.work_id)
        if prior is not None:
            if prior['ref'] != ref:
                raise DataflowError('INVALID_CONTRACT', 'Work completion changed after being adopted')
            if not prior['released']:
                if (self._cut is not None and work.work_id in (self._cut.work_specs or {})
                        and prior['completion'].participant_id not in self._contributions
                        and not self._capture_owns(work.work_id)):
                    self._adopt_completion_contribution(ref)
                self._send_completion_accepted(work.work_id)
            return
        if (len(self._pending_completions) >= self._bounds.max_partitions
                or sum(item['ref'].size_bytes for item in self._pending_completions.values()
                       if type(item['ref']) is ArtifactRef)
                    + ref.size_bytes > self._bounds.max_state_bytes):
            raise DataflowError('BUDGET_EXCEEDED', 'Pending work completions exceed the original metadata budget')
        residency = getattr(self, '_control_residency', None)
        port = residency.event_port(event) if residency is not None else None
        if residency is None:
            raise DataflowError('FENCED', 'Completion lost its original prepaid control owner')
        residency.check_completion(work, owner=owner, encoded_bytes=ref.size_bytes)
        value = decode_wire(b''.join(self._store.read(ref, max_bytes=self._bounds.max_control_bytes)),
            type_name='WorkCompletion', bounds=self._bounds)
        from .work_satisfaction import validate_completion
        validate_completion(self, value)
        from ..worker.checkpoint_budget import work_completion_member_limits
        from ..contracts.control_memory import validate_work_completion_limits
        stage = next(stage for stage in self._physical.stages if stage.stage_id == work.stage_id)
        validate_work_completion_limits(value, work_completion_member_limits(
            self._graph, self._physical, stage=stage, work=work), bounds=self._bounds)
        if ((value.run_id, value.action_id, value.attempt, value.fence, value.plan_id, value.plan_revision)
                != (self._run_id(), self._action.action_id, self._attempt(), self._fence(),
                    self._physical.plan_id, self._physical.plan_revision)
                or (value.work_id, value.stage_id, value.partition_id, value.chunk)
                    != (work.work_id, work.stage_id, work.partition_id, work.chunk)
                or (value.allocation_id, value.boot_id, value.assignment_epoch) != owner
                or {cursor.split_id for cursor in value.sources} != set(work.source_split_ids)):
            raise DataflowError('FENCED', 'Completion differs from the dispatched logical and physical identity')
        endpoint = self._endpoints[event.allocation_id]
        sources = {split.split_id: split for split in endpoint.execution_view().assignment.source_splits}
        for cursor in value.sources:
            if (not cursor.end_of_input and not self._terminal_stop_authorized(event, cursor.split_id)
                    and not self._source_demand_satisfied(sources[cursor.split_id].source_id)):
                raise DataflowError('FENCED', 'Finished source lacks original downstream stop authority')
        frontiers = read_completion_frontiers(value, physical=self._physical, store=self._store, bounds=self._bounds,
                                              frame_call=None if port is None else port.frame_call)
        if self._operator_checkpoint is not None:
            from .operator_execution import validate_completion
            validate_completion(self, work, frontiers)
        durable_deliveries = {key: payload for doc in frontiers.values()
                              for key, payload in doc['durable_deliveries'].items()}
        hold = identity(['driver-work-completion-v1', value.run_id, value.action_id,
                         value.allocation_id, value.boot_id, value.work_id, value.assignment_epoch])
        receipt = self._store.retain_closure(ref, owner=hold)
        if receipt.present is not True or receipt.charged_bytes != 0:
            raise DataflowError('UNKNOWN_EFFECT', 'Driver has not fully adopted work completion material')
        self._pending_completions[work.work_id] = dict(ref=ref, completion=value, owner=hold,
            durable_deliveries=durable_deliveries,
            accepted=False, released=False, committed=False, hold_released=False)
        residency.adopt_completion(work.work_id)
        self._idle.add(event.allocation_id)
        if (self._cut is not None and work.work_id in (self._cut.work_specs or {})
                and value.participant_id not in self._contributions and not self._capture_owns(work.work_id)):
            self._adopt_completion_contribution(ref)
        self._send_completion_accepted(work.work_id)

    def _adopt_completion_contribution(self, ref):
        # 13 already owns this immutable DTO in its original pending cut. The
        # driver creates its own index only after admitting that additional
        # retained view; a small release event does not pay for an entire cut.
        contribution = self._checkpoint.contribute_completion(self._cut.cut_id, ref)
        if self._contributions.get(contribution.participant_id) != contribution:
            residency = getattr(self, '_control_residency', None)
            if residency is not None:
                residency.reserve_retained((contribution.participant_id, contribution))
            self._contributions[contribution.participant_id] = contribution

    def _send_completion_accepted(self, work_id):
        capture = self._capture_round
        if (capture is not None and work_id in capture.registrations
                and work_id not in capture.saved):
            # Registration already bound this original physical work. Keep
            # that binding until its actual capture/completion outcome arrives,
            # including a downstream-first request not sent to this work yet.
            # Accepting completion now would authorize physical work release
            # and erase the sole endpoint that can answer the registered cut.
            return
        from demiflow.execution.contracts.checkpoint import artifact_json
        item = self._pending_completions[work_id]
        if item['released']:
            return  # A duplicate completion cannot rebind an already reused shell.
        value = item['completion']
        endpoint = self._endpoints[value.allocation_id]
        work = self._works[work_id]
        if work.chunk is not None and not item['domain_advanced']:
            return
        self._seal_completed_source_window(value)
        self._services.journal_service.register_worker(endpoint.execution_view().assignment.lease,
            endpoint.execution_view().assignment.stages[0].occurrences, work=work,
            assignment_epoch=value.assignment_epoch, business_enabled=False)
        command = {'kind': 'work_completion_accepted', 'work_id': work_id,
            'assignment_epoch': value.assignment_epoch,
            'completion_ref': artifact_json(item['ref']) if type(item['ref']) is ArtifactRef else item['ref']}
        if work.chunk is not None:
            command.update(schema='demiflow.work_completion_accepted.v1',
                           transfer_operation_id=item['transfer_operation_id'])
        endpoint.send_business(command)
        endpoint.flush_business()
        item['accepted'] = True

    def _accept_work_released(self, event):
        payload = event.payload
        chunk = event.schema == 'demiflow.dataflow_event.v5'
        if payload is None or set(payload) != ({'completion_ref', 'completion_digest'} if chunk else {'completion_ref'}):
            raise DataflowError('INVALID_CONTRACT', 'Work release has no exact completion identity')
        ref = ArtifactRef(**dict(payload['completion_ref'])) if payload['completion_ref'] is not None else payload['completion_digest']
        released = (event.work_id, event.assignment_epoch, ref)
        if self._last_released_work.get(event.allocation_id) == released:
            return
        item = self._pending_completions.get(event.work_id)
        if (item is None or not item['accepted'] or item['ref'] != ref
                or self._phase_work_assignments.get(event.work_id)
                    != (event.allocation_id, event.boot_id, event.assignment_epoch)):
            raise DataflowError('FENCED', 'Work release differs from its adopted pending work')
        lease = self._scheduler.leases[event.allocation_id]
        self._services.journal_service.release_work(lease, work_id=event.work_id,
            assignment_epoch=event.assignment_epoch, completion_ref=ref,
            **({'completion': item['completion'], 'released_event': event} if type(ref) is str else {}))
        self._scheduler.complete(event.work_id, assignment_epoch=event.assignment_epoch, completion_ref=ref)
        self._endpoints[event.allocation_id].release_work(event.work_id,
            assignment_epoch=event.assignment_epoch, completion_ref=ref)
        self._last_released_work[event.allocation_id] = released
        partition = self._works[event.work_id].partition_id
        if self._by_partition.get(partition) is self._endpoints[event.allocation_id]:
            del self._by_partition[partition]
        self._idle.discard(event.allocation_id)
        self._done.discard(event.allocation_id)
        self._source_done.discard(event.allocation_id)
        # The exact current work has now physically released. It can no
        # longer owe a finite business drain even if another member has not
        # reached cut admission. Duplicate old releases returned above.
        self._checkpoint_finite_drain = getattr(self, '_checkpoint_finite_drain', frozenset()) - {event.allocation_id}
        self._checkpoint_pressure_sequences.pop(event.work_id, None)
        self._work_satisfactions.pop(event.work_id, None)
        self._whole_registrations.pop(event.work_id, None)
        self._terminal_frontier_requests.pop(event.work_id, None)
        for key in tuple(self._demand_frontier_requests):
            if key[0] == event.work_id:
                del self._demand_frontier_requests[key]
        item['released'] = True
        self._release_completed_hold(item)
        binding = (self._action.action_id, event.allocation_id, event.boot_id,
                   event.work_id, event.assignment_epoch)
        if self._physical.operator_checkpoint is not None:
            # This table owns only grant delivery for live work. 07 retains
            # any unconfirmed debt after release; deleting send metadata does
            # not refund it or discard immutable source confirmation facts.
            for key in tuple(self._source_windows):
                if key[:5] == binding:
                    del self._source_windows[key]
            return
        window = self._source_windows.get(binding)
        if window is not None and window['acknowledged'] >= window['operation']:
            del self._source_windows[binding]

    def _accept_chunk_ready(self, event):
        from .chunk_domains import accept_ready
        return accept_ready(self, event)

    def _advance_chunk_frontier(self, domain_id):
        from .chunk_domains import advance
        return advance(self, domain_id)

    def _release_completion_custody(self, item):
        value, ref = item['completion'], item['ref']
        store = self._store
        if value.chunk is not None:
            from .chunk_domains import _scope_store
            store = _scope_store(self, value.chunk)
        # Inline completion is not a durable object. Only its actual final
        # sink roots were retained; peer bodies keep their original owner.
        roots = (ref,) if type(ref) is ArtifactRef else tuple(value.sinks.values())
        failure = None
        for root in roots:
            try:
                reply = store.release_closure(root, owner=item['owner'])
                if reply.present is not None or reply.charged_bytes != 0:
                    raise DataflowError('UNKNOWN_EFFECT', 'Driver completion hold cleanup is not confirmed')
            except BaseException as exc:
                failure = _retain_cleanup_error(failure, exc, 'Completion root cleanup also failed: ')
        if failure is not None:
            raise failure
        item['hold_released'] = True

    def _release_completed_hold(self, item):
        if item['committed'] and item['released'] and not item['hold_released']:
            self._release_completion_custody(item)

    def _retire_confirmed_whole_completions(self):
        """Reuse physical slots without retaining every phase completion DTO."""
        if (self._cut is not None or self._capture_round is not None
                or self._publication_future is not None
                or self._awaiting_capture_image is not None or self._awaiting_release_image is not None):
            return
        image = self._restore_image
        if image is None or not self._pending_completions:
            return
        if not self._checkpoint.is_latest_image(image):
            raise DataflowError('FENCED', 'Completion retirement requires the original current recovery ACK')
        for work_id in tuple(self._pending_completions):
            ref = image.completed_work.get(work_id)
            if ref is not None and self._control_residency.retire_confirmed_whole_completion(
                    work_id, completion_ref=ref):
                # The immutable recovery image remains the completion proof.
                # A released physical shell no longer owns this computation.
                self._phase_work_assignments.pop(work_id, None)
                self._started_works.discard(work_id)
                self._work_restore_refs.pop(work_id, None)
                self._restored_window_frontiers.pop(work_id, None)

    def _terminal_stop_authorized(self, event, split_id):
        authorized = self._terminal_stop_sources.get(event.allocation_id)
        return (authorized is not None
                and authorized[:6] == (event.boot_id, event.attempt, event.fence, event.plan_revision,
                                       event.work_id, event.assignment_epoch)
                and split_id in authorized[6])

    def _source_demand_satisfied(self, occurrence):
        # One bounded graph walk, including diamonds and deep fused chains.
        # A terminal with no outgoing edge needs an actual satisfaction fact;
        # merely arriving at a leaf does not establish early completion.
        outgoing = {}
        for edge in self._graph.edges:
            outgoing.setdefault(edge.producer, []).append(edge)
        transports = {edge.edge_id: edge for edge in self._physical.exchanges}
        stages = {member: stage for stage in self._physical.stages for member in stage.occurrences}
        memo, active, dependencies = {}, set(), {}
        pending = [(occurrence, False)]
        while pending:
            current, expanded = pending.pop()
            if current in memo:
                continue
            if expanded:
                memo[current] = bool(outgoing.get(current)) and all(memo[child] for child in dependencies[current])
                active.remove(current)
                continue
            if current in active:
                raise DataflowError('FENCED', 'Sealed source demand contains a cycle')
            active.add(current)
            children = []
            for edge in outgoing.get(current, ()):
                spec = transports.get(edge.edge_id)
                stage = stages.get(edge.producer)
                partitions = (spec.consumer_partitions if spec is not None else
                    stage.partitions if stage is not None and stages.get(edge.consumer) is stage else None)
                if partitions is not None and self._exchange.consumers_satisfied(edge.edge_id, partitions):
                    continue
                children.append(edge.consumer)
            dependencies[current] = children
            pending.append((current, True))
            pending.extend((child, False) for child in children if child not in memo)
        return memo[occurrence]

    def _finite_phase_metadata(self, phase_index, *, phase_done):
        """Freeze never-dispatched partitions alongside the actual cut owners.

        A finite phase can need several waves of the same physical workers.
        Pending partitions have no worker state; dispatched but unconfirmed
        work remains in the cut's original work/assignment maps. After a wave
        is ACKed, retain the explicit projection even when its pending set is
        empty so the coordinator can prove the whole phase really completed.
        """
        prior = self._checkpoint.residency
        if not (self._whole_pending or len(self._phases) > 1 or self._completed_stages
                or prior is not None and prior.get('schema') == 'demiflow.finite_residency.v2'):
            return None
        from demiflow.execution.checkpoint.residency import finite_metadata
        return finite_metadata(active_stages=self._phases[phase_index],
            completed_stages=self._completed_stages, phase_done=phase_done,
            satisfied_splits=self._checkpoint.satisfied_splits(),
            finite_seals=self._exchange.finite_seals,
            pending_partitions=tuple(self._whole_pending))

    def _advance_cut(self):
        if (self._chunk_domains and not self._checkpoint_requested and self._cut is None
                and not all(state['finished'] for state in self._chunk_domains.values())):
            return  # Source/compute EOF alone cannot finalize an unfinished domain.
        if self._storage_pause_round is not None:
            pause = self._storage_pause_round
            pause.advance()
            if not pause.complete:
                return
            self._storage_pause_round = None
            self._last_storage_pause = pause
            if pause.failure is not None:
                raise pause.failure
            if not pause.invalidated and not self._action.context.journal.ensure_checkpoint_plan_capacity(
                    self._fence(), self._action.action_id, physical_digest=self._physical.plan_id):
                if pause.result is not None and pause.result['blocked'] is None:
                    raise DataflowError('BUDGET_EXCEEDED',
                        'Retained runtime material leaves insufficient space for the next checkpoint')
                raise DataflowError('CAPACITY_PENDING',
                    'Original physical ownership still prevents checkpoint space reclamation')
            if self._resume_after_storage:
                self._resume_after_storage = False
                self._resume_workers()
            return
        if self._awaiting_capture_image is not None:
            if not self._capture_round.all_released:
                return
            image = self._awaiting_capture_image
            self._awaiting_capture_image = None
            self._capture_round = None
            self._finish_publication_release(image)
            return
        if self._awaiting_release_image is not None:
            if any(not item['released'] for key, item in self._pending_completions.items()
                   if key in self._phase_work_assignments):
                return
            image = self._awaiting_release_image
            self._awaiting_release_image = None
            self._advance_after_publication(image)
            return
        phase_index = (self._durable_residency.active_index if self._durable_residency is not None else self._phase_index)
        if self._publication_future is not None:
            self._poll_publication()
            return
        self._check_checkpoint_deadline()
        if self._state in ("succeeded", "failed", "cancelled"):
            return
        workers = self._current_work_endpoints()
        finished_workers = self._completed_allocations(workers)
        phase_drained = self._phase_drained(workers)
        self._idle.update(finished_workers)
        # This is only a pre-admission business gate. After begin, a completed
        # member can release its physical work (and leave _idle) while another
        # registered member still owes its capture outcome. Rechecking the old
        # cohort then would prevent that original round from ever advancing.
        if (self._cut is None and getattr(self, '_checkpoint_finite_drain', ())
                and not self._checkpoint_finite_drain <= self._idle):
            return
        if self._capture_round is not None:
            self._capture_round.advance()
            self._publish_ready_capture()
            return
        if self._chunk_domains:
            from .chunk_domains import start_capture
            start_capture(self)
            return
        # A normal checkpoint fixes each actual unit's local boundary. Idle
        # and exchange-wide can_cut are not capture authorization or prerequisites.
        if self._cut is None and not self._checkpoint_requested and not self._stopping:
            sources = {key for key, endpoint in workers.items() if self._has_source_work(endpoint)}
            if (sources - self._done and sources <= self._idle | self._done
                    and (self._checkpoint_progress() > 0 or self._source_credit_needs_rotation)):
                self.request_checkpoint()
        # EOF can precede natural completion material; keep servicing its owner.
        if (self._cut is None and not self._checkpoint_requested and not self._stopping
                and phase_drained and workers.keys() - finished_workers):
            return
        durable = self._durable_residency
        completed_ids = set(self._restore_image.completed_work) if self._restore_image is not None else set()
        all_confirmed = len(completed_ids) == sum(len(stage.partitions) for stage in self._physical.stages)
        owners = {key: owner for key, owner in self._phase_work_assignments.items() if key not in completed_ids}
        requested = (self._checkpoint_requested or self._stopping or phase_drained
                     or durable is not None and workers.keys() <= self._idle)
        if self._cut is None and requested and (owners or all_confirmed):
            if not all(key in self._pending_completions or self._owns_current_work(workers, key, owner)
                       for key, owner in owners.items()):
                return
            if not self._ensure_checkpoint_capacity():
                return
            self._start_checkpoint_deadline()
            self._source_exhausted = self._checkpoint.sources_exhausted()
            phase_done = (not self._whole_pending
                          and self._phase_work_assignments.keys() <= completed_ids | self._pending_completions.keys())
            if not owners and all_confirmed:
                # No actual member remains to register. The original complete
                # image still supplies every natural completion to this final cut.
                self._cut = self._checkpoint.begin(final=True, participants=(), work_specs={},
                    work_assignments={}, completed_work={}, chunk_frontiers={}, handoff_completions={},
                    checkpoint_storage_bytes=self._physical.checkpoint_storage_bytes)
            else:
                if durable is not None:
                    final = durable.final(phase_done, completed_work_ids=frozenset(completed_ids),
                        chunk_frontiers={}) and self._checkpoint.inputs_complete()
                    residency = None
                    residency_inputs = self._durable_metadata_inputs(phase_done, owners=owners)
                else:
                    final = (phase_done and phase_index == len(self._phases) - 1
                             and self._checkpoint.inputs_complete())
                    residency = self._finite_phase_metadata(phase_index, phase_done=phase_done)
                    residency_inputs = None
                from .checkpoint_capture import CaptureRound
                completed = {key: self._pending_completions[key]['ref'] for key in owners
                             if key in self._pending_completions}
                self._capture_round = CaptureRound(self, {key: self._works[key] for key in owners}, owners,
                    completed=completed, residency=residency, residency_inputs=residency_inputs, final=final)
                self._cut = self._capture_round.cut
                self._capture_round.advance()
        self._publish_ready_capture()

    def _durable_metadata_inputs(self, phase_done, *, owners, works=None, chunk_frontiers=None):
        """Freeze this actual work window and prior ACK, never planned groups."""
        works = self._works if works is None else works
        confirmed = self._durable_residency._confirmed_ids(self._restore_image)
        if self._control_residency is not None:
            self._control_residency.reserve_retained((owners, confirmed, chunk_frontiers), copies=2)
        return self._durable_residency.metadata_inputs(phase_done, self._checkpoint.satisfied_splits(),
            active_work_assignments={key: (works[key], owner) for key, owner in owners.items()
                                     if key not in confirmed},
            completed_work_ids=confirmed, chunk_frontiers=chunk_frontiers or {},
            confirmed_image=self._restore_image)

    def _publish_ready_capture(self):
        if self._cut is None or not set(self._cut.participants) <= self._contributions.keys():
            return
        durable = self._durable_residency
        if durable is not None and not self._chunk_domains and self._cut.participants:
            from demiflow.execution.checkpoint.residency import prove_durable_contributions
            prove_durable_contributions(self._physical, self._cut, self._contributions,
                store=self._store, bounds=self._bounds,
                transform_occurrences=frozenset(n.occurrence_id for n in self._graph.nodes if n.kind == 'transform'),
                prove_frontier=self._exchange.prove_frontier)
            completed_ids = set(self._restore_image.completed_work) if self._restore_image is not None else set()
            completed_ids.update(item.work_id for item in self._contributions.values()
                                 if item.completion_ref is not None)
            self._checkpoint.update_residency(self._cut, residency_inputs=self._durable_metadata_inputs(
                not self._whole_pending and self._phase_work_assignments.keys() <= completed_ids,
                owners=self._cut.work_assignments, works=self._cut.work_specs,
                chunk_frontiers=self._cut.chunk_frontiers))
        elif durable is not None and self._chunk_domains and self._cut.participants:
            # Chunk progress does not imply completion of the physical cohort.
            # Its same-cut work window and exact typed frontiers are sufficient
            # for 13; only a prior ACK supplies completed_work_ids.
            self._checkpoint.update_residency(self._cut, residency_inputs=self._durable_metadata_inputs(
                False, owners=self._cut.work_assignments, works=self._cut.work_specs,
                chunk_frontiers=self._cut.chunk_frontiers))
        self._start_publication()

    def _publication_receipts(self):
        """Freeze the existing live receipt membership before publisher startup."""
        capture = self._capture_round
        targets = []
        for endpoint in self._endpoints.values():
            for contribution in self._contributions.values():
                if (contribution.allocation_id != endpoint.worker_identity[0]
                        or contribution.boot_id != endpoint.worker_identity[1]
                        or contribution.cut_id != self._cut.cut_id
                        or contribution.completion_ref is not None):
                    continue
                if (capture is not None and capture.chunk
                        and capture.anchor_by_work[contribution.work_id] != contribution.work_id):
                    continue  # One physical handle retains the complete original bundle.
                capture_id = (capture.registrations[contribution.work_id].capture_id
                              if capture is not None else None)
                targets.append((endpoint, contribution, capture_id))
        if capture is not None:
            # Selected material has its own registered capture and real body
            # holds, even when it shares the business work's physical worker.
            # Freeze every original receipt before ACK, then use the identical
            # command afterward. No material receipt advances business state.
            for capture_id, fragment in sorted(capture.gaps.fragments.items()):
                work_id = fragment['identity'][0]
                contribution = next((value for _, value, _ in targets if value.work_id == work_id), None)
                if contribution is None or fragment['adopted'] is None:
                    raise DataflowError('FENCED', 'Material receipt lacks its original saved/adopted work boundary')
                targets.append((fragment['endpoint'], contribution, capture_id))
        return tuple(targets)

    def _publication_receipt(self, image, contribution, *, capture_id, proof=None):
        """Use the identical full receipt before ACK admission and after ACK send."""
        from ..contracts.dataflow import thaw_json
        if proof is not None and (proof.cut_id, proof.plan_id, proof.action_id, proof.sequence) != (
                image.cut.cut_id, self._physical.plan_id, self._action.action_id, image.cut.sequence):
            raise DataflowError('FENCED', 'Receipt preflight differs from its original candidate proof')
        extra = {}
        if capture_id is not None:
            prefix = (self._checkpoint.confirmed_prefix(image, contribution.work_id)
                      if proof is None else proof.next_prefixes.get(contribution.work_id))
            if prefix is None:
                raise DataflowError('FENCED', 'Receipt preflight lacks its original work prefix')
            extra = {'capture_id': capture_id, 'next_prefix': thaw_json(prefix)}
        return {'kind': 'receipt', 'cut_id': contribution.cut_id,
            'commit_id': image.commit_id, 'work_id': contribution.work_id,
            'assignment_epoch': contribution.assignment_epoch,
            **self._restored_output_occupancy(contribution.work_id, image,
                opened=None if proof is None else proof.open_blocks), **extra}

    def _preflight_publication_receipts(self, image, proof):
        # Only bounded validation on the original endpoint. No send, receipt
        # installation, frontier advancement or physical refund precedes ACK.
        for endpoint, contribution, capture_id in self._publication_receipt_targets:
            if proof is None and (capture_id is not None
                    or contribution.work_id in self._restored_window_frontiers):
                raise DataflowError('FENCED', 'Receipt preflight has no original candidate boundary')
            endpoint.preflight_receipt(self._publication_receipt(image, contribution,
                capture_id=capture_id, proof=proof))

    def _finish_publication(self, image):
        durable = self._durable_residency
        # ObjectSink.prepare already transfers exactly its generation.
        # Calls finishing during publication append to the next generation.
        self._restore_image = image
        self._seal_source_windows(self._checkpoint.confirmed_source_window_usage(image),
            commit_id=image.commit_id)
        for output in image.drained_outputs:
            self._terminal.acknowledge_drained_output(output)
            state = self._chunk_domains[output.domain_id]
            for entry in state['retained'].values():
                if entry['completion'].work_id in image.chunk_frontiers[output.domain_id].retained_deliveries:
                    entry['output_acknowledged'] = True
        if self._chunk_domains:
            from .chunk_domains import acknowledge_memory_retirements
            acknowledge_memory_retirements(self, image)
        self._checkpoint_deadline = None
        self._clear_checkpoint_wait()
        self._last_checkpoint_rows, self._last_checkpoint_outputs, deliveries, self._last_edge_acks = self._publication_frontiers
        self._capture_progress_frontiers = None
        self._exchange.published(deliveries,
            captured_summaries=self._publication_ack_summaries[self._cut.cut_id])
        self._publication_ack_summaries.clear()
        self._checkpoint_at = time.monotonic()
        for endpoint, contribution, capture_id in self._publication_receipt_targets:
            try:
                endpoint.send_business(self._publication_receipt(image, contribution,
                    capture_id=capture_id))
            except Exception:
                if not self._publication_stopping:
                    raise
        for work_id, ref in getattr(image, 'completed_work', {}).items():
            item = self._pending_completions.get(work_id)
            if item is not None and item['ref'] == ref:
                item['committed'] = True
                self._release_completed_hold(item)
        if (durable is not None and not self._chunk_domains
                and self._cut.participants and not self._publication_stopping):
            parked = self._checkpoint.residency['deliveries']
            for work_id in self._phase_work_assignments:
                item = self._pending_completions.get(work_id)
                if item is not None and not item['released'] and item['durable_deliveries']:
                    self._exchange.transfer_parked_custody(image=image, deliveries=parked,
                        producer=self._endpoints[item['completion'].allocation_id],
                        completion=item['completion'],
                        frontier=item['durable_deliveries'])
        if self._capture_round is not None and not self._capture_round.all_released:
            self._awaiting_capture_image = image
            return
        self._capture_round = None
        self._finish_publication_release(image)

    def _finish_publication_release(self, image):
        """Actual capture and natural-work releases precede the next phase."""
        if (self._phase_work_assignments.keys() <= self._pending_completions.keys()
                and any(not item['released'] for key, item in self._pending_completions.items()
                        if key in self._phase_work_assignments)):
            self._awaiting_release_image = image
            return
        self._advance_after_publication(image)

    def _advance_after_publication(self, image):
        if self._chunk_domains:
            if not self._publication_stopping:
                if self._stopping:
                    if self._publication_resumed:
                        self._cut = None
                        self._contributions.clear()
                        self._checkpoint_requested = True
                    else:
                        self._set_result(image)
                    return
                # Natural finishes that arrived after the fixed capture retain
                # their original owner until its real saver handle is gone.
                from .chunk_domains import observe_completion
                for work_id, item in tuple(self._pending_completions.items()):
                    if item['released']:
                        continue
                    if item['completion'].chunk is not None and not item['domain_advanced']:
                        observe_completion(self, item)
                        item['domain_advanced'] = True
                    self._send_completion_accepted(work_id)
                from .chunk_domains import next_phase
                selected = next_phase(self)
                if (selected is not None and self._durable_residency is not None
                        and selected != self._durable_residency.active_index):
                    self._retire_phase(image, chunk_next=selected)
                    return
                self._continue_after_cut()
            return
        phase_index = self._durable_residency.active_index if self._durable_residency is not None else self._phase_index
        phase_drained = self._phase_drained(self._current_work_endpoints())
        durable = self._durable_residency
        if self._publication_stopping:
            return
        if self._stopping and self._publication_resumed and not image.cut.final:
            # A user may have received a newer prefix while this older cut was
            # publishing. Its ACK cannot complete that later demand. Align the
            # still-live owners once more and commit the actual delivered cut.
            self._cut = None
            self._contributions.clear()
            self._checkpoint_requested = True
            return
        if self._stopping:
            # A satisfied demand commits its actual consumed prefix. Finite
            # kernels can have stopped with an unread tail, so they need not
            # produce natural whole-work completion. Requiring that proof here
            # would recut the same paused prefix forever. The image remains
            # non-final; ordinary action cleanup still drains its live owners.
            self._set_result(image)
            return
        if (phase_drained and any(key not in getattr(image, 'completed_work', {})
                for key in self._phase_work_assignments)):
            self._cut = None
            self._contributions.clear()
            self._checkpoint_requested = True
            return
        if durable is not None:
            if self._cut.final:
                self._set_result(image)
            elif durable.final(phase_drained, completed_work_ids=frozenset(image.completed_work),
                    chunk_frontiers=image.chunk_frontiers) and self._checkpoint.inputs_complete():
                # Completion may arrive after begin froze a non-final cut.
                # Obtain an actual final contribution from the still-live
                # owner; never relabel an already committed cut as final.
                self._cut = None
                self._contributions.clear()
                self._checkpoint_requested = True
            elif self._stopping:
                self._set_result(image)
            elif not phase_drained and durable.can_continue_after_cut(image,
                    active_work_assignments=self._active_work_assignments()):
                # Keep a drainable cohort or the same unfinished cohort chosen
                # by the original readiness facts. A cut without new input is
                # not a reason to rebuild the source before it can discover EOF.
                durable.committed(image, False, residency=self._checkpoint.residency,
                    active_work_assignments=self._active_work_assignments(), keep_current=True)
                self._continue_after_cut()
            else:
                self._retire_phase(image)
        elif phase_drained and phase_index < len(self._phases) - 1:
            self._retire_phase(image)
        elif (phase_drained and self._checkpoint.inputs_complete()
              and not image.cut.final):
            # Native calls can finish after begin froze a non-final cut.
            # Receipt that cut unchanged, then ask the same live owners for
            # a real final contribution before declaring the action done.
            self._cut = None
            self._contributions.clear()
            self._checkpoint_requested = True
        elif self._stopping or phase_drained:
            self._set_result(image)
        else:
            self._continue_after_cut()

    def _continue_after_cut(self):
        self._cut = None
        self._contributions.clear()
        self._idle.clear()
        self._checkpoint_requested = False
        self._resume_workers()

    def _capture_owns(self, work_id):
        # Downstream-first registration may not have reached this member yet.
        # Its natural completion must still enter through that original unit's
        # register_capture, never a direct global-cut contribution.
        return self._capture_round is not None and work_id in self._capture_round.anchor_by_work

    def _ensure_checkpoint_capacity(self):
        if self._physical.checkpoint_storage_bytes is None:
            return True
        if self._operator_checkpoint is not None:
            available = self._operator_checkpoint.ensure_storage_capacity()
        else:
            available = self._action.context.journal.ensure_checkpoint_plan_capacity(self._fence(), self._action.action_id,
                physical_digest=self._physical.plan_id)
        if available:
            return True
        if self._storage_pause_round is None:
            generation = self._action.context.journal.recovery_generation(self._action.action_id)
            if generation is None:
                raise DataflowError('CAPACITY_PENDING', 'Checkpoint space has no confirmed generation eligible for reclamation')
            from .checkpoint_storage import StoragePauseRound
            self._storage_pause_round = StoragePauseRound(self, generation)
            self._storage_pause_round.dispatch_pause()
        return False

    def _restored_output_occupancy(self, work_id, image, *, opened=None):
        """Project old blocks from the original candidate or confirmed proof."""
        original = self._restored_window_frontiers.get(work_id)
        if original is None:
            return {}
        from ..contracts.local_boundary import checkpoint_stream_id
        generation, frontiers = original
        if opened is None:
            opened = self._checkpoint.confirmed_open_blocks(image)
        outputs = {}
        for frontier in frontiers:
            stream = frontier['stream']
            counts = outputs.setdefault(stream['edge_id'], {'rows': 0, 'deliveries': 0})
            for block in opened.get(checkpoint_stream_id(stream), {}).values():
                if block['last_route_sequence'] < frontier['through_route']:
                    counts['rows'] += block['row_count']
                    counts['deliveries'] += 1
        return {'restored_output_holds': {'restore_cut_id': generation,
            'sequence': image.cut.sequence, 'outputs': outputs}}

    def _source_window_binding(self, endpoint):
        work_id, epoch = endpoint.logical_worker_identity[1]
        return (self._action.action_id, endpoint.worker_identity[0], endpoint.worker_identity[1], work_id, epoch)

    def _source_window_authority(self):
        authority = self._services.execution_shares
        if authority is None or authority.source_window_capacity is None:
            raise DataflowError('INVALID_CONTRACT', 'Source reading requires the original run window')
        return authority

    def _source_window_credit(self, endpoint, *, source_count):
        """Lease or resend one original grant; an uncertain send never re-leases."""
        if self._physical.operator_checkpoint is not None:
            from .operator_sources import source_credits
            return source_credits(self, endpoint, source_count=source_count, resend=True)
        from ..contracts.execution_shares import SourceWindowGrant, ShareWait, encode_source_window_grant
        authority = self._source_window_authority()
        binding = self._source_window_binding(endpoint)
        current = self._source_windows.get(binding)
        if current is None or current['sealed']:
            capacity = authority.source_window_capacity
            # A grant funds one bounded checkpoint quantum. Charging the full
            # run ceiling to every first grant would prevent the next capture
            # generation from progressing while the old one saves.
            count = max(1, source_count)
            rows = min(self._policy.checkpoint_rows, max(1, capacity['rows'] // count))
            minimum = min(self._bounds.max_row_bytes, capacity['bytes'])
            size = min(capacity['bytes'], max(minimum,
                min(rows * self._bounds.max_row_bytes, capacity['bytes'] // count)))
            proposed = dict(operation=1 if current is None else current['operation'] + 1,
                rows=rows, bytes=size, grant=None, sealed=False,
                acknowledged=0 if current is None else current['acknowledged'],
                grants={} if current is None else current['grants'])
            self._control_residency.reserve_retained((binding, proposed))
            self._source_windows[binding] = current = proposed
        if current['grant'] is None:
            grant = authority.lease_source_window(binding, operation_id=current['operation'],
                desired_rows=current['rows'], desired_bytes=current['bytes'])
            if type(grant) is ShareWait:
                return None
            if type(grant) is not SourceWindowGrant:
                raise DataflowError('INVALID_CONTRACT', 'Original source authority returned an invalid grant')
            self._control_residency.reserve_retained((grant.grant_id, grant))
            current['grants'][grant.grant_id] = grant
            current['grant'] = grant
        return encode_source_window_grant(current['grant'], bounds=self._physical.bounds)

    def _seal_source_windows(self, entries, *, commit_id=None):
        """Consume original stopped-use facts, and refund only verified ACKs."""
        if not entries:
            return
        authority = self._source_window_authority()
        for owner, usage in entries:
            if owner[:4] != (self._run_id(), self._attempt(), self._fence(), self._action.action_id):
                raise DataflowError('INCOMPATIBLE_HISTORY',
                    'Historical source use cannot authorize the current run window')
            binding = (owner[3], *owner[4:])
            current = self._source_windows.get(binding)
            grant = None if current is None else current['grant']
            if current is not None and int(usage.grant.grant_id) <= current['acknowledged']:
                continue  # This original prefix was already confirmed; no second refund.
            if current is None or current['grants'].get(usage.grant.grant_id) != usage.grant:
                raise DataflowError('FENCED', 'Stopped source use changed its original grant')
        # Rejected facts must not consume retained metadata. Check every
        # original grant before allocating the sorted mutation workspace.
        self._control_residency.reserve_retained(entries)
        for owner, usage in sorted(entries, key=lambda item: (item[0], int(item[1].grant.grant_id))):
            binding = (owner[3], *owner[4:])
            current = self._source_windows[binding]
            if int(usage.grant.grant_id) <= current['acknowledged']:
                continue
            grant = current['grant']
            authority.seal_source_window(binding, grant_id=usage.grant.grant_id,
                consumed_rows=usage.consumed_rows, consumed_bytes=usage.consumed_bytes)
            if grant is not None and grant.grant_id == usage.grant.grant_id:
                current['sealed'] = True
            if commit_id is not None:
                authority.acknowledge_source_window(binding, grant_id=usage.grant.grant_id, commit_id=commit_id)
                if current is not None:
                    current['acknowledged'] = max(current['acknowledged'], int(usage.grant.grant_id))
                    current['grants'].pop(usage.grant.grant_id)
                    endpoint = self._endpoints.get(owner[4])
                    if (current['acknowledged'] >= current['operation']
                            and (endpoint is None or endpoint.logical_worker_identity[1] != (owner[6], owner[7]))):
                        del self._source_windows[binding]

    def _seal_completed_source_window(self, completion):
        if self._physical.operator_checkpoint is not None:
            return  # Each source's own confirmed final manifest already settled its exact grants.
        if not completion.sources:
            return
        if getattr(completion, 'source_window_usage', None) is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source completion lacks its original window use')
        owner = (completion.run_id, completion.attempt, completion.fence, completion.action_id,
            completion.allocation_id, completion.boot_id, completion.work_id, completion.assignment_epoch)
        self._seal_source_windows(tuple((owner, usage) for usage in completion.source_window_usage))

    def _seal_captured_source_window(self, event, facts):
        """Seal this authenticated unit without waiting for another unit's I/O."""
        if not self._works[event.work_id].source_split_ids:
            return
        if 'source_window_usage' not in facts:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Source capture lacks its original stopped window use')
        owner = (event.run_id, event.attempt, event.fence, self._action.action_id,
            event.allocation_id, event.boot_id, event.work_id, event.assignment_epoch)
        self._seal_source_windows(tuple((owner, usage) for usage in facts['source_window_usage']))

    def _resume_endpoint(self, endpoint, *, publishing, source_credit):
        endpoint.send_business({'kind': 'resume', 'publishing': publishing,
            'observation_rows': self._observation_rows,
            **self._restored_output_occupancy(endpoint.logical_worker_identity[1][0], self._restore_image),
            **({'durable_peers_live': True} if getattr(self, '_durable_peers_live', False) else {}),
            'source_credit': source_credit})
        if self._physical.operator_checkpoint is not None:
            from .operator_sources import acknowledge_credit_send
            acknowledge_credit_send(self, endpoint, source_credit)

    def _retry_source_windows(self):
        """Another action's ACK can fund an original waiter on this control turn."""
        if (self._stopping or self._cancelled or self._publication_stopping
                or self._storage_pause_round is not None or self._state != 'running'):
            return
        workers = self._resume_ready_endpoints()
        finished = self._completed_allocations(workers)
        sources = {key: endpoint for key, endpoint in workers.items()
                   if self._has_source_work(endpoint) and key not in finished and key not in self._source_done}
        if self._physical.operator_checkpoint is not None:
            from .operator_sources import source_credits
            count = sum(len(self._works[endpoint.logical_worker_identity[1][0]].source_split_ids)
                        for endpoint in sources.values())
            for key, endpoint in sources.items():
                if (self._durable_residency is not None
                        and (key in self._operator_parks or self._exchange.operator_park_pending(endpoint))):
                    continue  # Retain the current window until its absent consumer can run.
                credit = source_credits(self, endpoint, source_count=count, resend=False)
                if credit['units']:
                    self._idle.discard(key)
                    self._resume_endpoint(endpoint, publishing=self._publication_future is not None,
                                          source_credit=credit)
            return
        for key, endpoint in sources.items():
            current = self._source_windows.get(self._source_window_binding(endpoint))
            if current is None or current['grant'] is not None and not current['sealed']:
                continue
            if self._durable_residency is not None and not self._chunk_domains and self._cut is not None:
                # This captured cohort may be parked after its ACK. A fresh
                # grant cannot be frozen into that already captured image and
                # would strand its allowance on the retiring physical owner.
                # The normal keep-current resume leases after that decision.
                continue
            if self._cut is not None or self._checkpoint_requested:
                capture = self._capture_round
                if (not (self._publication_future is not None and self._publication_resumed) and (capture is None
                        or endpoint.logical_worker_identity[1][0] not in capture.captured)):
                    continue  # A legacy whole pause still owns this source.
            credit = self._source_window_credit(endpoint, source_count=len(sources))
            if credit is not None:
                self._idle.discard(key)
                self._resume_endpoint(endpoint, publishing=self._publication_future is not None,
                    source_credit=credit)

    def _resume_ready_endpoints(self):
        """A live memory producer must have its original consumer bound."""
        workers = self._current_work_endpoints()
        if not self._whole_pending:
            return workers
        from ..exchange.streams import exchange_stream_targets
        blocked = set()
        for spec in self._physical.exchanges:
            if spec.mode != 'memory_incremental' or spec.chunk_domain_id is not None:
                continue
            for producer in spec.producer_partitions:
                if any(part in self._whole_pending for part in exchange_stream_targets(spec, producer)):
                    blocked.add(producer)
        return {key: endpoint for key, endpoint in workers.items()
            if self._works[endpoint.logical_worker_identity[1][0]].partition_id not in blocked}

    def _resume_workers(self, *, publishing=False):
        if self._stopping or self._cancelled or self._publication_stopping:
            return
        independent = self._physical.operator_checkpoint is not None
        if not independent and not publishing and not self._ensure_checkpoint_capacity():
            self._resume_after_storage = True
            return
        workers = self._resume_ready_endpoints()
        finished = self._completed_allocations(workers)
        sources = {key for key, endpoint in workers.items() if self._has_source_work(endpoint)
                   and key not in finished and key not in self._source_done}
        self._clear_checkpoint_wait()
        self._idle = finished
        capacity_ready = not independent or publishing
        for key, endpoint in workers.items():
            if key not in finished:
                credit = self._source_window_credit(endpoint, source_count=len(sources)) if key in sources else None
                if independent and key in sources and not credit['units']:
                    work = self._current_work(endpoint)
                    stage = next(stage for stage in self._physical.stages if stage.stage_id == work.stage_id)
                    if all(occ in self._graph.sources for occ in stage.occurrences):
                        # A pure source cannot progress without its original
                        # grant. Empty resumes invalidate quiet observations
                        # and manufacture another idle/revalidation cycle.
                        # Keep the quiet owner; normal credit retry or phase
                        # selection still observes the next actual grant.
                        self._idle.add(key)
                        continue
                if not capacity_ready:
                    if not self._ensure_checkpoint_capacity():
                        self._resume_after_storage = True
                        return
                    capacity_ready = True
                self._resume_endpoint(endpoint, publishing=publishing, source_credit=credit)
        self._advance_parked_inputs()

    def _advance_parked_inputs(self):
        for target in self._exchange.redeliver_parked(self._by_partition):
            self._idle.discard(target.worker_identity[0])

    def _start_completed_save(self, registration, completion, *, saver_request=None):
        """Borrow one candidate's original driver window; never revive a worker."""
        if self._completed_save is not None:
            return False
        if self._publication_future is not None or self._cancelled or self._publication_stopping:
            return False
        from concurrent.futures import Future
        from contextvars import copy_context
        from threading import Thread
        from ...resources.capacity import track_owned_thread
        from ..contracts.control_memory import owned_control_memory
        from ..contracts.dataflow import TransferBlock
        from ..contracts.transport import endpoint_from_document
        from ..worker.checkpoint_budget import checkpoint_work_windows, checkpoint_row_format_bound
        from ..journal.control_decode import ControlDecode
        cut = registration.request if saver_request is None else saver_request
        work = cut.work_specs[completion.work_id]
        item = self._pending_completions.get(work.work_id)
        if (item is None or item['completion'] is not completion or item['hold_released']
                or self._capture_round is None or cut.cut_id != self._cut.cut_id):
            raise DataflowError('FENCED', 'Completed saver lost its original retained completion')
        if work.chunk is not None:
            policy = self._physical.chunk_policies[work.chunk.domain_id]
            windows = checkpoint_work_windows(self._graph, self._physical.stages,
                exchanges=self._physical.exchanges, sources=self._physical.sources, splits=self._physical.splits,
                policy=self._physical.policy, bounds=self._physical.bounds, chunk_policy=policy)
            if policy.handoff_mode != 'memory_incremental' or windows is None or work.stage_id not in windows:
                raise DataflowError('FENCED', 'Completed saver lacks its sealed complete-work window')
            window = windows[work.stage_id]
            rows = window.admission_units * max(sum(value.rows for value in entry.outputs)
                                               for entry in window.entries.values())
        row_format = checkpoint_row_format_bound(self._graph, exchanges=self._physical.exchanges,
            sources=self._physical.sources, splits=self._physical.splits,
            policy=self._physical.policy, bounds=self._physical.bounds)
        if row_format is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Completed saver lacks its original sealed row format bound')
        frame = row_format[0]
        maximum = self._control_residency.budget.capacities['control']
        retained = 4096 + owned_control_memory((cut, completion, work), maximum=maximum, unique=True)
        hold = self._control_residency.acquire(retained, lane='control')
        if hold is None:
            return False  # Control/release progress can free the same original lane.
        self._control_residency._auxiliary[id(hold)] = hold
        try:
            store = self._checkpoint.completed_capture_store(registration.capture_id, completion=completion)
            memory = ControlDecode(hold)
            if work.chunk is None:
                from ..exchange.local_capture import completed_source_chunks

                def frame_call(function, *args, **kwargs):
                    _startup_remaining(self._checkpoint_deadline)
                    result = memory.frame_call(function, *args, **kwargs)
                    _startup_remaining(self._checkpoint_deadline)
                    return result

                # The source EOF descriptor proves progress, not custody of W.
                # Authenticate the frozen original demand before binding its
                # publishers; only this candidate's original store is available.
                demand = completed_source_chunks(completion, cut=cut, work=work,
                    physical=self._physical, store=store, bounds=self._bounds,
                    frame_call=frame_call, deadline_ms=_startup_remaining(self._checkpoint_deadline))
                _startup_remaining(self._checkpoint_deadline)
                rows = sum(chunk.row_count for chunk in demand)
                for chunk in demand:
                    if type(chunk.input_ref) is TransferBlock:
                        self._bind_transport(endpoint_from_document(chunk.input_ref.peer['producer']),
                            self._controller_transport.endpoint,
                            deadline_ms=_startup_remaining(self._checkpoint_deadline))
                del demand
            for output in completion.channels.values():
                root = output['root_ref']
                if type(root) is TransferBlock:
                    self._bind_transport(endpoint_from_document(root.peer['producer']),
                        self._controller_transport.endpoint,
                        deadline_ms=_startup_remaining(self._checkpoint_deadline))
            slot = dict(cut=cut, completion=completion, work=work, store=store,
                registration=registration, round=self._capture_round, hold=hold,
                memory=memory, maximum_frame_bytes=rows * frame,
                deadline=self._checkpoint_deadline, future=Future(), thread=None)
            context = copy_context()

            def save():
                try:
                    ref = context.run(self._persist_completed_for_cut, cut, completion)
                except BaseException as error:
                    slot['future'].set_exception(error)
                else:
                    slot['future'].set_result(ref)

            thread = Thread(target=save, name='demiflow-completed-material-save', daemon=True)
            slot['thread'] = thread
            self._completed_save = slot
            track_owned_thread(thread)
            thread.start()
        except BaseException as failure:
            self._completed_save = None
            try:
                hold.release()
                del self._control_residency._auxiliary[id(hold)]
            except BaseException as cleanup:
                _retain_cleanup_error(failure, cleanup)
            raise
        return True

    def _persist_completed_for_cut(self, cut, completion):
        """The single saver streams original peer material into this candidate P."""
        from ..exchange.local_capture import persist_completed_chunk_boundary
        slot = self._completed_save
        if slot is None or slot['cut'] is not cut or slot['completion'] is not completion:
            raise DataflowError('FENCED', 'Completed material has no original saver slot')

        def frame_call(function, *args, **kwargs):
            _startup_remaining(slot['deadline'])
            return slot['memory'].frame_call(function, *args, **kwargs)

        ref, _, _ = persist_completed_chunk_boundary(completion, cut=cut, work=slot['work'],
            physical=self._physical, store=slot['store'], bounds=self._bounds,
            transport=self._controller_transport, deadline_ms=_startup_remaining(slot['deadline']),
            frame_call=frame_call, maximum_frame_bytes=slot['maximum_frame_bytes'])
        return ref

    def _poll_completed_save(self):
        slot = self._completed_save
        if slot is None or not slot['future'].done():
            return
        # Future completion alone cannot retire a thread's borrowed material.
        slot['thread'].join()
        self._completed_save = None
        failure = None
        try:
            ref = slot['future'].result()
            if slot['round'] is not self._capture_round:
                raise DataflowError('FENCED', 'Completed save outlived its original candidate')
            value = self._checkpoint.contribute_completed_boundary(slot['registration'].capture_id,
                slot['completion'], boundary_ref=ref)
            slot['round'].completed_saved(slot['work'].work_id, value)
        except BaseException as error:
            failure = error
        finally:
            # 13 owns the shared candidate view and staged/unknown writes.
            # Only this exited task's transient workspace is relinquished.
            try:
                slot['hold'].release()
                del self._control_residency._auxiliary[id(slot['hold'])]
            except BaseException as cleanup:
                failure = _retain_cleanup_error(failure, cleanup)
        if failure is not None:
            raise failure

    def _start_publication(self):
        from concurrent.futures import Future
        from contextvars import copy_context
        from threading import Thread
        from ...resources.capacity import track_owned_thread
        if self._publication_future is not None or self._completed_save is not None:
            raise DataflowError('INVALID_CONTRACT', 'only one checkpoint publication may run')
        self._seal_source_windows(self._checkpoint.sealed_source_window_usage(self._cut.cut_id))
        if self._publication_ack_summaries:
            raise DataflowError('INVALID_CONTRACT', 'An original publication still owns its ACK summaries')
        progress = (self._capture_progress_frontiers if self._capture_round is not None
                    else self._checkpoint_frontiers())
        if progress is None:
            raise DataflowError('FENCED', 'Publication lost its original capture progress baseline')
        self._publication_frontiers = (*progress, *self._exchange.snapshot_acks())
        # 11 reserves the original control room before copying or hashing its
        # bounded released identities. A sampled count cannot identify which
        # deliveries this cut covered, particularly for zero-row deliveries.
        self._publication_ack_summaries[self._cut.cut_id] = self._exchange.snapshot_ack_summaries(
            reserve_retained=self._control_residency.reserve_retained)
        self._publication_resumed = False
        if self._capture_round is not None and not self._stopping:
            self._publication_resumed = True  # Business never stopped for local capture/save.
        self._source_credit_needs_rotation = False
        cut_id, context = self._cut.cut_id, copy_context()
        terminal_prefix = None
        if self._terminal_satisfaction is not None:
            from ..contracts.terminal_prefix import freeze_terminal_prefix, CONSUMPTION_SCHEMA
            from ..contracts.dataflow import thaw_json
            self._control_residency.reserve_retained(self._terminal_satisfaction, copies=3)
            terminal_prefix = freeze_terminal_prefix(dict(thaw_json(self._terminal_satisfaction),
                schema=CONSUMPTION_SCHEMA, cut_id=cut_id), bounds=self._bounds)

        self._publication_receipt_targets = self._publication_receipts()
        options = {'preflight_receipts': self._preflight_publication_receipts}
        if self._fit:
            options['model_bindings'] = self._fit.checkpoint_bindings(self._restore_image)

        future = Future()

        def publish_cut():
            if self._chunk_domains:
                for plan in self._checkpoint.drained_plans(cut_id, terminal_prefix=terminal_prefix):
                    output = self._terminal.prepare_drained_output(**plan)
                    self._checkpoint.contribute(output)
            return self._checkpoint.commit(cut_id, sinks=self._sinks, **options)

        def publish():
            try:
                image = context.run(publish_cut)
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(image)

        thread = Thread(target=publish, name='demiflow-checkpoint-publication', daemon=True)
        track_owned_thread(thread)
        thread.start()
        # Only a started publisher can complete the future drained by this driver.
        self._publication_thread, self._publication_future = thread, future

    def _poll_publication(self):
        if self._operator_checkpoint is not None:
            from .operator_execution import poll_publication
            return poll_publication(self)
        future = self._publication_future
        if future.done():
            self._publication_thread.join()
            self._publication_future = self._publication_thread = None
            image = future.result()
            # Preserve the real receipt BEFORE reporting an expired deadline.
            expired = self._checkpoint_deadline is not None and time.monotonic() >= self._checkpoint_deadline
            was_stopping = self._publication_stopping
            if expired:
                self._publication_stopping = True
            self._finish_publication(image)
            if expired and not was_stopping:
                raise TimeoutError('Checkpoint coordination exceeded checkpoint_timeout_s')
            return
        if (self._publication_resumed or self._publication_stopping or self._cut.final
                or self._stopping or self._durable_residency is not None
                or len(self._phases) != 1):
            return
        workers = self._current_work_endpoints()
        sources = [endpoint for key, endpoint in workers.items()
                   if self._has_source_work(endpoint) and key not in self._done]
        limits = self._action.context.limits
        if len(sources) > min(limits['checkpoint_unconfirmed_rows'], limits['checkpoint_unconfirmed_bytes']):
            return  # A serial source grant rotates only at a real ACK boundary.
        if (len(workers) == 1 and len(self._graph.nodes) == 2 and len(sources) == 1
                and self._publication_frontiers[0] - self._last_checkpoint_rows
                >= limits['checkpoint_unconfirmed_rows']):
            # A single source connected directly to its terminal exhausted the
            # entire admitted row window. Its sealed prefix cannot release any
            # credit until the real receipt; an early resume can only go idle.
            return
        from demiflow.execution.contracts.recovery_contract import identity
        commit_id = identity([self._run_id(), self._action.action_id, self._cut.sequence])
        fact = self._action.context.journal.execution_commit(commit_id)
        if fact is not None and fact['prepared'] is not None:
            # Preparation transferred every ObjectSink generation. Publication
            # may now overlap the next bounded generation, never its snapshot.
            self._publication_resumed = True
            self._resume_workers(publishing=True)

    def _drain_publication(self):
        if self._publication_future is None and self._completed_save is None:
            return
        self._publication_stopping = True
        workers = self._current_work_endpoints()
        finished = self._completed_allocations(workers)
        for key in workers.keys() - finished:
            try:
                workers[key].send_business({'kind': 'pause'})
            except Exception:
                pass
        # A started native publisher cannot be killed safely. Keep the original
        # control ports alive until it returns, then retain its actual receipt.
        cleanup_error, failed = None, set()

        def progress(name, operation):
            nonlocal cleanup_error
            try:
                operation()
            except BaseException as exc:
                # A repeated failing port cannot grow an unbounded note list.
                if name not in failed:
                    failed.add(name)
                    cleanup_error = _retain_cleanup_error(cleanup_error, exc)

        while self._publication_future is not None or self._completed_save is not None:
            if self._terminal is not None:
                progress('terminal-release', self._terminal.drain_releases)
            progress('control', lambda: self._poll_control(time.monotonic() + .01, draining=True))
            if self._completed_save is not None:
                progress('completed-save', self._poll_completed_save)
            if self._publication_future is not None:
                progress('publication', self._poll_publication)
            if self._publication_future is not None or self._completed_save is not None:
                progress('renewal', self._renew_workers)
                time.sleep(.001)
        if cleanup_error is not None:
            raise cleanup_error

    def _accept_checkpoint_pressure(self, event, work):
        """An original work can wake the coordinator, never grant itself bytes."""
        from ..contracts.checkpoint_control import validate_checkpoint_event_shape
        validate_checkpoint_event_shape(event.kind, event.payload,
            work_id=event.work_id, assignment_epoch=event.assignment_epoch)
        if (self._phase_work_assignments.get(event.work_id) != (
                event.allocation_id, event.boot_id, event.assignment_epoch)
                or event.work_id != work.work_id or event.payload['partition_id'] != work.partition_id):
            raise DataflowError('FENCED', 'Checkpoint pressure differs from its original work')
        from ..worker.checkpoint_budget import checkpoint_work_windows
        physical = self._physical
        windows = checkpoint_work_windows(self._graph, physical.stages, exchanges=physical.exchanges,
            sources=physical.sources, splits=physical.splits, policy=physical.policy, bounds=physical.bounds,
            chunk_policies=physical.chunk_policies)
        if windows is None or work.stage_id not in windows:
            raise DataflowError('INVALID_CONTRACT', 'Checkpoint pressure requires its original proved work window')
        previous = self._checkpoint_pressure_sequences.get(event.work_id)
        sequence = event.payload['sequence']
        if previous is not None and previous[0] == event.assignment_epoch and sequence <= previous[1]:
            return
        self._checkpoint_pressure_sequences[event.work_id] = (event.assignment_epoch, sequence)
        self.request_checkpoint()

    def request_checkpoint(self):
        if self._operator_checkpoint is not None:
            return  # Each actual local mutation already wakes its original Saver.
        if self._cut is not None or self._checkpoint_requested or self._stopping:
            return
        self._checkpoint_requested = True
        self._clear_checkpoint_wait()
        self._start_checkpoint_deadline()

        # A sealed finite user finish cannot expose a local image in the
        # middle of its callback. Drain only this actual cohort before cut
        # admission, using the existing authenticated business-wait clock.
        # Ordinary locally capturable workers keep the asynchronous path.
        finite = {node.occurrence_id for node in getattr(getattr(self, '_graph', None), 'nodes', ())
                  if business_wait_mode(node.kernel) == 'finite_finish'}
        if finite:
            workers = self._current_work_endpoints()
            stages = {self._current_work(endpoint).stage_id for endpoint in workers.values()}
            if any(stage.stage_id in stages and finite.intersection(stage.occurrences)
                   for stage in self._physical.stages):
                keys = workers.keys() - self._completed_allocations(workers)
                self._checkpoint_finite_drain = frozenset(keys)
                self._idle.difference_update(keys)
                for key in keys:
                    workers[key].send_business({'kind': 'pause'})
    def _publication(self, image):
        result_ref = image.confirmed_sinks[self._terminal_sink_id]
        return json.loads(b"".join(self._store.read(result_ref, max_bytes=self._bounds.max_control_bytes)))

    def _set_result(self, image):
        if self._fit and self._action.replaying and self._restore_image is image:
            self._fit.verify_completed(image)
        publication = self._publication(image)
        rows = publication["manifest"]["total_rows"]
        self._confirmed_rows = rows
        self._source_exhausted = image.cut.final and self._checkpoint.inputs_complete()
        from demiflow.execution.outputs.terminals import published_result
        from demiflow.execution.journal.dataflow_stage_facts import confirmed_write_receipts
        if self._graph_write is not None:
            self._graph_write.verify_completed(image)
        write_receipts = confirmed_write_receipts(self._action.context.journal,
            self._action.action_id, {node.occurrence_id: node.kernel.configuration['commit_scope']
                for node in self._graph.nodes if node.kernel.kind == 'WriteOp'}, bounds=self._bounds)
        if self._fit:
            for occurrence, write_receipt in write_receipts.items():
                self._fit.confirm_graph_output(occurrence, write_receipt)
        completion = getattr(self, '_terminal_completion', None)
        if completion is None:
            if self._source_exhausted:
                completion = 'source_exhausted'
            elif self._limit is not None and rows >= self._limit:
                completion = 'terminal_satisfied'
            else:
                raise DataflowError('INVALID_CONTRACT', 'Result has no original terminal completion evidence')
        self._terminal_result = published_result(self._request.kind, publication,
            result_ref=image.confirmed_sinks[self._terminal_sink_id],
            write_receipts=write_receipts, completion=completion)
        self._state = "succeeded"

    # -- E006 finish ------------------------------------------------------
    def graph_result(self, result):
        from ..journal.run_telemetry import committed_graph_metrics
        from ..outputs.terminals import graph_result

        action = self.request.action
        live_rows = None if action.replaying else {
            key: self._node_metrics[key]['rows_output'] for key in self._graph_finished
            if key in self._node_metrics and key not in self._unavailable_node_metric_bases
        }
        committed = committed_graph_metrics(self._graph, self._physical, self._restore_image,
            self._store, bounds=self._bounds, live_rows=live_rows)
        return graph_result(self._graph, self._physical, committed, self._graph_finished,
            action.context.journal.execution_commits(action.action_id), result.result_ref,
            workers=self._observed_worker_count)

    def finish(self):
        if self._failure is not None:
            raise self._failure
        if self._terminal_result is None:
            raise DataflowError("INVALID_CONTRACT", "finish requires a confirmed terminal cut")
        return self._terminal_result

    # -- E007 cancel ------------------------------------------------------
    def cancel(self, reason: str) -> None:
        if self._cancelled or self._closed:
            return
        if self._state == "failed":
            # This action failed in one of its own stages. Unless the caller gave a
            # cooperative reason already, the remaining stages get the bounded
            # wind-down: exchanges they already sent drain under their deadlines,
            # within the cancel grace. An early close by the caller, a deadline or
            # a driver-side error never set this state and still abort at once.
            from demiflow.execution.contracts.control_errors import COOPERATIVE_FAILURE_STOP_REASON, cooperative_stop_error
            if cooperative_stop_error(reason) is None:
                reason = COOPERATIVE_FAILURE_STOP_REASON
        self._cancelled = True
        self._state = "cancelled"
        pending_error = None
        cleanups = []
        if self._services.execution_shares is not None:
            cleanups.append(lambda: self._services.execution_shares.stop_action(self._action.action_id))
        if self._fit:
            cleanups.append(self._fit.cancel)
        cleanups.append(lambda: self._services.journal_service.stop_model_admission(reason))
        for cleanup in cleanups:
            try:
                cleanup()
            except BaseException as exc:
                pending_error = _retain_cleanup_error(pending_error, exc)
        try:
            unsettled = self._settle_polled_controls()
            if unsettled is not None:
                pending_error = _retain_cleanup_error(pending_error, unsettled)
        except BaseException as exc:
            pending_error = _retain_cleanup_error(pending_error, exc)
        try:
            self._drain_publication()
        except BaseException as exc:
            pending_error = _retain_cleanup_error(pending_error, exc)
        try:
            if self._cut is not None and self._checkpoint is not None:
                if self._publication_future is not None or self._completed_save is not None:
                    raise DataflowError('UNKNOWN_EFFECT', 'Pending cut still has an original driver writer')
                # 13 closes new cut writes and releases only its own unprepared
                # holds. Active worker/physical/P obligations stay with their
                # original owners; prepared or uncertain publication is retained.
                self._checkpoint.abort_pending(self._cut, reason=reason)
        except BaseException as exc:
            pending_error = _retain_cleanup_error(pending_error, exc)
        # Return the terminal's original live borrows while its producer can
        # still receive the actual discard/release receipts. A terminal read
        # refusal must not close that socket first and strand an unread block.
        if self._terminal is not None:
            try:
                self._terminal.close()
            except BaseException as exc:
                pending_error = _retain_cleanup_error(pending_error, exc)
        try:
            self._stop_endpoints(self._endpoint_drain_order(), reason=reason, cancel=True,
                deadline=time.monotonic() + self._cleanup_grace_ms() / 1000)
        except BaseException as exc:
            pending_error = _retain_cleanup_error(pending_error, exc)
        if pending_error is not None:
            raise pending_error
        # Unknown model requests are never replayed and committed results are
        # never deleted; physical owners are released only on confirmed exit.

    def _stop_endpoints(self, endpoints, *, reason, cancel, deadline):
        """Notify all original owners before waiting on any K3 stop result."""
        from functools import partial
        endpoints = tuple(endpoints)
        failure = None
        pending = endpoints
        while pending:
            deferred = []
            for endpoint in pending:
                try:
                    if not endpoint.closed():
                        endpoint.begin_stop(reason=reason, cancel=cancel, deadline=deadline)
                except DataflowError as exc:
                    if exc.code == 'CAPACITY_PENDING' and exc.retryable and time.monotonic() < deadline:
                        deferred.append(endpoint)
                    else:
                        failure = _retain_cleanup_error(failure, exc)
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
            for endpoint in pending:
                try:
                    # Physical exit can overtake the reply. Consume the same
                    # original response even when no new stop was necessary.
                    endpoint.finish_stop(deadline=deadline,
                        progress=partial(self._progress_cleanup_controls, received_only=True))
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
            pending = tuple(deferred)
            if pending:
                # Keep the original cleanup mailbox moving; admit no new
                # business work before retrying stops that lacked room.
                try:
                    self._progress_cleanup_controls(None, deadline, received_only=True)
                except BaseException as exc:
                    failure = _retain_cleanup_error(failure, exc)
                    break
                time.sleep(min(.001, max(0, deadline - time.monotonic())))
        if failure is not None:
            raise failure

    def _progress_cleanup_controls(self, current, deadline, *, received_only=False):
        """Keep original sibling RPCs live while one K3 call owns its response.

        A direct delivery can still be completing in another physical runner.
        Its journal calls and release receipts must settle before either shell
        can close. This path neither dispatches new rows nor reads the current
        endpoint's socket, whose K3 response belongs to the waiting call.
        """
        from ..contracts.dataflow_errors import _WorkerConnectionLost
        if self._terminal is not None:
            self._terminal.drain_releases()
        self._settle_polled_controls()
        # K3 owns the current connection's next response, but its previously
        # received return events still belong to the ordinary control pump.
        # Leaving them here can fill completion room with the very ACKs needed
        # to finish that same K3 call. Transfer their existing holds, without
        # reading the connection or admitting any new business work.
        room = self._bounds.max_pending_events - len(self._polled_events)
        for event in (() if current is None else current.take_received_events(max_events=max(0, room))):
            if event.allocation_id != current.worker_identity[0] or event.boot_id != current.worker_identity[1]:
                raise DataflowError('FENCED', 'Cleanup event came from a different original connection')
            self._polled_events.append(event)
        self._settle_polled_controls()
        for endpoint in self._endpoints.values():
            if endpoint is current or time.monotonic() >= deadline:
                continue
            try:
                endpoint.deliver_pending_journal_replies()
            except (BrokenPipeError, ConnectionResetError, _WorkerConnectionLost):
                # Its own stop reader still authenticates any buffered receipt;
                # only later confirmed physical retirement discards the reply.
                continue
            room = self._bounds.max_pending_events - len(self._polled_events)
            if room <= 0:
                return
            try:
                poll = endpoint.poll_received if received_only else endpoint.poll
                events = poll(max_events=room,
                    deadline_ms=max(1, min(10, int((deadline-time.monotonic()) * 1000))))
            except (DataflowError, OSError):
                # Its own drain/provider will confirm exit or retain charges.
                continue
            for event in events:
                if event.allocation_id != endpoint.worker_identity[0] or event.boot_id != endpoint.worker_identity[1]:
                    raise DataflowError('FENCED', 'Cleanup event came from a different original connection')
                self._polled_events.append(event)
            self._settle_polled_controls()

    def _drain_worker_observations(self, endpoint):
        for event in endpoint.take_cleanup_observations():
            self._validate_event(event)
            if self._control_residency is not None and not self._control_residency.prepare_event(event):
                self._polled_events.append(event)
                continue
            self._handle_event(event)
            if self._control_residency is not None:
                self._control_residency.finish_event(event)

    # -- E008 close -------------------------------------------------------
    def close(self) -> None:
        if self._control_physically_closed:
            if self._control_observations_delivered:
                self.retire_control_observations()
            self._release_cleanup_obligation()
            return
        # A previous bounded close can retain unconfirmed physical owners.
        # Only its original quarantine thread may continue while it is alive.
        for name in ('_deferred_cleanup', '_deferred_write_cleanup'):
            owner = getattr(self, name, None)
            if owner is not None and owner.is_alive():
                return
        cleanup_error = None

        def cleanup(operation):
            nonlocal cleanup_error
            try:
                return operation()
            except BaseException as exc:
                cleanup_error = _retain_cleanup_error(cleanup_error, exc)

        if self._driver_diagnostics is not None:
            try:
                self._driver_diagnostics.close()
            except Exception as exc:
                # Optional diagnostics cannot determine business success.
                self._diagnostics_cleanup_error = exc
                if self._failure is not None:
                    _retain_cleanup_error(self._failure, exc, 'Diagnostics cleanup also failed: ')
        if self._services.execution_shares is not None:
            cleanup(lambda: self._services.execution_shares.stop_action(self._action.action_id))
        cleanup(self._drain_publication)
        cleanup(self._drain_storage_pause)
        unsettled = cleanup(self._settle_polled_controls)
        if unsettled is not None:
            cleanup_error = _retain_cleanup_error(cleanup_error, unsettled)
        if self._fit:
            if self._cancelled:
                cleanup(lambda: self._fit.drain_cancel(time.monotonic() + self._cleanup_grace_ms() / 1000))
            cleanup(self._fit.release)
        self._closed = True
        deadline_ms = self._cleanup_grace_ms()
        physical_closed = not self._scope_open
        if self._terminal is not None:
            cleanup(self._terminal.close)
        # No further business/capture is admitted. Drop only the driver's live
        # domain custody; original readers and producer physical confirmations
        # still gate release. This never advances the recoverable W frontier.
        for domain, state in self._chunk_domains.items():
            positions = set(state['ready']) | set(state['active']) | set(state['completed']) | set(state['retained'])
            for position in positions:
                cleanup(lambda: self._exchange.release_chunk_material(domain_id=domain, position=position))
        if self._chunk_domains:
            for endpoint in self._endpoints.values():
                cleanup(endpoint.flush_business)
        # Finish actor aclose and reader teardown while the driver journal is
        # still reachable. Physical termination remains the final fallback.
        endpoints = self._endpoint_drain_order()
        cleanup(lambda: self._stop_endpoints(endpoints, reason='execution_close', cancel=False,
            deadline=time.monotonic() + deadline_ms / 1000))
        for endpoint in endpoints:
            cleanup(lambda: self._drain_worker_observations(endpoint))
        # A close retry may follow confirmed physical exit of the entire
        # scope and disposal of its host bindings. Reader retention was
        # settled by the provider before releasing those allocations.
        if self._scheduler is None or not self._scheduler.physical_exit_confirmed:
            for endpoint in endpoints:
                def retire():
                    if not endpoint.retire_transport_readers(deadline_ms=deadline_ms):
                        raise DataflowError('UNKNOWN_EFFECT', 'Original transport pair has not actually drained')
                cleanup(retire)
        if self._scope_open and self._scheduler is not None:
            try:
                self._scheduler.close(deadline_ms=deadline_ms,
                    cleanup_progress=self._retire_exited_transport_readers)
                physical_closed = self._scheduler.physical_exit_confirmed
            except BaseException as exc:
                # Scope receipt failure does not erase independently proved exit.
                physical_closed = self._scheduler.physical_exit_confirmed
                cleanup_error = _retain_cleanup_error(cleanup_error, exc, 'Physical cleanup also failed: ')
        if not physical_closed and self._defer_live_thread_cleanup():
            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
            isolated = RecoveryContractError('Native writer is isolated while draining; run lease is retained')
            if cleanup_error is not None:
                _retain_cleanup_error(isolated, cleanup_error, 'Original cleanup: ')
            raise isolated
        self._close_owned_handles(physical_closed=physical_closed,
                                  cleanup_error=cleanup_error, deadline_ms=deadline_ms)

    def _retire_exited_transport_readers(self, deadline):
        """Recheck original pairs after the provider has observed physical exit.

        An abrupt worker cannot acknowledge drain. Its original unit can prove
        exit before capacity is refundable, while a still-live controller must
        separately prove its actual borrows have gone. No new RPC goes to a live
        worker here and the resource reconciliation deadline is never extended.
        """
        from demiflow.resources.contracts import ResourceError
        for endpoint in self._endpoint_drain_order():
            remaining = int((deadline - time.monotonic()) * 1000)
            if remaining <= 0:
                return
            try:
                endpoint.retire_transport_readers(deadline_ms=remaining, exited_only=True)
            except (DataflowError, ResourceError, OSError):
                # The original resource observation remains UNCONFIRMED and
                # charged until this same proof can complete or time runs out.
                pass

    def _endpoint_drain_order(self):
        """Original DAG readers release their real borrows before writers close.

        This only orders teardown of existing endpoints. It grants no new work
        and does not substitute an ACK for either end's physical close receipt.
        """
        endpoints = tuple(self._endpoints.values())
        if self._physical is None or self._graph is None:
            return endpoints
        from .checkpoint_capture import downstream_stage_order
        order = downstream_stage_order(self._graph, self._physical,
            {stage.stage_id for stage in self._physical.stages})
        rank = {stage: index for index, stage in enumerate(order)}
        return tuple(sorted(endpoints, key=lambda endpoint:
            min(rank[stage.stage_id] for stage in endpoint.execution_view().assignment.stages)))

    def _drain_storage_pause(self):
        pause = self._storage_pause_round
        if pause is None:
            return
        pause.abort()
        deadline = time.monotonic() + self._cleanup_grace_ms() / 1000
        while not pause.complete and time.monotonic() < deadline:
            pause.advance()
            self._poll_control(min(deadline, time.monotonic() + .01), draining=True)
            if not pause.complete:
                time.sleep(.001)
        if not pause.complete:
            raise DataflowError('UNKNOWN_EFFECT', 'Original storage users have not confirmed physical resume')
        self._storage_pause_round = None
        self._last_storage_pause = pause

    def _cleanup_grace_ms(self):
        if self._stopping or self._cancelled or self._failure is not None:
            return max(1, min(self._policy.control_timeout_ms,
                int(self._action.context.limits['cancel_grace_s'] * 1000)))
        return self._policy.control_timeout_ms

    def _defer_live_thread_cleanup(self):
        if self._policy.provider != 'local' or self._policy.worker_mode != 'thread':
            return False
        current = getattr(self, '_deferred_cleanup', None)
        if current is not None and current.is_alive():
            return True
        from demiflow.execution.hosts.thread import live_thread_units
        live = live_thread_units(self._services.resources.provider)
        if not live:
            return False
        from contextvars import copy_context
        from threading import Thread
        context = copy_context()

        def finish():
            try:
                while not self._scheduler.physical_exit_confirmed:
                    # One failed borrower/observation must not prevent the
                    # other original endpoints and scheduler from reconciling
                    # their actual exit. No work is started in this loop.
                    operations = []
                    if self._terminal is not None:
                        operations.append(self._terminal.close)
                    for endpoint in self._endpoint_drain_order():
                        def drain(endpoint=endpoint):
                            if not endpoint.closed():
                                endpoint.drain(deadline_ms=250, progress=self._progress_cleanup_controls)
                        operations.extend((drain,
                            lambda endpoint=endpoint: self._drain_worker_observations(endpoint),
                            lambda endpoint=endpoint: endpoint.retire_transport_readers(deadline_ms=250)))
                    operations.append(lambda: self._scheduler.close(deadline_ms=250))
                    for operation in operations:
                        try:
                            operation()
                        except Exception:
                            # Retry the same physical owner after its bounded
                            # attempt. A timeout is never an exit receipt.
                            pass
                    if not self._scheduler.physical_exit_confirmed:
                        time.sleep(.01)
                # Physical worker exit alone does not prove that our own
                # terminal mapping has closed. Keep the original owners if
                # this last close fails, and let RunContext see the failure.
                cleanup_error = None
                operations = []
                if self._terminal is not None:
                    operations.append(self._terminal.close)
                operations.extend(lambda endpoint=endpoint: self._drain_worker_observations(endpoint)
                                  for endpoint in self._endpoints.values())
                for operation in operations:
                    try:
                        operation()
                    except BaseException as exc:
                        cleanup_error = _retain_cleanup_error(cleanup_error, exc)
                if cleanup_error is not None:
                    raise cleanup_error
                self._close_owned_handles(physical_closed=True, deadline_ms=1000,
                                          wait_for_service=True)
            except BaseException as exc:
                self._deferred_cleanup_error = exc
                raise

        self._deferred_cleanup = Thread(target=context.run, args=(finish,),
            name='demiflow-dataflow-owned-drain', daemon=True)
        self._deferred_cleanup.start()
        self._action.context.quarantine_worker(self._deferred_cleanup,
            check_complete=self._check_deferred_cleanup)
        return True

    def _check_deferred_cleanup(self):
        """Run close consumes actual cleanup, never just thread termination."""
        for name in ('_deferred_cleanup_error', '_deferred_write_cleanup_error'):
            failure = getattr(self, name, None)
            if failure is not None:
                raise failure
        if (not self._control_physically_closed
                or self._control_observations_delivered and self._control_residency is not None):
            raise DataflowError('UNKNOWN_EFFECT', 'Original deferred cleanup still owns live handles')

    def _defer_write_cleanup(self):
        """Keep failed native staging closes inside the original run drain.

        The workers and publication consumer have exited. Only the original
        sink's pure close is retried; no prepare, input or business call runs.
        RunContext's existing quarantine keeps the journal and exclusive lease
        until these actual descriptors close and the remaining cleanup ends.
        """
        from contextvars import copy_context
        from threading import Thread
        current = getattr(self, '_deferred_write_cleanup', None)
        if current is not None and current.is_alive():
            return
        context = copy_context()

        def finish():
            try:
                while self._graph_write.close_pending:
                    try:
                        self._graph_write.close_unclosed_sinks()
                    except Exception as exc:
                        self._deferred_write_cleanup_error = exc
                        time.sleep(.05)
                self._deferred_write_cleanup_error = None
                self._close_owned_handles(physical_closed=True, deadline_ms=1000,
                                          wait_for_service=True)
            except BaseException as exc:
                self._deferred_write_cleanup_error = exc
                raise

        self._deferred_write_cleanup = Thread(target=context.run, args=(finish,),
            name='demiflow-write-staging-drain', daemon=True)
        self._deferred_write_cleanup.start()
        self._action.context.quarantine_worker(self._deferred_write_cleanup,
            check_complete=self._check_deferred_cleanup)

    def _close_owned_handles(self, *, physical_closed, deadline_ms,
                             cleanup_error=None, wait_for_service=False):
        def cleanup(operation):
            nonlocal cleanup_error
            try:
                return True, operation()
            except BaseException as exc:
                cleanup_error = _retain_cleanup_error(cleanup_error, exc)
                return False, None

        if self._terminal is not None and self._terminal.close_pending:
            # Worker exit cannot prove that this local borrower released its
            # mappings, replay reader or transport receipts. The same close
            # must retry with its original channel, journal and store alive.
            cleanup(self._retain_cleanup_obligation)
            pending = DataflowError('UNKNOWN_EFFECT', 'Original terminal borrower has not physically closed')
            raise _retain_cleanup_error(cleanup_error, pending)
        if self._channels is not None:
            closed, _ = cleanup(lambda: close_channels(self._channels,
                reason="execution_close", deadline_ms=deadline_ms))
            if closed:
                self._channels = None
        if not physical_closed:
            # A stop request does not transfer the live worker's storage/RPC
            # ownership. Keep the same endpoint and service for reconciliation.
            cleanup(self._retain_cleanup_obligation)
            pending = DataflowError('UNKNOWN_EFFECT', 'Original workers have not confirmed physical exit')
            raise _retain_cleanup_error(cleanup_error, pending)
        receive_retired = True
        for endpoint in self._endpoints.values():
            retired, _ = cleanup(lambda: endpoint.retire_receive_buffers(deadline_ms=deadline_ms))
            receive_retired &= retired
        if not receive_retired:
            cleanup(self._retain_cleanup_obligation)
            pending = DataflowError('UNKNOWN_EFFECT', 'Original endpoint receive ownership has not retired')
            raise _retain_cleanup_error(cleanup_error, pending)
        control = self._services.journal_service
        finish = getattr(control, 'finish_worker_request_scopes', None)
        if finish is not None:
            cleanup(finish)
        cleanup(lambda: control.close(deadline_ms=deadline_ms))
        physically_stopped = getattr(control, 'physically_stopped', lambda: False)
        if wait_for_service:
            # The run lease remains owned by this quarantine thread until the
            # original driver RPC/native I/O threads also positively exit.
            while not physically_stopped():
                time.sleep(.01)
        stopped = physically_stopped()
        if not stopped or self._publication_future is not None or self._completed_save is not None:
            cleanup(self._retain_cleanup_obligation)
            pending = DataflowError('UNKNOWN_EFFECT', 'Original driver I/O has not confirmed physical exit')
            raise _retain_cleanup_error(cleanup_error, pending)
        if self._graph_write is not None:
            closed, _ = cleanup(self._graph_write.close)
            if not closed and self._failure is not None:
                _retain_cleanup_error(self._failure, cleanup_error, 'Write lifecycle cleanup also failed: ')
            if self._graph_write.close_pending:
                cleanup(self._retain_cleanup_obligation)
                # Actual sink close is required before store/GC/owner release.
                self._defer_write_cleanup()
                pending = DataflowError('UNKNOWN_EFFECT', 'Original write staging has not physically closed')
                raise _retain_cleanup_error(cleanup_error, pending)
        for endpoint in self._endpoints.values():
            cleanup(lambda: control.discard_exited_worker_replies(endpoint.execution_view().assignment.lease))
        from ..storage.staging import recover_staging
        # Physical exit and settled RPCs are already proved. Reconcile the
        # original writer leases while their birth bindings still exist;
        # producer closure retirement requires these settlements first.
        cleanup(lambda: recover_staging(self._request.action, bounds=self._bounds))
        # The actual driver dispatch can outlive the worker that sent it.
        # Its settled reply still needs the original birth binding to retire;
        # only then may that binding and the stopped writer's staging leave.
        for endpoint in self._endpoints.values():
            cleanup(endpoint.discard_prepared)
        from .restore_index import release_unused
        indexes_released, _ = cleanup(lambda: release_unused(self, physical_closed=True))
        unconfirmed_cuts_cleared = False
        material_cleanup_complete = indexes_released
        if self._checkpoint is not None:
            material_cleanup_complete, unconfirmed_cuts_cleared = cleanup(
                lambda: self._checkpoint.close(driver_service=control))
            material_cleanup_complete &= indexes_released
        elif self._operator_checkpoint is not None:
            from .operator_execution import close
            material_cleanup_complete, unconfirmed_cuts_cleared = cleanup(lambda: close(self))
            material_cleanup_complete &= indexes_released
        for item in self._pending_completions.values():
            released, _ = cleanup(lambda: self._release_completed_hold(item))
            material_cleanup_complete &= released
            if unconfirmed_cuts_cleared and not item['hold_released']:
                released, _ = cleanup(lambda: self._release_completion_custody(item))
                material_cleanup_complete &= released
        if unconfirmed_cuts_cleared and self._chunk_domains:
            from .chunk_domains import release_source_custody
            released, _ = cleanup(lambda: release_source_custody(self))
            material_cleanup_complete &= released
        # A durable cleanup retry still needs this original parent to produce
        # its scope-bound view. Closing it after a failed hold release would
        # make the same owner's next pure cleanup fail as a closed writer.
        store_closed = False
        if material_cleanup_complete:
            store_closed, _ = cleanup(self._store.close)
        if ((self._source_windows or self._operator_checkpoint is not None)
                and cleanup_error is None and material_cleanup_complete
                and unconfirmed_cuts_cleared and store_closed):
            abandoned, _ = cleanup(lambda: self._source_window_authority().abandon_source_windows(
                self._action.action_id))
            if abandoned:
                self._source_windows.clear()
        if store_closed:
            from ..storage.gc import collect_published_orphans
            if self._physical is None and self._state == 'succeeded':
                pass  # Direct metadata reads publish no artifacts to collect.
            else:
                collected, self._published_gc = cleanup(lambda: collect_published_orphans(self._action, bounds=self._bounds))
                if not collected or self._published_gc['blocked'] is not None:
                    cleanup(lambda: self._action.context.request_material_gc(self._bounds))
        else:
            cleanup(self._retain_cleanup_obligation)
            cleanup(lambda: self._action.context.request_material_gc(self._bounds))
        from demiflow.execution.seal.thread_programs import owner, release
        cleanup(lambda: release(owner(self._action)))
        if cleanup_error is None:
            self._endpoints.clear()
            self._active_worker_allocations.clear()
            self._current_worker_observations.clear()
            self._control_physically_closed = True
        # Failed cleanup keeps the exact owners reachable for another close.
        if self._control_observations_delivered:
            cleanup(self.retire_control_observations)
        if cleanup_error is not None:
            cleanup(self._retain_cleanup_obligation)
            raise cleanup_error
        self._release_cleanup_obligation()

    def _retain_cleanup_obligation(self):
        self._action.context.register_cleanup_blocker(self._action, owner=self,
            retry=self.close, check_complete=self._check_deferred_cleanup)
        self._cleanup_registered = True
        # This action's original store cannot reach immediate collection while
        # a borrower or physical owner is pending. Keep that last collection
        # opportunity at the original run gate as well as the close retry.
        self._action.context.request_material_gc(self._bounds)

    def _release_cleanup_obligation(self):
        if self._cleanup_registered:
            self._action.context.release_cleanup_blocker(self._action, owner=self)
            self._cleanup_registered = False

    def retire_control_observations(self):
        """After original result projection, retire only physically closed copies."""
        self._control_observations_delivered = True
        if self._control_physically_closed and self._control_residency is not None:
            self._control_residency.close()
            self._services.journal_service.unbind_control_ingress(self._control_residency)
            self._control_residency = None
