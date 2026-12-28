"""Driver-owned journal authority and bounded command service.

The driver service only validates identity/allowlist/byte budgets and calls the
original journal/effect implementations through fixed handlers; it never exposes
a generic SQL/method proxy. Durable effect facts and their budgets share one fenced RunJournal transaction.
The separate worker client never opens this database; physical artifact handling
is delegated to the original storage port.
"""
from __future__ import annotations


from demiflow.execution.storage.artifacts import resolve_local_artifact
from demiflow.execution.storage.private_journals import inspect_private_journal as _existing_size, inspect_private_lease_history as _lease_history

from demiflow.execution.contracts.dataflow_kinds import NATIVE_BATCH_SCHEMA as SCHEMA, NATIVE_BATCH_KINDS as KINDS, REQUEST_SHARE_EVENTS
from demiflow.execution.contracts.dataflow_kinds import (
    ARTIFACT_CLEANUP_KINDS, PROGRAM_SCRATCH_CLEANUP_KINDS, PROGRAM_SCRATCH_WRITE_KINDS, EXECUTION_SHARE_EVENTS,
)

import json
from demiflow.execution.storage.staging import apply_artifact_command
from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields, decode_artifact_reference as _ref_from_json, encode_artifact_reference as _ref_to_json, validate_control_payload as _payload_bytes, decode_effect_command as _effect_command, decode_artifact_command as _artifact_command, decode_native_command as _native_command
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, replace
import queue
import socket
import threading
import time

from typing import TYPE_CHECKING, Mapping

from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS, ArtifactCommand, ArtifactReply, CompletedControl, ControlReply, EffectCommand, EffectReply, NativeJournalCommand, NativeJournalReply, WorkerEvent
from demiflow.execution.contracts.dataflow import NATIVE_JOURNAL_OPERATIONS
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document, identifier, identity

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactStore, Bounds, WorkerLease
    from demiflow.execution.contracts.request_shares import RequestSenderBinding
    from demiflow.execution.pipeline.run_context import RunAction

_EFFECT_KINDS = frozenset({"lookup", "reserve", "mark_sent", "confirm", "unknown", "release_unsent"})

_MAX_SERVICE_WORKERS = 4


@dataclass(frozen=True)
class _WorkerRequestScope:
    binding: RequestSenderBinding
    plan_revision: int
    policy_refs: Mapping[str, tuple[str, ...]]
    provider_uid: str


def _now_ms() -> int:
    return int(time.time() * 1000)


def _lease_matches(action: "RunAction", event: WorkerEvent) -> None:
    context = action.context
    if event.run_id != context.ref.run_id:
        raise DataflowError("FENCED", "event belongs to another run")
    if event.attempt != context.attempt:
        raise DataflowError("FENCED", "event belongs to another attempt")
    if event.fence != context.fence:
        raise DataflowError("FENCED", "event fence is not the current owner")
    identifier(event.allocation_id)
    identifier(event.boot_id)
    if type(event.controller_epoch) is not int or event.controller_epoch < 0:
        raise DataflowError("INVALID_CONTRACT", "controller_epoch must be nonnegative")


class DriverJournalService:
    """Bounded driver-side journal authority (H001-H004, H036, H056, H066-H069, H075)."""

    def __init__(self, action: "RunAction", *, store: "ArtifactStore", bounds: "Bounds", request_shares=None):
        self._action = action
        self._worker_host = getattr(action.context, "worker_host", None)
        self._store = store
        self._bounds = bounds
        self._journal = action.context.journal
        self._fence = action.context.fence
        if request_shares is not None:
            from demiflow.execution.journal.request_shares import RequestShareState
            if (type(request_shares) is not RequestShareState
                    or (request_shares.run_id, request_shares.quota_epoch, request_shares.fence)
                    != (action.context.ref.run_id, action.context.attempt, self._fence)):
                raise DataflowError('FENCED', 'Request share authority does not belong to this run owner')
        self._request_shares = request_shares
        self._worker_request_scopes = {}
        self._queue: queue.Queue = queue.Queue(maxsize=max(1, bounds.max_pending_events))
        self._inflight: dict[str, WorkerEvent] = {}
        self._completed: list[CompletedControl] = []
        self._pending_payloads: dict[str, WorkerEvent] = {}
        self._control_budget = None
        self._control_ingress = None
        self._control_holds = {}
        self._control_failures = {}
        self._control_pending_execution = set()
        self._control_shapes_known = True
        self._control_local = threading.local()
        self._control_inline = {}
        self._control_inline_executing = set()
        self._lock = threading.Lock()
        self._closed = False
        self._admitted = False
        self._recovery_policy = None
        self._graph_write = None
        self._operator_checkpoints = None
        self._resource_budget = None
        self._request_budget_scope = None
        self._request_budget_declarations = {}
        self._request_budget_hold = None
        self._request_budget_workspace = None
        self._leases = {}
        self._worker_occurrences = {}
        # Transport receipts only: the native journal remains the sole effect
        # authority. Keep at most one control-window of small reserve replies;
        # eviction/restart falls back to its conservative active/unknown checks.
        self._native_reserve_replies = OrderedDict()
        self._native_reserve_owners = {}
        self._native_reserve_lock = threading.Lock()
        self._model_admission_stop = None
        self._workers: list[threading.Thread] = []
        self._stop = threading.Event()
        # Two fixed control descriptors, owned by this service (not artifact
        # handles). A single readiness byte announces the original reply queue;
        # it never carries or acknowledges a result.
        self._reply_reader = self._reply_writer = None
        try:
            self._reply_reader, self._reply_writer = socket.socketpair()
            self._reply_reader.setblocking(False)
            self._reply_writer.setblocking(False)
            for index in range(min(_MAX_SERVICE_WORKERS, max(1, bounds.max_pending_events))):
                worker = threading.Thread(target=self._serve, args=(index,),
                                          name="dataflow-journal-%d" % index, daemon=True)
                worker.start()
                self._workers.append(worker)
        except BaseException:
            with self._lock:
                self._closed = True
                self._close_reply_waitable_locked()
            self._stop.set()
            deadline = time.monotonic() + min(1, bounds.timeout_ms / 1000)
            for worker in self._workers:
                worker.join(timeout=max(0, deadline - time.monotonic()))
            raise

    def reply_waitable(self):
        """Borrow a readiness descriptor; only poll_replies may drain it."""
        with self._lock:
            return None if self._closed else self._reply_reader

    def has_pending_replies(self):
        """Passive wait hint for original admitted RPCs, including unsent replies."""
        with self._lock:
            return bool(self._inflight or self._completed)

    def _notify_reply_locked(self):
        if self._reply_writer is not None:
            try:
                self._reply_writer.send(b'\0')
            except BlockingIOError:
                pass  # An already readable notifier is sufficient.

    def _drain_reply_waitable_locked(self):
        if self._reply_reader is not None:
            try:
                self._reply_reader.recv(1)
            except BlockingIOError:
                pass

    def _close_reply_waitable_locked(self):
        reader, writer = self._reply_reader, self._reply_writer
        self._reply_reader = self._reply_writer = None
        try:
            if reader is not None:
                reader.close()
        finally:
            if writer is not None:
                writer.close()

    def bind_bounds(self, bounds: "Bounds") -> None:
        """Bind the effective control window before admitting workers."""
        from demiflow.execution.contracts.dataflow import Bounds
        if type(bounds) is not Bounds:
            raise DataflowError('INVALID_CONTRACT', 'Journal requires validated Bounds')
        with self._lock:
            if bounds == self._bounds:
                return
            if self._closed or self._admitted or self._control_budget is not None:
                raise DataflowError('FENCED', 'Journal bounds must precede worker and RPC admission')
            # Existing service threads wait on this exact queue. Replacing it
            # strands their receive waits; change only its cold admission bound.
            for index in range(len(self._workers), min(_MAX_SERVICE_WORKERS, bounds.max_pending_events)):
                worker = threading.Thread(target=self._serve, args=(index,),
                                          name='dataflow-journal-%d' % index, daemon=True)
                worker.start()
                self._workers.append(worker)
            with self._queue.mutex:
                self._queue.maxsize = bounds.max_pending_events
            self._bounds = bounds

    def bind_control_budget(self, budget):
        """Borrow the original driver's byte account before accepting RPCs."""
        from demiflow.execution.scheduler.control_budget import ControlBudget
        if type(budget) is not ControlBudget:
            raise DataflowError('INVALID_CONTRACT', 'Journal requires the original control account')
        if len(self._workers) < 2 or self._bounds.max_pending_events < 2:
            raise DataflowError('BUDGET_EXCEEDED', 'Original journal window has no independent completion lane')
        with self._lock:
            if self._closed or self._pending_payloads or self._control_budget is not None:
                raise DataflowError('FENCED', 'Control account must precede original request admission')
            self._control_budget = budget

    def bind_control_ingress(self, ingress):
        """Bind the original action receiver; claim_event transfers the same hold.

        None means the event is not held by this receiver and is rejected.
        False means temporary capacity: ingress retains its original ownership.
        A successful claim removes ingress ownership and hands that hold to this
        service until the real handler and reply consumers have exited.
        """
        with self._lock:
            if (getattr(ingress, 'action_id', None) != self._action.action_id
                    or getattr(ingress, 'budget', None) is not self._control_budget
                    or self._control_budget is None
                    or not callable(getattr(ingress, 'claim_event', None))
                    or not callable(getattr(ingress, 'discard_event', None))):
                raise DataflowError('FENCED', 'Ingress must own this action and the same control account')
            if self._control_ingress is ingress:
                return
            if (self._closed or self._control_ingress is not None or self._control_holds
                    or self._pending_payloads or self._control_inline):
                raise DataflowError('FENCED', 'Control ingress cannot replace an admitted owner')
            self._control_ingress = ingress

    def unbind_control_ingress(self, ingress):
        """Unbind only after actual service exit and all transferred holds retire."""
        with self._lock:
            if self._control_ingress is not ingress:
                if self._control_ingress is None and getattr(self, '_retired_ingress', lambda: None)() is ingress:
                    return
                raise DataflowError('FENCED', 'Control ingress is not the original bound owner')
            if (not self._physically_stopped_locked() or self._control_holds or self._control_failures
                    or self._pending_payloads or self._control_inline or self._completed
                    or self._control_pending_execution or self._control_inline_executing):
                raise DataflowError('CAPACITY_PENDING', 'Original control binding still owns live work or holds',
                                    retryable=True)
            import weakref
            self._retired_ingress = weakref.ref(ingress)
            self._control_ingress = None

    def _reserve_control_locked(self, event):
        if self._control_budget is None:
            return True
        from demiflow.execution.contracts.control_memory import journal_request_memory
        shared = 'failure' in self._control_budget.capacities
        demand = journal_request_memory(event, maximum=self._control_budget.capacity_bytes,
                                        shared_failures=shared)
        if demand is None:
            # An unknown reply shape cannot enable diagnostics, but it cannot
            # bypass the run's mandatory account either. Start with the actual
            # request plus failure reply; original decoders grow this SAME hold
            # before reading raw values or allocating their decoded trees.
            self._control_shapes_known = False
            from demiflow.execution.contracts.control_memory import ControlMemory, FAILURE_REPLY_BYTES, SMALL_REPLY_BYTES, control_completion, json_memory
            body = json_memory(event.payload, maximum=self._control_budget.capacity_bytes)
            completion = control_completion(event.kind, event.payload)
            reply = SMALL_REPLY_BYTES if shared else FAILURE_REPLY_BYTES
            demand = ControlMemory(body + 8192, 4 * body, reply, completion)
        lane = 'completion' if demand.completion else 'control'
        # Test the original reserved slot before transferring the receive hold.
        # A rejected admission still lives in the endpoint/driver queue.
        if not demand.completion and len(self._pending_payloads) >= self._bounds.max_pending_events - 1:
            return False
        coexisting = (() if self._request_budget_hold is None else (self._request_budget_hold,))
        if demand.peak_bytes + sum(held.size for held in coexisting if held.lane == lane) > self._control_budget.capacities[lane]:
            raise DataflowError('BUDGET_EXCEEDED', 'Control request cannot coexist with its original service declarations')
        hold = (self._control_ingress.claim_event(event, size=demand.peak_bytes, lane=lane,
                                                coexisting=coexisting)
                if self._control_ingress is not None else None)
        if hold is False:
            return False
        if hold is None and self._control_ingress is not None:
            raise DataflowError('FENCED', 'Control event lacks its original ingress hold')
        if hold is None:
            hold = self._control_budget.acquire(
                ('journal', self._action.action_id, event.operation_id), demand.peak_bytes, lane=lane)
        if hold is None:
            return False
        self._control_holds[event.operation_id] = hold
        return True

    def _release_control_locked(self, operation_id):
        if operation_id in self._control_pending_execution or operation_id in self._control_inline_executing:
            return  # A close-generated UNKNOWN reply is not actual thread exit.
        hold = self._control_holds.pop(operation_id, None)
        if hold is not None:
            hold.release()
        failure = self._control_failures.pop(operation_id, None)
        if failure is not None:
            failure.release()

    def control_account_bound(self):
        """Whether K3 must use the original asynchronous bounded RPC lane."""
        return self._control_budget is not None

    def _failure_reply(self, event, error):
        from demiflow.execution.contracts.dataflow_failures import failure_code, failure_memory_bound, failure_payload
        budget = self._control_budget
        hold = self._control_holds.get(event.operation_id)
        fallback = 'UNKNOWN_EFFECT' if failure_code(error) == 'UNKNOWN_EFFECT' else 'BUDGET_EXCEEDED'
        if budget is not None and 'failure' in budget.capacities and hold is not None:
            size = failure_memory_bound(error)
            from demiflow.execution.contracts.control_memory import SMALL_REPLY_BYTES, owned_control_memory
            # The original request already reserves a small reply workspace.
            # Success and failure are alternatives, so use that same room for
            # the failure, keeping the closed no-body UNKNOWN reply separately:
            # close may deliver it while this actual formatter is still alive.
            unknown = ControlReply(operation_id=event.operation_id, status='error', payload=None,
                                   payload_ref=None, error_code='UNKNOWN_EFFECT')
            closing = 5 * owned_control_memory(unknown, maximum=budget.capacity_bytes)
            size = max(1, size - max(0, SMALL_REPLY_BYTES - closing))
            if hold.lane == 'completion' or event.operation_id in self._control_inline_executing:
                # The actual K3 path uses submit. Preserve the old direct port
                # for trusted callers without ever blocking their driver pump.
                try:
                    admitted = hold.grow(size)
                except DataflowError:
                    admitted = False
                if not admitted:
                    return ControlReply(operation_id=event.operation_id, status='error', payload=None,
                                        payload_ref=None, error_code=fallback)
            else:
                try:
                    failure = budget.acquire_failure(
                        ('failure', self._action.action_id, event.operation_id), size, stop=self._stop)
                except DataflowError:
                    return ControlReply(operation_id=event.operation_id, status='error', payload=None,
                                        payload_ref=None, error_code=fallback)
                if failure is None:
                    # close already owns the original UNKNOWN response. No
                    # full payload is allocated without the original workspace.
                    return ControlReply(operation_id=event.operation_id, status='error', payload=None,
                                        payload_ref=None, error_code='UNKNOWN_EFFECT')
                with self._lock:
                    self._control_failures[event.operation_id] = failure
        payload = failure_payload(error)
        code = payload['code']
        return ControlReply(operation_id=event.operation_id, status='error', payload=payload,
                            payload_ref=None, error_code=code if code != 'INTERNAL_PROTOCOL' or isinstance(error, DataflowError) else 'UNKNOWN_EFFECT')

    def _take_control_event(self, worker_index):
        """Borrow the original single queue; keep one existing worker for returns.

        This is selection within the same Queue, not a second service/queue.
        The queue mutex covers selection and removal. Looking up the already
        immutable hold lane requires no authority lock in the opposite order.
        """
        deadline = time.monotonic() + .05
        with self._queue.not_empty:
            while True:
                reserved = self._control_budget is not None and worker_index == 0
                for index, event in enumerate(self._queue.queue):
                    if self._stop.is_set() and not self._closing_cleanup(event):
                        continue
                    hold = self._control_holds.get(event.operation_id)
                    if not reserved or hold is not None and hold.lane == 'completion':
                        del self._queue.queue[index]
                        self._queue.not_full.notify()
                        return event
                if self._stop.is_set():
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._queue.not_empty.wait(remaining)
        raise queue.Empty

    @staticmethod
    def _closing_cleanup(event):
        """Selection only: original work/owner authentication still runs below."""
        return (event.kind in {'request_share_return', 'request_share_cancel', 'child_process_retired'} or event.kind == 'artifact'
                and isinstance(event.payload, Mapping) and event.payload.get('kind') in ARTIFACT_CLEANUP_KINDS)

    def _discard_closed_control_queue_locked(self):
        if not self._closed or not self._physically_stopped_locked():
            return
        while True:
            try:
                event = self._queue.get_nowait()
            except queue.Empty:
                return
            operation_id = event.operation_id
            del event
            self._queue.task_done()
            self._control_pending_execution.discard(operation_id)
            if operation_id not in self._pending_payloads:
                self._release_control_locked(operation_id)

    def bind_graph_write(self, writer):
        if writer.action is not self._action or self._graph_write is not None:
            raise DataflowError('FENCED', 'Graph writer differs from the original action binding')
        self._graph_write = writer

    def bind_operator_checkpoints(self, controller):
        """Bind 13's original action verifier before admitting physical workers."""
        with self._lock:
            if (controller.action is not self._action or controller.bounds != self._bounds
                    or self._operator_checkpoints is not None
                    or self._leases or self._closed):
                raise DataflowError('FENCED', 'Operator checkpoint verifier must precede original worker admission')
            self._operator_checkpoints = controller

    def bind_resource_budget_declarations(self, declarations, *, scope_id, plan_revision):
        """Install sealed, driver-owned capabilities before issuing any worker grant."""
        from demiflow.execution.journal.resource_budget import ResourceBudgetAuthority, ResourceBudgetDeclaration

        if (not isinstance(declarations, Mapping) or not 0 < len(declarations) <= self._bounds.max_nodes
                or any(type(value) is not ResourceBudgetDeclaration for value in declarations.values())):
            raise DataflowError('INVALID_CONTRACT', 'Resource budget declarations must be sealed and bounded')
        for occurrence in declarations:
            identifier(occurrence)
        with self._lock:
            if self._closed or self._leases or self._resource_budget is not None:
                raise DataflowError('FENCED', 'Resource budget declaration must precede worker admission')
            self._resource_budget = ResourceBudgetAuthority(
                self._action, self._store, declarations, scope_id=scope_id, plan_revision=plan_revision)

    @contextmanager
    def request_declaration_workspace(self, size):
        """Pre-admit one passive conversion on the same original account.

        The operator receives no budget/hold object. bind_request_budget_declarations
        adopts this exact reservation; failed conversion returns it here.
        """
        with self._lock:
            if (self._closed or self._leases or self._request_budget_scope is not None
                    or self._request_budget_workspace is not None or self._control_budget is None):
                raise DataflowError('FENCED', 'Request conversion needs the original unbound control owner')
            hold = self._control_budget.acquire(('request-declarations', self._action.action_id), size)
            if hold is None:
                raise DataflowError('RESOURCE_INFEASIBLE', 'Request conversion exceeds original control residency')
            self._request_budget_workspace = hold
        try:
            yield None
        except BaseException:
            # An adopted binding still owns its actual values on failure. The
            # ordinary service close releases them only after physical exit.
            raise
        else:
            from .driver_operator_ports import binding_retained_bytes
            with self._lock:
                if self._request_budget_hold is hold:
                    # The binding call and its validation frames have returned;
                    # only original owner values survive this cold workspace.
                    hold.shrink_to(binding_retained_bytes(self))
        finally:
            with self._lock:
                if self._request_budget_workspace is hold:
                    self._request_budget_workspace = None
                    hold.release()

    def bind_request_budget_declarations(self, declarations, *, scope_id, plan_revision):
        """Bind passive component ceilings before admitting any worker.

        Each occurrence may have bounded alternatives with distinct component
        sets. The original trusted adapter supplies these sealed values; this
        port does not interpret model classes, request bodies or result records.
        """
        from demiflow.execution.contracts.request_budget import RequestBudgetDeclaration
        identifier(scope_id)
        if (type(plan_revision) is not int or not 0 <= plan_revision < 2**63
                or not isinstance(declarations, Mapping) or not 1 <= len(declarations) <= self._bounds.max_nodes):
            raise DataflowError('INVALID_CONTRACT', 'Request budget declarations must be sealed and bounded')
        bound, count = {}, 0
        for occurrence, variants in declarations.items():
            identifier(occurrence)
            if type(variants) is not tuple or not 1 <= len(variants) <= self._bounds.max_nodes:
                raise DataflowError('INVALID_CONTRACT', 'Request budget alternatives must be bounded')
            count += len(variants)
            if count > self._bounds.max_nodes or any(type(item) is not RequestBudgetDeclaration for item in variants):
                raise DataflowError('INVALID_CONTRACT', 'Request budget declaration count exceeds its bound')
            if (len({tuple(sorted(item.components)) for item in variants}) != len(variants)
                    or any(item.components['requests'] != self._action.context.limits['max_requests'] for item in variants)):
                raise DataflowError('FENCED', 'Request components must be unique and preserve the run ceiling')
            bound[occurrence] = variants
        with self._lock:
            if self._closed or self._leases or self._request_budget_scope is not None:
                raise DataflowError('FENCED', 'Request declarations must precede original worker admission')
            hold = None
            if self._control_budget is not None:
                from demiflow.execution.contracts.control_memory import owned_control_memory
                # The input DTOs, owned index and validation encoding coexist.
                # One same-account peak remains held until actual consumers exit.
                size = 3 * owned_control_memory((scope_id, plan_revision, bound),
                                                maximum=self._control_budget.capacity_bytes)
                hold = self._request_budget_workspace
                if hold is None or hold.released or size > hold.size:
                    raise DataflowError('BUDGET_EXCEEDED', 'Request conversion exceeded its admitted workspace')
            try:
                document({node: [dict(declaration=item.declaration_digest, components=dict(item.components),
                    retry_statuses=list(item.retry_statuses), max_attempts=item.max_attempts,
                    replay_forbidden=item.replay_forbidden) for item in variants]
                    for node, variants in bound.items()}, self._bounds.max_control_bytes)
            except BaseException:
                if hold is not None:
                    hold.release()
                raise
            self._request_budget_scope = (scope_id, plan_revision)
            self._request_budget_declarations = bound
            self._request_budget_hold = hold
            self._request_budget_workspace = None

    def bind_recovery_policy(self, policy):
        """Bind the authenticated physical policy before any worker can call."""
        from demiflow.execution.contracts.dataflow import RuntimePolicy
        if not isinstance(policy, RuntimePolicy):
            raise DataflowError('INVALID_CONTRACT', 'recovery admission requires the sealed runtime policy')
        with self._lock:
            if self._recovery_policy is not None and self._recovery_policy != policy:
                raise DataflowError('FENCED', 'sealed recovery policy cannot be replaced')
            if self._leases and self._recovery_policy is None:
                raise DataflowError('FENCED', 'recovery policy must precede worker registration')
            self._recovery_policy = policy

    def register_worker(self, lease, occurrences, *, work=None, assignment_epoch=None,
                        business_enabled=True, program_loading=False):
        from demiflow.execution.contracts.dataflow import PartitionWork

        if ((work is None) != (assignment_epoch is None) or type(business_enabled) is not bool
                or type(program_loading) is not bool
                or program_loading and (work is not None or business_enabled)):
            raise DataflowError('INVALID_CONTRACT', 'Invalid worker authorization phase')
        if work is not None:
            if (type(work) is not PartitionWork or type(assignment_epoch) is not int
                    or not 0 < assignment_epoch < 2**63 or work.stage_id != lease.stage_id
                    or work.partition_id not in lease.partition_ids):
                raise DataflowError('FENCED', 'Work differs from its original physical lease')
        binding = {'work_id': work.work_id if work else None, 'assignment_epoch': assignment_epoch,
                   'partition_id': work.partition_id if work else None,
                   'business_enabled': business_enabled, 'program_loading': program_loading,
                   'action_id': self._action.action_id, 'boot_id': lease.boot_id, 'fence': self._fence}
        occurrences = frozenset(occurrences)
        # Versioned metadata on the original binding, not an additional grant.
        # Legacy rows remain usable for cleanup but cannot invent spill scope.
        binding['kernel_scope_authority'] = dict(version=1, stage_id=lease.stage_id)
        with self._lock:
            if len(self._leases) >= self._bounds.max_partitions and lease.allocation_id not in self._leases:
                raise DataflowError('BUDGET_EXCEEDED', 'Worker authority table exceeds bound')
            current = self._leases.get(lease.allocation_id)
            if current is not None:
                if (replace(current, expires_at_ms=lease.expires_at_ms) != lease
                        or occurrences != self._worker_occurrences[(current.allocation_id, current.boot_id)]):
                    raise DataflowError('FENCED', 'Registration changed the original physical worker lease')
                lease = current
            with self._journal.execution_guard(self._fence) as db:
                db.execute("""CREATE TABLE IF NOT EXISTS runtime_worker_bindings (
                    allocation_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, document TEXT NOT NULL)""")
                from demiflow.execution.journal.checkpoint_gc import migrate, require_unpaused
                migrate(db)
                previous = db.execute('SELECT revision, document FROM runtime_worker_bindings WHERE allocation_id=?',
                                      (lease.allocation_id,)).fetchone()
                old = json.loads(previous[1]) if previous is not None else None
                if old is not None and old['work_id'] is not None and 'kernel_scope_authority' not in old:
                    binding.pop('kernel_scope_authority')
                if old is not None and any(binding[key] != old[key] for key in ('action_id', 'boot_id', 'fence')):
                    raise DataflowError('FENCED', 'Registration changed the original worker birth')
                if old is not None and 'restore_index' in old:
                    binding['restore_index'] = old['restore_index']
                    closed = old.get('restore_index_closed', False) or not program_loading
                    if program_loading and closed and not old['program_loading']:
                        raise DataflowError('FENCED', 'Retired restore loading purpose cannot reopen')
                    binding['restore_index_closed'] = closed
                last = old.get('last_released') if old is not None else None
                if last is not None:
                    binding['last_released'] = last
                    if ((work is None and (business_enabled or program_loading))
                            or (work is not None and assignment_epoch <= last['assignment_epoch'])):
                        raise DataflowError('FENCED', 'New work must advance the original released assignment epoch')
                from .child_process_facts import cover_allocation
                cover_allocation(db, run_id=self._action.context.ref.run_id, attempt=self._action.context.attempt,
                    fence=self._fence, action_id=self._action.action_id, allocation_id=lease.allocation_id,
                    boot_id=lease.boot_id, bounds=self._bounds, prior_binding=old)
                if old != binding:
                    if old is None or old['work_id'] is None:
                        require_unpaused(db, self._action.action_id)
                    if old is not None and old['work_id'] is not None:
                        closing = {**old, 'business_enabled': False}
                        if binding != closing or not old['business_enabled']:
                            raise DataflowError('FENCED', 'Original work must be released before changing its authorization')
                    revision = 1 if previous is None else previous[0] + 1
                    raw = json.dumps(binding, sort_keys=True, separators=(',', ':'))
                    db.execute('INSERT INTO runtime_worker_bindings(allocation_id,revision,document) VALUES (?,?,?) '
                               'ON CONFLICT(allocation_id) DO UPDATE SET revision=excluded.revision,document=excluded.document',
                               (lease.allocation_id, revision, raw))
            self._leases[lease.allocation_id] = lease
            self._worker_occurrences[(lease.allocation_id, lease.boot_id)] = occurrences
            self._admitted = True

    def bind_worker_restore_index(self, lease, *, coordinator, image, image_ref, restore_refs, index_ref):
        """Bind only 13's verified projection to this original loading worker."""
        from .restore_index_authority import bind
        return bind(self, lease, coordinator=coordinator, image=image, image_ref=image_ref,
                    restore_refs=restore_refs, index_ref=index_ref)

    def retire_worker_restore_index(self, lease, *, binding):
        """Close only this index read purpose after original install/IO exit.

        The driver supplies the exact authenticated binding after the original
        physical receipt proves completion. Unknown installation keeps its
        purpose; this call does not release installed metadata or material roots.
        """
        from .restore_index_authority import retire
        return retire(self, lease, binding=binding)

    def release_work(self, lease, *, work_id, assignment_epoch, completion_ref,
                     completion=None, released_event=None) -> None:
        """Revoke one released logical work without retiring its physical worker."""
        from demiflow.execution.contracts.dataflow import ArtifactRef, WorkerLease, WORK_COMPLETION_MEDIA

        if (type(lease) is not WorkerLease or type(work_id) is not str or len(work_id) != 64
                or any(char not in '0123456789abcdef' for char in work_id)
                or type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63
                or not (type(completion_ref) is str or type(completion_ref) is ArtifactRef
                        and completion_ref.media_type == WORK_COMPLETION_MEDIA)):
            raise DataflowError('INVALID_CONTRACT', 'Work release requires its exact completion identity')
        owner = (lease.allocation_id, lease.boot_id, work_id, assignment_epoch)
        memory_proof = None
        if type(completion_ref) is str:
            from demiflow.execution.journal.chunk_release import prepare_memory_release
            memory_proof = prepare_memory_release(self._journal, bounds=self._bounds, completion=completion,
                completion_digest=completion_ref, run_id=self._action.context.ref.run_id,
                action_id=self._action.action_id, attempt=self._action.context.attempt, fence=self._fence,
                allocation_id=lease.allocation_id, boot_id=lease.boot_id, work_id=work_id,
                assignment_epoch=assignment_epoch, released_event=released_event)
        elif completion is not None or released_event is not None:
            raise DataflowError('INVALID_CONTRACT', 'Artifact release cannot replace its original closure proof')
        try:
            self._release_work_binding(lease, owner, completion_ref, memory_proof=memory_proof)
        except DataflowError as error:
            if error.code != 'CAPACITY_PENDING' or error.context.get('ownership') != 'staging':
                raise
            # ScratchStream can close its data FD and leave the original locked
            # inode receipt for the driver. Reconcile only this work's closed,
            # unpublished scratch after verifying the actual material handoff.
            from demiflow.execution.storage.staging import recover_staging

            recover_staging(self._action, bounds=self._bounds, released_work=owner)
            self._release_work_binding(lease, owner, completion_ref, memory_proof=memory_proof)

    def _release_work_binding(self, lease, owner, completion_ref, *, memory_proof=None):
        _, _, work_id, assignment_epoch = owner
        with self._lock:
            current = self._leases.get(lease.allocation_id)
            if self._closed or current is None or replace(current, expires_at_ms=lease.expires_at_ms) != lease:
                raise DataflowError('FENCED', 'Work release has no original physical worker authority')
            pending = any((event.allocation_id, event.boot_id, event.work_id, event.assignment_epoch) == owner
                          for event in self._pending_payloads.values())
            self._journal.release_work_binding(self._fence, run_id=self._action.context.ref.run_id,
                action_id=self._action.action_id, allocation_id=lease.allocation_id, boot_id=lease.boot_id,
                work_id=work_id, assignment_epoch=assignment_epoch, completion_ref=completion_ref,
                pending=pending, memory_proof=memory_proof)

    def retire_worker(self, lease):
        """Forget only active authority after original-provider confirmed exit."""
        owner = (lease.allocation_id, lease.boot_id)
        self._require_confirmed_worker_cleanup(lease.allocation_id)
        self.discard_exited_worker_replies(lease)
        if self._forget_worker(lease) and self._request_shares is not None:
            self._request_shares.confirm_holder_exit(owner)

    def discard_exited_worker_replies(self, lease):
        """Drop only completed replies for a worker birth with persisted exit evidence."""
        owner = (lease.allocation_id, lease.boot_id)
        with self._lock:
            replies = [completed for completed in self._completed
                       if (completed.allocation_id, completed.boot_id) == owner]
            inline = [event for event in self._control_inline.values()
                      if (event.allocation_id, event.boot_id) == owner]
            if not replies and not inline:
                return
            if self._closed and not self._physically_stopped_locked():
                raise DataflowError('CAPACITY_PENDING', 'Journal still owns the original RPC work', retryable=True)
            self._discard_closed_control_queue_locked()
            registered = self._leases.get(lease.allocation_id)
            if registered is None or registered.boot_id != lease.boot_id:
                raise DataflowError('FENCED', 'Reply cleanup differs from this worker birth')
            row = self._require_confirmed_worker_cleanup(lease.allocation_id)
            evidence = row['exit_evidence_ref']
            # The allocation has a single registered birth. Some host
            # providers attach exit evidence without copying boot_id into the
            # resource observation, since it already belongs to this allocation.
            if (row['boot_id'] not in (None, registered.boot_id)
                    or not evidence or evidence.startswith('never-spawned:')
                    or any(self._pending_payloads[completed.reply.operation_id].scope_id != row['scope_id']
                           for completed in replies)
                    or any(event.scope_id != row['scope_id'] for event in inline)):
                raise DataflowError('FENCED', 'Reply cleanup lacks original worker exit evidence')
            self._completed = [completed for completed in self._completed
                               if (completed.allocation_id, completed.boot_id) != owner]
            for completed in replies:
                self._pending_payloads.pop(completed.reply.operation_id, None)
                self._release_control_locked(completed.reply.operation_id)
            for event in inline:
                if event.operation_id in self._control_inline_executing:
                    raise DataflowError('CAPACITY_PENDING', 'Inline control dispatch still owns its response', retryable=True)
                del self._control_inline[event.operation_id]
                self._release_control_locked(event.operation_id)
            if not self._completed:
                self._drain_reply_waitable_locked()

    def _worker_allocation(self, allocation_id):
        from .resource_fact_ports import resource_fact
        with self._journal._connection() as db:
            db.execute('BEGIN')
            return resource_fact('read_worker_resource_fact', db,
                                 allocation_id=allocation_id, bounds=self._bounds)

    def _worker_binding(self, allocation_id, *, db=None):
        from contextlib import nullcontext
        # db is only borrowed from this journal's _execution_read below.
        with self._journal._connection() if db is None else nullcontext(db) as db:
            from .recovery_read_budget import preflight
            preflight(db, [('SELECT document AS value FROM runtime_worker_bindings WHERE allocation_id=?',
                           (allocation_id,))], bounds=self._bounds, maximum=4096, max_documents=1)
            row = db.execute('SELECT revision,document FROM runtime_worker_bindings WHERE allocation_id=?',
                             (allocation_id,)).fetchone()
        return {**json.loads(row[1]), 'revision': row[0]} if row is not None else None

    def checkpoint_storage_bindings(self, owners):
        """Read exact original revisions for 03's bounded physical owner set."""
        from demiflow.execution.contracts.dataflow import WorkerLease
        from demiflow.execution.journal.checkpoint_gc import worker_binding
        if not isinstance(owners, (tuple, list)) or len(owners) > self._bounds.max_partitions:
            raise DataflowError('BUDGET_EXCEEDED', 'Storage participants exceed original worker bound')
        result = []
        with self._lock, self._journal._connection() as db:
            if self._closed:
                raise DataflowError('FENCED', 'Storage authority is closed')
            for item in owners:
                if type(item) is not tuple or len(item) != 3 or type(item[0]) is not WorkerLease:
                    raise DataflowError('INVALID_CONTRACT', 'Storage participant needs its original lease and paired work')
                lease, work, epoch = item
                current = self._leases.get(lease.allocation_id)
                if (current is None or replace(current, expires_at_ms=lease.expires_at_ms) != lease
                        or (work is None) != (epoch is None)
                        or epoch is not None and (type(epoch) is not int or not 0 < epoch < 2**63)):
                    raise DataflowError('FENCED', 'Storage participant differs from its original physical lease')
                row = worker_binding(db, lease.allocation_id)
                if row is None:
                    raise DataflowError('FENCED', 'Storage participant has no current work binding')
                revision, value = row
                if ((value['action_id'], value['fence'], value['boot_id'], value['work_id'], value['assignment_epoch'])
                        != (self._action.action_id, self._fence, lease.boot_id, work, epoch)
                        or value['program_loading']):
                    raise DataflowError('FENCED', 'Storage participant changed before its read projection')
                result.append((lease.allocation_id, lease.boot_id, work, epoch, revision))
        if len({item[0] for item in result}) != len(result):
            raise DataflowError('INVALID_CONTRACT', 'Storage participant cannot repeat an allocation')
        return tuple(sorted(result))

    def record_checkpoint_storage_event(self, event):
        """Authenticate a real 14 observation without inventing a worker revision."""
        from demiflow.execution.contracts.checkpoint_storage_control import decode_checkpoint_storage_event
        _lease_matches(self._action, event)
        _payload_bytes(event, self._bounds)
        facts = decode_checkpoint_storage_event(event, bounds=self._bounds)
        with self._lock:
            if self._closed:
                raise DataflowError('FENCED', 'Storage authority is closed')
            lease = self._leases.get(event.allocation_id)
            if lease is None or lease.boot_id != event.boot_id:
                raise DataflowError('FENCED', 'Storage observation has another physical birth')
            binding = self._journal.checkpoint_storage_participant(self._fence, self._action.action_id,
                pause_id=facts['pause_id'], allocation_id=event.allocation_id, bounds=self._bounds)
            if (event.boot_id, event.work_id, event.assignment_epoch) != binding[1:4]:
                raise DataflowError('FENCED', 'Storage observation changed its frozen logical work')
            method = (self._journal.record_checkpoint_storage_pause if event.kind == 'checkpoint_storage_quiesced'
                      else self._journal.end_checkpoint_storage_pause)
            method(self._fence, self._action.action_id, pause_id=facts['pause_id'], binding=binding,
                   facts=facts, bounds=self._bounds)
        return facts

    def _require_confirmed_worker_cleanup(self, allocation_id, *, scope=None):
        self._check_grant()
        row = self._worker_allocation(allocation_id)
        if row is None or not row['cleanup_confirmed']:
            raise DataflowError('INVALID_CONTRACT', 'Worker cleanup is not confirmed')
        if scope is not None:
            evidence = row['exit_evidence_ref']
            if (row['scope_id'] != scope.binding.scope_id or row['provider_uid'] != scope.provider_uid
                    or row['boot_id'] not in (None, scope.binding.holder[1])
                    or not evidence or evidence.startswith('never-spawned:')):
                raise DataflowError('FENCED', 'Worker cleanup has no proof of the original sender birth and scope')
        return row

    def finish_worker_request_scopes(self):
        """Settle each bound sender against its original allocation's confirmed exit."""
        with self._lock:
            scopes = tuple(self._worker_request_scopes.values())
        failure = None
        for scope in scopes:
            owner = scope.binding.holder
            try:
                self._require_confirmed_worker_cleanup(owner[0], scope=scope)
            except Exception as exc:
                failure = failure or exc
                continue
            with self._lock:
                if self._worker_request_scopes.pop(owner, None) is not None:
                    self._request_shares.confirm_holder_exit(owner)
        if failure is not None:
            raise failure

    def _request_share_worker(self, binding, *, admit):
        from demiflow.execution.contracts.request_shares import RequestSenderBinding

        if self._request_shares is None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'This run has no request share authority')
        if (self._closed and admit or type(binding) is not RequestSenderBinding or binding.action_id != self._action.action_id
                or binding.work_id is None):
            raise DataflowError('FENCED', 'Request sender has no current action or work binding')
        lease = self._leases.get(binding.holder[0])
        if lease is None or lease.boot_id != binding.holder[1] or (admit and lease.expires_at_ms <= _now_ms()):
            raise DataflowError('FENCED', 'Request sender has no current worker birth')
        return self._request_shares

    def bind_request_sender(self, binding):
        """Register an in-process sender binding from the already authenticated work authority."""
        self._check_grant()
        with self._lock:
            shares = self._request_share_worker(binding, admit=True)
            self._action.context.record_request_sender_admission(binding)
            shares.register_sender(binding)

    def request_bindings(self, policy_refs: tuple[str, ...]):
        """Project sealed routing declarations; this does not authorize a sender."""
        from demiflow.execution.contracts.request_shares import (
            RequestBindings, check_request_bindings_bounds, project_request_bindings,
            request_pool_membership,
        )

        if type(policy_refs) is not tuple:
            raise DataflowError('INVALID_CONTRACT', 'Request policy references require a canonical tuple')
        if len(policy_refs) > self._bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Request policy projection exceeds the stage bound')
        for ref in policy_refs:
            identifier(ref)
        if policy_refs != tuple(sorted(set(policy_refs))):
            raise DataflowError('INVALID_CONTRACT', 'Request policy references require a canonical tuple')
        canonical = policy_refs
        self._check_grant()
        with self._lock:
            if self._closed:
                raise DataflowError('FENCED', 'Request binding authority is closed')
            if canonical:
                execution = self._action.context.execution
                if execution is None or set(canonical) - execution.request_policies.keys():
                    raise DataflowError('FENCED', 'Request policy is outside the sealed run configuration')
                original = RequestBindings(execution.request_policies, execution.request_resources,
                                           request_pool_membership(execution.request_resources))
                result = project_request_bindings(original, canonical)
            else:
                result = RequestBindings({}, {}, {})
            check_request_bindings_bounds(result, self._bounds)
            return result

    def bind_worker_request_scope(self, lease, *, scope_id, plan_revision, policy_refs, work_id, assignment_epoch):
        """Bind sealed policies to the registered logical work before dispatch."""
        from demiflow.execution.contracts.request_shares import (
            RequestSenderBinding, worker_request_sender_id, request_policy_ref_set,
        )

        policy_refs = {occ: request_policy_ref_set(refs) for occ, refs in policy_refs.items()}
        self._check_grant()
        run = self._action.context
        owner = (lease.allocation_id, lease.boot_id)
        sender = worker_request_sender_id(run_id=run.ref.run_id, quota_epoch=run.attempt,
                                           scope_id=scope_id, allocation_id=owner[0], boot_id=owner[1])
        binding = RequestSenderBinding(run.ref.run_id, run.attempt, run.fence, self._action.action_id,
                                       sender, owner, tuple(sorted({ref for refs in policy_refs.values() for ref in refs})),
                                       work_id=work_id, assignment_epoch=assignment_epoch, scope_id=scope_id)
        # Local process observations carry the immutable provider identity.
        # Its already-confirmed K3 registration binds that identity to the
        # Worker boot, which some providers also report in the allocation.
        row = self._worker_allocation(owner[0])
        provider_uid = row['provider_uid'] if row is not None else None
        if (row is None or row['scope_id'] != scope_id or not row['running'] or not row['scope_open']
                or row['run_id'] != run.ref.run_id or row['authority_ref'] != self._fence
                or not provider_uid or row['boot_id'] not in (None, owner[1])):
            raise DataflowError('FENCED', 'Worker request scope has no original live provider identity')
        with self._lock:
            shares = self._request_share_worker(binding, admit=True)
            registered = self._worker_binding(owner[0])
            if (self._leases.get(owner[0]) != lease or not policy_refs
                    or not policy_refs.keys() <= self._worker_occurrences.get(owner, frozenset())):
                raise DataflowError('FENCED', 'Worker request policies differ from its original assigned occurrences')
            if (registered is None or not registered['business_enabled']
                    or (registered['work_id'], registered['assignment_epoch']) != (work_id, assignment_epoch)
                    or (registered['action_id'], registered['boot_id'], registered['fence'])
                    != (binding.action_id, owner[1], binding.fence)):
                raise DataflowError('FENCED', 'Worker request policy has no original registered logical work')
            expected = _WorkerRequestScope(binding, plan_revision, dict(policy_refs), provider_uid)
            existing = self._worker_request_scopes.get(owner)
            if existing == expected:
                return
            if existing is not None and (existing.provider_uid != provider_uid or existing.plan_revision != plan_revision
                    or existing.binding.scope_id != scope_id or existing.binding.assignment_epoch >= assignment_epoch):
                raise DataflowError('FENCED', 'Worker request scope changed outside the original work transition')
            self._action.context.record_request_sender_admission(binding, provider_uid=provider_uid)
            shares.register_sender(binding)
            self._worker_request_scopes[owner] = expected

    def child_process_intent(self, event, *, intent_id, occurrence_id):
        """Persist one current work's child intent before any physical spawn."""
        from .child_process_authority import intent
        return intent(self, event, intent_id=intent_id, occurrence_id=occurrence_id)

    def child_process_birth(self, event, *, intent_id, birth):
        """Verify the original host birth and return its durable execution ACK."""
        from .child_process_authority import birth as record_birth
        return record_birth(self, event, intent_id=intent_id, birth=birth)

    def bind_child_request_scope(self, event, *, intent_id, occurrence_id):
        """Rebind one drained original child to the current sealed work policy."""
        from .child_process_authority import rebind
        return rebind(self, event, intent_id=intent_id, occurrence_id=occurrence_id)

    def child_process_retired(self, event, *, intent_id, exit_proof):
        """Verify and persist terminal evidence; retire only that original child."""
        from .child_process_authority import retired
        return retired(self, event, intent_id=intent_id, exit_proof=exit_proof)

    def _worker_request_scope(self, event):
        scope = self._worker_request_scopes.get((event.allocation_id, event.boot_id))
        if (scope is None or event.work_id is None or event.scope_id != scope.binding.scope_id
                or event.plan_revision != scope.plan_revision
                or event.controller_epoch != scope.binding.quota_epoch):
            raise DataflowError('FENCED', 'Worker request control has no original assigned work')
        if ((event.work_id, event.assignment_epoch) != (scope.binding.work_id, scope.binding.assignment_epoch)
                and (event.kind != 'request_share_return' or event.assignment_epoch >= scope.binding.assignment_epoch)):
            raise DataflowError('FENCED', 'Worker request control differs from its assigned work')
        return scope

    def _dispatch_worker_request_share(self, event, payload):
        from demiflow.execution.contracts.request_shares import (
            RequestShareRequest, decode_worker_request_share, encode_request_share_reply,
        )

        decoded = decode_worker_request_share(event.kind, payload, bounds=self._bounds)
        # Original v1 codec returned two values; the v2 codec preserves legacy
        # envelopes explicitly while returning the child routing coordinate.
        if len(decoded) == 2:
            occurrence, command = decoded
            child_intent = None
        else:
            child_intent, occurrence, command = decoded
        with self._lock:
            admit = type(command) is RequestShareRequest
            if child_intent is None:
                scope = self._worker_request_scope(event)
                binding = scope.binding
            else:
                from .child_process_authority import request_binding
                binding = request_binding(self, event, child_intent, occurrence=occurrence,
                                          cleanup=event.kind == 'request_share_return')
                scope = None
            if admit:
                if command.identity.policy_ref not in (scope.policy_refs.get(occurrence, ()) if scope is not None else binding.policy_refs):
                    raise DataflowError('FENCED', 'Worker request policy differs from its sealed occurrence')
                self._check_model_admission()
            elif (event.work_id, event.assignment_epoch) != (binding.work_id, binding.assignment_epoch):
                binding = replace(binding, work_id=event.work_id, assignment_epoch=event.assignment_epoch)
            shares = self._request_share_worker(binding, admit=admit)
            reply = shares.dispatch_authenticated(binding, command, control_budget=self._control_budget)
        return {'result': encode_request_share_reply(reply, bounds=self._bounds) if admit else None}

    def request_share(self, binding, command):
        from demiflow.execution.contracts.request_shares import RequestShareRequest

        self._check_grant()
        with self._lock:
            shares = self._request_share_worker(binding, admit=type(command) is RequestShareRequest)
            return shares.dispatch_authenticated(binding, command, control_budget=self._control_budget)

    def poll_request_share_reclaims(self, *, max_replies):
        if self._request_shares is None or self._closed:
            return ()
        self._check_grant()
        return self._request_shares.poll_reclaims(max_replies=max_replies, action_id=self._action.action_id)

    def poll_request_share_notices(self, *, max_replies):
        reclaims = self.poll_request_share_reclaims(max_replies=max_replies)
        remaining = max_replies - len(reclaims)
        if not remaining or self._request_shares is None or self._closed:
            return reclaims
        return reclaims + self._request_shares.poll_waiter_wakeups(
            max_replies=remaining, action_id=self._action.action_id)

    def next_request_share_wakeup(self):
        if self._request_shares is None or self._closed:
            return None
        return self._request_shares.next_wakeup(action_id=self._action.action_id)

    def fence_request_share_sender(self, binding):
        if self._request_shares is None:
            return
        with self._lock:
            scope = self._worker_request_scopes.get(binding.holder)
            if scope is not None and scope.binding.sender_id == binding.sender_id:
                if (scope.binding.scope_id != binding.scope_id
                        or scope.binding.quota_epoch != binding.quota_epoch or scope.binding.fence != binding.fence):
                    raise DataflowError('FENCED', 'Lost request control differs from its original physical sender')
                binding = scope.binding
            else:
                from .child_process_facts import binding_for_sender
                binding = binding_for_sender(self._journal, self._fence, binding, bounds=self._bounds)
            self._request_shares.fence_sender(binding)

    def discard_prepared_worker(self, lease):
        """Drop a staged grant only before submission or after confirmed exit."""
        self._check_grant()
        row = self._worker_allocation(lease.allocation_id)
        if row is not None and not row['cleanup_confirmed']:
            raise DataflowError('FENCED', 'Submitted workers require confirmed retirement')
        self._forget_worker(lease)

    def _forget_worker(self, lease):
        owner = (lease.allocation_id, lease.boot_id)
        with self._native_reserve_lock, self._lock:
            old = self._leases.get(lease.allocation_id)
            if old is None:
                return
            if old.boot_id != lease.boot_id:
                raise DataflowError('FENCED', 'Cannot retire another worker boot')
            if any((event.allocation_id, event.boot_id) == owner
                   for event in self._pending_payloads.values()):
                raise DataflowError('INVALID_CONTRACT', 'Worker has unfinished journal RPCs')
            scope = self._worker_request_scopes.get(owner)
            if scope is not None:
                self._require_confirmed_worker_cleanup(lease.allocation_id, scope=scope)
            # An interrupted natural completion may still own a producer
            # closure. Its original binding is needed to authenticate actual
            # exit; retire that hold before deleting the binding. Other live
            # workers and driver/receiver roots remain independently owned.
            self._journal.cleanup_exited_worker_closures(self._fence, self._action.action_id,
                bounds=self._bounds, deadline=time.monotonic() + self._bounds.timeout_ms / 1000,
                holder=owner)
            with self._journal.execution_guard(self._fence) as db:
                db.execute('DELETE FROM runtime_worker_bindings WHERE allocation_id=?', (lease.allocation_id,))
            # A failed original transaction must remain retryable. Retiring the
            # cache first loses the boot needed to finish its durable deletion.
            del self._leases[lease.allocation_id]
            self._worker_occurrences.pop(owner, None)
            self._worker_request_scopes.pop(owner, None)
            for operation, bound in tuple(self._native_reserve_owners.items()):
                if bound == owner:
                    self._native_reserve_owners.pop(operation, None)
                    self._native_reserve_replies.pop(operation, None)
            return True

    def renew_worker(self, lease):
        self._check_grant()
        with self._lock:
            old = self._leases.get(lease.allocation_id)
            if (old is None or old.expires_at_ms <= _now_ms()
                    or lease.expires_at_ms <= old.expires_at_ms
                    or replace(lease, expires_at_ms=old.expires_at_ms) != old):
                raise DataflowError('FENCED', 'Cannot renew expired or different worker authority')
            self._leases[lease.allocation_id] = lease

    # -- admission / completion (H066-H068) ---------------------------------
    def submit(self, event: WorkerEvent) -> bool:
        if self._closed:
            return False
        if event.kind in EXECUTION_SHARE_EVENTS:
            raise DataflowError('INVALID_CONTRACT', 'Execution shares require the original scheduler control route')
        _lease_matches(self._action, event)
        if event.kind not in JOURNAL_EVENT_KINDS:
            raise DataflowError("INVALID_CONTRACT", "event kind is not a journal command")
        with self._lock:
            if self._closed:
                return False
            prior = self._pending_payloads.get(event.operation_id)
            if prior is not None:
                if prior != event:
                    raise DataflowError("INVALID_CONTRACT", "Operation id reused for a different control request")
                if self._control_ingress is not None:
                    self._control_ingress.discard_event(event)
                return True  # Only the duplicate receive copy retired; original pending/ACK still owns its hold.
            # An unread reply still consumes a slot. Never silently evict it.
            if len(self._pending_payloads) >= self._bounds.max_pending_events:
                return False
            if not self._reserve_control_locked(event):
                # Temporary lane occupancy is backpressure, not an unknown
                # external effect. The original driver deque and receive hold
                # retain this exact request until an earlier reply is ACKed.
                # Returns still use their independently reserved lane.
                return False
            try:
                _payload_bytes(event, self._bounds)
                if event.work_id is not None or event.kind in REQUEST_SHARE_EVENTS or event.kind == 'artifact':
                    from demiflow.execution.contracts.dataflow import thaw_record_value
                    payload = thaw_record_value(event.payload) if event.payload is not None else {}
                    self._authorize_worker_rpc(event, payload)
                if event.kind in REQUEST_SHARE_EVENTS:
                    self._worker_request_scope(event)
                self._queue.put_nowait(event)
                if self._control_budget is not None:
                    with self._queue.not_empty:
                        self._queue.not_empty.notify_all()
            except queue.Full:
                self._release_control_locked(event.operation_id)
                return False
            except DataflowError as error:
                # Admission refusal is still an RPC result for the original
                # waiting worker. Keep its existing slot/hold until delivery;
                # no command was queued or authorized. The driver pump must
                # not wait for failure-formatting capacity while draining K3.
                from demiflow.execution.contracts.dataflow_failures import failure_code
                reply = ControlReply(operation_id=event.operation_id, status='error',
                    payload=None, payload_ref=None, error_code=failure_code(error))
                self._pending_payloads[event.operation_id] = event
                self._admitted = True
                was_empty = not self._completed
                self._completed.append(CompletedControl(allocation_id=event.allocation_id,
                    boot_id=event.boot_id, reply=reply))
                if was_empty:
                    self._notify_reply_locked()
                return True
            except BaseException:
                self._release_control_locked(event.operation_id)
                raise
            self._inflight[event.operation_id] = event
            self._admitted = True
            self._pending_payloads[event.operation_id] = event
            self._control_pending_execution.add(event.operation_id)
        return True

    def poll_replies(self, *, max_replies: int) -> tuple[CompletedControl, ...]:
        """Inspect pending deliveries without releasing their original RPC slots."""
        return self._peek_replies(max_replies=max_replies, worker=None)

    def poll_worker_replies(self, *, max_replies: int, allocation_id: str,
                            boot_id: str) -> tuple[CompletedControl, ...]:
        """Deliver this boot's original completed RPCs during K3 cleanup."""
        identifier(allocation_id)
        identifier(boot_id)
        return self._peek_replies(max_replies=max_replies, worker=(allocation_id, boot_id))

    def _peek_replies(self, *, max_replies, worker):
        if type(max_replies) is not int or max_replies <= 0:
            raise DataflowError("INVALID_CONTRACT", "max_replies must be a positive int")
        with self._lock:
            batch = []
            for completed in self._completed:
                if worker is None or (completed.allocation_id, completed.boot_id) == worker:
                    batch.append(completed)
                    if len(batch) == max_replies:
                        break
        return tuple(batch)

    def acknowledge_reply(self, completed: CompletedControl) -> None:
        """Release the original queue slot only after its endpoint delivers this reply."""
        with self._lock:
            for index, original in enumerate(self._completed):
                if original is completed:
                    del self._completed[index]
                    self._pending_payloads.pop(completed.reply.operation_id, None)
                    self._release_control_locked(completed.reply.operation_id)
                    if not self._completed:
                        self._drain_reply_waitable_locked()
                    return
            raise DataflowError('FENCED', 'Acknowledgement does not name an original pending reply')

    def close(self, *, deadline_ms: int) -> None:
        if type(deadline_ms) is not int or deadline_ms < 0:
            raise DataflowError("INVALID_CONTRACT", "deadline_ms must be nonnegative")
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._close_reply_waitable_locked()
        self._stop.set()
        with self._queue.not_empty:
            self._queue.not_empty.notify_all()
        deadline = time.monotonic() + deadline_ms / 1000.0
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            worker.join(timeout=remaining)
        with self._lock:
            for operation_id, event in self._inflight.items():
                self._completed.append(CompletedControl(
                    allocation_id=event.allocation_id, boot_id=event.boot_id,
                    reply=ControlReply(operation_id=operation_id, status="error", payload=None,
                                       payload_ref=None, error_code="UNKNOWN_EFFECT")))
            self._inflight.clear()
        if self._native_reserve_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            try:
                self._native_reserve_replies.clear()
                self._native_reserve_owners.clear()
            finally:
                self._native_reserve_lock.release()
        from .driver_operator_ports import close_operator_bindings
        close_operator_bindings(self, deadline=deadline)
        self.physically_stopped()

    def physically_stopped(self):
        """A stop request or empty inflight dictionary is not thread exit proof."""
        with self._lock:
            return self._physically_stopped_locked()

    def _physically_stopped_locked(self):
        stopped = (self._closed and all(not worker.is_alive() for worker in self._workers)
                and not (getattr(self, '_private_close_thread', None) is not None
                         and self._private_close_thread.is_alive())
                and getattr(self, '_private_close_error', None) is None
                and (getattr(self, '_operator_bindings', None) is None
                     or self._operator_bindings.physically_stopped()))
        if stopped:
            if self._control_inline_executing or self._request_budget_workspace is not None:
                return False
            self._request_budget_declarations.clear()
            self._request_budget_scope = None
            self._operator_bindings = None
            for name in ('_operator_history_declarations', '_operator_histories'):
                value = getattr(self, name, None)
                if value is not None:
                    value.clear()
            self._operator_fact_slots = frozenset()
            self._operator_fact_namespaces = frozenset()
            hold, self._request_budget_hold = self._request_budget_hold, None
            if hold is not None:
                hold.release()
        return stopped

    def _serve(self, worker_index=0) -> None:
        while True:
            try:
                event = self._take_control_event(worker_index)
            except queue.Empty:
                if self._stop.is_set():
                    return
                continue
            operation_id = event.operation_id
            reply = completed = None
            try:
                reply = self.dispatch_reply(event)
                completed = CompletedControl(allocation_id=event.allocation_id, boot_id=event.boot_id, reply=reply)
                with self._lock:
                    if self._inflight.pop(operation_id, None) is not None:
                        was_empty = not self._completed
                        self._completed.append(completed)
                        if was_empty:
                            self._notify_reply_locked()
            finally:
                # A sleeping service thread must not retain its last ACKed
                # request. UNKNOWN emitted by close retains this hold until
                # the actual dispatch drops its original local references.
                del event, reply, completed
                with self._lock:
                    self._control_pending_execution.discard(operation_id)
                    if operation_id not in self._pending_payloads:
                        self._release_control_locked(operation_id)
                self._queue.task_done()

    def dispatch_reply(self, event: WorkerEvent) -> ControlReply:
        """Same data-only RPC outcome for normal pumping and K3 cleanup.

        Rejected fresh admission must release its original waiting worker too;
        propagating ServiceStopped out of the control loop strands that RPC
        and can prevent other admitted responses from being drained.
        """
        previous = getattr(self._control_local, 'decode', None)
        inline = False
        if self._control_budget is not None:
            with self._lock:
                prior = self._pending_payloads.get(event.operation_id, self._control_inline.get(event.operation_id))
                if prior is not None and prior != event:
                    raise DataflowError('FENCED', 'Control decode differs from its original request')
                hold = self._control_holds.get(event.operation_id)
                if hold is None:
                    if not self._reserve_control_locked(event):
                        raise DataflowError('BUDGET_EXCEEDED', 'Inline control reply has no original resident room')
                    hold = self._control_holds[event.operation_id]
                    self._control_inline[event.operation_id] = event
                inline = event.operation_id in self._control_inline
                if inline:
                    if event.operation_id in self._control_inline_executing:
                        raise DataflowError('FENCED', 'Original inline control is still executing')
                    self._control_inline_executing.add(event.operation_id)
            from .control_decode import ControlDecode
            self._control_local.decode = ControlDecode(hold)
        try:
            try:
                return self.dispatch(event)
            except Exception as exc:
                return self._failure_reply(event, exc)
        finally:
            self._control_local.decode = previous
            if inline:
                with self._lock:
                    self._control_inline_executing.remove(event.operation_id)

    def control_memory_port(self):
        """Borrow only this original dispatch's raw/JSON admission operations."""
        return getattr(self._control_local, 'decode', None)

    @contextmanager
    def driver_operation_workspace(self, size):
        """Borrow the serial operation grant of this authenticated dispatch.

        Only finite byte capacity crosses the operator boundary. Service
        workers may wait for the previous real borrower; a driver cleanup
        caller never blocks its control pump. A stopped borrower retains its
        hold until the body actually returns (including child-process exit).
        """
        current = getattr(self._control_local, 'authorized_dispatch', None)
        budget = self._control_budget
        if current is None or budget is None or 'operation' not in budget.capacities:
            raise DataflowError('FENCED', 'Driver operation has no original dispatch and sealed workspace')
        if type(size) is not int or not 0 < size < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Driver operation requires a finite peak before allocation')
        event, lease = current
        key = ('driver-operation', event.operation_id)
        if getattr(self._control_local, 'operation_hold', None) is not None:
            raise DataflowError('FENCED', 'Driver operation cannot borrow its own live workspace twice')
        service_worker = threading.current_thread() in self._workers
        hold = None
        while hold is None:
            if self._stop.is_set() or _now_ms() >= lease.expires_at_ms:
                raise DataflowError('FENCED', 'Driver operation stopped before acquiring its original workspace')
            hold = budget.acquire(key, size, lane='operation')
            if hold is None:
                if not service_worker:
                    raise DataflowError('CAPACITY_PENDING', 'Original driver operation is still physically active', retryable=True)
                budget.wait_for_workspace('operation')
        self._control_local.operation_hold = hold
        try:
            yield hold.size
        finally:
            self._control_local.operation_hold = None
            hold.release()

    def acknowledge_inline_reply(self, event):
        """Retire a K3 inline response only after its actual transport send."""
        with self._lock:
            if event.operation_id in self._control_inline:
                if self._control_inline[event.operation_id] != event:
                    raise DataflowError('FENCED', 'Inline reply acknowledgement differs from its original request')
                if event.operation_id in self._control_inline_executing:
                    raise DataflowError('CAPACITY_PENDING', 'Inline response has not actually completed', retryable=True)
                del self._control_inline[event.operation_id]
                self._release_control_locked(event.operation_id)

    def read_control_json(self, ref):
        """Read original control artifacts after admitting raw and JSON copies."""
        port = self.control_memory_port()
        if port is not None:
            port.reserve_raw(ref.size_bytes)
        raw = b''.join(self._store.read(ref, max_bytes=self._bounds.max_control_bytes))
        return json.loads(raw) if port is None else port.decode(raw)

    # -- validation + fixed dispatch (H002) ---------------------------------
    def _authorize_worker_rpc(self, event, payload, *, execution_cleanup=False, for_dispatch=False):
        # Decode within this authorization only. Never reuse admission state
        # after a queued RPC has crossed a lease or assignment boundary.
        read_capture = event.kind == 'artifact_read' and any(
            payload.get('purpose', {}).get(key) is not None for key in ('checkpoint_id', 'operator_candidate_id'))
        artifact_kind = payload.get('kind') if event.kind == 'artifact' else None
        if event.kind == 'artifact' and type(artifact_kind) is not str:
            raise DataflowError('INVALID_CONTRACT', 'Artifact RPC requires a closed command kind')
        cleanup = (artifact_kind in ARTIFACT_CLEANUP_KINDS or event.kind in {'request_share_return', 'request_share_cancel', 'child_process_retired'}
                   or execution_cleanup and event.kind == 'execution_share_return')
        lease = self._leases.get(event.allocation_id)
        if (lease is None or lease.boot_id != event.boot_id
                or (not cleanup and lease.expires_at_ms <= _now_ms())):
            raise DataflowError('FENCED', 'Command has no live worker authority')
        if (event.kind == 'artifact' and (payload.get('checkpoint_id') is not None
                                        or payload.get('operator_candidate_id') is not None)
                or read_capture or event.kind == 'check_grant' and payload):
            # All preliminary facts belong to one original journal snapshot.
            # Neither successful admission nor this read lock grants a write;
            # the actual staging mutation independently rechecks its purpose.
            with self._journal._execution_read(self._fence, precheck=self._check_grant) as db:
                binding = self._worker_binding(event.allocation_id, db=db)
                result = self._authorize_worker_rpc_binding(event, payload, lease, binding,
                    cleanup=cleanup, execution_cleanup=execution_cleanup, db=db)
        else:
            self._check_grant()
            binding = self._worker_binding(event.allocation_id)
            result = self._authorize_worker_rpc_binding(event, payload, lease, binding,
                cleanup=cleanup, execution_cleanup=execution_cleanup, db=None)
        return result if for_dispatch else result[:2]

    def _authorize_worker_rpc_binding(self, event, payload, lease, binding, *, cleanup, execution_cleanup, db):
        artifact_kind = payload.get('kind') if event.kind == 'artifact' else None
        if (binding is None or binding['boot_id'] != event.boot_id or binding['fence'] != event.fence
                or binding['action_id'] != self._action.action_id):
            raise DataflowError('FENCED', 'Worker has no current original authorization')
        command = None
        if event.work_id is None:
            if event.assignment_epoch is not None:
                raise DataflowError('FENCED', 'Physical journal command cannot carry an assignment epoch')
            if event.kind == 'artifact':
                if (artifact_kind in PROGRAM_SCRATCH_CLEANUP_KINDS
                        or binding['program_loading'] and artifact_kind in PROGRAM_SCRATCH_WRITE_KINDS):
                    return lease, binding, command
                raise DataflowError('FENCED', 'Physical program loading cannot admit this artifact command')
            if event.kind == 'check_grant':
                if payload:
                    from .restore_index_authority import authorize
                    authorize(self, event, payload, binding, db)
                return lease, binding, command
            raise DataflowError('FENCED', 'Worker business journal command requires its original assigned work')
        current = (binding['work_id'], binding['assignment_epoch'])
        if event.kind == 'check_grant' and ('purpose' in payload or 'restore_index' in payload):
            raise DataflowError('FENCED', 'Business work cannot reuse a physical restore loading purpose')
        source = (event.work_id, event.assignment_epoch)
        operator_control = event.kind == 'operator_checkpoint'
        if operator_control:
            from demiflow.execution.contracts.operator_checkpoint_control import decode_operator_checkpoint_request
            command = decode_operator_checkpoint_request(payload, bounds=self._bounds, identity=vars(event))
            if (self._operator_checkpoints is None
                    or command.request['candidate']['unit']['action_id'] != self._action.action_id
                    or command.request['candidate']['unit']['occurrence_id'] not in
                        self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ())):
                raise DataflowError('FENCED', 'Operator checkpoint has no original action/occurrence binding')
        purpose = payload
        if event.kind == 'artifact_read':
            from ..contracts.artifact_read import decode_artifact_read
            read = decode_artifact_read(payload, bounds=self._bounds, identity=vars(event))
            purpose = read['purpose']
            scope = read['kernel_scope']
            if scope is not None and (scope['action_id'] != self._action.action_id
                    or scope['occurrence_id'] not in self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ())):
                raise DataflowError('FENCED', 'Storage observation belongs to another original operator')
        operator_capture = event.kind in ('artifact', 'artifact_read') and purpose.get('operator_candidate_id') is not None
        capture = event.kind in ('artifact', 'artifact_read') and (purpose.get('checkpoint_id') is not None or operator_capture)
        if capture:
            if event.kind == 'artifact':
                command = _artifact_command(payload, work_wire=True)
                cleanup_capture = command.kind not in {'begin_staging', 'grow_staging'}
            else:
                cleanup_capture = True
            original_binding = (event.allocation_id, event.boot_id, event.work_id,
                                event.assignment_epoch, binding['revision'])
            if operator_capture:
                from .operator_storage import authority
                authority(self._journal, db, self._fence, original_binding,
                    dict(action_id=self._action.action_id, operator_candidate_id=purpose['operator_candidate_id'],
                         bounds=self._bounds), cleanup=cleanup_capture)
            else:
                self._journal.checkpoint_capture_in_transaction(db, self._fence,
                    action_id=self._action.action_id, checkpoint_id=purpose['checkpoint_id'],
                    checkpoint_capture_id=purpose['checkpoint_capture_id'], binding=original_binding,
                    allocation_scope_id=purpose['allocation_scope_id'], bounds=self._bounds,
                    cleanup=cleanup_capture)
        if not binding['business_enabled'] or source != current:
            if capture:
                pass  # Only the original capture's staging operations and observations.
            elif operator_control and payload['phase'] in {'saved', 'confirm'} and source == current:
                pass  # Same work may finish its already registered asynchronous save.
            elif event.kind == 'request_share_return':
                if payload.get('child_intent_id') is None:
                    self._worker_request_scope(event)
                else:
                    from .child_process_authority import request_binding
                    request_binding(self, event, payload['child_intent_id'], cleanup=True)
            elif event.kind == 'child_process_retired':
                from .child_process_facts import read_member
                with self._journal._execution_read(self._fence) as original:
                    read_member(original, event, payload['intent_id'], self._bounds)
            elif execution_cleanup and event.kind == 'execution_share_return':
                # 03's synchronous callback asks 07 to match the ORIGINAL held
                # grant and work before retiring it, under this same lock.
                # This exception cannot admit requests or change current work.
                pass
            elif not cleanup or source != current:
                raise DataflowError('FENCED', 'Journal command differs from the authorized logical work')
        if event.controller_epoch != self._action.context.attempt or event.payload is None:
            raise DataflowError('FENCED', 'Worker journal RPC has no original owner epoch or inline payload')
        if event.kind not in REQUEST_SHARE_EVENTS | EXECUTION_SHARE_EVENTS:
            try:
                identifier(payload.get('operation_id'))
            except RecoveryContractError:
                raise DataflowError('INVALID_CONTRACT', 'Worker journal RPC requires its inner operation ID') from None
        from demiflow.execution.contracts.dataflow_codec import worker_rpc_id

        expected = worker_rpc_id(run_id=event.run_id, action_id=self._action.action_id,
            attempt=event.attempt, fence=event.fence, allocation_id=event.allocation_id, boot_id=event.boot_id,
            work_id=event.work_id, assignment_epoch=event.assignment_epoch, kind=event.kind, payload=payload)
        if event.operation_id != expected:
            raise DataflowError('FENCED', 'Worker journal RPC identity differs from its work or payload')
        return lease, binding, command

    def dispatch_execution_control(self, event, *, dispatch):
        """Authenticate one execution RPC and call 03's narrow 07 handler.

        Work authorization and the short quota mutation share the original
        authority lock. This service keeps no execution counters, grant cache,
        persistent quota table or background execution queue. A late return
        still needs the original physical authority and 07's exact grant work.
        """
        from demiflow.execution.contracts.dataflow import thaw_record_value
        from demiflow.execution.contracts.execution_shares import (
            WorkerBinding, decode_execution_share_payload, encode_execution_share_reply,
        )
        from demiflow.execution.contracts.dataflow_failures import failure_payload

        try:
            if event.kind not in EXECUTION_SHARE_EVENTS:
                raise DataflowError('INVALID_CONTRACT', 'Not an execution control command')
            _lease_matches(self._action, event)
            _payload_bytes(event, self._bounds)
            payload = thaw_record_value(event.payload) if event.payload is not None else {}
            if set(payload) != {'occurrence_id', 'command'}:
                raise DataflowError('INVALID_CONTRACT', 'Execution control requires its closed work payload')
            command = decode_execution_share_payload(event.kind, payload['command'], bounds=self._bounds)
            occurrence = payload['occurrence_id']
            with self._lock:
                if self._closed:
                    raise DataflowError('FENCED', 'Journal authority is closed')
                lease, original = self._authorize_worker_rpc(event, payload, execution_cleanup=True)
                members = tuple(sorted(self._worker_occurrences[(lease.allocation_id, lease.boot_id)]))
                if (event.kind == 'execution_share_return' and occurrence is not None
                        or event.kind != 'execution_share_return' and occurrence not in members):
                    raise DataflowError('FENCED', 'Execution command has no original sealed occurrence')
                binding = WorkerBinding(run_id=self._action.context.ref.run_id,
                    attempt=self._action.context.attempt, fence=self._fence,
                    action_id=self._action.action_id, allocation_id=lease.allocation_id,
                    boot_id=lease.boot_id, work_id=event.work_id,
                    assignment_epoch=event.assignment_epoch, occurrences=members)
                result = dispatch(binding, occurrence, command)
                if event.kind != 'execution_share_request' and result is not None:
                    raise DataflowError('INVALID_CONTRACT', 'Execution cleanup requires an empty acknowledgement')
                value = encode_execution_share_reply(result, bounds=self._bounds) if result is not None else None
            return ControlReply(operation_id=event.operation_id, status='ok', payload=value,
                                payload_ref=None, error_code=None)
        except Exception as error:
            return ControlReply(operation_id=event.operation_id, status='error', payload=failure_payload(error),
                                payload_ref=None, error_code=getattr(error, 'code', 'UNKNOWN_EFFECT'))

    def dispatch(self, event: WorkerEvent) -> ControlReply:
        if event.kind in EXECUTION_SHARE_EVENTS:
            raise DataflowError('INVALID_CONTRACT', 'Execution shares require the original scheduler control route')
        if self._closed and not self._closing_cleanup(event):
            raise DataflowError('FENCED', 'Journal service is closed')
        _lease_matches(self._action, event)
        _payload_bytes(event, self._bounds)
        if event.kind not in JOURNAL_EVENT_KINDS:
            raise DataflowError("INVALID_CONTRACT", "event kind is not a journal command")
        with self._lock:
            if self._closed and not self._closing_cleanup(event):
                raise DataflowError('FENCED', 'Journal service is closed')
            self._admitted = True
        from demiflow.execution.contracts.dataflow import thaw_record_value
        payload = thaw_record_value(event.payload) if event.payload is not None else {}
        previous_dispatch = getattr(self._control_local, 'authorized_dispatch', None)
        try:
            lease, authorization, decoded = self._authorize_worker_rpc(event, payload, for_dispatch=True)
            self._control_local.authorized_dispatch = (event, lease)
            inner_id = event.operation_id if event.work_id is None else payload.get('operation_id')
            if event.kind in REQUEST_SHARE_EVENTS:
                value = self._dispatch_worker_request_share(event, payload)
            elif event.kind in {'child_process_intent', 'child_process_birth', 'bind_child_request_scope', 'child_process_retired'}:
                extra = {key: payload[key] for key in ('occurrence_id', 'birth', 'exit_proof') if key in payload}
                value = getattr(self, event.kind)(event, intent_id=payload['intent_id'], **extra)
            elif event.kind == "effect":
                reply = self.effect(_effect_command(payload), lease=None)
                value = {"operation_id": reply.operation_id, "status": reply.status,
                         "result_ref": _ref_to_json(reply.result_ref), "receipt_ref": _ref_to_json(reply.receipt_ref)}
            elif event.kind == "reserve":
                self.reserve(inner_id, payload.get("amounts", {}), lease=None)
                value = {"operation_id": inner_id}
            elif event.kind == "artifact":
                binding = (event.allocation_id, event.boot_id, event.work_id, event.assignment_epoch,
                           authorization['revision'])
                command = decoded if decoded is not None else _artifact_command(
                    payload, work_wire=event.work_id is not None)
                reply = self.artifact(command, lease=lease, binding=binding)
                value = {"operation_id": reply.operation_id, "present": reply.present, "charged_bytes": reply.charged_bytes}
            elif event.kind == 'operator_checkpoint':
                value = self._operator_checkpoints.dispatch(decoded, workspace=self.driver_operation_workspace)
            elif event.kind == 'artifact_read':
                from .storage_reads import observe
                binding = (event.allocation_id, event.boot_id, event.work_id,
                           event.assignment_epoch, authorization['revision'])
                value = observe(self._action, payload, binding=binding, bounds=self._bounds)
            elif event.kind == "native_request":
                command = _native_command(payload)
                if command.operation_id != inner_id:
                    raise DataflowError('INVALID_CONTRACT', 'Native command operation_id differs from its event')
                if command.node_id not in self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ()):
                    raise DataflowError('FENCED', 'Worker does not own the native request occurrence')
                if command.operation == 'reserve':
                    reply = self._native_reserve_reply(event, command, lease=lease)
                elif (command.operation in {'resource_budget', 'batch_membership', 'write'}
                      or command.operation == 'reserve_http_retry' and command.reservation is not None):
                    reply = self.native_request(command, lease=lease, event=event)
                else:
                    reply = self.native_request(command, lease=lease)
                from demiflow.execution.contracts.dataflow import thaw_json
                value = {"operation_id": reply.operation_id, "value": thaw_json(reply.value), "value_ref": _ref_to_json(reply.value_ref)}
            elif event.kind == "read_action":
                value = self._read_action(payload.get("action_id"))
            elif event.kind == "restrict_recovery":
                if payload.get('occurrence_id') not in self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ()):
                    raise DataflowError('FENCED', 'Worker does not own the recovery restriction occurrence')
                value = self._restrict_recovery(payload.get("occurrence_id"))
            elif event.kind == "check_grant":
                self._check_grant()
                value = {"operation_id": inner_id}
            else:
                raise DataflowError('INVALID_CONTRACT', 'Journal command has no current fixed handler')
        except DataflowError as exc:
            return self._failure_reply(event, exc)
        finally:
            self._control_local.authorized_dispatch = previous_dispatch
        return ControlReply(operation_id=event.operation_id, status="ok", payload=value,
                            payload_ref=None, error_code=None)

    def _native_reserve_reply(self, event, command, *, lease):
        """Repeat a successful reserve RPC in this driver epoch, without a new lease.

        Do not cache lookups (their None result can become stale), failed calls,
        or HTTP-retry commands (each native HTTP attempt has distinct rules).
        The canonical wire digest binds the retained reply to the original
        worker, boot, attempt, fence and payload, not only a reusable RPC id.
        """
        import hashlib
        from demiflow.execution.contracts.dataflow_codec import encode_wire
        signature = hashlib.sha256(encode_wire(event, type_name='WorkerEvent', bounds=self._bounds)).hexdigest()
        with self._native_reserve_lock:
            if self._closed:
                raise DataflowError('FENCED', 'Journal service is closed')
            self._check_grant()
            current = self._leases.get(event.allocation_id)
            if current is None or current.boot_id != event.boot_id or current.expires_at_ms <= _now_ms():
                raise DataflowError('FENCED', 'Native reserve has no live worker authority')
            prior = self._native_reserve_replies.get(event.operation_id)
            if prior is not None:
                original, reply = prior
                if original != signature:
                    raise DataflowError('INVALID_CONTRACT', 'Operation id reused for a different native reserve')
                self._native_reserve_replies.move_to_end(event.operation_id)
                return reply
            reply = (self.native_request(command, lease=lease, event=event) if command.reservation is not None
                     else self.native_request(command, lease=lease))
            if not self._closed:
                self._native_reserve_replies[event.operation_id] = (signature, reply)
                self._native_reserve_owners[event.operation_id] = (event.allocation_id, event.boot_id)
                while len(self._native_reserve_replies) > self._bounds.max_pending_events:
                    evicted, _ = self._native_reserve_replies.popitem(last=False)
                    self._native_reserve_owners.pop(evicted, None)
            else:
                self._native_reserve_replies.clear()
                self._native_reserve_owners.clear()
            return reply

    # -- effect state machine (H003) ----------------------------------------
    def effect(self, command: EffectCommand, *, lease: "WorkerLease | None") -> EffectReply:
        if command.kind not in _EFFECT_KINDS:
            raise DataflowError("INVALID_CONTRACT", "unknown effect kind")
        identifier(command.operation_id)
        identifier(command.effect_id)
        identifier(command.actor_id)
        identifier(command.request_digest)
        legacy = self._action.context.directory / ".dataflow-effects" / (command.effect_id + ".json")
        if legacy.exists():
            raise DataflowError("INCOMPATIBLE_HISTORY", "Legacy file effect requires explicit reconciliation; replay is forbidden")
        ceilings = self._budget_ceilings(command.budget)
        if command.kind == "confirm" and (command.payload_ref is None or not self._store.inspect(command.payload_ref)):
            raise DataflowError("CORRUPT_ARTIFACT", "Effect result is not durably readable")
        record = self._journal.transition_effect(self._fence, self._action.action_id, command, ceilings=ceilings)
        return EffectReply(operation_id=command.operation_id, status=record['state'],
                           result_ref=_ref_from_json(record.get('result_ref')),
                           receipt_ref=_ref_from_json(record.get('receipt_ref')))

    def _budget_ceilings(self, names):
        from demiflow.execution.storage.objects import ARTIFACT_STAGING_BUDGET
        declared = {ARTIFACT_STAGING_BUDGET: self._bounds.max_spill_bytes,
                    'requests': self._action.context.limits['max_requests'],
                    'output_rows': self._bounds.max_output_rows}
        unknown = set(names) - declared.keys()
        if unknown:
            raise DataflowError('INVALID_CONTRACT', 'Undeclared budget components: ' + ','.join(sorted(unknown)))
        return {name: declared[name] for name in names}

    # -- budget admission (H004) --------------------------------------------
    def reserve(self, operation_id: str, amounts: Mapping[str, int], *, lease: "WorkerLease | None") -> None:
        identifier(operation_id)
        if not isinstance(amounts, Mapping) or not 1 <= len(amounts) <= 4:
            raise DataflowError("INVALID_CONTRACT", "bounded budget component set required")
        charges = {}
        ceilings = self._budget_ceilings(amounts)
        for name, amount in amounts.items():
            identifier(name)
            if type(amount) is not int or amount <= 0:
                raise DataflowError("INVALID_CONTRACT", "budget amount must be a positive int")
            charges[name] = (amount, ceilings[name])
        self._journal.reserve_budgets(self._fence, operation_id, charges)

    # -- artifact (H036) ----------------------------------------------------
    def artifact(self, command: ArtifactCommand, *, lease: "WorkerLease | None", binding=None) -> ArtifactReply:
        if lease is not None and (binding is None or binding[:2] != (lease.allocation_id, lease.boot_id)):
            raise DataflowError('FENCED', 'Artifact command lacks its original worker binding')
        return apply_artifact_command(self._action, command, bounds=self._bounds, binding=binding)

    def stop_model_admission(self, reason):
        # This gate belongs to the original driver reserve authority. A reserve
        # already past the gate may finish; no worker claim grants admission.
        if self._model_admission_stop is None:
            self._model_admission_stop = reason

    def _check_model_admission(self):
        reason = self._model_admission_stop
        if reason is not None:
            from demiflow.execution.contracts.control_errors import cooperative_stop_error
            cooperative = cooperative_stop_error(reason)
            if cooperative is not None:
                raise cooperative
            raise DataflowError('CANCELLED', 'model request admission is closed')

    # -- native model journal (H069) ----------------------------------------
    def native_request(self, command: NativeJournalCommand, *, lease: "WorkerLease | None",
                       event: WorkerEvent | None = None) -> NativeJournalReply:
        if command.operation not in NATIVE_JOURNAL_OPERATIONS:
            raise DataflowError("INVALID_CONTRACT", "unknown native journal operation")
        identifier(command.operation_id)
        identifier(command.action_id)
        identifier(command.node_id)
        if command.action_id != self._action.action_id:
            raise DataflowError("FENCED", "native command belongs to another action")
        if command.operation == 'external_content_binding':
            return self._external_content_binding(command, lease=lease)
        if command.reservation is not None:
            from demiflow.execution.journal.request_budget import reserve
            return reserve(self, command, event=event, lease=lease)
        if command.operation == 'resource_budget':
            if event is None:
                raise DataflowError('FENCED', 'Resource budget requires an authenticated worker event')
            _lease_matches(self._action, event)
            from demiflow.execution.contracts.dataflow import thaw_record_value

            payload = thaw_record_value(event.payload) if event.payload is not None else {}
            if (event.kind != 'native_request' or _native_command(payload) != command
                    or (event.work_id is None and event.operation_id != command.operation_id)):
                raise DataflowError('FENCED', 'Resource budget differs from the original authenticated command')
            with self._lock:
                authorized, binding = self._authorize_worker_rpc(event, payload)
                authority = self._resource_budget
                if (authority is None or self._closed or lease is None
                        or event.scope_id != authority.scope_id
                        or event.plan_revision != authority.plan_revision
                        or event.controller_epoch != self._action.context.attempt
                        or (event.allocation_id, event.boot_id) != (lease.allocation_id, lease.boot_id)
                        or replace(authorized, expires_at_ms=lease.expires_at_ms) != lease
                        or command.node_id not in self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ())):
                    raise DataflowError('FENCED', 'Resource budget requires a current sealed whole worker sender')
                partition = binding.get('partition_id')
                if event.work_id is None and len(authorized.partition_ids) == 1:
                    partition, = authorized.partition_ids
                if partition is None:
                    raise DataflowError('FENCED', 'Resource budget has no authenticated work partition')
                if command.options['step'] in {'open', 'start', 'extend'}:
                    self._check_model_admission()
                result = authority.apply(command, authorized, partition_id=partition,
                    work_id=event.work_id, assignment_epoch=event.assignment_epoch)
            return NativeJournalReply(operation_id=command.operation_id, value=result, value_ref=None)
        if command.operation in {'reserve', 'reserve_http_retry'}:
            self._check_model_admission()
        if command.operation == 'optional_document':
            bindings = getattr(self, '_operator_bindings', None)
            if bindings is None or getattr(self._control_local, 'authorized_dispatch', None) is None:
                raise DataflowError('FENCED', 'Optional documents require the original bound worker dispatch')
            return bindings.handle(command, None, None)
        request = self._native_request(command)
        if command.operation in {'batch_membership', 'write'}:
            import hashlib
            raw = json.dumps(request, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
            if hashlib.sha256(raw).hexdigest() != command.request_key:
                raise DataflowError("INVALID_CONTRACT", "native request_key does not match the request")
            partition = None
            if event is not None and event.work_id is not None:
                _lease_matches(self._action, event)
                from demiflow.execution.contracts.dataflow import thaw_record_value

                payload = thaw_record_value(event.payload) if event.payload is not None else {}
                if event.kind != 'native_request' or _native_command(payload) != command:
                    raise DataflowError('FENCED', 'Native command differs from its original worker event')
                with self._lock:
                    lease, binding = self._authorize_worker_rpc(event, payload)
                    partition = binding.get('partition_id')
                    if partition not in lease.partition_ids:
                        raise DataflowError('FENCED', 'Native operation has no authenticated work partition')
            if command.operation == 'batch_membership':
                return batch_membership_request(self, command, request, partition_id=partition,
                    work_id=event.work_id if event is not None else None)
            if self._graph_write is None:
                raise DataflowError('FENCED', 'Action declares no graph writer')
            return self._graph_write.request(command, request, lease=lease, partition_id=partition,
                work_id=event.work_id if event is not None else None)
        bindings = getattr(self, '_operator_bindings', None)
        if bindings is None:
            raise DataflowError('FENCED', 'Action has no bound operator command handler')
        value = self.read_control_json(command.value_ref) if command.value_ref is not None else None
        return bindings.handle(command, request, value)

    def _native_request(self, command: NativeJournalCommand):
        if command.request_ref is None:
            raise DataflowError('INVALID_CONTRACT', 'native command needs a request ref')
        return self.read_control_json(command.request_ref)

    def _external_content_binding(self, command, *, lease):
        from demiflow.execution.contracts.dataflow import thaw_json, thaw_record_value
        from .artifact_domains import worker_external_binding
        current = getattr(self._control_local, 'authorized_dispatch', None)
        if current is None or current[1] != lease or lease is None:
            raise DataflowError('FENCED', 'External binding requires its original authenticated worker dispatch')
        event, _ = current
        options = thaw_json(command.options)
        if (type(options) is not dict or set(options) != {'provider', 'store_identity'}
                or any(value is not None for value in (command.request_ref, command.value_ref, command.reservation))
                or command.request_key != identity(['external-content-binding-query-v1',
                                                    options['provider'], options['store_identity']])
                or command.operation_id != identity(['external-content-binding-query-v1',
                    command.action_id, command.node_id, command.request_key])):
            raise DataflowError('INVALID_CONTRACT', 'External binding query changed its closed original identity')
        payload = thaw_record_value(event.payload) if event.payload is not None else {}
        with self._lock:
            authorized, binding = self._authorize_worker_rpc(event, payload)
            if (event.work_id is None or event.assignment_epoch is None or binding['work_id'] != event.work_id
                    or authorized != lease or event.kind != 'native_request' or _native_command(payload) != command
                    or command.node_id not in self._worker_occurrences.get((lease.allocation_id, lease.boot_id), ())):
                raise DataflowError('FENCED', 'External binding query lacks its current original work and occurrence')
        value = worker_external_binding(self._journal, action_id=command.action_id,
            occurrence_id=command.node_id, host_id=lease.host_id, provider=options['provider'],
            store_identity=options['store_identity'], bounds=self._bounds,
            memory_admission=self.control_memory_port())
        return NativeJournalReply(command.operation_id, thaw_json(value), None)

    def _read_action(self, action_id):
        identifier(action_id)
        if action_id != self._action.action_id:
            raise DataflowError("FENCED", "read_action is scoped to the bound action")
        with self._journal._connection() as db:
            present = db.execute('SELECT 1 FROM runtime_actions WHERE action_id=?', (action_id,)).fetchone()
        if present is None:
            raise DataflowError("UNKNOWN_EFFECT", "action declaration is unavailable")
        # Workers already load their sealed program/graph through authenticated
        # artifacts. This control read supplies only the action identity and
        # admitted run limits. Repeating the recursive business declaration in
        # every reply both wastes the control window and adds an envelope level
        # to a declaration that may already use its full structural budget.
        # The original declaration remains unchanged in the driver's journal.
        return {"action_id": action_id, "limits": dict(self._action.context.limits)}

    def _restrict_recovery(self, occurrence_id):
        identifier(occurrence_id)
        policy = self._recovery_policy
        if policy is None:
            raise DataflowError('INVALID_CONTRACT', 'sealed recovery policy is not bound')
        if policy.required_recovery != 'attempt_only':
            from demiflow.execution.contracts.recovery_contract import RecoveryContractError
            raise RecoveryContractError('Actor needs snapshot_state/restore_state: '
                'required_recovery=' + policy.required_recovery + ' forbids attempt_only state')
        # The worker can only tighten the bound action's recovery guarantee.
        # Persist before business calls, including crashes before the first cut.
        fact = {'schema': 'demiflow.state_recovery_restriction.v1',
                'recovery': 'attempt_only',
                'reason': 'Actor runtime resources require snapshot_state/restore_state for resume'}
        self._journal.bind_source(self._fence,
            self._action.action_id + '-state-recovery-restriction', fact)
        return {'occurrence_id': occurrence_id, 'recovery': 'attempt_only'}

    def _check_grant(self, *, db=None):
        from contextlib import nullcontext
        # Default callers still open their own read; capture admission borrows
        # only the same journal's already-open coherent read transaction.
        with self._journal._connection() if db is None else nullcontext(db) as db:
            if not db.execute('SELECT 1 FROM runtime_identity').fetchone():
                raise DataflowError("FENCED", "no current owner")
            row = db.execute('SELECT attempt,fence FROM runtime_owner').fetchone()
        if row is None or row != (self._action.context.attempt, self._fence):
            raise DataflowError("FENCED", "worker grant is not the current owner")


def bind_batch_contracts(service, graph, physical):
    declared = {}
    for node in graph.nodes:
        config = node.kernel.configuration
        if node.kernel.kind not in KINDS and config.get('completion_barrier') != 'ordered_fixed_write':
            continue
        batches = [config[key] for key in ('batch_size', 'max_batch', 'default_batch_size')
                   if config.get(key) is not None]
        if (not batches or any(type(value) is not int or not 1 <= value < 2**63 for value in batches)
                or len(set(batches)) != 1):
            raise DataflowError('INVALID_CONTRACT', 'Batch membership requires one sealed positive batch bound')
        partitions = tuple(dict.fromkeys(partition for stage in physical.stages
            if node.occurrence_id in stage.occurrences for partition in stage.partitions))
        if not partitions:
            raise DataflowError('INVALID_CONTRACT', 'Batch membership has no sealed physical partitions')
        declared[node.occurrence_id] = {'max_batch': batches[0], 'partitions': partitions}
    service._batch_nodes = declared

def batch_membership_request(service, command, record, *, partition_id=None, work_id=None):
    from demiflow.execution.contracts.dataflow_kinds import (
        validate_native_batch_membership, native_batch_key, native_batch_operation_id,
        NATIVE_BATCH_LEGACY_SCHEMA, NATIVE_BATCH_SCHEMA,
    )
    from demiflow.execution.contracts.dataflow import thaw_json
    declared = getattr(service, '_batch_nodes', {}).get(command.node_id)
    options = thaw_json(command.options)
    replay = set(options) == {'write_selection_replay'} and options['write_selection_replay'] is True
    if (declared is None or command.action_id != service._action.action_id or command.options and not replay
            or command.reservation is not None or command.value_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Batch membership differs from its sealed native owner')
    legacy = record.get('schema') == NATIVE_BATCH_LEGACY_SCHEMA
    value = thaw_json(validate_native_batch_membership(record, bounds=service._bounds,
        max_members=declared['max_batch'], allow_legacy=legacy and record.get('members') is None))
    if (value['partition'] not in declared['partitions']
            or value['ordinal'] >= service._action.context.limits['max_commits']):
        raise DataflowError('INVALID_CONTRACT', 'Batch membership exceeds its original partition/ordinal bound')
    if partition_id is not None and value['partition'] != partition_id:
        raise DataflowError('FENCED', 'Batch membership differs from its authenticated work partition')
    members = value['members']
    if replay and (members is None or legacy or service._graph_write is None):
        raise DataflowError('INVALID_CONTRACT', 'Write replay requires its original bound batch')
    if legacy:
        operation = identity([NATIVE_BATCH_LEGACY_SCHEMA, command.action_id, command.node_id,
                              value['partition'], value['ordinal'], 'read'])
        key = identity([NATIVE_BATCH_LEGACY_SCHEMA, command.action_id, command.node_id,
                        value['partition'], value['ordinal']])
    else:
        if work_id is None or partition_id is None or value['work_id'] != work_id:
            raise DataflowError('FENCED', 'Batch membership needs its original authenticated stable work')
        coordinates = dict(action_id=command.action_id, node_id=command.node_id, work_id=work_id,
                           partition=partition_id, ordinal=value['ordinal'])
        operation = native_batch_operation_id(**coordinates, operation='read' if members is None else 'bind')
        key = native_batch_key(**coordinates)
    if operation != command.operation_id:
        raise DataflowError('INVALID_CONTRACT', 'Batch membership operation identity differs')
    journal = service._journal
    existing = journal.source_binding(key, memory_admission=service.control_memory_port())
    if members is None:
        if existing is not None:
            expected = dict(schema=value['schema'], action=command.action_id, node=command.node_id,
                            **{name: item for name, item in value.items() if name != 'schema'})
            expected['members'] = existing.get('members')
            if existing != expected:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Original batch read has another scope')
            if legacy:
                # The original v1 durable ledger admitted arbitrary identifier
                # record IDs. Preserve that exact read grammar; no v1 bind or
                # continuation is admitted through this historical projection.
                old_members=existing['members']
                if type(old_members) is not list or not 1<=len(old_members)<=declared['max_batch']:
                    raise DataflowError('INCOMPATIBLE_HISTORY','Original legacy batch count is invalid')
                for item in old_members:
                    if type(item) is not list or len(item)!=2:
                        raise DataflowError('INCOMPATIBLE_HISTORY','Original legacy member lacks its payload identity')
                    identifier(item[0]);identifier(item[1])
                    if len(item[1])!=64:
                        raise DataflowError('INCOMPATIBLE_HISTORY','Original legacy payload identity is invalid')
            else:
                validate_native_batch_membership({name: existing[name] for name in value},
                    bounds=service._bounds, max_members=declared['max_batch'])
        return NativeJournalReply(command.operation_id, existing['members'] if existing else None, None)
    fact = dict(action=command.action_id, node=command.node_id, **value)
    raw = document(fact, service._bounds.max_control_bytes).decode()
    #12 checks the selected owner before15 mutates even the membership fact.
    # The returned reference cannot leave this call until the exact binding
    # below has succeeded in the original transaction.
    reference = (service._graph_write.batch_selection_replay(command.node_id, value)
                 if replay else None)
    limits = service._action.context.limits
    with journal.execution_guard(service._fence) as db:
        old = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (key,)).fetchone()
        if old is not None and old[0] != raw:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Native batch changed original record membership or payload')
        journal.reserve_budgets_in_transaction(db, key, {
            'native_batch_count': (1, limits['max_commits']),
            'native_batch_records': (len(members), limits['max_output_rows'] * service._bounds.max_nodes),
            'native_batch_metadata': (len(raw.encode()), limits['max_control_bytes'])})
        db.execute('INSERT OR IGNORE INTO runtime_sources(action_id,document) VALUES (?,?)', (key, raw))
    if replay:
        from dataclasses import asdict
        return NativeJournalReply(command.operation_id,
            {'members': members, 'write_selection': asdict(reference) if reference is not None else None}, None)
    return NativeJournalReply(command.operation_id, members, None)


_PRIVATE_STORAGE_PREFIX = 'private-sqlite-'
_PRIVATE_STORAGE_MINIMUM = 4 * 1024**2

def bind_private_storage(service, declarations):
    """Reserve the sealed neutral history paths before worker launch."""
    if not declarations:
        return
    paths = sorted({resolve_local_artifact(item.path) for item in declarations})
    ceiling = service._bounds.max_spill_bytes
    from .request_history import MAX_DISK_BYTES
    journal = service._journal
    # The original reservation table is the authority for both existing path
    # caps and aggregate usage. Selection + reservation is one original fence
    # transaction, so concurrent prepares cannot over-assign the private half.
    with journal.execution_guard(service._fence) as db:
        used = db.execute("SELECT coalesce(sum(amount),0) FROM runtime_reservations "
                          "WHERE name='artifact_staging_bytes' AND reservation_id LIKE ?", (_PRIVATE_STORAGE_PREFIX+'%',)).fetchone()[0]
        caps, fresh, leases = {}, [], {}
        for path in paths:
            reservation = _PRIVATE_STORAGE_PREFIX + identity(str(path))
            row = db.execute("SELECT amount FROM runtime_reservations WHERE name='artifact_staging_bytes' "
                             'AND reservation_id=?', (reservation,)).fetchone()
            if row is None:
                fresh.append(path)
            else:
                caps[path] = row[0]
        if fresh:
            capacity = min(MAX_DISK_BYTES, (ceiling // 2 - used) // len(fresh))
            if capacity < _PRIVATE_STORAGE_MINIMUM:
                raise DataflowError('BUDGET_EXCEEDED', 'Private SQLite paths exceed their shared 4 MiB per-path minimum')
            caps.update((path, capacity) for path in fresh)
        for path, capacity in caps.items():
            if not _PRIVATE_STORAGE_MINIMUM <= capacity <= min(MAX_DISK_BYTES, ceiling // 2):
                raise RecoveryContractError('Original private SQLite storage capacity is incompatible')
            leases[path] = _lease_history(path, capacity)
            _existing_size(path, capacity)
            journal.reserve_budgets_in_transaction(db, _PRIVATE_STORAGE_PREFIX + identity(str(path)),
                {'artifact_staging_bytes': (capacity, ceiling)})
    fact = {'schema': 'demiflow.private_model_storage.v1', 'paths': [
        {'path': str(path), 'max_disk_bytes': caps[path], 'classic_lease_files': {
            **leases[path], 'max_new_files': service._action.context.limits['max_requests'],
            'filesystem_metadata_byte_hard_limit': False}} for path in paths]}
    journal.bind_source(service._fence, service._action.action_id+'-private-model-storage', fact)
    service._private_storage_caps = {str(path): capacity for path, capacity in caps.items()}

def private_storage(service, declared_path):
    """Resolve only an already sealed path; no worker path is accepted."""
    path = resolve_local_artifact(declared_path)
    capacity = getattr(service, '_private_storage_caps', {}).get(str(path))
    if capacity is None:
        raise DataflowError('INVALID_CONTRACT', 'Private SQLite has no original storage reservation')
    _existing_size(path, capacity)
    return path, capacity
