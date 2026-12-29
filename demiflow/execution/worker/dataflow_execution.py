"""Unified v3 worker executor (lane B, contract C07).

One DataflowWorkerExecutor serves both Local and Ray Core hosts. It owns the
assignment, kernel/reader/channel tables, a bounded local cut/buffer view, a
finite inflight ledger and the services/mailbox ports. Control and business
threads are separated: the control methods (receive/accept_receipt/cancel)
only touch lock-protected bounded state and never run user code, while step()
runs kernels on the business thread owned by the host. The executor never holds
a driver HostEndpoint or RunJournal and never commits a snapshot.

Upstream lane symbols are imported lazily at call time against their frozen
signatures; no ImportError fallback or stub is provided.
"""
from __future__ import annotations
from demiflow.execution.contracts.dataflow import stage_resident_bytes, stage_work_buffer_bytes

from contextlib import contextmanager
from contextvars import copy_context
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, RunRef
from demiflow.execution.pipeline.run_context import source_run_scope

import hashlib
import json
import shutil
import tempfile
import threading
import time
from collections import deque
from itertools import islice

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from demiflow.execution.contracts.dataflow import Bounds, CutContribution, CutRequest, ExchangeSpec, KernelSpec, LoadedProgram, Record, RuntimeServices, SourceCursor, SourcePoll, WorkerAssignment, WorkerControlMailbox, WorkerEvent, WorkerStep

_STATES = ("constructed", "loaded", "restored", "starting", "started", "draining", "cancelled", "closed")
_EVENT_SCHEMA = "demiflow.dataflow_event.v3"
_MAX_LOCAL_EVENTS = 4096


class _KernelServices:
    """Borrow the original ports/data with a kernel's stop check and physical grant.

    Do not rebuild RuntimeServices: its validation copies constants/program
    mappings, whereas this invocation-local view adds only two references.
    """
    __slots__ = ('_original', 'check_stop', 'bounds', 'measured_workspace', 'sealed_bounds', 'native_workspace')

    def __init__(self, original, check_stop, bounds=None, *, native_workspace=None):
        self._original, self.check_stop = original, check_stop
        self.bounds = original.bounds if bounds is None else bounds
        self.measured_workspace = bounds is not None
        # The action's sealed bounds; a measured view narrows only max_resident_bytes.
        self.sealed_bounds = getattr(original, 'sealed_bounds', original.bounds)
        self.native_workspace = (getattr(original, 'native_workspace', None)
                                 if native_workspace is None else native_workspace)

    def __getattr__(self, name):
        return getattr(self._original, name)


def _dataflow_error(code, message, *, retryable=False, context=None):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    return DataflowError(code, message, retryable=retryable, context=context or {})


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _operation_id(*parts):
    return hashlib.sha256(_canonical(list(parts)).encode("utf-8")).hexdigest()


class DataflowWorkerExecutor:
    """Hold one physical Worker and execute one authorized logical work at a time."""

    def __init__(self, *, services: "RuntimeServices", mailbox: "WorkerControlMailbox") -> None:
        from demiflow.execution.kernels.operator import OperatorInstancePool

        if services is None or mailbox is None:
            raise _dataflow_error("INVALID_CONTRACT", "services and mailbox are required")
        self._services = services
        self._instance_services = services
        self._instance_store = services.store
        self._assembling_runner = None
        self._instance_pool = OperatorInstancePool()
        self._process_owner = None
        self._execution_slots = None
        self._execution_ports = {}
        self._execution_dirty = threading.Event()
        self._transport_dirty = threading.Event()
        self._checkpoint_dirty = threading.Event()
        self._storage_dirty = threading.Event()
        self._storage_pause = None
        self._storage_last_resume = None
        self._checkpoint_command = None
        from .material_capture import MaterialCaptures
        self._material_captures = MaterialCaptures(self)
        self._checkpoint_saver_sets_required = False
        self._checkpoint_completion_waiter = None
        self._checkpoint_completed = None
        self._checkpoint_handle = None
        self._checkpoint_waiting = False
        self._checkpoint_generation = 0
        self._checkpoint_submitted_generation = 0
        self._checkpoint_memory_generation = 0
        self._checkpoint_submitted_memory = 0
        self._checkpoint_saved = False
        self._checkpoint_release_requested = None
        self._checkpoint_receipt_prefix = None
        self._checkpoint_released = None
        self._checkpoint_saver = None
        self._operator_checkpoint_work = None
        self._checkpoint_retained_bytes = 0
        self._checkpoint_pump_lock = threading.Lock()
        self._checkpoint_cleanup = False
        self._work_service_operation_lock = threading.Lock()
        self._service_stop = False
        self._peer = None
        self._transport = None
        self._transport_routes = {}
        self._wait_routes = False
        self._waiting_routes = None
        self._transport_inputs = {}
        self._terminal_transport = None
        self._driver_control_limits = None
        self._pool_close_failure = None
        self._mailbox = mailbox
        self.assignment: "WorkerAssignment | None" = None
        self._state = "constructed"
        self._kernels: dict = {}
        self._readers: dict = {}
        self._source_openings = {}
        self._business_owner = None
        self._channels = None
        self._input_specs: tuple = ()
        self._output_specs: tuple = ()
        self._kernel_specs: dict = {}
        self._node_specs: dict = {}
        self._snapshot_by_source: dict = {}
        self._programs: dict = {}
        self._graph = None
        self._physical = None
        self._sealed = None
        self._restore_contribution = None
        self._restored_boundary = None
        self._restored_source_frontier = None
        self._restored_checkpoint_deliveries = frozenset()
        self._restored_cursors: dict = {}
        self._restored_states: dict = {}
        self._operator_restore = None
        self._operator_restore_bytes = 0
        self._pending_cuts: deque = deque()
        self._snapshot_contributions: dict = {}
        self._receipts: dict = {}
        self._released_cuts: set = set()
        self._inflight: deque = deque()
        self._effect_refs: list = []
        self._prepared_sinks: dict = {}
        self._cancel_reason: str | None = None
        self._cancel_event = threading.Event()
        self._control_lock = threading.RLock()
        self._work_condition = threading.Condition(self._control_lock)
        from demiflow.execution.worker.frame_workspace import FrameWorkspace
        from demiflow.execution.contracts.dataflow import stage_resident_bytes, stage_work_buffer_bytes
        # No work capacity exists until the original sealed physical binding
        # has been verified. The fixed composition is installed during load.
        self._physical_composition = None
        self._frame_workspace = FrameWorkspace(0, self._wake_frame_workspace)
        self._business_active = False
        self._admit_open = False
        self._instance_activated = False
        self._closed = False
        self._closing = False
        self._physical_close_cancelled = None
        self._cache: Path | None = None
        self._owned_services_cache: Path | None = None
        self._event_sequence = 0
        self._work_binding = None
        self._work_start_thread = None
        self._pending_work_command = None
        self._work_restore_ref = None
        self._whole_input_registration = None
        self._highest_work_epoch = 0
        self._work_started_event = None
        self._work_source_splits = ()
        self._accepted_completion = None
        self._last_released = None
        self._last_released_work = None
        self._last_work_receipts = {}
        self._last_delivery_acks = {}
        self._final_transport_acks = ()
        self._final_progress = ()
        bounds = services.bounds
        self._max_pending = max(1, int(bounds.max_pending_events))
        self._max_inflight = max(1, int(bounds.max_pending_events))
        self._max_row_bytes = int(bounds.max_row_bytes)
        self._max_batch_bytes = int(bounds.max_batch_bytes)
        self._timeout_ms = int(bounds.timeout_ms)

    # ---- identity / event helpers (business or control thread) ----
    def _identity(self):
        assignment = self.assignment
        if assignment is None:
            raise _dataflow_error('FENCED', 'Worker identity requires its verified assignment')
        lease = assignment.lease
        from demiflow.execution.contracts.dataflow_codec import runtime_scope_id
        return {
            "run_id": assignment.run_id,
            "attempt": assignment.attempt,
            "fence": assignment.fence,
            "allocation_id": lease.allocation_id,
            "boot_id": lease.boot_id,
            "plan_revision": assignment.plan_revision,
            "scope_id": runtime_scope_id(assignment.plan_id, assignment.attempt),
            "controller_epoch": assignment.attempt,
        }

    def _next_operation_id(self, kind):
        with self._control_lock:
            if type(self._event_sequence) is not int or not 0 <= self._event_sequence < 2**63 - 1:
                raise _dataflow_error('BUDGET_EXCEEDED', 'Worker operation sequence exhausted its bounded range')
            self._event_sequence += 1
            sequence = self._event_sequence
        assignment = self.assignment
        return _operation_id(assignment.action_id, assignment.lease.allocation_id,
                             assignment.lease.boot_id, kind, sequence)

    def _event(self, kind, *, payload=None, payload_ref=None, operation_id=None, work_binding=None):
        from demiflow.execution.contracts import dataflow as df
        # A delayed saver/release event belongs to its captured original work.
        # Absence never means "whatever work is bound at send time".
        if work_binding is None:
            work, epoch = None, None
        elif type(work_binding) is tuple and len(work_binding) == 2:
            work, epoch = work_binding
        else:
            raise _dataflow_error('INVALID_CONTRACT', 'Event requires its original immutable work binding')
        physical = kind in {'ready', 'closed'}
        if work is None:
            from demiflow.execution.contracts.checkpoint_storage_control import STORAGE_CHECKPOINT_EVENTS
            # Storage pauses freeze a physical lease, including an idle
            # instance with no logical work. The paired-null binding is
            # explicit in that original command and its event contract.
            if epoch is not None or not (physical or kind == 'failure' or kind in STORAGE_CHECKPOINT_EVENTS):
                raise _dataflow_error('INVALID_CONTRACT', 'Business event lacks its original work binding')
        elif (physical or type(work) is not df.PartitionWork
                or type(epoch) is not int or not 0 < epoch < 2**63):
            raise _dataflow_error('INVALID_CONTRACT', 'Event has an invalid original work binding')
        ident = self._identity()
        chunk_event = (kind == 'chunk_ready' or work is not None and work.chunk is not None
                       and kind in {'work_finished', 'work_released'})
        inline_completion = kind == 'checkpoint_completed' and payload is not None and 'completion_digest' in payload
        return df.WorkerEvent(
            schema=("demiflow.dataflow_event.v8" if kind == 'checkpoint_captured' and 'input_boundary' in payload else
                    "demiflow.dataflow_event.v7" if kind == 'checkpoint_captured' else
                    "demiflow.dataflow_event.v6" if inline_completion else
                    "demiflow.dataflow_event.v5" if chunk_event else
                    "demiflow.dataflow_event.v4" if work is not None else _EVENT_SCHEMA), kind=kind,
            operation_id=operation_id or self._next_operation_id(kind),
            run_id=ident["run_id"], attempt=ident["attempt"], fence=ident["fence"],
            allocation_id=ident["allocation_id"], boot_id=ident["boot_id"],
            plan_revision=ident["plan_revision"], scope_id=ident["scope_id"],
            controller_epoch=ident["controller_epoch"],
            payload_ref=payload_ref, payload=payload,
            work_id=work.work_id if work is not None else None, assignment_epoch=epoch,
        )

    def _emit(self, event):
        reply = self._mailbox.request(event, deadline_ms=self._timeout_ms)
        if reply.status == "error":
            raise _dataflow_error(reply.error_code or "INTERNAL_PROTOCOL",
                                  "control reply rejected worker event",
                                  context={"operation_id": event.operation_id})
        return reply

    def _participant_ids(self):
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id
        if self._work_binding is None:
            return ()
        work, _ = self._work_binding
        return (compute_participant_id(work.stage_id, work.partition_id,
                work_id=work.work_id if work.chunk is not None else None),)

    @property
    def source_splits(self):
        """Return the source splits owned by this current logical work."""
        return self._work_source_splits

    def _check_grant(self):
        self._services.journal.check_grant()
        self._services.check_stop()

    def _check_finite_stop(self):
        self._services.check_stop()
        if self._cancel_event.is_set():
            raise _dataflow_error('CANCELLED', 'business execution cancelled')

    # ---- B002 load ----
    def load(self, assignment: "WorkerAssignment") -> None:
        """Load a sealed assignment and retire failed physical construction.

        Validation precedes acquisition. Once acquisition begins, a failure
        closes the original executor outside its control lock; incomplete
        cleanup retains its actual resources for the host's next close.
        """
        try:
            self._load_assignment(assignment)
        except BaseException as primary:
            if self._state == 'load_failed':
                try:
                    self.close()
                except BaseException as cleanup:
                    primary.add_note(f'Original load cleanup remains pending: {cleanup!r}')
            raise

    def _load_assignment(self, assignment):
        from demiflow.execution.seal.plan import load_sealed_dataflow
        with self._control_lock:
            if self._state != "constructed":
                raise _dataflow_error("INVALID_CONTRACT", "load requires a fresh executor",
                                      context={"state": self._state})
            bound = self._services.assignment
            if bound is not None and bound.plan_id != assignment.plan_id:
                raise _dataflow_error("FENCED", "assignment plan_id differs from services binding",
                                      context={"plan_id": assignment.plan_id})
            if bound is not None and bound.lease.boot_id != assignment.lease.boot_id:
                raise _dataflow_error("FENCED", "stale boot cannot load assignment",
                                      context={"boot_id": assignment.lease.boot_id})
            self._validate_assignment(assignment)
            if bound is not None and bound != assignment:
                raise _dataflow_error('FENCED', 'Assignment differs from its original physical services binding')
            if self._services.request_bindings != assignment.request_bindings:
                raise _dataflow_error('FENCED', 'Assignment request bindings differ from the original physical sender')
            self._state = 'loading'
            try:
                self._cache = Path(tempfile.mkdtemp(prefix="demiflow-worker-cache-"))
                graph, physical, pin = load_sealed_dataflow(
                    assignment.sealed, action_id=assignment.action_id,
                    store=self._services.store, bounds=self._services.bounds)
                from .physical_composition import validate_physical_instance, work_window
                composition = validate_physical_instance(assignment, graph=graph,
                    physical=physical, grant=self._instance_services.journal._grant())
                self._physical_composition = composition
                self._frame_workspace.limit = work_window(assignment, composition)
                self._frame_workspace.business_limit = self._frame_workspace.limit
                from ..hosts.configuration import instance_control_requirements
                control = instance_control_requirements(graph, assignment.stages, bounds=assignment.bounds)
                if control is None:
                    raise _dataflow_error('UNSUPPORTED_CAPABILITY', 'Child inventory lacks original fixed proof')
                self._frame_workspace.fixed_control_limit = control['control_bytes']
                if physical.chunk_policies and (assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')
                        or dict(assignment.chunk_policies or {}) != dict(physical.chunk_policies)):
                    raise _dataflow_error('FENCED', 'Chunk activation differs from the original sealed domain')
                sealed = assignment.sealed
                if physical.plan_id != assignment.plan_id:
                    raise _dataflow_error("CODE_MISMATCH", "loaded plan_id differs from assignment")
                if physical.plan_revision != assignment.plan_revision:
                    raise _dataflow_error("FENCED", "loaded plan_revision differs from assignment")
                from .checkpoint_budget import checkpoint_capture_cohort
                if (assignment.capture_cohort and checkpoint_capture_cohort(graph, physical,
                        assignment.capture_cohort) != assignment.capture_cohort):
                    raise _dataflow_error('FENCED', 'Capture cohort lacks its complete sealed peer membership')
                sealed_stages = {s.stage_id: s for s in physical.stages}
                if any(sealed_stages.get(stage.stage_id) != stage for stage in assignment.stages):
                    raise _dataflow_error("CODE_MISMATCH", "worker stage differs from its sealed physical plan")
                self._validate_sealed_inputs(assignment, graph, physical)
                from ..contracts.dataflow_kinds import kinds_with, require_native_work_identity
                if any(node.kernel.kind in kinds_with('instance') for node in graph.nodes):
                    require_native_work_identity(physical, assignment=assignment)
                programs = self._services.programs
                owned = {occurrence for stage in assignment.stages for occurrence in stage.occurrences}
                if set(programs) != set(pin["programs"]).intersection(owned):
                    raise _dataflow_error("CODE_MISMATCH", "verified program membership differs")
                # Readers take pinned snapshots from the plan verified above; the
                # first snapshot of a source_id wins, as a scan of the tuple would.
                snapshots = {}
                for snapshot in physical.sources:
                    snapshots.setdefault(snapshot.source_id, snapshot)
                self._instance_services = self._services = self._services.with_source_snapshots(snapshots)
                self._prepare_execution_slots(assignment, graph)
                self._prepare_transport(assignment)
                from ..hosts.managed_http_child import bind_instance_processes
                self._process_owner = bind_instance_processes(assignment=assignment, graph=graph,
                    constants=self._instance_services.constants, journal=self._instance_services.journal,
                    check_stop=self._instance_services.check_stop, file_slots=self._instance_store.file_slots,
                    control_memory=self._frame_workspace.hold_child_control)
            except BaseException:
                self._state = 'load_failed'
                raise
            self.assignment = assignment
            self._graph = graph
            self._physical = physical
            self._sealed = sealed
            self._programs = programs
            self._input_specs = tuple(assignment.inputs)
            self._output_specs = tuple(assignment.outputs)
            self._state = "loaded"

    def _prepare_transport(self, assignment):
        from dataclasses import replace
        from demiflow.execution.exchange.dataflow_transport import PeerBuffers
        from demiflow.execution.worker.transport import WorkerTransport
        from demiflow.resources.capacity import track_owned_thread

        bounds = self._instance_services.bounds
        physical_bytes = self._frame_workspace.limit
        if physical_bytes is not None:
            bounds = replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, physical_bytes))
        peer = PeerBuffers(bounds=bounds,
            host=self._instance_services.peer_bind_host, store=self._instance_store,
            shared_min_bytes=assignment.exchange_shared_min_bytes,
            endpoint=None, admitted_peers=None, local_receiver=None)
        self._peer = peer
        from functools import partial
        peer.bind_native_accounting(partial(self._frame_workspace.account_native, bounds=bounds), bounds=bounds)
        self._transport = WorkerTransport(self, peer)
        peer.set_wakeup(self._wake_transport)
        peer.set_local_enqueue(self.receive_local)
        for thread in (peer._thread, *peer._threads):
            if thread is not None:
                track_owned_thread(thread)

    def _wake_transport(self):
        with self._work_condition:
            self._transport_dirty.set()
            self._work_condition.notify_all()

    def _drain_transport(self, *, notified=True):
        if self._peer is not None:
            completed = self._peer.drain_releases(limit=64)
            if self._transport is not None:
                direct = self._transport.direct
                if direct is not None and not self._cancel_event.is_set():
                    direct.drain(getattr(self, '_runner', None))
                self._transport.drain_confirmations()
            if completed == 64:
                self._wake_transport()
            runner = getattr(self, '_runner', None)
            if runner is not None and (notified or completed):
                runner.wake()

    def _prepare_execution_slots(self, assignment, graph):
        from copy import copy
        from demiflow.execution.contracts.execution_shares import ExecutionLimits
        from demiflow.execution.worker.execution_slots import _ExecutionSlots

        owned = {occurrence for stage in assignment.stages for occurrence in stage.occurrences}
        configurations = {node.occurrence_id: node.kernel.configuration for node in graph.nodes
                          if node.occurrence_id in owned
                          and node.kernel.configuration.get('control_declaration_id') is not None}
        if not configurations:
            return
        limits = {occurrence: ExecutionLimits(config['concurrency'],
            config.get('node_concurrency'), config.get('concurrency_group'))
            for occurrence, config in configurations.items()}
        self._execution_slots = _ExecutionSlots(limits=limits,
            declaration_ids={key: value['control_declaration_id'] for key, value in configurations.items()
                             if value.get('node_concurrency') is not None
                             or value.get('concurrency_group') is not None},
            bounds=assignment.bounds, holder=(assignment.lease.allocation_id, assignment.lease.boot_id),
            quota_epoch=assignment.attempt, wake=self._wake_execution_control)
        services = copy(self._instance_services)
        object.__setattr__(services, 'execution_slots', self._execution_slots)
        self._instance_services = self._services = services

    def _wake_execution_control(self):
        self._execution_dirty.set()
        with self._work_condition:
            self._work_condition.notify_all()

    def _pump_execution_control(self):
        slots = self._execution_slots
        if slots is None:
            return
        pending = slots.next_control()
        if pending is not None:
            kind, occurrence, command, binding = pending
            port = self._execution_ports.get((binding[0].work_id, binding[1]))
            if port is None:
                raise _dataflow_error('FENCED', 'Execution control lost its original work view')
            result = port.execution_control(kind, command, occurrence_id=occurrence)
            slots.accept_reply(pending, result)
            self._prune_execution_ports()
        # A fused producer can be waiting inside submit while a downstream
        # callback already owns newly available capacity. Its existing job
        # must resume here; waiting for the business thread to poll it again
        # would deadlock the bounded chain. No new input or executor is made.
        with self._control_lock:
            kernels = tuple(self._kernels.values())
        for kernel in kernels:
            calls = getattr(kernel, '_calls', None)
            if calls is not None:
                calls._activate_controlled()

    def _prune_execution_ports(self):
        live = self._execution_slots.retained_work_keys()
        self._execution_ports = {key: value for key, value in self._execution_ports.items() if key in live}

    def _validate_assignment(self, assignment):
        from demiflow.execution.contracts.dataflow import WorkerAssignment
        from demiflow.execution.contracts.dataflow_codec import validate_dataflow_record
        if type(assignment) is not WorkerAssignment:
            raise _dataflow_error('INVALID_CONTRACT', 'Worker load requires its original typed assignment')
        # The neutral contract owns published versions and their required
        # fields, including v10's explicit RequestBindings. A second list here
        # drifts from the actual producer and cannot validate missing authority.
        validate_dataflow_record(assignment, type_name='WorkerAssignment', bounds=assignment.bounds)
        if not assignment.stages:
            raise _dataflow_error("INVALID_CONTRACT", "assignment has no stages")
        if not assignment.lease.partition_ids:
            raise _dataflow_error("INVALID_CONTRACT", "assignment has no partitions")
        stage_ids = [stage.stage_id for stage in assignment.stages]
        if len(set(stage_ids)) != len(stage_ids):
            raise _dataflow_error('INVALID_CONTRACT', 'Assignment repeats an allowed stage template')
        stage = next((stage for stage in assignment.stages
                      if stage.stage_id == assignment.lease.stage_id), None)
        partitions = assignment.lease.partition_ids
        if (stage is None or len(set(partitions)) != len(partitions)
                or not set(partitions) <= set(stage.partitions)):
            raise _dataflow_error('FENCED', 'Physical lease exceeds its assigned stage or partitions')
        if assignment.plan_revision < 0 or assignment.attempt < 1:
            raise _dataflow_error("INVALID_CONTRACT", "assignment revision/attempt invalid")
        bounds = assignment.bounds
        if (type(assignment.exchange_shared_min_bytes) is not int
                or not 0 < assignment.exchange_shared_min_bytes < 2**63):
            raise _dataflow_error('INVALID_CONTRACT', 'Shared transport threshold must be a positive int63')
        for name in ("max_resident_bytes", "max_pending_events", "max_row_bytes", "timeout_ms"):
            if int(getattr(bounds, name)) <= 0:
                raise _dataflow_error("BUDGET_EXCEEDED", "assignment bound must be positive",
                                      context={"bound": name})
        from ..contracts.physical_composition import validate_assignment_physical_binding
        if assignment.physical_binding is None:
            raise _dataflow_error('INCOMPATIBLE_HISTORY', 'Worker requires its original actual physical binding')
        validate_assignment_physical_binding(assignment.physical_binding, assignment=assignment, bounds=bounds)

    @staticmethod
    def _validate_sealed_inputs(assignment, graph, physical):
        """Validate existing declared references before installing any owner."""
        owned = {occ for stage in assignment.stages for occ in stage.occurrences}
        edges = {edge.edge_id: edge for edge in graph.edges}
        exchanges = {spec.edge_id: spec for spec in physical.exchanges}
        for direction, specs in (('consumer', assignment.inputs), ('producer', assignment.outputs)):
            if len({spec.edge_id for spec in specs}) != len(specs):
                raise _dataflow_error('FENCED', 'Assignment repeats an original exchange boundary')
            for spec in specs:
                edge = edges.get(spec.edge_id)
                if (exchanges.get(spec.edge_id) != spec or edge is None
                        or getattr(edge, direction) not in owned):
                    raise _dataflow_error('FENCED', 'Assignment exchange differs from its sealed boundary')
        splits = {split.split_id: split for split in physical.splits}
        if len({split.split_id for split in assignment.source_splits}) != len(assignment.source_splits):
            raise _dataflow_error('FENCED', 'Assignment repeats an original source split')
        if any(splits.get(split.split_id) != split or split.source_id not in owned
               for split in assignment.source_splits):
            raise _dataflow_error('FENCED', 'Assignment source split differs from its sealed source')

    def _prepare_factories(self, assignment, graph, physical):
        from dataclasses import replace
        from demiflow.execution.contracts.dataflow import thaw_json

        work = self._services.work
        if (work is None or self._work_binding != (work, self._services.assignment_epoch)
                or self._state != 'starting'):
            raise _dataflow_error('FENCED', 'Kernel factories require the original starting work')
        stage = next((stage for stage in assignment.stages if stage.stage_id == work.stage_id), None)
        if stage is None or work.partition_id not in stage.partitions:
            raise _dataflow_error('FENCED', 'Kernel factories exceed the original work stage')
        if bool(graph.jobs) != (assignment.model_bindings is not None):
            raise _dataflow_error("INVALID_CONTRACT", "worker assignment version differs from sealed graph")
        assigned = dict.fromkeys(stage.occurrences, stage)
        node_specs = {}
        constants = self._services.constants.get('constants', {})
        for node in graph.nodes:
            if node.occurrence_id in assigned:
                windows = assigned[node.occurrence_id].kernel_memory_bytes or {}
                memory = windows.get(node.occurrence_id)
                if memory is not None:
                    kernel = node.kernel
                    if physical.operator_checkpoint is not None:
                        from ..contracts.operator_checkpoint_spec import operator_input_capacity
                        kernel = operator_input_capacity(kernel,
                            physical.operator_checkpoint['units'][node.occurrence_id]['limits'])
                    node = replace(node, kernel=kernel.with_memory_bytes(memory, sealed_bounds=physical.bounds))
                from .diagnostics import diagnostic_kernel_window
                node = replace(node, kernel=diagnostic_kernel_window(node.kernel, node.occurrence_id,
                    getattr(self._instance_services, 'diagnostics', None)))
                binding = constants.get(node.occurrence_id, {})
                if 'column_binding' in binding:
                    spec = node.kernel
                    if spec.kind not in ('SelectColumnsOp', 'DropColumnsOp', 'RenameColumnsOp'):
                        raise _dataflow_error('INCOMPATIBLE_HISTORY', 'sealed column binding on an incompatible node')
                    field = 'names' if spec.kind == 'RenameColumnsOp' else 'columns'
                    config = thaw_json(spec.configuration)
                    config[field] = list(binding['column_binding'])
                    node = replace(node, kernel=replace(spec, configuration=config))
                node_specs[node.occurrence_id] = node
        if not node_specs or node_specs.keys() != assigned.keys():
            raise _dataflow_error("INVALID_CONTRACT", "work stage occurrences differ from the sealed graph")
        source_ids = {split.source_id for split in self._work_source_splits}
        snapshots = self._instance_services.source_snapshots
        if not source_ids <= snapshots.keys():
            raise _dataflow_error('SOURCE_CHANGED', 'Work source lacks its original pinned snapshot')
        self._node_specs = node_specs
        self._kernel_specs = {occ: node.kernel for occ, node in node_specs.items()}
        self._snapshot_by_source = {source: snapshots[source] for source in source_ids}
        incoming = {edge.edge_id for edge in graph.edges if edge.consumer in node_specs}
        outgoing = {edge.edge_id for edge in graph.edges if edge.producer in node_specs}
        self._input_specs = tuple(spec for spec in assignment.inputs if spec.edge_id in incoming)
        self._output_specs = tuple(spec for spec in assignment.outputs if spec.edge_id in outgoing)

    def _source_splits_for_work(self, work):
        assignment = self.assignment
        stage = next((stage for stage in assignment.stages if stage.stage_id == work.stage_id), None)
        if stage is None or work.partition_id not in stage.partitions:
            raise _dataflow_error('FENCED', 'Work partition differs from the sealed stage')
        permitted = {split.split_id: split for split in assignment.source_splits}
        wanted = set()
        for source in set(stage.occurrences).intersection(self._graph.sources):
            splits = (split for split in self._physical.splits if split.source_id == source)
            for index, split in enumerate(splits):
                if stage.partitions[index % len(stage.partitions)] == work.partition_id:
                    if permitted.get(split.split_id) != split:
                        raise _dataflow_error('FENCED', 'Work source split exceeds the original physical declaration')
                    wanted.add(split.split_id)
        if len(wanted) != len(work.source_split_ids) or set(work.source_split_ids) != wanted:
            raise _dataflow_error('FENCED', 'Source splits differ from the original logical partition')
        return tuple(permitted[key] for key in work.source_split_ids)

    @staticmethod
    def _measured_services(spec, services):
        from dataclasses import replace
        from demiflow.execution.kernels.operator import kernel_working_bytes
        working = kernel_working_bytes(spec)
        work = getattr(services, 'work', None)
        assignment = getattr(services, 'assignment', None)
        stage = next((stage for stage in getattr(assignment, 'stages', ())
                      if work is not None and stage.stage_id == work.stage_id), None)
        if stage is None:
            raise _dataflow_error('INVALID_CONTRACT', 'Measured kernel requires its original work stage')
        available = min(working, services.bounds.max_resident_bytes)
        if available <= 0:
            raise _dataflow_error('RESOURCE_INFEASIBLE', 'Kernel has no remaining working memory')
        bounded = replace(services.bounds, max_resident_bytes=available)
        return _KernelServices(services, services.check_stop, bounded)

    def _cleanup_cache(self):
        if self._cache is not None and self._cache.exists():
            shutil.rmtree(self._cache, ignore_errors=True)
        self._cache = None

    # ---- B003 restore ----
    def restore(self, image=None, *, restore_index=None):
        """Install the physical metadata index; never construct business state."""
        with self._control_lock:
            if self._state not in ('loaded', 'restored') or self._work_binding is not None:
                raise _dataflow_error('FENCED', 'Physical Restore requires its idle loaded instance')
            if image is not None:
                raise _dataflow_error('INCOMPATIBLE_HISTORY', 'Business recovery requires a logical work reference')
            from .restore_index import install_restore_index
            result = install_restore_index(self, restore_index)
            self._state = 'restored'
            return result

    def _restore_work(self, ref, *, work):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id, decode_wire
        from demiflow.execution.exchange.dataflow_channels import restore_channels

        services = self._services
        from demiflow.execution.storage.reading import read_sealed_chunks
        from demiflow.execution.contracts.chunk_restore import MEDIA, decode_chunk_restore
        if (ref != self._work_restore_ref
                or self._work_binding != (work, services.assignment_epoch)
                or services.work != work):
            raise _dataflow_error('FENCED', 'Restore lacks its current registered work reference')
        from ..contracts.operator_restore import MEDIA_TYPES as OPERATOR_RESTORE_MEDIA
        if ref.media_type in OPERATOR_RESTORE_MEDIA:
            from .operator_restore import install
            install(self, ref, work=work)
            return
        from .restore_index import require_indexed_work
        indexed = require_indexed_work(self, work, ref)
        if ref.media_type == MEDIA and self.assignment.schema not in (
                'demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10'):
            raise _dataflow_error('FENCED', 'Chunk restore lacks its current registered work reference')
        raw = b''.join(read_sealed_chunks(services.store, ref, media_type=ref.media_type,
                                          max_bytes=services.bounds.max_control_bytes))
        if ref.media_type == MEDIA:
            contribution, source_frontier = decode_chunk_restore(raw, work=work, bounds=services.bounds)
            from .restore_index import validate_indexed_contribution
            validate_indexed_contribution(indexed, contribution)
            from demiflow.execution.exchange.local_capture import read_dispatched_chunk_boundary
            self._restored_boundary, _ = read_dispatched_chunk_boundary(contribution, work=work,
                graph=self._graph, physical=self._physical, store=services.store, bounds=services.bounds)
            self._restored_source_frontier = source_frontier
            self._restored_cursors = {cursor.split_id: cursor for cursor in contribution.sources}
            self._restored_states = dict(contribution.operator_states)
            # A cold attempt owns no previous channel lease, peer or delivery.
            # Semantic state and actual reliable input/output are restored below.
            self._restore_contribution = contribution
            return
        contribution = decode_wire(raw, type_name='CutContribution', bounds=services.bounds)
        from .restore_index import validate_indexed_contribution
        validate_indexed_contribution(indexed, contribution)
        if (contribution.schema not in ('demiflow.dataflow_cut_contribution.v4', 'demiflow.dataflow_cut_contribution.v5')
                or contribution.work_id != work.work_id or contribution.completion_ref is not None
                or contribution.chunk is not None
                or contribution.participant_id != compute_participant_id(work.stage_id, work.partition_id)
                or len(contribution.sources) != len(work.source_split_ids)
                or {cursor.split_id for cursor in contribution.sources} != set(work.source_split_ids)):
            raise _dataflow_error('FENCED', 'Restore evidence differs from the original logical work')
        if contribution.schema == 'demiflow.dataflow_cut_contribution.v5':
            from demiflow.execution.exchange.local_capture import read_saved_boundary
            self._restored_boundary, _ = read_saved_boundary(contribution, work=work,
                graph=self._graph, physical=self._physical, store=services.store, bounds=services.bounds)
        channel_refs = {key: ArtifactRef(**dict(value)) for key, value in contribution.channels.items()}
        self._channels = restore_channels(tuple(spec for spec in self._input_specs + self._output_specs
            if spec.chunk_domain_id is None), channel_refs, services=services)
        self._restored_cursors = {cursor.split_id: cursor for cursor in contribution.sources}
        self._restored_states = dict(contribution.operator_states)
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.worker.transport import validate_restored_transport_frontier
        frontier_ref = self._restored_states.get(identity(['worker-frontier', work.partition_id]))
        if frontier_ref is None:
            raise _dataflow_error('INCOMPATIBLE_HISTORY', 'Recovery lacks its original worker transport frontier')
        from .snapshot import read_worker_frontier
        from demiflow.execution.contracts.record_codec import metadata_bytes
        from demiflow.execution.contracts.dataflow import stage_resident_bytes
        # The same physical window already includes live bodies from earlier
        # work. Restore cannot treat an idle business runner as free memory.
        retained = (self._peer.retained_bytes + self._channels.resident_bytes
            + metadata_bytes((raw, vars(contribution), channel_refs, self._restored_cursors,
                              self._restored_states, self._restored_boundary)))
        self._frame_workspace.observe_business(retained)
        def restore_frame(function, *args, **kwargs):
            services.check_stop()
            return function(*args, resident_bytes=self._frame_workspace.business_limit,
                            retained=retained, **kwargs)
        with self._frame_workspace.business_scope():
            frontier = read_worker_frontier(frontier_ref, services=services, frame_call=restore_frame)
            if type(frontier) is dict and frontier.get('schema') in (
                    'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
                from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
                worker_frontier_roots(frontier, bounds=services.bounds)
            validate_restored_transport_frontier(frontier, outputs=self._output_specs,
                partition=work.partition_id, routing=self._channels.routing.values())
            if self._restored_boundary is not None:
                from demiflow.execution.exchange.checkpoint_restore import restore_confirmed_output_credit
                self._restored_checkpoint_deliveries = restore_confirmed_output_credit(self._channels,
                    contribution=contribution, boundary=self._restored_boundary, work=work,
                    outputs=self._output_specs, frontier=frontier)
        self._restore_contribution = contribution

    # ---- B004 start ----
    def start(self) -> None:
        """Activate the validated physical instance without opening a work.

        K3 Activate checks the original grant; user constructors, readers and
        state restoration remain on the later authorized work service path.
        """
        with self._control_lock:
            if (self._state not in ('loaded', 'restored') or self._work_binding is not None
                    or self._cancel_event.is_set()):
                raise _dataflow_error('FENCED', 'Physical activation requires an idle loaded instance')
        self._check_grant()
        with self._control_lock:
            if (self._state not in ('loaded', 'restored') or self._work_binding is not None
                    or self._cancel_event.is_set()):
                raise _dataflow_error('FENCED', 'Physical activation lost its original idle instance')
            self._instance_activated = True

    def _start_current_work(self) -> None:
        from demiflow.execution.sources.snapshots import open_source_reader
        from demiflow.execution.exchange.dataflow_channels import open_channels
        from demiflow.execution.kernels.dataflow import make_kernel
        with self._control_lock:
            work = self._services.work
            if (self._state != 'starting' or self._business_owner is None
                    or threading.current_thread() is not self._business_owner.thread
                    or work is None or self._work_binding != (work, self._services.assignment_epoch)):
                raise _dataflow_error("FENCED", "Business startup requires its original assigned work",
                                      context={"state": self._state})
        self._check_finite_stop()
        self._check_grant()
        from .whole_inputs import prepare_whole_inputs
        prepare_whole_inputs(self)
        facts = self._services.journal.read_action(self.assignment.action_id)
        if self._physical.operator_checkpoint is not None:
            from .operator_checkpoint_work import OperatorCheckpointWork
            self._operator_checkpoint_work = OperatorCheckpointWork(self)
        # Pure finite scans observe executor cancellation. Callable/native
        # persistence keeps its original service and admitted-effect drain.
        # This view shares the same authenticated ports/grant/assignment.
        kernel_services = _KernelServices(self._services, self._services.check_stop,
                                          native_workspace=self._frame_workspace)
        self._finite_services = _KernelServices(kernel_services, self._check_finite_stop)
        self._source_run = source_run_view(self._services, limits=facts['limits'])
        with source_run_scope(self._source_run):
            assignment = self.assignment
            partition = work.partition_id
            split_by_source = {}
            for split in self.source_splits:
                split_by_source.setdefault(split.source_id, []).append(split)
            from demiflow.execution.kernels.shared import shared_actors
            shared = shared_actors(self._kernel_specs, self._services.programs, assignment,
                                   graph=self._graph, work=work)
            if self._restored_states:
                for group in set(shared.values()):
                    if not set(group.binding['members']) <= set(self._restored_states):
                        raise _dataflow_error('INCOMPATIBLE_HISTORY', 'Shared actor recovery is missing a member image')
            for occ, spec in self._kernel_specs.items():
                if self._node_specs[occ].kind in ("source", "terminal"):
                    continue
                services, finite = kernel_services, self._finite_services
                if spec.uses_measured_workspace(self._physical.bounds):
                    services = self._measured_services(spec, services)
                    finite = self._measured_services(spec, finite)
                self._check_finite_stop()
                kernel = make_kernel(spec, services=services, partition_id=partition,
                                     finite_services=finite, instance_pool=self._instance_pool)
                if occ in shared:
                    kernel._shared_actor = shared[occ]
                with self._control_lock:
                    self._kernels[(occ, partition)] = kernel
                if self._operator_checkpoint_work is not None:
                    self._operator_checkpoint_work.bind_kernel(occ, kernel)
                state_ref = self._restored_states.get(occ)
                if state_ref is not None:
                    if self._operator_restore is not None:
                        head = self._operator_restore['heads'][occ]
                        from ..contracts.operator_checkpoint import operator_unit_id
                        from ..contracts.dataflow import ArtifactRef
                        unit = head['candidate']['unit']
                        selected = self._operator_restore['carrier']['units'][operator_unit_id(unit, bounds=self._physical.bounds)]
                        kernel._bind_operator_restore(state_ref, unit=unit, manifest=head,
                            manifest_ref=ArtifactRef(**selected['reference']))
                    else:
                        kernel._bind_restore(state_ref, contribution=self._restore_contribution)
                self._check_finite_stop()
                kernel.start()
                self._check_finite_stop()
                if state_ref is not None:
                    from demiflow.execution.kernels.operator_image_budget import measured_operator_state
                    from demiflow.execution.contracts.operator_checkpoint_spec import IMAGE_CAPACITY_SCHEMAS
                    if self._operator_checkpoint_work is not None and (measured_operator_state(spec)
                            or self._physical.operator_checkpoint['schema'] in IMAGE_CAPACITY_SCHEMAS):
                        # Startup precedes the ready checkpoint controller, so
                        # its original serial codec/Saver window is idle. Keep
                        # installed restore metadata and business owners beside
                        # the complete semantic copy; acquire no second grant.
                        limits = self._physical.operator_checkpoint['units'][occ]['limits']
                        with self._frame_workspace.save_scope():
                            self._frame_workspace.claim('save', limits['image_workspace_bytes'])
                            kernel.restore(state_ref)
                    else:
                        kernel.restore(state_ref)
            # Only an explicitly versioned sealed stage may bind this finite
            # compute optimization. Old stages never infer a new region.
            from demiflow.execution.contracts.relational_region import interpret_region
            from demiflow.execution.kernels.relational_region import RelationalRegionRuntime
            self._relational_regions = {}
            for stage in assignment.stages:
                region_plan = interpret_region(self._graph, stage)
                if region_plan is None:
                    continue
                members = {occ: self._kernels[(occ, partition)] for occ in region_plan.occurrences}
                region = RelationalRegionRuntime(region_plan, kernels=members,
                    services=self._finite_services, edges=self._graph.edges)
                for kernel in members.values():
                    kernel.bind_relational_region(region)
                self._relational_regions[region_plan.region_id] = region
            if self._restored_states:
                for group in set(shared.values()):
                    if group.restored != set(group.binding['members']):
                        raise _dataflow_error('INCOMPATIBLE_HISTORY', 'Shared actor state was not fully restored')
            for source_id, splits in split_by_source.items():
                snapshot = self._snapshot_by_source.get(source_id)
                if snapshot is None:
                    raise _dataflow_error("SOURCE_CHANGED", "no snapshot for assigned source",
                                          context={"source_id": source_id})
                spec = self._kernel_specs[source_id]
                services = self._services
                if spec.uses_measured_workspace(self._physical.bounds):
                    services = self._measured_services(spec, services)
                for split in splits:
                    self._check_finite_stop()
                    cursor = self._restored_cursors.get(split.split_id)
                    from .source_chunks import source_chunk_options
                    options = source_chunk_options(self, source_id, split)
                    with source_run_scope(self._source_run):
                        reader = open_source_reader(snapshot, split, cursor=cursor, services=services,
                            register_opening=lambda opening, split_id=split.split_id:
                                self._register_source_opening(split_id, opening, (work, services.assignment_epoch)),
                            **options)
                    # Account the actual exposed source owner, including its
                    # chunk wrapper's building/ready/native custody. The
                    # opening keeps cleanup ownership of the same objects.
                    self._readers[split.split_id] = reader
                    from functools import partial
                    self._readers[split.split_id].bind_native_accounting(
                        partial(self._frame_workspace.account_native, bounds=services.bounds),
                        bounds=services.bounds)
            if self._channels is None:
                self._channels = open_channels(tuple(spec for spec in self._input_specs + self._output_specs
                    if spec.chunk_domain_id is None), services=self._services)
            self._check_finite_stop()
            from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
            runner = WorkerGraphRunner(self)
            if self._operator_checkpoint_work is not None:
                self._operator_checkpoint_work.bind_runner(runner)
            with self._control_lock:
                self._runner = runner
                self._assembling_runner = None
                # A pause may have arrived during this already-admitted
                # startup, before the business runner existed. Carry the same
                # physical pause into it before any source/input step starts.
                if self._storage_pause is not None:
                    runner.request_storage_pause(self._storage_pause['command']['pause_id'])
                self._peer.set_local_receiver(runner.try_receive_direct)
                self._check_finite_stop()
                self._admit_open = True
                self._state = "started"

    def run(self):
        """Open one work-command service after the original K3 Assign."""
        with self._work_condition:
            if not self._instance_activated or self._cancel_event.is_set():
                raise _dataflow_error('FENCED', 'Work command service requires physical activation')
            self.start_work_service()
            self._admit_open = True

    def _run_current_work(self):
        """Begin only the runner owned by the current authorized work."""
        if self._business_owner is None or threading.current_thread() is not self._business_owner.thread:
            raise _dataflow_error('FENCED', 'The original business thread owns runner startup')
        with source_run_scope(self._source_run):
            # The business thread and its async/thread calls copy this context.
            self._runner.start(inline=True)

    def start_work_service(self):
        """Start the one command service for this physically assigned instance."""
        from demiflow.resources.capacity import track_owned_thread

        with self._work_condition:
            if self._work_start_thread is not None:
                if not self._work_start_thread.is_alive():
                    raise _dataflow_error('FENCED', 'The original Worker service has already exited')
                return
            if self._state not in ('loaded', 'restored') or self._cancel_event.is_set():
                raise _dataflow_error('FENCED', 'The work service requires an activated instance')
            self._work_start_thread = threading.Thread(target=copy_context().run,
                args=(self._serve_work,), name='dataflow-work-service', daemon=True)
            try:
                self._work_start_thread.start()
            except BaseException:
                self._admit_open = False
                # Thread creation may fail before there is an actual owner to
                # join. A thread that did start must remain reachable by close.
                if self._work_start_thread.ident is None:
                    self._work_start_thread = None
                raise
            track_owned_thread(self._work_start_thread)

    def _start_work(self, command):
        from demiflow.execution.contracts.dataflow import ArtifactRef
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, decode_wire

        identity = self._identity()
        headers = {'kind', 'work', 'assignment_epoch', 'restore_ref', *identity}
        if command.get('wait_routes') is True:
            headers.add('wait_routes')
        if (set(command) not in (headers, headers | {'whole_inputs'})
                or any(command[key] != value or type(command[key]) is not type(value)
                       for key, value in identity.items())):
            raise _dataflow_error('FENCED', 'Work dispatch differs from its physical worker identity')
        epoch = command['assignment_epoch']
        if type(epoch) is not int or not 0 < epoch < 2**63 or type(command['work']) is not str:
            raise _dataflow_error('INVALID_CONTRACT', 'Work dispatch requires a bounded epoch and wire value')
        work = decode_wire(command['work'].encode(), type_name='PartitionWork', bounds=self._instance_services.bounds)
        assignment = self.assignment
        if work.chunk is not None:
            self._validate_chunk_work(work)
        else:
            expected = compute_whole_work_id(assignment.action_id, assignment.plan_revision,
                                             work.stage_id, work.partition_id)
            from .physical_composition import original_work_stage
            original_work_stage(assignment, work)
            if work.work_id != expected:
                raise _dataflow_error('FENCED', 'Work dispatch exceeds its sealed whole-partition assignment')
        restore = command.get('restore_ref')
        if restore is not None:
            if type(restore) is not dict:
                raise _dataflow_error('INVALID_CONTRACT', 'Work restore requires a typed artifact reference')
            try:
                restore = ArtifactRef(**restore)
            except (TypeError, ValueError) as exc:
                raise _dataflow_error('INVALID_CONTRACT', 'Invalid work restore reference') from exc
            from demiflow.execution.contracts.chunk_restore import MEDIA
            from ..contracts.operator_restore import MEDIA_TYPES as OPERATOR_RESTORE_MEDIA
            allowed = (OPERATOR_RESTORE_MEDIA if self._physical.operator_checkpoint is not None else
                       ('application/x-demiflow-cut-contribution-v4', MEDIA))
            if restore.media_type not in allowed:
                raise _dataflow_error('INVALID_CONTRACT', 'Work restore must name its explicit contribution version')
            if restore.size_bytes > self._instance_services.bounds.max_control_bytes:
                raise _dataflow_error('BUDGET_EXCEEDED', 'Work restore exceeds the sealed control bound')
        from .whole_inputs import validate_registration
        registration = validate_registration(command.get('whole_inputs'),
            assignment=assignment, work=work, epoch=epoch)
        binding = (work, epoch)
        request = ('assign_work', (work, epoch, restore, registration), None)
        with self._work_condition:
            if self._cancel_event.is_set() or self._work_start_thread is None or self._state == 'failed':
                raise _dataflow_error('FENCED', 'Physical Worker cannot admit the work command')
            pending = self._pending_work_command
            if self._work_binding is not None and epoch == self._work_binding[1]:
                if (binding, restore, registration, command.get('wait_routes', False)) != (
                        self._work_binding, self._work_restore_ref, self._whole_input_registration, self._wait_routes):
                    raise _dataflow_error('INVALID_CONTRACT', 'Work dispatch changed at the original epoch')
                replay = self._work_started_event
            else:
                if pending is not None and pending[0] == 'assign_work' and pending[1][1] == epoch:
                    if request != pending or command.get('wait_routes', False) != self._wait_routes:
                        raise _dataflow_error('INVALID_CONTRACT', 'Pending work dispatch changed at the original epoch')
                    return
                if epoch <= self._highest_work_epoch or (self._last_released is not None
                        and work.work_id == self._last_released[0][0]):
                    raise _dataflow_error('FENCED', 'Original work is already assigned or released')
                if pending is not None or self._work_binding is not None or self._state not in ('loaded', 'restored'):
                    raise _dataflow_error('CAPACITY_PENDING', 'Worker has no vacant slot for this work', retryable=True)
                self._wait_routes = command.get('wait_routes', False)
                self._waiting_routes = (work.work_id, epoch) if self._wait_routes else None
                self._pending_work_command = request
                self._work_condition.notify_all()
                return
        if replay is not None:
            self._mailbox.send(replay)

    def _validate_chunk_work(self, work):
        from ..contracts.chunk_work import validate_chunk_work
        from ..contracts.dataflow import WorkerAssignment
        assignment = getattr(self, 'assignment', None)
        physical = getattr(self, '_physical', None)
        if (type(assignment) is not WorkerAssignment or assignment.schema not in ('demiflow.dataflow_assignment.v9', 'demiflow.dataflow_assignment.v10')
                or physical is None or dict(assignment.chunk_policies or {}) != dict(physical.chunk_policies)
                or work.stage_id not in {stage.stage_id for stage in assignment.stages}):
            raise _dataflow_error('FENCED', 'Chunk work lacks its original loaded physical assignment')
        from .physical_composition import original_work_stage
        original_work_stage(assignment, work)
        return validate_chunk_work(work, action_id=assignment.action_id, plan_revision=assignment.plan_revision,
            stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies,
            bounds=assignment.bounds)

    def start_work(self, work, *, assignment_epoch, restore_ref=None, whole_inputs=None):
        """Occupy the original slot before constructing this work's private execution."""
        if work.chunk is not None:
            self._validate_chunk_work(work)
        epoch = assignment_epoch
        with self._work_condition:
            if self._storage_pause is not None:
                return  # Keep the original pending work until actual resume.
            expected = ('assign_work', (work, epoch, restore_ref, whole_inputs), None)
            if (threading.current_thread() is not self._work_start_thread
                    or self._cancel_event.is_set() or self._pending_work_command != expected
                    or self._work_binding is not None or self._state not in ('loaded', 'restored')):
                raise _dataflow_error('FENCED', 'Work startup lost its original pending command')
            self._work_binding = (work, epoch)
            self._work_restore_ref = restore_ref
            self._whole_input_registration = whole_inputs
            self._highest_work_epoch = epoch
            self._pending_work_command = None
            self._state = 'starting'
        from .physical_composition import work_window
        self._frame_workspace.business_limit = work_window(self.assignment,
            self._physical_composition, stage_id=work.stage_id)
        parent = self._instance_services
        self._completion_limits = self._completion_format = None
        stage = next(value for value in self._physical.stages if value.stage_id == work.stage_id)
        if work.chunk is None:
            from .completion_budget import admit_work_completion
            self._completion_limits, self._completion_format = admit_work_completion(
                self._graph, self._physical, stage=stage, work=work, memory_bytes=self._frame_workspace.business_limit)
        else:
            from .checkpoint_budget import admit_chunk_completion
            self._completion_format = admit_chunk_completion(self._graph, self._physical,
                stage=stage, memory_bytes=self._frame_workspace.business_limit)
        diagnostics = getattr(parent, 'diagnostics', None)
        if diagnostics is not None:
            diagnostics.buffer.bind_epoch(epoch)
        self._work_source_splits = self._source_splits_for_work(work)
        journal = parent.journal.bind_work(work, assignment_epoch=epoch)
        store = self._instance_store.with_journal(journal)
        if work.chunk is not None:
            policy = self._physical.chunk_policies[work.chunk.domain_id]
            if policy.handoff_mode == 'durable_incremental':
                from ..contracts.dataflow_codec import compute_chunk_allocation_scope_id
                store = store.scoped(compute_chunk_allocation_scope_id(self.assignment.run_id,
                    self.assignment.action_id, policy.domain_id, work.chunk.split_ordinal,
                    work.chunk.chunk_ordinal), bounds=parent.bounds)
        from ..hosts.managed_http_child import bind_work_processes
        processes = bind_work_processes(instance_owner=self._process_owner,
            work=work, assignment_epoch=epoch)
        import weakref
        executor = weakref.ref(self)
        def output_buffer(size_bytes, *, alignment, deadline_ms):
            current = executor()
            if current is None:
                raise _dataflow_error('FENCED', 'Output allocation lost its original Worker')
            return current._allocate_work_output(work, epoch, size_bytes,
                alignment=alignment, deadline_ms=deadline_ms)
        self._services = parent.with_work(work, assignment_epoch=epoch, journal=journal, store=store,
                                          processes=processes, output_buffer=output_buffer,
                                          bounds=replace(parent.bounds, max_resident_bytes=
                                              min(parent.bounds.max_resident_bytes, self._frame_workspace.business_limit)))
        self._prepare_factories(self.assignment, self._graph, self._physical)
        if self._execution_slots is not None:
            self._execution_ports[(work.work_id, epoch)] = journal
            self._execution_slots.bind_work(work, assignment_epoch=epoch)
        if restore_ref is not None:
            self._restore_work(restore_ref, work=work)
        from .business_thread import WorkBusinessThread
        def run():
            self._start_current_work()
            self._run_current_work()
        def failed(error):
            with self._work_condition:
                self._state = 'failed'
                self._work_condition.notify_all()
            if not self._cancel_event.is_set():
                from demiflow.execution.contracts.dataflow_failures import failure_payload
                try:
                    self._mailbox.send(self._event('failure',
                        payload=failure_payload(error, builtin_base=True), work_binding=(work, epoch)))
                except BaseException:
                    # Keep the original thread available for source cleanup
                    # even when the failed mailbox cannot accept a diagnostic.
                    pass
        owner = self._business_owner = WorkBusinessThread(run, failed=failed, wake=self._wake_storage)
        try:
            owner.start()
        except BaseException:
            if owner.thread.ident is None:
                self._business_owner = None
            raise

    def _register_source_opening(self, split_id, opening, binding):
        """Register the real cleanup owner before 05 performs any source I/O."""
        from demiflow.execution.sources.snapshots import SourceOpenOwnership
        with self._control_lock:
            if (type(opening) is not SourceOpenOwnership or binding != self._work_binding
                    or self._state != 'starting' or self._cancel_event.is_set()
                    or self._business_owner is None
                    or threading.current_thread() is not self._business_owner.thread
                    or split_id not in binding[0].source_split_ids or split_id in self._source_openings):
                raise _dataflow_error('FENCED', 'Source opening lost its original work owner')
            self._source_openings[split_id] = opening

    def _close_sources(self, *, deadline):
        def close():
            errors = []
            with source_run_scope(self._source_run):
                for split_id, opening in tuple(self._source_openings.items()):
                    try:
                        opening.close()
                        if not opening.cleanup_complete:
                            raise _dataflow_error('CAPACITY_PENDING', 'Original source cleanup is unconfirmed')
                    except BaseException as error:
                        errors.append(error)
                    else:
                        self._source_openings.pop(split_id)
                        self._readers.pop(split_id, None)
            if errors:
                raise BaseExceptionGroup('Original source cleanup failed', errors)
        if self._source_openings:
            if self._business_owner is None:
                raise _dataflow_error('FENCED', 'Source cleanup lost its original thread')
            self._business_owner.call('sources-close', close, deadline=deadline)

    def _allocate_work_output(self, work, epoch, size_bytes, *, alignment, deadline_ms):
        """Use the actual current work grant and observed outbound topology."""
        from ..exchange.dataflow_transport import select_transport
        from ..contracts.record_codec import admit_workspace
        if (type(size_bytes) is not int or size_bytes <= 0 or type(deadline_ms) is not int or deadline_ms <= 0
                or type(alignment) is not int or alignment <= 0 or alignment > 4096
                or alignment & (alignment - 1)):
            raise _dataflow_error('INVALID_CONTRACT', 'Output allocation requires positive finite size/deadline')
        with self._control_lock:
            if (self._work_binding != (work, epoch) or self._state not in ('starting', 'started')
                    or self._cancel_event.is_set() or self._closed or self._peer is None):
                raise _dataflow_error('FENCED', 'Output allocation belongs to a closed or different work')
            routes = tuple(value for key, value in self._transport_routes.items()
                           if key[:2] == (work.work_id, epoch))
        self._services.check_stop()
        runner = getattr(self, '_runner', None)
        if runner is not None and runner._work_binding == (work, epoch):
            runner._frame_call(admit_workspace, size_bytes, self._services.bounds)
        else:
            retained = self._peer.retained_bytes
            self._frame_workspace.observe_business(retained)
            self._frame_workspace.claim('business', retained + size_bytes, retained)
        shared = False
        for fields, receiver, allowed in routes:
            spec = next((item for item in self._output_specs if item.edge_id == fields['edge_id']), None)
            if spec is None:
                raise _dataflow_error('FENCED', 'Output allocation route lost its sealed edge')
            selected = select_transport(mode=spec.mode, producer=self._peer.endpoint, consumer=receiver,
                format='buffer_views', size_bytes=size_bytes, offers=self._peer.endpoint.carriers,
                direct_ready=False, independent_progress=True, shared_allowed=allowed,
                shared_budget_fits=True, tcp_budget_fits=True,
                shm_min_bytes=self.assignment.exchange_shared_min_bytes,
                requirement=spec.transport_requirement)
            shared = shared or selected == 'shm'
        with self._control_lock:
            if (self._work_binding != (work, epoch) or self._state not in ('starting', 'started')
                    or self._cancel_event.is_set() or self._closed):
                raise _dataflow_error('FENCED', 'Output allocation lost its work during admission')
            return self._peer.allocate_output(size_bytes, alignment=alignment, shared=shared,
                deadline_ms=min(deadline_ms, self._services.bounds.timeout_ms), owner=(work.work_id, epoch))

    def _wake_frame_workspace(self, owner):
        operator = self._operator_checkpoint_work
        notify = (owner != 'business' or operator is None
                  or operator.controller.waiting_for_memory())
        with self._work_condition:
            if owner == 'business':
                self._checkpoint_memory_generation += 1
            if notify:
                self._checkpoint_dirty.set()
            if owner == 'native':
                # Providers may still hold their original peer/source lock.
                # Relay to the existing control pump before taking a runner
                # condition, whose business frame may query that provider.
                self._transport_dirty.set()
            if notify:
                self._work_condition.notify_all()
        if owner == 'native':
            return
        runner = getattr(self, '_runner', None)
        if (runner is not None and not (owner == 'business'
                and getattr(runner, '_thread', None) is threading.current_thread())):
            # The business thread already observes its own returned codec
            # room. Waking itself turns every empty poll's temporary peak into
            # a false readiness notification and defeats its no-progress wait.
            # Saver/queue returns and another thread's real release still wake
            # this runner; a waiting saver still receives the notification.
            runner.wake()

    def _wake_storage(self):
        self._storage_dirty.set()
        with self._work_condition:
            self._work_condition.notify_all()

    def _receive_storage_control(self, value):
        from demiflow.execution.contracts.checkpoint_storage_control import decode_checkpoint_storage_command
        command = decode_checkpoint_storage_command(value, bounds=self._instance_services.bounds)
        self._instance_store.set_checkpoint_storage_wakeup(self._wake_storage)
        replay = None
        with self._work_condition:
            state = self._storage_pause
            if command['kind'] == 'checkpoint_storage_pause':
                if state is not None:
                    if command != state['command']:
                        raise _dataflow_error('FENCED', 'Storage pause changed its original physical command')
                    replay = state['event']
                else:
                    if self._storage_last_resume is not None and command['pause_id'] == self._storage_last_resume[0]['pause_id']:
                        raise _dataflow_error('FENCED', 'Retired storage pause cannot reopen')
                    work, epoch = self._work_binding or (None, None)
                    if (command['work_id'], command['assignment_epoch']) != (work.work_id if work else None, epoch):
                        released = self._last_released
                        if (released is None or self._last_released_work is None
                                or (command['work_id'], command['assignment_epoch']) != released[0][:2]):
                            raise _dataflow_error('FENCED', 'Storage pause differs from original current or last released work')
                        # Physical cleanup only. Event keeps the actual old
                        # binding so 15 can reject a changed worker revision.
                        work, epoch = self._last_released_work, released[0][1]
                    if self._closed or self._cancel_event.is_set():
                        raise _dataflow_error('FENCED', 'Storage pause requires a live physical Worker')
                    state = dict(command=command, binding=(work, epoch), resume=None,
                                 gate_started=False, event=None)
                    self._storage_pause = state
                    runner = getattr(self, '_runner', None)
                    if runner is not None:
                        runner.request_storage_pause(command['pause_id'])
            else:
                if state is None:
                    if self._storage_last_resume is None or command != self._storage_last_resume[0]:
                        raise _dataflow_error('FENCED', 'Storage resume has no original pause')
                    replay = self._storage_last_resume[1]
                else:
                    original = state['command']
                    if (any(command[key] != original[key] for key in (
                            'pause_id', 'work_id', 'assignment_epoch', 'expected_revision', 'confirmed_commit_id'))
                            or command['deadline_ms'] > original['deadline_ms']
                            or state['resume'] is not None and state['resume'] != command):
                        raise _dataflow_error('FENCED', 'Storage resume changed original pause identity or allowance')
                    state['resume'] = command
            self._storage_dirty.set()
            self._work_condition.notify_all()
        if replay is not None:
            self._mailbox.send(replay)

    def _pump_storage_pause(self):
        # Called only by the existing physical service thread. The socket/IO
        # receiver merely records commands and remains free to carry RPCs.
        with self._control_lock:
            state = self._storage_pause
            if state is None:
                return
            runner = getattr(self, '_runner', None)
            resume = state['resume'] is not None
            if not resume:
                if state['event'] is not None:
                    return
                if runner is not None and not runner.prepare_storage_pause():
                    return
                if self._checkpoint_saver is not None and self._checkpoint_saver.busy:
                    return
        store, pause_id = self._instance_store, state['command']['pause_id']
        # Even an early cancelled pause performs the original real gate
        # transition. A pending pause has already closed new storage admission;
        # resume restores that exact gate without inventing a quiesced event.
        if not state['gate_started']:
            state['gate_started'] = True
            try:
                facts = store.pause_checkpoint_storage(pause_id)
            except Exception as error:
                if getattr(error, 'code', None) != 'CAPACITY_PENDING':
                    raise
                if not resume:
                    return
            else:
                if not resume:
                    state['event'] = self._event('checkpoint_storage_quiesced', payload=facts,
                                                work_binding=state['binding'])
                    self._mailbox.send(state['event'])
                    return
        if resume:
            facts = store.resume_checkpoint_storage(pause_id)
            event = self._event('checkpoint_storage_resumed', payload=facts, work_binding=state['binding'])
            with self._work_condition:
                if runner is not None:
                    runner.resume_storage(state['command']['pause_id'])
                self._storage_last_resume = state['resume'], event
                self._storage_pause = None
                self._checkpoint_dirty.set()
                self._work_condition.notify_all()
            self._mailbox.send(event)
        else:
            try:
                facts = store.pause_checkpoint_storage(pause_id)
            except Exception as error:
                if getattr(error, 'code', None) == 'CAPACITY_PENDING':
                    return
                raise
            state['event'] = self._event('checkpoint_storage_quiesced', payload=facts, work_binding=state['binding'])
            self._mailbox.send(state['event'])

    def _wake_checkpoint(self):
        self._checkpoint_dirty.set()
        with self._work_condition:
            self._work_condition.notify_all()

    def _request_checkpoint_capture(self, value):
        if self._physical is not None and self._physical.operator_checkpoint is not None:
            raise _dataflow_error('FENCED', 'Independent operator checkpoints cannot accept a global capture round')
        from demiflow.execution.contracts.checkpoint_control import (
            decode_checkpoint_capture_command, validate_checkpoint_capture_owner)
        command = decode_checkpoint_capture_command(value, bounds=self._instance_services.bounds)
        if command.role == 'material_only':
            return self._material_captures.request(command)
        requires_sets = value.get('schema') == 'demiflow.checkpoint_capture_control.v2'
        from dataclasses import replace
        from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
        if command.cut is not None and command.cut.schema == CUT_SCHEMA and command.work_id in command.cut.handoff_completions:
            raise _dataflow_error('FENCED', 'Completed chunk material belongs to its admitted driver save slot')
        completed = None
        with self._work_condition:
            retired = self._checkpoint_released
            if retired is not None and retired[0].capture_id == command.capture_id:
                raise _dataflow_error('FENCED', 'Retired capture cannot install its material again')
            previous = self._checkpoint_completed
            if previous is not None and previous[0].capture_id == command.capture_id:
                if replace(command, deadline_ms=previous[0].deadline_ms) != previous[0]:
                    raise _dataflow_error('FENCED', 'Repeated completed capture changed its original command')
                completed = previous
            waiting = self._checkpoint_completion_waiter
            if waiting is not None and completed is None:
                if replace(command, deadline_ms=waiting[0].deadline_ms) != waiting[0]:
                    raise _dataflow_error('CAPACITY_PENDING', 'Original work completion still owes its capture reply')
                return
            old = self._checkpoint_command
            if old is not None and completed is None:
                previous, _ = old
                if self._checkpoint_release_requested is not None:
                    raise _dataflow_error('FENCED', 'Capture already entered its original release')
                # Retries cannot widen the first deadline or replace content.
                if (replace(command, deadline_ms=previous.deadline_ms) != previous
                        or requires_sets != self._checkpoint_saver_sets_required):
                    raise _dataflow_error('CAPACITY_PENDING', 'Physical Worker already owns another capture')
                if self._checkpoint_handle is not None:
                    handle = self._checkpoint_handle
                    self._emit_checkpoint_installed(handle)
                    if handle.command.role == 'business':
                        self._emit_checkpoint_captured(handle)
                    elif self._checkpoint_saved:
                        self._emit_checkpoint_gap_saved(handle, handle.saved['gap'])
                return
            if self._cancel_event.is_set() or self._closed:
                raise _dataflow_error('FENCED', 'Physical Worker stopped checkpoint admission')
            if completed is None:
                original = (command.work_id, command.assignment_epoch)
                released = self._last_released
                if command.role == 'business' and released is not None and released[0][:2] == original:
                    work = command.cut.work_specs.get(command.work_id)
                    validate_checkpoint_capture_owner(command, assignment=self.assignment,
                                                       work=work, assignment_epoch=command.assignment_epoch)
                    completed = command, work, released[0][2]
                    self._checkpoint_completed = completed
                else:
                    work, epoch = self._work_binding or (None, None)
                    runner = getattr(self, '_runner', None)
                    if work is None or runner is None:
                        raise _dataflow_error('FENCED', 'Capture requires its original active or completed work')
                    validate_checkpoint_capture_owner(command, assignment=self.assignment,
                                                       work=work, assignment_epoch=epoch)
                    # Natural completion checks admission and seals input
                    # under this same condition. Only the winner may fix state.
                    with runner._condition:
                        if runner._inputs_sealed and command.role == 'business':
                            ref = runner._pending_completion_ref
                            if ref is None:
                                self._checkpoint_completion_waiter = command, work
                            else:
                                completed = command, work, ref
                                self._checkpoint_completed = completed
                        else:
                            self._checkpoint_saver_sets_required = requires_sets
                            self._checkpoint_command = command, time.monotonic() + command.deadline_ms / 1000
                    runner.wake()
            self._material_captures.advance_cut(command.cut_id)
        self._wake_checkpoint()
        if completed is not None:
            self._emit_checkpoint_completed(*completed)

    def _emit_checkpoint_completed(self, command, work, ref):
        from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
        from demiflow.execution.contracts.dataflow import WorkCompletion
        payload = dict(cut_id=command.cut.cut_id, capture_id=command.capture_id)
        if type(ref) is WorkCompletion:
            from demiflow.execution.contracts.chunk_boundary import completed_identity
            digest = completed_identity(work, ref, bounds=self._instance_services.bounds)
            assignment = self.assignment
            if (tuple(getattr(ref, key) for key in ('run_id', 'action_id', 'attempt', 'fence',
                    'plan_id', 'plan_revision', 'allocation_id', 'boot_id', 'assignment_epoch')) != (
                    assignment.run_id, assignment.action_id, assignment.attempt, assignment.fence,
                    assignment.plan_id, assignment.plan_revision, assignment.lease.allocation_id,
                    assignment.lease.boot_id, command.assignment_epoch)
                    or self._physical.chunk_policies[work.chunk.domain_id].handoff_mode != 'memory_incremental'):
                raise _dataflow_error('FENCED', 'Completed capture notice changed its original physical work')
            payload['completion_digest'] = digest
        else:
            payload['completion_ref'] = artifact_reference_fields(ref)
        self._mailbox.send(self._event('checkpoint_completed',
            work_binding=(work, command.assignment_epoch), payload=payload))

    def _publish_checkpoint_work_completion(self, binding, ref):
        """Reply only after original completion material is actually retained."""
        with self._control_lock:
            waiting = self._checkpoint_completion_waiter
            if waiting is None:
                return
            command, work = waiting
            if (work, command.assignment_epoch) != binding:
                raise _dataflow_error('FENCED', 'Natural completion changed its waiting capture owner')
            if self._checkpoint_handle is not None or self._checkpoint_command is not None:
                raise _dataflow_error('FENCED', 'Active capture already owns the original save outcome')
            completed = command, work, ref
            self._checkpoint_completed = completed
            self._checkpoint_completion_waiter = None
        self._emit_checkpoint_completed(*completed)

    def _capture_checkpoint_at_boundary(self, runner):
        from demiflow.execution.worker.snapshot import capture_snapshot, CheckpointSaver
        from demiflow.execution.contracts.dataflow import thaw_json
        with self._control_lock:
            accepted = self._checkpoint_command
            if accepted is None or self._checkpoint_handle is not None or self._storage_pause is not None:
                return False
            command, deadline = accepted
            if runner._work_binding != self._work_binding or runner._work_binding != (runner.services.work, command.assignment_epoch):
                raise _dataflow_error('FENCED', 'Capture lost its original safe-point owner')
        if time.monotonic() >= deadline:
            raise _dataflow_error('DEADLINE_EXCEEDED', 'Checkpoint never reached its original local boundary')
        try:
            handle = capture_snapshot(runner, command, deadline=deadline)
        except Exception as error:
            if getattr(error, 'code', None) == 'CAPACITY_PENDING':
                return False
            raise
        with self._work_condition:
            # Registration and stopping admission share the original lock.
            # Already accepted capture remains responsible after cancellation.
            self._frame_workspace.hold_capture(command.capture_id, handle.retained_bytes, from_business=True)
            self._checkpoint_handle = handle
            self._checkpoint_retained_bytes = handle.retained_bytes
            if self._checkpoint_saver is None:
                self._checkpoint_saver = CheckpointSaver(self._wake_checkpoint)
            self._checkpoint_waiting = self._checkpoint_saved = False
            # Pending capture identity only; exact source facts stay with
            # their single SourceWindowUse owner and immutable handle.
            if command.role == 'business':
                runner._cut_credit[command.cut_id] = None
            runner._frame_metadata_bytes = None
            window = getattr(runner, '_checkpoint_window', None)
            if window is not None and command.role == 'business':
                window.capture(command.cut_id, safe_pending=True)
        self._emit_checkpoint_installed(handle)
        if command.role == 'business':
            self._emit_checkpoint_captured(handle)
        self._checkpoint_submitted_generation = self._checkpoint_generation
        self._checkpoint_submitted_memory = self._checkpoint_memory_generation
        with self._work_condition:
            if self._storage_pause is not None:
                self._checkpoint_waiting = 'storage'
            elif self._checkpoint_saver.busy:
                self._checkpoint_waiting = 'saver'
            else:
                self._checkpoint_saver.submit(handle)
        if command.role == 'business':
            runner.captured_progress()
        return True

    def _emit_checkpoint_captured(self, handle):
        from demiflow.execution.contracts.execution_shares import encode_source_window_usage
        from .gap_handoff import input_boundary
        from demiflow.execution.contracts.dataflow import thaw_json
        # A capture retry replays the same fixed event, including its operation
        # identity. A fresh transport sequence would conflict with 13's retained
        # original receipt even though the frozen boundary is unchanged.
        operation = _operation_id('checkpoint_captured', handle.command.capture_id)
        self._mailbox.send(self._event('checkpoint_captured', work_binding=handle.work_binding,
            operation_id=operation,
            payload=dict(cut_id=handle.command.cut.cut_id, capture_id=handle.command.capture_id,
                boundary_digest=handle.boundary_digest, output_frontier=handle.output_frontier(),
                source_window_usage=encode_source_window_usage(handle.source_window_usage,
                    bounds=handle.services.bounds), input_boundary=thaw_json(input_boundary(handle)))))

    def _emit_checkpoint_installed(self, handle):
        from demiflow.execution.contracts.checkpoint_gap_control import checkpoint_capture_installed
        lease = handle.services.assignment.lease
        payload = checkpoint_capture_installed(handle.command, allocation_id=lease.allocation_id,
            boot_id=lease.boot_id, bounds=handle.services.bounds)
        self._mailbox.send(self._event('checkpoint_capture_installed',
            work_binding=handle.work_binding, payload=payload))

    def _emit_checkpoint_gap_saved(self, handle, gap):
        from demiflow.execution.contracts.dataflow import thaw_json
        self._mailbox.send(self._event('checkpoint_gap_saved', work_binding=handle.work_binding,
            payload=dict(cut_id=handle.command.cut_id, capture_id=handle.command.capture_id,
                boundary_digest=handle.boundary_digest, gap=thaw_json(gap))))

    def _receive_checkpoint_frontier(self, value):
        from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_frontier_command
        command = decode_checkpoint_frontier_command(value, bounds=self._instance_services.bounds)
        with self._control_lock:
            handle = self._checkpoint_handle
            if (handle is None or command['capture_id'] != handle.command.capture_id
                    or command['cut_id'] != handle.command.cut_id
                    or (command['work_id'], command['assignment_epoch'])
                    != (handle.work.work_id, handle.command.assignment_epoch)):
                raise _dataflow_error('FENCED', 'Frontier differs from its original registered capture')
            sets_changed = False
            if handle.command.role != 'business':
                raise _dataflow_error('FENCED', 'Selected material already has its fixed original frontier')
            if 'saver_sets' in command:
                sets_changed = handle.gap_handoff.close_sets(command['saver_sets'], final=self._checkpoint_saved)
            # The producer work in the frontier is independent of the receiver
            # work above. Completion material is read only by the original
            # saver; the control pump must remain able to transport its RPCs.
            if 'completion_ref' in command:
                from demiflow.execution.contracts.dataflow_codec import artifact_reference_from_fields
                ref = artifact_reference_from_fields(dict(command['completion_ref']))
                if self._checkpoint_saved and ref not in handle.completion_refs:
                    raise _dataflow_error('FENCED', 'A saved capture cannot add another producer frontier')
                changed = handle.register_completed_frontier(ref)
            else:
                changed = False
                for gap in handle.gaps:
                    edge = next(edge for edge in self._graph.edges if edge.edge_id == gap.stream['edge_id'])
                    if any(output['occurrence_id'] == edge.producer and output['output_port'] == edge.output_port
                           and output['partition_id'] == gap.stream['producer_partition']
                           for output in command['output_frontier']['outputs']):
                        gap.set_frontier(command['output_frontier'])
                        changed = True
            if changed or sets_changed:
                self._checkpoint_generation += 1
        self._wake_checkpoint()

    def _receive_checkpoint_gap_adopt(self, value):
        with self._control_lock:
            handle = self._checkpoint_handle
            if handle is None or handle.gap_handoff is None:
                raise _dataflow_error('FENCED', 'Gap fragment has no original business capture')
            if self._checkpoint_saved:
                # An immutable saved contribution can only replay its actual
                # existing adoption ACK; it must never acquire another fragment.
                from demiflow.execution.contracts.checkpoint_gap_control import decode_checkpoint_gap_adopt
                command = decode_checkpoint_gap_adopt(value, bounds=handle.services.bounds)
                if not handle.gap_handoff.is_applied(command):
                    raise _dataflow_error('FENCED', 'Saved business capture cannot acquire another fragment')
            if handle.gap_handoff.accept(value):
                self._checkpoint_generation += 1
        self._wake_checkpoint()

    def _emit_gap_adoptions(self, handle):
        if handle.gap_handoff is not None:
            for payload in handle.gap_handoff.take_notices():
                self._mailbox.send(self._event('checkpoint_gap_adopted',
                    work_binding=handle.work_binding, payload=payload))

    def _capture_delivery_gap(self, payload, borrowed):
        with self._control_lock:
            handles = self._material_captures.handles()
            if self._checkpoint_handle is not None and not self._checkpoint_saved:
                handles += (self._checkpoint_handle,)
            gaps = tuple(gap for handle in handles for gap in handle.gaps
                if all(payload[name] == gap.stream[name] for name in
                    ('edge_id', 'producer_partition', 'target_partition', 'route_epoch')))
        for gap in gaps:
            hold = None if borrowed is None else borrowed.retain()
            try:
                gap.adopt(payload, hold)
            except BaseException:
                if hold is not None:
                    hold.close()
                raise
        if gaps:
            with self._control_lock:
                self._checkpoint_generation += 1
            self._wake_checkpoint()

    def _emit_checkpoint_released(self, command, work):
        self._mailbox.send(self._event('checkpoint_released',
            work_binding=(work, command.assignment_epoch),
            payload=dict(cut_id=command.cut_id, capture_id=command.capture_id)))

    def _request_checkpoint_release(self, cut_id, commit_id):
        handle = self._checkpoint_handle
        if handle is None or handle.command.cut_id != cut_id:
            return
        if not self._checkpoint_saved:
            raise _dataflow_error('FENCED', 'Receipt cannot release a still-running checkpoint save')
        previous = self._checkpoint_release_requested
        if previous is not None and previous != commit_id:
            raise _dataflow_error('INVALID_CONTRACT', 'Conflicting receipt for a fixed capture')
        self._checkpoint_release_requested = commit_id
        self._wake_checkpoint()

    def _release_checkpoint_handle(self):
        handle = self._checkpoint_handle
        if handle is None or self._checkpoint_release_requested is None:
            return
        if self._checkpoint_saver.busy or not self._checkpoint_saved:
            raise _dataflow_error('CAPACITY_PENDING', 'Checkpoint handle still owns an actual save call')
        # Keep only the already bounded original identities for notification
        # retries. No released handle or material becomes a second authority.
        released_members = ((handle.command, handle.work),)
        handle.close_roots()
        handle.services.store.close()
        self._frame_workspace.release_capture(handle.command.capture_id)
        with self._work_condition:
            self._checkpoint_released = (handle.command, handle.work, self._checkpoint_release_requested,
                                         self._checkpoint_receipt_prefix, released_members)
            self._checkpoint_handle = self._checkpoint_command = None
            self._checkpoint_release_requested = None
            self._checkpoint_receipt_prefix = None
            self._checkpoint_retained_bytes = 0
            self._checkpoint_waiting = self._checkpoint_saved = False
            self._work_condition.notify_all()
        for command, work in released_members:
            self._emit_checkpoint_released(command, work)

    def _pump_checkpoint(self):
        with self._checkpoint_pump_lock:
            if not self._checkpoint_cleanup:
                self._pump_checkpoint_locked()

    def _pump_checkpoint_locked(self):
        operator = self._operator_checkpoint_work
        if operator is not None:
            operator.poll()
            return
        with self._control_lock:
            accepted = self._checkpoint_command
            if accepted is not None and not self._checkpoint_saved and time.monotonic() >= accepted[1]:
                raise _dataflow_error('DEADLINE_EXCEEDED',
                    'Original checkpoint capture or save has not left its bounded resource wait')
        self._material_captures.install()
        saver = self._checkpoint_saver
        if saver is None:
            return
        finished = saver.take_completed()
        if finished is not None:
            handle, contribution, error = finished
            self._emit_gap_adoptions(handle)
            if handle.command.role == 'material_only':
                with self._work_condition:
                    self._material_captures.complete(handle, contribution, error)
            elif error is not None:
                if getattr(error, 'code', None) == 'CAPACITY_PENDING' and not handle.save_roots:
                    self._checkpoint_waiting = ('memory' if error.context.get('checkpoint_memory_pending') else 'gap')
                else:
                    raise error
            else:
                from demiflow.execution.contracts.dataflow_codec import encode_wire
                from demiflow.execution.contracts.dataflow import CutContribution
                if type(contribution) is not CutContribution:
                    raise _dataflow_error('FENCED', 'Original saver must return one active-work contribution')
                else:
                    raw = encode_wire(contribution, type_name='CutContribution', bounds=handle.services.bounds)
                    self._snapshot_contributions[handle.command.cut_id] = contribution
                    self._mailbox.send(self._event('checkpoint_saved', work_binding=handle.work_binding,
                        payload=dict(cut_id=handle.command.cut_id, capture_id=handle.command.capture_id,
                            boundary_digest=handle.boundary_digest, contribution_wire=raw.decode())))
                self._checkpoint_saved = True
                self._checkpoint_waiting = False
            with self._work_condition:
                self._work_condition.notify_all()
        self._material_captures.release()
        with self._work_condition:
            self._material_captures.schedule()
            if self._checkpoint_handle is not None:
                self._emit_gap_adoptions(self._checkpoint_handle)
            if (self._checkpoint_waiting and not saver.busy and not self._cancel_event.is_set()
                    and self._storage_pause is None
                    and (self._checkpoint_waiting in ('storage', 'saver') or self._checkpoint_generation > self._checkpoint_submitted_generation
                         or self._checkpoint_waiting == 'memory' and
                         self._checkpoint_memory_generation > self._checkpoint_submitted_memory)):
                self._checkpoint_waiting = False
                self._checkpoint_submitted_generation = self._checkpoint_generation
                self._checkpoint_submitted_memory = self._checkpoint_memory_generation
                saver.submit(self._checkpoint_handle)
        self._release_checkpoint_handle()

    def _serve_work(self):
        try:
            while True:
                slots = self._execution_slots
                due = slots.next_wakeup() if slots is not None else None
                operator = self._operator_checkpoint_work
                operator_due = None if operator is None or self._checkpoint_cleanup else operator.next_wakeup()
                if operator_due is not None:
                    due = operator_due if due is None else min(due, operator_due)
                accepted = self._checkpoint_command
                if accepted is not None and not self._checkpoint_saved and not self._checkpoint_cleanup:
                    due = accepted[1] if due is None else min(due, accepted[1])
                material_due = None if self._checkpoint_cleanup else self._material_captures.due()
                if material_due is not None:
                    due = material_due if due is None else min(due, material_due)
                with self._work_condition:
                    self._work_condition.wait_for(
                        lambda: (self._pending_work_command is not None and not self._cancel_event.is_set()
                                 and self._storage_pause is None) or self._service_stop
                                or self._execution_dirty.is_set() or self._transport_dirty.is_set()
                                or self._checkpoint_dirty.is_set() or self._storage_dirty.is_set(),
                        timeout=None if due is None else max(0, due - time.monotonic()))
                    cancelled = self._cancel_event.is_set()
                    pending = self._pending_work_command
                    transport_dirty = self._transport_dirty.is_set()
                    self._execution_dirty.clear()
                    self._transport_dirty.clear()
                    self._checkpoint_dirty.clear()
                    self._storage_dirty.clear()
                # Returning business codec room wakes the checkpoint saver,
                # not transport readiness. Relaying every such service turn
                # back to the runner creates an empty-poll feedback loop.
                # Original transport/native notifications and actual releases
                # still wake it, including notifications racing this drain.
                self._drain_transport(notified=transport_dirty)
                self._pump_checkpoint()
                self._pump_storage_pause()
                if self._service_stop:
                    return
                if cancelled:
                    continue
                if pending is None or self._storage_pause is not None:
                    self._pump_execution_control()
                    continue
                with self._work_service_operation_lock:
                    if self._cancel_event.is_set():
                        continue
                    kind, args = pending[:2]
                    if kind == 'assign_work':
                        work, epoch, restore_ref, whole_inputs = args
                        self.start_work(work, assignment_epoch=epoch, restore_ref=restore_ref, whole_inputs=whole_inputs)
                    else:
                        work_id, epoch, completion_ref = args
                        self.finish_work(work_id, assignment_epoch=epoch, completion_ref=completion_ref)
        except BaseException as error:
            with self._work_condition:
                binding = self._work_binding
                self._state = 'failed'
            if not self._cancel_event.is_set():
                from demiflow.execution.contracts.dataflow_failures import failure_payload
                self._mailbox.send(self._event('failure', payload=failure_payload(error, builtin_base=True),
                                              work_binding=binding))

    def _publish_work_started(self, event):
        with self._work_condition:
            if (self._cancel_event.is_set() or self._state != 'started' or self._work_binding is None
                    or (event.work_id, event.assignment_epoch)
                    != (self._work_binding[0].work_id, self._work_binding[1])):
                raise _dataflow_error('FENCED', 'Runner startup lost its original work binding')
            self._work_started_event = event
        self._mailbox.send(event)

    def _mark_work_finished(self, binding):
        with self._work_condition:
            if self._cancel_event.is_set() or self._state != 'started' or binding != self._work_binding:
                raise _dataflow_error('FENCED', 'Natural completion lost its original work binding')
            self._state = 'waiting_accept'

    def _accept_work_completion(self, command):
        from demiflow.execution.contracts.dataflow import ArtifactRef, WorkCompletion, WORK_COMPLETION_MEDIA

        chunk_command = 'schema' in command
        receipt = None
        if chunk_command:
            from demiflow.execution.contracts.chunk_control import decode_chunk_completion_acceptance
            ref, receipt = decode_chunk_completion_acceptance(command, bounds=self._instance_services.bounds)
        else:
            if (set(command) != {'kind', 'work_id', 'assignment_epoch', 'completion_ref'}
                    or type(command['work_id']) is not str or type(command['assignment_epoch']) is not int
                    or not 0 < command['assignment_epoch'] < 2**63
                    or type(command['completion_ref']) is not dict):
                raise _dataflow_error('INVALID_CONTRACT', 'Work completion acceptance has an unexpected shape')
            try:
                ref = ArtifactRef(**command['completion_ref'])
            except (TypeError, ValueError) as exc:
                raise _dataflow_error('INVALID_CONTRACT', 'Invalid accepted completion reference') from exc
            if ref.media_type != WORK_COMPLETION_MEDIA:
                raise _dataflow_error('INVALID_CONTRACT', 'Acceptance does not name a whole work completion')
        accepted = (command['work_id'], command['assignment_epoch'], ref)
        with self._work_condition:
            if self._last_released is not None and accepted[:2] == self._last_released[0][:2]:
                previous = self._last_released
                if (accepted != previous[0] or chunk_command != (len(previous) == 3)
                        or chunk_command and receipt != previous[2]):
                    raise _dataflow_error('INVALID_CONTRACT', 'Released work acceptance changed the original reference')
                replay = previous[1]
            else:
                work, epoch = self._work_binding or (None, None)
                if (self._cancel_event.is_set() or work is None
                        or accepted[:2] != (work.work_id, epoch)):
                    raise _dataflow_error('FENCED', 'Completion acceptance has no current original binding')
                if chunk_command != (work.chunk is not None):
                    raise _dataflow_error('INVALID_CONTRACT', 'Completion acceptance changed its original work mode')
                runner = getattr(self, '_runner', None)
                pending = getattr(runner, '_pending_completion_ref', None)
                if pending is None:
                    raise _dataflow_error('CAPACITY_PENDING', 'Worker has no retained completion yet')
                expected = pending
                if chunk_command:
                    policy = self._physical.chunk_policies.get(work.chunk.domain_id)
                    if policy is None:
                        raise _dataflow_error('FENCED', 'Accepted chunk lacks its sealed policy')
                    if policy.handoff_mode == 'memory_incremental':
                        expected = getattr(runner, '_pending_completion_digest', None)
                        if type(pending) is not WorkCompletion or type(ref) is not str or expected is None:
                            raise _dataflow_error('INVALID_CONTRACT', 'Memory acceptance lacks original encoded completion')
                    elif type(pending) is not ArtifactRef or type(ref) is not ArtifactRef or receipt is None:
                        raise _dataflow_error('INVALID_CONTRACT', 'Durable acceptance lacks original completed custody')
                if ref != expected:
                    raise _dataflow_error('INVALID_CONTRACT', 'Completion acceptance changed the original reference')
                active = self._accepted_completion
                if active is not None:
                    if active[0] != accepted or chunk_command and active[2] != receipt:
                        raise _dataflow_error('INVALID_CONTRACT', 'In-flight work acceptance changed original custody')
                    return
                if self._state != 'waiting_accept':
                    raise _dataflow_error('CAPACITY_PENDING', 'Worker has not published the completed work')
                queued = self._pending_work_command
                if queued is None:
                    queued = ('work_completion_accepted', accepted, time.monotonic() + self._timeout_ms / 1000)
                    self._pending_work_command = queued + (receipt,) if chunk_command else queued
                    self._work_condition.notify_all()
                elif (queued[:2] != ('work_completion_accepted', accepted)
                      or chunk_command != (len(queued) == 4)
                      or chunk_command and queued[3] != receipt):
                    raise _dataflow_error('INVALID_CONTRACT', 'Pending work acceptance changed original custody')
                return
        self._mailbox.send(replay)

    def finish_work(self, work_id, *, assignment_epoch, completion_ref):
        from demiflow.execution.contracts.dataflow import ArtifactReply
        from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
        from demiflow.execution.contracts.recovery_contract import identity
        from demiflow.execution.exchange.dataflow_channels import close_channels

        accepted = (work_id, assignment_epoch, completion_ref)
        with self._work_condition:
            if self._storage_pause is not None:
                return  # Do not start cleanup storage I/O during a pause.
            if self._material_captures.needs_receiver():
                return  # Accepted selection must install before this receiver disappears.
            binding = self._work_binding
            pending = self._pending_work_command
            if (threading.current_thread() is not self._work_start_thread or self._state != 'waiting_accept'
                    or binding is None or (binding[0].work_id, binding[1]) != accepted[:2]
                    or pending is None or pending[:2] != ('work_completion_accepted', accepted)):
                raise _dataflow_error('FENCED', 'Work release has no original accepted service binding')
            deadline = pending[2]
            chunk_work = binding[0].chunk is not None
            if chunk_work != (len(pending) == 4):
                raise _dataflow_error('FENCED', 'Work release lacks its original versioned custody')
            receipt = pending[3] if chunk_work else None
            self._pending_work_command = None
            self._accepted_completion = (accepted, deadline, receipt) if chunk_work else (accepted, deadline)
            runner = self._runner
            self._state = 'releasing'
            self._admit_open = False
        runner.await_work_release(deadline=deadline)
        self._business_owner.drain_cleanup(deadline=deadline)
        if self._cancel_event.is_set():
            raise _dataflow_error('CANCELLED', 'Original work was cancelled before cleanup')
        for cut_receipt in runner.take_completion_receipts():
            self.accept_receipt(cut_receipt['commit_id'], cut_id=cut_receipt['cut_id'])
        store = self._services.store
        kernels = tuple(self._kernels.items())
        for key, kernel in kernels:
            with source_run_scope(self._source_run):
                kernel.close(cancel=False, deadline=deadline)
                aclose = getattr(kernel, 'aclose', None)
                if aclose is not None:
                    aclose()
            del self._kernels[key]
        self._business_owner.call('runner-close', lambda: runner.close(cancel=False, deadline=deadline),
                                  deadline=deadline)
        if self._operator_checkpoint_work is not None:
            if not self._checkpoint_pump_lock.acquire(timeout=max(0, deadline - time.monotonic())):
                raise _dataflow_error('DEADLINE_EXCEEDED', 'Operator checkpoint still owns its original control pump')
            try:
                self._operator_checkpoint_work.close(deadline=deadline)
                self._operator_checkpoint_work = self._checkpoint_saver = None
            finally:
                self._checkpoint_pump_lock.release()
        self._close_sources(deadline=deadline)
        self._business_owner.close(deadline=deadline)
        self._business_owner = None
        self._peer.set_local_receiver(None)
        self._drain_transport()
        if self._peer.unpublished_outputs((work_id, assignment_epoch)):
            raise _dataflow_error('CAPACITY_PENDING', 'Original work still owns an unpublished output buffer')
        if self._channels.outstanding_leases():
            raise _dataflow_error('CAPACITY_PENDING', 'Original channel still owns delivery credit')
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            raise _dataflow_error('DEADLINE_EXCEEDED', 'Work cleanup exceeded its original deadline')
        close_channels(self._channels, reason='work finished', deadline_ms=remaining_ms)
        if self._channels.buffered_bytes:
            raise _dataflow_error('CAPACITY_PENDING', 'Original channel still owns buffer resources')
        if chunk_work:
            from .chunk_completion import release_chunk_completion
            release_chunk_completion(self, binding, runner, completion_ref, receipt)
        else:
            reply = store.release_closure(completion_ref, owner=runner._completion_owner)
            if type(reply) is not ArtifactReply or reply.present is not None or reply.charged_bytes != 0:
                raise _dataflow_error('UNKNOWN_EFFECT', 'Original work completion release is unconfirmed')
        if self._execution_slots is not None:
            self._execution_slots.close_work(binding[0], assignment_epoch=binding[1])
            self._prune_execution_ports()
        self._services.journal.close_work()
        store.close()
        with self._control_lock:
            if self._cancel_event.is_set():
                raise _dataflow_error('CANCELLED', 'Original work was cancelled during release')
            if time.monotonic() >= deadline:
                raise _dataflow_error('DEADLINE_EXCEEDED', 'Work release exceeded its original deadline')
            operation_id = identity(['work-released-v1', self.assignment.run_id, self.assignment.action_id,
                self.assignment.lease.allocation_id, self.assignment.lease.boot_id, work_id,
                assignment_epoch, completion_ref if type(completion_ref) is str else completion_ref.digest])
            payload = ({'completion_ref': None, 'completion_digest': completion_ref}
                       if type(completion_ref) is str else {'completion_ref': artifact_reference_fields(completion_ref)})
            if chunk_work and type(completion_ref) is not str:
                payload['completion_digest'] = None
            event = self._event('work_released', payload=payload,
                                operation_id=operation_id, work_binding=binding)
            owner = (work_id, assignment_epoch)
            outstanding = {cut: value for cut, value in self._last_work_receipts.items() if value[1] is None}
            outstanding.update((cut, (owner, None)) for cut in self._snapshot_contributions)
            if self._checkpoint_handle is not None and self._checkpoint_handle.work.work_id == work_id:
                outstanding[self._checkpoint_handle.command.cut_id] = (owner, None)
            if len(outstanding) > self._max_pending:
                raise _dataflow_error('CAPACITY_PENDING', 'Original cut receipts still occupy the Worker')
            room = self._max_pending - len(outstanding)
            history = ((cut, (owner, commit)) for cut, commit in reversed(self._receipts.items()))
            outstanding.update(islice(history, room))
            self._last_work_receipts = outstanding
            self._last_delivery_acks = runner._settled_delivery_acks
            self._transport_routes = {key: value for key, value in self._transport_routes.items()
                                      if key[:2] != (work_id, assignment_epoch)}
            if self._transport.direct is not None:
                self._peer.control.retire()
                self._transport.direct = None
            self._transport_inputs = {key: value for key, value in self._transport_inputs.items()
                                      if key[:2] != (work_id, assignment_epoch)}
            self._snapshot_contributions.clear()
            self._pending_cuts.clear()
            self._receipts.clear()
            self._released_cuts.clear()
            self._restored_cursors.clear()
            self._restored_states.clear()
            from .operator_restore import release
            release(self)
            self._restore_contribution = None
            self._restored_boundary = None
            self._restored_source_frontier = None
            self._restored_checkpoint_deliveries = frozenset()
            self._work_source_splits = ()
            self._node_specs = {}
            self._kernel_specs = {}
            self._snapshot_by_source = {}
            self._input_specs = tuple(self.assignment.inputs)
            self._output_specs = tuple(self.assignment.outputs)
            self._work_restore_ref = None
            self._work_started_event = None
            self._effect_refs.clear()
            self._prepared_sinks.clear()
            self._relational_regions.clear()
            self._channels = None
            del self._runner, self._source_run, self._finite_services
            self._services = self._instance_services
            self._process_owner.poll_retired()
            from .whole_inputs import release_whole_inputs
            release_whole_inputs(self)
            self._work_binding = self._accepted_completion = None
            self._last_released = (accepted, event, receipt) if chunk_work else (accepted, event)
            self._last_released_work = binding[0]
            self._state = 'loaded'
        self._mailbox.send(event)

    def receive(self, command):
        from demiflow.execution.contracts.transport import validate_transport_business_command
        validate_transport_business_command(command, bounds=self._instance_services.bounds)
        kind = command.get('kind')
        if kind in ('checkpoint_storage_pause', 'checkpoint_storage_resume'):
            return self._receive_storage_control(command)
        if kind == 'checkpoint_capture':
            return self._request_checkpoint_capture(command)
        if kind == 'checkpoint_frontier':
            return self._receive_checkpoint_frontier(command)
        if kind == 'checkpoint_gap_adopt':
            return self._receive_checkpoint_gap_adopt(command)
        if kind == 'receipt' and 'capture_id' in command:
            from demiflow.execution.contracts.checkpoint_control import decode_checkpoint_receipt
            command = decode_checkpoint_receipt(command, bounds=self._instance_services.bounds)
            with self._control_lock:
                if self._material_captures.receipt(command):
                    return
                handle, released = self._checkpoint_handle, self._checkpoint_released
                if handle is not None and command['capture_id'] == handle.command.capture_id:
                    if (command.get('cut_id'), command.get('work_id'), command.get('assignment_epoch')) != (
                            handle.command.cut_id, handle.work.work_id, handle.command.assignment_epoch):
                        raise _dataflow_error('FENCED', 'Receipt differs from its fixed checkpoint capture')
                    if (not self._checkpoint_saved or handle.command.role == 'business'
                            and handle.saved.get('next_prefix') != command['next_prefix']):
                        raise _dataflow_error('FENCED', 'Receipt prefix differs from the actual saved local boundary')
                    if self._checkpoint_receipt_prefix not in (None, command['next_prefix']):
                        raise _dataflow_error('FENCED', 'Repeated receipt changed its confirmed prefix')
                    self._checkpoint_receipt_prefix = command['next_prefix']
                    if handle.command.role == 'material_only':
                        # This authenticated receipt retires selected material
                        # only. It cannot advance the successor work's prefix.
                        self._request_checkpoint_release(command['cut_id'], command['commit_id'])
                        return
                elif released is not None and command['capture_id'] == released[0].capture_id:
                    old, work, commit, prefix, released_members = released
                    if (command.get('cut_id'), command.get('work_id'), command.get('assignment_epoch'),
                            command.get('commit_id')) != (old.cut_id, work.work_id, old.assignment_epoch, commit):
                        raise _dataflow_error('FENCED', 'Repeated receipt changed its retired capture')
                    if command['next_prefix'] != prefix:
                        raise _dataflow_error('FENCED', 'Repeated receipt changed its retired prefix')
                    for member_command, member_work in released_members:
                        self._emit_checkpoint_released(member_command, member_work)
                    return
                else:
                    raise _dataflow_error('FENCED', 'Receipt has no original checkpoint capture')
        if kind == 'bind_transport':
            return self._bind_transport(command)
        if kind == 'deliver_local':
            return self._receive_local_delivery(command)
        if kind in ('prepare_peer_control', 'prepare_transport_probe', 'check_transport_probe',
                    'finish_transport_probe', 'retire_transport_peer'):
            return self._transport_instance_command(command)
        if kind == 'ack' and command.get('phase') in ('input_admitted', 'release_body'):
            if self._transport is None:
                raise _dataflow_error('FENCED', 'Transport acknowledgement precedes physical load')
            self._transport.acknowledge(command)
            return
        if kind == 'execution_share_wakeup' or (kind == 'share_reclaim' and 'command' in command):
            self._receive_execution_share_notice(command)
            return
        if kind == 'share_reclaim':
            self._instance_services.journal.receive_request_share_reclaim(command)
            return
        if kind == 'request_share_wakeup':
            self._instance_services.journal.receive_request_share_wakeup(command)
            return
        if kind == 'assign_work':
            self._start_work(command)
            return
        if kind == 'activate_routes':
            with self._control_lock:
                if (command['work_id'], command['assignment_epoch']) != self._waiting_routes:
                    raise _dataflow_error('FENCED', 'Route activation requires its original waiting work')
                self._waiting_routes = None
                self._runner.wake()
            return
        if kind == 'work_completion_accepted':
            self._accept_work_completion(command)
            return
        if kind == 'renew_lease':
            assignment = self.assignment
            if any(command.get(key) != getattr(assignment, key) for key in ('run_id', 'attempt', 'fence')):
                raise _dataflow_error('FENCED', 'Lease renewal belongs to another run/attempt')
            return self._instance_services.journal.renew_lease(command)
        with self._control_lock:
            runner = getattr(self, '_runner', None)
            work, epoch = self._work_binding or (None, None)
            supplied = (command.get('work_id'), command.get('assignment_epoch'))
            if kind == 'receipt':
                cut_id, commit_id = command.get('cut_id'), command.get('commit_id')
                if type(cut_id) is not str or not cut_id or type(commit_id) is not str or not commit_id:
                    raise _dataflow_error('INVALID_CONTRACT', 'Receipt requires the original cut and commit')
                if cut_id in self._last_work_receipts:
                    owner, previous = self._last_work_receipts[cut_id]
                    if supplied != owner or type(supplied[1]) is not int:
                        raise _dataflow_error('FENCED', 'Late receipt differs from its original work')
                    if previous is not None and previous != commit_id:
                        raise _dataflow_error('INVALID_CONTRACT', 'Conflicting receipt for a released work')
                    self._request_checkpoint_release(cut_id, commit_id)
                    self._last_work_receipts[cut_id] = (owner, commit_id)
                    return
                if cut_id not in self._snapshot_contributions and cut_id not in self._released_cuts:
                    raise _dataflow_error('FENCED', 'Receipt does not name an original worker contribution')
            expected = (work.work_id, epoch) if work is not None else (None, None)
            if (kind == 'ack' and self._last_released is not None and type(supplied[1]) is int
                    and supplied == self._last_released[0][:2]
                    and type(command.get('delivery_id')) is str
                    and command.get('phase') in self._last_delivery_acks.get(command['delivery_id'], ())):
                return
            if supplied != expected or (work is not None and type(supplied[1]) is not int):
                raise _dataflow_error('FENCED', 'Business command differs from the assigned work')
            if kind == 'receipt' and runner is not None and runner._pending_completion_ref is not None:
                self.accept_receipt(commit_id, cut_id=cut_id)
                return
            if runner is None:
                raise _dataflow_error('FENCED', 'Business input before work startup')
        runner.receive(command)

    def receive_local(self, command):
        """The authenticated local carrier may only enter the original queue."""
        if command.get('kind') != 'data':
            raise _dataflow_error('INVALID_CONTRACT', 'Local enqueue requires an original data delivery')
        self.receive(command)

    def _receive_local_delivery(self, command):
        if self._transport is None or not self._transport.authorize_local_delivery(command):
            return
        with self._control_lock:
            runner = getattr(self, '_runner', None)
            work, epoch = self._work_binding or (None, None)
            current = (work.work_id, epoch) if work is not None else (None, None)
            usable = (current == (command['producer_work_id'], command['producer_assignment_epoch'])
                      and self._state == 'started' and runner is not None
                      and not self._cancel_event.is_set())
        if usable:
            # A business pause cannot let this body overtake an earlier local
            # delivery already queued on the same original producer. Its
            # runner advances published transport even while business stops.
            runner.receive(command)
            return
        self._deliver_local(command, direct=False)

    def _deliver_local(self, command, *, direct):
        from demiflow.execution.contracts.transport import endpoint_from_document
        from demiflow.execution.exchange.dataflow_transport import deliver_local
        if not self._transport.authorize_local_delivery(command):
            return
        payload = dict(command['payload'], kind='data', work_id=command['receiver_work_id'],
                       assignment_epoch=command['receiver_assignment_epoch'])
        return deliver_local(payload, producer=self._peer,
            receiver=endpoint_from_document(command['receiver']),
            deadline_ms=self._timeout_ms, direct=direct)

    def _bind_transport(self, command):
        from demiflow.execution.contracts.transport import decode_transport_binding
        _, producer, receiver, shared_allowed, routes = decode_transport_binding(command)
        with self._control_lock:
            if self._peer is None or self._closed:
                raise _dataflow_error('FENCED', 'Transport binding requires a live physical Worker')
            lease = self.assignment.lease
            local = (lease.allocation_id, lease.boot_id)
            is_producer = (producer.allocation_id, producer.boot_id) == local
            is_receiver = receiver is not None and (receiver.allocation_id, receiver.boot_id) == local
            limits = command.get('control_limits')
            if limits is not None:
                from demiflow.execution.contracts.dataflow import _json_map, thaw_json
                limits = _json_map(thaw_json(limits), 'transport driver control')
                if self._driver_control_limits is not None and self._driver_control_limits != limits:
                    raise _dataflow_error('FENCED', 'Transport binding changed the original driver control capacity')
            if receiver is None:
                if not is_producer:
                    raise _dataflow_error('FENCED', 'Transport endpoint belongs to another physical Worker')
                self._peer.bind_endpoint(producer)
                if limits is not None:
                    self._driver_control_limits = limits
                return
            if not (is_producer or is_receiver):
                raise _dataflow_error('FENCED', 'Transport pair does not contain this physical Worker')
            if self._peer.endpoint != (producer if is_producer else receiver):
                raise _dataflow_error('FENCED', 'Transport pair changes the installed endpoint')
            terminal_reader = receiver.controller_id is not None
            if terminal_reader:
                assigned = {occ for stage in self.assignment.stages for occ in stage.occurrences}
                # The same action controller also saves original completed
                # memory-chunk material after logical work release. Its read
                # pair is physical; capture/P and exact completion ownership
                # are checked by the original registered driver saver.
                chunk_reader = any(policy.handoff_mode == 'memory_incremental'
                    and assigned.intersection(policy.occurrences)
                    for policy in self._physical.chunk_policies.values())
                # Physical read permission precedes work construction. The
                # sealed assignment/graph proves this instance can own the
                # terminal; no current work or direct route is manufactured.
                if (not is_producer or routes
                        or not chunk_reader and not any(node.kind == 'terminal' and node.occurrence_id in assigned
                                                       for node in self._graph.nodes)):
                    raise _dataflow_error('FENCED', 'Control reader has no assigned terminal or memory-chunk material')
                if (self._terminal_transport is not None
                        and self._terminal_transport != (receiver, shared_allowed)):
                    raise _dataflow_error('FENCED', 'Terminal reader changed its original physical binding')
            work, epoch = self._work_binding or (None, None)
            current = (work.work_id, epoch) if work is not None else (None, None)
            additions = {}
            inputs = {}
            for route in routes:
                prefix = 'producer' if is_producer else 'receiver'
                if (route[prefix + '_work_id'], route[prefix + '_assignment_epoch']) != current:
                    raise _dataflow_error('FENCED', 'Transport route differs from current authorized work')
                specs = self._output_specs if is_producer else self._input_specs
                spec = next((item for item in specs if item.edge_id == route['edge_id']), None)
                if (spec is None or spec.route_epoch != route['route_epoch']
                        or route['target_partition'] not in spec.consumer_partitions
                        or is_producer and work.partition_id not in spec.producer_partitions
                        or is_receiver and work.partition_id != route['target_partition']):
                    raise _dataflow_error('FENCED', 'Transport route exceeds its sealed physical edge')
                from demiflow.execution.contracts.transport_requirements import validate_transport_pair
                validate_transport_pair(spec.transport_requirement, producer, receiver, shared_allowed=shared_allowed)
                if 'producer_partition' in route:
                    if (route['producer_partition'] not in spec.producer_partitions
                            or is_producer and route['producer_partition'] != work.partition_id):
                        raise _dataflow_error('FENCED', 'Transport producer partition differs from its original work')
                    if is_receiver:
                        key = (work.work_id, epoch, route['edge_id'], producer.identity)
                        value = (route, producer, shared_allowed)
                        if key in self._transport_inputs and self._transport_inputs[key] != value:
                            raise _dataflow_error('FENCED', 'Transport input changed its original producer')
                        inputs[key] = value
                if is_producer:
                    key = (route['producer_work_id'], route['producer_assignment_epoch'],
                           route['edge_id'], route['target_partition'], route['route_epoch'])
                    value = (route, receiver, shared_allowed)
                    if key in self._transport_routes and self._transport_routes[key] != value:
                        raise _dataflow_error('FENCED', 'Transport route changed its original receiver')
                    additions[key] = value
            if (len(set(self._transport_routes) | set(additions))
                    + len(set(self._transport_inputs) | set(inputs)) > self._max_pending):
                raise _dataflow_error('BUDGET_EXCEEDED', 'Transport routes exceed physical control bound')
            self._peer.bind_peer(receiver if is_producer else producer, shared_allowed=shared_allowed)
            if terminal_reader:
                self._terminal_transport = (receiver, shared_allowed)
            if limits is not None:
                self._driver_control_limits = limits
            if 'peer_grant' in command:
                from .peer_delivery import PeerDeliveries
                if (self._physical.operator_checkpoint is None or work is None or work.chunk is not None
                        or not self._wait_routes or (self._waiting_routes is None and self._transport.direct is None)):
                    raise _dataflow_error('FENCED', 'Direct streams require independent whole work')
                other = receiver if is_producer else producer
                from ..contracts.transport import SINGLE_ROUTE_BINDING
                route = routes[0] if command['schema'] == SINGLE_ROUTE_BINDING else None
                self._peer.bind_control(command['peer_grant'], command['peer_address'], other,
                                        sender=is_producer, route=route, binding=routes)
                if self._transport.direct is None:
                    self._transport.direct = PeerDeliveries(self._transport)
                self._transport.direct.bind(routes, other, command['peer_grant'], sender=is_producer)
                self._runner._direct = self._transport.direct
            self._transport_routes.update(additions)
            self._transport_inputs.update(inputs)

    def _transport_instance_command(self, command):
        from demiflow.execution.contracts.transport import decode_transport_instance_command
        _, method, kwargs = decode_transport_instance_command(command)
        with self._control_lock:
            if self._peer is None or self._closed:
                raise _dataflow_error('FENCED', 'Transport operation requires a live physical Worker')
            peer = self._peer
        return getattr(peer, method)(**kwargs)

    def _receive_execution_share_notice(self, command):
        from demiflow.execution.contracts.execution_shares import (
            decode_worker_execution_share_notice, ExecutionShareReclaim,
        )

        binding, occurrence, notice = decode_worker_execution_share_notice(
            command, bounds=self._instance_services.bounds)
        with self._control_lock:
            assignment = self.assignment
            if (assignment is None or any(getattr(binding, name) != getattr(assignment, name)
                    for name in ('run_id', 'attempt', 'fence', 'action_id'))
                    or (binding.allocation_id, binding.boot_id)
                    != (assignment.lease.allocation_id, assignment.lease.boot_id)):
                raise _dataflow_error('FENCED', 'Execution notice belongs to another physical Worker')
            slots = self._execution_slots
            if slots is None:
                raise _dataflow_error('FENCED', 'Execution notice has no sealed local slot owner')
        # Reclaim can name an earlier work which originally acquired a grant.
        # Wakeup can only retry the exact WAIT in the manager's current work.
        work_key = (binding.work_id, binding.assignment_epoch)
        if type(notice) is ExecutionShareReclaim:
            slots.receive_reclaim(notice, work_key=work_key, occurrence_id=occurrence)
        else:
            slots.receive_wakeup(notice, work_key=work_key, occurrence_id=occurrence)

    def step(self, *, max_records, deadline_ms):
        # Control may cancel while a business call runs; never hold its lock
        # across user code, and never read input before activation/after cancel.
        if (type(max_records) is not int or not 0 < max_records < 2**63
                or type(deadline_ms) is not int or not 0 < deadline_ms < 2**63):
            raise _dataflow_error('INVALID_CONTRACT', 'Worker step requires bounded positive limits')
        with self._control_lock:
            if self._cancel_event.is_set():
                raise _dataflow_error('CANCELLED', 'business execution cancelled')
            if self._state not in ('loaded', 'restored', 'started', 'draining'):
                raise _dataflow_error('FENCED', 'business step requires activation')
            runner = getattr(self, '_runner', None)
            if runner is None or self._work_binding is None:
                if self._work_start_thread is None:
                    raise _dataflow_error('FENCED', 'business step requires physical assignment')
                from demiflow.execution.contracts.dataflow import WorkerStep
                return WorkerStep(processed=0, blocked=True, end_of_input=False, events=())
        with source_run_scope(self._source_run):
            return runner.step(max_records=max_records, deadline_ms=deadline_ms)

    # ---- B008 accept_receipt ----
    def accept_receipt(self, commit_id: str, *, cut_id: str) -> None:
        with self._control_lock:
            if not commit_id or not cut_id:
                raise _dataflow_error("INVALID_CONTRACT", "receipt needs commit_id and cut_id")
            if cut_id in self._released_cuts:
                if self._receipts.get(cut_id) not in (None, commit_id):
                    raise _dataflow_error("INVALID_CONTRACT", "conflicting receipt for cut",
                                          context={"cut_id": cut_id})
                self._request_checkpoint_release(cut_id, commit_id)
                return
            if cut_id not in self._snapshot_contributions:
                raise _dataflow_error("INVALID_CONTRACT", "receipt for an unknown cut",
                                      context={"cut_id": cut_id})
            if cut_id in self._receipts and self._receipts[cut_id] != commit_id:
                raise _dataflow_error("INVALID_CONTRACT", "conflicting receipt for cut",
                                      context={"cut_id": cut_id})
            self._request_checkpoint_release(cut_id, commit_id)
            self._receipts[cut_id] = commit_id
            self._released_cuts.add(cut_id)
            self._snapshot_contributions.pop(cut_id, None)

    # ---- B009 cancel ----
    def cancel(self, reason: str, *, deadline_ms: int) -> None:
        if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
            raise _dataflow_error("INVALID_CONTRACT", "cancel deadline must be positive")
        with self._control_lock:
            if self._closed:
                return
            # Cancel is followed by a generic K3 Drain during cleanup. Keep
            # the original reason, just as AsyncInstance does: neither revoke
            # admitted effect drain nor upgrade an earlier ordinary abort.
            if self._cancel_reason is None:
                self._cancel_reason = reason
            kernels = tuple(self._kernels.values())
            self._admit_open = False
            self._cancel_event.set()
            if self._pending_work_command is not None and self._pending_work_command[0] == 'assign_work':
                self._pending_work_command = None
            self._work_condition.notify_all()
            if hasattr(self, "_runner"):
                self._runner.wake()
            if self._state in ("starting", "started", "restored", "loaded"):
                self._state = "draining"
        if self._execution_slots is not None:
            self._execution_slots.close_admission()
        for kernel in kernels:
            stop = getattr(kernel, 'request_stop', None)
            if stop is not None:
                stop(self._cancel_reason)

    # ---- B010 close ----
    def close(self) -> None:
        deadline = time.monotonic() + self._timeout_ms / 1000
        with self._control_lock:
            if self._closed:
                return
            if self._closing:
                raise _dataflow_error('CAPACITY_PENDING', 'Physical Worker cleanup is already in progress', retryable=True)
            self._closing = True
            starter = self._work_start_thread
            if self._physical_close_cancelled is None:
                self._physical_close_cancelled = self._cancel_event.is_set()
            actual_cancel = self._physical_close_cancelled or self._cancel_reason is not None
            self._cancel_event.set()
            self._work_condition.notify_all()
            if hasattr(self, '_runner'):
                self._runner.wake()
        try:
            self._close_physical_resources(deadline=deadline, starter=starter, actual_cancel=actual_cancel)
        except BaseException:
            with self._control_lock:
                self._state = 'cleanup_failed'
            raise
        else:
            from .whole_inputs import release_whole_inputs
            release_whole_inputs(self)
            from .restore_index import release_restore_index
            release_restore_index(self)
            diagnostics = getattr(self._instance_services, 'diagnostics', None)
            if diagnostics is not None:
                diagnostics.buffer.close()
            from .program_loading import release_program_roots
            release_program_roots(self)
            with self._control_lock:
                self._closed = True
                self._state = 'closed'
        finally:
            with self._work_condition:
                self._closing = False
                self._work_condition.notify_all()

    def _close_physical_resources(self, *, deadline, starter, actual_cancel):
        if self._execution_slots is not None:
            self._execution_slots.close_admission()
        # Startup/release may still be installing or retiring private owners.
        # Cancellation prevents another operation after this actual handoff;
        # the same service thread stays alive for transport cleanup below.
        if not self._work_service_operation_lock.acquire(timeout=max(0, deadline - time.monotonic())):
            raise _dataflow_error('DEADLINE_EXCEEDED', 'Work startup or release still owns its original resources')
        self._work_service_operation_lock.release()
        business = self._business_owner
        if business is not None:
            business.wait_done(deadline=deadline)
            business.drain_cleanup(deadline=deadline)
        assembling = getattr(self, '_assembling_runner', None)
        if assembling is not None:
            if business is None:
                assembling.close(deadline=deadline)
            else:
                business.call('assembling-close', lambda: assembling.close(deadline=deadline), deadline=deadline)
            self._assembling_runner = None
        if hasattr(self, '_runner'):
            if business is None:
                self._runner.close(deadline=deadline)
            else:
                business.call('runner-close', lambda: self._runner.close(deadline=deadline), deadline=deadline)
        if self._checkpoint_saver is not None:
            self._checkpoint_saver.stop(deadline=deadline)
        errors = []
        if not self._checkpoint_pump_lock.acquire(timeout=max(0, deadline - time.monotonic())):
            raise _dataflow_error('DEADLINE_EXCEEDED', 'Checkpoint control still owns its original capture')
        try:
            # Actual saver exit was proved above. Serialize with the original
            # completion consumer before retiring capture roots, while leaving
            # transport ACK/release processing on the service thread alive.
            self._checkpoint_cleanup = True
            if self._operator_checkpoint_work is not None:
                try:
                    self._operator_checkpoint_work.close(deadline=deadline)
                except BaseException as exc:
                    errors.append(exc)
                else:
                    self._operator_checkpoint_work = None
            try:
                self._material_captures.close()
            except BaseException as exc:
                errors.append(exc)
            handle = self._checkpoint_handle
            if handle is not None:
                try:
                    handle.close_roots()
                    handle.services.store.close()
                    self._frame_workspace.release_capture(handle.command.capture_id)
                except BaseException as exc:
                    errors.append(exc)
                else:
                    self._checkpoint_handle = self._checkpoint_command = None
                    self._checkpoint_retained_bytes = 0
        finally:
            self._checkpoint_pump_lock.release()
        from demiflow.execution.exchange.dataflow_channels import close_channels
        with self._control_lock:
            self._admit_open = False
        if self._channels is not None:
            try:
                close_channels(self._channels, reason=self._cancel_reason or "closed",
                               deadline_ms=max(1, int((deadline - time.monotonic()) * 1000)))
            except BaseException as exc:
                errors.append(exc)
            else:
                self._channels = None
        kernels = tuple(self._kernels.items())
        for key, kernel in kernels:
            try:
                with source_run_scope(self._source_run):
                    kernel.close()
                    aclose = getattr(kernel, "aclose", None)
                    if aclose is not None:
                        aclose()
            except BaseException as exc:
                errors.append(exc)
            else:
                self._kernels.pop(key, None)
        # A failed kernel still owns its adapter detach. Do not bypass that
        # responsibility by closing its active pooled instance a second way.
        if not self._kernels:
            try:
                self._instance_pool.close(deadline=deadline)
            except BaseException as exc:
                self._pool_close_failure = exc
                errors.append(exc)
            else:
                self._pool_close_failure = None
        if not self._kernels and self._pool_close_failure is None and self._process_owner is not None:
            try:
                import asyncio
                if time.monotonic() >= deadline:
                    raise _dataflow_error('DEADLINE_EXCEEDED', 'Original child cleanup deadline expired')
                asyncio.run(self._process_owner.close(shutdown_timeout_s=deadline-time.monotonic()))
            except BaseException as exc:
                errors.append(exc)
            else:
                self._process_owner = None
        try:
            self._close_sources(deadline=deadline)
            if business is not None:
                business.close(deadline=deadline)
                self._business_owner = None
        except BaseException as exc:
            errors.append(exc)
        if self._peer is not None:
            try:
                self._peer.set_local_receiver(None)
                self._peer.set_local_enqueue(None)
                self._drain_transport()
                self._peer.close(deadline_ms=max(1, int((deadline - time.monotonic()) * 1000)),
                                 cancelled=actual_cancel)
            except BaseException as exc:
                errors.append(exc)
        if errors:
            # A real late view can still release through this mailbox/store.
            # Do not turn a failed first Drain into a successful second Drain.
            raise BaseExceptionGroup("worker cleanup failed", errors)
        from .operator_restore import release
        release(self)
        # Only actual peer drain and private-owner exit permit stopping the
        # original cleanup pump. Failed attempts retain it for late releases.
        with self._work_condition:
            self._service_stop = True
            self._work_condition.notify_all()
        if starter is not None and starter is not threading.current_thread():
            starter.join(timeout=max(0, deadline - time.monotonic()))
            if starter.is_alive():
                raise _dataflow_error('DEADLINE_EXCEEDED', 'Work service still owns its original resources')
        if self._checkpoint_saver is not None:
            self._checkpoint_saver.discard_stopped_completion()
        retained = len(_canonical({'final_transport_acks': self._final_transport_acks,
                                  'final_progress': self._final_progress}).encode('utf-8'))
        observations = self._mailbox.take_final_observations(
            max_bytes=self._instance_services.bounds.max_control_bytes - retained - 1024,
            max_events=self._instance_services.bounds.max_pending_events
                - len(self._final_transport_acks) - len(self._final_progress))
        self._final_transport_acks += observations['final_transport_acks']
        self._final_progress += observations['final_progress']
        stores = (self._services.store,) if self._instance_store is self._services.store else (
            self._services.store, self._instance_store)
        for store in stores:
            close_store = getattr(store, 'close', None)
            if close_store is not None:
                try:
                    close_store()
                except BaseException as exc:
                    errors.append(exc)
        if errors:
            raise BaseExceptionGroup('worker store cleanup failed', errors)
        self._cleanup_cache()
        if self._owned_services_cache is not None:
            shutil.rmtree(self._owned_services_cache, ignore_errors=True)
            self._owned_services_cache = None
        try:
            self._mailbox.close()
        except BaseException as exc:
            errors.append(exc)
        if errors:
            raise BaseExceptionGroup("worker cleanup failed", errors)


@dataclass(frozen=True)
class SourceRunView:
    ref: RunRef
    attempt: int
    fence: str
    limits: object
    check_stop: object

    def action(self, *args, **kwargs):
        raise RecoveryContractError("Worker callbacks cannot create driver actions")


def source_run_view(services, *, limits=None):
    """Derive immutable run facts from this worker's existing authenticated ports."""
    root = Path(services.store.root)
    if root.name != '.dataflow-store' or not root.is_absolute():
        raise RecoveryContractError("Source context requires the original run artifact root")
    assignment = services.assignment
    # Native ceilings are optional declarations, not the worker's grant. Read
    # adapters still need the actual finite payload allowance when no optional
    # native policy was requested. Intersect both authenticated inputs; never
    # substitute a process-wide default or enlarge a declared ceiling.
    limits = dict(limits or {})
    for name, value in (services.constants.get('native_limits') or {}).items():
        limits[name] = min(limits.get(name, value), value)
    from demiflow.execution.contracts.record_codec import resident_limit
    for name, bound in (
        ('memory_bytes', resident_limit(services.bounds, stage_work_buffer_bytes(services.assignment, work=services.work))),
        ('max_row_bytes', services.bounds.max_row_bytes),
        ('max_batch_bytes', services.bounds.max_batch_bytes),
    ):
        limits[name] = min(limits.get(name, bound), bound)
    return SourceRunView(
        RunRef(str(root.parent), assignment.run_id), assignment.attempt,
        assignment.fence, MappingProxyType(limits),
        services.check_stop,
    )
