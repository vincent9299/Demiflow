"""DataflowScheduler: bounded ready queue, DRR fairness, one ResourceManager.

Lane E (E009-E014). The scheduler consumes the sealed ``PhysicalDataflow``
layout (residency/scopes) and never invents a second physical ledger: every
placement, retirement and exit proof flows through the single ResourceManager
instance the driver hands in. Ready work, leases and resident reservations are
all bounded; there is no unbounded queue. Resident occupancy is returned only after confirmed physical exit; cumulative
cost is never refunded. A completion receipt alone cannot free a worker slot.
"""
from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections import deque
from collections.abc import Mapping
from dataclasses import replace

from ..contracts.dataflow import (ArtifactRef, Bounds, ChunkFrontier, PartitionWork, PhysicalDataflow,
                                  ReadyWork, RuntimePolicy, ScheduleChoice, WorkerLease, WorkCompletion)
from ..contracts.dataflow_errors import DataflowError
from ...planning.dataflow_policy import gpu_count
from ...resources.contracts import (
    RESOURCE_PROTOCOL_VERSION, MutationContext, ReleaseSpec, ResourceError, ResourcePlan,
    WorkerLaunchSpec, WorkerRequest, ResourceProfile, identifier,
)
from ...resources.manager import ResourceManager
from .composition import CompositionPlacement


def _now_ms() -> int:
    return int(time.time() * 1000)


def lease_ttl_ms(policy):
    return max(120000, policy.control_timeout_ms * 3)


def _grant_bytes(document_value: dict) -> bytes:
    return json.dumps(document_value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


class DataflowScheduler(CompositionPlacement):
    def __init__(self, physical: PhysicalDataflow, *, action_id: str, resources: ResourceManager, sealed=None, placements=None,
                 publication_reservation=None, hosts=(), bounds=None, policy=None, scope_id=None,
                 execution_shares=None, source_domains=None) -> None:
        if not isinstance(physical, PhysicalDataflow):
            raise DataflowError("INVALID_CONTRACT", "scheduler requires a sealed PhysicalDataflow")
        if resources is None:
            raise DataflowError("INVALID_CONTRACT", "scheduler requires the driver ResourceManager")
        try:
            identifier(action_id)
        except ResourceError as error:
            raise DataflowError('INVALID_CONTRACT', 'Scheduler requires its original action identity') from error
        if sealed is not None:
            from ..contracts.dataflow import SealedExecution
            if not isinstance(sealed, SealedExecution):
                raise DataflowError('INVALID_CONTRACT', 'scheduler requires sealed launch artifacts')
            if sealed.constants_ref != physical.constants_ref:
                raise DataflowError('INVALID_CONTRACT', 'Launch constants differ from the sealed physical plan')
        from .native_limits import intersect_bounds, intersect_native_limits
        if bounds is not None and (not isinstance(bounds, Bounds)
                or intersect_bounds(physical.bounds, bounds) != bounds):
            raise DataflowError('INVALID_CONTRACT', 'Scheduler bounds may only narrow the sealed ceilings')
        if policy is not None:
            if not isinstance(policy, RuntimePolicy):
                raise DataflowError('INVALID_CONTRACT', 'Scheduler requires a validated runtime policy')
            original = physical.policy
            ceiling = original.max_active_workers
            if (replace(policy, native_limits=original.native_limits,
                        max_active_workers=original.max_active_workers) != original
                    or ceiling is not None and (policy.max_active_workers is None
                                                or policy.max_active_workers > ceiling)
                    or intersect_native_limits(original.native_limits, policy.native_limits) != policy.native_limits):
                raise DataflowError('INVALID_CONTRACT', 'Scheduler policy may only narrow original runtime limits')
        self._sealed = sealed
        self._physical = physical
        self._action_id = action_id
        self._resources = resources
        self._policy = policy if policy is not None else physical.policy
        self._bounds = bounds if bounds is not None else physical.bounds
        self._control_layout = getattr(physical, 'control_layout', None)
        if self._control_layout is not None:
            # 16 freezes the closed value; 07 checks its budget semantics with
            # the same pure function used by 04 and the original run account.
            from .driver_control import control_base_capacity, control_budget_layout
            layout = self._control_layout
            expected = control_budget_layout(capacity_bytes=layout['capacity_bytes'],
                raw_window_bytes=layout['raw_window_bytes'], operation_bytes=layout['operation_bytes'],
                completion_peak_bytes=layout['completion_peak_bytes'],
                control_retained_bytes=layout['control_retained_bytes'])
            if (layout['capacity_bytes'] != control_base_capacity(physical.bounds,
                    operation_bytes=layout['operation_bytes'])
                    or any(layout[key] != value for key, value in expected.items())
                    or publication_reservation is not None and (
                        publication_reservation.base != layout['capacity_bytes']
                        or publication_reservation.operation_bytes != layout['operation_bytes'])):
                raise DataflowError('INVALID_CONTRACT', 'Sealed control layout differs from the original control reservation')
        self._hosts = tuple(hosts)
        self._source_domains = dict(source_domains or {})
        self._job_budget = None
        self._allocator_budget = None
        self._job_hosts = ()
        self.scope_id = scope_id or ("df-" + physical.plan_id)
        identifier(self.scope_id)
        self._stages = {stage.stage_id: stage for stage in physical.stages}
        from ..contracts.transport_requirements import transport_stage_groups
        self._transport_groups = transport_stage_groups(physical.stages, physical.exchanges)
        self._placements = dict(placements or {})
        if set(self._placements) - self._stages.keys():
            raise DataflowError('INVALID_CONTRACT', 'Worker placement names an unsealed stage')
        if len(self._stages) != len(physical.stages):
            raise DataflowError("INVALID_CONTRACT", "duplicate stage_id in physical plan")
        self._residency = physical.residency
        self._quantum = self._policy.fairness_quantum_bytes
        if type(self._quantum) is not int or self._quantum <= 0:
            raise DataflowError("INVALID_CONTRACT", "fairness_quantum_bytes must be a positive int")
        self._resident_budget = self._bounds.max_resident_bytes
        self._control_reserved = self._residency.control_reserved_bytes
        self._publication_reservation = publication_reservation
        self._consumer_slots = self._residency.consumer_reserved_slots
        self._ready_limit = self._bounds.max_pending_events
        self._ready_cancelled = False
        self._worker_limit = min(sum(stage.replica_max for stage in physical.stages),
                                 self._policy.max_active_workers or sum(stage.replica_max for stage in physical.stages))
        self._lease_limit = self._worker_limit
        self._ready: deque[ReadyWork] = deque()
        self._ready_index: dict[str, ReadyWork] = {}
        self._deficit: dict[str, int] = {stage_id: 0 for stage_id in self._stages}
        self._rotation: list[str] = list(self._stages)
        self._cursor = 0
        # lease表 (E009 state): the driver reads it to open the scope and to
        # recover physical resources on close; only confirmed exit frees a slot.
        self.leases: dict[str, WorkerLease] = {}
        self._lease_stage: dict[str, str] = {}
        self._work_assignments = {}
        self._allocation_by_work = {}
        self._released_works = {}
        self._released_work_specs = {}
        self._released_for_phase = {}
        self._assignment_epoch = 0
        self._resident_used = 0
        self._resident_by_allocation = {}
        self._retirements = {}
        self._pending_retirement = None
        self._cumulative_cost = 0
        self._desired_revision = 0
        self._closed = False
        self._closing = False
        self._draining_stages = set()
        self._close_mutation = None
        self._close_accepted = False
        self._close_fallback = None
        self._physical_exit_confirmed = False
        self._pending_apply = None
        self._requests = {}
        self._allocation_by_operation = {}
        # Grant documents staged by the driver before activate; the lease carries
        # the content identity, the driver reconciles it with the stored ref.
        self.grants: dict[str, bytes] = {}
        self.grant_refs: dict[str, ArtifactRef] = {}
        self._init_compositions()
        self._execution_shares = execution_shares
        if execution_shares is not None:
            from .execution_shares import ExecutionShareState

            if type(execution_shares) is not ExecutionShareState:
                raise DataflowError('INVALID_CONTRACT', 'Scheduler requires the original execution share authority')
            run_id, attempt, fence = self._owner_binding()
            execution_shares.check_action(action_id, physical, run_id=run_id, quota_epoch=attempt, fence=fence)

    # -- resource binding -------------------------------------------------
    def _owner_binding(self) -> tuple[str, int, str]:
        try:
            return self._resources.state.resource_owner()
        except ResourceError as error:
            raise DataflowError(error.code, error.reason) from error

    def _context(self, operation_id: str) -> MutationContext:
        _, attempt, fence = self._owner_binding()
        return MutationContext(RESOURCE_PROTOCOL_VERSION, self.scope_id, attempt, fence,
                               operation_id, self._desired_revision)

    # -- E010 enqueue -----------------------------------------------------
    def enqueue(self, work: ReadyWork) -> None:
        if self._closed or self._closing or self._ready_cancelled:
            raise DataflowError("CANCELLED", "scheduler is closed")
        if not isinstance(work, ReadyWork):
            raise DataflowError("INVALID_CONTRACT", "enqueue requires ReadyWork")
        stage = self._stages.get(work.stage_id)
        if stage is None:
            raise DataflowError("INVALID_CONTRACT", "unknown stage: " + work.stage_id)
        if work.partition_id not in stage.partitions:
            raise DataflowError("INVALID_CONTRACT", "partition not in stage: " + work.partition_id)
        if type(work.resident_bytes) is not int or work.resident_bytes <= 0:
            raise DataflowError("INVALID_CONTRACT", "resident_bytes must be a positive int")
        if work.resident_bytes < max(stage.resident_bytes, stage.profile.requests['memory_bytes']):
            raise DataflowError('INVALID_CONTRACT', 'Work understates its sealed instance requirement')
        if work.resident_bytes > self._bounds.max_resident_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "work exceeds resident budget")
        if work.stage_id in self._draining_stages:
            raise DataflowError('CAPACITY_PENDING', 'Stage is draining its original allocations', retryable=True)
        if work.work is not None:
            self._validate_work(work.work)
        from ..contracts.dataflow_codec import encode_wire
        encode_wire(work, type_name='ReadyWork', bounds=self._bounds)
        # Input refs describe bounded reliable roots, not one in-memory batch.
        # Their data extent is admitted by the existing material/work owners.
        existing = self._ready_index.get(work.operation_id)
        if existing is not None:
            if existing != work:
                raise DataflowError("INVALID_CONTRACT", "operation_id reused with different content")
            return
        allocation = self._allocation_by_work.get(work.operation_id)
        if allocation is not None:
            if self._work_assignments[allocation][0] != work.work:
                raise DataflowError('INVALID_CONTRACT', 'Original bound work changed its payload')
            return
        for allocation, released in self._released_works.items():
            if released[0] == work.operation_id:
                if self._released_work_specs.get(allocation) != work.work:
                    raise DataflowError('INVALID_CONTRACT', 'Released work changed its payload')
                return
        if work.operation_id in self._released_for_phase:
            raise DataflowError('FENCED', 'Work belongs to an already completed prefix')
        if len(self._ready) >= self._ready_limit:
            raise DataflowError("CAPACITY_PENDING", "ready queue is full", retryable=True)
        self._ready.append(work)
        self._ready_index[work.operation_id] = work

    def cancel_ready(self) -> None:
        """Stop ready admission and drop only work not yet selected for dispatch.

        Idempotent terminal satisfaction preserves assigned work, uncertain
        dispatches, leases and physical charges. Their original completion,
        retirement and close paths remain usable.
        """
        if self._ready_cancelled:
            return
        self._ready_cancelled = True
        self._ready.clear()
        self._ready_index.clear()
        if not self._closed:
            self._release_inactive_execution_progress()

    def _validate_work(self, work):
        """Check the sealed logical identity before keeping any scheduling state."""
        from ..contracts.dataflow_codec import compute_whole_work_id
        stage = self._stages.get(work.stage_id)
        if stage is None or work.partition_id not in stage.partitions:
            raise DataflowError('FENCED', 'Work is outside its sealed stage partition')
        if work.chunk is not None:
            from ..contracts.chunk_work import validate_chunk_work
            validate_chunk_work(work, action_id=self._action_id, plan_revision=self._physical.plan_revision,
                stages=self._physical.stages, splits=self._physical.splits,
                policies=self._physical.chunk_policies, bounds=self._bounds)
            return
        if work.work_id != compute_whole_work_id(
                self._action_id, self._physical.plan_revision, work.stage_id, work.partition_id):
            raise DataflowError('FENCED', 'Work identity differs from the sealed partition')
        expected = tuple(split.split_id for source in stage.occurrences
            for index, split in enumerate(s for s in self._physical.splits if s.source_id == source)
            if stage.partitions[index % len(stage.partitions)] == work.partition_id)
        if work.source_split_ids != expected:
            raise DataflowError('FENCED', 'Work source splits differ from the sealed partition')

    # -- E011 choose ------------------------------------------------------
    def _source_host_allowed(self, stage_id, host_id):
        stage = self._stages.get(stage_id)
        if stage is None:
            return True  # FitJob placement retains its separate original contract.
        required = {self._source_domains[occ] for occ in stage.occurrences if occ in self._source_domains}
        required.update(split.required_domain for split in self._physical.splits
                        if split.source_id in stage.occurrences)
        if not required:
            return True
        host = next((host for host in self._hosts if host.host_id == host_id), None)
        return host is not None and required <= set(host.source_domains)

    def _required_runtime_revision(self):
        read_revision = getattr(self._resources.state, 'runtime_revision', None)
        if not callable(read_revision):
            raise DataflowError('FENCED', 'Original resource state has no runtime revision proof')
        try:
            revision = read_revision()
        except ResourceError as error:
            raise DataflowError(error.code, error.reason) from error
        if not isinstance(revision, str) or not revision:
            raise DataflowError('FENCED', 'Original resource state has no runtime revision proof')
        return revision

    def _host_allowed(self, stage_id, profile, host, *, input_refs=(), provider=None):
        from ...resources.contracts import required_isolation
        if host.provider != ('local' if stage_id not in self._stages else self._policy.provider):
            return False
        if host.runtime_revision != self._required_runtime_revision():
            return False
        roots = [self._physical.constants_ref]
        if self._sealed is not None:
            roots.extend((self._sealed.physical_ref, self._sealed.logical_ref,
                          self._sealed.code_pin_ref, self._sealed.identity_bridge_ref))
        stage = self._stages.get(stage_id)
        if stage is not None:
            roots.extend(stage.kernel_refs)
        roots.extend(ref for ref in input_refs if isinstance(ref, ArtifactRef))
        stores = {self._policy.store_id, *(ref.store_id for ref in roots)}
        provider = self._resources.provider if provider is None else provider
        device_feasible = getattr(provider, 'device_host_feasible', None)
        return (stores <= set(host.store_domains)
                and set(required_isolation(profile)) <= set(host.isolation_capabilities)
                and self._source_host_allowed(stage_id, host.host_id)
                and (not gpu_count(profile) or callable(device_feasible)
                     and device_feasible(host.host_id, profile) is True))

    def _lease_host_allowed(self, lease, *, input_refs=()):
        host = next((host for host in self._hosts if host.host_id == lease.host_id), None)
        return (host is not None and all(
            self._host_allowed(stage, self._allocation_profile(lease.allocation_id), host, input_refs=input_refs)
            and self._transport_host_allowed(stage, lease.host_id)
            for stage in self._allocation_stages(lease.allocation_id)))

    def _producer_hosts(self, stage_ids):
        from .residency import exchange_stage_owners
        upstream = {producer for _, producer, consumer in exchange_stage_owners(self._physical)
                    if consumer in stage_ids}
        return upstream, {lease.host_id for lease in self.leases.values()
                          if upstream.intersection(self._allocation_stages(lease.allocation_id))}

    def _transport_host_allowed(self, stage_id, host_id):
        group = self._transport_groups.get(stage_id, frozenset((stage_id,)))
        if len(group) == 1:
            return True
        hosts = {lease.host_id for lease in self.leases.values()
                 if group.intersection(self._allocation_stages(lease.allocation_id))}
        if (self._pending_apply is not None
                and group.intersection(self._allocation_stages(self._pending_apply[1].allocation_id))):
            hosts.add(self._pending_apply[1].host_id)
        return not hosts or hosts == {host_id}

    def place_hosts(self, pending):
        """Plan bounded per-host admission; the ResourceManager still allocates.

        Summing cluster capacity cannot prove that any individual worker fits.
        Bind each partition to a host whose runtime/store were actually probed.
        """
        assigned, selected, remaining, inputs = {}, set(), [], {}
        compositions = {}
        seen = set()
        for stage, work in pending:
            if (self._stages.get(stage.stage_id) != stage or work.stage_id != stage.stage_id
                    or work.partition_id not in stage.partitions
                    or work.resident_bytes < max(stage.resident_bytes, stage.profile.requests['memory_bytes'])):
                raise DataflowError('INVALID_CONTRACT', 'Placement demand differs from its sealed stage')
            if work.operation_id in seen:
                raise DataflowError('INVALID_CONTRACT', 'Placement repeats a work operation')
            seen.add(work.operation_id)
            inputs[work.operation_id] = work.input_refs
            if work.work is not None:
                self._validate_work(work.work)
            original = self._allocation_by_operation.get(work.operation_id)
            if original is not None:
                if original[0] != work or original[1] in selected:
                    raise DataflowError('INVALID_CONTRACT', 'Original worker placement changed its payload')
                lease = self.leases[original[1]]
            elif self._pending_apply is not None and self._pending_apply[0] == work:
                lease = self._pending_apply[1]
            else:
                lease = self._reusable_lease(work, excluded=selected)
            if lease is None:
                failure = None
                for composition in self._composition_candidates(work.stage_id, input_refs=work.input_refs):
                    profile = self._composition_profile(composition, work.stage_id)
                    if composition is not None and work.resident_bytes > profile.requests['memory_bytes']:
                        continue
                    demand = (stage.stage_id, profile, work.operation_id,
                              max(work.resident_bytes, profile.requests['memory_bytes']))
                    if composition is None:
                        remaining.append(demand)
                        break
                    try:
                        self._place_demands((*remaining, demand), include_live=True, work_inputs=inputs,
                            compositions={**compositions, work.operation_id: composition})
                    except DataflowError as error:
                        if error.code not in ('CAPACITY_PENDING', 'RESOURCE_INFEASIBLE'):
                            raise
                        if failure is None or error.code == 'CAPACITY_PENDING':
                            failure = error
                        continue
                    compositions[work.operation_id] = composition
                    remaining.append(demand)
                    break
                else:
                    if failure is not None:
                        raise failure
                    # Only diagnose after exhausting the original candidates.
                    # Mixed pools may still have a matching worker.
                    revisions = {h.runtime_revision for h in self._hosts if h.provider == self._policy.provider}
                    if revisions and (required := self._required_runtime_revision()) not in revisions:
                        raise DataflowError('CODE_MISMATCH',
                            f'No worker matches the original runtime revision {required}. '
                            'Resume with the original DemiFlow build or start a new run.')
                    raise DataflowError('RESOURCE_INFEASIBLE', 'No original composition fits the placement preview')
            else:
                if not self._lease_host_allowed(lease, input_refs=work.input_refs):
                    raise DataflowError('FENCED', 'Original placement lost its source access proof')
                assigned[work.operation_id] = lease.host_id
                selected.add(lease.allocation_id)
        return {**assigned, **self._place_demands(remaining, include_live=True, work_inputs=inputs,
                                                 compositions=compositions)}

    def bind_job_capacity(self, budget, gpu):
        if self._job_budget is not None:
            raise DataflowError('INVALID_CONTRACT', 'Job capacity is already bound')
        self._job_budget = dict(budget)
        if gpu:
            self._job_budget['accelerator_gpu'] = gpu
        self._job_hosts = tuple(replace(h, logical_resources={**h.logical_resources, 'gpu': gpu})
                                for h in self._hosts if h.provider == 'local')

    def place_job(self, occurrence, profile, operation_id, *, provider):
        """Select one job host using its own provider's static capacity proof."""
        stage = next((job for job in self._physical.jobs if job.occurrence_id == occurrence), None)
        if (self._closing or stage is None or self._resident_by_allocation
                or self._pending_apply is not None or self._pending_retirement is not None):
            raise DataflowError('INVALID_CONTRACT', 'A sealed job needs an available placement phase')
        demand = (stage.stage_id, profile, operation_id, profile.requests['memory_bytes'])
        if self._job_budget is None or any(profile.requests[k] > self._job_budget[k]
                                           for k in ('cpu_millis', 'memory_bytes')):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Training job exceeds admitted action resources')
        if gpu_count(profile) > self._job_budget.get('accelerator_gpu', 0):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Training GPU group exceeds the authorized inventory')
        if provider is None:
            raise DataflowError('INVALID_CONTRACT', 'Job placement requires its original provider')
        return self._place_demands([demand], hosts=self._job_hosts, provider=provider)[operation_id], dict(self._job_budget)

    def _live_demands(self):
        """Original observations determine occupied capacity; no grant is created."""
        live = []
        for key, lease in self.leases.items():
            stage = self._stages[self._lease_stage[key]]
            profile = self._allocation_profile(key)
            observation = self._observation(key)
            effective = None if observation is None else observation.get('effective_resources')
            if effective is None or observation.get('observation') != 'FRESH':
                raise DataflowError('CAPACITY_PENDING', 'Original allocation capacity is not observed as fresh', retryable=True)
            try:
                observed_profile = ResourceProfile(requests=effective)
            except ResourceError as error:
                raise DataflowError('INVALID_CONTRACT', 'Original allocation has invalid effective resources') from error
            capacity = {'cpu_millis': max(profile.requests['cpu_millis'], effective['cpu_millis']),
                        'memory_bytes': max(self._resident_by_allocation[key],
                            profile.requests['memory_bytes'], effective['memory_bytes']),
                        'gpu': max(gpu_count(profile), gpu_count(observed_profile))}
            # Even CONFIRMED observations stay charged until the original
            # retirement path removes this lease and records physical exit.
            live.append((self._allocation_stages(key), lease.host_id, capacity))
        return live

    def _place_demands(self, pending, *, hosts=None, include_live=False, work_inputs=None,
                       requested_hosts=None, provider=None, compositions=None):
        pending = tuple(pending)
        compositions = {} if compositions is None else compositions
        members = {operation: ((stage,) if compositions.get(operation) is None else
                   tuple(compositions[operation]['stage_ids'])) for stage, _, operation, _ in pending}
        work_inputs = {} if work_inputs is None else work_inputs
        requested_hosts = {} if requested_hosts is None else requested_hosts
        # Prove the demand can fit an empty envelope before classifying a
        # failure caused by current occupation as retryable backpressure.
        if include_live and pending and (self.leases or self._pending_apply is not None):
            self._place_demands(pending, hosts=hosts, work_inputs=work_inputs,
                                requested_hosts=requested_hosts, provider=provider, compositions=compositions)
        live = self._live_demands() if include_live else []
        if include_live and self._pending_apply is not None:
            work, lease, *_ = self._pending_apply
            profile = self._allocation_profile(lease.allocation_id)
            live.append((self._allocation_stages(lease.allocation_id), lease.host_id, {
                'cpu_millis': profile.requests['cpu_millis'],
                'memory_bytes': max(work.resident_bytes, profile.requests['memory_bytes']),
                'gpu': gpu_count(profile)}))
        def reject(reason):
            occupied = bool(pending and live)
            raise DataflowError('CAPACITY_PENDING' if occupied else 'RESOURCE_INFEASIBLE', reason,
                                retryable=occupied)
        count = len(pending) + len(live)
        jobs = {stage.stage_id for stage in self._physical.jobs}
        is_job = bool(pending) and all(stage_id in jobs for stage_id, _, _, _ in pending)
        if any(stage_id in jobs for stage_id, _, _, _ in pending) and (not is_job or live):
            raise DataflowError('INVALID_CONTRACT', 'Job and data instance demands cannot share a placement phase')
        budget = self._job_budget if is_job else self._scope_budget()
        workers = (budget.get('max_workers', 1) if is_job else
                   min(self._worker_limit, budget.get('max_workers', self._worker_limit)))
        if count > workers:
            reject('resident group exceeds active worker budget')
        for stage_id in {sid for group in members.values() for sid in group}:
            if stage_id in self._stages and (sum(stage_id in group for group in members.values())
                    + sum(stage_id in group for group, _, _ in live)) > self._stages[stage_id].replica_max:
                reject('Resident group exceeds sealed stage replica range')
        resident = sum(max(amount, profile.requests['memory_bytes']) for _, profile, _, amount in pending)
        resident += sum(capacity['memory_bytes'] for _, _, capacity in live)
        stages = {stage for group in members.values() for stage in group}
        stages.update(stage for group, _, _ in live for stage in group)
        if not self._fits_resident(resident, stages):
            reject('resident group exceeds admitted memory budget')
        requested = {
            'cpu_millis': sum(profile.requests['cpu_millis'] for _, profile, _, _ in pending)
                         + sum(capacity['cpu_millis'] for _, _, capacity in live),
            'memory_bytes': sum(max(amount, profile.requests['memory_bytes']) for _, profile, _, amount in pending)
                            + sum(capacity['memory_bytes'] for _, _, capacity in live),
            'accelerator_gpu': sum(gpu_count(profile) for _, profile, _, _ in pending)
                               + sum(capacity['gpu'] for _, _, capacity in live)}
        if any(key in budget and amount > budget[key] for key, amount in requested.items()):
            reject('Resident group exceeds original allocator scope budget')
        from .host_packing import pack_host_demands
        def allowed(stage, profile, host, operation):
            return (self._host_allowed(stage, profile, host,
                        input_refs=work_inputs.get(operation, ()), provider=provider)
                    and self._transport_host_allowed(stage, host.host_id))
        return pack_host_demands(pending, hosts=self._hosts if hosts is None else hosts,
            live=live, members=members, transport_groups=self._transport_groups,
            requested_hosts=requested_hosts, allowed=allowed, producer_hosts=self._producer_hosts)

    def _fits_resident(self, resident, active_stages):
        reserved = (self._publication_reservation.reserved(active_stages)
                    if self._publication_reservation is not None else self._control_reserved)
        return resident + reserved <= self._resident_budget

    def _feasible(self, work: ReadyWork) -> bool:
        if work.stage_id in self._draining_stages:
            return False
        lease = self._reusable_lease(work)
        if self._execution_shares is not None:
            if lease is not None:
                stages = self._allocation_stages(lease.allocation_id)
            else:
                composition = self._preferred_composition(work.stage_id, input_refs=work.input_refs)
                stages = (work.stage_id,) if composition is None else composition['stage_ids']
            if not self._execution_shares.can_reserve_progress(self._action_id, self._execution_cohorts(stages)):
                return False
        if lease is not None:
            return True
        return self._can_allocate(work)

    def _execution_cohorts(self, stages):
        return self._execution_shares.stage_cohorts(self._action_id, tuple(stages))

    def _reserve_execution_progress(self, stages):
        if (self._execution_shares is not None and not self._execution_shares.reserve_progress(
                self._action_id, self._execution_cohorts(stages))):
            raise DataflowError('CAPACITY_PENDING', 'Original execution progress capacity is in use', retryable=True)

    def _release_inactive_execution_progress(self):
        if self._execution_shares is None:
            return
        # An admitted worker may not have sent its first share request yet.
        # Preserve its cohort from the scheduler's original work/lease facts,
        # not just the share table's observed callers.
        active = {work.stage_id for work, _, _ in self._work_assignments.values()}
        active.update(work.stage_id for work in self._ready)
        active.update(stage for allocation in self.leases
                      if allocation not in self._released_works and allocation not in self._retirements
                      for stage in self._allocation_stages(allocation))
        if self._pending_apply is not None:
            active.update(self._allocation_stages(self._pending_apply[1].allocation_id))
        held = set(self._execution_cohorts(active))
        for cohort in self._execution_cohorts(self._stages):
            if cohort not in held:
                self._execution_shares.release_progress(self._action_id, (cohort,))

    def _confirm_execution_scope_exit(self):
        if self._execution_shares is not None:
            for lease in self.leases.values():
                self._execution_shares.confirm_holder_exit((lease.allocation_id, lease.boot_id))
            self._execution_shares.release_progress(self._action_id, self._execution_cohorts(self._stages))

    def _can_allocate(self, work: ReadyWork) -> bool:
        if self._pending_apply is not None:
            return self._pending_apply[0] == work
        if work.operation_id in self._allocation_by_operation:
            return True  # This pending allocation already holds its reservation.
        workers = min(self._worker_limit, self._scope_budget().get('max_workers', self._worker_limit))
        if len(self._resident_by_allocation) >= workers:
            return False
        for composition in self._composition_candidates(work.stage_id, input_refs=work.input_refs):
            profile = self._composition_profile(composition, work.stage_id)
            if composition is not None and work.resident_bytes > profile.requests['memory_bytes']:
                continue
            resident = max(work.resident_bytes, profile.requests['memory_bytes'])
            members = (work.stage_id,) if composition is None else composition['stage_ids']
            active = self._active_composition_stages() | set(members)
            if (all(sum(stage in self._allocation_stages(key) for key in self.leases)
                    < self._stages[stage].replica_max for stage in members)
                    and self._fits_resident(self._resident_used + resident, active)):
                return True
        return False

    def can_retire_released_worker(self, allocation_id, *, released, pending_partitions):
        """Read-only eligibility after dispatch of the last residency window.

        The driver supplies every unassigned partition, including work not yet
        runnable. The original release must already have been compacted under
        independent final heads. This check neither drains nor returns capacity.
        """
        lease = self.leases.get(allocation_id)
        return (lease is not None and not self._closing and not self._ready_cancelled
                and self._pending_apply is None and self._pending_retirement is None
                and allocation_id not in self._retirements and allocation_id not in self._work_assignments
                and self._released_works.get(allocation_id) == released
                and released[0] not in self._released_for_phase
                and len(self._allocation_stages(allocation_id)) == 1
                and not any(partition in pending_partitions for partition in lease.partition_ids)
                and not any(self._lease_serves(lease, work) for work in self._ready))

    def _reusable_lease(self, work, *, host_id=None, excluded=()):
        if work.work is None:
            return None
        original = self._allocation_by_work.get(work.operation_id)
        if original is not None:
            lease = self.leases[original]
            if (original in excluded or host_id is not None and lease.host_id != host_id
                    or self._work_assignments[original][0] != work.work):
                raise DataflowError('FENCED', 'Work already owns a different physical placement')
            if lease.expires_at_ms <= _now_ms() or original in self._retirements:
                raise DataflowError('FENCED', 'Work already owns an expired or retiring physical lease')
            if not self._lease_host_allowed(lease, input_refs=work.input_refs):
                raise DataflowError('FENCED', 'Work original placement lost its source access proof')
            if not self._matches_running_worker(lease, self._observation(original), work_authority=True):
                raise DataflowError('CAPACITY_PENDING', 'Original work has no current running capacity', retryable=True)
            return lease
        _, nearby = self._producer_hosts((work.stage_id,))
        for lease in sorted(self.leases.values(),
                            key=lambda item: (item.host_id not in nearby, item.host_id, item.allocation_id)):
            allocation = lease.allocation_id
            if not self._transport_host_allowed(work.stage_id, lease.host_id):
                continue
            if (allocation in excluded or allocation in self._work_assignments or allocation in self._retirements
                    or not self._lease_serves(lease, work)
                    or host_id is not None and lease.host_id != host_id or lease.expires_at_ms <= _now_ms()
                    or work.resident_bytes > self._resident_by_allocation[allocation]):
                continue
            if not self._lease_host_allowed(lease, input_refs=work.input_refs):
                continue
            if self._matches_running_worker(lease, self._observation(allocation), work_authority=True):
                return lease
        return None

    def admit_publication(self):
        if self._publication_reservation is not None:
            active = self._active_composition_stages()
            resident = self._resident_used
            if self._pending_apply is not None:
                pending_work = self._pending_apply[0]
                pending_lease = self._pending_apply[1]
                active.update(self._allocation_stages(pending_lease.allocation_id))
                resident += max(pending_work.resident_bytes,
                    self._allocation_profile(pending_lease.allocation_id).requests['memory_bytes'])
            self._publication_reservation.admit(active, resident, self._resident_budget, publishing=True)

    def _scope_budget(self):
        """Read the existing allocator scope; pure preflight has only sealed limits."""
        if self._allocator_budget is not None:
            return self._allocator_budget
        read = getattr(self._resources.state, 'scope', None)
        scope = None if read is None else read(self.scope_id)
        if scope is None:
            return {}
        self._allocator_budget = dict(scope['document']['budget'])
        return self._allocator_budget

    def _chunk_admissible(self, ready, frontiers):
        """Protect the real ordered head without creating another position ledger."""
        work = ready.work
        if work is None or work.chunk is None:
            return True
        if not isinstance(frontiers, Mapping):
            raise DataflowError('INVALID_CONTRACT', 'Chunk scheduling requires the current frozen frontier')
        chunk = work.chunk
        frontier = frontiers.get(chunk.domain_id)
        policy = self._physical.chunk_policies.get(chunk.domain_id)
        if type(frontier) is not ChunkFrontier or policy is None or frontier.domain_id != chunk.domain_id:
            raise DataflowError('INVALID_CONTRACT', 'Chunk work lacks its original domain frontier')
        if work not in frontier.ready_work:
            raise DataflowError('INVALID_CONTRACT', 'Chunk work is not ready in the current original frontier')
        stages = sorted((stage for stage in self._physical.stages
            if set(stage.occurrences).intersection(policy.occurrences)),
            key=lambda stage: min(policy.occurrences.index(occ) for occ in stage.occurrences))
        order = {stage.stage_id: index for index, stage in enumerate(stages)}
        head = frontier.next_split_ordinal, frontier.next_chunk_ordinal
        position = chunk.split_ordinal, chunk.chunk_ordinal
        positions = set()
        head_stage = None
        head_ready = None
        head_complete = False
        def include(part, stage_id=None):
            nonlocal head_stage
            if part.domain_id != policy.domain_id:
                raise DataflowError('INVALID_CONTRACT', 'Window member belongs to another chunk domain')
            coord = part.split_ordinal, part.chunk_ordinal
            if coord < frontier.released_position:
                raise DataflowError('INVALID_CONTRACT', 'Window contains an already physically released position')
            positions.add(coord)
            if coord == head and stage_id is not None:
                head_stage = max(head_stage if head_stage is not None else -1, order[stage_id])
        for value in frontier.ready_work:
            include(value.chunk, value.stage_id)
            if (value.chunk.split_ordinal, value.chunk.chunk_ordinal) == head:
                head_ready = value
        for value in frontier.building_chunks:
            include(value)
        for value in (*frontier.completed.values(), *frontier.retained_deliveries.values()):
            if type(value) is not WorkCompletion:
                raise DataflowError('INVALID_CONTRACT', 'Scheduling requires resolved original completion positions')
            include(value.chunk, value.stage_id)
            if (value.chunk.split_ordinal, value.chunk.chunk_ordinal) == head:
                head_complete = True
        active_head = set()
        for active, _, _ in self._work_assignments.values():
            if active.chunk is not None and active.chunk.domain_id == chunk.domain_id:
                include(active.chunk, active.stage_id)
                if (active.chunk.split_ordinal, active.chunk.chunk_ordinal) == head:
                    active_head.add(active.stage_id)
        if len(positions) > policy.max_pending_chunks or (head not in positions
                and len(positions) >= policy.max_pending_chunks and not frontier.finished):
            raise DataflowError('INVALID_CONTRACT', 'Chunk window consumed its sealed head reservation')
        if frontier.finished or position < head:
            raise DataflowError('INVALID_CONTRACT', 'Ready work is behind its original consumed head')
        if position == head or head_complete:
            return True
        # A later position must leave a slot for the stage the head still needs.
        # A head already active/past this stage needs no second reservation here.
        target_index = order[work.stage_id]
        if head_stage is not None and (target_index < head_stage or work.stage_id in active_head):
            return True
        stage = self._stages[work.stage_id]
        busy = sum(current.stage_id == work.stage_id for current, _, _ in self._work_assignments.values())
        if busy + 1 >= stage.replica_max:
            return False
        # If the current head itself lacks an allocated slot, a suffix cannot
        # spend the last global slot or its complete sealed resident requirement.
        required_stage = self._stages[head_ready.stage_id] if head_ready is not None else stages[min(1, len(stages)-1)]
        head_demand = (ReadyWork(work=head_ready, resident_bytes=max(required_stage.resident_bytes,
                       required_stage.profile.requests['memory_bytes'])) if head_ready is not None else None)
        head_has_slot = (head_demand is not None and self._reusable_lease(head_demand) is not None)
        if not head_has_slot and (head_ready is not None or not active_head):
            own_new = self._reusable_lease(ready) is None
            workers = min(self._worker_limit, self._scope_budget().get('max_workers', self._worker_limit))
            if len(self.leases) + int(own_new) + 1 > workers:
                return False
            own_composition, _, own_resident = self._composition_demand(ready)
            head_composition = self._preferred_composition(required_stage.stage_id)
            head_resident = max(required_stage.resident_bytes,
                self._composition_profile(head_composition, required_stage.stage_id).requests['memory_bytes'])
            active = self._active_composition_stages()
            active.update((work.stage_id,) if own_composition is None else own_composition['stage_ids'])
            active.update((required_stage.stage_id,) if head_composition is None else head_composition['stage_ids'])
            resident = self._resident_used + (own_resident if own_new else 0)
            if not self._fits_resident(resident + head_resident, active):
                return False
        return True

    def choose(self, *, now_ms: int, chunk_frontiers=None) -> ScheduleChoice:
        if self._closed or self._closing or self._ready_cancelled:
            raise DataflowError("CANCELLED", "scheduler is closed")
        if type(now_ms) is not int or now_ms < 0:
            raise DataflowError('INVALID_CONTRACT', 'Scheduling time must be a nonnegative local timestamp')
        if not self._ready:
            return ScheduleChoice(None, self._policy.control_timeout_ms, "idle")
        # Invalid/missing domain facts fail before DRR credit or queue changes,
        # including when this round has not yet earned enough byte credit.
        for work in self._ready:
            self._chunk_admissible(work, chunk_frontiers)
        groups = [stage_id for stage_id in self._rotation
                  if any(w.stage_id == stage_id for w in self._ready)]
        if not groups:
            return ScheduleChoice(None, self._policy.control_timeout_ms, "idle")
        resources_pending = False
        for _ in range(len(groups)):
            stage_id = groups[self._cursor % len(groups)]
            self._cursor += 1
            candidates = [w for w in self._ready if w.stage_id == stage_id]
            # The head is defined by the original frontier, never ready-min.
            def head_priority(item):
                part = None if item.work is None else item.work.chunk
                frontier = (chunk_frontiers or {}).get(part.domain_id) if part is not None else None
                return 0 if frontier is not None and (part.split_ordinal, part.chunk_ordinal) == (
                    frontier.next_split_ordinal, frontier.next_chunk_ordinal) else 1
            candidates.sort(key=head_priority)
            limit = max(w.resident_bytes for w in candidates)
            self._deficit[stage_id] = min(limit, self._deficit[stage_id] + self._quantum)
            for work in candidates:
                if work.resident_bytes > self._deficit[stage_id]:
                    continue
                if not self._chunk_admissible(work, chunk_frontiers) or not self._feasible(work):
                    resources_pending = True
                    continue
                self._ready.remove(work)
                del self._ready_index[work.operation_id]
                self._deficit[stage_id] -= work.resident_bytes
                return ScheduleChoice(work, 0, None)
        return ScheduleChoice(None, self._policy.control_timeout_ms,
                              "resident_backpressure" if resources_pending else "deficit_wait")

    # -- E012 place -------------------------------------------------------
    def _launch_spec(self, stage, host_id=None) -> WorkerLaunchSpec:
        artifact_refs = {}
        # The sealed physical artifact already names every stage/kernel ref.
        # One authenticated root keeps WorkerLaunchSpec's original eight-ref
        # bound even for a large fused stage. Workers still load and verify all
        # assigned programs through load_sealed_dataflow before activation.
        roots = (('physical', self._sealed.physical_ref),)
        for name, ref in roots:
            artifact_refs[name] = {
                "digest": ref.digest, "location": "store://" + ref.store_id + "/" + ref.key}
        artifact_refs["constants"] = {
            "digest": self._physical.constants_ref.digest,
            "location": "store://" + self._physical.constants_ref.store_id + "/" + self._physical.constants_ref.key}
        worker_argv = getattr(self._resources.provider, 'worker_argv', None)
        if not callable(worker_argv):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Provider has no original worker launch command port')
        argv = worker_argv(host_id)
        return WorkerLaunchSpec(
            artifact_refs=artifact_refs, entrypoint="demiflow-worker",
            argv=argv,
            bootstrap_ref="bootstrap-ref", access_refs={},
            runtime_protocol_version=RESOURCE_PROTOCOL_VERSION)

    def _grant(self, allocation_id: str, boot_id: str, stage, partitions,
               run_id: str, attempt: int, fence: str, *, composition=None) -> ArtifactRef:
        from ..contracts.dataflow_codec import artifact_reference_fields
        if self._sealed is None:
            raise DataflowError('INVALID_CONTRACT', 'Worker grant requires its original sealed program root')
        expires_at_ms = _now_ms() + lease_ttl_ms(self._policy)
        document_value = {
            "grant_id": uuid.uuid4().hex, "run_id": run_id, "attempt": attempt,
            "fence": fence, "scope_id": self.scope_id, "allocation_id": allocation_id,
            "boot_id": boot_id, "controller_epoch": attempt, "stage_id": stage.stage_id,
            "partition_ids": list(partitions), "action_id": self._action_id,
            "plan_id": self._physical.plan_id, "plan_revision": self._physical.plan_revision,
            "physical_ref": artifact_reference_fields(self._sealed.physical_ref),
            "resource_profile": self._composition_profile(composition, stage.stage_id).to_dict(),
            "expires_at_ms": expires_at_ms,
        }
        if composition is not None:
            document_value['composition_id'] = composition['composition_id']
        raw = _grant_bytes(document_value)
        if len(raw) > self._bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Worker grant exceeds its sealed control budget')
        digest = hashlib.sha256(raw).hexdigest()
        ref = ArtifactRef(digest=digest, size_bytes=len(raw), store_id=self._policy.store_id,
                          key="grants/" + allocation_id + "/" + digest, media_type="application/json")
        self.grants[allocation_id] = raw
        self.grant_refs[allocation_id] = ref
        return ref

    def _observation(self, allocation_id, *, deadline=None):
        def checked(value):
            if value is not None:
                if not isinstance(value, Mapping):
                    raise DataflowError('INVALID_CONTRACT', 'Allocation observation must be a mapping')
                if (value.get('allocation_id') != allocation_id
                        or value.get('scope_id', self.scope_id) != self.scope_id):
                    raise DataflowError('FENCED', 'Observation differs from the original scope/allocation')
            return value
        reader = getattr(self._resources.state, 'read_allocation', None)
        if reader is not None:
            return checked(reader(self.scope_id, allocation_id))
        # The public paged view is also usable, but a first-page miss cannot
        # prove absence. Never accumulate history or join different snapshots.
        deadline = min(deadline if deadline is not None else float('inf'),
                       time.monotonic() + self._policy.control_timeout_ms / 1000)
        token = snapshot_id = None
        while time.monotonic() < deadline:
            try:
                page = (self._resources.get(self.scope_id) if token is None
                        else self._resources.get(self.scope_id, token))
            except ResourceError as error:
                if error.code != 'RESYNC_REQUIRED':
                    raise
                raise DataflowError('CAPACITY_PENDING', 'Original allocation snapshot changed', retryable=True) from error
            if token is None:
                snapshot_id = page.get('snapshot_id')
            elif snapshot_id is None or page.get('snapshot_id') != snapshot_id:
                raise DataflowError('CAPACITY_PENDING', 'Original allocation snapshot changed', retryable=True)
            for value in page['allocations']:
                if value['allocation_id'] == allocation_id:
                    return checked(value)
            following = page.get('next_page_token')
            if following is None:
                return None
            if following == token:
                raise DataflowError('INVALID_CONTRACT', 'Resource snapshot page did not advance')
            token = following
        raise DataflowError('CAPACITY_PENDING', 'Original allocation observation exhausted its deadline', retryable=True)

    def _matches_running_worker(self, lease, observation, *, work_authority):
        if observation is None:
            return False
        if (observation.get('allocation_id') != lease.allocation_id
                or observation.get('scope_id', self.scope_id) != self.scope_id
                or observation.get('boot_id') not in (None, lease.boot_id)):
            raise DataflowError('FENCED', 'Observation conflicts with the original worker identity')
        if (observation.get('observation') != 'FRESH'
                or observation.get('phase') != 'RUNNING' or observation.get('cleanup') == 'CONFIRMED'):
            return False
        effective = observation.get('effective_resources')
        if effective is None:
            return False
        try:
            ResourceProfile(requests=effective)
        except ResourceError as error:
            raise DataflowError('INVALID_CONTRACT', 'Original allocation has invalid effective resources') from error
        required = self._allocation_profile(lease.allocation_id).requests
        if any(effective.get(key, 0) < value for key, value in required.items()
               if type(value) is int):
            return False
        if effective['memory_bytes'] < self._resident_by_allocation[lease.allocation_id]:
            return False
        requested_devices, observed_devices = {}, {}
        for source, target in ((required, requested_devices), (effective, observed_devices)):
            for device in source.get('accelerators', ()):
                target[device['type']] = target.get(device['type'], 0) + device['count']
        if any(observed_devices.get(kind, 0) < count for kind, count in requested_devices.items()):
            return False
        for key, value in required.get('custom', {}).items():
            actual = effective.get('custom', {}).get(key)
            if actual is None or actual['unit'] != value['unit'] or actual['amount'] < value['amount']:
                return False
        if work_authority and not self._composition_binding_matches(lease, observation):
            return False
        verify = getattr(self._resources.provider, 'verifies_running_observation', None)
        return (callable(verify) and verify(self.scope_id, lease.allocation_id, lease.boot_id, observation,
                                            work_authority=work_authority) is True)

    def _apply_launch(self):
        # Each mutation replaces the scope's whole desired plan. Serialize an
        # ambiguous receipt before issuing a sibling mutation at a new revision.
        work, lease, context, plan = self._pending_apply
        allocation_id = lease.allocation_id
        try:
            revision = self._resources.apply(context, plan)["desired_revision"]
        except ResourceError as error:
            if not error.retriable:
                raise
            raise DataflowError("CAPACITY_PENDING", str(error), retryable=True,
                                context={"allocation_id": allocation_id}) from error
        except Exception as error:
            # A visible allocation and revision alone do not authenticate the
            # requested program/profile. Preserve the original mutation and
            # obtain its original idempotent receipt on the next admission turn.
            raise DataflowError("CAPACITY_PENDING", "worker acceptance remains unconfirmed",
                                retryable=True, context={"allocation_id": allocation_id}) from error
        self._desired_revision = revision
        self._requests[allocation_id] = plan.desired_workers[-1]
        self._allocation_by_operation[work.operation_id] = (work, allocation_id)
        self.leases[allocation_id] = lease
        self._lease_stage[allocation_id] = work.stage_id
        resident = max(work.resident_bytes, self._allocation_profile(allocation_id).requests['memory_bytes'])
        self._resident_used += resident
        self._resident_by_allocation[allocation_id] = resident
        self._cumulative_cost += resident
        self._pending_apply = None

    def place(self, work: ReadyWork, *, prepare=None, host_id: str | None = None, deadline_ms: int,
              excluded_allocations=()) -> WorkerLease:
        """Stage the immutable launch before asking the sole allocator to spawn.

        A pending allocation retains its identity and request across retries.
        The desired plan includes existing live workers. Failed/pending physical
        allocations remain visible to close(), even if activation never ran.
        """
        self._require_composition()
        if self._closed or self._closing:
            raise DataflowError("CANCELLED", "scheduler is closed")
        if self._sealed is None:
            raise DataflowError('INVALID_CONTRACT', 'Physical placement requires the original sealed launch roots')
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Worker placement requires a positive remaining deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        stage = self._stages.get(work.stage_id)
        if stage is None or work.partition_id not in stage.partitions:
            raise DataflowError("INVALID_CONTRACT", "unknown stage/partition")
        if work.stage_id in self._draining_stages:
            raise DataflowError('CAPACITY_PENDING', 'Stage is draining its original allocations', retryable=True)
        if work.work is not None:
            self._validate_work(work.work)
        if (type(work.resident_bytes) is not int or work.resident_bytes <
                max(stage.resident_bytes, stage.profile.requests['memory_bytes'])):
            raise DataflowError('INVALID_CONTRACT', 'Work understates its sealed instance requirement')
        if host_id is not None and not self._transport_host_allowed(work.stage_id, host_id):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Worker placement violates its sealed transport group')
        run_id, attempt, fence = self._owner_binding()
        placement = self._allocation_by_operation.get(work.operation_id)
        allocation_id = None
        if placement is not None:
            original, allocation_id = placement
            if original != work or host_id is not None and self.leases[allocation_id].host_id != host_id:
                raise DataflowError('INVALID_CONTRACT', 'Original worker placement changed its payload')
        if allocation_id in excluded_allocations:
            raise DataflowError('FENCED', 'Original placement is already selected for this batch')
        if allocation_id is None and (self._pending_apply is None or self._pending_apply[0] != work):
            reused = self._reusable_lease(work, host_id=host_id, excluded=excluded_allocations)
            if reused is not None:
                if time.monotonic() >= deadline:
                    raise DataflowError('CAPACITY_PENDING', 'Worker reuse exhausted its deadline', retryable=True)
                self._reserve_execution_progress(self._allocation_stages(reused.allocation_id))
                return reused
        if allocation_id is None and self._pending_retirement is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original worker retirement remains unconfirmed',
                                retryable=True)
        if allocation_id is None and self._pending_apply is not None:
            pending_work, lease, context, _ = self._pending_apply
            if context.controller_epoch != attempt or context.authority_token != fence:
                raise DataflowError("FENCED", "pending launch belongs to a different owner")
            if pending_work.operation_id != work.operation_id:
                raise DataflowError("CAPACITY_PENDING", "another worker acceptance remains unconfirmed", retryable=True)
            if pending_work != work or (host_id is not None and lease.host_id != host_id):
                raise DataflowError("INVALID_CONTRACT", "pending worker launch changed")
            if not self._lease_host_allowed(lease, input_refs=work.input_refs):
                raise DataflowError('RESOURCE_INFEASIBLE', 'Pending worker no longer satisfies its sealed host requirements')
            allocation_id = lease.allocation_id
            if time.monotonic() >= deadline:
                raise DataflowError('CAPACITY_PENDING', 'Pending placement exhausted its deadline', retryable=True,
                                    context={'allocation_id': allocation_id})
            self._reserve_execution_progress(self._allocation_stages(lease.allocation_id))
            self._apply_launch()
        if allocation_id is None:
            if len(self.leases) >= self._lease_limit:
                raise DataflowError("CAPACITY_PENDING", "worker/resident admission pending", retryable=True)
            if prepare is None:
                raise DataflowError("INVALID_CONTRACT", "placement requires a staged worker launch")
            # A driver-selected host is a placement constraint, not an
            # exemption from the current per-host and whole-run envelope.
            composition, profile, resident, host_id = self._place_composition(work, host_id=host_id)
            if time.monotonic() >= deadline:
                raise DataflowError('CAPACITY_PENDING', 'Worker placement exhausted its deadline', retryable=True)
            allocation_id, boot_id = uuid.uuid4().hex, uuid.uuid4().hex
            request = WorkerRequest(uuid.uuid4().hex, allocation_id, profile,
                self._launch_spec(stage, host_id), provision_deadline_ms=max(1, int((deadline - time.monotonic()) * 1000)),
                placement=self._placements.get(work.stage_id), reservation_group=work.stage_id)
            plan = ResourcePlan(self.scope_id, (*self._requests.values(), request), tuple(self._retirements.values()))
            context = self._context(uuid.uuid4().hex)
            stage_ids = (stage.stage_id,) if composition is None else tuple(composition['stage_ids'])
            partitions = tuple(dict.fromkeys(part for sid in stage_ids for part in self._stages[sid].partitions))
            grant_ref = self._grant(allocation_id, boot_id, stage, partitions, run_id, attempt, fence,
                                    composition=composition)
            if composition is not None:
                self._composition_by_allocation[allocation_id] = composition
            lease = WorkerLease(allocation_id, boot_id, work.stage_id, partitions,
                                host_id or self._policy.provider, allocation_id, grant_ref,
                                json.loads(self.grants[allocation_id])['expires_at_ms'])
            try:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    raise DataflowError('CAPACITY_PENDING', 'Worker preparation exhausted its deadline', retryable=True)
                self._reserve_execution_progress(stage_ids)
                prepared = prepare(lease, stage, deadline_ms=remaining_ms)
                if (not isinstance(prepared, WorkerLease) or replace(prepared, grant_ref=grant_ref) != lease
                        or (prepared.grant_ref.digest, prepared.grant_ref.size_bytes, prepared.grant_ref.store_id) !=
                           (grant_ref.digest, grant_ref.size_bytes, grant_ref.store_id)):
                    raise DataflowError("INVALID_CONTRACT", "launch preparation changed allocation identity")
                self.grant_refs[allocation_id] = prepared.grant_ref
            except BaseException:
                self.grants.pop(allocation_id, None)
                self.grant_refs.pop(allocation_id, None)
                self._composition_by_allocation.pop(allocation_id, None)
                self._release_inactive_execution_progress()
                raise
            self._pending_apply = (work, prepared, context, plan)
            if time.monotonic() >= deadline:
                raise DataflowError('CAPACITY_PENDING', 'Worker preparation exhausted its deadline', retryable=True,
                                    context={'allocation_id': allocation_id})
            self._apply_launch()
        lease = self.leases[allocation_id]
        grant = json.loads(self.grants[allocation_id])
        if grant['fence'] != fence or grant['attempt'] != attempt:
            raise DataflowError("FENCED", "worker launch belongs to a different owner")
        if time.monotonic() >= deadline:
            raise DataflowError('CAPACITY_PENDING', 'Worker placement exhausted its deadline', retryable=True,
                                context={'allocation_id': allocation_id})
        self._reserve_execution_progress(self._allocation_stages(allocation_id))
        self._resources.reconcile_once(fence, deadline, 16)
        observed = self._observation(allocation_id, deadline=deadline)
        phase = observed["phase"] if observed else "absent"
        if phase != "RUNNING":
            pending = phase in ("REQUESTED", "PENDING", "STARTING", "absent")
            raise DataflowError("CAPACITY_PENDING" if pending else "RESOURCE_INFEASIBLE",
                                "worker did not reach RUNNING: " + phase,
                                retryable=pending, context={"allocation_id": allocation_id,
                                "conditions": list((observed or {}).get("conditions") or ())})
        if not self._lease_host_allowed(lease, input_refs=work.input_refs):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Worker no longer satisfies its sealed host requirements')
        if observed.get('effective_resources') is None:
            raise DataflowError('CAPACITY_PENDING', 'Original allocation capacity is not observed', retryable=True,
                                context={'allocation_id': allocation_id})
        if not self._matches_running_worker(lease, observed, work_authority=False):
            raise DataflowError('CAPACITY_PENDING', 'Provider has no fresh original physical worker evidence',
                                retryable=True, context={'allocation_id': allocation_id})
        self._retain_observed_capacity(lease, observed)
        if self._hosts:
            # Normalization can round the provider's actual occupation upward.
            # Recheck the whole live group before handing its lease to 03.
            self._place_demands((), include_live=True)
        if lease.expires_at_ms <= _now_ms():
            raise DataflowError('FENCED', 'Physical worker lease expired before placement')
        if time.monotonic() >= deadline:
            raise DataflowError('CAPACITY_PENDING', 'Worker became ready past its admission deadline', retryable=True,
                                context={'allocation_id': allocation_id})
        return lease

    def assign_work(self, lease: WorkerLease, work, *, restore_ref=None, chunk_frontiers=None) -> int:
        """Reserve the logical slot on a lease that already passed physical admission."""
        self._require_composition()
        run_id, attempt, fence = self._owner_binding()
        current = self.leases.get(lease.allocation_id)
        if (self._closed or self._closing or current is None or replace(current, expires_at_ms=lease.expires_at_ms) != lease
                or current.expires_at_ms <= _now_ms() or lease.allocation_id in self._retirements
                or type(work) is not PartitionWork or not self._lease_serves(lease, work)
                or restore_ref is not None and type(restore_ref) is not ArtifactRef):
            raise DataflowError('FENCED', 'Work is outside its physically admitted lease')
        inputs = work.input_refs + ((restore_ref,) if restore_ref is not None else ())
        if not self._lease_host_allowed(lease, input_refs=inputs):
            raise DataflowError('RESOURCE_INFEASIBLE', 'Reused Worker no longer satisfies its sealed host requirements')
        original_grant = json.loads(self.grants[lease.allocation_id])
        if (original_grant['run_id'], original_grant['attempt'], original_grant['fence']) != (run_id, attempt, fence):
            raise DataflowError('FENCED', 'Work grant belongs to a different execution owner')
        self._validate_work(work)
        if not self._matches_running_worker(current, self._observation(lease.allocation_id), work_authority=True):
            raise DataflowError('CAPACITY_PENDING', 'Work has no fresh running physical allocation', retryable=True)
        previous = self._work_assignments.get(lease.allocation_id)
        if previous is not None:
            old_work, epoch, old_restore = previous
            if old_work.work_id == work.work_id:
                if (old_work, old_restore) != (work, restore_ref):
                    raise DataflowError('INVALID_CONTRACT', 'Original work dispatch changed its payload')
                return epoch
            raise DataflowError('CAPACITY_PENDING', 'Work assignment would replace an occupied logical slot',
                                retryable=True)
        if work.stage_id in self._draining_stages:
            raise DataflowError('CAPACITY_PENDING', 'Stage is draining its original allocations', retryable=True)
        if work.chunk is not None and not self._chunk_admissible(
                ReadyWork(work=work, resident_bytes=self._resident_by_allocation[lease.allocation_id]), chunk_frontiers):
            raise DataflowError('CAPACITY_PENDING', 'Original ordered head retains its scheduling capacity', retryable=True)
        if (work.work_id in self._allocation_by_work or work.work_id in self._released_for_phase
                or any(previous[0] == work.work_id for previous in self._released_works.values())):
            raise DataflowError('FENCED', 'Work already has an assignment or release')
        epoch = self._assignment_epoch + 1
        if epoch >= 2**63:
            raise DataflowError('BUDGET_EXCEEDED', 'Work assignment epoch exhausted')
        if (len(self._work_assignments) >= min(self._lease_limit, self._bounds.max_partitions)
                or len(self._allocation_by_work) >= min(self._lease_limit, self._bounds.max_partitions)):
            raise DataflowError('BUDGET_EXCEEDED', 'Work assignment table exceeds its original bound')
        from ..contracts.dataflow_codec import encode_wire
        encoded_bytes = len(encode_wire(work, type_name='PartitionWork', bounds=self._bounds))
        if restore_ref is not None:
            encoded_bytes += len(encode_wire(restore_ref, type_name='ArtifactRef', bounds=self._bounds))
        if encoded_bytes > self._bounds.max_control_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Work and restore references exceed the control byte bound')
        if self._execution_shares is not None:
            self._execution_shares._admit_work(self._action_id, lease.allocation_id, lease.boot_id,
                                              self._execution_cohorts((work.stage_id,)),
                                              work=work, assignment_epoch=epoch)
        self._assignment_epoch = epoch
        self._work_assignments[lease.allocation_id] = (work, epoch, restore_ref)
        self._allocation_by_work[work.work_id] = lease.allocation_id
        return self._assignment_epoch

    def _known_allocations(self):
        allocations = set(self.leases) | set(self._requests)
        if self._pending_apply is not None:
            allocations.add(self._pending_apply[1].allocation_id)
        if self._pending_retirement is not None:
            allocations.add(self._pending_retirement[0])
        return allocations

    def _recover_close_acceptance(self):
        # A lost receipt can be recovered only from the original closed intent,
        # with its exact payload/revision. SCOPE_CLOSED alone proves no exit.
        if self._close_accepted or self._close_mutation is None:
            return self._close_accepted
        read = getattr(self._resources.state, 'scope', None)
        if read is None:
            return False
        context, spec = self._close_mutation
        run_id, attempt, fence = self._owner_binding()
        if (attempt, fence) != (context.controller_epoch, context.authority_token):
            raise DataflowError('FENCED', 'Scope close belongs to the original owner')
        value = read(self.scope_id)
        if (value is not None and value['run_id'] == run_id
                and value['state'] in ('CLOSING', 'CLOSED')
                and value['close_document'] == spec
                and value['desired_revision'] == context.expected_revision + 1):
            self._close_accepted = True
            self._desired_revision = value['desired_revision']
        return self._close_accepted

    def _scope_exit_confirmed(self, *, deadline):
        # Stream every original page. In particular, the first page's empty
        # obligation list cannot stand in for later allocation observations.
        missing = self._known_allocations()
        pending_id = self._pending_apply[1].allocation_id if self._pending_apply else None
        token, snapshot_id = None, None
        pending = None
        declared_pending = None
        while True:
            if time.monotonic() >= deadline:
                return False
            page = (self._resources.get(self.scope_id) if token is None
                    else self._resources.get(self.scope_id, token))
            if snapshot_id is None:
                snapshot_id = page.get('snapshot_id')
            elif page.get('snapshot_id') != snapshot_id:
                return False
            if page.get('cleanup_obligations'):
                return False
            current_pending = {row['allocation_id'] for row in page.get('pending_and_shortfall', ())}
            if declared_pending is None:
                declared_pending = current_pending
                pending = set(current_pending)
            elif current_pending != declared_pending:
                return False  # One snapshot must retain the same original desired set.
            for row in page['allocations']:
                if row.get('cleanup') != 'CONFIRMED':
                    return False
                pending.discard(row['allocation_id'])
                missing.discard(row['allocation_id'])
            following = page.get('next_page_token')
            if following is None:
                break
            if following == token:
                raise DataflowError('INVALID_CONTRACT', 'Resource snapshot page did not advance')
            token = following
        if missing and self._close_accepted and missing == {pending_id}:
            # The original close was accepted atomically by 08, after its
            # last desired revision. No later apply can create this absent
            # pending allocation. Complete snapshot absence PLUS that sealed
            # intent proves it never became a physical owner; None alone does not.
            missing.clear()
        # An accepted launch retired before spawning may retain its original
        # REQUESTED phase. The original positive cleanup proof supersedes that
        # historical phase; an unobserved pending owner still blocks closure.
        # Only current desired/known allocations remain in memory. Historical
        # confirmed rows are consumed page by page, not accumulated for the run.
        return not missing and not pending

    def _wait_for_scope_exit(self, *, deadline, cleanup_progress):
        _, _, fence = self._owner_binding()
        while time.monotonic() < deadline:
            self._resources.reconcile_once(fence, deadline, 1)
            if cleanup_progress is not None:
                cleanup_progress(deadline)
            try:
                if self._scope_exit_confirmed(deadline=deadline):
                    return
            except ResourceError as error:
                if error.code != 'RESYNC_REQUIRED':
                    raise
            time.sleep(min(.01, max(0, deadline - time.monotonic())))
        raise DataflowError('DEADLINE_EXCEEDED', 'owned worker exit remains unconfirmed')

    def close(self, *, deadline_ms: int, cleanup_progress=None) -> None:
        if self._closed:
            return
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Close requires a positive remaining deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        self._closing = True
        if self._execution_shares is not None:
            self._execution_shares.stop_action(self._action_id)
        try:
            if self._close_mutation is None:
                if self._pending_apply is not None or self._pending_retirement is not None:
                    self._desired_revision = self._resources.get(self.scope_id)['desired_revision']
                self._close_mutation = (self._context('close-' + uuid.uuid4().hex), {
                    'mode': 'ABANDON', 'engine_receipt_ref': 'execution-close',
                    'terminate_deadline_ms': deadline_ms, 'reason': 'execution_close'})
            if not self._close_accepted:
                context, spec = self._close_mutation
                accepted = self._resources.close(context, spec)
                self._desired_revision = accepted['desired_revision']
                self._close_accepted = True
            self._wait_for_scope_exit(deadline=deadline, cleanup_progress=cleanup_progress)
        except Exception as failure:
            try:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                self._retire_after_close_failure(deadline_ms=remaining_ms,
                                                 cleanup_progress=cleanup_progress)
                self._physical_exit_confirmed = True
                self._confirm_execution_scope_exit()
            except Exception as cleanup:
                if cleanup is not failure:
                    failure.add_note('Owned worker retirement also failed: ' + str(cleanup))
            raise
        self._work_assignments.clear()
        self._allocation_by_work.clear()
        self._pending_apply = None
        self._pending_retirement = None
        self._closed = True
        self._physical_exit_confirmed = True
        self._confirm_execution_scope_exit()

    def _retire_after_close_failure(self, *, deadline_ms: int, cleanup_progress=None) -> None:
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('DEADLINE_EXCEEDED', 'scope close exhausted its cleanup deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        closed = self._recover_close_acceptance()
        if not closed:
            allocations = tuple(sorted(self._known_allocations()))
            if allocations:
                if self._close_fallback is None:
                    self._desired_revision = self._resources.get(self.scope_id)['desired_revision']
                    retirements = tuple(ReleaseSpec(allocation_id, 'ABANDON',
                        'close-failed-' + allocation_id, deadline_ms, 'scope_close_failed')
                        for allocation_id in allocations)
                    self._close_fallback = (self._context('retire-' + uuid.uuid4().hex),
                        ResourcePlan(self.scope_id, (), retirements))
                context, plan = self._close_fallback
                try:
                    accepted = self._resources.apply(context, plan)
                    self._desired_revision = accepted['desired_revision']
                except ResourceError as error:
                    if error.code != 'SCOPE_CLOSED':
                        raise
                    # Keep every uncertain identity. The full observation below
                    # must still prove exit (or the original accepted close).
                    self._recover_close_acceptance()
        self._wait_for_scope_exit(deadline=deadline, cleanup_progress=cleanup_progress)


    # -- E013 complete ----------------------------------------------------
    def complete(self, work_id: str, *, assignment_epoch: int, completion_ref: ArtifactRef | str) -> None:
        """Release a logical work slot only for its exact cleanup confirmation."""
        if type(assignment_epoch) is not int or not 0 < assignment_epoch < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Logical completion requires epoch and original work evidence')
        released = (work_id, assignment_epoch, completion_ref)
        if released in self._released_works.values():
            return
        if any(previous[:2] == released[:2] for previous in self._released_works.values()):
            raise DataflowError('INVALID_CONTRACT', 'Released work changed its original evidence')
        allocation = self._allocation_by_work.get(work_id)
        if allocation is None or self._work_assignments[allocation][1] != assignment_epoch:
            raise DataflowError('FENCED', 'Work release does not own an occupied logical slot')
        work = self._work_assignments[allocation][0]
        from ..contracts.chunk_work import validate_chunk_work, validate_work_completion_identity
        policy = (validate_chunk_work(work, action_id=self._action_id, plan_revision=self._physical.plan_revision,
            stages=self._physical.stages, splits=self._physical.splits,
            policies=self._physical.chunk_policies, bounds=self._bounds)
            if work.chunk is not None else None)
        validate_work_completion_identity(completion_ref, chunk_policy=policy)
        maximum = self._bounds.max_pending_events if self._physical.chunk_policies else self._bounds.max_partitions
        if len(self._released_for_phase) >= maximum:
            raise DataflowError('BUDGET_EXCEEDED', 'Unacknowledged work releases exceed the original metadata window')
        if self._execution_shares is not None:
            lease = self.leases[allocation]
            self._execution_shares.complete_work((allocation, lease.boot_id),
                work_id=work_id, assignment_epoch=assignment_epoch)
        self._released_works[allocation] = released
        self._released_work_specs[allocation] = work
        self._released_for_phase[work_id] = 'whole' if policy is None else policy.handoff_mode
        del self._work_assignments[allocation]
        del self._allocation_by_work[work_id]

    @property
    def released_work_ids(self) -> tuple[str, ...]:
        """Current bounded release evidence, awaiting a covering phase ACK."""
        return tuple(sorted(self._released_for_phase))

    def complete_phase(self, *, commit_id: str, completed_work_ids) -> None:
        """Compress released logical work covered by the original phase ACK."""
        if (type(commit_id) is not str or len(commit_id) != 64
                or set(commit_id) - set('0123456789abcdef')):
            raise DataflowError('INVALID_CONTRACT', 'Phase ACK requires its original commit identity')
        members = self._released_members(completed_work_ids)
        for member in members:
            del self._released_for_phase[member]
        self._release_inactive_execution_progress()

    def _released_members(self, work_ids, *, memory_only=False):
        maximum = self._bounds.max_pending_events if self._physical.chunk_policies else self._bounds.max_partitions
        if (type(work_ids) not in (tuple, list) or len(work_ids) > maximum
                or any(type(member) is not str for member in work_ids)
                or len(set(work_ids)) != len(work_ids) or self._allocation_by_work.keys() & set(work_ids)
                or not set(work_ids) <= self._released_for_phase.keys()
                or memory_only and any(self._released_for_phase[key] != 'memory_incremental' for key in work_ids)):
            raise DataflowError('INVALID_CONTRACT', 'Compaction does not match original released logical work')
        return work_ids

    def retire_independent_releases(self, *, work_ids: tuple[str, ...]) -> None:
        """Compact real work releases after 03 validates independent final heads.

        This forgets only release deduplication metadata. It grants no physical
        capacity, consumer progress, source credit, or whole-action publication.
        """
        if self._physical.operator_checkpoint is None:
            raise DataflowError('FENCED', 'Independent completion lacks its sealed protocol')
        members = self._released_members(work_ids)
        for member in members:
            del self._released_for_phase[member]
        self._release_inactive_execution_progress()

    def retire_memory_releases(self, *, work_ids: tuple[str, ...]) -> None:
        """Compact memory releases after 03 verifies complete downstream custody.

        The caller proves real peer release and every original work release.
        This removes only bounded deduplication summaries, preserving the last
        release per allocation. It neither creates a cut ACK nor returns any
        physical or storage capacity or advances the source/domain frontier.
        """
        members = self._released_members(work_ids, memory_only=True)
        for member in members:
            del self._released_for_phase[member]
        self._release_inactive_execution_progress()

    @property
    def physical_exit_confirmed(self):
        return self._physical_exit_confirmed

    # -- E014 drain -------------------------------------------------------
    def _release_lease(self, allocation_id: str, *, deadline_ms: int, reason: str, parked_image=None) -> bool:
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Worker exit requires a positive remaining deadline')
        deadline = time.monotonic() + deadline_ms / 1000.0
        lease = self.leases.get(allocation_id)
        if lease is None or allocation_id not in self._lease_stage:
            raise DataflowError('FENCED', 'Worker exit is outside the original scheduler scope')
        if allocation_id in self._work_assignments:
            if parked_image is None:
                raise DataflowError('CAPACITY_PENDING', 'Normal worker exit requires its original logical release',
                                    retryable=True, context={'allocation_id': allocation_id})
            self._validate_parked_worker(lease, parked_image)
        elif parked_image is not None:
            raise DataflowError('FENCED', 'Parked worker no longer owns its saved logical work')
        grant = json.loads(self.grants[allocation_id])
        if grant['scope_id'] != self.scope_id or grant['boot_id'] != lease.boot_id:
            raise DataflowError('FENCED', 'Worker exit differs from its original physical grant')
        run_id, attempt, fence = self._owner_binding()
        if (grant['run_id'], grant['attempt'], grant['fence']) != (run_id, attempt, fence):
            raise DataflowError('FENCED', 'Worker exit belongs to another execution owner')
        if self._pending_apply is not None:
            raise DataflowError('CAPACITY_PENDING', 'Original worker launch remains unconfirmed',
                                retryable=True)
        if self._pending_retirement is not None and self._pending_retirement[0] != allocation_id:
            raise DataflowError('CAPACITY_PENDING', 'Another original worker retirement remains unconfirmed',
                                retryable=True)
        if allocation_id not in self._retirements:
            if time.monotonic() >= deadline:
                return False
            context = self._context(uuid.uuid4().hex)
            release = ReleaseSpec(allocation_id, 'DRAINED', 'drain-' + allocation_id, deadline_ms, reason)
            desired = tuple(request for key, request in self._requests.items() if key != allocation_id)
            self._retirements[allocation_id] = release
            self._pending_retirement = (allocation_id, context,
                ResourcePlan(self.scope_id, desired, tuple(self._retirements.values())))
        if self._pending_retirement is not None:
            _, context, plan = self._pending_retirement
            if context.controller_epoch != attempt or context.authority_token != fence:
                raise DataflowError('FENCED', 'Worker retirement belongs to a different owner')
            if time.monotonic() >= deadline:
                return False
            try:
                accepted = self._resources.apply(context, plan)
            except ResourceError as error:
                if not error.retriable:
                    raise
                raise DataflowError('CAPACITY_PENDING', str(error), retryable=True,
                                    context={'allocation_id': allocation_id}) from error
            except Exception as error:
                raise DataflowError('CAPACITY_PENDING', 'Original worker retirement remains unconfirmed',
                                    retryable=True, context={'allocation_id': allocation_id}) from error
            self._requests.pop(allocation_id, None)
            self._desired_revision = accepted['desired_revision']
            self._pending_retirement = None
        while True:
            if time.monotonic() >= deadline:
                return False
            self._resources.reconcile_once(fence, deadline, 16)
            try:
                observation = self._observation(allocation_id, deadline=deadline)
            except DataflowError as error:
                if error.code != 'CAPACITY_PENDING':
                    raise
                observation = None
            if (observation is not None and observation.get('cleanup') == 'CONFIRMED'
                    and observation.get('boot_id') in (None, self.leases[allocation_id].boot_id)):
                if self._execution_shares is not None:
                    self._execution_shares.confirm_holder_exit(
                        (allocation_id, self.leases[allocation_id].boot_id))
                self._resident_used -= self._resident_by_allocation.pop(allocation_id, 0)
                assignment = self._work_assignments.pop(allocation_id, None)
                if assignment is not None:
                    self._allocation_by_work.pop(assignment[0].work_id, None)
                self._retirements.pop(allocation_id, None)
                for operation, (_, allocation) in tuple(self._allocation_by_operation.items()):
                    if allocation == allocation_id:
                        del self._allocation_by_operation[operation]
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(min(.01, max(0, deadline - time.monotonic())))

    def drain(self, stage_id: str, *, deadline_ms: int) -> None:
        if stage_id not in self._stages:
            raise DataflowError("INVALID_CONTRACT", "unknown stage: " + stage_id)
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError("INVALID_CONTRACT", "drain deadline_ms must be a positive int")
        deadline = time.monotonic() + deadline_ms / 1000.0
        self._draining_stages.add(stage_id)
        pending = [work.work_id for work, _, _ in self._work_assignments.values() if work.stage_id == stage_id]
        if pending:
            # Non-migratable state: never preempt a model whose work is unfinished.
            raise DataflowError("DEADLINE_EXCEEDED", "stage has unfinished work: " + stage_id,
                                context={"stage_id": stage_id, "pending": len(pending)})
        while (self._pending_apply is not None
               and stage_id in self._allocation_stages(self._pending_apply[1].allocation_id)):
            work, lease, context, _ = self._pending_apply
            _, attempt, fence = self._owner_binding()
            if (context.controller_epoch, context.authority_token) != (attempt, fence):
                raise DataflowError('FENCED', 'Pending launch belongs to another execution owner')
            if int((deadline - time.monotonic()) * 1000) <= 0:
                raise DataflowError('DEADLINE_EXCEEDED', 'Stage launch acceptance remains unconfirmed',
                                    context={'stage_id': stage_id, 'allocation_id': lease.allocation_id})
            try:
                self._apply_launch()
            except DataflowError as error:
                if error.code != 'CAPACITY_PENDING':
                    raise
                time.sleep(min(.01, max(0, deadline - time.monotonic())))
        leases = [alloc for alloc in self._lease_stage if stage_id in self._allocation_stages(alloc)]
        for allocation_id in leases:
            while allocation_id in self.leases:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    raise DataflowError('DEADLINE_EXCEEDED', 'Stage physical exit remains unconfirmed',
                                        context={'stage_id': stage_id, 'allocation_id': allocation_id})
                try:
                    self.retire_worker(self.leases[allocation_id], deadline_ms=remaining_ms)
                except DataflowError as error:
                    if error.code != 'CAPACITY_PENDING':
                        raise
                    time.sleep(min(.01, max(0, deadline - time.monotonic())))
        self._draining_stages.discard(stage_id)

    def _validate_parked_worker(self, lease, image):
        from ..contracts.dataflow import RecoveryImage
        from ..contracts.recovery_contract import identity
        assignment = self._work_assignments.get(lease.allocation_id)
        from ..contracts.operator_park import OperatorWorkPark, validate_operator_park_binding
        if type(image) is OperatorWorkPark and assignment is not None:
            work, epoch, _ = assignment
            run_id, attempt, fence = self._owner_binding()
            validate_operator_park_binding(image, physical=self._physical, work=work, lease=lease,
                assignment_epoch=epoch, run_id=run_id, action_id=self._action_id,
                attempt=attempt, fence=fence, bounds=self._bounds)
            return
        if assignment is None or type(image) is not RecoveryImage:
            raise DataflowError('FENCED', 'Parking requires the original occupied work and ACK image')
        work, epoch, _ = assignment
        run_id, _, _ = self._owner_binding()
        contribution = next((value for value in image.contributions if value.work_id == work.work_id), None)
        if (work.chunk is not None or image.cut.work_specs is None
                or image.cut.plan_revision != self._physical.plan_revision
                or image.commit_id != identity([run_id, self._action_id, image.cut.sequence])
                or image.cut.work_specs.get(work.work_id) != work
                or image.cut.work_assignments.get(work.work_id) != (lease.allocation_id, lease.boot_id, epoch)
                or work.work_id not in image.resume_work_ids or work.work_id in image.completed_work
                or contribution is None or contribution.completion_ref is not None
                or contribution.local_boundary_ref is None or contribution.cut_id != image.cut.cut_id
                or (contribution.allocation_id, contribution.boot_id, contribution.assignment_epoch)
                   != (lease.allocation_id, lease.boot_id, epoch)):
            raise DataflowError('FENCED', 'Parking changed the original ACKed unfinished work')

    def retire_worker(self, lease: WorkerLease, *, deadline_ms: int, parked_image=None) -> None:
        """Retire a drained allocation, optionally parking its exact unfinished work.

        The sole driver supplies 13's latest confirmed image or independent
        quiet-work receipt after saver release and Drain. This proves
        resumability, not natural completion or physical
        exit. Both physical and logical occupancy remain until 08 confirms exit.
        """
        if type(deadline_ms) is not int or deadline_ms <= 0:
            raise DataflowError('INVALID_CONTRACT', 'Worker exit requires a positive remaining deadline')
        allocation = lease.allocation_id
        current = self.leases.get(allocation)
        if current is None or replace(current, expires_at_ms=lease.expires_at_ms) != lease:
            raise DataflowError('FENCED', 'Worker exit differs from the original physical lease')
        if not self._release_lease(allocation, deadline_ms=deadline_ms,
                                   reason='stage_drain', parked_image=parked_image):
            raise DataflowError('DEADLINE_EXCEEDED', 'Original worker exit is unconfirmed',
                                context={'allocation_id': allocation})
        del self.leases[allocation]
        del self._lease_stage[allocation]
        self._released_works.pop(allocation, None)
        self._released_work_specs.pop(allocation, None)
        self.grants.pop(allocation, None)
        self.grant_refs.pop(allocation, None)
        self._physical_bindings.pop(allocation, None)
        self._composition_by_allocation.pop(allocation, None)
        self._release_inactive_execution_progress()
