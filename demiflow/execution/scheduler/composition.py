"""Selection and retained confirmation of the original sealed resource facts.

16 owns the closed values; 04 proves compositions; 08 supplies actual bindings.
These methods only bind them to the scheduler's existing allocation lifecycle.
"""
from dataclasses import replace
import time

from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_errors import DataflowError
from ...resources.contracts import ResourceProfile


class CompositionPlacement:
    """Internal scheduler implementation of the physical composition boundary."""

    def _init_compositions(self):
        self._compositions = getattr(self._physical, 'physical_compositions', None)
        self._composition_profiles = {}
        self._composition_by_allocation = {}
        self._physical_bindings = {}
        if self._compositions is not None:
            # The PhysicalDataflow DTO already froze and checked this map. Keep
            # its original objects; do not recompute 04's common-instance costs.
            self._composition_profiles = {key: ResourceProfile(**thaw_json(value['required_profile']))
                                          for key, value in self._compositions.items()}

    def _require_composition(self):
        # The native execution marker is already 16's explicit new-execution
        # contract. Missing proof must not silently fall back to stage profiles.
        # Historical fact loading is owned by 04/06, outside this scheduler.
        if self._physical.native_call_schema is not None and self._compositions is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'New execution requires its original sealed physical composition')
        if self._physical.native_call_schema is not None and self._control_layout is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'New execution requires its original sealed control layout')

    def _composition_candidates(self, stage_id, *, host_id=None, input_refs=()):
        if self._compositions is None:
            yield None  # Historical component projection; 04/06/08 own execute admission.
            return
        candidates = [value for value in self._compositions.values() if stage_id in value['stage_ids']
                      and not self._draining_stages.intersection(value['stage_ids'])]
        candidates.sort(key=lambda value: (value['required_profile']['requests']['memory_bytes'],
            value['required_profile']['requests']['cpu_millis'], value['composition_id']))
        for value in candidates:
            profile = self._composition_profiles[value['composition_id']]
            if not self._hosts or any((host_id is None or host.host_id == host_id)
                    and profile.requests['cpu_millis'] <= host.logical_resources.get('cpu_millis', 0)
                    and profile.requests['memory_bytes'] <= host.logical_resources.get('memory_bytes', 0)
                    and all(self._host_allowed(stage, profile, host, input_refs=input_refs)
                            and self._transport_host_allowed(stage, host.host_id)
                            for stage in value['stage_ids']) for host in self._hosts):
                yield value

    def _preferred_composition(self, stage_id, *, host_id=None, input_refs=()):
        for value in self._composition_candidates(stage_id, host_id=host_id, input_refs=input_refs):
            return value
        raise DataflowError('RESOURCE_INFEASIBLE', 'No sealed physical composition fits a verified host')

    def _composition_profile(self, composition, stage_id):
        return (self._stages[stage_id].profile if composition is None else
                self._composition_profiles[composition['composition_id']])

    def _allocation_profile(self, allocation_id):
        lease = self.leases.get(allocation_id)
        if lease is None and self._pending_apply is not None and self._pending_apply[1].allocation_id == allocation_id:
            lease = self._pending_apply[1]
        return self._composition_profile(self._composition_by_allocation.get(allocation_id), lease.stage_id)

    def _allocation_stages(self, allocation_id):
        composition = self._composition_by_allocation.get(allocation_id)
        if composition is not None:
            return tuple(composition['stage_ids'])
        lease = self.leases.get(allocation_id)
        if lease is None and self._pending_apply is not None and self._pending_apply[1].allocation_id == allocation_id:
            lease = self._pending_apply[1]
        return () if lease is None else (lease.stage_id,)

    def _active_composition_stages(self):
        return {stage for allocation in self._resident_by_allocation for stage in self._allocation_stages(allocation)}

    def _composition_demand(self, work, *, host_id=None):
        composition = self._preferred_composition(work.stage_id, host_id=host_id, input_refs=work.input_refs)
        profile = self._composition_profile(composition, work.stage_id)
        if composition is not None and work.resident_bytes > profile.requests['memory_bytes']:
            raise DataflowError('RESOURCE_INFEASIBLE', 'Original work exceeds the sealed composition requirement')
        return composition, profile, max(work.resident_bytes, profile.requests['memory_bytes'])

    def _place_composition(self, work, *, host_id=None):
        failure = None
        for composition in self._composition_candidates(work.stage_id, host_id=host_id, input_refs=work.input_refs):
            profile = self._composition_profile(composition, work.stage_id)
            resident = max(work.resident_bytes, profile.requests['memory_bytes'])
            if composition is not None and work.resident_bytes > profile.requests['memory_bytes']:
                continue
            try:
                chosen = self._place_demands(((work.stage_id, profile, work.operation_id, resident),),
                    include_live=True, work_inputs={work.operation_id: work.input_refs},
                    requested_hosts={} if host_id is None else {work.operation_id: host_id},
                    compositions={work.operation_id: composition})[work.operation_id]
            except DataflowError as error:
                if error.code not in ('CAPACITY_PENDING', 'RESOURCE_INFEASIBLE'):
                    raise
                if failure is None or error.code == 'CAPACITY_PENDING':
                    failure = error
                continue
            return composition, profile, resident, chosen
        if failure is not None:
            raise failure
        raise DataflowError('RESOURCE_INFEASIBLE', 'No original sealed composition can serve this work')

    def _retain_observed_capacity(self, lease, observation):
        # Normalization is original physical occupation, not a larger grant.
        # Never shrink this local charge before original retirement confirms.
        previous = self._resident_by_allocation[lease.allocation_id]
        resident = max(previous, observation['effective_resources']['memory_bytes'])
        self._resident_by_allocation[lease.allocation_id] = resident
        self._resident_used += resident - previous
        self._cumulative_cost += resident - previous

    def _lease_serves(self, lease, work):
        return (work.stage_id in self._allocation_stages(lease.allocation_id)
                and work.partition_id in self._stages[work.stage_id].partitions
                and work.partition_id in lease.partition_ids)

    def composition_for(self, lease):
        """Return the sealed selected composition for original assignment assembly.

        Available during prepare and after acceptance. None is historical lack
        of proof, never a newly inferred composition or execution permission.
        """
        ref = self.grant_refs.get(lease.allocation_id)
        if (ref is None or (ref.digest, ref.size_bytes, ref.store_id) !=
                (lease.grant_ref.digest, lease.grant_ref.size_bytes, lease.grant_ref.store_id)
                or lease.allocation_id in self.leases and ref != lease.grant_ref):
            raise DataflowError('FENCED', 'Composition query differs from its original grant')
        import json
        grant = json.loads(self.grants[lease.allocation_id])
        if grant['boot_id'] != lease.boot_id or grant['stage_id'] != lease.stage_id:
            raise DataflowError('FENCED', 'Composition query differs from its original worker')
        return self._composition_by_allocation.get(lease.allocation_id)

    def confirm_physical_binding(self, lease, binding, *, deadline_ms):
        """Retain 08's actual binding after original physical confirmation.

        The driver passes the same binding delivered by its original endpoint.
        This checks its immutable request, current provider observation and all
        identity fields; it neither constructs a binding nor grants resources.
        Exact retries are idempotent. A replacement requires physical retirement.
        """
        from ..contracts.physical_composition import freeze_physical_binding
        from ..contracts.dataflow_codec import artifact_reference_fields
        if type(deadline_ms) is not int or not 0 < deadline_ms < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Binding confirmation requires the remaining startup deadline')
        deadline = time.monotonic() + deadline_ms / 1000
        current = self.leases.get(lease.allocation_id)
        if (self._closed or self._closing or current is None
                or replace(current, expires_at_ms=lease.expires_at_ms) != lease
                or current.expires_at_ms <= int(time.time() * 1000)
                or lease.allocation_id in self._retirements):
            raise DataflowError('FENCED', 'Actual binding has no original live allocation')
        composition = self.composition_for(lease)
        if composition is None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Original plan has no sealed composition')
        value = freeze_physical_binding(binding, bounds=self._bounds)
        if value is None:
            raise DataflowError('CAPACITY_PENDING', 'Actual physical binding is not confirmed', retryable=True)
        run, attempt, fence = self._owner_binding()
        expected = dict(run_id=run, action_id=self._action_id, attempt=attempt, fence=fence,
            controller_epoch=attempt, plan_id=self._physical.plan_id, plan_revision=self._physical.plan_revision,
            scope_id=self.scope_id, allocation_id=lease.allocation_id, boot_id=lease.boot_id,
            grant_ref=artifact_reference_fields(self.grant_refs[lease.allocation_id]),
            composition_id=composition['composition_id'])
        if any(value[key] != expected[key] for key in expected):
            raise DataflowError('FENCED', 'Actual binding differs from the original selected composition or grant')
        previous = self._physical_bindings.get(lease.allocation_id)
        if previous is not None and value != previous:
            raise DataflowError('FENCED', 'Actual binding changed without original physical retirement')
        spec_hash, observation = self._binding_observation(lease.allocation_id)
        if observation is None or observation.get('observation') != 'FRESH':
            raise DataflowError('CAPACITY_PENDING', 'Actual binding awaits its original fresh observation', retryable=True)
        if (spec_hash != value['spec_hash']
                or observation.get('effective_resources') != thaw_json(value['effective_resources'])):
            raise DataflowError('FENCED', 'Actual binding differs from the original admitted resource observation')
        revision = observation.get('observation_revision')
        if type(revision) is not int or revision < value['observation_revision']:
            raise DataflowError('CAPACITY_PENDING', 'Actual binding observation is not yet confirmed', retryable=True)
        if not self._matches_running_worker(lease, observation, work_authority=False):
            raise DataflowError('CAPACITY_PENDING', 'Actual binding lacks sufficient original physical proof', retryable=True)
        if time.monotonic() >= deadline:
            raise DataflowError('CAPACITY_PENDING', 'Actual binding confirmation exceeded its startup deadline', retryable=True)
        self._retain_observed_capacity(lease, observation)
        self._place_demands((), include_live=True)
        if time.monotonic() >= deadline:
            raise DataflowError('CAPACITY_PENDING', 'Binding capacity check exceeded its startup deadline', retryable=True)
        self._physical_bindings[lease.allocation_id] = value

    def physical_binding(self, lease):
        """Return the retained original fact for delivery; absence gives no authority."""
        self.composition_for(lease)
        return self._physical_bindings.get(lease.allocation_id)

    def _binding_observation(self, allocation_id):
        # read_allocation's observation deliberately excludes immutable spec
        # identity. Consume 08's public paired projection, never an invented
        # observation field or its private allocator table.
        read = getattr(self._resources.state, 'read_allocation_identity', None)
        original = read(self.scope_id, allocation_id) if callable(read) else None
        if original is None:
            return None, None
        observation = original.get('observation')
        if observation is not None and (observation.get('allocation_id') != allocation_id
                or observation.get('scope_id', self.scope_id) != self.scope_id):
            raise DataflowError('FENCED', 'Physical binding observation changed its original allocation')
        return original.get('spec_hash'), observation

    def _composition_binding_matches(self, lease, observation):
        if self._composition_by_allocation.get(lease.allocation_id) is None:
            return True  # Old protocol facts remain subject to08's original K3 gate.
        binding = self._physical_bindings.get(lease.allocation_id)
        if binding is None:
            return False
        spec_hash, original = self._binding_observation(lease.allocation_id)
        if original is None or not self._matches_running_worker(lease, original, work_authority=False):
            return False
        if (spec_hash != binding['spec_hash']
                or original.get('effective_resources') != thaw_json(binding['effective_resources'])
                or observation.get('effective_resources') != thaw_json(binding['effective_resources'])):
            raise DataflowError('FENCED', 'Running resources differ from the confirmed original binding')
        revision = observation.get('observation_revision')
        latest = original.get('observation_revision')
        return (type(revision) is int and type(latest) is int
                and latest >= revision >= binding['observation_revision'])
