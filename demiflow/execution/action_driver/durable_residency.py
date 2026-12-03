"""Journal-backed transfer of a bounded durable window between resident groups.

Parking is not consumption ACK. The producer's credit remains in its actual
snapshot; only an actual consumer frontier can mark a delivery consumed.
"""

from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.checkpoint.residency import DURABLE_SCHEMA as SCHEMA, PARTITION_SCHEMA, member_partitions
from demiflow.execution.scheduler.residency import partition_phases, choose_durable_phase


class DurableResidency:
    def __init__(self, physical, graph, exchange, *, bounds, prior, image, restore_outputs=None):
        self._bounds = bounds
        self._physical = physical
        self._sources = frozenset(graph.sources)
        self._exchange = exchange
        self.visited = set()
        self.completed = set()
        self.epoch = 0
        self.active_index = 0
        from demiflow.execution.scheduler.residency import value_predecessors
        members = {s.stage_id: s.partitions for s in physical.stages}
        self._value_inputs = {s: {p for predecessor in predecessors for p in members[predecessor]}
                              for s, predecessors in value_predecessors(physical).items()}
        phases = partition_phases(physical)
        self.groups = tuple(group for group, _ in phases)
        self.partition_groups = tuple(parts for _, parts in phases)
        self.all_partitions = {p for s in physical.stages for p in s.partitions}
        self.schema = (PARTITION_SCHEMA if any(set(parts) != {
            part for sid in group for part in members[sid]} for group, parts in phases) else SCHEMA)
        if prior is not None:
            if prior['schema'] != self.schema:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'cannot reinterpret finite phase history as parked streaming')
            exchange.restore_parked_channels(prior)
            active = member_partitions(physical, prior, 'active')
            self.visited = member_partitions(physical, prior, 'visited') | active
            self.completed = member_partitions(physical, prior, 'completed')
            self.completed.update(self._confirmed_partitions(image))
            if prior['phase_complete']:
                candidate = self.completed | active
                if candidate == self.all_partitions:
                    # A non-final cut may have observed completion while its
                    # participants were freezing. Reopen the last real owner to
                    # obtain final publication, without inventing a contribution.
                    self.epoch = image.cut.sequence
                    self.active_index = next(i for i, g in enumerate(self.partition_groups)
                                             if set(g) == active)
                    if restore_outputs is not None:
                        restore_outputs()
                    return
                self.completed = candidate
            self.epoch = image.cut.sequence
        if restore_outputs is not None:
            restore_outputs()
        self.active_index = choose_durable_phase(self._physical, self.groups, self.partition_groups,
            completed=self.completed, value_inputs=self._value_inputs, sources=self._sources,
            finite_seals=self._exchange.finite_seals, edge_eoi=self._exchange.edge_eoi,
            waiting_for=self._parked_work_ready)

    def _confirmed_partitions(self, image):
        confirmed = getattr(image, 'completed_work', {})
        if not confirmed:
            return set()
        from demiflow.execution.contracts.dataflow_codec import compute_participant_id

        owners = {compute_participant_id(stage.stage_id, p): p for stage in self._physical.stages
                  for p in stage.partitions}
        return {owners[item.participant_id] for item in image.contributions
                if item.completion_ref is not None and confirmed.get(item.work_id) == item.completion_ref}

    def _parked_work_ready(self, partitions):
        return self._exchange.parked_work_ready(partitions, self._physical.exchanges)

    def launched(self, endpoints, by_partition, *, active_work_assignments):
        assignments = []
        for endpoint in endpoints.values():
            binding = endpoint._work_binding
            if binding is None or binding[0] not in active_work_assignments:
                continue
            work, owner = active_work_assignments[binding[0]]
            if (not endpoint._work_started or work.work_id != binding[0]
                    or owner != (endpoint._allocation_id, endpoint._boot_id, binding[1])
                    or by_partition.get(work.partition_id) is not endpoint):
                raise DataflowError('FENCED', 'Parked inputs require their actual started work and epoch')
            assignments.append((endpoint, {work.partition_id}))
        yield from self._exchange.launch_parked(assignments, by_partition, self._physical.exchanges)
        active_sources = any(set(s.occurrences) & self._sources
                             for s in self._physical.stages if s.stage_id in self.groups[self.active_index])
        if not active_sources and not self.can_drain_in_place():
            for endpoint, _ in assignments:
                endpoint.send_business({'kind': 'park'})

    def can_drain_in_place(self):
        """The current cohort can finish without running an absent peer."""
        active = set(self.partition_groups[self.active_index])
        if any(self._value_inputs.get(stage, set()) - self.completed for stage in self.groups[self.active_index]):
            return False
        for edge in self._physical.exchanges:
            producers, consumers = set(edge.producer_partitions), set(edge.consumer_partitions)
            if not active.intersection(producers | consumers):
                continue
            if (edge.mode == 'durable_incremental'
                    or edge.mode == 'memory_incremental' and not (producers | consumers) <= active):
                # Completed producers cannot run again to unblock this cohort.
                # launch_parked replays their actual retained deliveries and
                # target EOI proofs; these still decide when the input ends.
                # Parking their last consumer on every launch would preserve
                # the same unfinished cut forever. Unfinished/absent producers
                # still require an ordinary durable phase handoff.
                if not producers <= self.completed or not consumers <= active | self.completed:
                    return False
            if (edge.mode == 'finite_sealed' and active.intersection(consumers)
                    and producers - active and edge.channel_id not in self._exchange.finite_seals):
                return False
        return True

    def final(self, phase_done):
        return phase_done and self.all_partitions <= (
            self.completed | set(self.partition_groups[self.active_index]))

    def can_continue_after_cut(self, image):
        """Keep a live unfinished cohort selected by the original ACKed facts.

        A periodic cut can precede a source's next real read, including the
        read that discovers EOF. If no other cohort has input, retiring and
        reconstructing that same source on every cut can consume each entire
        interval in startup. Receipt/resume of its original work is sufficient;
        it still obeys the same source and delivery credits. This is permission
        to continue, not proof that the cohort or its source has finished.
        """
        if self.can_drain_in_place():
            return True
        completed = self.completed | self._confirmed_partitions(image)
        if set(self.partition_groups[self.active_index]) <= completed:
            return False
        selected = choose_durable_phase(self._physical, self.groups, self.partition_groups,
            completed=completed, value_inputs=self._value_inputs, sources=self._sources,
            finite_seals=self._exchange.finite_seals, edge_eoi=self._exchange.edge_eoi,
            waiting_for=self._parked_work_ready)
        return selected == self.active_index

    def metadata(self, phase_done, satisfied_splits):
        from demiflow.execution.checkpoint.residency import durable_metadata
        return durable_metadata(self._physical, schema=self.schema, epoch=self.epoch,
            active_stages=self.groups[self.active_index], active_partitions=self.partition_groups[self.active_index],
            visited=self.visited, completed=self.completed - set(self.partition_groups[self.active_index]),
            phase_done=phase_done,
            finite_seals=self._exchange.finite_seals, satisfied_splits=satisfied_splits,
            deliveries=self._exchange.parked_snapshot(), edge_eoi=self._exchange.edge_eoi,
            satisfied_inputs=self._exchange.satisfied_inputs, bounds=self._bounds)


    def committed(self, image, phase_done, *, residency, keep_current=False):
        if keep_current and (phase_done or not self.can_continue_after_cut(image)):
            raise DataflowError('INVALID_CONTRACT', 'Only an unfinished runnable cohort may stay resident')
        self.visited.update(self.partition_groups[self.active_index])
        self.completed.update(self._confirmed_partitions(image))
        if phase_done:
            self.completed.update(self.partition_groups[self.active_index])
        self._exchange.committed_parked(image)
        self.epoch = image.cut.sequence
        if keep_current:
            return
        self.active_index = choose_durable_phase(self._physical, self.groups, self.partition_groups,
            completed=self.completed, value_inputs=self._value_inputs, sources=self._sources,
            finite_seals=self._exchange.finite_seals, edge_eoi=self._exchange.edge_eoi,
            waiting_for=self._parked_work_ready)
