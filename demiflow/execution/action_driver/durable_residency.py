"""Journal-backed transfer of a bounded durable window between resident groups.

Parking is not consumption ACK. The producer's credit remains in its actual
snapshot; only an actual consumer frontier can mark a delivery consumed.
"""

from demiflow.execution.contracts.dataflow_errors import DataflowError

from demiflow.execution.checkpoint.residency import DURABLE_SCHEMA as SCHEMA, PARTITION_SCHEMA, WORK_SCHEMA, member_partitions
from demiflow.execution.scheduler.residency import partition_phases, choose_durable_phase


class DurableResidency:
    def __init__(self, physical, graph, exchange, *, bounds, prior, image,
                 assert_recovered_custody=None, restore_outputs=None):
        self._bounds = bounds
        self._physical = physical
        self._sources = frozenset(graph.sources)
        self._exchange = exchange
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        chunk_occurrences = {occ for policy in physical.chunk_policies.values()
                             for occ in policy.occurrences[1:]}
        self._whole_members = {compute_whole_work_id(graph.action_id, physical.plan_revision, stage.stage_id, p):
            (stage.stage_id, p) for stage in physical.stages if not set(stage.occurrences) & chunk_occurrences
            for p in stage.partitions}
        self._confirmed_work_ids = self._confirmed_ids(image)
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
            if prior['schema'] not in (self.schema, WORK_SCHEMA):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'cannot reinterpret finite phase history as parked streaming')
            exchange.restore_parked_channels(prior, image=image,
                assert_recovered_custody=assert_recovered_custody)
            active = member_partitions(physical, prior, 'active')
            self.visited = member_partitions(physical, prior, 'visited') | active
            claimed = member_partitions(physical, prior, 'completed')
            self.completed = self._confirmed_partitions(image)
            if not claimed <= self.completed:
                raise DataflowError('INCOMPATIBLE_HISTORY', 'Parked history lacks original confirmed work completion')
            if prior['phase_complete']:
                if not active <= self.completed:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Finished parked phase lacks its exact work proof')
                candidate = self.completed
                if candidate == self.all_partitions:
                    # Final publication uses the original confirmed work; the
                    # driver will not dispatch these completed IDs again.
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

    @staticmethod
    def _confirmed_ids(image):
        if image is None:
            return frozenset()
        return frozenset(item.work_id for item in image.contributions
            if item.completion_ref is not None
            and image.completed_work.get(item.work_id) == item.completion_ref)

    def _parked_work_ready(self, partitions):
        return self._exchange.parked_work_ready(partitions, self._physical.exchanges)

    def launched(self, endpoints, by_partition, *, active_work_assignments):
        assignments = []
        for endpoint in endpoints.values():
            binding = endpoint.logical_worker_identity[1]
            if binding is None or binding[0] not in active_work_assignments:
                continue
            work, owner = active_work_assignments[binding[0]]
            if (not endpoint.binding_snapshot().work_started or work.work_id != binding[0]
                    or owner != (*endpoint.worker_identity, binding[1])
                    or by_partition.get(work.partition_id) is not endpoint):
                raise DataflowError('FENCED', 'Parked inputs require their actual started work and epoch')
            assignments.append((endpoint, {work.partition_id}))
        if self._physical.operator_checkpoint is not None:
            # Independent restore already contains the exact original inputs.
            # The bounded park policy was installed before the first resume.
            source_stages = {stage.stage_id for stage in self._physical.stages
                             if self._sources.intersection(stage.occurrences)}
            # A bound live component drains in place. Parking it here can
            # stop its finite input or replay before the first row, while
            # its receivers require EOF before reporting phase retirement.
            direct = self._exchange.direct_partitions()
            for endpoint, _ in assignments:
                work_id, epoch = endpoint.logical_worker_identity[1]
                work = active_work_assignments[work_id][0]
                if work.stage_id not in source_stages and work.partition_id not in direct:
                    endpoint.send_business({'kind': 'park', 'work_id': work_id, 'assignment_epoch': epoch})
            # Saved rows use their independent replay adapter. Original
            # directed stop/tail controls still belong to 11 across rotations.
            for spec in self._physical.exchanges:
                for target, command in self._exchange.close_satisfied_outputs(spec, by_partition):
                    target.send_business(command)
            for target, command in self._exchange.replay_stopped_outputs(by_partition, self._physical.exchanges):
                target.send_business(command)
            return
        yield from self._exchange.launch_parked(assignments, by_partition, self._physical.exchanges)
        active_sources = any(set(s.occurrences) & self._sources
                             for s in self._physical.stages if s.stage_id in self.groups[self.active_index])
        if not active_sources and not self.can_drain_in_place(
                active_work_assignments=active_work_assignments, completed_work_ids=self._confirmed_work_ids):
            for endpoint, _ in assignments:
                work_id, epoch = endpoint.logical_worker_identity[1]
                endpoint.send_business({'kind': 'park', 'work_id': work_id, 'assignment_epoch': epoch})

    def can_drain_in_place(self, *, active_work_assignments, completed_work_ids):
        """The current cohort can finish without running an absent peer."""
        active = {work.partition_id for work, _ in active_work_assignments.values()}
        completed = {part for key, (_, part) in self._whole_members.items() if key in completed_work_ids}
        if (not self._whole_members.keys() <= completed_work_ids | active_work_assignments.keys()
                or any(key != work.work_id or (work.stage_id, work.partition_id) != self._whole_members.get(key)
                       for key, (work, _) in active_work_assignments.items())):
            return False
        if any(self._value_inputs.get(stage, set()) - completed for stage in self.groups[self.active_index]):
            return False
        for edge in self._physical.exchanges:
            producers, consumers = set(edge.producer_partitions), set(edge.consumer_partitions)
            if not active.intersection(producers | consumers):
                continue
            if edge.mode in ('durable_incremental', 'memory_incremental'):
                # Completed producers cannot run again to unblock this cohort.
                # launch_parked replays their actual retained deliveries and
                # target EOI proofs; these still decide when the input ends.
                # Parking their last consumer on every launch would preserve
                # the same unfinished cut forever. Unfinished/absent producers
                # still require an ordinary durable phase handoff.
                if not (producers | consumers) <= active | completed:
                    return False
            if (edge.mode == 'finite_sealed' and active.intersection(consumers)
                    and producers - active and edge.channel_id not in self._exchange.finite_seals):
                return False
        return True

    def final(self, phase_done, *, completed_work_ids, chunk_frontiers):
        current = {key for key, (stage, part) in self._whole_members.items()
                   if stage in self.groups[self.active_index] and part in self.partition_groups[self.active_index]}
        if not phase_done or not self._whole_members.keys() <= completed_work_ids | current:
            return False
        if set(chunk_frontiers) != set(self._physical.chunk_policies):
            return False
        for domain, policy in self._physical.chunk_policies.items():
            frontier = chunk_frontiers[domain]
            if (not frontier.finished or frontier.next_split_ordinal != len(policy.source_split_ids)
                    or frontier.next_chunk_ordinal or frontier.head_output_rows
                    or frontier.building_chunks or frontier.ready_work or frontier.completed
                    or {cursor.split_id for cursor in frontier.source_cursors} != set(policy.source_split_ids)
                    or not all(cursor.end_of_input for cursor in frontier.source_cursors)):
                return False
        return True

    def can_continue_after_cut(self, image, *, active_work_assignments):
        """Keep a live unfinished cohort selected by the original ACKed facts.

        A periodic cut can precede a source's next real read, including the
        read that discovers EOF. If no other cohort has input, retiring and
        reconstructing that same source on every cut can consume each entire
        interval in startup. Receipt/resume of its original work is sufficient;
        it still obeys the same source and delivery credits. This is permission
        to continue, not proof that the cohort or its source has finished.
        """
        completed = self.completed | self._confirmed_partitions(image)
        if set(self.partition_groups[self.active_index]) <= completed:
            return False
        if self.can_drain_in_place(active_work_assignments=active_work_assignments,
                completed_work_ids=self._confirmed_work_ids | self._confirmed_ids(image)):
            return True
        selected = choose_durable_phase(self._physical, self.groups, self.partition_groups,
            completed=completed, value_inputs=self._value_inputs, sources=self._sources,
            finite_seals=self._exchange.finite_seals, edge_eoi=self._exchange.edge_eoi,
            waiting_for=self._parked_work_ready)
        return selected == self.active_index

    def metadata_inputs(self, phase_done, satisfied_splits, *, active_work_assignments,
                        completed_work_ids, chunk_frontiers, confirmed_image):
        """Project original unconfirmed work membership for 13's same-cut builder.

        WAIT_RELEASE/completed-but-unACKed members still belong to this window;
        they are never promoted to completed_work_ids. Only the original ACK
        supplies that set. 13 creates and validates the cut before formatting.
        """
        return dict(schema=WORK_SCHEMA,
            epoch=0 if confirmed_image is None else confirmed_image.cut.sequence,
            active_work_assignments=dict(active_work_assignments),
            completed_work_ids=frozenset(completed_work_ids), chunk_frontiers=dict(chunk_frontiers),
            phase_done=phase_done, finite_seals=self._exchange.finite_seals,
            satisfied_splits=satisfied_splits, deliveries=self._exchange.parked_snapshot(),
            edge_eoi=self._exchange.edge_eoi, satisfied_inputs=self._exchange.satisfied_inputs)

    def committed(self, image, phase_done, *, residency, active_work_assignments, keep_current=False):
        if keep_current and (phase_done or not self.can_continue_after_cut(image,
                active_work_assignments=active_work_assignments)):
            raise DataflowError('INVALID_CONTRACT', 'Only an unfinished runnable cohort may stay resident')
        confirmed = self._confirmed_partitions(image)
        if phase_done and not set(self.partition_groups[self.active_index]) <= self.completed | confirmed:
            raise DataflowError('FENCED', 'Phase completion lacks the actual ACKed work set')
        self.visited.update(work.partition_id for work in image.cut.work_specs.values())
        self.completed.update(confirmed)
        self._confirmed_work_ids |= self._confirmed_ids(image)
        self._exchange.committed_parked(image)
        self.epoch = image.cut.sequence
        if keep_current:
            return
        self.active_index = choose_durable_phase(self._physical, self.groups, self.partition_groups,
            completed=self.completed, value_inputs=self._value_inputs, sources=self._sources,
            finite_seals=self._exchange.finite_seals, edge_eoi=self._exchange.edge_eoi,
            waiting_for=self._parked_work_ready)
