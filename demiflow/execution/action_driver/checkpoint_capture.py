"""One driver cut's bounded control routing on the original Worker endpoints."""
import time

from ..contracts.checkpoint_control import (checkpoint_capture_command,
                                          decode_checkpoint_saved, decode_checkpoint_completed)
from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_codec import artifact_reference_fields, compute_participant_id
from ..contracts.dataflow_errors import DataflowError


def downstream_stage_order(graph, physical, stage_ids):
    """Order original stage owners so actual readers retire before producers."""
    stages = {occ: stage.stage_id for stage in physical.stages for occ in stage.occurrences}
    remaining = set(stage_ids)
    edges = {(stages[edge.producer], stages[edge.consumer]) for edge in graph.edges
             if stages[edge.producer] != stages[edge.consumer]}
    result = []
    while remaining:
        sinks = sorted(stage for stage in remaining if not any(a == stage and b in remaining for a, b in edges))
        if not sinks:
            raise DataflowError('INVALID_CONTRACT', 'Original owner order requires the sealed stage DAG')
        result.extend(sinks)
        remaining.difference_update(sinks)
    return tuple(result)


class CaptureRound:
    """Only volatile orchestration; 13/15 still own registration and publication."""
    def __init__(self, execution, works, owners, *, completed=None, residency=None, residency_inputs=None, chunk_frontiers=None, final=False):
        self.execution = execution
        control = getattr(execution, '_control_residency', None)
        if control is not None:
            # Each local unit can retain one request over the same original
            # membership. Include both that worst-case membership product and
            # the fixed routing/index containers before begin records a cut.
            # Payloads received later still use the original event admission.
            control.reserve_retained((works, owners, completed or {}, residency,
                chunk_frontiers, residency_inputs, getattr(execution._restore_image, 'completed_work', {})),
                copies=16 + 2 * len(works))
        execution._freeze_capture_progress()
        self.chunk = chunk_frontiers is not None
        completed = completed or {}
        self.registrations, self.captured, self.saved, self.released = {}, {}, set(), set()
        self.boundary_digests = {}
        self.input_boundaries = {}
        self.completed = {}
        self.inline_completed = {}
        self.saver_requests = {}
        self.capture_commands = {}
        from .gap_handoff import GapHandoff
        self.gaps = GapHandoff(self)
        self.completion_frontiers = dict(getattr(execution._restore_image, 'completed_work', {}))
        self.completion_frontiers.update(completed)
        self.sent = set()
        self.registered = set()
        self.anchor_by_work, self.groups = {}, {}
        self.work_order = self._downstream_first(works)
        from ..exchange.streams import exchange_stream_targets
        self.downstream = {key: set() for key in works}
        for producer_id, producer in works.items():
            for spec in execution._physical.exchanges:
                if spec.mode == 'finite_sealed' or producer.partition_id not in spec.producer_partitions:
                    continue
                targets = exchange_stream_targets(spec, producer.partition_id)
                self.downstream[producer_id].update(key for key, work in works.items()
                    if key != producer_id and work.partition_id in targets)
        from ..contracts.chunk_checkpoint import participant
        handoffs = dict(completed)
        inherited = ()
        global_works, global_owners = dict(works), dict(owners)
        if self.chunk:
            handoffs.update(execution._checkpoint.confirmed_chunk_handoffs(works, chunk_frontiers))
            inherited = execution._checkpoint.confirmed_chunk_sources(works, chunk_frontiers)
            for work, owner, value in inherited:
                global_works[work.work_id], global_owners[work.work_id] = work, owner
            if execution._durable_residency is not None:
                residency_inputs = execution._durable_metadata_inputs(False,
                    owners=global_owners, works=global_works, chunk_frontiers=chunk_frontiers)
        from .chunk_domains import memory_retirement_facts
        retirements = memory_retirement_facts(execution) if self.chunk else ()
        self.cut = execution._checkpoint.begin(final=final, residency=residency,
            **({'memory_retirements': retirements} if retirements else {}),
            **({'residency_inputs': residency_inputs} if residency_inputs is not None else {}),
            participants=tuple(participant(w) for w in global_works.values()),
            work_specs=global_works, work_assignments=global_owners, completed_work={},
            chunk_frontiers=chunk_frontiers or {}, handoff_completions=handoffs if self.chunk else {},
            logical_units=tuple(dict.fromkeys((w.stage_id, w.partition_id) for w in works.values())),
            checkpoint_storage_bytes=execution._physical.checkpoint_storage_bytes,
            inherited_sources=tuple(value for _, _, value in inherited))
        self.parked_frontiers = ({} if self.chunk else parked_output_frontiers(execution, self.cut.cut_id))
        self.unstarted_frontiers = ({} if self.chunk else execution._checkpoint.unstarted_output_frontiers(self.cut.cut_id))
        if control is not None:
            control.reserve_retained(self.unstarted_frontiers, copies=4)
        for _, _, value in inherited:
            execution._contributions[value.participant_id] = value
        for work_id in self.work_order:
            if work_id in self.anchor_by_work:
                continue
            work = works[work_id]
            members = ({key: value for key, value in works.items()
                if (value.stage_id, value.partition_id) == (work.stage_id, work.partition_id)}
                if self.chunk else {work_id: work})
            active = [key for key in members if key not in completed]
            if self.chunk and len(active) > 1:
                raise DataflowError('FENCED', 'One capture unit has multiple active original works')
            anchor = active[0] if active else work_id
            self.groups[anchor] = tuple(members)
            for key in members:
                self.anchor_by_work[key] = anchor

    def control_state(self):
        """Closed value projection of this driver's retained capture metadata."""
        return (self.cut, tuple((key, value.capture_id, value.request)
                    for key, value in self.registrations.items()),
                self.captured, self.saved, self.released, self.boundary_digests, self.input_boundaries,
                self.completed, self.inline_completed, self.saver_requests, self.capture_commands,
                self.completion_frontiers, self.parked_frontiers, self.unstarted_frontiers, self.sent, self.registered,
                self.anchor_by_work, self.groups, self.work_order, self.downstream, self.gaps.control_state())

    def _register(self, anchor):
        """Freeze this unit only when its downstream boundary is available."""
        if anchor in self.registered:
            return
        e = self.execution
        members = {key: e._works[key] for key in self.groups[anchor]}
        completed, assignments = {}, {}
        for key, work in members.items():
            item = e._pending_completions.get(key)
            if item is not None:
                completed[key] = item['ref'] if type(item['ref']) is ArtifactRef else item['completion']
                continue
            owner = e._phase_work_assignments.get(key)
            if owner is None or not e._owns_current_work(e._current_work_endpoints(), key, owner):
                raise DataflowError('FENCED', 'Local capture lost its actual original work owner')
            assignments[key] = owner
        work = members[anchor]
        context = {}
        if self.chunk:
            from .chunk_domains import capture_frontiers
            domains = {domain for domain, state in e._chunk_domains.items()
                       if work.stage_id in state['stages']}
            if len(domains) != 1:
                raise DataflowError('FENCED', 'Chunk capture unit lacks its unique sealed domain')
            frontiers = {domain: frontier for domain, frontier in capture_frontiers(e).items()
                         if domain in domains}
            domain_works = {key: value for key, value in e._works.items()
                if key in e._phase_work_assignments and any(
                    value.stage_id in e._chunk_domains[domain]['stages'] for domain in domains)}
            handoffs = e._checkpoint.confirmed_chunk_handoffs(domain_works, frontiers)
            handoffs.update({key: item['ref'] if type(item['ref']) is ArtifactRef else item['completion']
                for key, item in e._pending_completions.items() if key in domain_works})
            # The coordinator fixes only the fields owned by this sealed unit.
            # A later source admission cannot replace an earlier terminal head;
            # the returned request keeps its original immutable readonly context.
            context = dict(chunk_frontiers=frontiers, handoff_completions=handoffs)
        registration = e._checkpoint.register_capture(self.cut.cut_id,
            logical_unit=(work.stage_id, work.partition_id), works=members,
            assignments=assignments, completed=completed, **context)
        # 13 returns the immutable original local request. Its members never
        # mutate after this admission even if the same physical shell is reused.
        for key in members:
            self.registrations[key] = registration
        self.registered.add(anchor)
        for key, ref in completed.items():
            if type(ref) is not ArtifactRef or self.chunk and members[key].chunk is None:
                # A durable source EOF descriptor does not save its live W
                # bodies. The same registered driver saver still owns them.
                self.inline_completed[key] = e._pending_completions[key]['completion']
                continue
            value = e._checkpoint.contribute_completion(self.cut.cut_id, ref)
            e._contributions[value.participant_id] = value
            self.completion_frontiers[key] = ref
            self.saved.add(key)
            self.released.add(key)
            for receiver in self.captured:
                self._forward(receiver, key)

    def _downstream_first(self, works):
        graph, physical = self.execution._graph, self.execution._physical
        order = downstream_stage_order(graph, physical, {work.stage_id for work in works.values()})
        return tuple(key for stage in order for key, work in sorted(works.items()) if work.stage_id == stage)

    def advance(self):
        e = self.execution
        if e._cancelled or e._publication_stopping:
            return  # Late original receipts must not admit another local save.
        for receiver_id, producer_id in tuple(self.gaps.waiting):
            self._forward(receiver_id, producer_id)
        for work_id, event in self.completed.items():
            if work_id in self.saved:
                if work_id not in self.released:
                    self._release_completed_capture(work_id)
                continue
            item = e._pending_completions.get(work_id)
            if item is None:
                continue  # Original work_finished still has to be adopted.
            ref = decode_checkpoint_completed(event, bounds=e._bounds)
            if item['ref'] != ref:
                raise DataflowError('FENCED', 'Unused capture differs from original adopted work completion')
            if type(ref) is str or self.chunk and e._works[work_id].chunk is None:
                if work_id not in self.saver_requests:
                    request = e._checkpoint.bind_completed_capture(event, completion=item['completion'])
                    self.saver_requests[work_id] = request
                    self.inline_completed[work_id] = item['completion']
                continue  # The original single driver saver below owns material.
            value = e._checkpoint.contribute_completed_capture(event)
            e._contributions[value.participant_id] = value
            self.saved.add(work_id)
            self.completion_frontiers[work_id] = ref
            self._release_completed_capture(work_id)
            for receiver_id in self.captured:
                self._forward(receiver_id, work_id)
        for work_id in self.groups:
            members = self.groups[work_id]
            dependencies = set().union(*(self.downstream[key] for key in members))
            if not dependencies <= self.captured.keys() | self.saved:
                continue
            self._register(work_id)
            for key in members:
                if key in self.inline_completed and key not in self.saved:
                    e._start_completed_save(self.registrations[key], self.inline_completed[key],
                        saver_request=self.saver_requests.get(key))
            if any(key in self.inline_completed and key not in self.saved for key in members):
                continue
            if set(members) <= self.saved:
                continue
            if work_id in self.captured or work_id in self.saved or work_id in self.sent:
                continue
            if work_id not in self.sent:
                registration = self.registrations[work_id]
                allocation, _, epoch = registration.request.work_assignments[work_id]
                command = self.capture_commands.get(work_id)
                if command is None:
                    deadline = max(1, int((e._checkpoint_deadline - time.monotonic()) * 1000))
                    command = checkpoint_capture_command(registration.request,
                        capture_id=registration.capture_id, role='business', work_id=work_id,
                        assignment_epoch=epoch, deadline_ms=deadline, gap_binding=None, bounds=e._bounds)
                    if e._control_residency is not None:
                        e._control_residency.reserve_retained(command, copies=2)
                    self.capture_commands[work_id] = command
                try:
                    e._endpoints[allocation].request_capture(command)
                except DataflowError as error:
                    if error.code != 'CAPACITY_PENDING':
                        raise
                    continue  # Original ACK/control events must keep progressing.
                self.sent.update(members)
            # Independent partitions are dispatched in this same original
            # control turn. Only a real downstream capture blocks its producer;
            # an unrelated slow capture or background save is not a barrier.

    def completed_saved(self, work_id, contribution):
        """Adopt only the original driver's material save after actual exit."""
        if (work_id not in self.inline_completed or contribution.work_id != work_id
                or contribution.cut_id != self.cut.cut_id):
            raise DataflowError('FENCED', 'Completed material save changed its original local capture')
        self.execution._contributions[contribution.participant_id] = contribution
        self.saved.add(work_id)
        if work_id in self.completed:
            self._release_completed_capture(work_id)
        else:
            self.released.add(work_id)

    def _release_completed_capture(self, work_id):
        """Retire only the unused original route after 13 adopted its material."""
        e = self.execution
        event = self.completed[work_id]
        ref = decode_checkpoint_completed(event, bounds=e._bounds)
        if work_id not in self.saved or e._pending_completions[work_id]['ref'] != ref:
            raise DataflowError('FENCED', 'Capture release lacks its original adopted completion')
        e._endpoints[event.allocation_id].acknowledge_completed_capture(event, completion_ref=ref)
        self.released.add(work_id)
        e._send_completion_accepted(work_id)

    def observe(self, event):
        e = self.execution
        if self.gaps.observe(event):
            return
        registration = self.registrations.get(event.work_id)
        if (registration is None or event.payload['cut_id'] != self.cut.cut_id
                or event.payload['capture_id'] != registration.capture_id):
            raise DataflowError('FENCED', 'Checkpoint event differs from the active original capture')
        if event.kind == 'checkpoint_captured':
            if event.work_id in self.captured:
                facts = e._checkpoint.observe_captured(event)
                if (facts['output_frontier'] != self.captured[event.work_id]
                        or facts['boundary_digest'] != self.boundary_digests[event.work_id]
                        or facts.get('input_boundary') != self.input_boundaries.get(event.work_id)):
                    raise DataflowError('FENCED', 'Capture changed after its original fixed frontier')
                e._seal_captured_source_window(event, facts)
                return
            facts = e._checkpoint.observe_captured(event)
            self.captured[event.work_id] = facts['output_frontier']
            self.boundary_digests[event.work_id] = facts['boundary_digest']
            if 'input_boundary' in facts:
                self.input_boundaries[event.work_id] = facts['input_boundary']
            e._seal_captured_source_window(event, facts)
            # Retain the authenticated coordinates, then let this received
            # event's decode/handler workspace retire. The original advance()
            # turn forwards both arrival orders (including zero output) before
            # new business dispatch, without co-resident event/capture copies.
            for producer_id in self.captured.keys() | self.completion_frontiers.keys() | self.parked_frontiers.keys() | self.unstarted_frontiers.keys():
                self._queue_forward(event.work_id, producer_id)
            for receiver_id in self.captured:
                if receiver_id != event.work_id:
                    self._queue_forward(receiver_id, event.work_id)
        elif event.kind == 'checkpoint_saved':
            value = decode_checkpoint_saved(event, bounds=e._bounds)
            if event.work_id in self.saved:
                if (e._contributions.get(value.participant_id) != value
                        or event.payload['boundary_digest'] != self.boundary_digests[event.work_id]):
                    raise DataflowError('FENCED', 'Saved capture changed after original adoption')
                return
            e._checkpoint.contribute_saved(registration.capture_id, value, event=event)
            e._contributions[value.participant_id] = value
            self.saved.add(event.work_id)
        elif event.kind == 'checkpoint_released':
            if event.work_id not in self.saved:
                raise DataflowError('FENCED', 'Checkpoint handle retired before actual saving')
            e._endpoints[event.allocation_id].acknowledge_checkpoint_release(event)
            self.released.add(event.work_id)
        elif event.kind == 'checkpoint_completed':
            ref = decode_checkpoint_completed(event, bounds=e._bounds)
            if event.work_id in self.captured:
                raise DataflowError('FENCED', 'Natural completion cannot replace a fixed local capture')
            previous = self.completed.get(event.work_id)
            if previous is not None and decode_checkpoint_completed(previous, bounds=e._bounds) != ref:
                raise DataflowError('FENCED', 'Unused capture changed its original completion')
            self.completed[event.work_id] = event
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unexpected business capture event')

    def _queue_forward(self, receiver_id, producer_id):
        if self.chunk or receiver_id == producer_id:
            return
        pair = receiver_id, producer_id
        if pair not in self.gaps.waiting:
            self.gaps._hold(pair)
            self.gaps.waiting.add(pair)

    def _forward(self, receiver_id, producer_id):
        if self.chunk or receiver_id == producer_id:
            return
        e = self.execution
        receiver = self.cut.work_specs[receiver_id]
        from ..exchange.streams import exchange_stream_targets
        # A finite reader already owns its authenticated immutable seal. Its
        # gap extent never waits for a live producer frontier; 13 proves the
        # original completion in the aggregate candidate. Cold recovery need
        # not reconstruct any completed finite producer WorkSpec.
        edges = [edge for edge in e._physical.exchanges if edge.mode != 'finite_sealed'
                 and receiver.partition_id in edge.consumer_partitions]
        if not edges:
            self.gaps.waiting.discard((receiver_id, producer_id))
            return
        producer = (self.parked_frontiers[producer_id]['work'] if producer_id in self.parked_frontiers
                    else e._works.get(producer_id))
        if producer is not None:
            partition = producer.partition_id
        elif producer_id in self.unstarted_frontiers:
            partition = self.unstarted_frontiers[producer_id]['partition_id']
        else:
            # A completed producer is deliberately absent from live work. Only
            # the original ACK's exact completion reference can supply its
            # sealed coordinates; no worker/assignment/owner is recreated.
            prior = getattr(e._restore_image, 'completed_work', {})
            coordinates = e._completed_frontier_coordinates.get(producer_id)
            if coordinates is None:
                raise DataflowError('FENCED', 'Completed frontier lacks its original validated coordinates')
            ref, stage_id, partition = coordinates
            if (producer_id not in prior or prior[producer_id] != ref
                    or self.completion_frontiers.get(producer_id) != ref):
                raise DataflowError('FENCED', 'Completed frontier lacks its original acknowledged work')
            from ..contracts.dataflow_codec import compute_whole_work_id
            if (compute_whole_work_id(e._action.action_id, e._physical.plan_revision,
                                     stage_id, partition) != producer_id
                    or not any(stage.stage_id == stage_id and partition in stage.partitions
                               for stage in e._physical.stages)):
                raise DataflowError('FENCED', 'Completed frontier has no original sealed work coordinates')
        if not any(partition in edge.producer_partitions
                   and receiver.partition_id in exchange_stream_targets(edge, partition) for edge in edges):
            self.gaps.waiting.discard((receiver_id, producer_id))
            return
        allocation, _, epoch = self.cut.work_assignments[receiver_id]
        frontier = ({'completion_ref': artifact_reference_fields(self.completion_frontiers[producer_id])}
                    if producer_id in self.completion_frontiers
                    else {'output_frontier': thaw_json(self.parked_frontiers[producer_id]['output_frontier']
                        if producer_id in self.parked_frontiers else
                        self.unstarted_frontiers[producer_id]['output_frontier']
                        if producer_id in self.unstarted_frontiers else self.captured[producer_id])})
        boundary = self.input_boundaries.get(receiver_id)
        if boundary is not None:
            try:
                saver_sets = self.gaps.saver_sets(receiver_id, partition, edges)
            except DataflowError as error:
                if error.code not in ('CAPACITY_PENDING', 'UNKNOWN_EFFECT'):
                    raise
                self.gaps._hold((receiver_id, producer_id))
                self.gaps.waiting.add((receiver_id, producer_id))
                return
            frontier.update(schema='demiflow.checkpoint_frontier_control.v2', saver_sets=saver_sets)
        try:
            e._endpoints[allocation].send_checkpoint_frontier(dict(kind='checkpoint_frontier',
                cut_id=self.cut.cut_id, capture_id=self.registrations[receiver_id].capture_id,
                work_id=receiver_id, assignment_epoch=epoch, **frontier))
        except DataflowError as error:
            if error.code != 'CAPACITY_PENDING':
                raise
            # Installation/adoption is still owned by the original endpoint.
            # Retry this same frontier after its authenticated receipt arrives.
            self._queue_forward(receiver_id, producer_id)
            return
        self.gaps.waiting.discard((receiver_id, producer_id))

    @property
    def all_released(self):
        return (self.registered == self.groups.keys() and self.released == self.registrations.keys()
                and self.gaps.all_released and not self.gaps.waiting)


def parked_output_frontiers(execution, cut_id):
    if execution._restore_image is None:
        return {}  # A first cut has no earlier ACKed producer to inherit.
    values = execution._checkpoint.parked_output_frontiers(cut_id)
    if execution._control_residency is not None:
        execution._control_residency.reserve_retained(values, copies=4)
    return values
